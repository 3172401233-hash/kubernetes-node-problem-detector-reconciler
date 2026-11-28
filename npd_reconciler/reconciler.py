"""Event reconciler: consumes NPD events, leases and reboot records, and
computes final node conditions, affected pods and recovery order.

Everything is in-memory; nothing here talks to the Kubernetes API server.
"""

from typing import Dict, Iterable, List, Optional, Tuple

from .events import (
    AffectedPod,
    ConditionSnapshot,
    ConditionStatus,
    ConditionType,
    Lease,
    Pod,
    ProblemEvent,
    RebootRecord,
    RecoveryCause,
    RecoveryRecord,
)
from .state_machine import ConditionStateMachine


class ReconcileResult:
    def __init__(
        self,
        error_conditions,  # type: List[ConditionSnapshot]
        unknown_conditions,  # type: List[ConditionSnapshot]
        affected_pods,  # type: List[AffectedPod]
        recovery_order,  # type: List[RecoveryRecord]
    ):
        self.error_conditions = error_conditions
        self.unknown_conditions = unknown_conditions
        self.affected_pods = affected_pods
        self.recovery_order = recovery_order

    def error_condition_types(self, node):
        # type: (str) -> List[ConditionType]
        return [
            c.condition_type for c in self.error_conditions if c.node == node
        ]


class EventReconciler:
    def __init__(self):
        # (node, ConditionType) -> ConditionStateMachine
        self._machines = {}  # type: Dict[Tuple[str, ConditionType], ConditionStateMachine]
        self._pods = {}  # type: Dict[str, List[Pod]]
        self._leases = {}  # type: Dict[str, Lease]
        self._boot_ids = {}  # type: Dict[str, str]
        self._recoveries = []  # type: List[RecoveryRecord]

    # ------------------------------------------------------------------
    # Inventory
    # ------------------------------------------------------------------
    def register_node(self, node, boot_id=None, pods=()):
        # type: (str, Optional[str], Iterable[Pod]) -> None
        if boot_id is not None:
            self._boot_ids[node] = boot_id
        self._pods.setdefault(node, [])
        for pod in pods:
            self.add_pod(pod)

    def rebuild_node(self, node, timestamp, boot_id=None):
        # type: (str, float, Optional[str]) -> None
        """Node rebuild: the node is reprovisioned and rejoins.

        All condition state is discarded, pods on the node are evicted,
        and any True condition is recorded as recovered at rebuild time.
        """
        for key in [k for k in self._machines if k[0] == node]:
            machine = self._machines.pop(key)
            if machine.status == ConditionStatus.TRUE:
                self._recoveries.append(
                    RecoveryRecord(
                        node=node,
                        condition_type=machine.condition_type,
                        recovered_at=timestamp,
                        cause=RecoveryCause.NODE_REBUILD,
                    )
                )
        self._pods[node] = []
        self._leases.pop(node, None)
        if boot_id is not None:
            self._boot_ids[node] = boot_id
        else:
            self._boot_ids.pop(node, None)

    def add_pod(self, pod):
        # type: (Pod) -> None
        pods = self._pods.setdefault(pod.node, [])
        if all(p.qualified_name != pod.qualified_name for p in pods):
            pods.append(pod)

    def remove_pod(self, pod):
        # type: (Pod) -> None
        pods = self._pods.get(pod.node, [])
        self._pods[pod.node] = [
            p for p in pods if p.qualified_name != pod.qualified_name
        ]

    # ------------------------------------------------------------------
    # Inputs
    # ------------------------------------------------------------------
    def renew_lease(self, node, renew_time, ttl):
        # type: (str, float, float) -> None
        self._leases[node] = Lease(node=node, renew_time=renew_time, ttl=ttl)

    def apply_reboot(self, record):
        # type: (RebootRecord) -> None
        """Node reboot: reset every condition of the node.

        True conditions are recorded as recovered at the reboot time, so
        pre-reboot events (older timestamps or stale boot_id) can never
        resurrect them.
        """
        for (node, _), machine in self._machines.items():
            if node != record.node:
                continue
            if machine.reset(record.timestamp):
                self._recoveries.append(
                    RecoveryRecord(
                        node=record.node,
                        condition_type=machine.condition_type,
                        recovered_at=record.timestamp,
                        cause=RecoveryCause.NODE_REBOOT,
                    )
                )
        self._boot_ids[record.node] = record.new_boot_id

    def apply_event(self, event):
        # type: (ProblemEvent) -> bool
        """Apply one event. Returns True if it changed a condition."""
        current_boot = self._boot_ids.get(event.node)
        if (
            event.boot_id is not None
            and current_boot is not None
            and event.boot_id != current_boot
        ):
            # Event from before a reboot/rebuild: stale, drop it.
            return False

        key = (event.node, event.condition_type)
        machine = self._machines.get(key)
        if machine is None:
            machine = ConditionStateMachine(event.node, event.condition_type)
            self._machines[key] = machine

        accepted, recovered = machine.apply(event)
        if accepted and recovered:
            self._recoveries.append(
                RecoveryRecord(
                    node=event.node,
                    condition_type=event.condition_type,
                    recovered_at=event.timestamp,
                    cause=RecoveryCause.RECOVERY_EVENT,
                )
            )
        return accepted

    def apply_events(self, events):
        # type: (Iterable[ProblemEvent]) -> int
        """Apply events in arrival order (they may be out of order).

        Returns the number of events that changed a condition.
        """
        return sum(1 for e in events if self.apply_event(e))

    # ------------------------------------------------------------------
    # Reconciliation
    # ------------------------------------------------------------------
    def reconcile(self, now):
        # type: (float) -> ReconcileResult
        error_conditions = []  # type: List[ConditionSnapshot]
        unknown_conditions = []  # type: List[ConditionSnapshot]
        node_error_types = {}  # type: Dict[str, List[ConditionType]]

        for (node, ctype), machine in sorted(
            self._machines.items(), key=lambda kv: (kv[0][0], kv[0][1].value)
        ):
            status = machine.status
            lease = self._leases.get(node)
            if lease is not None and lease.expired(now):
                # Reporter lease expired: we can no longer trust the last
                # reported state.
                status = ConditionStatus.UNKNOWN
            snapshot = ConditionSnapshot(
                node=node,
                condition_type=ctype,
                status=status,
                last_transition_time=machine.last_transition_time,
                reason=machine.reason,
                message=machine.message,
            )
            if status == ConditionStatus.TRUE:
                error_conditions.append(snapshot)
                node_error_types.setdefault(node, []).append(ctype)
            elif status == ConditionStatus.UNKNOWN:
                unknown_conditions.append(snapshot)

        affected_pods = []  # type: List[AffectedPod]
        for node in sorted(node_error_types):
            blocking = tuple(sorted(node_error_types[node], key=lambda c: c.value))
            for pod in sorted(self._pods.get(node, []),
                              key=lambda p: p.qualified_name):
                affected_pods.append(
                    AffectedPod(pod=pod, node=node, blocking_conditions=blocking)
                )

        recovery_order = sorted(
            self._recoveries, key=lambda r: (r.recovered_at, r.node, r.condition_type.value)
        )
        return ReconcileResult(
            error_conditions=error_conditions,
            unknown_conditions=unknown_conditions,
            affected_pods=affected_pods,
            recovery_order=recovery_order,
        )
