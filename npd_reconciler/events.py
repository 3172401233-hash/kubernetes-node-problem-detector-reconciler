"""Data models: events, leases, reboot records, pods.

Pure Python 3.8.2 standard library; no Kubernetes client dependency.
"""

from dataclasses import dataclass
from enum import Enum
from typing import Optional, Tuple


class ConditionType(str, Enum):
    """Problem types reported by Node Problem Detector."""

    DISK_PRESSURE = "DiskPressure"
    KERNEL_DEADLOCK = "KernelDeadlock"
    NETWORK_UNAVAILABLE = "NetworkUnavailable"


class ConditionStatus(str, Enum):
    TRUE = "True"
    FALSE = "False"
    UNKNOWN = "Unknown"


class RecoveryCause(str, Enum):
    RECOVERY_EVENT = "recovery_event"
    NODE_REBOOT = "node_reboot"
    NODE_REBUILD = "node_rebuild"


@dataclass(frozen=True)
class ProblemEvent:
    """One problem event reported by NPD.

    status=True means the problem occurred; status=False is a recovery
    event. boot_id identifies which boot the event came from; events
    carrying a stale boot_id (from before a reboot) are discarded.
    """

    event_id: str
    node: str
    condition_type: ConditionType
    status: ConditionStatus
    timestamp: float
    reason: str = ""
    message: str = ""
    boot_id: Optional[str] = None

    @property
    def is_recovery(self) -> bool:
        return self.status == ConditionStatus.FALSE


@dataclass(frozen=True)
class RebootRecord:
    """Node reboot record. All conditions of the node reset on reboot."""

    node: str
    timestamp: float
    new_boot_id: str


@dataclass
class Lease:
    """Reporter lease.

    An expired lease means the NPD reporter may be unreachable, so its
    conditions are treated as Unknown instead of True.
    """

    node: str
    renew_time: float
    ttl: float

    def expired(self, now: float) -> bool:
        return now > self.renew_time + self.ttl


@dataclass
class Pod:
    name: str
    node: str
    namespace: str = "default"

    @property
    def qualified_name(self) -> str:
        return "%s/%s" % (self.namespace, self.name)


@dataclass(frozen=True)
class RecoveryRecord:
    """One transition of a condition out of True, used for recovery order."""

    node: str
    condition_type: ConditionType
    recovered_at: float
    cause: RecoveryCause


@dataclass(frozen=True)
class ConditionSnapshot:
    node: str
    condition_type: ConditionType
    status: ConditionStatus
    last_transition_time: float
    reason: str = ""
    message: str = ""


@dataclass(frozen=True)
class AffectedPod:
    pod: Pod
    node: str
    blocking_conditions: Tuple[ConditionType, ...]
