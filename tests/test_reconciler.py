"""Unit tests for the NPD condition state machine and event reconciler.

Run with: python -m unittest
Compatible with Python 3.8.2.
"""

import unittest

from npd_reconciler import (
    ConditionStatus,
    ConditionType,
    EventReconciler,
    Pod,
    ProblemEvent,
    RebootRecord,
    RecoveryCause,
)


def ev(event_id, node, ctype, status, ts, boot_id=None, reason=""):
    return ProblemEvent(
        event_id=event_id,
        node=node,
        condition_type=ctype,
        status=status,
        timestamp=ts,
        reason=reason,
        boot_id=boot_id,
    )


T = ConditionStatus.TRUE
F = ConditionStatus.FALSE
DISK = ConditionType.DISK_PRESSURE
KERNEL = ConditionType.KERNEL_DEADLOCK
NET = ConditionType.NETWORK_UNAVAILABLE


class DiskRecoveryTest(unittest.TestCase):
    def test_disk_condition_recovers(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1",
                        pods=[Pod("web", "node1"), Pod("db", "node1")])
        r.apply_events([
            ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"),
            ev("e2", "node1", DISK, F, 200.0, boot_id="boot-1"),
        ])
        result = r.reconcile(now=300.0)
        self.assertEqual(result.error_conditions, [])
        self.assertEqual(result.affected_pods, [])
        self.assertEqual(len(result.recovery_order), 1)
        rec = result.recovery_order[0]
        self.assertEqual(rec.condition_type, DISK)
        self.assertEqual(rec.recovered_at, 200.0)
        self.assertEqual(rec.cause, RecoveryCause.RECOVERY_EVENT)

    def test_disk_problem_affects_pods_before_recovery(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1",
                        pods=[Pod("web", "node1")])
        r.apply_event(ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"))
        result = r.reconcile(now=150.0)
        self.assertEqual(result.error_condition_types("node1"), [DISK])
        self.assertEqual([p.pod.name for p in result.affected_pods], ["web"])
        self.assertEqual(result.affected_pods[0].blocking_conditions, (DISK,))


class LateKernelEventTest(unittest.TestCase):
    def test_stale_kernel_alert_after_recovery_is_ignored(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1")
        # Kernel alert at t=100, recovered at t=300, then the *original*
        # alert (or one from t=200) arrives late and must not resurrect
        # the condition.
        r.apply_events([
            ev("k1", "node1", KERNEL, T, 100.0, boot_id="boot-1"),
            ev("k2", "node1", KERNEL, F, 300.0, boot_id="boot-1"),
            ev("k3", "node1", KERNEL, T, 200.0, boot_id="boot-1"),
        ])
        result = r.reconcile(now=400.0)
        self.assertEqual(result.error_conditions, [])
        self.assertEqual(len(result.recovery_order), 1)
        self.assertEqual(result.recovery_order[0].recovered_at, 300.0)

    def test_newer_kernel_alert_after_recovery_still_applies(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1")
        r.apply_events([
            ev("k1", "node1", KERNEL, T, 100.0, boot_id="boot-1"),
            ev("k2", "node1", KERNEL, F, 300.0, boot_id="boot-1"),
            ev("k3", "node1", KERNEL, T, 350.0, boot_id="boot-1"),
        ])
        result = r.reconcile(now=400.0)
        self.assertEqual(result.error_condition_types("node1"), [KERNEL])


class NodeRebootTest(unittest.TestCase):
    def test_reboot_clears_conditions_and_records_recovery(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1",
                        pods=[Pod("web", "node1")])
        r.apply_events([
            ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"),
            ev("e2", "node1", KERNEL, T, 110.0, boot_id="boot-1"),
        ])
        r.apply_reboot(RebootRecord("node1", timestamp=500.0,
                                    new_boot_id="boot-2"))
        result = r.reconcile(now=600.0)
        self.assertEqual(result.error_conditions, [])
        self.assertEqual(result.affected_pods, [])
        self.assertEqual(
            [rec.condition_type for rec in result.recovery_order],
            [DISK, KERNEL],
        )
        for rec in result.recovery_order:
            self.assertEqual(rec.cause, RecoveryCause.NODE_REBOOT)
            self.assertEqual(rec.recovered_at, 500.0)

    def test_pre_reboot_events_cannot_resurrect_condition(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1")
        r.apply_event(ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"))
        r.apply_reboot(RebootRecord("node1", timestamp=500.0,
                                    new_boot_id="boot-2"))
        r.apply_event(ev("e3", "node1", DISK, T, 400.0, boot_id="boot-1"))
        result = r.reconcile(now=600.0)
        self.assertEqual(result.error_conditions, [])

    def test_post_reboot_events_apply_normally(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1")
        r.apply_event(ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"))
        r.apply_reboot(RebootRecord("node1", timestamp=500.0,
                                    new_boot_id="boot-2"))
        r.apply_event(ev("e2", "node1", NET, T, 550.0, boot_id="boot-2"))
        result = r.reconcile(now=600.0)
        self.assertEqual(result.error_condition_types("node1"), [NET])


class DuplicateAndCoexistTest(unittest.TestCase):
    def test_duplicate_reports_are_idempotent(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1")
        changed = r.apply_events([
            ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"),
            ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"),
            ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"),
        ])
        self.assertEqual(changed, 1)
        result = r.reconcile(now=200.0)
        self.assertEqual(result.error_condition_types("node1"), [DISK])

    def test_multiple_problems_coexist_and_recover_independently(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1",
                        pods=[Pod("web", "node1")])
        r.apply_events([
            ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"),
            ev("e2", "node1", KERNEL, T, 110.0, boot_id="boot-1"),
            ev("e3", "node1", NET, T, 120.0, boot_id="boot-1"),
            ev("e4", "node1", DISK, F, 200.0, boot_id="boot-1"),
            ev("e5", "node1", NET, F, 250.0, boot_id="boot-1"),
        ])
        result = r.reconcile(now=300.0)
        self.assertEqual(result.error_condition_types("node1"), [KERNEL])
        self.assertEqual(
            result.affected_pods[0].blocking_conditions, (KERNEL,))
        self.assertEqual(
            [(rec.condition_type, rec.recovered_at)
             for rec in result.recovery_order],
            [(DISK, 200.0), (NET, 250.0)],
        )

    def test_out_of_order_arrival_across_conditions(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1")
        r.apply_events([
            ev("e3", "node1", DISK, F, 300.0, boot_id="boot-1"),
            ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"),
            ev("e2", "node1", NET, T, 150.0, boot_id="boot-1"),
        ])
        result = r.reconcile(now=400.0)
        self.assertEqual(result.error_condition_types("node1"), [NET])


class NodeRebuildTest(unittest.TestCase):
    def test_rebuild_resets_conditions_and_evicts_pods(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1",
                        pods=[Pod("web", "node1")])
        r.apply_event(ev("e1", "node1", KERNEL, T, 100.0, boot_id="boot-1"))
        r.rebuild_node("node1", timestamp=500.0, boot_id="boot-9")
        result = r.reconcile(now=600.0)
        self.assertEqual(result.error_conditions, [])
        self.assertEqual(result.affected_pods, [])
        self.assertEqual(len(result.recovery_order), 1)
        self.assertEqual(result.recovery_order[0].cause,
                         RecoveryCause.NODE_REBUILD)
        r.apply_event(ev("e2", "node1", KERNEL, T, 550.0, boot_id="boot-1"))
        self.assertEqual(r.reconcile(now=600.0).error_conditions, [])


class LeaseTest(unittest.TestCase):
    def test_expired_lease_makes_condition_unknown(self):
        r = EventReconciler()
        r.register_node("node1", boot_id="boot-1",
                        pods=[Pod("web", "node1")])
        r.apply_event(ev("e1", "node1", DISK, T, 100.0, boot_id="boot-1"))
        r.renew_lease("node1", renew_time=100.0, ttl=30.0)
        result = r.reconcile(now=120.0)
        self.assertEqual(result.error_condition_types("node1"), [DISK])
        result = r.reconcile(now=200.0)
        self.assertEqual(result.error_conditions, [])
        self.assertEqual(result.affected_pods, [])
        self.assertEqual(
            [c.condition_type for c in result.unknown_conditions], [DISK])


if __name__ == "__main__":
    unittest.main()
