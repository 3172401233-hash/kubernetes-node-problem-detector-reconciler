"""Per-(node, condition_type) condition state machine.

States: UNKNOWN -> TRUE -> FALSE -> TRUE ...

Guarantees:
- Idempotent: duplicate reports (same event_id) are applied once.
- Monotonic in time: an event older than the last accepted transition is
  stale and ignored, so a late old event can never flip a recovered
  condition back to True.
"""

from typing import List, Optional, Tuple

from .events import ConditionStatus, ConditionType, ProblemEvent


class ConditionStateMachine:
    def __init__(self, node: str, condition_type: ConditionType) -> None:
        self.node = node
        self.condition_type = condition_type
        self.status = ConditionStatus.UNKNOWN
        self.last_transition_time = float("-inf")
        self.last_event_id = None  # type: Optional[str]
        self.reason = ""
        self.message = ""
        self._seen_event_ids = []  # type: List[str]

    def apply(self, event: ProblemEvent) -> Tuple[bool, bool]:
        """Apply an event.

        Returns (accepted, recovered): accepted is True when the event
        changed the machine; recovered is True when this event moved the
        condition out of True.
        """
        if event.event_id in self._seen_event_ids:
            return False, False
        if event.timestamp < self.last_transition_time:
            # Stale late-arriving event: ignore so it cannot resurrect a
            # recovered condition.
            return False, False

        recovered = (
            self.status == ConditionStatus.TRUE
            and event.status != ConditionStatus.TRUE
        )
        self._seen_event_ids.append(event.event_id)
        self.status = event.status
        self.last_transition_time = event.timestamp
        self.last_event_id = event.event_id
        self.reason = event.reason
        self.message = event.message
        return True, recovered

    def reset(self, timestamp: float) -> bool:
        """Reset to UNKNOWN (node reboot / rebuild).

        Returns True if the condition was True and therefore recovered.
        """
        recovered = self.status == ConditionStatus.TRUE
        self.status = ConditionStatus.UNKNOWN
        self.last_transition_time = timestamp
        self.last_event_id = None
        self.reason = ""
        self.message = ""
        return recovered
