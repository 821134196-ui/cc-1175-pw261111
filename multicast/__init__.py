"""Local multicast forwarder with source switching and concurrent join/leave.

The forwarder keeps one tree per source.  During a short hand-over a receiver
may sit on both trees at once; delivery-time dedup on the logical content then
guarantees the same payload is never handed up twice, while per-tree ingress
dedup keeps a duplicated ingress packet from being replicated twice on the same
tree.  Leaves only touch the leaving receiver's membership, so one subscriber's
exit cannot disturb the others.  ``multicast.model`` replays scenarios that
exercise all of this.
"""

from .forwarder import (
    DeliveryOutcome,
    Forwarder,
    IngressKey,
    Payload,
    Receiver,
    Tree,
)
from .model import ReceiverReport, Result, Scenario, Strategy, SwitchPlan, simulate

__all__ = [
    "DeliveryOutcome",
    "Forwarder",
    "IngressKey",
    "Payload",
    "Receiver",
    "ReceiverReport",
    "Result",
    "Scenario",
    "Strategy",
    "SwitchPlan",
    "Tree",
    "simulate",
]
