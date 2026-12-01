"""Deterministic replay: two roots, per-path delay, switch / join / leave.

Every copy the forwarder replicates is queued with an explicit arrival time, so
"which path wins" is a pure function of the scenario.  Results are compared
against an application-level expectation -- the logical stream positions
published while a receiver was subscribed -- which separates loss caused by the
hand-over strategy from delay races and from subscriber-driven churn.

Model of the stream
-------------------
Both sources publish the *same* logical stream.  The logical stream position
(``content``) at wall time ``t`` is ``t // emission_period`` for the whole
replay; each source numbers its own wire packets independently, so the new
source reuses the old source's sequence numbers.  Content is therefore the only
sound identity for delivery-time dedup, while ``(source, sequence)`` is the
identity for per-tree ingress dedup.

Loss model
----------
A leave (including the old-tree detach of a break-before-make switch) prunes the
port immediately: a copy that was replicated beforehand but reaches the host
after the prune is dropped as "detached".  This is what makes the hand-over
strategies differ:

* break-before-make loses every old-tree copy still in flight at the switch
  (~``old_delay`` stream positions);
* overlap loses only old-tree copies still in flight when the old tree is cut,
  i.e. ~``max(0, old_delay - overlap_ticks)`` positions, and the new tree's copy
  of the same content covers the rest.
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, Hashable, List, Tuple

from .forwarder import Forwarder, Payload


class Strategy(str, Enum):
    BREAK_BEFORE_MAKE = "break_before_make"
    OVERLAP = "overlap"


@dataclass(frozen=True)
class SwitchPlan:
    at: int
    targets: Tuple[Hashable, ...]
    strategy: Strategy
    overlap_ticks: int = 0

    def __post_init__(self) -> None:
        if self.strategy is Strategy.BREAK_BEFORE_MAKE and self.overlap_ticks:
            raise ValueError("break-before-make cannot have overlap_ticks")
        if self.strategy is Strategy.OVERLAP and self.overlap_ticks <= 0:
            raise ValueError("overlap strategy needs overlap_ticks > 0")


@dataclass
class Scenario:
    old_source: Hashable
    new_source: Hashable
    old_delay: int
    new_delay: int
    duration: int
    switch: SwitchPlan
    receivers: Tuple[Hashable, ...] = ("r0", "r1", "r2")
    emission_period: int = 1
    dedup_mode: str = "content"
    join_at: Dict[Hashable, int] = field(default_factory=dict)
    leave_at: Dict[Hashable, int] = field(default_factory=dict)
    rejoin_at: Dict[Hashable, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name, delay in (("old_delay", self.old_delay), ("new_delay", self.new_delay)):
            if delay < 0:
                raise ValueError(f"{name} must be >= 0")
        if self.emission_period <= 0:
            raise ValueError("emission_period must be > 0")
        if not 0 <= self.switch.at <= self.duration:
            raise ValueError("switch must occur inside the replay window")
        targets = set(self.switch.targets)
        if not targets <= set(self.receivers):
            raise ValueError("switch targets must be receivers")
        if targets != set(self.receivers):
            raise ValueError(
                "a source switch is group-wide: every receiver must be a target"
            )
        if self.dedup_mode not in ("content", "source_sequence", "none"):
            raise ValueError("dedup_mode must be content, source_sequence or none")


@dataclass
class ReceiverReport:
    expected: int = 0
    delivered: int = 0
    missed: int = 0
    duplicate_suppressed: int = 0
    duplicate_delivered: int = 0
    dropped_unsubscribed: int = 0
    dropped_detached: int = 0

    @property
    def duplicates(self) -> int:
        return self.duplicate_delivered


@dataclass
class Result:
    strategy: Strategy
    old_delay: int
    new_delay: int
    missed: int
    duplicated: int
    duplicate_suppressed: int
    delivered: int
    forward_table_peak: int
    forward_table_final: int
    membership_peak: int
    max_simultaneous_trees: int
    copies: int
    per_receiver: Dict[Hashable, ReceiverReport] = field(default_factory=dict)


class _Replay:
    OLD = "tree:old"
    NEW = "tree:new"

    def __init__(self, scenario: Scenario) -> None:
        self.s = scenario
        self.fwd = Forwarder()
        self.fwd.add_tree(self.OLD, scenario.old_source, f"ingress:{scenario.old_source}")
        self.fwd.add_tree(self.NEW, scenario.new_source, f"ingress:{scenario.new_source}")
        self.heap: List[Tuple[int, int, str, Tuple[Payload, Tuple[Hashable, ...]]]] = []
        self._order = 0
        self.table_peak = 0
        self.membership_peak = 0
        self.max_simultaneous = 0
        self.copies = 0

        for rid in scenario.receivers:
            self.fwd.add_receiver(rid, node=f"host:{rid}", dedup_mode=scenario.dedup_mode)

    # -- scheduling -------------------------------------------------------------

    def _emit(self, tree_id: str, sequence: int, content: int, now: int, delay: int) -> None:
        payload = self.fwd.ingress(tree_id, sequence, content)  # per-tree ingress dedup
        if payload is None:
            return
        members = self.fwd.copy(tree_id)
        if not members:
            return
        self.copies += len(members)
        self._order += 1
        heapq.heappush(self.heap, (now + delay, self._order, tree_id, (payload, members)))

    def _tree_for(self, t: int) -> str:
        return self.OLD if t < self.s.switch.at else self.NEW

    # -- main loop --------------------------------------------------------------

    def run(self) -> Result:
        s = self.s
        switch_at = s.switch.at
        overlap = s.switch.strategy is Strategy.OVERLAP
        overlap_end = switch_at + s.switch.overlap_ticks

        for rid in s.receivers:
            if s.join_at.get(rid, 0) == 0:
                self.fwd.join(rid, self.OLD)

        last_emit = s.duration - (s.duration % s.emission_period)
        max_t = last_emit + max(s.old_delay, s.new_delay) + 1

        for t in range(0, max_t + 1):
            # 1. local subscription churn (leave, then join/rejoin)
            for rid in s.receivers:
                if s.leave_at.get(rid) == t:
                    self.fwd.leave(rid)
                if s.join_at.get(rid) == t and t != 0:
                    self.fwd.join(rid, self._tree_for(t))
                if s.rejoin_at.get(rid) == t:
                    self.fwd.join(rid, self._tree_for(t))

            # 2. source hand-over.  A receiver that has left is not re-attached
            # by a group-wide switch; only live subscribers move.
            if t == switch_at:
                for rid in s.switch.targets:
                    receiver = self.fwd.receivers[rid]
                    if receiver.left:
                        continue
                    if overlap:
                        self.fwd.attach(rid, self.NEW)  # make before break
                    else:
                        self.fwd.detach(rid, self.OLD)
                        self.fwd.attach(rid, self.NEW)
            if overlap and t == overlap_end:
                for rid in s.switch.targets:
                    self.fwd.detach(rid, self.OLD)  # break

            # 3. emission: same content on both trees while overlapping
            if t <= s.duration and t % s.emission_period == 0:
                content = t // s.emission_period
                if t < switch_at:
                    self._emit(self.OLD, content, content, t, s.old_delay)
                else:
                    elapsed = t - switch_at
                    # New source restarts its own numbering at 0, reusing the
                    # old source's sequence space, but carries the same content.
                    self._emit(self.NEW, elapsed // s.emission_period, content, t, s.new_delay)
                if overlap and t < overlap_end:
                    self._emit(self.OLD, content, content, t, s.old_delay)

            # 4. deliver copies whose path delay has elapsed
            while self.heap and self.heap[0][0] <= t:
                _, _, tree_id, (payload, members) = heapq.heappop(self.heap)
                self.fwd.deliver(tree_id, members, payload, t)

            self.table_peak = max(self.table_peak, self.fwd.table_entries())
            self.membership_peak = max(self.membership_peak, self.fwd.membership_entries())
            self.max_simultaneous = max(
                self.max_simultaneous,
                max((len(r.trees) for r in self.fwd.receivers.values()), default=0),
            )

        return self._finish()

    # -- expectation ------------------------------------------------------------

    def _eligible(self, rid: Hashable, emit_t: int) -> bool:
        s = self.s
        if emit_t < s.join_at.get(rid, 0):
            return False
        left_at = s.leave_at.get(rid)
        if left_at is not None and emit_t >= left_at:
            return False
        rejoined_at = s.rejoin_at.get(rid)
        if rejoined_at is not None and emit_t < rejoined_at:
            return False
        return True

    def _expected_contents(self, rid: Hashable) -> set:
        """Logical stream positions published while ``rid`` was subscribed."""
        s = self.s
        return {
            t // s.emission_period
            for t in range(0, s.duration + 1, s.emission_period)
            if self._eligible(rid, t)
        }

    def _finish(self) -> Result:
        per_receiver: Dict[Hashable, ReceiverReport] = {}
        missed = duplicated = suppressed = delivered = 0
        for rid in self.s.receivers:
            receiver = self.fwd.receivers[rid]
            expected = self._expected_contents(rid)
            got = receiver.delivered_contents
            report = ReceiverReport(
                expected=len(expected),
                delivered=len(expected & got),
                missed=len(expected - got),
                duplicate_suppressed=receiver.duplicate_suppressed,
                duplicate_delivered=receiver.duplicate_delivered,
                dropped_unsubscribed=receiver.dropped_unsubscribed,
                dropped_detached=receiver.dropped_detached,
            )
            per_receiver[rid] = report
            missed += report.missed
            duplicated += report.duplicate_delivered
            suppressed += report.duplicate_suppressed
            delivered += report.delivered
        return Result(
            strategy=self.s.switch.strategy,
            old_delay=self.s.old_delay,
            new_delay=self.s.new_delay,
            missed=missed,
            duplicated=duplicated,
            duplicate_suppressed=suppressed,
            delivered=delivered,
            forward_table_peak=self.table_peak,
            forward_table_final=self.fwd.table_entries(),
            membership_peak=self.membership_peak,
            max_simultaneous_trees=self.max_simultaneous,
            copies=self.copies,
            per_receiver=per_receiver,
        )


def simulate(scenario: Scenario) -> Result:
    return _Replay(scenario).run()
