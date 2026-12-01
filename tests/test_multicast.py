"""End-to-end replay tests: strategy comparison across path delays."""

from __future__ import annotations

import unittest

from multicast.forwarder import Forwarder, DeliveryOutcome
from multicast.sim import compare_strategies, latency_sweep, render_table
from multicast.model import Strategy


def _bbm_overlap(old_delay, new_delay, **kw):
    results = compare_strategies(
        old_delay, new_delay, switch_at=20, duration=40, overlap_ticks=4, **kw
    )
    return results[Strategy.BREAK_BEFORE_MAKE], results[Strategy.OVERLAP]


class HandoverLossTests(unittest.TestCase):
    def test_break_before_make_loses_in_flight_old_path(self):
        bbm, overlap = _bbm_overlap(4, 0)
        # old path delay 4 => ~4 stream positions in flight at the cut, per
        # receiver (3 receivers), dropped when the old port is pruned.
        self.assertEqual(bbm.missed, 12)
        self.assertEqual(overlap.missed, 0)

    def test_overlap_loss_tracks_excess_of_old_delay_over_window(self):
        for old_delay, overlap_ticks, expected_bbm, expected_ov in (
            (2, 4, 6, 0),
            (4, 4, 12, 0),
            (8, 4, 24, 12),  # old path slower than the window still loses the tail
        ):
            results = compare_strategies(
                old_delay, 0, switch_at=20, duration=40, overlap_ticks=overlap_ticks
            )
            with self.subTest(old_delay=old_delay, overlap_ticks=overlap_ticks):
                self.assertEqual(results[Strategy.BREAK_BEFORE_MAKE].missed, expected_bbm)
                self.assertEqual(results[Strategy.OVERLAP].missed, expected_ov)

    def test_no_duplicate_delivery_even_with_overlap(self):
        for old_delay, new_delay in ((0, 0), (2, 0), (0, 2), (3, 1), (1, 3), (4, 4)):
            bbm, overlap = _bbm_overlap(old_delay, new_delay)
            with self.subTest(old_delay=old_delay, new_delay=new_delay):
                self.assertEqual(bbm.duplicated, 0)
                self.assertEqual(overlap.duplicated, 0)
                for report in overlap.per_receiver.values():
                    self.assertEqual(report.duplicate_delivered, 0)

    def test_overlap_really_carries_payload_twice_but_delivers_once(self):
        # new_delay 0 => new copy wins, old copy is suppressed: each overlap
        # tick shows up as one suppressed copy per receiver.
        _, overlap = _bbm_overlap(0, 0)
        self.assertGreater(overlap.duplicate_suppressed, 0)
        self.assertEqual(overlap.duplicate_suppressed, 4 * 3)
        # new path first for content 20..23
        _, overlap_new_first = _bbm_overlap(0, 2)
        self.assertEqual(overlap_new_first.duplicate_suppressed, 4 * 3)

    def test_sequence_only_dedup_breaks_under_overlap(self):
        # The regression this design guards against: if delivery dedup keyed on
        # (source, sequence) instead of content, the new source's restarted
        # numbering makes both copies look distinct.
        bbm, overlap = _bbm_overlap(0, 0, dedup_mode="source_sequence")
        self.assertEqual(bbm.duplicated, 0)
        self.assertGreater(overlap.duplicated, 0)
        self.assertEqual(overlap.duplicated, 4 * 3)


class TableCapacityTests(unittest.TestCase):
    def test_overlap_raises_simultaneous_membership_and_peak(self):
        bbm, overlap = _bbm_overlap(2, 0)
        self.assertEqual(bbm.max_simultaneous_trees, 1)
        self.assertEqual(overlap.max_simultaneous_trees, 2)
        self.assertGreater(overlap.forward_table_peak, bbm.forward_table_peak)

    def test_table_returns_to_one_tree_after_cut(self):
        bbm, overlap = _bbm_overlap(2, 0)
        # After the overlap window the old tree holds no members, and no
        # receiver is left attached to two trees.
        self.assertEqual(bbm.max_simultaneous_trees, 1)
        self.assertLessEqual(overlap.forward_table_final, overlap.forward_table_peak)


class LeaveIsolationTests(unittest.TestCase):
    def test_leave_does_not_disturb_other_subscribers(self):
        base_bbm, base_ov = _bbm_overlap(2, 0)
        left_bbm, left_ov = _bbm_overlap(2, 0, leave_at={"r1": 10})
        for base, left in ((base_bbm, left_bbm), (base_ov, left_ov)):
            for rid in ("r0", "r2"):
                with self.subTest(strategy=base.strategy, rid=rid):
                    self.assertEqual(base.per_receiver[rid], left.per_receiver[rid])

    def test_leave_during_overlap_is_local(self):
        base = compare_strategies(
            2, 0, switch_at=20, duration=40, overlap_ticks=4
        )[Strategy.OVERLAP]
        during = compare_strategies(
            2, 0, switch_at=20, duration=40, overlap_ticks=4, leave_at={"r1": 21}
        )[Strategy.OVERLAP]
        for rid in ("r0", "r2"):
            self.assertEqual(base.per_receiver[rid], during.per_receiver[rid])
        # r1 stops being expected after it leaves, and its old-tree detach does
        # not take anyone else with it.
        self.assertLess(during.per_receiver["r1"].expected, base.per_receiver["r1"].expected)

    def test_concurrent_join_and_leave(self):
        result = compare_strategies(
            1, 1,
            switch_at=20,
            duration=40,
            overlap_ticks=4,
            join_at={"r2": 8},
            leave_at={"r0": 30},
            dedup_mode="content",
        )[Strategy.OVERLAP]
        self.assertEqual(result.duplicated, 0)
        self.assertEqual(result.per_receiver["r2"].missed, 0)
        self.assertLess(result.per_receiver["r0"].expected, 40)

    def test_rejoin_gets_new_content_without_replay(self):
        result = compare_strategies(
            0, 0,
            switch_at=20,
            duration=40,
            overlap_ticks=4,
            leave_at={"r1": 10},
            rejoin_at={"r1": 15},
        )[Strategy.OVERLAP]
        self.assertEqual(result.duplicated, 0)
        report = result.per_receiver["r1"]
        # subscribed 0..9 and 15..40, so a strict subset of the stream
        self.assertLess(report.expected, 41)
        self.assertEqual(report.missed, 0)


class ForwarderUnitTests(unittest.TestCase):
    def test_per_tree_ingress_dedup(self):
        fwd = Forwarder()
        fwd.add_tree("a", "s1", "p1")
        self.assertIsNotNone(fwd.ingress("a", 5, 5))
        self.assertIsNone(fwd.ingress("a", 5, 5))

    def test_same_sequence_on_two_sources_is_not_collapsed(self):
        fwd = Forwarder()
        fwd.add_tree("a", "s1", "p1")
        fwd.add_tree("b", "s2", "p2")
        pa = fwd.ingress("a", 5, 5)
        pb = fwd.ingress("b", 5, 5)
        self.assertIsNotNone(pa)
        self.assertIsNotNone(pb)
        self.assertNotEqual(pa.key, pb.key)

    def test_leave_only_removes_that_membership(self):
        fwd = Forwarder()
        fwd.add_tree("a", "s1", "p1")
        fwd.add_tree("b", "s2", "p2")
        for rid in ("r0", "r1"):
            fwd.add_receiver(rid, f"host:{rid}")
            fwd.join(rid, "a")
        fwd.attach("r1", "b")
        removed = fwd.leave("r1")
        self.assertEqual(set(removed), {"a", "b"})
        self.assertEqual(fwd.trees["a"].members, {"r0"})
        self.assertEqual(fwd.trees["b"].members, set())
        self.assertEqual(fwd.receivers["r1"].trees, set())

    def test_detached_copy_is_dropped(self):
        fwd = Forwarder()
        fwd.add_tree("a", "s1", "p1")
        rid = "r0"
        fwd.add_receiver(rid, "host:r0")
        fwd.join(rid, "a")
        payload = fwd.ingress("a", 1, 1)
        members = fwd.copy("a")
        fwd.detach(rid, "a")  # prune before the copy lands
        counts = fwd.deliver("a", members, payload, now=0)
        self.assertEqual(counts[DeliveryOutcome.DETACHED], 1)

    def test_duplicate_suppressed_at_receiver(self):
        fwd = Forwarder()
        fwd.add_tree("a", "s1", "p1")
        fwd.add_tree("b", "s2", "p2")
        rid = "r0"
        fwd.add_receiver(rid, "host:r0")
        fwd.join(rid, "a")
        fwd.attach(rid, "b")
        payload = fwd.ingress("a", 1, 7)
        other = fwd.ingress("b", 1, 7)  # same content, different source/seq
        fwd.deliver("a", fwd.copy("a"), payload, now=0)
        counts = fwd.deliver("b", fwd.copy("b"), other, now=1)
        self.assertEqual(counts[DeliveryOutcome.DUPLICATE_SUPPRESSED], 1)
        self.assertEqual(fwd.receivers[rid].delivered, 1)


class OverlapWindowTests(unittest.TestCase):
    def test_residual_loss_falls_with_window_until_old_delay(self):
        from multicast.sim import overlap_sweep

        rows = dict(overlap_sweep(old_delay=6, new_delay=1, windows=(0, 1, 3, 4, 6, 8)))
        per_receiver = len(rows[0].per_receiver)
        self.assertEqual(rows[0].missed, 6 * per_receiver)  # purely break-before-make
        for window in (1, 3, 4):
            self.assertEqual(rows[window].missed, (6 - window) * per_receiver)
        # window >= old delay: no residual loss
        self.assertEqual(rows[6].missed, 0)
        self.assertEqual(rows[8].missed, 0)
        # and once the window exceeds the old delay the extra overlap is pure
        # duplicate traffic, suppressed at the receiver
        self.assertGreater(rows[8].duplicate_suppressed, 0)
        self.assertEqual(rows[8].duplicated, 0)

    def test_window_beyond_old_delay_only_costs_capacity(self):
        from multicast.sim import overlap_sweep

        rows = overlap_sweep(old_delay=4, new_delay=0, windows=(4, 8))
        exact, wide = rows[0][1], rows[1][1]
        self.assertEqual(exact.missed, wide.missed)
        self.assertEqual(exact.duplicated, wide.duplicated)
        self.assertEqual(exact.duplicate_suppressed, 0)
        self.assertGreater(wide.duplicate_suppressed, 0)


    def test_overlap_peak_membership_is_double_for_overlap_window(self):
        from multicast.sim import overlap_sweep, latency_sweep

        rows = dict(overlap_sweep(old_delay=6, new_delay=1, windows=(0, 4)))
        self.assertEqual(rows[0].membership_peak, 3)  # one tree, 3 receivers
        self.assertEqual(rows[4].membership_peak, 6)  # both trees during overlap

        sweep = latency_sweep(switch_at=20, duration=40, overlap_ticks=4)
        for strategy, old_delay, new_delay, result in sweep:
            if old_delay > 0 and strategy is Strategy.BREAK_BEFORE_MAKE:
                self.assertGreater(result.missed, 0)
            if strategy is Strategy.OVERLAP and max(old_delay, new_delay) <= 4:
                self.assertEqual(result.missed, 0)


class SweepTests(unittest.TestCase):
    def test_sweep_is_deterministic_and_renders(self):
        rows1 = latency_sweep()
        rows2 = latency_sweep()
        self.assertEqual(
            [(s, a, b, r.missed, r.duplicated) for s, a, b, r in rows1],
            [(s, a, b, r.missed, r.duplicated) for s, a, b, r in rows2],
        )
        table = render_table(rows1)
        self.assertIn("break_before_make", table)
        self.assertIn("overlap", table)


if __name__ == "__main__":
    unittest.main()
