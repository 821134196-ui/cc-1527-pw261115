"""Tests for the shared interval / drift / gap-zero kernel.

These semantics are the single definition of time intervals used by both the
offline cache and the alert engine, so they are locked down first.
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from metric_agent.intervals import (  # noqa: E402
    BucketAccumulator,
    CoverageMap,
    ClockCorrector,
    Interval,
    TimeGrid,
    classify_value_presence,
)
from metric_agent.scenario import (  # noqa: E402
    DRIFT_ANCHORS,
    T0_MS,
    device_ts_ms,
    true_ts_ms,
)

ORIGIN = 1_789_999_980_000  # same aligned origin as the recorded scenario
MIN = 60_000
TICK = 10_000


class TestInterval(unittest.TestCase):
    def test_half_open_boundaries(self):
        iv = Interval(1000, 2000)
        self.assertTrue(iv.contains(1000))       # left edge included
        self.assertTrue(iv.contains(1500))
        self.assertFalse(iv.contains(2000))      # right edge excluded
        self.assertFalse(iv.contains(999))
        self.assertEqual(iv.duration_ms, 1000)
        self.assertEqual(iv.key(), (1000, 2000))

    def test_invalid_interval_rejected(self):
        with self.assertRaises(ValueError):
            Interval(2000, 2000)
        with self.assertRaises(ValueError):
            Interval(3000, 2000)

    def test_overlap_and_intersection(self):
        a = Interval(0, 60)
        b = Interval(30, 90)
        c = Interval(60, 120)  # touches only at the half-open boundary
        self.assertTrue(a.overlaps(b))
        self.assertEqual(a.overlap(b), Interval(30, 60))
        self.assertFalse(a.overlaps(c))
        self.assertIsNone(a.overlap(c))  # [0,60) and [60,120) do not overlap


class TestTimeGrid(unittest.TestCase):
    def setUp(self):
        self.grid = TimeGrid(MIN, origin_ms=ORIGIN)

    def test_alignment_and_index(self):
        self.assertEqual(self.grid.index_of(ORIGIN), 0)
        self.assertEqual(self.grid.index_of(ORIGIN + MIN - 1), 0)
        self.assertEqual(self.grid.index_of(ORIGIN + MIN), 1)
        self.assertEqual(self.grid.bucket_start(ORIGIN + 65_000), ORIGIN + MIN)
        iv = self.grid.interval_at(ORIGIN + 300_000)
        self.assertEqual((iv.start_ms, iv.end_ms),
                         (ORIGIN + 300_000, ORIGIN + 360_000))

    def test_index_for_start_requires_alignment(self):
        self.assertEqual(self.grid.index_for_start(ORIGIN + 120_000), 2)
        with self.assertRaises(ValueError):
            self.grid.index_for_start(ORIGIN + 120_001)

    def test_intervals_between_uses_half_open_end(self):
        # [T0+10s, T0+70s): buckets containing start and end-1
        ivs = self.grid.intervals_between(ORIGIN + 10_000, ORIGIN + 70_000)
        self.assertEqual([iv.key() for iv in ivs],
                         [(ORIGIN, ORIGIN + MIN),
                          (ORIGIN + MIN, ORIGIN + 2 * MIN)])
        # Empty / inverted spans.
        self.assertEqual(self.grid.intervals_between(ORIGIN + 60_000,
                                                     ORIGIN + 60_000), [])
        self.assertEqual(self.grid.intervals_between(ORIGIN + 90_000,
                                                     ORIGIN + 10_000), [])

    def test_aligned_range(self):
        lo, hi = self.grid.aligned_range(ORIGIN + 10_000, ORIGIN + 70_000)
        self.assertEqual((lo, hi), (ORIGIN, ORIGIN + 2 * MIN))

    def test_bad_step(self):
        with self.assertRaises(ValueError):
            TimeGrid(0)
        with self.assertRaises(ValueError):
            TimeGrid(1.5)  # type: ignore[arg-type]


class TestClockCorrector(unittest.TestCase):
    def test_identity_until_first_anchor(self):
        c = ClockCorrector()
        self.assertEqual(c.correct(12345), 12345)

    def test_drift_segments_invert_fixture_model_exactly(self):
        """Each anchor segment must invert the fixture's drift formula for the
        true-time range it is active in.  The agent feeds anchors in stream
        order, so we advance the corrector segment by segment."""
        checks = [
            (0, [0, 1, 299, 300, 330, 640, 690, 849]),          # segment 1
            (1, [300, 700, 849]),                                # mid anchor, same rate
            (2, [850, 851, 1099, 1100, 1150, 1499]),             # NTP step + 0.1%
            (3, [1500, 1799, 1800]),                             # late anchor
        ]
        c = ClockCorrector()
        for anchor_idx, true_times in checks:
            a = DRIFT_ANCHORS[anchor_idx]
            c.observe_sync(node_ts_ms=device_ts_ms(a["true_s"]),
                           ref_ts_ms=true_ts_ms(a["true_s"]),
                           rate=a["rate"])
            for true_s in true_times:
                got = c.correct(device_ts_ms(float(true_s)))
                self.assertLessEqual(
                    abs(got - true_ts_ms(float(true_s))), 1,
                    msg=f"anchor={anchor_idx} true_s={true_s}: corrected {got} "
                        f"vs true {true_ts_ms(float(true_s))}")

    def test_stream_order_matches_agent_replay(self):
        """Walk the timeline in record order: anchors at their true second are
        applied before the samples at that same timestamp."""
        c = ClockCorrector()
        anchor_at = {int(a["true_s"]): a for a in DRIFT_ANCHORS}
        for true_s in range(0, 1801, 10):
            if true_s in anchor_at:
                a = anchor_at[true_s]
                c.observe_sync(node_ts_ms=device_ts_ms(a["true_s"]),
                               ref_ts_ms=true_ts_ms(a["true_s"]),
                               rate=a["rate"])
            got = c.correct(device_ts_ms(float(true_s)))
            self.assertLessEqual(abs(got - true_ts_ms(float(true_s))), 1,
                                 msg=f"stream true_s={true_s}")

    def test_backward_step_uses_active_segment(self):
        """After the NTP backward step the device clock repeats readings;
        a record processed after the step anchor is mapped with segment 2."""
        c = ClockCorrector()
        c.observe_sync(node_ts_ms=T0_MS + 5_000, ref_ts_ms=T0_MS, rate=1.003)
        # Step anchor at true 850s: device reads rel 827.55s.
        c.observe_sync(node_ts_ms=device_ts_ms(850),
                       ref_ts_ms=true_ts_ms(850), rate=1.001)
        # A post-step device reading for true 1100s must land on 1100s,
        # not on the pre-step 1.003 mapping (which would overshoot).
        got = c.correct(device_ts_ms(1100))
        self.assertEqual(got, true_ts_ms(1100))

    def test_rate_must_be_positive(self):
        c = ClockCorrector()
        with self.assertRaises(ValueError):
            c.observe_sync(0, 0, rate=0.0)


class TestAccumulatorAndPresence(unittest.TestCase):
    def test_empty_avg_is_none_not_zero(self):
        acc = BucketAccumulator(Interval(0, MIN))
        self.assertEqual(acc.count, 0)
        self.assertIsNone(acc.avg)
        self.assertFalse(acc.zero_seen)
        self.assertEqual(classify_value_presence(None, observed=False), "gap")

    def test_observed_zero_is_distinct(self):
        acc = BucketAccumulator(Interval(0, MIN))
        acc.add(0.0, 0)
        acc.add(0.0, TICK)
        self.assertEqual(acc.count, 2)
        self.assertEqual(acc.avg, 0.0)
        self.assertTrue(acc.zero_seen)
        self.assertTrue(acc.zero_observed)
        self.assertEqual(classify_value_presence(0.0, observed=True),
                         "observed_zero")
        self.assertEqual(classify_value_presence(2.0, observed=True),
                         "observed_nonzero")

    def test_mixed_zero_and_values(self):
        acc = BucketAccumulator(Interval(0, MIN))
        for v in (0.0, 0.0, 7.0, 0.0, 0.0, 0.0):
            acc.add(v)
        self.assertEqual(acc.count, 6)
        self.assertAlmostEqual(acc.avg, 7.0 / 6.0)
        self.assertEqual(acc.max, 7.0)
        self.assertEqual(acc.min, 0.0)
        self.assertTrue(acc.zero_seen)


class TestCoverageMap(unittest.TestCase):
    def test_missing_slots(self):
        grid = TimeGrid(TICK, origin_ms=0)
        cov = CoverageMap(grid)
        for t in (0, TICK, 2 * TICK, 4 * TICK, 5 * TICK):
            cov.add(t)
        expected = [i * TICK for i in range(6)]  # 0..50s
        missing = cov.missing_slots_at_times(expected)
        self.assertEqual(missing, [3 * TICK])  # the 30s slot is a gap

    def test_missing_grid_intervals(self):
        grid = TimeGrid(MIN, origin_ms=0)
        cov = CoverageMap(grid)
        cov.add(10_000)  # lands in bucket [0,60)
        missing = cov.missing_intervals(0, 180_000)
        self.assertEqual([iv.key() for iv in missing],
                         [(MIN, 2 * MIN), (2 * MIN, 3 * MIN)])


if __name__ == "__main__":
    unittest.main(verbosity=2)
