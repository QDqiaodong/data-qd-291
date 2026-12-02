import os
import sqlite3
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from tiers import (
    ExportAckError, ExportBusy, ExportConflict, ExportOverflow,
    Sample, SealedBucket, Series, Summary,
)


def _page_fields(page):
    return page.number, page.start, page.end, page.kind, page.samples, page.summary


class ExportValidationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.path = Path(self._tmp.name) / 'series.db'
        self.series = Series(self.path, 10)

    def tearDown(self):
        self._tmp.cleanup()

    def test_start_validates_arguments(self):
        bad = [
            ('', 0, 10), ('x' * 49, 0, 10), ('bad id', 0, 10), ('é', 0, 10),
            (1, 0, 10), (None, 0, 10),
        ]
        for export_id, start, end in bad:
            with self.assertRaises(ValueError):
                self.series.start_export(export_id, start, end)
        for start, end in ((5, 5), (10, 0), (-10, 0), (0, 10**30), (0, 10**18 * 4096)):
            with self.assertRaises(ValueError):
                self.series.start_export('ok', start, end)
        for limit in (0, 65, True, False, 1.0, '8'):
            with self.assertRaises(ValueError):
                self.series.start_export('ok', 0, 10, page_limit=limit)
        # Boundary width and 4096 bucket cap.
        with self.assertRaises(ValueError):
            self.series.start_export('ok', 5, 10)
        self.assertEqual(self.series.start_export('ok', 0, 10 * 4096), 0)
        with self.assertRaises(ValueError):
            self.series.start_export('big', 0, 10 * 4097)

    def test_start_is_idempotent_and_conflicts(self):
        self.assertEqual(self.series.start_export('a', 0, 20), 0)
        self.assertEqual(self.series.start_export('a', 0, 20), 0)
        with self.assertRaises(ExportConflict):
            self.series.start_export('a', 0, 30)
        with self.assertRaises(ExportConflict):
            self.series.start_export('a', 0, 20, page_limit=8)
        # A conflicting call leaves the original progress untouched.
        self.assertEqual(self.series.start_export('a', 0, 20), 0)

    def test_busy_limit_counts_finished_exports(self):
        for index in range(8):
            self.series.start_export('e%d' % index, 0, 10)
        with self.assertRaises(ExportBusy):
            self.series.start_export('ninth', 0, 10)
        # Retrying an existing id is fine even when full.
        self.assertEqual(self.series.start_export('e0', 0, 10), 0)
        self.series.next_export('e0')
        self.series.ack_export('e0', 1)
        self.assertIsNone(self.series.next_export('e0'))
        with self.assertRaises(ExportBusy):
            self.series.start_export('ninth', 0, 10)
        self.series.close_export('e1')
        self.assertEqual(self.series.start_export('ninth', 0, 10), 0)

    def test_unknown_and_bad_ack_inputs(self):
        with self.assertRaises(KeyError):
            self.series.next_export('missing')
        with self.assertRaises(KeyError):
            self.series.ack_export('missing', 1)
        with self.assertRaises(ValueError):
            self.series.ack_export('missing', 0)
        with self.assertRaises(ValueError):
            self.series.ack_export('missing', -1)
        with self.assertRaises(ValueError):
            self.series.ack_export('missing', True)
        with self.assertRaises(ValueError):
            self.series.ack_export('missing', 2**63)
        with self.assertRaises(ValueError):
            self.series.close_export('bad id')
        with self.assertRaises(ValueError):
            self.series.next_export(7)

    def test_close_is_idempotent_and_frees_slot(self):
        self.series.start_export('a', 0, 10)
        self.series.close_export('a')
        self.series.close_export('a')
        with self.assertRaises(KeyError):
            self.series.next_export('a')
        self.assertEqual(self.series.start_export('a', 0, 20), 0)


class ExportPageTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.path = Path(self._tmp.name) / 'series.db'
        self.series = Series(self.path, 10)

    def tearDown(self):
        self._tmp.cleanup()

    def test_raw_pages_limit_and_replay(self):
        for tick, value in ((1, 5), (3, 6), (7, 7), (10, 8), (18, 9)):
            self.series.put(tick, value)
        self.assertEqual(self.series.start_export('a', 0, 20, page_limit=2), 0)
        page = self.series.next_export('a')
        self.assertEqual(_page_fields(page),
                         (1, 0, 4, 'raw', (Sample(1, 5), Sample(3, 6)), None))
        self.assertEqual(self.series.next_export('a'), page)
        self.assertEqual(self.series.ack_export('a', 1), 4)
        self.assertEqual(self.series.ack_export('a', 1), 4)
        page = self.series.next_export('a')
        self.assertEqual(_page_fields(page), (2, 4, 10, 'raw', (Sample(7, 7),), None))
        self.assertEqual(self.series.ack_export('a', 2), 10)
        page = self.series.next_export('a')
        self.assertEqual(_page_fields(page),
                         (3, 10, 20, 'raw', (Sample(10, 8), Sample(18, 9)), None))
        self.assertEqual(self.series.ack_export('a', 3), 20)
        self.assertIsNone(self.series.next_export('a'))
        with self.assertRaises(ExportAckError):
            self.series.ack_export('a', 2)

    def test_exactly_page_limit_is_not_truncated(self):
        # The spec says "more points" force a truncated page; with exactly
        # page_limit points the whole remainder is delivered and the page
        # covers the bucket end.
        for tick, value in ((1, 5), (4, 6), (7, 7)):
            self.series.put(tick, value)
        self.series.start_export('a', 0, 10, page_limit=3)
        page = self.series.next_export('a')
        self.assertEqual(_page_fields(page), (1, 0, 10, 'raw', (
            Sample(1, 5), Sample(4, 6), Sample(7, 7)), None))
        self.assertEqual(self.series.ack_export('a', 1), 10)
        self.assertIsNone(self.series.next_export('a'))

    def test_late_write_does_not_extend_delivered_page(self):
        for tick, value in ((1, 5), (3, 6), (5, 7)):
            self.series.put(tick, value)
        self.series.start_export('a', 0, 10, page_limit=2)
        page = self.series.next_export('a')
        self.assertEqual(_page_fields(page), (1, 0, 4, 'raw', (Sample(1, 5), Sample(3, 6)), None))
        self.series.put(1, 99)
        self.series.put(2, 42)
        self.assertEqual(self.series.next_export('a'), page)
        self.assertEqual(self.series.ack_export('a', 1), 4)
        page = self.series.next_export('a')
        self.assertEqual(_page_fields(page), (2, 4, 10, 'raw', (Sample(5, 7),), None))

    def test_wrong_ack_keeps_pending_page(self):
        self.series.put(1, 5)
        self.series.start_export('a', 0, 20, page_limit=1)
        page = self.series.next_export('a')
        with self.assertRaises(ExportAckError):
            self.series.ack_export('a', 2)
        with self.assertRaises(ExportAckError):
            self.series.ack_export('a', 3)
        self.assertEqual(self.series.next_export('a'), page)

    def test_pending_page_survives_new_instance(self):
        self.series.put(2, 4)
        self.series.start_export('a', 0, 10, page_limit=1)
        page = self.series.next_export('a')
        self.assertEqual(_page_fields(page), (1, 0, 10, 'raw', (Sample(2, 4),), None))
        self.series = Series(self.path, 10)
        self.assertEqual(self.series.next_export('a'), page)
        self.assertEqual(self.series.ack_export('a', 1), 10)

    def test_ack_retry_after_next_page_ready(self):
        # Retrying the last successful acknowledgement returns its right edge
        # even though the following page is now pending.
        self.series.put(1, 5)
        self.series.put(3, 6)
        self.series.put(5, 7)
        self.series.start_export('a', 0, 10, page_limit=2)
        first = self.series.next_export('a')
        self.assertEqual(self.series.ack_export('a', 1), 4)
        second = self.series.next_export('a')
        self.assertEqual(self.series.ack_export('a', 1), 4)
        self.assertEqual(self.series.next_export('a'), second)
        self.assertEqual(second.start, 4)
        with self.assertRaises(ExportAckError):
            self.series.ack_export('a', 3)
        self.assertEqual(self.series.next_export('a'), second)

    def test_empty_first_page_advances(self):
        # An export that starts in a sealed empty bucket still moves forward.
        self.series.start_export('a', 10, 30, page_limit=4)
        page = self.series.next_export('a')
        self.assertEqual(_page_fields(page), (1, 10, 20, 'empty', (), None))
        self.assertEqual(self.series.ack_export('a', 1), 20)
        page = self.series.next_export('a')
        self.assertEqual(_page_fields(page), (2, 20, 30, 'empty', (), None))
        self.assertEqual(self.series.ack_export('a', 2), 30)
        self.assertIsNone(self.series.next_export('a'))


def _vacuum_size(path):
    with sqlite3.connect(path) as db:
        db.execute('VACUUM')
    return os.path.getsize(path)


class CompactionAcrossExportTests(unittest.TestCase):
    """Two resumable cursors straddle compaction of their shared bucket."""

    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.path = Path(self._tmp.name) / 'series.db'
        self.series = Series(self.path, 10)

    def tearDown(self):
        self._tmp.cleanup()

    def test_compaction_between_two_cursors(self):
        # Bucket 0 (width 10) holds tick 0 = -(2^63)+1, tick 2 = 2^62,
        # tick 4 = 2^62, tick 5 = -(2^62)-1, ticks 6-9 = 0.  The total stays
        # legal at every partial-sum step of the compaction.
        # alpha's first page delivers ticks 0, 2, 4 (page_limit 3), so its
        # cursor rests at 5.  beta's first page delivers tick 0 only.
        # The points alpha would still owe (5..9) fit, and beta's own
        # remainder (1..9) fits; the segment strictly between the cursors
        # (ticks 1..4) is the one straddling the oversize region.
        tick0 = -(2**63) + 1
        vals = {0: tick0, 2: 2**62, 4: 2**62, 5: -(2**62) - 1,
                6: 0, 7: 0, 8: 0, 9: 0}
        for tick, value in vals.items():
            self.series.put(tick, value)
        self.series.put(10, 2**63 - 1)  # bucket 1, deliberately too large
        self.series.put(11, 1)

        self.assertEqual(self.series.start_export('alpha', 0, 20, page_limit=3), 0)
        alpha_page = self.series.next_export('alpha')
        self.assertEqual(_page_fields(alpha_page), (1, 0, 5, 'raw', (
            Sample(0, tick0), Sample(2, 2**62), Sample(4, 2**62)), None))
        self.assertEqual(self.series.ack_export('alpha', 1), 5)

        self.assertEqual(self.series.start_export('beta', 0, 10, page_limit=1), 0)
        beta_page = self.series.next_export('beta')
        self.assertEqual(_page_fields(beta_page), (1, 0, 1, 'raw', (Sample(0, tick0),), None))

        # The other bucket's full-bucket aggregate overflows first.  Compaction
        # rolls back completely: raw points, watermark and both exports hold.
        with self.assertRaises(sqlite3.OperationalError):
            self.series.compact(20)
        self.assertEqual(self.series.read(0, 10), ((), tuple(
            Sample(tick, vals[tick]) for tick in sorted(vals))))
        self.assertEqual(self.series.start_export('alpha', 0, 20, page_limit=3), 5)
        self.assertEqual(self.series.next_export('beta'), beta_page)

        # Fix the other bucket and add a tick (1) that falls *inside* alpha's
        # delivered page range, then recompact successfully.
        self.series.put(10, 0)
        self.series.put(11, 0)
        self.series.put(1, 0)
        self.assertEqual(self.series.compact(20), 11)

        # beta's pending raw page remains replayable from a brand-new instance
        # and then acknowledges normally.
        self.series = Series(self.path, 10)
        self.assertEqual(self.series.next_export('beta'), beta_page)
        self.assertEqual(self.series.ack_export('beta', 1), 1)

        # alpha resumes from 5.  Its tail summary comes from this sealing
        # compaction, so the late tick 1 (before its cursor) is excluded.
        alpha_tail = self.series.next_export('alpha')
        self.assertEqual(_page_fields(alpha_tail), (2, 5, 10, 'summary', (), Summary(
            5, 5, -(2**62) - 1, -(2**62) - 1, 0)))
        self.assertEqual(self.series.start_export('alpha', 0, 20, page_limit=3), 5)
        self.assertEqual(self.series.ack_export('alpha', 2), 10)
        # Then bucket 1, whose ordinary full summary is legal after the fix.
        bucket = self.series.next_export('alpha')
        self.assertEqual(_page_fields(bucket), (3, 10, 20, 'summary', (), Summary(10, 2, 0, 0, 0)))
        self.assertEqual(self.series.ack_export('alpha', 3), 20)
        self.assertIsNone(self.series.next_export('alpha'))

        # beta resumes from 1 with the exact tail of bucket 0 and finishes.
        # That tail includes the late tick 1 (on its right edge) and the
        # rewritten tick 1 value only through the real points.
        beta_tail = self.series.next_export('beta')
        self.assertEqual(_page_fields(beta_tail), (2, 1, 10, 'summary', (), Summary(
            1, 8, 2**62 - 1, -(2**62) - 1, 2**62)))
        # Retrying beta's last ack returns the same right edge, and a bogus
        # page number neither advances progress nor disturbs the pending page.
        self.assertEqual(self.series.ack_export('beta', 1), 1)
        self.assertEqual(self.series.ack_export('beta', 2), 10)
        self.assertEqual(self.series.ack_export('beta', 2), 10)
        self.assertIsNone(self.series.next_export('beta'))

        # Ordinary same-bucket full summary agrees with the delivered parts.
        (summary,) = self.series.read(0, 10)[0]
        self.assertEqual(summary, Summary(0, 9, -(2**62), -(2**63) + 1, 2**62))
        # Closing alpha releases its slot; beta can still finish afterwards.
        self.series.close_export('alpha')
        self.assertIsNone(self.series.next_export('beta'))

    def test_overflow_export_is_isolated(self):
        # Bucket 0's whole total is legal, but the remainder from alpha's
        # cursor (tick 3 onward) is not.  ExportOverflow must stay local.
        vals = {0: 2**63 - 1, 1: 0, 2: 0, 3: 0, 4: 0,
                5: -(2**62) - 1, 6: 0, 7: 0, 8: -(2**62), 9: -(2**62)}
        for tick, value in vals.items():
            self.series.put(tick, value)
        self.series.put(10, 1)

        self.assertEqual(self.series.start_export('alpha', 0, 20, page_limit=3), 0)
        page = self.series.next_export('alpha')
        self.assertEqual(_page_fields(page), (1, 0, 3, 'raw', (
            Sample(0, 2**63 - 1), Sample(1, 0), Sample(2, 0)), None))
        self.assertEqual(self.series.ack_export('alpha', 1), 3)
        self.assertLess(sum(vals[t] for t in range(3, 10)), -(2**63))
        bucket_total = sum(vals.values())
        self.assertLessEqual(bucket_total, 2**63 - 1)
        self.assertGreaterEqual(bucket_total, -(2**63))
        self.assertEqual(self.series.compact(10), 10)

        # A separate export from the bucket start gets the ordinary legal
        # full-bucket summary, unaffected by alpha's tail overflow.
        self.series.start_export('gamma', 0, 10, page_limit=1)
        gamma_page = self.series.next_export('gamma')
        self.assertEqual(_page_fields(gamma_page), (1, 0, 10, 'summary', (), Summary(
            0, 10, bucket_total, -(2**62) - 1, 2**63 - 1)))
        self.assertEqual(self.series.ack_export('gamma', 1), 10)
        self.assertIsNone(self.series.next_export('gamma'))

        # alpha's whole-tail page reports ExportOverflow in place and stably.
        with self.assertRaises(ExportOverflow):
            self.series.next_export('alpha')
        with self.assertRaises(ExportOverflow):
            self.series.next_export('alpha')
        self.assertEqual(self.series.start_export('alpha', 0, 20, page_limit=3), 3)

        # read() still returns the full summary; sealed writes are rejected;
        # new raw points remain readable; empty buckets confirm coverage.
        self.assertEqual(self.series.read(0, 10), ((Summary(
            0, 10, bucket_total, -(2**62) - 1, 2**63 - 1),), ()))
        with self.assertRaises(SealedBucket):
            self.series.put(3, 99)
        self.series.put(11, 5)
        self.assertEqual(self.series.read(10, 20), ((), (Sample(10, 1), Sample(11, 5))))

        self.series.start_export('empty', 20, 40, page_limit=8)
        first_empty = self.series.next_export('empty')
        self.assertEqual(_page_fields(first_empty), (1, 20, 30, 'empty', (), None))
        self.assertEqual(self.series.ack_export('empty', 1), 30)
        second_empty = self.series.next_export('empty')
        self.assertEqual(_page_fields(second_empty), (2, 30, 40, 'empty', (), None))
        self.assertEqual(self.series.ack_export('empty', 2), 40)
        self.assertIsNone(self.series.next_export('empty'))

        # alpha can just be closed; the others are unaffected.
        self.series.close_export('alpha')
        self.assertEqual(self.series.read(0, 10), ((Summary(
            0, 10, bucket_total, -(2**62) - 1, 2**63 - 1),), ()))

def _seed_raw(path, width, values):
    """Bulk-load raw points without going through Series.put (setup only)."""
    with sqlite3.connect(path) as db:
        db.executemany('INSERT INTO raw VALUES (?,?)', enumerate(values))


class ExportResourceTests(unittest.TestCase):
    def test_bounded_memory_and_disk(self):
        import random
        rng = random.Random(7)
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'series.db'
            width = 12288
            series = Series(path, width)
            # Pairs with equal magnitude and alternating sign keep the bucket
            # sum small; each value is a signed 62-bit random magnitude.
            magnitudes = [rng.randrange(1, 2**62) for _ in range(width // 2)]
            values = []
            for magnitude in magnitudes:
                values.extend((magnitude, -magnitude))
            _seed_raw(path, width, values)

            tracemalloc.start()
            series.start_export('dense', 0, width, page_limit=8)
            page = series.next_export('dense')
            _, peak_start = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            self.assertLess(peak_start, 512 * 1024)
            self.assertEqual(_page_fields(page)[:4], (1, 0, 8, 'raw'))
            self.assertEqual(page.samples, tuple(Sample(t, values[t]) for t in range(8)))

            tracemalloc.start()
            removed = series.compact(width)
            _, peak_compact = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            self.assertLess(peak_compact, 512 * 1024)
            self.assertEqual(removed, width)

            # The pending page replays byte-for-byte after sealing.
            self.assertEqual(series.next_export('dense'), page)
            self.assertEqual(series.ack_export('dense', 1), 8)
            tail = series.next_export('dense')
            self.assertEqual(_page_fields(tail)[:4], (2, 8, width, 'summary'))
            remaining = values[8:]
            self.assertEqual(tail.summary.count, len(remaining))
            self.assertEqual(tail.summary.total, sum(remaining))
            self.assertEqual(tail.summary.low, min(remaining))
            self.assertEqual(tail.summary.high, max(remaining))
            self.assertEqual(series.ack_export('dense', 2), width)
            self.assertIsNone(series.next_export('dense'))

            # VACUUM while the export is still open versus after closing it.
            size_open = _vacuum_size(path)
            series.close_export('dense')
            size_closed = _vacuum_size(path)
            self.assertLessEqual(size_open - size_closed, 32 * 1024)
            self.assertLessEqual(size_closed - size_open, 32 * 1024)

            # One full-bucket summary and no export history: same footprint.
            control = Path(tmp) / 'control.db'
            other = Series(control, width)
            _seed_raw(control, width, values)
            other.compact(width)
            size_control = _vacuum_size(control)
            self.assertLessEqual(size_closed - size_control, 32 * 1024)

    def test_sixty_two_bit_random_pairs(self):
        import random
        rng = random.Random(1234)
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'series.db'
            width = 12
            series = Series(path, width)
            # Six pairs of equal magnitude and alternating sign, plus a lone
            # marker at tick 1.
            pairs = []
            for index in range(6):
                magnitude = rng.randrange(1, 2**62)
                sign = 1 if index % 2 == 0 else -1
                pairs.append((index * 2, sign * magnitude))
            for tick, value in pairs:
                series.put(tick, value)
            series.put(1, -(2**62))

            series.start_export('r', 0, width, page_limit=5)
            first = series.next_export('r')
            self.assertEqual(first.kind, 'raw')
            # More than page_limit points exist: the page stops after the
            # fifth sample, and compaction later supplies the exact tail.
            self.assertEqual(first.end, 7)
            self.assertEqual([s.tick for s in first.samples], [0, 1, 2, 4, 6])
            series.ack_export('r', 1)
            self.assertEqual(series.compact(width), 7)
            series = Series(path, width)
            # The acknowledged page replays exactly from the fresh instance.
            self.assertEqual(series.ack_export('r', 1), 7)
            tail = series.next_export('r')
            self.assertEqual(tail.kind, 'summary')
            self.assertEqual(tail.start, 7)
            points = [v for t, v in pairs if t >= 8]
            self.assertEqual(tail.summary.count, len(points))
            self.assertEqual(tail.summary.total, sum(points))
            self.assertEqual(tail.summary.low, min(points))
            self.assertEqual(tail.summary.high, max(points))
            self.assertEqual(series.ack_export('r', 2), width)
            self.assertIsNone(series.next_export('r'))
