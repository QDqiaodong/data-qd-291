import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from tiers import Sample, Series, Summary


class TierTests(unittest.TestCase):
    def test_compaction_preserves_mixed_resolution_read(self):
        with TemporaryDirectory() as tmp:
            self.assertEqual(exercise(Path(tmp) / 'series.db'),
                             (2, ((Summary(0, 2, 12, 3, 9),), (Sample(10, 13),))))

    def test_overflow_rolls_back_the_watermark_and_raw_delete(self):
        with TemporaryDirectory() as tmp:
            series = Series(Path(tmp) / 'series.db', 10)
            series.put(1, 2**63 - 1)
            series.put(2, 1)
            with self.assertRaises(sqlite3.OperationalError):
                series.compact(10)
            self.assertEqual(series.read(0, 10), ((), (Sample(1, 2**63 - 1), Sample(2, 1))))
            series.put(2, 0)
            self.assertEqual(series.compact(10), 2)
            self.assertEqual(series.compact(10), 0)
