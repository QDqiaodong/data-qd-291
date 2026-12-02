from pathlib import Path
from tempfile import TemporaryDirectory

from tiers import Sample, SealedBucket, Series, Summary


def exercise(path):
    series = Series(path, 10)
    for tick, value in ((1, 3), (7, 9), (10, 13)):
        series.put(tick, value)
    removed = series.compact(10)
    series = Series(path, 10)
    try:
        series.put(7, 99)
    except SealedBucket:
        return removed, series.read(0, 20)
    raise AssertionError('late write altered a sealed bucket')


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        removed, (summary, raw) = exercise(Path(tmp) / 'series.db')
        assert (removed, summary, raw) == (2, (Summary(0, 2, 12, 3, 9),), (Sample(10, 13),))
        print('removed=2 summary_count=2 sum=12 recent_value=13 late_write=rejected')
