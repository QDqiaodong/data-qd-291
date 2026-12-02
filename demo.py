from pathlib import Path
from tempfile import TemporaryDirectory

from tiers import ExportOverflow, Sample, SealedBucket, Series, Summary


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


def export_exercise(path):
    """Deliver a page, seal the bucket underneath it, then resume."""
    series = Series(path, 10)
    for tick, value in ((1, 3), (2, 5), (7, 9), (8, -1)):
        series.put(tick, value)
    series.start_export('feed', 0, 20, page_limit=2)
    pending = series.next_export('feed')            # raw page over ticks 1, 2
    assert (pending.number, pending.start, pending.end, pending.kind) == (1, 0, 3, 'raw')
    series.compact(10)                              # seal bucket 0 under the sender
    replayed = series.next_export('feed')           # identical pending page
    assert replayed == pending
    confirmed = series.ack_export('feed', 1)
    assert confirmed == 3
    tail = series.next_export('feed')               # exact remainder of bucket 0
    assert tail.kind == 'summary' and tail.summary == Summary(3, 2, 8, -1, 9)
    assert series.ack_export('feed', 2) == 10
    series.close_export('feed')

    # A tail whose exact total overflows only fails that one export.
    other = Series(Path(str(path) + '.overflow'), 10)
    legal = 2**62 - 1
    for tick, value in ((1, legal), (2, legal), (3, -(2**62) - 1),
                        (4, -(2**62) - 1), (5, -(2**62) - 1), (6, 0),
                        (7, 0), (8, 0)):
        other.put(tick, value)
    other.start_export('big', 0, 10, page_limit=3)
    other.next_export('big')
    other.ack_export('big', 1)                      # cursor at 3
    other.compact(10)                               # whole bucket is legal
    try:
        other.next_export('big')
    except ExportOverflow:
        overflowed = True
    else:
        overflowed = False
    assert overflowed
    assert other.read(0, 10)[0] == (Summary(0, 8, -4611686018427387909, -(2**62) - 1, 2**62 - 1),)
    other.close_export('big')
    return pending, tail, overflowed


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        removed, (summary, raw) = exercise(Path(tmp) / 'series.db')
        assert (removed, summary, raw) == (2, (Summary(0, 2, 12, 3, 9),), (Sample(10, 13),))
        print('removed=2 summary_count=2 sum=12 recent_value=13 late_write=rejected')
        pending, tail, overflowed = export_exercise(Path(tmp) / 'export.db')
        print('export_page=1 covered=[%d,%d) tail_count=%d overflow_is_export_only=%s'
              % (pending.start, pending.end, tail.summary.count, overflowed))

