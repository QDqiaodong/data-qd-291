# Tiered time-series retention

A SQLite-backed store for metrics readers that need recent samples at full resolution and older data at fixed bucket resolution. One database stores one series. `Series.put(tick, value)` records or replaces an integer sample. `Series.compact(cutoff)` seals all whole buckets before the cutoff, persists count, sum, minimum and maximum, then removes their raw samples in the same transaction. `Series.read(start, end)` returns summaries and raw points separately from one snapshot.

Ticks are nonnegative integer units. Read endpoints and cutoffs align to the persisted bucket width, and ranges are half-open. Empty buckets produce no summary. Writes before the cutoff raise `SealedBucket`. A failed aggregate leaves both the original samples and the cutoff intact. SQLite signed 64-bit values and aggregate limits apply. This store exposes a Python API and relies on the caller to schedule compaction.

## Resumable export

Offline receivers can drain a range page by page and survive disconnects, even while retention keeps compacting. The export state lives in the same SQLite database, so a fresh `Series` on the same file can continue where the previous process stopped.

- `start_export(export_id, start, end, *, page_limit=64)` reserves a uniquely named export and returns the confirmed right edge (`start` for a new export). Repeating it with identical arguments returns the existing progress. `start >= end`, non-whole buckets, a range over 4096 buckets, a non-ASCII id, or a `page_limit` outside 1..64 raise `ValueError`. A different argument set for an open id raises `ExportConflict`; a ninth open id raises `ExportBusy`. Up to 8 exports (finished or not) stay open.
- `next_export(export_id)` returns the next `ExportPage`, or `None` once the range is fully acknowledged. Only one page is pending at a time: retrying before an `ack` returns the identical page, even if `put` overwrote a delivered point or another process compacted that bucket. `KeyError` marks an unknown id.
- `ack_export(export_id, page_number)` accepts the pending page and returns the new right edge. Retrying the last successful page returns that edge; any other page number raises `ExportAckError` without changing progress or the pending page.
- `close_export(export_id)` drops the export and its slot; repeated closes are fine.

A page covers `[start, end)` inside one bucket and is one of `kind="raw"` (`samples` are tick-ordered), `kind="summary"` (an exact `Summary`), or `kind="empty"` (no points or summary, still confirmed). In an unsealed bucket a page delivers the raw points that exist at generation time, up to `page_limit`, and stops after the last delivered tick when more remain. Already delivered ranges are never re-sent later. Once the bucket is sealed, the export resumes from its confirmed edge with the exact summary of the remaining tail, so the receiver sees continuous coverage. Tail sums are computed with Python integers; if the tail's final `total` cannot fit in a SQLite signed 64-bit integer, `next_export` raises `ExportOverflow` for that export only, and the caller may close it.

### Continuing an export

```python
from tiers import ExportAckError, ExportOverflow, Series

series = Series('series.db', 10)
series.start_export('feed', 0, 1000, page_limit=16)  # returns the confirmed edge

confirmed = 0
while True:
    try:
        page = series.next_export('feed')
    except ExportOverflow:
        series.close_export('feed')      # only this tail was unrepresentable
        break
    if page is None:
        break                            # [0, 1000) fully confirmed
    print(page.number, page.start, page.end, page.kind, len(page.samples))
    confirmed = series.ack_export('feed', page.number)
    assert confirmed == page.end         # pages join end-to-start

# Recover after a crash: a new Series reloads the same pending page and edge.
series = Series('series.db', 10)
pending = series.next_export('feed')     # identical to the pre-crash page
if pending is not None:
    assert series.ack_export('feed', pending.number) == pending.end
series.close_export('feed')
```

If the receiver restarts, open a new `Series` on the same file before `next_export`: the pending page and confirmed edge are reloaded, and a repeated `ack_export` for the last successful page returns the same right edge. Handle `ExportOverflow` by closing that export; compaction and other exports are unaffected.


## Run locally

Requires Python 3.9+ with SQLite 3.24+ and the standard library. The demo and tests create temporary databases containing synthetic metrics.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
removed=2 summary_count=2 sum=12 recent_value=13 late_write=rejected
export_page=1 covered=[0,3) tail_count=2 overflow_is_export_only=True
```
