# Tiered time-series retention

A SQLite-backed store for metrics readers that need recent samples at full resolution and older data at fixed bucket resolution. One database stores one series. `Series.put(tick, value)` records or replaces an integer sample. `Series.compact(cutoff)` seals all whole buckets before the cutoff, persists count, sum, minimum and maximum, then removes their raw samples in the same transaction. `Series.read(start, end)` returns summaries and raw points separately from one snapshot.

Ticks are nonnegative integer units. Read endpoints and cutoffs align to the persisted bucket width, and ranges are half-open. Empty buckets produce no summary. Writes before the cutoff raise `SealedBucket`. A failed aggregate leaves both the original samples and the cutoff intact. SQLite signed 64-bit values and aggregate limits apply. This store exposes a Python API and relies on the caller to schedule compaction.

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
```
