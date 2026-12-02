"""Replace expired raw samples with exact fixed-width summaries."""
import re
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass

MAX_SQLITE_INT = 2**63 - 1
MIN_SQLITE_INT = -(2**63)
MAX_EXPORT_BUCKETS = 4096
MAX_OPEN_EXPORTS = 8
_EXPORT_ID = re.compile(r'[A-Za-z0-9_-]{1,48}\Z')


class SealedBucket(Exception):
    pass


class ExportConflict(Exception):
    pass


class ExportBusy(Exception):
    pass


class ExportAckError(Exception):
    pass


class ExportOverflow(Exception):
    pass


@dataclass(frozen=True)
class Sample:
    tick: int
    value: int


@dataclass(frozen=True)
class Summary:
    start: int
    count: int
    total: int
    low: int
    high: int


@dataclass(frozen=True)
class ExportPage:
    number: int
    start: int
    end: int
    kind: str
    samples: tuple
    summary: object


_EXPORT_COLUMNS = (
    'id', 'start', 'end', 'page_limit', 'acked', 'next_number',
    'last_ack_number', 'last_ack_right',
    'pending_number', 'pending_start', 'pending_end', 'pending_kind',
    'pending_count', 'pending_total', 'pending_low', 'pending_high',
    'tail_start', 'tail_count', 'tail_total', 'tail_low', 'tail_high',
    'tail_overflow',
)


class Series:
    def __init__(self, path, width):
        if type(width) is not int or width <= 0:
            raise ValueError('positive integer bucket width required')
        self.path, self.width = path, width
        with self._db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS policy (id INTEGER PRIMARY KEY, width INTEGER, cutoff INTEGER)')
            db.execute('INSERT OR IGNORE INTO policy VALUES (1,?,0)', (width,))
            if db.execute('SELECT width FROM policy').fetchone() != (width,):
                raise ValueError('bucket width differs from existing database')
            db.execute('CREATE TABLE IF NOT EXISTS raw (tick INTEGER PRIMARY KEY, value INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS rollup (start INTEGER PRIMARY KEY, count INTEGER, '
                       'total INTEGER, low INTEGER, high INTEGER)')
            db.execute('CREATE TABLE IF NOT EXISTS export_state ('
                       'id TEXT PRIMARY KEY, start INTEGER NOT NULL, end INTEGER NOT NULL, '
                       'page_limit INTEGER NOT NULL, acked INTEGER NOT NULL, next_number INTEGER NOT NULL, '
                       'last_ack_number INTEGER, last_ack_right INTEGER, '
                       'pending_number INTEGER, pending_start INTEGER, pending_end INTEGER, pending_kind TEXT, '
                       'pending_count INTEGER, pending_total INTEGER, pending_low INTEGER, pending_high INTEGER, '
                       'tail_start INTEGER, tail_count INTEGER, tail_total INTEGER, tail_low INTEGER, '
                       'tail_high INTEGER, tail_overflow INTEGER)')
            db.execute('CREATE TABLE IF NOT EXISTS export_sample ('
                       'export_id TEXT, tick INTEGER, value INTEGER, PRIMARY KEY (export_id, tick)) '
                       'WITHOUT ROWID')

    @contextmanager
    def _db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    def put(self, tick, value):
        if type(tick) is not int or tick < 0 or type(value) is not int:
            raise ValueError('expected nonnegative integer tick and integer value')
        with self._db(write=True) as db:
            if tick < db.execute('SELECT cutoff FROM policy').fetchone()[0]:
                raise SealedBucket(tick)
            db.execute('INSERT INTO raw VALUES (?,?) ON CONFLICT(tick) DO UPDATE SET value=excluded.value',
                       (tick, value))

    def _check_boundary(self, tick):
        if type(tick) is not int or tick < 0 or tick % self.width:
            raise ValueError('expected a nonnegative whole bucket boundary')

    def compact(self, cutoff):
        self._check_boundary(cutoff)
        with self._db(write=True) as db:
            previous_cutoff = db.execute('SELECT cutoff FROM policy').fetchone()[0]
            if cutoff < previous_cutoff:
                raise ValueError('cutoff cannot move backwards')
            self._prepare_export_tails(db, previous_cutoff, cutoff)
            db.execute('INSERT INTO rollup SELECT tick - tick % ?, COUNT(*), SUM(value), MIN(value), '
                       'MAX(value) FROM raw WHERE tick < ? GROUP BY 1', (self.width, cutoff))
            removed = db.execute('DELETE FROM raw WHERE tick < ?', (cutoff,)).rowcount
            db.execute('UPDATE policy SET cutoff=? WHERE id=1', (cutoff,))
            return removed

    def read(self, start, end):
        self._check_boundary(start)
        self._check_boundary(end)
        if start >= end:
            raise ValueError('range must increase')
        args = (start, end)
        with self._db() as db:
            summaries = tuple(Summary(*row) for row in db.execute(
                'SELECT * FROM rollup WHERE start>=? AND start<? ORDER BY start', args))
            samples = tuple(Sample(*row) for row in db.execute(
                'SELECT * FROM raw WHERE tick>=? AND tick<? ORDER BY tick', args))
        return summaries, samples

    # -- resumable export -------------------------------------------------

    def _check_export_id(self, export_id):
        if type(export_id) is not str or _EXPORT_ID.fullmatch(export_id) is None:
            raise ValueError('export_id must be 1-48 ASCII letters, digits, "_" or "-"')

    def _check_export_endpoint(self, tick, name):
        self._check_boundary(tick)
        if tick > MAX_SQLITE_INT:
            raise ValueError('%s must be a nonnegative SQLite integer' % name)

    @staticmethod
    def _check_page_number(page_number):
        if (type(page_number) is not int or page_number <= 0
                or page_number > MAX_SQLITE_INT):
            raise ValueError('page_number must be a positive SQLite integer')

    def _load_export(self, db, export_id):
        row = db.execute('SELECT ' + ', '.join(_EXPORT_COLUMNS) + ' FROM export_state WHERE id=?',
                         (export_id,)).fetchone()
        return None if row is None else dict(zip(_EXPORT_COLUMNS, row))

    def start_export(self, export_id, start, end, *, page_limit=64):
        self._check_export_id(export_id)
        self._check_export_endpoint(start, 'start')
        self._check_export_endpoint(end, 'end')
        if start >= end:
            raise ValueError('range must increase')
        if (end - start) // self.width > MAX_EXPORT_BUCKETS:
            raise ValueError('export may cover at most %d buckets' % MAX_EXPORT_BUCKETS)
        if type(page_limit) is not int or not 1 <= page_limit <= 64:
            raise ValueError('page_limit must be an integer from 1 to 64')
        with self._db(write=True) as db:
            existing = self._load_export(db, export_id)
            if existing is not None:
                if (existing['start'], existing['end'], existing['page_limit']) != (start, end, page_limit):
                    raise ExportConflict(export_id)
                return existing['acked']
            if db.execute('SELECT COUNT(*) FROM export_state').fetchone()[0] >= MAX_OPEN_EXPORTS:
                raise ExportBusy(export_id)
            db.execute('INSERT INTO export_state (id, start, end, page_limit, acked, next_number) '
                       'VALUES (?,?,?,?,?,1)', (export_id, start, end, page_limit, start))
            return start

    def next_export(self, export_id):
        self._check_export_id(export_id)
        with self._db(write=True) as db:
            row = self._load_export(db, export_id)
            if row is None:
                raise KeyError(export_id)
            if row['pending_number'] is not None:
                return self._page_from_row(db, row)
            if row['acked'] >= row['end']:
                return None
            page = self._build_page(db, row)
            return page

    def ack_export(self, export_id, page_number):
        self._check_export_id(export_id)
        self._check_page_number(page_number)
        with self._db(write=True) as db:
            row = self._load_export(db, export_id)
            if row is None:
                raise KeyError(export_id)
            pending_number = row['pending_number']
            if pending_number is not None and page_number == pending_number:
                right = row['pending_end']
                db.execute('DELETE FROM export_sample WHERE export_id=?', (export_id,))
                tail_clear = row['tail_start'] is not None and row['tail_start'] != right
                db.execute(
                    'UPDATE export_state SET acked=?, last_ack_number=?, last_ack_right=?, '
                    'pending_number=NULL, pending_start=NULL, pending_end=NULL, pending_kind=NULL, '
                    'pending_count=NULL, pending_total=NULL, pending_low=NULL, pending_high=NULL'
                    + (', tail_start=NULL, tail_count=NULL, tail_total=NULL, tail_low=NULL, '
                       'tail_high=NULL, tail_overflow=NULL' if tail_clear else '')
                    + ' WHERE id=?',
                    (right, page_number, right, export_id))
                return right
            if row['last_ack_number'] is not None and page_number == row['last_ack_number']:
                return row['last_ack_right']
            raise ExportAckError(export_id, page_number)

    def close_export(self, export_id):
        self._check_export_id(export_id)
        with self._db(write=True) as db:
            db.execute('DELETE FROM export_state WHERE id=?', (export_id,))
            db.execute('DELETE FROM export_sample WHERE export_id=?', (export_id,))

    # -- page construction ------------------------------------------------

    @staticmethod
    def _page_from_row(db, row):
        kind = row['pending_kind']
        if kind == 'raw':
            samples = tuple(Sample(tick, value) for tick, value in db.execute(
                'SELECT tick, value FROM export_sample WHERE export_id=? ORDER BY tick',
                (row['id'],)))
            summary = None
        elif kind == 'summary':
            samples = ()
            summary = Summary(row['pending_start'], row['pending_count'], row['pending_total'],
                              row['pending_low'], row['pending_high'])
        else:
            samples, summary = (), None
        return ExportPage(row['pending_number'], row['pending_start'], row['pending_end'],
                          kind, samples, summary)

    def _build_page(self, db, row):
        export_id = row['id']
        acked = row['acked']
        bucket_start = acked - acked % self.width
        bucket_end = bucket_start + self.width
        cutoff = db.execute('SELECT cutoff FROM policy').fetchone()[0]

        if bucket_start >= cutoff:
            # Unsealed bucket: page from the points that exist right now.
            limit = row['page_limit']
            fetched = db.execute(
                'SELECT tick, value FROM raw WHERE tick>=? AND tick<? ORDER BY tick LIMIT ?',
                (acked, bucket_end, limit + 1)).fetchall()
            if len(fetched) > limit:
                # More than page_limit points: deliver page_limit of them and
                # stop just after the last delivered tick.
                fetched = fetched[:limit]
                page_end = fetched[-1][0] + 1
            else:
                # At most page_limit points: deliver all of them and cover the
                # whole remaining bucket.
                page_end = bucket_end
            if fetched:
                samples = tuple(Sample(*item) for item in fetched)
                db.execute('DELETE FROM export_sample WHERE export_id=?', (export_id,))
                db.executemany('INSERT INTO export_sample VALUES (?,?,?)',
                               [(export_id, sample.tick, sample.value) for sample in samples])
                db.execute(
                    'UPDATE export_state SET pending_number=?, pending_start=?, pending_end=?, '
                    'pending_kind=?, pending_count=NULL, pending_total=NULL, pending_low=NULL, '
                    'pending_high=NULL, next_number=? WHERE id=?',
                    (row['next_number'], acked, page_end, 'raw', row['next_number'] + 1, export_id))
                return ExportPage(row['next_number'], acked, page_end, 'raw', samples, None)
            db.execute(
                'UPDATE export_state SET pending_number=?, pending_start=?, pending_end=?, '
                'pending_kind=?, pending_count=NULL, pending_total=NULL, pending_low=NULL, '
                'pending_high=NULL, next_number=? WHERE id=?',
                (row['next_number'], acked, page_end, 'empty', row['next_number'] + 1, export_id))
            return ExportPage(row['next_number'], acked, page_end, 'empty', (), None)

        # Sealed bucket: deliver the exact remainder to the bucket end.
        if acked == bucket_start:
            rollup = db.execute('SELECT count, total, low, high FROM rollup WHERE start=?',
                                (bucket_start,)).fetchone()
            if rollup is not None:
                summary = Summary(acked, *rollup)
                db.execute(
                    'UPDATE export_state SET pending_number=?, pending_start=?, pending_end=?, '
                    'pending_kind=?, pending_count=?, pending_total=?, pending_low=?, pending_high=?, '
                    'next_number=? WHERE id=?',
                    (row['next_number'], acked, bucket_end, 'summary', summary.count, summary.total,
                     summary.low, summary.high, row['next_number'] + 1, export_id))
                return ExportPage(row['next_number'], acked, bucket_end, 'summary', (), summary)
            db.execute(
                'UPDATE export_state SET pending_number=?, pending_start=?, pending_end=?, '
                'pending_kind=?, pending_count=NULL, pending_total=NULL, pending_low=NULL, '
                'pending_high=NULL, next_number=? WHERE id=?',
                (row['next_number'], acked, bucket_end, 'empty', row['next_number'] + 1, export_id))
            return ExportPage(row['next_number'], acked, bucket_end, 'empty', (), None)

        if row['tail_start'] != acked:
            raise ExportAckError(export_id, 'no tail facts for the acknowledged position')
        if row['tail_overflow']:
            raise ExportOverflow(export_id)
        if row['tail_count'] == 0:
            db.execute(
                'UPDATE export_state SET pending_number=?, pending_start=?, pending_end=?, '
                'pending_kind=?, pending_count=NULL, pending_total=NULL, pending_low=NULL, '
                'pending_high=NULL, next_number=? WHERE id=?',
                (row['next_number'], acked, bucket_end, 'empty', row['next_number'] + 1, export_id))
            return ExportPage(row['next_number'], acked, bucket_end, 'empty', (), None)
        summary = Summary(acked, row['tail_count'], row['tail_total'], row['tail_low'], row['tail_high'])
        db.execute(
            'UPDATE export_state SET pending_number=?, pending_start=?, pending_end=?, '
            'pending_kind=?, pending_count=?, pending_total=?, pending_low=?, pending_high=?, '
            'next_number=? WHERE id=?',
            (row['next_number'], acked, bucket_end, 'summary', summary.count, summary.total,
             summary.low, summary.high, row['next_number'] + 1, export_id))
        return ExportPage(row['next_number'], acked, bucket_end, 'summary', (), summary)

    # -- compaction bookkeeping for exports in mid-bucket -----------------

    def _prepare_export_tails(self, db, previous_cutoff, cutoff):
        rows = db.execute('SELECT id, acked, pending_number, pending_end, tail_start FROM export_state').fetchall()
        for export_id, acked, pending_number, pending_end, tail_start in rows:
            point = pending_end if pending_number is not None else acked
            if point < cutoff and point % self.width:
                bucket_start = point - point % self.width
                bucket_end = bucket_start + self.width
                if bucket_start >= previous_cutoff:
                    # This compaction seals the bucket: capture the exact tail.
                    count = total = 0
                    low = high = None
                    for (value,) in db.execute('SELECT value FROM raw WHERE tick>=? AND tick<?',
                                               (point, bucket_end)):
                        count += 1
                        total += value
                        if low is None or value < low:
                            low = value
                        if high is None or value > high:
                            high = value
                    overflow = int(not MIN_SQLITE_INT <= total <= MAX_SQLITE_INT)
                    db.execute(
                        'UPDATE export_state SET tail_start=?, tail_count=?, tail_total=?, '
                        'tail_low=?, tail_high=?, tail_overflow=? WHERE id=?',
                        (point, count, None if overflow else total, low, high, overflow, export_id))
                elif tail_start != point:
                    db.execute(
                        'UPDATE export_state SET tail_start=NULL, tail_count=NULL, tail_total=NULL, '
                        'tail_low=NULL, tail_high=NULL, tail_overflow=NULL WHERE id=?', (export_id,))
            elif tail_start is not None:
                db.execute(
                    'UPDATE export_state SET tail_start=NULL, tail_count=NULL, tail_total=NULL, '
                    'tail_low=NULL, tail_high=NULL, tail_overflow=NULL WHERE id=?', (export_id,))
