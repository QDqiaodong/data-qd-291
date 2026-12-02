"""Replace expired raw samples with exact fixed-width summaries."""
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


class SealedBucket(Exception):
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
            if cutoff < db.execute('SELECT cutoff FROM policy').fetchone()[0]:
                raise ValueError('cutoff cannot move backwards')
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
