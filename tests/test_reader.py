"""Offline tests for `KattisReader`, the read-only side of kattis.db.

Uses real files, not ':memory:': read-only access, WAL and several
connections only mean something on disk.
Run standalone: `python3 tests/test_reader.py` (no pytest dependency).
"""
import contextlib
import io
import os
import sqlite3
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from db import KattisDbConn, KattisReader

T = 1_800_000_000


def _scrape(c, scores, ts):
    rows = [[(str(i + 1), None), (n, 'users/' + n.lower()), ('', None), ('', None), (str(s), None)]
            for i, (n, s) in enumerate(scores.items())]
    with contextlib.redirect_stdout(io.StringIO()):
        c.add_user_rows(rows, 'global', ts)


@contextlib.contextmanager
def _db(name='kattis.db'):
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, name)
        w = KattisDbConn(path)
        _scrape(w, {'Ada': 100, 'Bob': 90}, T)
        yield path, w
        w.conn.close()


def _raises(exc, f):
    try:
        f()
    except exc as e:
        return str(e)
    raise AssertionError(f'expected {exc.__name__}')


def test_cannot_write():
    with _db() as (path, w):
        r = KattisReader(path)
        for sql in ("DELETE FROM user_obs", "UPDATE user_obs SET score=0",
                    "CREATE TABLE x (a)", "DROP TABLE user_obs"):
            assert 'readonly' in _raises(sqlite3.OperationalError, lambda: r.conn.execute(sql)), sql
        assert w.conn.execute('SELECT COUNT(*) FROM user_obs').fetchone()[0] == 2
        # ...and offers no write helper to call by mistake.
        for name in ('add_user_rows', 'add_problem_obs', 'set_flags', 'add_alias', 'transaction', 'create_tables'):
            assert hasattr(w, name) and not hasattr(r, name), name


def test_sees_what_the_scraper_commits():
    with _db() as (path, w):
        r = KattisReader(path)
        score = lambda: [x.score for x in dict(r.history(0, 'user', ['ada']))['ada']]
        assert score() == [100] and r.get_top('user', 'global', 5) == ['ada', 'bob']
        _scrape(w, {'Bob': 120, 'Ada': 110, 'Cy': 5}, T + 86400)
        assert score() == [100, 110] and r.get_top('user', 'global', 5) == ['bob', 'ada', 'cy']
        assert r.resolve('user', 'Cy') == []        # the name index is cached
        r.forget_names('user')                      # what /track-user does
        assert r.resolve('user', 'Cy') == ['cy']


def test_reads_while_a_write_is_open():
    """A long scrape transaction neither blocks readers nor shows half of itself."""
    with _db() as (path, w):
        r = KattisReader(path)
        with w.transaction():
            _scrape(w, {'Ada': 999}, T + 86400)
            assert [x.score for x in dict(r.history(0, 'user', ['ada']))['ada']] == [100]
        assert [x.score for x in dict(r.history(0, 'user', ['ada']))['ada']] == [100, 999]


def test_threads_get_their_own_connection():
    with _db() as (path, w):
        r = KattisReader(path)
        n = 8
        together = threading.Barrier(n)     # so no thread can serve two tasks

        def read(_):
            together.wait(timeout=30)
            top = r.get_top('user', 'global', 5)
            hist = dict(r.history(0, 'user', top))
            return id(r.conn), top, [x.score for x in hist['bob']], r.resolve('user', 'ADA')

        with ThreadPoolExecutor(n) as pool:
            got = list(pool.map(read, range(n)))
        assert len({g[0] for g in got} | {id(r.conn)}) == n + 1
        assert all(g[1:] == (['ada', 'bob'], [90], ['ada']) for g in got), got


def test_opens_without_a_running_scraper():
    """The last writer to close removes the -wal file; the bot must still start."""
    with _db() as (path, w):
        w.conn.close()
        assert not os.path.exists(path + '-wal')
        assert KattisReader(path).get_top('user', 'global', 5) == ['ada', 'bob']


def test_missing_file_is_an_error_not_a_new_db():
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, 'nope.db')
        _raises(sqlite3.OperationalError, lambda: KattisReader(path))
        assert os.listdir(d) == []


def test_path_is_fixed_at_construction():
    # Characters that mean something in a SQLite URI, and a later chdir.
    with _db('a?b#c 100%.db') as (path, w):
        cwd = os.getcwd()
        try:
            os.chdir(os.path.dirname(path))
            r = KattisReader(os.path.basename(path))
        finally:
            os.chdir(cwd)
        with ThreadPoolExecutor(1) as pool:     # opens a new connection
            assert pool.submit(r.get_top, 'user', 'global', 5).result() == ['ada', 'bob']


def _run_all():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
