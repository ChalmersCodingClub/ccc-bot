"""Offline tests for the bot's read path: `get_top` and `history`.

`get_top` took 2-3s for users on the production DB (group the whole ranklist,
join back for the score) — most of Discord's 3s budget, on every `/kattis`
call that uses `top` or has no names. It now reads only the fresh window
through the (context, timestamp) index; these tests pin its semantics and the
query plans both reads depend on. DB is in-memory.
Run standalone: `python3 tests/test_reads.py` (no pytest dependency).
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from db import KattisDbConn
from db.kattis_db_conn import TOP_FRESH_SECONDS

DAY = 86400
T = 1_800_000_000


def _users(c, scores, ts, context='global'):
    """One ranklist scrape: {display name: score}."""
    rows = [[(str(i + 1), None), (n, 'users/' + n.lower().replace(' ', '-')), ('', None), ('', None), (str(sc), None)]
            for i, (n, sc) in enumerate(sorted(scores.items(), key=lambda kv: -kv[1]))]
    c.add_user_rows(rows, context, ts)


def test_get_top_uses_each_names_latest_row():
    c = KattisDbConn(':memory:')
    _users(c, {'Ada': 100, 'Bob': 90, 'Cy': 80}, T - 2 * DAY)
    _users(c, {'Ada': 100, 'Bob': 120, 'Cy': 80}, T - DAY)      # Bob overtakes
    assert c.get_top('user', 'global', 2) == ['Bob', 'Ada']
    assert c.get_top('user', 'global', 10) == ['Bob', 'Ada', 'Cy']

    # A lone, newer backstop row (its own timestamp) is that user's latest row
    # and must not hide everyone else.
    c.add_user_backstop('cy', 'Cy', 1, 500.0, T)
    assert c.get_top('user', 'global', 10) == ['Cy', 'Bob', 'Ada']


def test_get_top_is_per_context():
    c = KattisDbConn(':memory:')
    _users(c, {'Ada': 100, 'Bob': 90}, T)
    _users(c, {'Bob': 90, 'Cy': 80}, T, context='chalmers')
    assert c.get_top('user', 'chalmers', 5) == ['Bob', 'Cy']
    assert c.get_top('user', 'swe', 5) == []            # known ranklist, no rows
    assert c.get_top('user', 'nowhere', 5) is None      # not a ranklist of this type
    assert c.get_top('country', 'swe', 5) is None
    assert c.get_top('bogus', 'global', 5) is None


def test_get_top_drops_names_not_seen_lately():
    """A renamed or deleted account keeps its last score forever; it must not
    take a top-N slot. Freshness is relative to the ranklist's newest row, not
    to now, so an old DB copy still yields a list."""
    c = KattisDbConn(':memory:')
    _users(c, {'Old Name': 999, 'Ada': 100}, T - TOP_FRESH_SECONDS - DAY)
    _users(c, {'Edge': 50}, T - TOP_FRESH_SECONDS)       # exactly on the boundary: kept
    _users(c, {'Ada': 100, 'Bob': 90}, T)
    assert c.get_top('user', 'global', 10) == ['Ada', 'Bob', 'Edge']


def test_history_reads_and_merges_contexts():
    c = KattisDbConn(':memory:')
    for day in range(3):
        ts = T + day * DAY
        _users(c, {'Ada': 100 + day, 'Bob': 90}, ts)
        _users(c, {'Ada': 100 + day}, ts + 60, context='chalmers')   # same scrape round
    h = dict(c.history(0, 'user', ['Ada', 'Nobody'], 'all'))
    assert [r.score for r in h['Ada']] == [100, 101, 102]            # one point per round
    assert h['Nobody'] == []
    assert [r.rank for r in dict(c.history(0, 'user', ['Bob'], 'global'))['Bob']] == [2, 2, 2]
    assert dict(c.history(0, 'user', ['Bob'], 'chalmers'))['Bob'] == []
    assert len(dict(c.history(T + DAY, 'user', ['Ada'], 'global'))['Ada']) == 2


def _plan(c, sql, args):
    return ' | '.join(r[3] for r in c.conn.execute('EXPLAIN QUERY PLAN ' + sql, args))


def test_query_plans():
    """Both reads depend on the planner picking the right index, and without
    ANALYZE stats it picks by rule — so the plan here is the plan on prod."""
    c = KattisDbConn(':memory:')
    seen = []
    c.conn.set_trace_callback(seen.append)
    c.history(0, 'user', ['Ada', 'Bob'], 'all')
    _users(c, {'Ada': 1}, T)
    c.get_top('user', 'global', 5)
    c.conn.set_trace_callback(None)

    hist = next(q for q in seen if 'display_name IN' in q)
    top = next(q for q in seen if 'GROUP BY display_name' in q)
    # history: by name. The (context, timestamp) index would walk every row of
    # the context(s) for the default all-history window.
    assert 'idx_user_obs_dn' in _plan(c, hist, ()), _plan(c, hist, ())
    # get_top: a range scan of the fresh window, not a full pass.
    assert 'idx_user_obs_ctx_ts (context=? AND timestamp>?)' in _plan(c, top, ()), _plan(c, top, ())


def _run_all():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
