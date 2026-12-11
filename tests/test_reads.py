"""Offline tests for the bot's read path: `get_top` and `history`.

Both are keyed by slug (in these fixtures: the lowercased name), never by
display name — see tests/test_identity.py for names, renames and namesakes.

`get_top` took 2-3s for users on the production DB (group the whole ranklist,
join back for the score) — most of Discord's 3s budget, on every `/kattis`
call that uses `top` or has no names. It now reads only the fresh window
through the (context, timestamp) index; these tests pin its semantics and the
query plans both reads depend on. DB is in-memory.
Run standalone: `python3 tests/test_reads.py` (no pytest dependency).
"""
import contextlib
import io
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from db import KattisDbConn
from db.kattis_db_conn import TOP_FRESH_SECONDS

DAY = 86400
T = 1_800_000_000


def _users(c, scores, ts, context='global', slugs=None):
    """One ranklist scrape: {display name: score}. The slug is the lowercased
    name unless `slugs` maps the name to another."""
    slugs = slugs or {}
    rows = [[(str(i + 1), None), (n, 'users/' + slugs.get(n, n.lower().replace(' ', '-'))), ('', None), ('', None), (str(sc), None)]
            for i, (n, sc) in enumerate(sorted(scores.items(), key=lambda kv: -kv[1]))]
    with contextlib.redirect_stdout(io.StringIO()):     # the WROTE log lines
        c.add_user_rows(rows, context, ts)
    c._dirs.clear()     # the name index is cached; these tests write between reads


def test_get_top_uses_each_names_latest_row():
    c = KattisDbConn(':memory:')
    _users(c, {'Ada': 100, 'Bob': 90, 'Cy': 80}, T - 2 * DAY)
    _users(c, {'Ada': 100, 'Bob': 120, 'Cy': 80}, T - DAY)      # Bob overtakes
    assert c.get_top('user', 'global', 2) == ['bob', 'ada']
    assert c.get_top('user', 'global', 10) == ['bob', 'ada', 'cy']

    # A lone, newer backstop row (its own timestamp) is that user's latest row
    # and must not hide everyone else.
    c.add_user_backstop('cy', 'Cy', 1, 500.0, T)
    assert c.get_top('user', 'global', 10) == ['cy', 'bob', 'ada']


def test_get_top_is_per_context():
    c = KattisDbConn(':memory:')
    _users(c, {'Ada': 100, 'Bob': 90}, T)
    _users(c, {'Bob': 90, 'Cy': 80}, T, context='chalmers')
    assert c.get_top('user', 'chalmers', 5) == ['bob', 'cy']
    assert c.get_top('user', 'swe', 5) == []            # known ranklist, no rows
    assert c.get_top('user', 'nowhere', 5) is None      # not a ranklist of this type
    assert c.get_top('country', 'swe', 5) is None
    assert c.get_top('bogus', 'global', 5) is None


def test_get_top_drops_accounts_not_seen_lately():
    """A deleted account keeps its last score forever; it must not take a
    top-N slot. Freshness is relative to the ranklist's newest row, not to
    now, so an old DB copy still yields a list."""
    c = KattisDbConn(':memory:')
    _users(c, {'Gone': 999, 'Ada': 100}, T - TOP_FRESH_SECONDS - DAY)
    _users(c, {'Edge': 50}, T - TOP_FRESH_SECONDS)       # exactly on the boundary: kept
    _users(c, {'Ada': 100, 'Bob': 90}, T)
    assert c.get_top('user', 'global', 10) == ['ada', 'bob', 'edge']


def test_get_top_is_per_account_not_per_name():
    """Two accounts with one name are two entries; one account that changed
    its name or its slug inside the window is one, at its newest score."""
    c = KattisDbConn(':memory:')
    _users(c, {'Ryan Tan': 300}, T - DAY, slugs={'Ryan Tan': 'ryan-tan10'})
    _users(c, {'Ryan Tan': 200, 'Stefan': 100, 'Old Slug': 50}, T - DAY + 60,
           slugs={'Ryan Tan': 'ryan-tan5', 'Stefan': 'haskell', 'Old Slug': 'before'})
    _users(c, {'Stefan Karlsson': 150, 'Old Slug': 400}, T,
           slugs={'Stefan Karlsson': 'haskell', 'Old Slug': 'after'})
    c.conn.execute("INSERT INTO slug_alias VALUES ('user', 'before', 'after')")
    c._dirs.clear()
    assert c.get_top('user', 'global', 10) == ['after', 'ryan-tan10', 'ryan-tan5', 'haskell']


def test_history_reads_and_merges_contexts():
    c = KattisDbConn(':memory:')
    for day in range(3):
        ts = T + day * DAY
        _users(c, {'Ada': 100 + day, 'Bob': 90}, ts)
        _users(c, {'Ada': 100 + day}, ts + 60, context='chalmers')   # same scrape round
    h = dict(c.history(0, 'user', ['ada', 'nobody'], 'all'))
    assert [r.score for r in h['ada']] == [100, 101, 102]            # one point per round
    assert h['nobody'] == []
    assert [r.rank for r in dict(c.history(0, 'user', ['bob'], 'global'))['bob']] == [2, 2, 2]
    assert dict(c.history(0, 'user', ['bob'], 'chalmers'))['bob'] == []
    assert len(dict(c.history(T + DAY, 'user', ['ada'], 'global'))['ada']) == 2
    assert c.history(0, 'user', [], 'all') == []
    assert c.history(0, 'user', ['ada'], 'nowhere') == [('ada', [])]


def test_history_is_per_account():
    """The point of slug keys: a rename keeps one line, a slug change keeps
    one line (slug_alias), and a namesake's rows stay out of it."""
    c = KattisDbConn(':memory:')
    _users(c, {'Stefan': 100, 'Ryan Tan': 50}, T, slugs={'Stefan': 'svelte', 'Ryan Tan': 'ryan-tan5'})
    _users(c, {'Ryan Tan': 900}, T + 60, slugs={'Ryan Tan': 'ryan-tan10'})
    _users(c, {'Stefan': 110, 'Ryan Tan': 51}, T + DAY, slugs={'Stefan': 'haskell', 'Ryan Tan': 'ryan-tan5'})
    _users(c, {'Stefan Karlsson': 120}, T + 2 * DAY, slugs={'Stefan Karlsson': 'haskell'})
    c.conn.execute("INSERT INTO slug_alias VALUES ('user', 'svelte', 'haskell')")
    c._dirs.clear()
    h = dict(c.history(0, 'user', ['haskell', 'ryan-tan5', 'ryan-tan10'], 'all'))
    assert [(r.score, r.display_name) for r in h['haskell']] == [
        (100, 'Stefan'), (110, 'Stefan'), (120, 'Stefan Karlsson')]
    assert [r.score for r in h['ryan-tan5']] == [50, 51]
    assert [r.score for r in h['ryan-tan10']] == [900]


def test_add_alias_folds_a_second_slug_change():
    """a -> b, then b -> c: every row ends up on c, in one step each."""
    c = KattisDbConn(':memory:')
    _users(c, {'Ada': 1}, T, slugs={'Ada': 'a'})
    _users(c, {'Ada': 2}, T + DAY, slugs={'Ada': 'b'})
    _users(c, {'Ada': 3}, T + 2 * DAY, slugs={'Ada': 'c'})
    c.add_alias('user', 'a', 'b')
    c.add_alias('user', 'b', 'c')
    assert sorted(c.conn.execute('SELECT shortname, canonical FROM slug_alias')) == [('a', 'c'), ('b', 'c')]
    c._dirs.clear()
    assert c.resolve('user', 'Ada') == ['c'] and c.resolve('user', 'a') == ['c']
    assert [r.score for r in dict(c.history(0, 'user', ['c'], 'all'))['c']] == [1, 2, 3]
    for bad in (('c', 'c'), ('x', 'a')):        # itself; onto an earlier slug
        try:
            c.add_alias('user', *bad)
        except ValueError:
            pass
        else:
            raise AssertionError(bad)


def _plan(c, sql, args):
    return ' | '.join(r[3] for r in c.conn.execute('EXPLAIN QUERY PLAN ' + sql, args))


def test_query_plans():
    """Both reads depend on the planner picking the right index, and without
    ANALYZE stats it picks by rule — so the plan here is the plan on prod."""
    c = KattisDbConn(':memory:')
    seen = []
    c.conn.set_trace_callback(seen.append)
    c.history(0, 'user', ['ada', 'bob'], 'all')
    _users(c, {'Ada': 1}, T)
    c.get_top('user', 'global', 5)
    c.conn.set_trace_callback(None)

    hist = next(q for q in seen if 'shortname IN' in q)
    top = next(q for q in seen if q.endswith('GROUP BY shortname'))
    index = next(q for q in seen if 'GROUP BY shortname, display_name' in q)
    # history: by slug. The (context, timestamp) index would walk every row of
    # the context(s) for the default all-history window.
    assert 'idx_user_obs_sn (shortname=?)' in _plan(c, hist, ()), _plan(c, hist, ())
    # get_top: a range scan of the fresh window, not a full pass.
    assert 'idx_user_obs_ctx_ts (context=? AND timestamp>?)' in _plan(c, top, ()), _plan(c, top, ())
    # The name index: one pass over the covering index, no table rows, no sort.
    p = _plan(c, index, ())
    assert 'COVERING INDEX idx_user_obs_sn' in p and 'TEMP B-TREE' not in p, p


def _run_all():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
