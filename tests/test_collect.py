"""Offline tests for `graph_data.collect`: typed names -> slugs -> labelled
series, which is everything between a frontend and the plot.
Run standalone: `python3 tests/test_collect.py` (no pytest dependency).
"""
import contextlib
import io
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import graph_data
from db import KattisDbConn
from graph_data import METRICS, SCOPES, Metric, Scope, default_scope

DAY = 86400
T = 1_800_000_000


def _conn():
    c = KattisDbConn(':memory:')

    def scrape(ts, context, users):
        rows = [[(str(i + 1), None), (name, f'users/{slug}'), ('', None), ('', None), (str(score), None)]
                for i, (name, slug, score) in enumerate(users)]
        with contextlib.redirect_stdout(io.StringIO()):
            c.add_user_rows(rows, context, ts)

    scrape(T, 'global', [('Ryan Tan', 'ryan-tan10', 3000), ('Stefan', 'svelte', 100), ('Bo, Ek', 'bo', 50)])
    scrape(T + 60, 'chalmers', [('Ryan Tan', 'ryan-tan5', 2500), ('Stefan', 'svelte', 100)])
    scrape(T + DAY, 'global', [('Ryan Tan', 'ryan-tan10', 3100), ('Stefan Karlsson', 'haskell', 110), ('Bo, Ek', 'bo', 50)])
    scrape(T + DAY + 60, 'chalmers', [('Ryan Tan', 'ryan-tan5', 2600), ('Stefan Karlsson', 'haskell', 110)])
    c.conn.execute("INSERT INTO slug_alias VALUES ('user', 'svelte', 'haskell')")
    return c


def _collect(conn, names='', extra=(), top=0, scope=None, metric=None):
    asked, series, missing = graph_data.collect(
        conn, 'user', names, list(extra), top, scope or Scope.ALL, 10 ** 5, metric or Metric.SCORE)
    return asked, {label: [v for _, v in pts] for label, pts in series}, missing


def test_names_become_one_line_per_account():
    c = _conn()
    # An old name finds the account; the line carries its current name and
    # spans the rename and the slug change.
    asked, series, missing = _collect(c, 'stefan')
    assert series == {'Stefan Karlsson': [100, 110]} and missing == [] and asked == ['Stefan Karlsson']
    # A shared name is two lines, told apart by slug...
    _, series, _ = _collect(c, 'Ryan Tan')
    assert series == {'Ryan Tan (ryan-tan10)': [3000, 3100], 'Ryan Tan (ryan-tan5)': [2500, 2600]}
    # ...unless the choice autocomplete offers (or a slug) names one of them.
    assert _collect(c, 'Ryan Tan (ryan-tan5)')[1] == {'Ryan Tan': [2500, 2600]}
    assert _collect(c, 'ryan-tan10, haskell')[1] == {'Ryan Tan': [3000, 3100], 'Stefan Karlsson': [100, 110]}
    # Commas inside a name, duplicates, and the same account asked for twice.
    _, series, _ = _collect(c, 'Bo, Ek, bo, Stefan, Stefan Karlsson, svelte')
    assert series == {'Bo, Ek': [50, 50], 'Stefan Karlsson': [100, 110]}


def test_unknown_names_are_reported_not_dropped():
    c = _conn()
    asked, series, missing = _collect(c, 'Nobody, Stefan, nobody else')
    assert series == {'Stefan Karlsson': [100, 110]}
    assert missing == ['Nobody', 'nobody else']
    assert asked == ['Nobody', 'nobody else', 'Stefan Karlsson']
    assert _collect(c, 'Nobody') == (['Nobody'], {}, ['Nobody'])
    assert _collect(c, '') == ([], {}, [])
    # Known account, but no rows in the chosen ranklist.
    asked, series, missing = _collect(c, 'Bo, Ek', scope=Scope.CHALMERS, metric=Metric.RANK)
    assert series == {} and missing == ['Bo, Ek'] and asked == ['Bo, Ek']


def test_setname_identity_and_top():
    c = _conn()
    # /setname stored with a slug: that account, even though the name is shared.
    assert _collect(c, extra=[('Ryan Tan', 'ryan-tan5')])[1] == {'Ryan Tan': [2500, 2600]}
    # Stored as a bare name (not resolved when it was set): looked up now.
    assert _collect(c, extra=[('Stefan', None)])[1] == {'Stefan Karlsson': [100, 110]}
    assert _collect(c, extra=[('Not Yet Scraped', None)]) == (['Not Yet Scraped'], {}, ['Not Yet Scraped'])
    # top-N comes from one ranklist, by account; already-requested ones aren't repeated.
    asked, series, _ = _collect(c, 'haskell', top=2, scope=Scope.GLOBAL)
    assert asked == ['Stefan Karlsson', 'Ryan Tan'] and list(series) == asked
    asked, _, _ = _collect(c, top=5, scope=Scope.CHALMERS)
    assert asked == ['Ryan Tan', 'Stefan Karlsson']
    assert _collect(c, top=3)[0] == ['Ryan Tan', 'Stefan Karlsson', 'Bo, Ek']     # 'all' -> global list


def test_what_each_kind_offers():
    v = lambda ms: [m.value for m in ms]
    assert v(METRICS['user']) == ['score', 'rank']
    assert v(METRICS['uni']) == ['score', 'rank', 'num_users']
    assert v(METRICS['country']) == ['score', 'rank', 'num_users', 'num_affiliations']
    assert v(SCOPES['user']) == ['global', 'swe', 'chalmers']
    assert v(SCOPES['uni']) == ['global', 'swe']
    assert v(SCOPES['country']) == ['global']
    # A rank is a position in ONE ranklist: it must never merge them.
    for kind in METRICS:
        assert default_scope(kind, Metric.RANK) in SCOPES[kind]


def test_no_frontend_dependencies():
    """A web app must be able to use this without discord.py or matplotlib."""
    subprocess.run([sys.executable, '-c',
                    'import sys, graph_data; '
                    'sys.exit(bool({"discord", "matplotlib"} & set(sys.modules)))'],
                   cwd=ROOT, check=True)


def _run_all():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
