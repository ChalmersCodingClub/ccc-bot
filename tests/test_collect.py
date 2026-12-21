"""Offline tests for `kattis_cmd._collect`: typed names -> slugs -> labelled
series, which is everything `/kattis` does between Discord and the plot.

Needs discord.py (kattis_cmd imports it); skipped where it isn't installed.
Run standalone: `python3 tests/test_collect.py` (no pytest dependency).
"""
import asyncio
import contextlib
import io
import os
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from db import KattisDbConn

try:
    import kattis_cmd
    from plot import Metric, Scope
except ImportError as e:        # no discord.py / matplotlib here
    kattis_cmd = None
    _SKIP = str(e)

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
    kattis_cmd.kattis_conn = c
    return c


def _collect(names='', extra=(), top=0, scope=None, metric=None):
    asked, series, missing = kattis_cmd._collect(
        'user', names, list(extra), top, scope or Scope.ALL, 10 ** 5, metric or Metric.SCORE)
    return asked, {label: [v for _, v in pts] for label, pts in series}, missing


def test_names_become_one_line_per_account():
    _conn()
    # An old name finds the account; the line carries its current name and
    # spans the rename and the slug change.
    asked, series, missing = _collect('stefan')
    assert series == {'Stefan Karlsson': [100, 110]} and missing == [] and asked == ['Stefan Karlsson']
    # A shared name is two lines, told apart by slug...
    _, series, _ = _collect('Ryan Tan')
    assert series == {'Ryan Tan (ryan-tan10)': [3000, 3100], 'Ryan Tan (ryan-tan5)': [2500, 2600]}
    # ...unless the choice autocomplete offers (or a slug) names one of them.
    assert _collect('Ryan Tan (ryan-tan5)')[1] == {'Ryan Tan': [2500, 2600]}
    assert _collect('ryan-tan10, haskell')[1] == {'Ryan Tan': [3000, 3100], 'Stefan Karlsson': [100, 110]}
    # Commas inside a name, duplicates, and the same account asked for twice.
    _, series, _ = _collect('Bo, Ek, bo, Stefan, Stefan Karlsson, svelte')
    assert series == {'Bo, Ek': [50, 50], 'Stefan Karlsson': [100, 110]}


def test_unknown_names_are_reported_not_dropped():
    _conn()
    asked, series, missing = _collect('Nobody, Stefan, nobody else')
    assert series == {'Stefan Karlsson': [100, 110]}
    assert missing == ['Nobody', 'nobody else']
    assert asked == ['Nobody', 'nobody else', 'Stefan Karlsson']
    assert _collect('Nobody') == (['Nobody'], {}, ['Nobody'])
    assert _collect('') == ([], {}, [])
    # Known account, but no rows in the chosen ranklist.
    asked, series, missing = _collect('Bo, Ek', scope=Scope.CHALMERS, metric=Metric.RANK)
    assert series == {} and missing == ['Bo, Ek'] and asked == ['Bo, Ek']


def test_setname_identity_and_top():
    _conn()
    # /setname stored with a slug: that account, even though the name is shared.
    assert _collect(extra=[('Ryan Tan', 'ryan-tan5')])[1] == {'Ryan Tan': [2500, 2600]}
    # Stored as a bare name (not resolved when it was set): looked up now.
    assert _collect(extra=[('Stefan', None)])[1] == {'Stefan Karlsson': [100, 110]}
    assert _collect(extra=[('Not Yet Scraped', None)]) == (['Not Yet Scraped'], {}, ['Not Yet Scraped'])
    # top-N comes from one ranklist, by account; already-requested ones aren't repeated.
    asked, series, _ = _collect('haskell', top=2, scope=Scope.GLOBAL)
    assert asked == ['Stefan Karlsson', 'Ryan Tan'] and list(series) == asked
    asked, _, _ = _collect(top=5, scope=Scope.CHALMERS)
    assert asked == ['Ryan Tan', 'Stefan Karlsson']
    assert _collect(top=3)[0] == ['Ryan Tan', 'Stefan Karlsson', 'Bo, Ek']     # 'all' -> global list


class _Interaction:
    """The few parts of discord.Interaction that kattis_cmd touches."""

    def __init__(self, command='user'):
        self.command = SimpleNamespace(name=command)
        self.user = SimpleNamespace(id=1)
        self.response = SimpleNamespace(defer=self._noop)
        self.followup = SimpleNamespace(send=self._send)
        self.sent = []

    async def _noop(self, **kw):
        pass

    delete_original_response = _noop

    async def _send(self, content=None, **kw):
        self.sent.append((content, kw))


def test_autocomplete_never_cuts_a_name():
    _conn()

    def ac(text):
        return [c.value for c in asyncio.run(kattis_cmd._names_autocomplete(_Interaction(), text))]

    assert ac('Bo, Ek, stef') == ['Bo, Ek, Stefan Karlsson']
    fits = 'x' * (100 - len(', Stefan Karlsson'))
    assert ac(fits + ', stef') == [fits + ', Stefan Karlsson']
    assert ac(fits + 'x, stef') == []       # was offered as "..., Stefan Karlsso"


def test_replies_fit_discord():
    _conn()
    unknown = ', '.join(f'nobody at all {i}' for i in range(400))
    # With a graph (public "couldn't find" note), and with nothing to show.
    for names in ('Stefan, ' + unknown, unknown):
        it = _Interaction()
        asyncio.run(kattis_cmd._run(it, 'user', names, 10 ** 5, None, None, 0, False))
        (content, kw), = it.sent
        assert len(content) == 2000 and content.endswith('…'), len(content)
        assert ('file' in kw) == names.startswith('Stefan')


def _run_all():
    if kattis_cmd is None:
        print(f'skipped: {_SKIP}')
        return
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
