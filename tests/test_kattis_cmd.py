"""Offline tests for the Discord side of `/kattis`: option choices,
autocomplete and replies. What gets plotted is tests/test_collect.py.

Needs discord.py and matplotlib (kattis_cmd imports both); skipped without.
Run standalone: `python3 tests/test_kattis_cmd.py` (no pytest dependency).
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
except ImportError as e:        # no discord.py / matplotlib here
    kattis_cmd = None
    _SKIP = str(e)


def _conn():
    c = KattisDbConn(':memory:')
    for ts, name in ((1_800_000_000, 'Stefan'), (1_800_086_400, 'Stefan Karlsson')):    # renamed
        with contextlib.redirect_stdout(io.StringIO()):
            c.add_user_rows([[('1', None), (name, 'users/haskell'), ('', None), ('', None), ('110', None)]],
                            'global', ts)
    kattis_cmd.kattis_conn = c
    return c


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


def test_choices_match_what_exists():
    options = {cmd.name: {p.name: [c.value for c in p.choices] for p in cmd.parameters if p.choices}
               for cmd in kattis_cmd.group.commands}
    assert options == {
        'user': {'metric': ['score', 'rank'], 'scope': ['global', 'swe', 'chalmers']},
        'uni': {'metric': ['score', 'rank', 'num_users'], 'scope': ['global', 'swe']},
        'country': {'metric': ['score', 'rank', 'num_users', 'num_affiliations']}}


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
