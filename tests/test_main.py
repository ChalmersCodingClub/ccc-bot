"""Offline tests for `main.py`: it starts without a database, and the account
commands work together. Discord and Kattis are stubbed.

Importing main opens db/*.db in the working directory, so this runs in a
temporary one. Needs discord.py and matplotlib; skipped without.
Run standalone: `python3 tests/test_main.py` (no pytest dependency).
"""
import asyncio
import contextlib
import io
import os
import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

_TMP = tempfile.TemporaryDirectory()
os.mkdir(os.path.join(_TMP.name, 'db'))
os.chdir(_TMP.name)

try:
    from discord import app_commands
    import main
except ImportError as e:        # no discord.py / matplotlib here
    main = None
    _SKIP = str(e)

from db import KattisReader

NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)
PAGE = """<span class="image_info-text-main image_info-text-main-header pr-1">Ada L</span>
<span class="info_label">Rank</span> <span class="important_text">7</span>
<span class="info_label">Score</span> <span class="important_text">123.4</span>"""


def _interaction(user=1, at=NOW):
    sent = []

    async def send(content=None, **kw):
        sent.append(content)

    async def defer(**kw):
        pass

    return SimpleNamespace(user=SimpleNamespace(id=user), created_at=at, sent=sent,
                           response=SimpleNamespace(defer=defer, send_message=send),
                           followup=SimpleNamespace(send=send))


def _run(command, *args, **kw):
    it = _interaction(**kw)
    asyncio.run(command.callback(it, *args))
    reply, = it.sent
    return reply


def test_bot_reads_through_a_read_only_connection():
    assert type(main.kattis_conn) is KattisReader
    try:
        main.kattis_conn.conn.execute('DELETE FROM user_obs')
    except sqlite3.OperationalError as e:
        assert 'readonly' in str(e)
    else:
        raise AssertionError('the bot can write to kattis.db')


def test_track_then_setname_then_whoami():
    main.scraper.download_html = lambda url: PAGE
    assert main.kattis_conn.resolve('user', 'Ada L') == []      # index loaded and cached
    assert 'Now tracking `ada`' in _run(main.track_user, 'https://open.kattis.com/users/ada')
    # Written through the scraper's connection, read through the bot's.
    assert '`ada`' in _run(main.setname, 'Ada L')
    assert _run(main.whoami) == 'You are `Ada L` (Kattis account `ada`)!'
    _run(main.forgetme)
    assert "I don't know" in _run(main.whoami)


def test_track_user_cooldown():
    check, = main.track_user.checks

    def allowed(user, at):
        async def go():
            return await check(_interaction(user, at))
        try:
            return asyncio.run(go())
        except app_commands.CommandOnCooldown as e:
            return e

    assert [allowed(10, NOW) for _ in range(5)] == [True] * 5
    error = allowed(10, NOW + timedelta(minutes=10))
    assert isinstance(error, app_commands.CommandOnCooldown)
    assert allowed(11, NOW) is True                             # per person
    assert allowed(10, NOW + timedelta(minutes=61)) is True     # and it ends

    it = _interaction()
    asyncio.run(main.track_user.on_error(it, error))
    assert it.sent == ['You can use `/track-user` 5 times an hour. Try again in 51 min.'], it.sent


def test_other_track_user_errors_are_still_logged():
    it, err = _interaction(), io.StringIO()
    with contextlib.redirect_stderr(err):
        asyncio.run(main.track_user.on_error(it, app_commands.AppCommandError('boom')))
    assert 'boom' in err.getvalue() and it.sent == []


def _run_all():
    if main is None:
        print(f'skipped: {_SKIP}')
        return
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
