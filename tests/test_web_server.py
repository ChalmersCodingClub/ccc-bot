"""Offline tests for the web app's HTTP layer (web/__main__.py), over a real
socket and a read-only database file. Needs aiohttp; skipped without.
Run standalone: `python3 tests/test_web_server.py` (no pytest dependency).
"""
import asyncio
import contextlib
import io
import os
import re
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from db import KattisDbConn, KattisReader

try:
    from aiohttp.test_utils import TestClient, TestServer
    import web.__main__ as web_main
    from web.__main__ import make_app
except ImportError as e:
    make_app = None
    _SKIP = str(e)


def _with_client(use):
    async def go(path):
        async with TestClient(TestServer(make_app(KattisReader(path)))) as client:
            return await use(client)

    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, 'kattis.db')
        c = KattisDbConn(path)
        with contextlib.redirect_stdout(io.StringIO()):
            c.add_user_rows([[('1', None), ('Ada', 'users/ada'), ('', None), ('', None), ('5', None)]], 'global', 86400 * 20000)
        c.conn.close()
        return asyncio.run(go(path))


def test_api():
    async def use(client):
        for path, status in [('/api/meta', 200), ('/api/search?q=ad', 200), ('/api/search', 200),
                             ('/api/top/user/global', 200), ('/api/history/user/ada', 200),
                             ('/api/history/user/bob', 404), ('/api/history/nope/ada', 400),
                             ('/api/top/user/nowhere', 404), ('/api/top/user/global?n=x', 400),
                             ('/api/top/user/global?n=999', 400), ('/api/nothing', 404)]:
            r = await client.get(path)
            assert r.status == status, (path, r.status)
            if path != '/api/nothing':
                assert ('error' in await r.json()) == (status != 200), path
                # Never let a cache hold on to an error.
                assert r.headers['Cache-Control'] == ('public, max-age=600' if status == 200 else 'no-store'), path
        r = await client.get('/api/history/user/ada')
        assert (await r.json())['score'] == [5]
        assert r.headers['Content-Encoding'] == 'gzip'
        r = await client.get('/api/history/user/ada', headers={'Accept-Encoding': 'identity'})
        assert 'Content-Encoding' not in r.headers and (await r.json())['score'] == [5]
        assert (await client.post('/api/meta')).status == 405
    _with_client(use)


def test_histories_are_kept_and_never_run_side_by_side():
    running, most, calls = 0, 0, []

    class Slow(web_main.Api):
        def history(self, kind, slug):
            nonlocal running, most
            running += 1
            most = max(most, running)
            calls.append(slug)
            time.sleep(0.02)
            running -= 1
            return super().history(kind, slug)

    async def use(client):
        get = lambda path: client.get(path)
        rs = await asyncio.gather(*(get(f'/api/history/user/{s}') for s in ('ada', 'ada', 'ada', 'x1', 'x2')))
        assert [r.status for r in rs] == [200, 200, 200, 404, 404]
        assert most == 1 and sorted(calls) == ['ada', 'x1', 'x2'], (most, calls)
        await get('/api/history/user/x1')           # "not found" is not kept: they may show up
        assert calls.count('x1') == 2

    real, web_main.Api = web_main.Api, Slow
    try:
        _with_client(use)
    finally:
        web_main.Api = real


def test_pages_and_headers():
    async def use(client):
        r = await client.get('/')
        page = await r.text()
        assert r.status == 200 and '<h1>' in page
        assert 'Disallow: /api/' in await (await client.get('/robots.txt')).text()
        # Every file the page needs exists here: nothing comes from another host.
        files = re.findall(r'(?:src|href)="([^"]+)"', page)
        local = [f for f in files if f.startswith('/')]
        assert len(local) >= 5 and [f for f in files if f not in local] == ['https://open.kattis.com']
        for path in local:
            r = await client.get(path)
            assert r.status == 200 and r.headers['Cache-Control'] == 'no-cache', path
        # The headers are on every kind of answer, errors included.
        for path in ('/', '/static/app.js', '/api/meta', '/api/history/user/bob', '/nope'):
            h = (await client.get(path)).headers
            assert "script-src 'self'" in h['Content-Security-Policy'] and h['X-Content-Type-Options'] == 'nosniff', path
        # Only web/static is served.
        for path in ('/static/../__main__.py', '/static/%2e%2e/__main__.py', '/static/..%2f..%2ftoken.txt', '/static/'):
            assert (await client.get(path)).status in (403, 404), path
        # No inline script or style: the policy above would block it.
        assert not re.search(r'<script(?![^>]*\bsrc=)|<style|\sstyle=|\son\w+=', page)
    _with_client(use)


def _run_all():
    if make_app is None:
        print(f'skipped: {_SKIP}')
        return
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
