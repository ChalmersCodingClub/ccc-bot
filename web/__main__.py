"""The web app's HTTP server: `python -m web`. Read-only and public.

Listens on localhost; nginx is meant to sit in front of it.
"""

import argparse
import asyncio
import collections
import concurrent.futures
import gzip
import json
import pathlib
import time

from aiohttp import web

from db import KattisReader
from graph_data import METRICS

from .api import Api, BadRequest, NotFound

STATIC = pathlib.Path(__file__).parent / 'static'
DATA_MAX_AGE = 600      # seconds; the data changes about once a day
MAX_KEPT = 1000         # finished histories in memory, about 8 KB each

_HEADERS = {
    # Names are typed by strangers. Even if one got into the page as markup, no
    # script but our own files may run.
    'Content-Security-Policy': "default-src 'none'; script-src 'self'; style-src 'self'; "
                               "img-src 'self' data:; connect-src 'self'; base-uri 'none'; "
                               "form-action 'none'; frame-ancestors 'none'",
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'strict-origin-when-cross-origin',
}


async def _add_headers(request, response):
    for k, v in _HEADERS.items():
        response.headers.setdefault(k, v)


class _Answers:
    """Runs API calls off the event loop, giving (status, gzipped JSON).

    Histories run one at a time on a thread of their own: sqlite3 passes the GIL
    around on every row, so six at once were six times slower than one by one.
    Other calls barely touch the database and must not queue behind them."""

    def __init__(self):
        self._history = concurrent.futures.ThreadPoolExecutor(1)
        self._kept = collections.OrderedDict()      # path -> (expires, body); only this thread

    async def history(self, request, call):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._history, self._remembered, request, call)

    async def other(self, request, call):
        return await asyncio.to_thread(self._run, request, call)

    @staticmethod
    def _run(request, call):
        try:
            data, status = call(request), 200
        except BadRequest as e:
            data, status = {'error': str(e)}, 400
        except NotFound as e:
            data, status = {'error': str(e)}, 404
        return status, gzip.compress(json.dumps(data).encode(), 6)

    def _remembered(self, request, call):
        key, now = request.path, time.monotonic()
        expires, body = self._kept.get(key, (0, None))
        if now < expires:
            return 200, body
        status, body = self._run(request, call)
        if status == 200:
            self._kept.pop(key, None)
            self._kept[key] = (now + DATA_MAX_AGE, body)
            if len(self._kept) > MAX_KEPT:
                self._kept.popitem(last=False)
        return status, body


def _json(run, call):
    """A handler answering with call(request), through _Answers.history/other."""
    async def handler(request):
        status, body = await run(request, call)
        headers = {
            'Cache-Control': f'public, max-age={DATA_MAX_AGE}' if status == 200 else 'no-store',
            'Vary': 'Accept-Encoding'}
        if 'gzip' in request.headers.get('Accept-Encoding', ''):
            headers['Content-Encoding'] = 'gzip'
        else:
            body = gzip.decompress(body)
        return web.Response(status=status, body=body, headers=headers,
                            content_type='application/json', charset='utf-8')
    return handler


def _int(request, name, default):
    try:
        return int(request.query.get(name, default))
    except ValueError:
        raise BadRequest(f'{name} must be a number') from None


async def _index(request):
    # no-cache: revalidate (by ETag) on every load, so a deploy shows at once.
    return web.FileResponse(STATIC / 'index.html', headers={'Cache-Control': 'no-cache'})


async def _robots(request):
    return web.Response(text='User-agent: *\nDisallow: /api/\n')


async def _static_no_cache(request, response):
    if request.path.startswith('/static/'):
        response.headers['Cache-Control'] = 'no-cache'


def make_app(reader):
    api, answers = Api(reader), _Answers()
    other, history = answers.other, answers.history
    app = web.Application()
    app.on_response_prepare.append(_add_headers)
    app.on_response_prepare.append(_static_no_cache)
    app.add_routes([
        web.get('/', _index),
        web.get('/robots.txt', _robots),
        web.get('/api/meta', _json(other, lambda r: api.meta())),
        web.get('/api/search', _json(other, lambda r: api.search(r.query.get('q', '')))),
        web.get('/api/top/{kind}/{list}', _json(
            other, lambda r: api.top(r.match_info['kind'], r.match_info['list'], _int(r, 'n', 5)))),
        web.get('/api/history/{kind}/{slug}', _json(
            history, lambda r: api.history(r.match_info['kind'], r.match_info['slug']))),
        web.static('/static', STATIC),
    ])
    return app


def main():
    p = argparse.ArgumentParser(prog='python -m web', description=__doc__.splitlines()[0])
    p.add_argument('--db', default='db/kattis.db')
    p.add_argument('--host', default='127.0.0.1')
    p.add_argument('--port', type=int, default=8450)
    a = p.parse_args()
    reader = KattisReader(a.db)
    for kind in METRICS:
        reader.search(kind, "a")         # load the name index before the first visitor
    # No access log: nginx keeps one, and this would only repeat it.
    web.run_app(make_app(reader), host=a.host, port=a.port, access_log=None)


if __name__ == '__main__':
    main()
