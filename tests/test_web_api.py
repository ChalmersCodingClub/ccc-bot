"""Offline tests for the web app's data layer (web/api.py) and the reads that
only it uses. The one that matters most: the site is public, so nothing may lead
from an earlier name or slug to the current account.
Run standalone: `python3 tests/test_web_api.py` (no pytest dependency).
"""
import contextlib
import io
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from db import KattisDbConn
from web.api import Api, BadRequest, NotFound

DAY = 86400
D0 = 20_000                 # a day number
T = D0 * DAY + 3600


def _users(c, ts, context, users):
    c.add_user_rows([[(str(i + 1), None), (n, f'users/{s}'), ('', None), ('', None), (str(score), None)]
                     for i, (n, s, score) in enumerate(users)], context, ts)


def _api():
    c = KattisDbConn(':memory:')
    with contextlib.redirect_stdout(io.StringIO()):
        _users(c, T, 'global', [('Secret Oldname', 'old-slug', 100), ('Göran Ek', 'goran', 90)])
        _users(c, T + 60, 'chalmers', [('Göran Ek', 'goran', 91)])
        _users(c, T + DAY, 'global', [('Alva Ny', 'alva', 110), ('Göran Ek', 'goran', 92), ('Göran Ek', 'goran2', 5)])
        _users(c, T + 3 * DAY, 'DNK', [('Göran Ek', 'goran', 95)])
        c.add_affiliation_rows([[('1', None), ('Chalmers', 'affiliations/chalmers.se'), ('', None), ('7', None), ('50', None)]], 'global', T)
        c.add_country_rows([[('1', None), ('Denmark', 'countries/DNK'), ('40', None), ('3', None), ('60', None)]], 'global', T)
    c.add_alias('user', 'old-slug', 'alva')
    return Api(c)


def _raises(exc, f, *args):
    try:
        f(*args)
    except exc:
        return
    raise AssertionError(f'expected {exc.__name__} for {args}')


def _found(api, text):
    return [(r['kind'], r['slug']) for r in api.search(text)['results']]


def test_earlier_names_and_slugs_lead_nowhere():
    api = _api()
    # The bot does find the account this way, so the data is there to leak.
    assert api.reader.resolve('user', 'Secret Oldname') == ['alva']
    for text in ('secret', 'Secret Oldname', 'old-slug', 'oldname',
                 'https://open.kattis.com/users/old-slug'):
        assert _found(api, text) == [], text
    _raises(NotFound, api.history, 'user', 'old-slug')
    # The current account keeps its whole line, without saying what it was called.
    h = api.history('user', 'alva')
    assert h['score'] == [100, 110] and h['name'] == 'Alva Ny'
    for answer in (h, api.meta(), api.top('user', 'global', 5), api.search('a')):
        text = json.dumps(answer).lower()
        assert 'secret' not in text and 'old-slug' not in text, text


def test_search():
    api = _api()
    assert _found(api, 'goran') == [('user', 'goran'), ('user', 'goran2')]      # without the accent
    assert _found(api, 'GÖRAN') == _found(api, ' ek ') == _found(api, 'goran')
    assert _found(api, 'dnk') == [('country', 'DNK')]                           # by slug
    assert _found(api, 'https://open.kattis.com/affiliations/chalmers.se?x=1') == [('uni', 'chalmers.se')]
    assert _found(api, '') == _found(api, '  ') == _found(api, '100%') == []
    _raises(BadRequest, api.search, 'x' * 101)


def test_history_is_one_row_per_day():
    h = _api().history('user', 'goran')
    assert h['days'] == [D0, D0 + 1, D0 + 3]
    assert h['score'] == [91, 92, 95]                   # the day's last, from any list
    # Rank per ranklist, never merged; also from lists the bot doesn't offer.
    assert h['rank'] == {'global': [2, 2, None], 'chalmers': [1, None, None], 'DNK': [None, None, 1]}
    assert 'num_users' not in h
    c = _api().history('country', 'DNK')
    assert (c['num_users'], c['num_affiliations']) == ([40], [3])


def test_bad_requests():
    api = _api()
    _raises(NotFound, api.history, 'user', 'nobody')
    _raises(BadRequest, api.history, 'problem', 'x')
    _raises(NotFound, api.top, 'user', 'nowhere', 5)
    for n in (0, -1, 17):
        _raises(BadRequest, api.top, 'user', 'global', n)


def test_lists():
    api = _api()
    meta = api.meta()
    assert meta['latest'] == T + 3 * DAY
    assert meta['lists']['user'] == [{'id': 'global', 'name': 'World'}, {'id': 'chalmers', 'name': 'Chalmers'},
                                     {'id': 'DNK', 'name': 'Denmark'}]
    assert [r['slug'] for r in api.top('user', 'DNK', 5)['results']] == ['goran']
    assert [r['slug'] for r in api.top('user', 'global', 2)['results']] == ['alva', 'goran']
    assert Api(KattisDbConn(':memory:')).meta() == {'lists': {'user': [], 'uni': [], 'country': []}, 'latest': None}


def test_query_plans():
    """No full scans: both run on every page view."""
    c = _api().reader
    seen = []
    c.conn.set_trace_callback(seen.append)
    c.observations('user', 'goran')
    c.ranklists('user')
    c.conn.set_trace_callback(None)
    for sql in seen:
        plan = [r[3] for r in c.conn.execute('EXPLAIN QUERY PLAN ' + sql)]
        assert not any(p.startswith('SCAN user_obs') for p in plan), (sql, plan)


def _run_all():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
