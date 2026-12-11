"""Offline tests for `KattisDbConn.split_names` (the bot's `names` option) and
`distinct_display_names` (its autocomplete).

`/kattis` takes comma-separated names, but some display names contain commas
("Birkbeck, University of London" — 18 affiliations and 6 users in prod,
2026-12). A plain split(',') cut those in two, so they could never be plotted
even though autocomplete offers them.
Run standalone: `python3 tests/test_names.py` (no pytest dependency).
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db.kattis_db_conn as kdb
from db import KattisDbConn


def _conn():
    c = KattisDbConn(':memory:')
    for i, (slug, name) in enumerate([
            ('bbk.ac.uk', 'Birkbeck, University of London'),
            ('kth.se', 'KTH'),
            ('a.b.c', 'A, B, C'),
            ('a', 'A'),
            ('london.ac.uk', 'University of London')]):
        c.add_affiliation_rows(
            [[(str(i + 1), None), (name, f'affiliations/{slug}'), ('', None), ('5', None), ('1.0', None)]],
            'global', 1000 + i)
    return c


def test_plain_split_unchanged():
    c = _conn()
    assert c.split_names('uni', 'KTH, Chalmers ,  Lund') == ['KTH', 'Chalmers', 'Lund']
    assert c.split_names('uni', '') == []
    assert c.split_names('uni', ' , ,KTH,,') == ['KTH']
    assert c.split_names('uni', 'Unknown, Also Unknown') == ['Unknown', 'Also Unknown']


def test_comma_names_are_kept_whole():
    c = _conn()
    assert c.split_names('uni', 'Birkbeck, University of London') == ['Birkbeck, University of London']
    assert c.split_names('uni', 'KTH, Birkbeck, University of London, Lund') == [
        'KTH', 'Birkbeck, University of London', 'Lund']
    # Spacing around the commas doesn't matter.
    assert c.split_names('uni', 'Birkbeck ,University of London,KTH') == [
        'Birkbeck, University of London', 'KTH']
    # Longest known name wins over its pieces, which are names themselves.
    assert c.split_names('uni', 'A, B, C, A, University of London') == ['A, B, C', 'A', 'University of London']


def test_names_are_per_type():
    # The same text is not a *user* name, so for users it is two names.
    assert _conn().split_names('user', 'Birkbeck, University of London') == [
        'Birkbeck', 'University of London']


def test_many_names():
    # Enough pieces to need more than one IN (...) chunk.
    c = _conn()
    text = ', '.join(f'n{i}' for i in range(400)) + ', Birkbeck, University of London'
    out = c.split_names('uni', text)
    assert len(out) == 401 and out[-1] == 'Birkbeck, University of London'


def _users(c, names, ts=1000):
    c.add_user_rows(
        [[(str(i + 1), None), (n, f'users/u{ts}-{i}'), ('', None), ('', None), ('1.0', None)]
         for i, n in enumerate(names)], 'global', ts)


def test_autocomplete_matching_and_order():
    c = KattisDbConn(':memory:')
    _users(c, ['Joshua Andersson', 'anders And', 'Åke Andersson', 'Zandersson', 'Bo Ek',
               'Anders Zorn', 'ANDERS berg'])
    _users(c, ['Bo Ek'], ts=2000)       # seen twice, listed once
    ac = lambda q, limit=25: c.distinct_display_names('user', q, limit)

    # Prefix matches first, then later-word matches, then other substrings;
    # alphabetical (case-insensitive) within each group.
    assert ac('and') == ['anders And', 'ANDERS berg', 'Anders Zorn',
                         'Joshua Andersson', 'Åke Andersson', 'Zandersson'], ac('and')
    assert ac('AND', 2) == ['anders And', 'ANDERS berg']
    assert ac('åke') == ['Åke Andersson']           # Unicode case-insensitive
    assert ac('  bo ') == ['Bo Ek']
    assert ac('nope') == []
    assert ac('100%') == [] and ac('_') == []       # nothing is a wildcard
    assert ac('', 3) == ['anders And', 'ANDERS berg', 'Anders Zorn']
    assert c.distinct_display_names('uni', 'and') == []     # per type
    assert c.distinct_display_names('bogus', 'and') == []


def test_autocomplete_does_not_query_per_keystroke():
    """The name list is loaded once and reused: a query per keystroke cost up
    to ~70ms each on prod and queued behind other reads on the shared
    connection. It is reloaded after NAMES_CACHE_SECONDS, which is when a
    newly scraped name shows up."""
    c = KattisDbConn(':memory:')
    _users(c, ['Ada', 'Bob'])
    queries = []
    c.conn.set_trace_callback(queries.append)
    assert c.distinct_display_names('user', 'a') == ['Ada']
    n = len(queries)
    assert n == 1, queries
    for q in ('', 'a', 'b', 'bo', 'zzz'):
        c.distinct_display_names('user', q)
    assert len(queries) == n, queries
    c.conn.set_trace_callback(None)

    _users(c, ['Alva'], ts=2000)
    assert c.distinct_display_names('user', 'a') == ['Ada']             # still cached
    loaded_at, names = c._names['user']
    c._names['user'] = (loaded_at - kdb.NAMES_CACHE_SECONDS - 1, names)  # expire it
    assert c.distinct_display_names('user', 'a') == ['Ada', 'Alva']


def _run_all():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
