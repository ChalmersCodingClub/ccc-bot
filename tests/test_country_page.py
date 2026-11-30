"""Offline tests for country-page table routing (`country_tables`).

Country tables are found by their `<h2 class="strip-title">Top N <kind> from
…` heading, not by position — Kattis reordered the page ~2026-11-25 (users
ahead of affiliations) and index-based routing fed users into affiliation_obs,
REJECT-ALL'ing and rolling back every country scrape. No network.
Run standalone: `python3 tests/test_country_page.py` (no pytest dependency).
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scraper.http_client import KattisHttpClient
from scraper.scraper import country_tables

client = KattisHttpClient.__new__(KattisHttpClient)  # parsing only, no DB


def _section(kind, n, rows):
    body = "".join(f"<tr>{''.join(f'<td>{c}</td>' for c in r)}</tr>" for r in rows)
    return (f'<h2 class="strip-title">Top {n} {kind} from Sweden</h2>\n'
            f'<table class="table2 "><thead></thead><tbody>{body}</tbody></table>\n')


USERS = _section('users', 100, [['1', '<a href="/users/andbjo">Andreas</a>',
                                 '<a href="/countries/SWE/M">Skåne</a>', '', '12,525.4']])
AFFS = _section('affiliations', 32, [['1', '<a href="/affiliations/kth.se">KTH</a>',
                                      '<a href="/countries/SWE/AB">Stockholm</a>', '2178', '5,676.2']])
SUBS = _section('subdivisions', 21, [['1', '<a href="/countries/SWE/M">Skåne</a>', '5,676.8']])


def _check(html, kinds):
    t = country_tables(client, html)
    assert sorted(t) == sorted(kinds), t
    if 'users' in t:
        assert t['users'][0][1][1] == 'users/andbjo', t['users']
    if 'affiliations' in t:
        assert t['affiliations'][0][1][1] == 'affiliations/kth.se', t['affiliations']
    if 'subdivisions' in t:
        assert t['subdivisions'][0][1][1] == 'countries/SWE/M', t['subdivisions']


def test_current_order():   # users, affiliations, subdivisions (since ~2026-11-25)
    _check(USERS + AFFS + SUBS, ['users', 'affiliations', 'subdivisions'])


def test_old_order():       # affiliations, users, subdivisions (before)
    _check(AFFS + USERS + SUBS, ['users', 'affiliations', 'subdivisions'])


def test_no_subdivisions():  # e.g. ISL
    _check(USERS + AFFS, ['users', 'affiliations'])


def test_heading_without_table():
    html = '<h2 class="strip-title">Top 0 affiliations from X</h2><p>none</p>' + USERS
    t = country_tables(client, html)
    assert t['affiliations'] == [] and t['users'][0][1][1] == 'users/andbjo', t


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
