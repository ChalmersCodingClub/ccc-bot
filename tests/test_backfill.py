"""Offline tests for the one-off slug backfill (`migrations/backfill_slugs.py`)
and for the HTML-entity decoding it repairs.

Rows scraped before 2026-05-22 have no slug; the bot reads by slug, so the
backfill has to give every one of them a slug — and must change nothing at
all if it cannot. DBs are in-memory.
Run standalone: `python3 tests/test_backfill.py` (no pytest dependency).
"""
import os
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'migrations'))

import backfill_slugs as bf
from db import KattisDbConn, UserDbConn
from scraper.http_client import KattisHttpClient
from scraper.scraper import parse_user_page

MAP = {'user': {'Old Only': 'old-only', 'Ada': 'ada', 'Brians': '~brians'},
       'affiliation': {'Texas A&amp;M University': 'tamu.edu'},
       'country': {'Sweden': 'SWE'}}
quiet = lambda *a: None


def _db():
    c = KattisDbConn(':memory:')
    u = lambda ts, ctx, sn, name, score: c.conn.execute(
        'INSERT INTO user_obs VALUES (?,?,?,?,?,?,?,?)', (ts, ctx, sn, name, 1, score, 'Sweden', 'Texas A&amp;M University'))
    u(1, 'global', None, 'Old Only', 5.0)
    u(1, 'global', None, 'Ada', 6.0)
    u(9, 'global', 'ada', 'Ada', 7.0)
    u(1, 'global', None, 'Brians', 8.0)
    u(1, 'chalmers', None, 'Loke Gustafsson', 80.0)
    u(1, 'chalmers', None, 'Loke Gustafsson', 500.0)
    u(1, 'global', None, 'Ryan Tan', 3000.0)
    u(1, 'swe', None, 'Ryan Tan', 2500.0)
    u(1, 'chalmers', None, 'Ryan Tan', 2500.0)
    u(1, 'global', None, 'Ghazal Rabiei', 2400.0)
    u(9, 'global', 'ghazalrb98', 'Ghazal Rabiei', 413.0)
    u(9, 'global', 'jean', 'Jean L&#039;orange', 1.0)
    c.conn.execute("INSERT INTO affiliation_obs VALUES (1,'global',NULL,'Texas A&amp;M University',1,1.0,'',5)")
    c.conn.execute("INSERT INTO affiliation_obs VALUES (9,'global','tamu.edu','Texas A&amp;M University',1,1.0,'',5)")
    c.conn.execute("INSERT INTO country_obs VALUES (1,'global',NULL,'Sweden',1,1.0,5,5)")
    c.conn.execute("INSERT INTO subdivision_obs VALUES (1,'swe',NULL,'Skåne County',1,1.0,'SWE')")
    c.conn.execute("INSERT INTO subdivision_obs VALUES (9,'swe','SWE/M','Skåne County',1,1.0,'SWE')")
    c.conn.execute("INSERT INTO entities (kind, shortname, display_name) VALUES ('affiliation','tamu.edu','Texas A&amp;M University')")
    c.conn.commit()
    return c


def test_backfill_gives_every_row_a_slug():
    c = _db()
    bf.backfill(c.conn, MAP, log=quiet)
    got = lambda sql: c.conn.execute(sql).fetchall()
    assert got("SELECT shortname FROM user_obs WHERE display_name='Old Only'") == [('old-only',)]
    assert got("SELECT DISTINCT shortname FROM user_obs WHERE display_name='Ada'") == [('ada',)]
    # The placeholder for an account that was never found is just another key.
    assert got("SELECT shortname FROM user_obs WHERE display_name='Brians'") == [('~brians',)]
    # Names two accounts share are split by the SPLITS rules.
    assert got("SELECT score, shortname FROM user_obs WHERE display_name='Loke Gustafsson' ORDER BY 1") == [
        (80.0, 'loke-gustafsson-7128'), (500.0, 'esnuid')]
    assert got("SELECT context, shortname FROM user_obs WHERE display_name='Ryan Tan' ORDER BY 1") == [
        ('chalmers', 'ryan-tan5'), ('global', 'ryan-tan10'), ('swe', 'ryan-tan5')]
    assert got("SELECT timestamp, shortname FROM user_obs WHERE display_name='Ghazal Rabiei' ORDER BY 1") == [
        (1, 'ghazal-rabiei1'), (9, 'ghazalrb98')]
    assert got("SELECT DISTINCT shortname FROM subdivision_obs") == [('SWE/M',)]
    assert got("SELECT shortname FROM country_obs") == [('SWE',)]
    # HTML entities are decoded everywhere, after the names were matched.
    assert got("SELECT DISTINCT shortname, display_name FROM affiliation_obs") == [('tamu.edu', 'Texas A&M University')]
    assert got("SELECT DISTINCT affiliation FROM user_obs") == [('Texas A&M University',)]
    assert got("SELECT display_name FROM user_obs WHERE shortname='jean'") == [("Jean L'orange",)]
    assert got("SELECT display_name FROM entities") == [('Texas A&M University',)]
    assert ('user', 'svelte', 'haskell') in got('SELECT * FROM slug_alias')
    for t in ('user_obs', 'affiliation_obs', 'country_obs', 'subdivision_obs'):
        assert got(f'SELECT COUNT(*) FROM {t} WHERE shortname IS NULL') == [(0,)]

    # ...and the bot can read the old rows: one line per account.
    c._dirs.clear()
    assert sorted(c.resolve('user', 'Loke Gustafsson')) == ['esnuid', 'loke-gustafsson-7128']
    assert [r.score for r in dict(c.history(0, 'user', ['ada'], 'global'))['ada']] == [6.0, 7.0]

    # Running it again changes nothing.
    before = c.conn.total_changes
    bf.backfill(c.conn, MAP, log=quiet)
    assert c.conn.execute('SELECT COUNT(*) FROM slug_alias').fetchone()[0] == len(bf.ALIASES['user'])
    assert c.conn.total_changes - before == len(bf.ALIASES['user'])     # only the alias upserts


def test_backfill_aborts_on_an_unmapped_name():
    c = _db()
    c.conn.execute("INSERT INTO user_obs VALUES (1,'global',NULL,'Nobody Knows',1,1.0,'','')")
    c.conn.commit()
    try:
        bf.backfill(c.conn, MAP, log=quiet)
    except bf.Abort as e:
        assert 'Nobody Knows' in str(e)
    else:
        raise AssertionError('expected Abort')
    # main() rolls back on Abort, so a half-done backfill is never committed.
    c.conn.rollback()
    assert c.conn.execute('SELECT COUNT(*) FROM user_obs WHERE shortname IS NOT NULL').fetchone()[0] == 3


def test_backfill_aborts_on_an_ambiguous_subdivision():
    c = _db()
    c.conn.execute("INSERT INTO subdivision_obs VALUES (9,'swe','SWE/X','Skåne County',1,1.0,'SWE')")
    try:
        bf.backfill(c.conn, MAP, log=quiet)
    except bf.Abort as e:
        assert 'Skåne County' in str(e)
    else:
        raise AssertionError('expected Abort')


def test_realnames_get_a_slug_when_they_are_one_account():
    c = _db()
    bf.backfill(c.conn, MAP, log=quiet)
    c.conn.execute("INSERT INTO user_obs VALUES (9,'chalmers','svelte','Stefan',1,1.0,'','')")
    c.conn.execute("INSERT INTO user_obs VALUES (10,'chalmers','haskell','Stefan',1,1.0,'','')")
    # A user.db from before the shortname column existed.
    u = sqlite3.connect(':memory:')
    u.execute('CREATE TABLE realname (discord_id TEXT PRIMARY KEY, realname TEXT)')
    u.executemany('INSERT INTO realname VALUES (?,?)', [
        ('1', 'Ada'), ('2', 'Ryan Tan'), ('3', 'Loke Gustafsson'), ('4', 'Stefan'),
        ('5', 'Not On Kattis'), ('6', 'Ghazal Rabiei')])
    bf.backfill_realnames(u, c.conn, log=quiet)
    assert dict(u.execute('SELECT realname, shortname FROM realname')) == {
        'Ada': 'ada',
        'Ryan Tan': 'ryan-tan5',            # REALNAME_PICKS
        'Loke Gustafsson': 'esnuid',        # REALNAME_PICKS
        'Stefan': 'haskell',                # both slugs are one account (slug_alias)
        'Not On Kattis': None,              # stays a name, looked up on use
        'Ghazal Rabiei': None,              # two accounts, no pick: stays a name
    }
    bf.backfill_realnames(u, c.conn, log=quiet)     # again: no error, same result
    assert u.execute("SELECT shortname FROM realname WHERE realname='Ada'").fetchone() == ('ada',)


def test_user_db_stores_the_slug():
    u = UserDbConn(':memory:')
    assert u.get_identity('1') is None
    u.set_realname('1', 'Ada')
    assert u.get_identity('1') == ('Ada', None) and u.get_realname('1') == 'Ada'
    u.set_realname('1', 'Ada Lovelace', 'ada')
    assert u.get_identity('1') == ('Ada Lovelace', 'ada')
    u.remove_realname('1')
    assert u.get_identity('1') is None
    # An existing table without the column is migrated on open.
    u.conn.execute('DROP TABLE realname')
    u.conn.execute('CREATE TABLE realname (discord_id TEXT PRIMARY KEY, realname TEXT)')
    u.conn.execute("INSERT INTO realname VALUES ('2', 'Bob')")
    u.create_realname_table()
    assert u.get_identity('2') == ('Bob', None)


def test_scraper_decodes_html_entities():
    """Stored verbatim until 2026-12: "Texas A&amp;M University" could be
    neither typed nor read. Decoded after the tags are stripped, so escaped
    markup stays text."""
    cell = KattisHttpClient.parse_cell(None, '<a href="/affiliations/tamu.edu">Texas A&amp;M  University</a>')
    assert cell == ('Texas A&M University', 'affiliations/tamu.edu'), cell
    assert KattisHttpClient.parse_cell(None, 'Jean Niklas L&#039;orange')[0] == "Jean Niklas L'orange"
    assert KattisHttpClient.parse_cell(None, '<b>x</b> &lt;script&gt;')[0] == 'x <script>'
    page = ('<span class="image_info-text-main">Jean L&#039;orange</span>'
            '<span class="info_label">Rank</span><span class="important_text">7</span>'
            '<span class="info_label">Score</span><span class="important_text">1.0</span>')
    assert parse_user_page(page) == ("Jean L'orange", 7, 1.0)


def test_shipped_map_is_well_formed():
    """Every legacy name maps to one non-empty slug of the right shape; names
    handled by SPLITS are not also in the map."""
    import json, re
    with open(os.path.join(ROOT, 'migrations', 'slug_map.json'), encoding='utf-8') as f:
        m = json.load(f)
    assert set(m) == {'user', 'affiliation', 'country'}
    for name, slug in m['user'].items():
        assert re.fullmatch(r'~?[a-z0-9._-]+', slug), (name, slug)
        assert ('user', name) not in bf.SPLITS, name
    for name, slug in m['affiliation'].items():
        assert re.fullmatch(r'[a-z0-9.-]+', slug), (name, slug)
    for name, slug in m['country'].items():
        assert re.fullmatch(r'[A-Z]{3}', slug), (name, slug)
    # A slug the map points at is never itself an earlier slug of an account.
    assert not set(m['user'].values()) & set(bf.ALIASES['user'])


def _run_all():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()
