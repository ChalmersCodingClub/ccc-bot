"""One-off migration (2026-12): give every ranklist row a slug.

Rows scraped before 2026-05-22 have `shortname IS NULL` (slug capture started
then). The bot now reads by slug, so those rows would be invisible. This
script, in ONE transaction on kattis.db:

  1. fills `shortname` on the slugless rows of user_obs / affiliation_obs /
     country_obs from `slug_map.json` (display name -> slug; built by hand
     from later rows, archived Kattis pages and profile lookups) plus the
     SPLITS rules for names shared by two accounts;
  2. fills subdivision_obs from its own later rows (each name has one code);
  3. records the known slug changes in `slug_alias`;
  4. decodes HTML entities that the scraper used to store verbatim
     ("Texas A&amp;M University");
  5. checks that no slugless row is left, else rolls everything back.

Then, on user.db, it stores a slug next to each /setname name that resolves
to exactly one account.

Dry run by default (everything is rolled back); pass --apply to commit. Run it
with the services stopped, after a backup. Running it again is a no-op.

    python3 migrations/backfill_slugs.py [--apply] [--kattis db/kattis.db] [--user db/user.db]
"""
import argparse
import html
import json
import os
import sqlite3

HERE = os.path.dirname(os.path.abspath(__file__))

TABLES = {'user': 'user_obs', 'affiliation': 'affiliation_obs', 'country': 'country_obs'}

# Names that two accounts share: (SQL condition on the slugless row, slug).
SPLITS = {
    # One person, two live accounts. The small one sat on the Chalmers list
    # 2022-10..2024-08 at 74-87 points; the main one never dropped below 244.
    ('user', 'Loke Gustafsson'): [('score < 150', 'loke-gustafsson-7128'),
                                  ('score >= 150', 'esnuid')],
    # Two people: one on the global list (Singapore), one at Chalmers.
    ('user', 'Ryan Tan'): [("context = 'global'", 'ryan-tan10'),
                           ("context <> 'global'", 'ryan-tan5')],
    # The second account (ghazalrb98) first appears 2026-11-24 at 413 points;
    # every old row (2,125+) is the first one's.
    ('user', 'Ghazal Rabiei'): [('1', 'ghazal-rabiei1')],
}

# Slug changes seen in the data: one slug stops (its profile is a 404 now) and
# the next starts within a day or two at the same score, under the same name
# (or, for chrille0313, an account merge on Kattis).
ALIASES = {
    'user': {
        'chrille0313': 'christian-mattsson',
        'kelly-dance1': 'mcpqndq',
        'ahmed-siadomar-0865': 'asiad',
        'svelte': 'haskell',
        'do-khoi-nguyen': 'kelvindokhoi',
        'tyler-zhang': 'tyler-zhang2',
        'mist-rosantsdottir': 'mist-rosantsdottir1',
        'einar-darri-sveinbjornsson-2099': 'einar-darri',
        'schnitzel-enjoyer': 'ea-equals-good',
    },
}

# Text columns the scraper stored without html.unescape.
ENTITY_COLUMNS = [
    ('user_obs', 'display_name'), ('user_obs', 'affiliation'), ('user_obs', 'place'),
    ('affiliation_obs', 'display_name'), ('affiliation_obs', 'subdiv'),
    ('country_obs', 'display_name'), ('subdivision_obs', 'display_name'),
    ('entities', 'display_name'), ('problem_toplist', 'user_display_name'),
]

# /setname names shared by two accounts: which one the Discord user is.
REALNAME_PICKS = {'Ryan Tan': 'ryan-tan5', 'Loke Gustafsson': 'esnuid'}


class Abort(Exception):
    pass


def backfill(conn, slug_map, log=print):
    """Steps 1-5 on an open kattis.db connection, inside the caller's
    transaction. Raises Abort (caller rolls back) if any row stays slugless."""
    for kind, table in TABLES.items():
        names = conn.execute(
            f'SELECT display_name, COUNT(*) FROM {table} WHERE shortname IS NULL GROUP BY 1').fetchall()
        unmapped, done = [], 0
        for name, _ in names:
            rules = SPLITS.get((kind, name))
            if rules is None:
                slug = slug_map[kind].get(name)
                if slug is None:
                    unmapped.append(name)
                    continue
                rules = [('1', slug)]
            for cond, slug in rules:
                done += conn.execute(
                    f'UPDATE {table} SET shortname=? '
                    f'WHERE shortname IS NULL AND display_name=? AND ({cond})', (slug, name)).rowcount
        if unmapped:
            raise Abort(f'{table}: no slug for {len(unmapped)} names: {unmapped[:10]}')
        log(f'{table}: {done} rows backfilled over {len(names)} names')

    names = [r[0] for r in conn.execute(
        'SELECT DISTINCT display_name FROM subdivision_obs WHERE shortname IS NULL')]
    done = 0
    for name in names:
        slugs = [r[0] for r in conn.execute(
            'SELECT DISTINCT shortname FROM subdivision_obs '
            'WHERE display_name=? AND shortname IS NOT NULL', (name,))]
        if len(slugs) != 1:
            raise Abort(f'subdivision_obs: {name!r} has {len(slugs)} codes in later rows: {slugs}')
        done += conn.execute(
            'UPDATE subdivision_obs SET shortname=? WHERE shortname IS NULL AND display_name=?',
            (slugs[0], name)).rowcount
    log(f'subdivision_obs: {done} rows backfilled over {len(names)} names')

    conn.execute(
        'CREATE TABLE IF NOT EXISTS slug_alias ('
        'kind TEXT, shortname TEXT, canonical TEXT, PRIMARY KEY (kind, shortname))')
    n = 0
    for kind, pairs in ALIASES.items():
        for old, new in pairs.items():
            conn.execute('INSERT OR REPLACE INTO slug_alias VALUES (?,?,?)', (kind, old, new))
            n += 1
    log(f'slug_alias: {n} slug changes recorded')

    for table, col in ENTITY_COLUMNS:
        values = [r[0] for r in conn.execute(
            f"SELECT DISTINCT {col} FROM {table} WHERE {col} LIKE '%&%;%'")]
        done = 0
        for v in values:
            if html.unescape(v) != v:
                done += conn.execute(
                    f'UPDATE {table} SET {col}=? WHERE {col}=?', (html.unescape(v), v)).rowcount
        if done:
            log(f'{table}.{col}: HTML entities decoded in {done} rows')

    for table in (*TABLES.values(), 'subdivision_obs'):
        left = conn.execute(f'SELECT COUNT(*) FROM {table} WHERE shortname IS NULL').fetchone()[0]
        if left:
            raise Abort(f'{table}: {left} rows still have no slug')
    log('no slugless ranklist rows left')


def backfill_realnames(uconn, kconn, log=print):
    """Store a slug beside each /setname name that is exactly one account."""
    cols = [r[1] for r in uconn.execute('PRAGMA table_info(realname)')]
    if 'shortname' not in cols:
        uconn.execute('ALTER TABLE realname ADD COLUMN shortname TEXT')
    alias = dict(kconn.execute("SELECT shortname, canonical FROM slug_alias WHERE kind='user'"))
    for discord_id, name in uconn.execute(
            'SELECT discord_id, realname FROM realname WHERE shortname IS NULL').fetchall():
        slugs = {alias.get(r[0], r[0]) for r in kconn.execute(
            'SELECT DISTINCT shortname FROM user_obs WHERE display_name=?', (name,))}
        pick = REALNAME_PICKS.get(name)
        if pick in slugs:
            slugs = {pick}
        if len(slugs) == 1:
            slug = slugs.pop()
            uconn.execute('UPDATE realname SET shortname=? WHERE discord_id=?', (slug, discord_id))
            log(f'realname: {name!r} -> {slug}')
        else:
            log(f'realname: {name!r} left as a name ({len(slugs)} accounts)')


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--apply', action='store_true', help='commit (default: dry run, rolled back)')
    ap.add_argument('--kattis', default='db/kattis.db')
    ap.add_argument('--user', default='db/user.db')
    args = ap.parse_args()

    with open(os.path.join(HERE, 'slug_map.json'), encoding='utf-8') as f:
        slug_map = json.load(f)
    for path in (args.kattis, args.user):
        if not os.path.exists(path):
            raise SystemExit(f'no such database: {path}')

    kconn = sqlite3.connect(args.kattis, timeout=60, isolation_level=None)
    uconn = sqlite3.connect(args.user, timeout=60, isolation_level=None)
    kconn.execute('BEGIN IMMEDIATE')
    uconn.execute('BEGIN IMMEDIATE')
    try:
        backfill(kconn, slug_map)
        backfill_realnames(uconn, kconn)
    except BaseException as e:
        kconn.execute('ROLLBACK')
        uconn.execute('ROLLBACK')
        if isinstance(e, Abort):
            raise SystemExit(f'ABORTED, nothing changed: {e}')
        raise
    if args.apply:
        kconn.execute('COMMIT')
        uconn.execute('COMMIT')
        print('committed')
    else:
        kconn.execute('ROLLBACK')
        uconn.execute('ROLLBACK')
        print('dry run: rolled back (pass --apply to commit)')


if __name__ == '__main__':
    main()
