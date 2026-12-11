import contextlib
import functools
import re
import sqlite3
import threading
import time
from collections import namedtuple
from datetime import datetime


# Named row returned by history(). Carries a superset of the per-type metrics;
# fields not applicable to a given entity kind are None. Lets the bot's plot
# loop select a metric by attribute name instead of a per-type tuple index.
HistoryRow = namedtuple(
    "HistoryRow",
    "timestamp rank display_name score num_users num_affiliations",
)


def _num(s, conv):
    # Kattis formats numbers with thousands-separator commas, e.g. "9,509.5".
    return conv(s.replace(',', ''))


# get_top ignores entities not observed in this long (matches the scraper's
# 10-day ALIVE_WINDOW_SECONDS decay).
TOP_FRESH_SECONDS = 10 * 86400

# split_names: a display name is assumed to span at most this many
# comma-separated pieces (i.e. contain at most 3 commas).
_MAX_NAME_PARTS = 4

# distinct_display_names serves autocomplete from an in-memory list of every
# display name, reloaded from the DB at most this often. New names only appear
# when a scrape first sees them (daily), so a few minutes' lag is invisible.
NAMES_CACHE_SECONDS = 600

# Maps the bot's user-facing type to the obs table that holds it.
_TABLE_BY_TYPE = {
    'user':    'user_obs',
    'uni':     'affiliation_obs',
    'country': 'country_obs',
}

# Columns selected for history(), per type. Only the fields the bot actually
# plots are projected; _HISTORY_ROW_BUILDER wraps each raw tuple into a
# HistoryRow, filling N/A metrics with None. (The unused place/affiliation/
# subdiv columns are intentionally not selected.)
_HISTORY_COLS_BY_TYPE = {
    'user':    'timestamp, rank, display_name, score',
    'uni':     'timestamp, rank, display_name, score, num_users',
    'country': 'timestamp, rank, display_name, score, num_users, num_affiliations',
}

_HISTORY_ROW_BUILDER = {
    'user':    lambda r: HistoryRow(r[0], r[1], r[2], r[3], None, None),
    'uni':     lambda r: HistoryRow(r[0], r[1], r[2], r[3], r[4], None),
    'country': lambda r: HistoryRow(r[0], r[1], r[2], r[3], r[4], r[5]),
}


def _allowed_contexts(type):
    a = ['global']
    if type in ('user', 'uni'): a.append('swe')
    if type == 'user':          a.append('chalmers')
    return a


def _atomic(method):
    # Write helpers run inside transaction(): all-or-nothing on their own, and
    # folded into the caller's transaction when one is open.
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        with self.transaction():
            return method(self, *args, **kwargs)
    return wrapper


class KattisDbConn:
    def __init__(self, db_file):
        # check_same_thread=False so the bot can do scraper.scrape_user from
        # asyncio.to_thread (worker thread). The SQLite file-level lock still
        # serializes writers across threads and processes.
        self.conn = sqlite3.connect(db_file, check_same_thread=False)
        # Wait (don't fail) when another process holds the write lock. Without
        # this, startup work like create_tables' ALTER-TABLE migrations can lose
        # a race to the actively-writing scraper and raise "database is locked",
        # silently skipping the migration. 30s comfortably covers a scrape write.
        self.conn.execute('PRAGMA busy_timeout = 30000')
        # WAL: readers don't block the writer and vice versa, which the three
        # services (two scrapers + bot) otherwise hit constantly under the
        # default `delete` journal — a writer needs an exclusive lock there and
        # can't coexist with any reader, so busy_timeout alone still logged
        # hundreds of "database is locked" a day. journal_mode is a *persistent*
        # property of the file, but we set it on every open anyway: idempotent
        # (no-op if already WAL), and it makes a fresh/restored/rebuilt DB
        # correct by construction instead of relying on a one-shot manual pragma.
        # NB: WAL adds -wal/-shm sidecar files next to the DB — see the backup
        # note under Deployment in CLAUDE.md.
        self.conn.execute('PRAGMA journal_mode = WAL')
        self._tx_lock = threading.RLock()
        self._tx_depth = 0
        self._names = {}                    # type -> (loaded_at, [(folded, name)])
        self._names_lock = threading.Lock()
        self.create_tables()

    @contextlib.contextmanager
    def transaction(self):
        """Commit every write in the block atomically: on normal exit of the
        OUTERMOST block, or roll all of it back if anything raises. Nests, so a
        scrape spanning several @_atomic helpers (problem_obs + verdicts +
        toplists) lands all-or-nothing — a half-written problem scrape would
        otherwise read as "toplist empty = tied" (see CLAUDE.md). The RLock
        serializes writers sharing this connection across threads (the bot's
        /track-user scrapes in asyncio.to_thread workers).

        Nesting is flat, not savepoints: an exception an inner block raises
        must propagate out of the outer one, never be swallowed inside it."""
        with self._tx_lock:
            outer = self._tx_depth == 0
            self._tx_depth += 1
            try:
                yield
                if outer:
                    self.conn.commit()
            except BaseException:
                if outer:
                    self.conn.rollback()
                raise
            finally:
                self._tx_depth -= 1

    def create_tables(self):
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS user_obs ('
            'timestamp     INTEGER,'
            'context       TEXT,'
            'shortname     TEXT,'
            'display_name  TEXT,'
            'rank          INTEGER,'
            'score         REAL,'
            'place         TEXT,'
            'affiliation   TEXT'
            ')'
        )
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS affiliation_obs ('
            'timestamp     INTEGER,'
            'context       TEXT,'
            'shortname     TEXT,'
            'display_name  TEXT,'
            'rank          INTEGER,'
            'score         REAL,'
            'subdiv        TEXT,'
            'num_users     INTEGER'
            ')'
        )
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS country_obs ('
            'timestamp        INTEGER,'
            'context          TEXT,'
            'shortname        TEXT,'
            'display_name     TEXT,'
            'rank             INTEGER,'
            'score            REAL,'
            'num_users        INTEGER,'
            'num_affiliations INTEGER'
            ')'
        )
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS subdivision_obs ('
            'timestamp     INTEGER,'
            'context       TEXT,'
            'shortname     TEXT,'
            'display_name  TEXT,'
            'rank          INTEGER,'
            'score         REAL,'
            'country       TEXT'
            ')'
        )
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS language_obs ('
            'timestamp     INTEGER,'
            'context       TEXT,'
            'shortname     TEXT,'
            'display_name  TEXT,'
            'rank          INTEGER,'
            'score         REAL,'
            'num_users     INTEGER'
            ')'
        )
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS entities ('
            'kind                  TEXT,'
            'shortname             TEXT,'
            'display_name          TEXT,'
            'tracked               INTEGER DEFAULT 0,'
            'discover_users        INTEGER DEFAULT 0,'
            'discover_affiliations INTEGER DEFAULT 0,'
            'observe_users         INTEGER DEFAULT 0,'
            'observe_affiliations  INTEGER DEFAULT 0,'
            'first_seen            INTEGER,'
            'last_seen_alive       INTEGER,'
            'PRIMARY KEY (kind, shortname)'
            ')'
        )
        # Migration for pre-existing DBs that predate the observe_* columns.
        # (No migration framework; mirrors the CREATE TABLE IF NOT EXISTS style.)
        entity_cols = [r[1] for r in self.conn.execute('PRAGMA table_info(entities)').fetchall()]
        for col in ('observe_users', 'observe_affiliations'):
            if col not in entity_cols:
                self.conn.execute(f'ALTER TABLE entities ADD COLUMN {col} INTEGER DEFAULT 0')

        # ---- problem statistics (scraped by the problem_scraper service) ----
        # All time-series; no `context` column (problems aren't per-ranklist).
        # Inferable values are intentionally NOT stored (see CLAUDE.md):
        #   submission_ratio = accepted / submissions
        #   full_solve_ratio = full_solves / authors
        #   difficulty_category derives from the difficulty number.
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS problem_obs ('
            'timestamp        INTEGER,'
            'shortname        TEXT,'
            'display_name     TEXT,'
            'difficulty_low   REAL,'
            'difficulty_high  REAL,'
            'submissions      INTEGER,'
            'accepted         INTEGER,'
            'authors          INTEGER,'
            'full_solves      INTEGER'
            ')'
        )
        # Verdict donut: one row per slice, so arbitrary verdict labels
        # (Memory Limit Exceeded, Judge Error, ...) are all captured.
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS problem_verdict ('
            'timestamp     INTEGER,'
            'shortname     TEXT,'
            'verdict       TEXT,'
            'count         INTEGER'
            ')'
        )
        # Partial-score difficulty breakpoints: one row per breakpoint.
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS problem_partial_difficulty ('
            'timestamp     INTEGER,'
            'shortname     TEXT,'
            'breakpoint    REAL,'
            'difficulty    REAL'
            ')'
        )
        # All-languages toplists. kind in {best_scoring, fastest, shortest}.
        # value = score / runtime-seconds / byte-length depending on kind.
        self.conn.execute(
            'CREATE TABLE IF NOT EXISTS problem_toplist ('
            'timestamp         INTEGER,'
            'shortname         TEXT,'
            'kind              TEXT,'
            'rank              INTEGER,'
            'user_shortname    TEXT,'
            'user_display_name TEXT,'
            'value             REAL,'
            'language          TEXT,'
            'solved_at         TEXT'
            ')'
        )
        self.conn.execute('CREATE INDEX IF NOT EXISTS idx_problem_obs_sn_ts ON problem_obs (shortname, timestamp)')
        self.conn.execute('CREATE INDEX IF NOT EXISTS idx_problem_toplist_sn_ts ON problem_toplist (shortname, timestamp)')
        # Per-user toplist reads ("which problems does X hold the fastest
        # solution on"). Created by hand on prod first; kept here so a rebuilt
        # DB has them too.
        self.conn.execute('CREATE INDEX IF NOT EXISTS idx_problem_toplist_user_sn ON problem_toplist (user_shortname, kind)')
        self.conn.execute('CREATE INDEX IF NOT EXISTS idx_problem_toplist_user_dn ON problem_toplist (user_display_name, kind)')
        for t in ('user_obs', 'affiliation_obs', 'country_obs'):
            # history()'s `display_name IN (...)` reads, and the name list
            # behind autocomplete (distinct_display_names).
            self.conn.execute(f'CREATE INDEX IF NOT EXISTS idx_{t}_dn ON {t} (display_name)')
            # get_top: "the last few days of one ranklist" as a range scan
            # instead of a pass over the whole table (3s -> <10ms for users).
            self.conn.execute(f'CREATE INDEX IF NOT EXISTS idx_{t}_ctx_ts ON {t} (context, timestamp)')

    # ---- write path ----------------------------------------------------------
    #
    # Row cells are (text, slug) tuples as returned by Scraper.parse_cell.
    # `slug` is the path of the first <a href> in the cell with the leading
    # slash stripped (e.g. 'users/joshua-andersson', 'countries/SWE/O'), or
    # None if the cell had no anchor. Each helper extracts the shortname with
    # shortname_from_href; a row whose link isn't the expected entity link is
    # rejected (logged, not written) rather than stored under a wrong
    # shortname. See _log_write for the log lines statusd counts.

    @_atomic
    def add_user_rows(self, rows, context, timestamp, force_tracked=False):
        a, rejected = [], []
        for r in rows:
            name_text, name_slug = r[1]
            sn = shortname_from_href('user', name_slug)
            if sn is None:
                rejected.append(name_slug)
                continue
            a.append((
                timestamp, context, sn,
                name_text,                  # display_name
                _num(r[0][0], int),         # rank
                _num(r[4][0], float),       # score
                r[2][0],                    # place
                r[3][0],                    # affiliation
            ))
            self._touch_entity('user', sn, name_text, timestamp, qualifies_tracked=(context == 'global' or force_tracked))
        _log_write('user_obs', context, rows, a, rejected)
        self.conn.executemany(
            'INSERT INTO user_obs (timestamp, context, shortname, display_name, rank, score, place, affiliation) '
            'VALUES (?,?,?,?,?,?,?,?)', a
        )

    @_atomic
    def add_affiliation_rows(self, rows, context, timestamp, force_tracked=False):
        a, rejected = [], []
        for r in rows:
            name_text, name_slug = r[1]
            sn = shortname_from_href('affiliation', name_slug)
            if sn is None:
                rejected.append(name_slug)
                continue
            a.append((
                timestamp, context, sn,
                name_text,                  # display_name
                _num(r[0][0], int),         # rank
                _num(r[4][0], float),       # score
                r[2][0],                    # subdiv
                _num(r[3][0], int),         # num_users
            ))
            self._touch_entity('affiliation', sn, name_text, timestamp, qualifies_tracked=(context == 'global' or force_tracked))
        _log_write('affiliation_obs', context, rows, a, rejected)
        self.conn.executemany(
            'INSERT INTO affiliation_obs (timestamp, context, shortname, display_name, rank, score, subdiv, num_users) '
            'VALUES (?,?,?,?,?,?,?,?)', a
        )

    @_atomic
    def add_country_rows(self, rows, context, timestamp, force_tracked=False):
        a, rejected = [], []
        for r in rows:
            name_text, name_slug = r[1]
            sn = shortname_from_href('country', name_slug)
            if sn is None:
                rejected.append(name_slug)
                continue
            a.append((
                timestamp, context, sn,
                name_text,                  # display_name
                _num(r[0][0], int),         # rank
                _num(r[4][0], float),       # score
                _num(r[2][0], int),         # num_users
                _num(r[3][0], int),         # num_affiliations
            ))
            self._touch_entity('country', sn, name_text, timestamp, qualifies_tracked=(context == 'global' or force_tracked))
        _log_write('country_obs', context, rows, a, rejected)
        self.conn.executemany(
            'INSERT INTO country_obs (timestamp, context, shortname, display_name, rank, score, num_users, num_affiliations) '
            'VALUES (?,?,?,?,?,?,?,?)', a
        )

    @_atomic
    def add_subdivision_rows(self, rows, context, timestamp, country, force_tracked=False):
        a, rejected = [], []
        for r in rows:
            name_text, name_slug = r[1]
            sn = shortname_from_href('subdivision', name_slug)
            if sn is None:
                rejected.append(name_slug)
                continue
            a.append((
                timestamp, context, sn,
                name_text,                  # display_name
                _num(r[0][0], int),         # rank
                _num(r[2][0], float),       # score
                country,
            ))
            self._touch_entity('subdivision', sn, name_text, timestamp, qualifies_tracked=(context == 'global' or force_tracked))
        _log_write('subdivision_obs', context, rows, a, rejected)
        self.conn.executemany(
            'INSERT INTO subdivision_obs (timestamp, context, shortname, display_name, rank, score, country) '
            'VALUES (?,?,?,?,?,?,?)', a
        )

    @_atomic
    def add_language_rows(self, rows, context, timestamp, force_tracked=False):
        a = []
        for r in rows:
            name_text, _ = r[1]
            # Languages have no anchor on the ranklist page — use the display
            # name as the canonical shortname so the entities PK stays unique.
            sn = name_text
            a.append((
                timestamp, context, sn,
                name_text,                  # display_name
                _num(r[0][0], int),         # rank
                _num(r[3][0], float),       # score
                _num(r[2][0], int),         # num_users
            ))
            self._touch_entity('language', sn, name_text, timestamp, qualifies_tracked=(context == 'global' or force_tracked))
        self.conn.executemany(
            'INSERT INTO language_obs (timestamp, context, shortname, display_name, rank, score, num_users) '
            'VALUES (?,?,?,?,?,?,?)', a
        )

    @_atomic
    def add_user_backstop(self, shortname, display_name, rank, score, timestamp):
        """Single-row write for the per-user backstop (/users/<slug>)."""
        self.conn.execute(
            'INSERT INTO user_obs '
            '  (timestamp, context, shortname, display_name, rank, score, place, affiliation) '
            'VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
            (timestamp, 'global', shortname, display_name, rank, score, None, None)
        )
        # Touch entity — qualifies_tracked=True because backstop only runs for
        # already-tracked users and the observation alone proves liveness.
        self._touch_entity('user', shortname, display_name, timestamp, qualifies_tracked=True)

    # ---- problem write path --------------------------------------------------

    @_atomic
    def register_problems(self, rows, timestamp):
        """Discovery: register problems found on the /problems listing as
        tracked entities. `rows` is an iterable of (shortname, display_name)."""
        for shortname, display_name in rows:
            self._touch_entity('problem', shortname, display_name, timestamp, qualifies_tracked=True)

    @_atomic
    def add_problem_obs(self, shortname, display_name, timestamp,
                        difficulty_low, difficulty_high,
                        submissions, accepted, authors, full_solves):
        self.conn.execute(
            'INSERT INTO problem_obs '
            '  (timestamp, shortname, display_name, difficulty_low, difficulty_high, '
            '   submissions, accepted, authors, full_solves) '
            'VALUES (?,?,?,?,?,?,?,?,?)',
            (timestamp, shortname, display_name, difficulty_low, difficulty_high,
             submissions, accepted, authors, full_solves)
        )
        self._touch_entity('problem', shortname, display_name, timestamp, qualifies_tracked=True)

    @_atomic
    def add_problem_verdicts(self, shortname, timestamp, slices):
        """`slices` is an iterable of (verdict, count)."""
        self.conn.executemany(
            'INSERT INTO problem_verdict (timestamp, shortname, verdict, count) VALUES (?,?,?,?)',
            [(timestamp, shortname, v, c) for v, c in slices]
        )

    @_atomic
    def add_problem_partial_difficulty(self, shortname, timestamp, breakpoints):
        """`breakpoints` is an iterable of (breakpoint, difficulty)."""
        self.conn.executemany(
            'INSERT INTO problem_partial_difficulty (timestamp, shortname, breakpoint, difficulty) VALUES (?,?,?,?)',
            [(timestamp, shortname, bp, d) for bp, d in breakpoints]
        )

    @_atomic
    def add_problem_toplist(self, shortname, timestamp, kind, rows):
        """`rows` is an iterable of
        (rank, user_shortname, user_display_name, value, language, solved_at)."""
        self.conn.executemany(
            'INSERT INTO problem_toplist '
            '  (timestamp, shortname, kind, rank, user_shortname, user_display_name, value, language, solved_at) '
            'VALUES (?,?,?,?,?,?,?,?,?)',
            [(timestamp, shortname, kind, *r) for r in rows]
        )

    def max_problem_submissions(self, shortname):
        """Highest `submissions` ever recorded for the problem (None if never
        scraped). Max, not latest: submissions are cumulative, and the latest
        row may itself be a blank-page glitch stored before that was rejected."""
        return self.conn.execute(
            'SELECT MAX(submissions) FROM problem_obs WHERE shortname=?', (shortname,)
        ).fetchone()[0]

    def problems_to_scrape(self, alive_since):
        """All tracked, alive problems ordered stalest-first (never-scraped
        first, then oldest problem_obs). Returns [(shortname, display_name)].
        The problem_scraper snapshots this once per rotation and iterates it."""
        return self.conn.execute('''
            SELECT e.shortname, e.display_name
            FROM entities e
            LEFT JOIN (SELECT shortname, MAX(timestamp) mt FROM problem_obs GROUP BY shortname) p
              ON p.shortname = e.shortname
            WHERE e.kind='problem' AND e.tracked=1
              AND (e.last_seen_alive IS NULL OR e.last_seen_alive > ?)
            ORDER BY COALESCE(p.mt, 0) ASC
        ''', (alive_since,)).fetchall()

    def _touch_entity(self, kind, shortname, display_name, timestamp, qualifies_tracked):
        # `shortname` may legitimately be None if the source page had no
        # anchor for this entity. Fall back to display_name so the PK is
        # always populated (SQLite treats multiple NULLs as distinct, which
        # would defeat uniqueness).
        if shortname is None:
            shortname = display_name
        # COALESCE everywhere: SQLite's multi-arg max() returns NULL if ANY
        # argument is NULL, and a row created by set_flags / /track-user starts
        # with NULL first_seen/last_seen_alive — plain max() kept them NULL
        # forever, so those entities could never decay. first_seen is filled
        # once (first observation) and never moved.
        self.conn.execute(
            'INSERT INTO entities '
            '  (kind, shortname, display_name, tracked, first_seen, last_seen_alive) '
            'VALUES (?, ?, ?, ?, ?, ?) '
            'ON CONFLICT(kind, shortname) DO UPDATE SET '
            '  display_name=excluded.display_name, '
            '  tracked=max(COALESCE(tracked, 0), excluded.tracked), '
            '  first_seen=COALESCE(first_seen, excluded.first_seen), '
            '  last_seen_alive=max(COALESCE(last_seen_alive, 0), excluded.last_seen_alive)',
            (kind, shortname, display_name, int(qualifies_tracked), timestamp, timestamp)
        )

    @_atomic
    def set_flags(self, kind, shortname, **flags):
        """Manually set entity flags. Creates the row if absent.
        Allowed flags: tracked, discover_users, discover_affiliations,
        observe_users, observe_affiliations."""
        allowed = {'tracked', 'discover_users', 'discover_affiliations',
                   'observe_users', 'observe_affiliations'}
        bad = set(flags) - allowed
        if bad:
            raise ValueError(f'unsupported flags: {sorted(bad)}')
        cols = ', '.join(flags.keys())
        vals = list(flags.values())
        placeholders = ', '.join('?' * len(vals))
        updates = ', '.join(f'{k}=excluded.{k}' for k in flags)
        self.conn.execute(
            f'INSERT INTO entities (kind, shortname, {cols}) '
            f'VALUES (?, ?, {placeholders}) '
            f'ON CONFLICT(kind, shortname) DO UPDATE SET {updates}',
            (kind, shortname, *vals)
        )

    # ---- read path -----------------------------------------------------------

    def max_time(self, timestamp=False):
        t = self.conn.execute('SELECT MAX(timestamp) FROM affiliation_obs').fetchone()[0]
        if t is None: return t
        if timestamp: return t
        return datetime.fromtimestamp(t)

    def history(self, mintimestamp, type, names, place='all'):
        allowed = _allowed_contexts(type)
        if place == 'all':
            contexts = allowed
        elif place in allowed:
            contexts = [place]
        else:
            return [(name, []) for name in names]

        if not names:
            return []

        cols = _HISTORY_COLS_BY_TYPE[type]
        table = _TABLE_BY_TYPE[type]
        build = _HISTORY_ROW_BUILDER[type]
        qs_names = ','.join('?' * len(names))
        qs_ctx = ','.join('?' * len(contexts))
        # The unary `+` keeps the planner on the display_name index. Without
        # it SQLite prefers idx_*_ctx_ts (context, timestamp), which for the
        # default all-history window walks every row of the context(s) to find
        # a handful of names (measured 4x slower on prod data).
        raw = self.conn.execute(
            f'SELECT {cols} FROM {table} '
            f'WHERE display_name IN ({qs_names}) '
            f'AND +context IN ({qs_ctx}) '
            f'AND +timestamp >= ?',
            (*names, *contexts, mintimestamp)
        ).fetchall()
        rows = [build(x) for x in raw]

        # Sort by timestamp explicitly: HistoryRow sorts lexicographically and a
        # None metric vs a number would TypeError on later fields.
        r = [(name, sorted((row for row in rows if row.display_name == name),
                           key=lambda row: row.timestamp))
             for name in names]
        if place == 'all':
            # Same entity at the same scrape appears once per context (chalmers/swe/global).
            # Score is identical across contexts; collapse near-simultaneous duplicates.
            for _, x in r:
                i = 1
                while i < len(x):
                    if x[i].timestamp - x[i-1].timestamp < 3600:
                        x.pop(i)
                    else:
                        i += 1
        return r

    def split_names(self, type, text):
        """Split the bot's comma-separated `names` input into display names,
        keeping the commas that belong to a name: "Birkbeck, University of
        London, KTH" -> ["Birkbeck, University of London", "KTH"]. A plain
        split(',') made every such name (18 affiliations, 6 users in 2026-12)
        impossible to request, although autocomplete offers them.

        Adjacent pieces are merged when the joined text is a known display name
        of this type (longest match first); everything else is split as usual.
        Blank pieces are dropped; duplicates are the caller's business."""
        parts = [p.strip() for p in text.split(',')]
        table = _TABLE_BY_TYPE.get(type)

        def joined(i, j):
            return ', '.join(parts[i:j])

        spans = [(i, j) for i in range(len(parts))
                 for j in range(i + 2, min(len(parts), i + _MAX_NAME_PARTS) + 1)]
        known = set()
        if table is not None:
            cands = sorted({joined(i, j) for i, j in spans})
            for k in range(0, len(cands), 500):     # stay under SQLite's variable limit
                chunk = cands[k:k + 500]
                known.update(r[0] for r in self.conn.execute(
                    f'SELECT DISTINCT display_name FROM {table} '
                    f'WHERE display_name IN ({",".join("?" * len(chunk))})', chunk))

        out, i = [], 0
        while i < len(parts):
            for j in range(min(len(parts), i + _MAX_NAME_PARTS), i + 1, -1):
                if joined(i, j) in known:
                    out.append(joined(i, j))
                    i = j
                    break
            else:
                if parts[i]:
                    out.append(parts[i])
                i += 1
        return out

    def _all_names(self, type):
        """[(casefolded, display_name)] for every name of this type, sorted,
        cached for NAMES_CACHE_SECONDS. A stale list is served while another
        thread reloads it, so only the very first call waits on the DB."""
        table = _TABLE_BY_TYPE.get(type)
        if table is None:
            return []
        entry = self._names.get(type)
        if entry and time.monotonic() - entry[0] < NAMES_CACHE_SECONDS:
            return entry[1]
        if not self._names_lock.acquire(blocking=entry is None):
            return entry[1]         # someone else is reloading; stale is fine
        try:
            fresh = self._names.get(type)
            if fresh is not entry:  # reloaded while we waited for the lock
                return fresh[1]
            rows = self.conn.execute(
                f'SELECT DISTINCT display_name FROM {table} WHERE display_name IS NOT NULL'
            ).fetchall()
            names = sorted((r[0].casefold(), r[0]) for r in rows)
            self._names[type] = (time.monotonic(), names)
            return names
        finally:
            self._names_lock.release()

    def distinct_display_names(self, type, prefix, limit=25):
        """Autocomplete helper: up to `limit` display names of an entity type
        matching `prefix`, case-insensitively (Unicode-aware: "åke" finds
        "Åke"). Names starting with it come first, then names where a later
        word starts with it ("andersson" finds "Joshua Andersson"), then any
        other substring match; alphabetical within each group. An empty prefix
        returns the first `limit` names. `limit` enforces Discord's 25-choice
        cap.

        Served from memory (_all_names): this runs on every keystroke, and a
        LIKE scan per keystroke cost up to ~70ms each on prod and queued
        behind other reads on the bot's shared connection."""
        names = self._all_names(type)
        q = prefix.casefold().strip()
        if not q:
            return [name for _, name in names[:limit]]
        starts, word, inside = [], [], []
        for folded, name in names:
            i = folded.find(q)
            if i < 0:
                continue
            if i == 0:
                starts.append(name)
                if len(starts) == limit:
                    break           # sorted input: no better match can follow
            elif (' ' + q) in folded:
                word.append(name)
            else:
                inside.append(name)
        return (starts + word + inside)[:limit]

    def get_top(self, type, place, cnt):
        table = _TABLE_BY_TYPE.get(type)
        if table is None or place not in _allowed_contexts(type):
            return None
        # Take each entity's LATEST row in this context, then sort by score.
        # We can't just take MAX(timestamp)'s rows: for users the per-user
        # backstop writes lone context='global' rows at their own timestamps,
        # so the single latest timestamp is often one backstopped user — which
        # would make top-N return just that one. Per-entity-latest is robust to
        # that (and identical to the old behaviour for backstop-free types).
        # Only entities still observed (latest row within TOP_FRESH_SECONDS of
        # the context's newest row): a renamed user's old display name, or a
        # 404'd account, otherwise keeps its last score here forever and takes
        # a top-N slot with no recent history. Relative to the newest row, not
        # now(), so a stalled scraper / old DB copy still yields a top list.
        newest = self.conn.execute(
            f'SELECT MAX(timestamp) FROM {table} WHERE context=?', (place,)
        ).fetchone()[0]
        if newest is None:
            return []
        # Only rows from the fresh window are read (a range scan of
        # idx_*_ctx_ts), then grouped per name. `score` is a bare column next
        # to MAX(timestamp), which SQLite takes from that latest row. The old
        # form — group the whole context, join back for the score — took 2-3s
        # for users on prod; this takes a few ms.
        rows = self.conn.execute(
            f'SELECT display_name, score, MAX(timestamp) FROM {table} '
            f'WHERE context=? AND timestamp >= ? '
            f'GROUP BY display_name ORDER BY score DESC LIMIT ?',
            (place, newest - TOP_FRESH_SECONDS, cnt)
        ).fetchall()
        return [x[0] for x in rows]

    def printall(self):
        for table in ['user_obs', 'affiliation_obs', 'country_obs', 'subdivision_obs', 'language_obs', 'entities']:
            print('----------', table, '----------')
            x = self.conn.execute('SELECT * from ' + table).fetchall()
            print('\n'.join(str(y) for y in x))
            print()


# A name cell's link (as parse_cell returns it: no leading slash) must be
# exactly the entity's page. Anything else means Kattis changed its markup, and
# guessing would store a wrong shortname, so the row is rejected instead.
_SHORTNAME_RE = {
    'user':        re.compile(r'users/([^/?#\s]+)'),
    'affiliation': re.compile(r'affiliations/([^/?#\s]+)'),
    'country':     re.compile(r'countries/([^/?#\s]+)'),
    'subdivision': re.compile(r'countries/([^/?#\s]+/[^/?#\s]+)'),
}


def shortname_from_href(kind, href):
    """'users/joshua-andersson' -> 'joshua-andersson'; None if `href` is not
    exactly a `kind` entity link (or is None)."""
    m = _SHORTNAME_RE[kind].fullmatch(href or '')
    return m.group(1) if m else None


# What /track-user accepts: a bare slug, `users/<slug>`, or a pasted profile
# URL (scheme optional, trailing slash / query / fragment ignored). Only
# open.kattis.com: other Kattis instances have their own, unrelated users.
_USER_INPUT_RE = re.compile(
    r'(?:(?:https?://)?open\.kattis\.com/)?/?(?:users/)?([a-z0-9.-]+)/?(?:[?#]\S*)?',
    re.IGNORECASE)


def user_slug_from_input(text):
    """The user slug in what someone typed or pasted into /track-user, or None
    if it isn't one. Slugs are lowercase letters, digits, `-` and `.` (as in
    `.vince`, `ekis.sjolund-at-gmail.com`); input is lowercased. Anything else must be refused before it is fetched: the slug
    goes straight into a URL, and e.g. `someone?x=1` would load the same
    profile and be stored as a second tracked user (a daily backstop job, for
    good)."""
    m = _USER_INPUT_RE.fullmatch(text.strip())
    if not m or not m.group(1).strip('.'):      # "." / ".." are path segments, not slugs
        return None
    return m.group(1).lower()


class ScrapeRejected(Exception):
    """Every row of a non-empty scraped table was rejected."""


def _log_write(table, context, rows, written, rejected):
    # Stable prefixes, counted by progolympstatus (cccbot.shortnames):
    #   REJECT     one rejected row
    #   WROTE      per-table summary
    #   REJECT-ALL nothing usable in a non-empty table (also raised, so the job
    #              counts as failed)
    for href in rejected:
        print(f'REJECT {table} ctx={context} href={href!r}', flush=True)
    if rows and not written:
        print(f'REJECT-ALL {table} ctx={context} rows={len(rows)}', flush=True)
        raise ScrapeRejected(f'{table} ctx={context}: all {len(rows)} rows rejected')
    print(f'WROTE {table} ctx={context} rows={len(written)} rejected={len(rejected)}', flush=True)
