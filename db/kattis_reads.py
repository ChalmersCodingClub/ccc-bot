"""The read path over kattis.db: name lookup, history, top-N.

No writes, no schema, no Discord. Two classes serve it:
- `KattisReader` opens the file read-only. Use it in anything that only shows
  data (the bot, a web app), so a bug there cannot damage history that can't be
  scraped again.
- `KattisDbConn` (kattis_db_conn.py) adds the schema and the write helpers, for
  the scrapers.
"""

import pathlib
import re
import sqlite3
import threading
import time
import unicodedata
from collections import namedtuple
from datetime import datetime


# Named row returned by history(). Carries a superset of the per-type metrics;
# fields not applicable to a given entity kind are None. Lets the bot's plot
# loop select a metric by attribute name instead of a per-type tuple index.
HistoryRow = namedtuple(
    "HistoryRow",
    "timestamp rank display_name score num_users num_affiliations",
)


# get_top ignores entities not observed in this long (matches the scraper's
# 10-day ALIVE_WINDOW_SECONDS decay).
TOP_FRESH_SECONDS = 10 * 86400

# split_names: a display name is assumed to span at most this many
# comma-separated pieces (i.e. contain at most 3 commas).
_MAX_NAME_PARTS = 4

# The name <-> slug index (_Directory) behind autocomplete and name lookups is
# held in memory and reloaded from the DB at most this often. New names only
# appear when a scrape first sees them (daily), so a few minutes' lag is
# invisible.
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

# ...and to the `kind` used in entities / slug_alias.
_KIND_BY_TYPE = {
    'user':    'user',
    'uni':     'affiliation',
    'country': 'country',
}

# "Name (slug)": how autocomplete writes a name that several accounts carry.
_NAME_SLUG_RE = re.compile(r'(.*\S)\s*\(([^()\s]+)\)')

_HISTORY_ROW_BUILDER = {
    'user':    lambda r: HistoryRow(r[0], r[1], r[2], r[3], None, None),
    'uni':     lambda r: HistoryRow(r[0], r[1], r[2], r[3], r[4], None),
    'country': lambda r: HistoryRow(r[0], r[1], r[2], r[3], r[4], r[5]),
}


def allowed_contexts(type):
    a = ['global']
    if type in ('user', 'uni'): a.append('swe')
    if type == 'user':          a.append('chalmers')
    return a


# Letters that Unicode does not decompose into a base letter plus an accent.
_PLAIN_LETTERS = str.maketrans({'ø': 'o', 'đ': 'd', 'ð': 'd', 'ł': 'l', 'æ': 'ae', 'þ': 'th', 'ı': 'i'})


def _fold(text):
    """Casefolded and without accents, so "goran" finds "Göran"."""
    text = unicodedata.normalize('NFKD', text.casefold())
    return ''.join(c for c in text if not unicodedata.combining(c)).translate(_PLAIN_LETTERS)


class _Directory:
    """Who is who for one type, built from every (slug, display name) pair in
    its obs table plus slug_alias. Identity is the *canonical* slug: an
    account's current one, with the slugs it had before folded into it.

    canon     stored slug -> canonical slug (only slugs that differ)
    members   canonical slug -> every stored slug of that account
    label     canonical slug -> its current display name (on its newest row)
    names_of  canonical slug -> casefolded names it ever carried
    by_name   casefolded name -> canonical slugs that ever carried it,
              most recently seen first (more than one = a shared name)
    by_slug   casefolded stored or canonical slug -> canonical slug
    names     [(casefolded name, name, canonical slug)], sorted
    current   [(folded current name, current name, canonical slug)], sorted"""

    def __init__(self, rows, alias):
        self.canon = dict(alias)
        self.members, self.label, self.names_of = {}, {}, {}
        self.by_name, self.by_slug, self.names = {}, {}, []
        newest = {}             # canonical slug -> timestamp of its label
        seen = {}               # (canonical slug, name) -> newest timestamp
        for slug, name, ts in rows:
            c = self.canon.get(slug, slug)
            self.members.setdefault(c, set()).add(slug)
            self.by_slug[slug.casefold()] = c
            if ts > seen.get((c, name), -1):
                seen[(c, name)] = ts
            if ts > newest.get(c, -1):
                newest[c] = ts
                self.label[c] = name
        for old, c in alias.items():
            if c in self.members:       # an alias for an account we know
                self.members[c].add(old)
                self.by_slug[old.casefold()] = c
        for c in self.members:
            self.members[c].add(c)
            self.by_slug[c.casefold()] = c
        last = {}               # (casefolded name, canonical) -> newest timestamp
        for (c, name), ts in seen.items():
            f = name.casefold()
            self.names_of.setdefault(c, set()).add(f)
            self.names.append((f, name, c))
            last[(f, c)] = max(ts, last.get((f, c), -1))
        for (f, c), ts in sorted(last.items(), key=lambda kv: (-kv[1], kv[0][1])):
            self.by_name.setdefault(f, []).append(c)
        self.names.sort()
        self.current = sorted((_fold(name), name, c) for c, name in self.label.items())


_EMPTY_DIRECTORY = _Directory([], {})


class KattisReads:
    """The read methods. A subclass provides `self.conn` (a sqlite3 connection
    the calling thread may use) and calls `_init_reads()`."""

    def _init_reads(self):
        self._dirs = {}                     # type -> (loaded_at, _Directory)
        self._dirs_lock = threading.Lock()

    def max_time(self, timestamp=False):
        t = self.conn.execute('SELECT MAX(timestamp) FROM affiliation_obs').fetchone()[0]
        if t is None: return t
        if timestamp: return t
        return datetime.fromtimestamp(t)

    def history(self, mintimestamp, type, slugs, place='all'):
        """[(slug, [HistoryRow, ...])] for each requested slug, rows sorted by
        timestamp. Keyed by slug, not display name: a rename keeps its line
        and two accounts with one name stay apart. Rows stored under an
        earlier slug of the same account (slug_alias) are folded in."""
        allowed = allowed_contexts(type)
        if place == 'all':
            contexts = allowed
        elif place in allowed:
            contexts = [place]
        else:
            return [(slug, []) for slug in slugs]

        if not slugs:
            return []

        d = self._directory(type)
        cols = _HISTORY_COLS_BY_TYPE[type]
        table = _TABLE_BY_TYPE[type]
        build = _HISTORY_ROW_BUILDER[type]
        stored = sorted({m for slug in slugs for m in d.members.get(slug, (slug,))})
        by_slug = {slug: [] for slug in slugs}
        qs_ctx = ','.join('?' * len(contexts))
        for k in range(0, len(stored), 500):    # stay under SQLite's variable limit
            chunk = stored[k:k + 500]
            # The unary `+` keeps the planner on the shortname index. Without
            # it SQLite prefers idx_*_ctx_ts (context, timestamp), which for
            # the default all-history window walks every row of the context(s)
            # to find a handful of entities (measured 4x slower on prod data).
            for raw in self.conn.execute(
                    f'SELECT {cols}, shortname FROM {table} '
                    f'WHERE shortname IN ({",".join("?" * len(chunk))}) '
                    f'AND +context IN ({qs_ctx}) '
                    f'AND +timestamp >= ?',
                    (*chunk, *contexts, mintimestamp)):
                rows = by_slug.get(d.canon.get(raw[-1], raw[-1]))
                if rows is not None:
                    rows.append(build(raw))

        # Sort by timestamp explicitly: HistoryRow sorts lexicographically and a
        # None metric vs a number would TypeError on later fields.
        r = [(slug, sorted(by_slug[slug], key=lambda row: row.timestamp)) for slug in slugs]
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

    # ---- identity: display names <-> slugs -----------------------------------
    #
    # People type display names; rows are keyed by slug. _directory() is the
    # in-memory index between the two, per type.

    def _directory(self, type):
        """The _Directory of this type, cached for NAMES_CACHE_SECONDS. A stale
        one is served while another thread reloads it, so only the very first
        call waits on the DB (kattis_cmd.setup makes that call at startup)."""
        table = _TABLE_BY_TYPE.get(type)
        if table is None:
            return _EMPTY_DIRECTORY
        entry = self._dirs.get(type)
        if entry and time.monotonic() - entry[0] < NAMES_CACHE_SECONDS:
            return entry[1]
        if not self._dirs_lock.acquire(blocking=entry is None):
            return entry[1]         # someone else is reloading; stale is fine
        try:
            fresh = self._dirs.get(type)
            # Reloaded while we waited for the lock (None: forget_names dropped it).
            if fresh is not None and fresh is not entry:
                return fresh[1]
            # One pass over the covering index idx_<table>_sn.
            rows = self.conn.execute(
                f'SELECT shortname, display_name, MAX(timestamp) FROM {table} '
                f'WHERE shortname IS NOT NULL AND display_name IS NOT NULL '
                f'GROUP BY shortname, display_name'
            ).fetchall()
            alias = dict(self.conn.execute(
                'SELECT shortname, canonical FROM slug_alias WHERE kind=?', (_KIND_BY_TYPE[type],)))
            d = _Directory(rows, alias)
            self._dirs[type] = (time.monotonic(), d)
            return d
        finally:
            self._dirs_lock.release()

    def forget_names(self, type):
        """Drop the cached _Directory so the next lookup reads the DB. For a
        name written just now that the user will look up at once (/track-user
        then /setname). Waits for a reload in progress, which may have read
        the DB before that write."""
        with self._dirs_lock:
            self._dirs.pop(type, None)

    def resolve(self, type, text):
        """The slug(s) one typed token means, [] if it is nothing we know:
        "Name (slug)" as autocomplete writes a shared name -> that account;
        a display name, current or earlier, any case -> every account that
        carried it (two for a shared name); a slug -> that account."""
        d = self._directory(type)
        t = text.strip()
        m = _NAME_SLUG_RE.fullmatch(t)
        if m:
            slug = d.by_slug.get(m.group(2).casefold())
            if slug is not None and m.group(1).casefold() in d.names_of[slug]:
                return [slug]
        hit = d.by_name.get(t.casefold())
        if hit:
            return list(hit)
        slug = d.by_slug.get(t.casefold())
        return [slug] if slug is not None else []

    def labels(self, type, slugs):
        """{slug: legend label}: the entity's current display name, with the
        slug in parentheses when two of `slugs` would otherwise read the same."""
        d = self._directory(type)
        names = {slug: d.label.get(slug, slug) for slug in slugs}
        count = {}
        for n in names.values():
            count[n.casefold()] = count.get(n.casefold(), 0) + 1
        return {slug: (f'{n} ({slug})' if count[n.casefold()] > 1 else n)
                for slug, n in names.items()}

    def split_names(self, type, text):
        """Split the bot's comma-separated `names` input into tokens, keeping
        the commas that belong to a name: "Birkbeck, University of London,
        KTH" -> ["Birkbeck, University of London", "KTH"]. A plain split(',')
        made every such name (18 affiliations, 6 users in 2026-12) impossible
        to request, although autocomplete offers them.

        Adjacent pieces are merged when the joined text resolves to an entity
        of this type (longest match first); everything else is split as usual.
        Blank pieces are dropped; duplicates are the caller's business."""
        parts = [p.strip() for p in text.split(',')]

        def joined(i, j):
            return ', '.join(parts[i:j])

        out, i = [], 0
        while i < len(parts):
            for j in range(min(len(parts), i + _MAX_NAME_PARTS), i + 1, -1):
                if self.resolve(type, joined(i, j)):
                    out.append(joined(i, j))
                    i = j
                    break
            else:
                if parts[i]:
                    out.append(parts[i])
                i += 1
        return out

    def complete_names(self, type, prefix, limit=25):
        """Autocomplete helper: up to `limit` choices of an entity type
        matching `prefix`, case-insensitively (Unicode-aware: "åke" finds
        "Åke"). Names starting with it come first, then names where a later
        word starts with it ("andersson" finds "Joshua Andersson"), then any
        other substring match or a slug starting with it; alphabetical within
        each group. An empty prefix returns the first `limit`. `limit`
        enforces Discord's 25-choice cap.

        A choice is the display name; a name that several accounts carry is
        offered once per account as "Name (slug)". Earlier names of a renamed
        account match too. One choice per account, and every choice resolves
        (see resolve) to exactly that account.

        Served from memory (_directory): this runs on every keystroke, and a
        LIKE scan per keystroke cost up to ~70ms each on prod."""
        d = self._directory(type)
        q = prefix.casefold().strip()
        starts, word, inside = [], [], []
        for folded, name, slug in d.names:
            i = folded.find(q)
            if i == 0:
                starts.append((name, slug))
            elif i > 0 and (' ' + q) in folded:
                word.append((name, slug))
            elif i > 0 or slug.casefold().startswith(q):
                inside.append((name, slug))
        out, seen = [], set()
        for name, slug in (*starts, *word, *inside):
            if slug in seen:
                continue
            seen.add(slug)
            # Matched on an earlier name while the current one matches too:
            # offer the current one.
            current = d.label[slug]
            if q in current.casefold():
                name = current
            out.append(f'{name} ({slug})' if len(d.by_name[name.casefold()]) > 1 else name)
            if len(out) == limit:
                break
        return out

    # ---- for public frontends: current names only ----------------------------
    #
    # resolve() and complete_names() also find an account by what it used to be
    # called. The web app is open to everyone, and must not let a stranger go
    # from an old name or slug to the current account.

    def search(self, type, text, limit=10):
        """[(slug, current name)] matching `text`, ignoring case and accents:
        names starting with it, then names where a later word does, then other
        matches in the name or the slug. Never an earlier name or slug."""
        q = _fold(text).strip()
        if not q:
            return []
        starts, word, inside = [], [], []
        for folded, name, slug in self._directory(type).current:
            i = folded.find(q)
            if i == 0:
                starts.append((slug, name))
            elif i > 0 and (' ' + q) in folded:
                word.append((slug, name))
            elif i > 0 or q in slug.casefold():
                inside.append((slug, name))
        return [*starts, *word, *inside][:limit]

    def current_name(self, type, slug):
        """The name of the account now at exactly `slug`; None if there is none,
        also when `slug` is an earlier slug of a known account."""
        return self._directory(type).label.get(slug)

    def observations(self, type, slug):
        """[(context, HistoryRow)] of one account by time, from every ranklist it
        was ever seen in. history() reads only the lists the bot offers."""
        d = self._directory(type)
        stored = sorted(d.members.get(slug, (slug,)))
        build = _HISTORY_ROW_BUILDER[type]
        rows = self.conn.execute(
            f'SELECT {_HISTORY_COLS_BY_TYPE[type]}, context FROM {_TABLE_BY_TYPE[type]} '
            f'WHERE shortname IN ({",".join("?" * len(stored))})', stored).fetchall()
        return sorted(((r[-1], build(r)) for r in rows), key=lambda cr: cr[1].timestamp)

    def ranklists(self, type):
        """{context: newest timestamp} of every ranklist of this type. One index
        seek per list (GROUP BY would walk the whole index)."""
        t = _TABLE_BY_TYPE[type]
        return dict(self.conn.execute(
            f'WITH RECURSIVE c(x) AS (SELECT MIN(context) FROM {t} UNION ALL '
            f'SELECT (SELECT MIN(context) FROM {t} WHERE context > x) FROM c WHERE x IS NOT NULL) '
            f'SELECT x, (SELECT MAX(timestamp) FROM {t} WHERE context = x) FROM c WHERE x IS NOT NULL'))

    # ---- top-N ---------------------------------------------------------------

    def get_top(self, type, place, cnt):
        """Slugs of the top `cnt` entities of one ranklist, best first. None if
        it is not a ranklist the bot offers for this type; see top_of."""
        if type not in _TABLE_BY_TYPE or place not in allowed_contexts(type):
            return None
        return self.top_of(type, place, cnt)

    def top_of(self, type, place, cnt):
        """get_top for any ranklist we record (see ranklists); [] if unknown."""
        table = _TABLE_BY_TYPE[type]
        # Take each entity's LATEST row in this context, then sort by score.
        # We can't just take MAX(timestamp)'s rows: for users the per-user
        # backstop writes lone context='global' rows at their own timestamps,
        # so the single latest timestamp is often one backstopped user — which
        # would make top-N return just that one. Per-entity-latest is robust to
        # that (and identical to the old behaviour for backstop-free types).
        # Only entities still observed (latest row within TOP_FRESH_SECONDS of
        # the context's newest row): a 404'd account otherwise keeps its last
        # score here forever and takes a top-N slot with no recent history.
        # Relative to the newest row, not now(), so a stalled scraper / old DB
        # copy still yields a top list.
        newest = self.conn.execute(
            f'SELECT MAX(timestamp) FROM {table} WHERE context=?', (place,)
        ).fetchone()[0]
        if newest is None:
            return []
        # Only rows from the fresh window are read (a range scan of
        # idx_*_ctx_ts), then grouped per slug. `score` is a bare column next
        # to MAX(timestamp), which SQLite takes from that latest row. The old
        # form — group the whole context, join back for the score — took 2-3s
        # for users on prod; this takes a few ms.
        rows = self.conn.execute(
            f'SELECT shortname, score, MAX(timestamp) FROM {table} '
            f'WHERE context=? AND timestamp >= ? AND shortname IS NOT NULL '
            f'GROUP BY shortname',
            (place, newest - TOP_FRESH_SECONDS)
        ).fetchall()
        # A slug change inside the window leaves two slugs for one account:
        # keep the newer row.
        canon = self._directory(type).canon
        latest = {}
        for slug, score, ts in rows:
            slug = canon.get(slug, slug)
            if slug not in latest or ts > latest[slug][1]:
                latest[slug] = (score, ts)
        ranked = sorted(latest, key=lambda s: (latest[s][0] is None, -(latest[s][0] or 0), s))
        return ranked[:cnt]


class KattisReader(KattisReads):
    """Read-only access to an existing kattis.db, safe to share across threads.

    Each thread gets its own connection, so concurrent reads don't queue behind
    each other; the name index is shared. The file must already exist and have
    the current schema: only KattisDbConn creates or migrates it."""

    def __init__(self, db_file):
        # Resolved now: connections are opened later, whenever a new thread
        # shows up. as_uri() also escapes `?` and `#`, which mean something in
        # a SQLite URI.
        self._uri = pathlib.Path(db_file).resolve().as_uri() + '?mode=ro'
        self._local = threading.local()
        self._init_reads()
        self.conn       # a missing file should fail here, not on the first read

    @property
    def conn(self):
        """The calling thread's connection. Don't hand it to another thread."""
        c = getattr(self._local, 'conn', None)
        if c is None:
            # Same wait as the writers' busy_timeout. WAL readers rarely need
            # it, but can still meet a lock during a checkpoint or recovery.
            c = self._local.conn = sqlite3.connect(self._uri, uri=True, timeout=30)
        return c
