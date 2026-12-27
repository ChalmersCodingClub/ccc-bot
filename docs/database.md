# Database and identity: details

The rules to follow are in `CLAUDE.md`; this is the full schema and the reasons.

## Database (`db/kattis.db`)

Two classes, one file each:
- `KattisDbConn` (`db/kattis_db_conn.py`) — schema and write helpers, and the
  reads by inheritance. For the scrapers and `/track-user`. Creates and migrates
  the DB when it opens it.
- `KattisReader` (`db/kattis_reads.py`) — the reads only, on `mode=ro`
  connections: SQLite itself refuses a write. For anything that only shows data.
  One connection per thread, so concurrent reads don't queue; the name index is
  shared between them. It fails on a missing file instead of creating one, so
  `main.py` builds `Scraper()` (a `KattisDbConn`) first. Test:
  `tests/test_reader.py`.

**Writes are atomic.** Every write helper is `@_atomic` (no bare `commit()`);
a scrape that writes several tables wraps them in `with conn.transaction():`,
which commits only at the outermost level and rolls everything back on any
exception (`scrape_problem`, `scrape_country`). Keep it that way: a
`problem_obs` row committed without its toplists reads as "tied / no holder".
Nesting is flat (no savepoints) — never swallow an exception inside an outer
`transaction()` block. Test: `tests/test_write_atomicity.py`.

**Observation tables** — one per entity kind, all time-series:
- `user_obs(timestamp, context, shortname, display_name, rank, score, place, affiliation)`
- `affiliation_obs(timestamp, context, shortname, display_name, rank, score, subdiv, num_users)`
- `country_obs(timestamp, context, shortname, display_name, rank, score, num_users, num_affiliations)`
- `subdivision_obs(timestamp, context, shortname, display_name, rank, score, country)`
- `language_obs(timestamp, context, shortname, display_name, rank, score, num_users)`

`context` ∈ `{'global', 'swe', 'chalmers', <affiliation-slug>, <country-slug>}`.
The same user appears once per context per scrape; **score is identical across
contexts, only rank differs** (rank is position within that ranklist).

**Metadata table:**
- `entities(kind, shortname, display_name, tracked, discover_users, discover_affiliations, observe_users, observe_affiliations, first_seen, last_seen_alive)` — PK `(kind, shortname)`.
  - `tracked` — sticky boolean, "I care about this entity." Set by: observation
    in a `context='global'` scrape, OR discovery scrape (`force_tracked`), OR
    manual `set_flags`. Consumed by the scraper to decide what to backstop.
    The qualifier is "I care", not literally top-100.
  - `discover_users` / `discover_affiliations` — flags that make the scraper
    enumerate an entity's sub-entities. Set manually via `set_flags`.
  - `observe_users` / `observe_affiliations` — "scrape this country's user
    toplist / affiliation (uni) aggregate list into `user_obs` / `affiliation_obs`
    (context = its slug), but **untracked**." Set manually via `set_flags`.
    Unlike `discover_*` they write rows with `force_tracked=False`, so the
    sub-entities do **not** become tracked and do **not** spawn per-user
    backstop jobs; the country observe path also never touches the subdivisions
    table (no discovery). They are the no-backstop **alternative** to
    `discover_*` — set the observe flags or the discover flags on a given
    entity, not both. (`observe_users` also applies to an affiliation entity, to
    grab its user toplist untracked; `observe_affiliations` is country-only.)
    Added via a guarded `ALTER TABLE` migration in `create_tables`.
  - `last_seen_alive` — last successful observation. Drives 10-day decay.
    NULL (as on a fresh `set_flags` row) counts as alive. `_touch_entity`
    must `COALESCE` before `max()` — SQLite's multi-arg `max()` returns NULL
    if any arg is NULL, which once kept every manually-tracked entity's dates
    NULL forever (never decaying). Test: `tests/test_entities.py`.

### Problem statistics tables

Written by the **problem scraper** (see below). All time-series, no `context`
column (problems aren't per-ranklist). Created by `create_tables`
(`CREATE TABLE IF NOT EXISTS`) — no migration needed.
- `problem_obs(timestamp, shortname, display_name, difficulty_low,
  difficulty_high, submissions, accepted, authors, full_solves)` —
  `difficulty_low==difficulty_high` for binary (non-partial) problems.
- `problem_verdict(timestamp, shortname, verdict, count)` — one row per
  verdict-donut slice. Long table (not fixed columns) because the slice set
  varies per problem (Accepted/WA/TLE/RTE/CE plus e.g. `Other`, Memory Limit
  Exceeded, Judge Error).
- `problem_partial_difficulty(timestamp, shortname, breakpoint, difficulty)` —
  one row per partial-score breakpoint. Empty for binary problems.
- `problem_toplist(timestamp, shortname, kind, rank, user_shortname,
  user_display_name, value, language, solved_at)` — `kind` ∈
  `{best_scoring, fastest, shortest}`, **all-languages lists only**. `value`
  is score / runtime-seconds / byte-length by kind. Indexed on
  `(shortname, timestamp)` and, for per-user reads, `(user_shortname, kind)`
  and `(user_display_name, kind)`.

**Every index lives in `create_tables`.** The two per-user toplist indexes were
first created by hand on prod and were missing from the code until 2026-12 — a
rebuilt DB would silently have lost them. If you add one on prod, add it there.

Problems are `entities` rows of `kind='problem'`, all `tracked=1`.

**Intentionally NOT stored — inferable from the above** (don't re-add): the
`submission_ratio` (= accepted/submissions), `full_solve_ratio`
(= full_solves/authors), and `difficulty_category` (Easy/Medium/Hard, derives
from the difficulty number). The "Solution running time distribution" on the
stats page is also not scraped (by request — uninteresting).

### shortname (slug) handling — IMPORTANT
- Slugs are Kattis URL identifiers: user `joshua-andersson`, affiliation
  `chalmers.se`, country `SWE` (ISO-3166-α3), subdivision `SWE/AB` (ISO-3166-2).
  They are **opaque** — `jasnah` = "Alexander Skidanov". Display name ≠ slug.
- Slugs are captured from the first `<a href>` in each scraped cell, since
  2026-05-22. Rows from before that were stored without one and were
  **backfilled on 2026-12-11** (`migrations/backfill_slugs.py`, see "Identity"
  below) — every ranklist row now has a slug, and the write path never stores
  one without.
- The first link must be **exactly** the entity's page — `shortname_from_href`
  (`db/kattis_db_conn.py`) accepts `users/<x>`, `affiliations/<x>`,
  `countries/<X>`, `countries/<X>/<Y>` and nothing else (no sub-paths, query
  strings or other kinds). A non-matching row is **rejected, not stored**:
  logged as `REJECT <table> ctx=… href=…`, each ranklist write logs
  `WROTE <table> ctx=… rows=N rejected=M`, and a non-empty table with nothing
  usable logs `REJECT-ALL` and raises `ScrapeRejected` (job fails). Problem
  toplists allow one exception — "Hidden user" cells have no link and keep
  `user_shortname=NULL` — and any other bad user link rejects the **whole
  problem scrape** (a toplist missing rows would read as a real ranking/tie).
  progolympstatus counts these lines (`cccbot.shortnames`) and alerts on
  Discord; **keep the prefixes stable**. Test: `tests/test_shortnames.py`.
- Languages have no anchor/slug → `shortname = display_name` for them.

### Identity: the bot reads by slug
People type display names; **every read is keyed by slug** (`history`,
`get_top`, `/setname`). A rename keeps its line, and two accounts with one
name are two lines.
- **`slug_alias(kind, shortname, canonical)`** — earlier slugs of an account
  (users can change their slug; Kattis merges accounts). Applied at read time;
  rows keep the slug they were scraped under. One level deep (an alias never
  points at an alias). Add one with
  `KattisDbConn.add_alias('user', '<old>', '<current>')` when you notice a slug
  change: one slug stops (its profile 404s), another starts within a day or
  two at the same score. The bot picks it up within 10 min. Don't alias two
  accounts that were live at the same time (e.g. `esnuid` /
  `loke-gustafsson-7128`): their rows would interleave into a zigzag.
- **`_Directory`** (`db/kattis_reads.py`) — the in-memory name ↔ slug index
  per type, built from one pass over the covering index `idx_<table>_sn` plus
  `slug_alias`, cached `NAMES_CACHE_SECONDS` (10 min; a stale one is served
  while one thread reloads; `kattis_cmd.setup` warms it). Everything below is
  a dict lookup on it — it runs per autocomplete keystroke, so **never query
  per call** (`test_autocomplete_does_not_query_per_keystroke`).
  - `resolve(type, text)` → canonical slugs: `Name (slug)` → that account; a
    display name, current **or earlier**, any case → every account that ever
    carried it; a slug → that account; else `[]`.
  - `labels(type, slugs)` → the current display name, as `Name (slug)` when
    two of the requested slugs would read the same.
  - `complete_names(type, prefix, limit)` → autocomplete choices, one per
    account: the name, or `Name (slug)` for a name several accounts carry.
    Casefolded (Unicode-aware): names starting with the text first, then names
    where a later word starts with it, then other substring matches and slug
    prefixes. Every choice resolves to exactly its account.
  - `split_names(type, text)` → the comma-separated `names` option as tokens,
    keeping commas that belong to a name ("Birkbeck, University of London") —
    never a bare `split(',')`.
- **The 2026-12 backfill** (`migrations/backfill_slugs.py` +
  `migrations/slug_map.json`, one-off, already run on prod; dry run by default,
  aborts and rolls back if any row would stay slugless). The map (660 names)
  was built by hand: later rows with the same name, archived Kattis pages,
  profile lookups. Things worth knowing when a line looks odd:
  - `~brians-tjipto-meidianto` is a **placeholder, not a Kattis slug** (no
    account was ever found; `~` cannot occur in a real slug).
  - `trucmy18` (old rows of "Khưu Lê Trúc My") and `pajenegod` (old rows of
    "Björn Martinsson") are **inferred**, not seen directly.
  - Names shared by two accounts were split by rule (`SPLITS`): Loke
    Gustafsson by score (<150 → `loke-gustafsson-7128`, else `esnuid`), Ryan
    Tan by list (global → `ryan-tan10`, Chalmers/Sweden → `ryan-tan5`).
  - It also decoded HTML entities the scraper had stored verbatim
    (`Texas A&amp;M University`); `parse_cell` / `parse_user_page` now
    `html.unescape`. Test: `tests/test_backfill.py`.
