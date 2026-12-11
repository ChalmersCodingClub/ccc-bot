# CLAUDE.md — ccc-bot

A Discord bot that tracks Kattis (competitive-programming judge) ranklist
standings over time and plots score/rank history graphs. "CCC" = Chalmers
Coding Club; the bot is biased toward Chalmers / Swedish
users but tracks global data too.

## Architecture: three systemd services, one shared SQLite DB

- **Bot** (`main.py`, `services/cccbot.service`, `services/start.sh`) —
  `python main.py`. Discord-facing. Reads `db/kattis.db`, owns `db/user.db`.
  Never scrapes.
- **Ranklist scraper** (`scraper/__main__.py`, `services/cccbot-scraper.service`,
  `services/start-scraper.sh`) — `python -m scraper`. Polls Kattis ranklists,
  writes `db/kattis.db`. No Discord dependency.
- **Problem scraper** (`problem_scraper/__main__.py`,
  `services/cccbot-problem-scraper.service`, `services/start-problems.sh`) —
  `python -m problem_scraper`. Polls per-problem statistics pages, writes the
  `problem_*` tables in `db/kattis.db`. Separate service so problem-scrape
  scheduling is decoupled from the ranklist loop. See "Problem statistics".

Both scrapers reuse the HTTP + HTML-table primitives in
`scraper/http_client.py` (`KattisHttpClient`: `download_html`, `get_tables`,
`parse_cell`, `EntityGone`). `Scraper` and `ProblemScraper` both subclass it.

They share only the SQLite files. SQLite's file lock serializes the single
writer (scraper) against readers (bot); the bot also writes via `/track-user`
(see below), but each thread/process uses its own connection, and
`KattisDbConn` opens with `check_same_thread=False` so the bot can scrape from
an `asyncio.to_thread` worker.

Splitting the scraper out of the bot was deliberate: scrape scheduling
shouldn't be coupled to the Discord event loop or bot reconnects.

## Database (`db/kattis.db`)

Schema managed by `db/kattis_db_conn.py:KattisDbConn`.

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
- **`_Directory`** (`db/kattis_db_conn.py`) — the in-memory name ↔ slug index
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

## Scraper (`scraper/scraper.py` + `scraper/__main__.py`)

`Scraper` does HTTP + parsing + DB writes. `__main__` is the scheduling loop.

### Parsing
- `get_tables(html)` — hand-rolled HTML table parser keyed on
  `class="table2 "`. Returns rows of `(text, slug)` cell tuples.
  `parse_cell` strips tags and extracts the first `<a href>` slug.
  Every scan is bounded (`str.find`); a table with no `<tbody>` or an
  unterminated tbody/tr/td raises `ValueError`. Keep it that way: the earlier
  char-by-char loops ran off the end of such a page and spun forever — no
  exception, so no fail counter and no restart. Test: `tests/test_tables.py`.
- Per-URL handlers: `scrape_global_users/affiliations/countries/languages`,
  `scrape_country(slug, context)`, `scrape_affiliation(slug, name, context)`,
  `scrape_user(slug)` (backstop). `scrape_swe`/`scrape_chalmers` are aliases.
- `scrape_user` parses the user *profile* page (not a table) via regex for
  rank/score/display_name. HTTP 404 → raises `EntityGone`.

### Scheduling loop (`__main__.py`)
Each tick rebuilds the job list from `entities`:
- **4 fixed jobs**: global ranklists (users, affiliations, countries,
  languages). Always present.
- **Discovery jobs**: for each `tracked` entity with `discover_users` or
  `discover_affiliations` set and alive (`last_seen_alive` within 10 days) —
  scrape its page, enumerate sub-entities, mark them `tracked` (`force_tracked`).
- **Observe jobs**: for each alive entity with `observe_users` and/or
  `observe_affiliations` set — one `country-observe/<slug>` (or
  `affiliation-users/<slug>`) job that scrapes the requested tables via the
  `track=False` path into `user_obs`/`affiliation_obs` (context = its slug),
  **without** tracking the sub-entities (no backstop fan-out) and without
  touching subdivisions. Due-checked against the context's `user_obs` (or
  `affiliation_obs` if only affiliations are observed). (Gated on the observe
  flags alone, independent of `tracked`.)
- **Per-user backstop jobs**: for each `tracked` alive user — scrape
  `/users/<slug>` to capture global rank/score. Only *fires* (is "due") when
  that user's `user_obs context='global'` is >24h stale, so users in
  `/ranklist` top-100 are skipped (the global job already covers them).

A job is "due" when its target table's latest matching timestamp is >24h old.
Each tick evaluates every job's due-check **once**, into a `{name: bool}` map
(`is_due`) reused for both the pick and the `n_due` count.

⚠️ **Dynamic due-checks must never query per job.** `_build_dynamic_jobs` reads
the latest timestamps in two grouped scans per tick (`user_obs GROUP BY context,
shortname` and `affiliation_obs GROUP BY context`, ~0.8s on prod) and every
dynamic job's `is_due` is a dict lookup. `user_obs` has no `shortname` index,
so the old one-`MAX(timestamp)`-query-per-tracked-user was a full scan each:
with ~1,200 backstop jobs the checks took ~96s per tick, the tick stretched
from 35s to 2min, only ~690 of ~1,230 daily jobs ran, and chalmers/swe/country
lists went 30–38h stale (found 2026-12-11; this silently undid the pacing fix
below). For the same reason don't reintroduce a staleness `ORDER BY` there (a
correlated scan per entity — and see the ordering note below).
`test_due_checks_do_not_query_per_job` asserts the query count is independent
of the job count. (Fixed jobs still run one query each — four per tick.)

`pick_job(jobs, is_due, last_dyn_name)` then runs **one** job:
- **Fixed jobs first**, in list order, if due.
- **Dynamic jobs round-robin by name** — sorted by their stable unique name,
  taking the first due name greater than `last_dyn_name` (the cursor), wrapping
  to the first when past the end. The cursor is advanced *before* the handler
  runs, so a job that throws is still stepped past.

Round-robin (not stalest-first) because a job whose due-check can never clear —
a 404 user, whose `EntityGone` means no observation is ever written — is
permanently due. Under first-due-wins it monopolizes every tick and starves
everything behind it, and a stalest-first order sorts exactly that job to the
front. Round-robin caps a wedged job at one tick per rotation. Tradeoff: a job
that comes due just *behind* the cursor waits for the wrap (≤ one rotation)
instead of being prioritized — which is why the interval below must keep a
rotation much shorter than 24h.
⚠️ `last_dyn_name` is **in-memory only** — it resets to the start of the
alphabet on every restart, so a crash-looping scraper re-serves the front of the
list. Regression tests: `tests/test_scheduler.py` (pure, no DB/network; run
`python3 tests/test_scheduler.py`). The wedge test only has teeth if the wedged
job sorts *first* — it asserts that.

Then sleep an **adaptive interval**: `max(30, min(600, 43200 // n_jobs))` —
paced by the **total** job count (due or not), so a pass over every job fits in
12h, half the due window. 30s polite floor, 600s ceiling. Each job still runs at
most once per 24h, so daily request volume is unchanged; only spacing shrinks.
⚠️ Don't pace by the *due* count (`86400 // n_due`, the old formula): a pass
over the due jobs then takes ~24h, and since a job only comes due 24h after it
was served it waits another pass for the cursor → every dynamic job (chalmers,
swe, uni/country lists, backstops) settled at **~48h** staleness (seen in prod
until 2026-10-10). `test_steady_state_staleness_near_due_window` simulates the
loop and asserts both the fix (~24h) and that the old formula fails (~48h).

**Capacity.** The 30s floor paces at most `MAX_PACED_JOBS` (1,440) jobs:
beyond that a pass over every job takes longer than 12h and lists drift past
24h stale; at 2,880 the jobs cannot all run daily. Prod had ~1,240 in 2026-12,
and the count only creeps up (tracked users leave only by 404ing; `/track-user`
is open to anyone). While over, the loop logs `OVER-CAPACITY jobs=N max=1440
pass=…h` once an hour (`capacity_warning`) — **keep the prefix stable**. The way
out is fewer jobs (untrack users) or a lower floor, not pacing by the due count.

**Failure handling**: every HTTP request times out after
`HTTP_TIMEOUT_SECONDS` (60s, `scraper/http_client.py`) — without it a stalled
connection hangs a scraper forever with no exception. Fixed jobs use a per-job counter and `sys.exit(1)` after
10 consecutive fails (systemd restarts → loud signal for infra breakage).
Dynamic jobs: `EntityGone` (404) is logged and does *not* bump
`last_seen_alive` (entity decays after 10 silent days); other transient errors
are logged and retried next tick. One bad entity never takes down the scraper.

**A fixed job must clear its own due-check.** `run_job` re-evaluates a fixed
job's `is_due` right after its handler returns and raises if it is still due —
i.e. the scrape "succeeded" but wrote fewer than `FIXED_SCRAPE_MIN_ROWS` rows.
Without that it would print `ok`, keep absolute priority and take every tick
forever with the fail counter untouched (fixed jobs are deliberately exempt
from the dynamic round-robin, so nothing else bounds it). Now it counts toward
the 10-fail exit like any exception. Dynamic jobs are not checked this way: a
404 or unranked user legitimately stays due, and the round-robin bounds them.

### Adding tracking targets
Manual, via `KattisDbConn.set_flags(kind, shortname, **flags)`. Example:
```python
from db import KattisDbConn
c = KattisDbConn('db/kattis.db')
c.set_flags('affiliation', 'kth.se', tracked=1, discover_users=1)
```
The next scraper tick picks it up — no restart, no code change.

To collect a country's **user toplist and/or uni list without** tracking those
sub-entities or running discovery, use the observe flags instead — e.g. a
national ranklist + uni list for Iceland:
```python
c.set_flags('country', 'ISL', observe_users=1, observe_affiliations=1)
# → user_obs + affiliation_obs context='ISL', all untracked
```

## Problem scraper (`problem_scraper/`)

`ProblemScraper` (`problem_scraper/scraper.py`, subclasses `KattisHttpClient`)
+ a rotation loop in `problem_scraper/__main__.py`. Scrapes **all** ~6,000
Kattis problems as full time-series.

### Parsing (`/problems/<slug>/statistics`)
`parse_problem(html)` is a pure function (offline-testable) returning scalars,
difficulty range, partial-score breakpoints (from the `data-breakpoints`
canvas attr — HTML-entity-encoded JSON), the verdict donut (from the
`status-donut-data` `<script>` JSON), and the three all-languages toplists
(the `toplist_<stem>_0` tables). ⚠️ HTML id stems ≠ DB kinds since Kattis
renamed them ~2026-09-29: `score`→`best_scoring`, `runtime`→`fastest`,
`length`→`shortest` (`_TOPLIST_KINDS` maps them). A rename fails *silently* —
a missing `_0` block reads as "empty/tied", so `problem_toplist` just stops
growing (went 11 days unnoticed). Test: `tests/test_problem_page.py`.
The condensed summary table
(`class="table2 condensed …"`) is parsed by label, not `get_tables` (its class
isn't exactly `table2 `). `scrape_problem_list(page)` parses the `/problems`
listing for `(slug, name)` pairs (name links are `/problems/<slug>` with no
sub-path; statistics/language links have sub-paths and are ignored).

### Empty toplists
Any of the three toplist kinds may be absent or empty: `best_scoring` is not
present at all on pass/fail problems; any kind's "All languages" (`_0`) block
is left empty by Kattis when there's a tie (score-tie or time-tie). The parser
scopes its table search to within the `_0` block, so absent/empty → `[]` with
no bleed into per-language sections that follow.

### Rotation loop (`__main__.py`)
1. **Discovery** (once per rotation): paginate `/problems?page=N` until a page
   is empty, `register_problems` each page (marks every problem `tracked=1`
   and refreshes `last_seen_alive`). Used for discovery only — listing scalars
   are not stored (partial info, messy).
2. **Observation**: snapshot `problems_to_scrape(alive_since)` (all tracked,
   alive problems, **stalest-first**) and scrape each detail page, sleeping
   `POLITE_INTERVAL_SECONDS` (30s) between. Snapshotting once per rotation (vs
   re-picking the stalest each step) avoids getting stuck re-fetching a problem
   whose scrape failed. At ~30s/problem a full rotation ≈ 2–3 days. Stalest-
   first ordering keeps coverage even across restarts.

**Failure handling**: list-discovery failures use a consecutive-fail counter →
`sys.exit(1)` after 10 (systemd restart), like the ranklist scraper's fixed
jobs. Per-problem `EntityGone` (404, retired) is logged and doesn't bump
`last_seen_alive` (decays after 10 days off the listing); other per-problem
errors are logged and the rotation continues.

⚠️ **Blank stats pages.** Kattis intermittently serves statistics pages with
everything blanked — submissions/accepted/authors/full_solves 0, no verdict
donut, no toplists — in bursts lasting minutes to a day (2026-07-27/28 hit
~2,500 scrapes; also 06-14, 06-24/25, 07-06, 07-22, 07-30/31, 09-08, 09-11,
10-05/06, 10-29, 11-05). Stored, such a page reads as "every toplist tied / no
holder". `scrape_problem` therefore raises `BlankStatsPage` (logs
`BLANK-PAGE problem_obs ctx=<slug> …`, writes nothing) when the page shows 0 or
no submissions but the problem has a positive count on record
(`max_problem_submissions` — max, not latest, since the latest row may itself
be an old glitch) — cumulative counts never really drop to zero. Problems with
no prior count pass (genuinely unsubmitted). The problem stays stalest and is retried next
rotation. Keyed on the counts, not on "toplists empty", because a genuine new
tie empties toplists too and would then be rejected forever. Test:
`tests/test_write_atomicity.py`. ⚠️ **Rows from before this check (~3,350
`problem_obs` with `submissions=0` after a nonzero scrape) are still in the
DB** — when reading toplist history, treat a `problem_obs` row with
`submissions=0` whose predecessor was nonzero as a missing scrape, not a tie.

## Bot (`main.py` + `kattis_cmd.py` + `plot.py`)

**Slash-only** (the legacy `$`-prefix commands were removed; `message_content`
intent is off). Three layers for the graphing command:
- `plot.py` — **pure** render layer. `Metric`/`Scope` enums, `PlotRequest`
  dataclass, `render(req, series) -> PNG bytes`. Uses the OO Matplotlib
  `Figure` API (NOT global `pyplot`) because rendering runs in
  `asyncio.to_thread`. Offline-testable.
- `kattis_cmd.py` — the `/kattis` `app_commands.Group` with **subcommands by
  type**: `/kattis user|uni|country`. Each exposes only its valid `metric`
  choices (user: score/rank; uni: +num_users; country: +num_users/
  num_affiliations) so the metric×type matrix is structural, not runtime.
  Shared options (in display order): `names` (comma-separated names or slugs,
  with autocomplete that completes the last token via `complete_names`; split
  by `KattisDbConn.split_names` and resolved to slugs by `resolve`, both in
  `_collect`, off the loop — see "Identity". Tests: `tests/test_names.py`,
  `tests/test_collect.py`), `days`, `metric`,
  `scope`, `top`, `log`; `user` also has a native `member:` picker. All three
  subcommands delegate to `_run`. `setup(kattis_conn, user_conn)` wires the DB
  handles. Empty input → caller's `/setname` (user) else top-N **of the chosen
  scope** (not always global). The legend auto-shows for ≤10 lines
  (`plot._LEGEND_MAX_LINES`); no manual toggle.
  - **`scope` choices are restricted per type** to the ranklists that exist
    (`_allowed_contexts`): user g/swe/chalmers, uni g/swe, country none (global
    only). Offering a scope a type has no ranklist for would just yield empty
    results.
  - **`rank` never defaults to `all`** — it's a position within ONE ranklist
    and differs across contexts, so `_default_scope` returns a concrete scope
    for rank (chalmers for user, global else). `all` is fine for score/#users/
    #unis, which are context-invariant, and merges them via `history`'s dedup.
  Legend labels are the entities' **current** display names (`labels`), so an
  old name typed in still gets the new name on its line; a name two plotted
  accounts share shows as `Name (slug)`. Missing names → public "couldn't
  find: …" note alongside the graph; errors/personal config are ephemeral.
- `main.py` — wiring only. Registers the group, `/track-user`, and the
  ephemeral `/setname` `/whoami` `/forgetme`. `/setname` (autocompleted)
  resolves the name and stores **the slug** in `user.db`
  (`realname(discord_id, realname, shortname)`); a name several accounts share
  is refused with the `Name (slug)` alternatives; a name nothing matches is
  kept with `shortname=NULL` and looked up again on every use, so it starts
  working once that account is scraped. `/track-user` takes a slug or a
  pasted `open.kattis.com/users/<slug>` URL and runs it through
  `user_slug_from_input` (`db/kattis_db_conn.py`) **before** fetching: the slug
  goes straight into a URL and, on success, into `entities` as a tracked user,
  so e.g. `someone?x=1` (same profile, different "slug") would otherwise become
  a second tracked user with a daily backstop job forever. Other Kattis
  instances are refused (unrelated users). Test: `tests/test_shortnames.py`.
  **Global** `tree.sync()` in
  `on_ready` (guarded by `_synced`) so commands work in DMs as well as guilds
  (global publishes can take ~1h to propagate the first time).

`history(mintimestamp, type, slugs, place)` returns
`[(slug, [HistoryRow, ...])]` (rows of an account's earlier slugs folded in) where `HistoryRow` is a namedtuple
`(timestamp, rank, display_name, score, num_users, num_affiliations)` (N/A
fields are `None`), letting the plot loop pick a metric by attribute. Rows are
sorted by `.timestamp`. When `place='all'` it merges contexts and dedups
observations within 3600s (collapses the per-context duplicates).

**Read-path indexes and plans** (`create_tables`; test: `tests/test_reads.py`):
- `idx_<table>_sn (shortname, display_name, timestamp)` — `history`'s
  `shortname IN (...)` lookup, and (as a covering index) the grouped pass that
  builds `_Directory` (0.15s for users on prod). The old `idx_<table>_dn
  (display_name)` is dropped by `create_tables`; nothing reads by name.
- `idx_<table>_ctx_ts (context, timestamp)` — `get_top`, which reads only the
  fresh window (`timestamp >= newest - TOP_FRESH_SECONDS`) of one ranklist and
  groups it per slug, taking `score` as a bare column beside `MAX(timestamp)`
  (SQLite reads it from that latest row). The previous form — group the whole
  context, join back for the score — took **2–3s for users** on prod, i.e.
  most of Discord's 3s budget on every `/kattis` call with `top` or no names;
  now a few ms.
- ⚠️ `history` writes `+context IN (…) AND +timestamp >= ?`. The unary `+` is
  load-bearing: with no ANALYZE stats SQLite otherwise prefers `idx_*_ctx_ts`
  and walks every row of the context(s) for the default all-history window
  (4× slower on prod data). Don't "clean it up".

## Kattis HTML quirks (learned the hard way)
- Tables are `<table class="table2 ">` (trailing space). They previously had
  `report_grid-problems_table` classes — Kattis changed it; the parser was
  updated. If scraping breaks with "list index out of range", check the class
  string first.
- **Country pages are routed by section heading, never table index.** Each
  table sits under `<h2 class="strip-title">Top N <users|affiliations|
  subdivisions> from …`; `country_tables` (`scraper/scraper.py`) splits on
  those. Kattis reordered the page ~2026-11-25 (users moved ahead of
  affiliations, and lists grew: users 50→100, affiliations up to 100), and the
  old `tables[0]`/`tables[1]` routing fed users into `affiliation_obs` →
  `REJECT-ALL`, rolling back **every** country scrape (all observe contexts
  and `swe`) for ~6 days. Subdivision-less countries (e.g. ISL) simply have no
  subdivisions section. Test: `tests/test_country_page.py`.
- Scores use thousands-separator commas (`"9,509.5"`). `_num()` strips them
  before `int`/`float`.
- Per-affiliation pages and global ranklists show **top 100** (affiliation
  pages used to show 50); languages ~60 (all of them). No pagination available — we take what one page
  gives.
- User profile pages have **no historical data** — only a current snapshot.
  The DB is the only history; there's no way to backfill past rank/score.
- `/ranklist/teams` is 404 (no public team ranklist). `/ranklist/challenge`
  exists (a separate user score) but is intentionally **not** scraped.

## Deployment
**Claude may deploy to production itself** (`ssh po`, repo at
`/home/webmaster/ccc-bot`). Code reaches po only via `git pull`, so a deploy
needs the change committed + pushed first. Order: **back up the DB first** → `git pull` → install/enable
any **new** service unit (`sudo cp services/*.service /etc/systemd/system/`,
`daemon-reload`, `enable --now`) → `services/restart.sh` → tail `journalctl`
and run `sudo python3 -B -m statusd once cccbot.` from `/opt/progolympstatus`.
Read-only checks against the live DB need no copy: open it with
`sqlite3.connect('file:db/kattis.db?mode=ro', uri=True)` on po.

**Backups go to `ssh pobackup`** (`~/ccc-bot-backup/<YYYY-MM-DD>/`, zstd-compressed).
po can't reach pobackup directly — relay through the local machine. Take a
consistent snapshot on po with the SQLite online-backup API (safe while the
services keep writing, WAL included), check it, then stream it across:
```sh
# on po: python3 sqlite3 src.backup(dst) of db/kattis.db + db/user.db into
#        ~/temp/cccbot-snap/, then PRAGMA quick_check on the copies
ssh po 'zstd -q -c -T0 ~/temp/cccbot-snap/kattis.db' | ssh pobackup 'cat > ~/ccc-bot-backup/<YYYY-MM-DD>/kattis.db.zst'
```
Compare `sha256sum` (po) against `zstd -d -c … | sha256sum` (pobackup), then
delete the snapshot on po. (The ad-hoc `db/kattis.db.bak-*` files on po
predate this and are not the backup location.)

⚠️ **`db/kattis.db` runs in WAL mode** (`KattisDbConn.__init__` sets
`PRAGMA journal_mode=WAL`), so committed data can live in a `db/kattis.db-wal`
sidecar (plus `-shm`) that a hot copy of the main file alone would miss. The
"backup `db/kattis.db`" step must therefore either **stop the services first**
(a clean shutdown checkpoints the WAL into the main file) or run
`PRAGMA wal_checkpoint(TRUNCATE)` before copying — otherwise copy all three
`db/kattis.db*` files together. Since the runbook already stops services before
backing up, a plain copy is safe there; just don't hot-copy only the main file.
(`*.db*` in `.gitignore` already excludes the sidecars from git.)

Unit files are **copied** into `/etc/systemd/system/`, not symlinked from the
repo (so `systemctl enable services/*.service` fails — they already exist
there). After any `.service` change, the deploy must `sudo cp services/*.service
/etc/systemd/system/` + `daemon-reload`, else systemd runs the stale unit. The
units' `ExecStart` points at `services/start*.sh`, so `chmod +x` those too.

## Deferred / future work
- **Per-affiliation/country aggregate backstop** — if an affiliation drops out
  of `/ranklist/affiliations` top 100 we lose its aggregate score series. Only
  per-*user* backstop exists today.
- **Slug changes are noticed by hand** — a user changing their slug starts a
  new line until someone runs `add_alias` (see "Identity"). Detecting "one slug
  404s, another appears at the same score and name" automatically would close
  that gap. Likewise the Loke Gustafsson accounts: if Kattis merges
  `loke-gustafsson-7128` into `esnuid`, do **not** alias them (both were live
  for years); the small account's line simply ends.
- **Bot UX** — `/track-user` exists; a fuller tracking UI (list/untrack) could
  follow. (The old `$kattis` parser and its latent bugs — multiple `=`,
  non-numeric `top=`/`days=`, `<@!`-only mentions, `IN ()` — are gone: slash
  typed params, choices, and the native `member:` picker replaced them.)
- **Problem graphing in the bot** — the problem scraper stores `problem_*`
  time-series, but the bot has no read path / command to plot them yet
  (difficulty/submissions/verdict trends, toplists). To add later.
  - ⚠️ **"Current toplist" must key off `problem_obs`, NOT `MAX(problem_toplist.timestamp)`.**
    A tie (score-tie or time-tie) makes Kattis leave the "All languages" list
    empty, so that scrape writes **zero** `problem_toplist` rows for that kind.
    Taking `MAX(timestamp)` over `problem_toplist` therefore resurrects the last
    *non-empty* (possibly long-stale) snapshot and shows a user as still holding
    e.g. the fastest solution after they've been tied out of it. Correct pattern:
    per problem take `latest = MAX(timestamp) FROM problem_obs` (every scrape
    writes `problem_obs`), then read `problem_toplist` rows `WHERE timestamp =
    latest` — absent rows mean genuinely empty/tied (no holder), not stale.
    This bug previously existed in the parser too (empty all-languages `_0` block
    bled the first per-language table in as rank 1 — see "Empty toplists"); fixed,
    and the contaminated history was deleted on 2026-06-05 (one latest snapshot
    per problem retained), but the read-side pitfall above is independent and is
    still latent for whoever adds the bot command.
  - ⚠️ **"Fastest untied" means rank-1 runtime STRICTLY lower than rank 2 — not
    just "appears at rank 1".** Kattis only blanks the all-languages list on a
    *big* runtime tie; a small tie (2–3 users at the same displayed runtime, e.g.
    several `0.00`s) is still listed, ordered by submission date. So a populated
    list does NOT imply an untied #1. To attribute a fastest title, require
    `value(rank1) < value(rank2)` (or rank 2 absent). Counting bare rank-1 rows
    overcounts: Vincent Lagerros was 706 by bare-rank-1 vs 566 truly-untied; the
    140-gap is all shared-runtime ties. (Same idea applies to `shortest` —
    byte-length ties — if you ever attribute "shortest" titles.)
  - **"Fastest solutions lost by <user>"** (asked for ad hoc; answer from the
    live DB on po) means: problems where the user was the **untied** rank-1
    `fastest` holder in some snapshot, but is not the untied holder in the
    **current** snapshot (latest `problem_obs` timestamp, per the rules above).
    That covers being overtaken *and* being tied at a non-zero runtime (still
    listed #1 but no longer strictly faster — actionable, since they could get
    faster). **Exclude "dead" problems — a current tie at 0.00**, whoever is in
    it: the user's runtime is 0.00 and someone else matched it (or the list
    blanked while the user was at 0.00), *or* the current rank 1 and rank 2 are
    both 0.00 even without the user. Nothing can beat 0.00, so an untied #1 is
    unreachable. A **single** untied 0.00 holder is still shown (a loss to it is
    listed). For each loss, show the user's runtime,
    current rank, and who is now on top at what runtime.
  - ⚠️ **A problem that transitions from having a toplist to NOT having one must
    drop its attribution entirely — never carry the old holder forward.** If a
    problem stops showing a top list (it had rank-1..N rows at an earlier scrape,
    then a later scrape has none — newly tied/blanked, or the section vanished),
    the keep-latest-snapshot rule already handles this *as long as* you key off
    `problem_obs` (previous warning): the latest `problem_obs` timestamp has zero
    matching `problem_toplist` rows, so the user is correctly attributed nothing.
    Do NOT fall back to an earlier snapshot to "fill in" a now-empty list — an
    absent current toplist is a real state (no untied holder), not missing data.
