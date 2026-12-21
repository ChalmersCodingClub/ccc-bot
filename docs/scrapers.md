# Scrapers: details

The rules to follow are in `CLAUDE.md`; this is how both scrapers work, why, and
which incidents shaped them.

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
