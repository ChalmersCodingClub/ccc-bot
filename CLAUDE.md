# CLAUDE.md — ccc-bot

A Discord bot that tracks Kattis (competitive-programming judge) ranklist
standings over time and plots score/rank history graphs. "CCC" = Chalmers
Coding Club; the bot is biased toward Chalmers / Swedish users but tracks
global data too.

This file holds the rules. Read the matching file before changing an area, and
put new detail or incident history there, not here:

- `docs/database.md` — schema, entity flags, slugs, names, the 2026-12 backfill
- `docs/scrapers.md` — parsing, scheduling, failure handling, Kattis HTML quirks
- `docs/bot.md` — slash commands, read path, query plans
- `docs/web.md` — the public web app: API, charts, running it, going live
- `docs/problem-toplists.md` — **required before any `problem_toplist` query**,
  including ad hoc ones ("fastest solutions lost by X")

## Architecture: four systemd services, one shared SQLite DB

| Service | Runs | Role |
|---|---|---|
| `cccbot` | `main.py` | Discord. Reads `db/kattis.db` (read-only), owns `db/user.db`. Scrapes only for `/track-user`. |
| `cccbot-scraper` | `python -m scraper` | Polls ranklists, writes `db/kattis.db`. |
| `cccbot-problem-scraper` | `python -m problem_scraper` | Polls problem statistics, writes the `problem_*` tables. |
| `cccbot-web` | `python -m web` | Public web app on `127.0.0.1:8450`, behind nginx. Reads `db/kattis.db` (read-only). |

They share only the SQLite files (WAL mode). Keep scraping out of the Discord
process: scheduling must not depend on the event loop or reconnects. Both
scrapers subclass `KattisHttpClient` (`scraper/http_client.py`).

## Tests

Each file runs standalone, offline: `python3 tests/test_<x>.py`.
`test_main.py` and `test_kattis_cmd.py` need discord.py and matplotlib,
`test_plot.py` needs matplotlib, `test_web_server.py` needs aiohttp; they print
`skipped` without them, which is not a pass. Also `node tests/test_web_transform.mjs`.

## Database rules (`db/kattis_db_conn.py`, `db/kattis_reads.py`)

- **Code that only shows data opens `KattisReader`** (read-only, one connection
  per thread), never `KattisDbConn`. Read queries go in `kattis_reads.py`,
  schema and writes in `kattis_db_conn.py`. A reader never creates or migrates
  the DB, so after a schema change a writer has to start first.
- **Writes are atomic.** Every write helper is `@_atomic`, with no bare
  `commit()`; a scrape writing several tables wraps them in
  `with conn.transaction():`. Never swallow an exception inside an outer
  `transaction()`. A `problem_obs` row without its toplists reads as a tie.
- **Every index lives in `create_tables`.** Add any index made by hand on prod.
- `_touch_entity` must `COALESCE` before `max()`: SQLite's multi-argument
  `max()` is NULL if any argument is.
- Score is the same in every `context`; **rank is only meaningful within one**.
- Don't store what can be derived: `submission_ratio`, `full_solve_ratio`,
  `difficulty_category`. The running-time distribution is skipped by request.
- `history`'s `+context` / `+timestamp` (unary `+`) steer the query planner.
  Don't clean them up.

### Slugs and names
- A slug is an opaque Kattis URL identifier (`jasnah` = "Alexander Skidanov").
  **Every read is keyed by slug**; people type display names, which `resolve`
  maps to slugs. Languages have no slug, so `shortname = display_name`.
- Scraped links must match the entity's page exactly (`shortname_from_href`).
  A bad row is rejected, never stored without a slug. Only "Hidden user" in
  problem toplists may have a NULL slug.
- When a user changes slug, run `add_alias('user', '<old>', '<current>')`. Never
  alias two accounts that were live at the same time (e.g. `esnuid` /
  `loke-gustafsson-7128`).
- Name lookups run per autocomplete keystroke: use the in-memory `_Directory`,
  **never a query per call**. Split typed lists with `split_names`, never
  `split(',')`, since names can contain commas.

## Scraper rules

- **Log prefixes are monitored** by progolympstatus. Keep `REJECT`,
  `REJECT-ALL`, `WROTE`, `BLANK-PAGE` and `OVER-CAPACITY` stable.
- **Due-checks must never query per job**, and no staleness `ORDER BY` in
  `_build_dynamic_jobs`.
- Fixed jobs run first and must clear their own due-check; dynamic jobs go
  **round-robin by name**, not stalest-first (a 404 user stays due forever).
- Pace by the **total** job count, never the due count (that gave ~48h
  staleness). The 30s floor fits at most 1,440 jobs; prod had ~1,240 in 2026-12.
- Every HTTP request has a timeout and every HTML scan is bounded: a hang raises
  nothing, so nothing restarts it.
- One bad entity must not take down a scraper. Only fixed jobs and problem-list
  discovery exit after 10 consecutive failures.
- Route country-page tables by section heading, never by index. Ranklist tables
  are `class="table2 "`, with the trailing space; check that first if parsing
  breaks. Numbers contain thousands commas.
- A renamed toplist id fails *silently*: `problem_toplist` just stops growing.
- Kattis pages have no history. **The DB is the only copy of past data.**
- `/ranklist/challenge` is deliberately not scraped.

### Adding tracking targets
The next scraper tick picks these up, with no restart:
```python
from db import KattisDbConn
c = KattisDbConn('db/kattis.db')
# discover: track every user found, each with its own daily backstop job
c.set_flags('affiliation', 'kth.se', tracked=1, discover_users=1)
# observe: record the lists without tracking the users or unis in them
c.set_flags('country', 'ISL', observe_users=1, observe_affiliations=1)
```
Use discover **or** observe flags on an entity, not both.

## Bot rules

- Slash commands only. `graph_data.py` is what a graph shows (metrics, scopes,
  `collect`) and is shared with other frontends: **no discord or matplotlib
  import in it**. `plot.py` is pure rendering (matplotlib's `Figure` API,
  never `pyplot`, since it runs in threads); `kattis_cmd.py` is the `/kattis`
  group; `main.py` is wiring plus the account commands.
- Discord drops an interaction not answered within 3s: defer before touching
  `kattis.db`, and run DB reads and rendering in `asyncio.to_thread`.
- `rank` must never default to scope `all`. Offer only scopes and metrics that
  exist for the type (`graph_data.METRICS` / `SCOPES`).
- `/track-user` input goes through `user_slug_from_input` **before** any fetch,
  and the command keeps its per-user cooldown: every new user is a daily job.
- Run replies that echo typed text through `clip`. Build autocomplete lists with
  `choices`, which drops over-long names instead of cutting them.

## Web app rules

- **Public, so current names only.** Never use `resolve`, `complete_names` or
  `HistoryRow.display_name` in `web/`: they lead from an earlier name or slug to
  the current account (user's decision, 2026-12-27). Never open `user.db` there.
- Names are typed by strangers: `textContent`, never `innerHTML`. No inline script
  or style and nothing from another host; the Content-Security-Policy blocks both.
- The server sends one entity's whole history; metrics, ranges and views are
  computed in the browser (`web/static/transform.js`).

## Deployment

**Claude may deploy to production itself** (`ssh po`, repo at
`/home/webmaster/ccc-bot`). Code reaches po only via `git pull`, so the change
must be committed and pushed first.

1. **Back up the DB** (below).
2. `git pull`.
3. If any `.service` file changed or is new: `sudo cp services/*.service
   /etc/systemd/system/`, `sudo systemctl daemon-reload`, and `enable --now` new
   ones. Units are copies, not symlinks. `services/start*.sh` must be executable.
4. `services/restart.sh`, or `services/restart.sh cccbot` when only the bot's own
   files changed. `db/` is used by all four, `scraper/http_client.py` by all but
   the web app.
5. Tail `journalctl`, and run `sudo python3 -B -m statusd once cccbot.` from
   `/opt/progolympstatus`.

Read-only checks against the live DB need no copy: on po, open it with
`sqlite3.connect('file:db/kattis.db?mode=ro', uri=True)`.

**Backups go to `ssh pobackup`**, `~/ccc-bot-backup/<YYYY-MM-DD>/`,
zstd-compressed. po can't reach pobackup, so relay through the local machine:
```sh
# 1. on po: python3 sqlite3 src.backup(dst) of db/kattis.db + db/user.db into
#    ~/temp/cccbot-snap/, then PRAGMA quick_check on the copies
# 2. from the local machine, for each file:
ssh po 'zstd -q -c -T0 ~/temp/cccbot-snap/kattis.db' | ssh pobackup 'cat > ~/ccc-bot-backup/<YYYY-MM-DD>/kattis.db.zst'
# 3. compare sha256sum (po) with `zstd -d -c … | sha256sum` (pobackup), then
#    delete the snapshot on po
```
The online-backup API is safe while the services write. **Never copy just
`kattis.db` while they run**: in WAL mode, committed data can still be in
`kattis.db-wal`. The `db/kattis.db.bak-*` files on po are old one-offs.

## Future work

- **Aggregate backstop**: a uni or country that drops out of the global top 100
  loses its aggregate score series; only users have a backstop.
- **Detecting slug changes**: one slug 404s while another appears with the same
  name and score. Done by hand today with `add_alias`.
- **Tracking UI**: list and untrack users.
- **Problem commands**: `problem_*` is collected, but the bot can't show it yet.
