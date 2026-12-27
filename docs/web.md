# Web app: details

The rules to follow are in `CLAUDE.md`.

An explorer for ranklist history: pick any mix of users, universities and
countries, then a metric, a period and a view. No accounts, no writes.

## Run it locally
```sh
python -m web --db db/kattis-dev.db      # http://localhost:8450
```
Needs aiohttp (discord.py installs it too). `--db` defaults to `db/kattis.db`.
A dev DB is prod's tables without `problem_*` (180 MB instead of 2 GB).

## Server (`web/`)
- `api.py` — the answers as plain dicts, no HTTP. Tests: `tests/test_web_api.py`.
- `__main__.py` — aiohttp routes, headers, static files. Reads run in worker
  threads. Tests: `tests/test_web_server.py`.
  - **Histories run one at a time**, on their own thread. sqlite3 hands the GIL
    over on every row: 78/s on one thread, 13/s on six (2026-12). Finished ones
    are kept, gzipped, for 10 minutes.

| Route | Answer |
|---|---|
| `/api/meta` | every ranklist per kind (`{id, name}`), newest timestamp |
| `/api/search?q=` | up to 6 `{kind, slug, name}` per kind; also takes a pasted Kattis link |
| `/api/top/{kind}/{list}?n=` | the top n (≤16) of any ranklist |
| `/api/history/{kind}/{slug}` | everything about one entity, one row per UTC day |

`history` is columns over `days` (days since 1970): `score`, `num_users`,
`num_affiliations`, and `rank` with one column per ranklist. Each is the day's
last observation. It covers **every** list an entity was seen on (27 for users in
2026-12), where the bot offers three. About 18 ms and 8 KB gzipped for five years.

**Current names only.** The reads for this are `search`, `current_name`,
`observations`, `ranklists` and `top_of` in `db/kattis_reads.py`. An old slug is a
404, so a shared link stops working if that person changes slug and we alias it.

Accounts whose Kattis profile is gone stay searchable, marked "last seen" (user's
decision, 2026-12-27).

## Page (`web/static/`)
No build step. uPlot 1.6.32 is vendored in `vendor/`.
- `transform.js` — the arithmetic, pure. Tests: `node tests/test_web_transform.mjs`.
  - `change`, `week` and `gap` are flipped for rank, so up is always good.
  - `week` is the gain over the previous 7 days, scaled if the nearest earlier
    observation is up to 3 days older.
  - `align`: `undefined` = no observation that day, drawn through; `null` = a gap
    over 30 days, left blank. uPlot needs `null` on every day of the gap.
- `chart.js` — uPlot plus line-end labels (≤4 lines, only if none collide), the
  reference line, tooltip, touch, arrow keys.
- `app.js` — state, URL, controls, table. The URL holds everything:
  `?e=user:a,uni:b&m=rank&l=DNK&v=gap&ref=user:a&r=all` (or `from=&to=`) `&log=1`.
- **Top N** (3, 5, 10 or 15). While the selection is exactly a list's top N
  (`state.top`), a new size or list replaces it; next to a selection of your own it
  adds. An empty visit shows a *starter* top 5: it follows the chosen ranklist
  (else "rank in Sweden" drew the world's top 5, one of whom is Swedish), the first
  pick replaces it, and its link is `?l=swe&n=10` without `e=`, so it stays current.
- Colours are 8 fixed slots, solid then dashed, so 16 lines at most. A slot stays
  with its entity until it is removed. The order is what keeps neighbours apart
  for colour-blind readers: don't reorder or add hues.

## Going live
1. DNS for the domain → po.
2. Deploy as in `CLAUDE.md`. New unit: copy `services/*.service`,
   `systemctl daemon-reload`, `systemctl enable --now cccbot-web`.
3. `services/cccbot-web.nginx`: follow the comment at its top.
4. Check `curl -s localhost:8450/api/meta` on po, then the site itself.
