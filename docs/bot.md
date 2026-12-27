# Bot: details

The rules to follow are in `CLAUDE.md`.

## Bot (`main.py` + `kattis_cmd.py` + `graph_data.py` + `plot.py`)

**Slash-only** (the legacy `$`-prefix commands were removed; `message_content`
intent is off). Four layers for the graphing command:
- `graph_data.py` — what a graph shows, for any frontend (no Discord, no
  matplotlib; `tests/test_collect.py` checks that). `Metric`/`Scope` enums,
  which of them exist per type (`METRICS`, `SCOPES`), `default_scope`, and
  `collect(conn, kind, names, extra, top, scope, days, metric)` →
  `(asked, series, missing)`. Blocking, so run it off the event loop.
- `plot.py` — **pure** render layer. `PlotRequest` dataclass,
  `render(req, series) -> PNG bytes`. Uses the OO Matplotlib `Figure` API (NOT global `pyplot`) because rendering runs in
  `asyncio.to_thread`. Offline-testable.
- `kattis_cmd.py` — the `/kattis` `app_commands.Group` with **subcommands by
  type**: `/kattis user|uni|country`. Each exposes only its valid `metric`
  choices (from `METRICS`; user: score/rank; uni: +num_users; country:
  +num_users/num_affiliations) so the metric×type matrix is structural, not
  runtime.
  Shared options (in display order): `names` (comma-separated names or slugs,
  with autocomplete that completes the last token via `complete_names`; split
  by `KattisDbConn.split_names` and resolved to slugs by `resolve`, both in
  `graph_data.collect`, off the loop — see "Identity". Tests: `tests/test_names.py`,
  `tests/test_collect.py`), `days`, `metric`,
  `scope`, `top`, `log`; `user` also has a native `member:` picker. All three
  subcommands delegate to `_run`. `setup(kattis_conn, user_conn)` wires the DB
  handles. Empty input → caller's `/setname` (user) else top-N **of the chosen
  scope** (not always global). The legend auto-shows for ≤10 lines
  (`plot._LEGEND_MAX_LINES`); no manual toggle.
  - **`scope` choices are restricted per type** to the ranklists that exist
    (`SCOPES`, from `kattis_reads.allowed_contexts`): user g/swe/chalmers, uni
    g/swe, country none (global only). Offering a scope a type has no ranklist for would just yield empty
    results.
  - **`rank` never defaults to `all`** — it's a position within ONE ranklist
    and differs across contexts, so `default_scope` returns a concrete scope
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

**Replies and Discord's limits**
- Replies echo typed text, so `clip` cuts them to 2,000 characters (Discord
  rejects longer ones) and the client is built with `AllowedMentions.none()`,
  which discord.py also applies to interaction followups.
- Autocomplete choices over 100 characters are left out (`choices`), never cut:
  a cut name matches nobody when submitted.
- `/track-user` is limited to 5 uses an hour per Discord user (`TRACK_USER_MAX`),
  counted in memory, so a restart resets it. Its error handler replaces
  discord.py's logging for that command, so it must print other errors itself.
  Test: `tests/test_main.py`.
- `/track-user` calls `forget_names('user')` after a successful scrape, so
  `/setname` finds the account at once instead of after `NAMES_CACHE_SECONDS`.
- `plot.render` gives a one-point series a marker; a bare line through one point
  is invisible (a user tracked today). Test: `tests/test_plot.py`.
