# Reading problem toplists

Read this before querying `problem_toplist`, in code or ad hoc. See also "Blank
stats pages" in `scrapers.md`: old `problem_obs` rows with `submissions=0` after a
nonzero scrape are missing scrapes, not ties.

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
