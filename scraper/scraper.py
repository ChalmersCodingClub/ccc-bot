import html as htmllib
import re

from .http_client import EntityGone, KattisHttpClient


# `\s*` between the label and value spans is load-bearing: Kattis started
# emitting whitespace/newlines between them on 2026-07-30, which silently broke
# every per-user backstop scrape for 12 days (rank/score unmatched, name fine).
# Don't re-anchor these as adjacent.
_USER_RANK_RE   = re.compile(r'<span class="info_label">Rank</span>\s*<span class="important_text">([^<]+)</span>')
_USER_SCORE_RE  = re.compile(r'<span class="info_label">Score</span>\s*<span class="important_text">([^<]+)</span>')
_USER_NAME_RE   = re.compile(r'<span class="image_info-text-main[^"]*"[^>]*>([^<]+)</span>')

# Country pages head each table with `<h2 class="strip-title">Top N <kind> from
# <Country></h2>`. Tables are routed by that heading, never by position: Kattis
# reordered the page ~2026-11-25 (users moved ahead of affiliations), and the
# old `tables[0]`/`tables[1]` indexing then fed the users table into
# affiliation_obs → REJECT-ALL, rolling back every country scrape for 6 days.
_COUNTRY_SECTION_RE = re.compile(
    r'<h2 class="strip-title">\s*Top\s+[\d,]+\s+(users|affiliations|subdivisions)\b')


def country_tables(client, html):
    """Split a /countries/<slug> page into {'users'|'affiliations'|
    'subdivisions': rows}, keyed by each section's heading. A section that is
    absent (e.g. subdivisions on a subdivision-less country) is simply missing
    from the dict; a heading with no table maps to []."""
    heads = list(_COUNTRY_SECTION_RE.finditer(html))
    out = {}
    for i, m in enumerate(heads):
        end = heads[i + 1].start() if i + 1 < len(heads) else len(html)
        tables = client.get_tables(html[m.end():end])
        out[m.group(1)] = tables[0] if tables else []
    return out


def parse_user_page(html):
    """Parse a /users/<slug> profile page -> (display_name, rank, score).

    Pure function (offline-testable). Raises ValueError naming which fields
    failed to match; the caller adds the slug for the log line.

    A user with no ranked submissions shows "-" for rank/score -> None, so the
    observation still gets written. Otherwise the write never happens, the user
    stays perpetually backstop-"due", and the scheduler wastes a slot on them
    every rotation.
    """
    rank_m  = _USER_RANK_RE.search(html)
    score_m = _USER_SCORE_RE.search(html)
    name_m  = _USER_NAME_RE.search(html)
    if not (rank_m and score_m and name_m):
        raise ValueError(
            f"rank={bool(rank_m)} score={bool(score_m)} name={bool(name_m)}"
        )

    def _num(txt, cast):
        txt = txt.strip()
        return None if txt in ('-', '', 'N/A') else cast(txt.replace(',', ''))

    return htmllib.unescape(name_m.group(1)).strip(), _num(rank_m.group(1), int), _num(score_m.group(1), float)


class Scraper(KattisHttpClient):
    # ---- per-URL handlers ---------------------------------------------------

    def scrape_global_affiliations(self, time=None):
        rows = self.download_tables("https://open.kattis.com/ranklist/affiliations")[0]
        for r in rows:
            # Merge subdiv (r[3]) into country (r[2]) when present; drop subdiv cell.
            if r[3][0] != '':
                r[2] = (r[2][0] + " " + r[3][0], r[2][1])
            r.pop(3)
        self.kattis_conn.add_affiliation_rows(rows, 'global', self._ts(time))

    def scrape_global_users(self, time=None):
        rows = self.download_tables("https://open.kattis.com/ranklist")[0]
        self.kattis_conn.add_user_rows(rows, 'global', self._ts(time))

    def scrape_global_countries(self, time=None):
        rows = self.download_tables("https://open.kattis.com/ranklist/countries")[0]
        self.kattis_conn.add_country_rows(rows, 'global', self._ts(time))

    def scrape_global_languages(self, time=None):
        rows = self.download_tables("https://open.kattis.com/ranklist/languages")[0]
        self.kattis_conn.add_language_rows(rows, 'global', self._ts(time))

    def scrape_country(self, slug, context, time=None, track=True,
                       observe_users=False, observe_affiliations=False):
        """Scrape /countries/<slug>. With track=True (discovery): pull the
        affiliations, users and subdivisions tables and force_track them all —
        used for SWE and any country with discover_users/discover_affiliations.
        With track=False (observe-only): write the requested tables
        (`observe_users` → users toplist, `observe_affiliations` → affiliation
        aggregate list) with force_tracked=False (no backstop fan-out), and
        never touch the subdivisions table (no discovery).

        Tables are found by section heading (`country_tables`), not position.
        A requested users/affiliations section that is missing raises (layout
        change → loud failure); a missing subdivisions section is normal for
        subdivision-less countries and is skipped."""
        sections = country_tables(self, self.download_html(f"https://open.kattis.com/countries/{slug}"))

        def need(kind):
            if kind not in sections:
                raise ValueError(f"country page {slug}: no '{kind}' section "
                                 f"(found {sorted(sections)}) — layout changed?")
            return sections[kind]

        ts = self._ts(time)
        # All tables of one scrape commit together, or not at all.
        with self.kattis_conn.transaction():
            if track:
                self.kattis_conn.add_affiliation_rows( need('affiliations'), context, ts, force_tracked=True)
                self.kattis_conn.add_user_rows(        need('users'), context, ts, force_tracked=True)
                if 'subdivisions' in sections:
                    self.kattis_conn.add_subdivision_rows(sections['subdivisions'], context, ts,
                                                          country=slug, force_tracked=True)
                return
            if observe_affiliations:
                self.kattis_conn.add_affiliation_rows( need('affiliations'), context, ts, force_tracked=False)
            if observe_users:
                self.kattis_conn.add_user_rows(        need('users'), context, ts, force_tracked=False)

    def scrape_affiliation(self, slug, display_name, context, time=None, track=True):
        """Scrape /affiliations/<slug>. track=True (discovery): force_track the
        users — used for chalmers and any affiliation with discover_users.
        track=False (observe-only): record the users toplist without tracking
        them (no backstop fan-out)."""
        rows = self.download_tables(f"https://open.kattis.com/affiliations/{slug}")[0]
        for r in rows:
            r.insert(3, (display_name, f"affiliations/{slug}"))
        self.kattis_conn.add_user_rows(rows, context, self._ts(time), force_tracked=track)

    # Backwards-compatible aliases for tests / phase-2a callsites:
    def scrape_swe(self, time=None):
        self.scrape_country('SWE', 'swe', time)

    def scrape_chalmers(self, time=None):
        self.scrape_affiliation('chalmers.se', 'Chalmers University of Technology', 'chalmers', time)

    def scrape_user(self, shortname, time=None):
        """Per-user backstop: scrape /users/<slug> for current global rank+score."""
        html = self.download_html(f"https://open.kattis.com/users/{shortname}")
        try:
            display_name, rank, score = parse_user_page(html)
        except ValueError as e:
            raise RuntimeError(f"could not parse user page for {shortname}: {e}") from e
        self.kattis_conn.add_user_backstop(shortname, display_name, rank, score, self._ts(time))

    def scrape(self, time=None):
        """Run all per-URL handlers in sequence. Used by tests and one-shot runs."""
        self.scrape_global_affiliations(time)
        self.scrape_global_users(time)
        self.scrape_global_countries(time)
        self.scrape_global_languages(time)
        self.scrape_swe(time)
        self.scrape_chalmers(time)
