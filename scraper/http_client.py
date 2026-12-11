import html
import re
from datetime import datetime
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import db


_HREF_RE = re.compile(r'<a [^>]*href="([^"]+)"')

# urlopen's default is no timeout: a stalled connection would block the scraper
# forever without raising, so neither the fail counter nor systemd would notice.
HTTP_TIMEOUT_SECONDS = 60


def _find(page, token, start):
    i = page.find(token, start)
    if i < 0:
        raise ValueError(f'malformed table: no {token!r} after offset {start}')
    return i


class EntityGone(Exception):
    """Raised when a per-entity scrape hits HTTP 404 — the entity no longer
    exists on Kattis and should not have its last_seen_alive bumped."""


class KattisHttpClient:
    """Low-level HTTP + HTML-table parsing shared by every Kattis scraper.

    Owns a KattisDbConn. Subclasses (Scraper, ProblemScraper) add the
    page-specific scrape methods on top of these primitives."""

    def __init__(self):
        self.kattis_conn = db.KattisDbConn("db/kattis.db")

    def download_html(self, url):
        req = Request(url, headers={'User-Agent': 'Mozilla/5.0 (Contact: Joshua Andersson)'})
        try:
            return urlopen(req, timeout=HTTP_TIMEOUT_SECONDS).read().decode('utf-8')
        except HTTPError as e:
            if e.code == 404:
                raise EntityGone(url) from e
            raise

    def parse_cell(self, cell):
        # Capture the slug from the first <a href="..."> in the cell, if any.
        # Returns the path without the leading slash, e.g. "users/joshua-andersson".
        m = _HREF_RE.search(cell)
        slug = m.group(1).lstrip('/') if m else None

        # Strip tags, normalize whitespace.
        r = []
        cnt = 0
        for c in cell:
            if c == '<': cnt += 1
            if cnt == 0: r.append(c)
            if c == '>': cnt -= 1
        text = "".join(r).strip().replace('\n', '')
        while True:
            text2 = text.replace('  ', ' ')
            if text2 == text: break
            text = text2
        # Kattis escapes text ("Texas A&amp;M University", "L&#039;orange").
        # Decode AFTER stripping tags, so an escaped "&lt;" stays text. Stored
        # verbatim until 2026-12, which left such names un-typeable.
        return (html.unescape(text), slug)

    def get_tables(self, webpage, table_class='table2 '):
        """Parse every `<table class="{table_class}">` into rows of
        parse_cell() tuples. Raises ValueError on a table that is not
        well-formed (no <tbody>, or an unterminated tbody/tr/td) — the scans
        are bounded by str.find, so a Kattis markup change is a loud failure.
        (The old char-by-char loops ran off the end of the page and spun
        forever instead: no exception, so no fail counter and no restart.)"""
        marker = f' class="{table_class}"'
        tables = []
        i = webpage.find(marker)
        while i >= 0:
            i = _find(webpage, '<tbody>', i)
            tbody_end = _find(webpage, '</tbody>', i)
            table = []
            while True:
                i = webpage.find('<tr', i, tbody_end)
                if i < 0: break
                row = []
                while True:
                    tr_end = _find(webpage, '</tr>', i)
                    if tr_end > tbody_end:
                        raise ValueError('malformed table: <tr> not closed before </tbody>')
                    td = webpage.find('<td', i, tr_end)
                    if td < 0:
                        i = tr_end
                        break
                    start = _find(webpage, '>', td) + 1
                    i = _find(webpage, '</td>', start)
                    if i > tr_end:
                        raise ValueError('malformed table: <td> not closed before </tr>')
                    row.append(self.parse_cell(webpage[start:i]))
                table.append(row)
            tables.append(table)
            i = webpage.find(marker, tbody_end + 1)
        return tables

    def download_tables(self, url, table_class='table2 '):
        return self.get_tables(self.download_html(url), table_class)

    @staticmethod
    def _ts(time):
        if time is None: time = datetime.now()
        return int(time.timestamp())
