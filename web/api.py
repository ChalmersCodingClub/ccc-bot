"""What the web app serves, as plain dicts: no HTTP in here (see __main__.py).

The site is public, so everything goes through reads that know only an account's
current name and slug: `search`, `current_name`, `observations`, `ranklists` and
`top_of`. Never use `resolve`, `complete_names` or `HistoryRow.display_name`:
they give away what someone used to be called. user.db is never opened.
"""

import re

from graph_data import METRICS

DAY = 86400
MAX_TOP = 16            # as many lines as the chart can tell apart
MAX_QUERY = 100
SEARCH_LIMIT = 6        # per kind

# The two lists that predate "context = the entity's slug".
_LEGACY_LIST = {'swe': ('country', 'SWE'), 'chalmers': ('uni', 'chalmers.se')}

# A pasted Kattis link works as a search.
_LINK_RE = re.compile(r'open\.kattis\.com/(users|affiliations|countries)/([^/?#\s]+)')
_LINK_KIND = {'users': 'user', 'affiliations': 'uni', 'countries': 'country'}


class BadRequest(Exception):
    pass


class NotFound(Exception):
    pass


class Api:
    """Blocking: call it from a worker thread. `reader` is a KattisReader."""

    def __init__(self, reader):
        self.reader = reader

    def _kind(self, kind):
        if kind not in METRICS:
            raise BadRequest(f'kind must be one of: {", ".join(METRICS)}')
        return kind

    def _list_name(self, context):
        if context == 'global':
            return 'World'
        if context in _LEGACY_LIST:
            kind, slug = _LEGACY_LIST[context]
            return self.reader.current_name(kind, slug) or slug
        return (self.reader.current_name('country', context)
                or self.reader.current_name('uni', context) or context)

    def meta(self):
        """The ranklists there are, per kind, and how fresh the data is."""
        lists, latest = {}, None
        for kind in METRICS:
            found = self.reader.ranklists(kind)
            latest = max([t for t in (latest, *found.values()) if t is not None], default=None)
            named = [{'id': c, 'name': self._list_name(c)} for c in found]
            lists[kind] = sorted(named, key=lambda x: (x['id'] != 'global', x['name'].casefold()))
        return {'lists': lists, 'latest': latest}

    def search(self, text):
        text = text.strip()
        if len(text) > MAX_QUERY:
            raise BadRequest('search text is too long')
        link = _LINK_RE.search(text)
        if link:
            kind, slug = _LINK_KIND[link.group(1)], link.group(2)
            name = self.reader.current_name(kind, slug)
            return {'results': [self._entity(kind, slug, name)] if name else []}
        return {'results': [self._entity(kind, slug, name) for kind in METRICS
                            for slug, name in self.reader.search(kind, text, SEARCH_LIMIT)]}

    def top(self, kind, context, n):
        self._kind(kind)
        if not 1 <= n <= MAX_TOP:
            raise BadRequest(f'n must be 1 to {MAX_TOP}')
        if context not in self.reader.ranklists(kind):
            raise NotFound('no such ranklist')
        return {'results': [self._entity(kind, slug, self.reader.current_name(kind, slug) or slug)
                            for slug in self.reader.top_of(kind, context, n)]}

    def history(self, kind, slug):
        """All of one entity's history at one point per UTC day (the day's last
        observation), as columns over `days` (days since 1970), null where that
        day has no value. `rank` has one column per ranklist."""
        self._kind(kind)
        name = self.reader.current_name(kind, slug)
        if name is None:
            raise NotFound(f'no {kind} called {slug}')
        flat = [m.value for m in METRICS[kind] if m.value != 'rank']
        by_day, contexts = {}, set()
        for context, row in self.reader.observations(kind, slug):
            day = by_day.setdefault(row.timestamp // DAY, {})
            for m in flat:
                if getattr(row, m) is not None:
                    day[m] = getattr(row, m)
            if row.rank is not None:
                day['rank', context] = row.rank
                contexts.add(context)
        days = sorted(by_day)
        column = lambda key: [by_day[d].get(key) for d in days]
        return {**self._entity(kind, slug, name), 'days': days,
                **{m: column(m) for m in flat},
                'rank': {c: column(('rank', c)) for c in sorted(contexts)}}

    @staticmethod
    def _entity(kind, slug, name):
        return {'kind': kind, 'slug': slug, 'name': name}
