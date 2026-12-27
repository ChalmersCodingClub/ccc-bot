"""What a history graph shows: which metrics and ranklists each kind of entity
has, and the data behind one graph.

Shared by every frontend, so no Discord and no matplotlib in here. The bot
draws the result with plot.py.
"""

import enum
from datetime import datetime, timedelta

from db.kattis_reads import allowed_contexts


class Metric(enum.Enum):
    # The value is the HistoryRow attribute, and what frontends call it.
    SCORE = "score"
    RANK = "rank"
    NUM_USERS = "num_users"
    NUM_AFFILIATIONS = "num_affiliations"


class Scope(enum.Enum):
    # The value is history()'s `place`.
    GLOBAL = "global"
    SWE = "swe"
    CHALMERS = "chalmers"
    ALL = "all"


# What exists for each kind. A frontend offers these and nothing else: any
# other combination has no data.
METRICS = {
    "user": (Metric.SCORE, Metric.RANK),
    "uni": (Metric.SCORE, Metric.RANK, Metric.NUM_USERS),
    "country": (Metric.SCORE, Metric.RANK, Metric.NUM_USERS, Metric.NUM_AFFILIATIONS),
}
# Without ALL, which merges ranklists: see default_scope.
SCOPES = {kind: tuple(Scope(c) for c in allowed_contexts(kind)) for kind in METRICS}


def default_scope(kind, metric):
    # rank is a position within ONE ranklist and differs across contexts, so it
    # must never resolve to 'all' (which would merge/mix ranklists). Pick a
    # concrete default: chalmers for users (legacy, Chalmers-biased bot), global
    # otherwise. score/#users/#unis are context-invariant, so 'all' is fine.
    if metric is Metric.RANK:
        return Scope.CHALMERS if kind == "user" else Scope.GLOBAL
    return Scope.ALL


def collect(conn, kind, names, extra, top, scope, days, metric):
    """What to draw -> (asked, series, missing). `conn` is a KattisReader (or
    KattisDbConn). Blocking DB reads: never call it on an event loop.

    `names` is raw comma-separated input (split here because split_names needs
    the name index to keep commas that belong to a name); `extra` are
    (name, slug-or-None) identities already known, e.g. from /setname. The
    top `top` of the chosen ranklist are appended last. `series` is
    [(label, [(datetime, value), ...])], the shape plot.render takes.

    Each typed token becomes one slug per account it names (a name two
    accounts share gives two lines). `asked` and `missing` are display
    strings: the typed text for a token nothing matches, else the label."""
    slugs, unknown = [], []

    def want(found, text=None):
        if not found and text is not None and text not in unknown:
            unknown.append(text)
        for slug in found:
            if slug not in slugs:
                slugs.append(slug)

    for token in conn.split_names(kind, names):
        want(conn.resolve(kind, token), token)
    for name, slug in extra:
        want([slug] if slug else conn.resolve(kind, name), name)
    if top > 0:
        # Pull the top from the chosen scope so the entities actually have rows
        # in it; 'all' isn't a single ranklist, so fall back to the global list.
        top_ctx = "global" if scope is Scope.ALL else scope.value
        want(conn.get_top(kind, top_ctx, top) or [])
    if not slugs:
        return unknown, [], unknown

    mint = int((datetime.now() - timedelta(days=days)).timestamp())
    hist = conn.history(mint, kind, slugs, scope.value)
    label = conn.labels(kind, slugs)

    attr = metric.value
    series, missing = [], list(unknown)
    for slug, rows in hist:
        # Drop points where the metric is NULL (e.g. historical rows with no
        # num_users) so None never reaches the plot.
        pts = [(datetime.fromtimestamp(r.timestamp), getattr(r, attr))
               for r in rows if getattr(r, attr) is not None]
        if pts:
            series.append((label[slug], pts))
        else:
            missing.append(label[slug])
    return unknown + [label[s] for s in slugs], series, missing
