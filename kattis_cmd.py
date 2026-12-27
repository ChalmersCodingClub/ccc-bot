"""The `/kattis` slash command group (user / uni / country) and its glue.

Thin Discord layer: `graph_data.collect` turns what was typed into series, and
the pure `plot.render` draws them. People type display names; everything past
`collect` is keyed by Kattis slug, and the legend shows each entity's current
name. All the metric-vs-type validation is structural — each
subcommand only offers the metrics valid for its type — so there is no runtime
combination check.

`setup(kattis_conn, user_conn)` wires the module-level DB handles and returns
the group for `client.tree.add_command(...)`.
"""

import asyncio
import io
from typing import Optional

import discord
from discord import app_commands
from discord.app_commands import Choice

import plot
from graph_data import METRICS, SCOPES, Metric, Scope, collect, default_scope
from plot import PlotRequest


# Set by setup() at startup.
kattis_conn = None
user_conn = None


# ---- option choices: only what graph_data says exists for the kind ----------
def _enum_choices(members):
    return [Choice(name=m.value, value=m.value) for m in members]


# /kattis country takes no scope at all: it has only the global ranklist.
METRIC_CHOICES = {kind: _enum_choices(ms) for kind, ms in METRICS.items()}
SCOPE_CHOICES = {kind: _enum_choices(ss) for kind, ss in SCOPES.items()}

_BASE_DESC = {
    "names": "Comma-separated names (or slugs); autocompletes against tracked names.",
    "days": "Only show the last N days (default: all history).",
    "metric": "What to plot (default: score).",
    "top": "Also include the top-N by score in the chosen scope (0 = none).",
    "log": "Use a logarithmic y-axis.",
}
_SCOPE_DESC = {"scope": "Which ranklist to read from (matters for rank; default depends on metric)."}
_USER_DESC = {**_BASE_DESC, **_SCOPE_DESC, "member": "A Discord member; uses their /setname."}
_UNI_DESC = {**_BASE_DESC, **_SCOPE_DESC}
_COUNTRY_DESC = _BASE_DESC

# Discord's caps on a message and on a Choice's name/value.
_MESSAGE_MAX = 2000
_CHOICE_MAX = 100

_DEFAULT_DAYS = 10 ** 5
_TOP_FALLBACK = 5  # used when nothing is specified


group = app_commands.Group(name="kattis", description="Plot Kattis ranklist history.")


def clip(text):
    """`text` cut to what Discord accepts as one message (longer is an error)."""
    return text if len(text) <= _MESSAGE_MAX else text[:_MESSAGE_MAX - 1] + "…"


def choices(values):
    """Autocomplete choices. A value over Discord's cap is left out, not cut:
    a cut name matches nobody once it is submitted."""
    return [Choice(name=v, value=v) for v in values if len(v) <= _CHOICE_MAX]


async def _names_autocomplete(interaction: discord.Interaction, current: str):
    # Complete only the last comma-separated token, preserving what's typed.
    kind = interaction.command.name  # 'user' | 'uni' | 'country'
    head, sep, last = current.rpartition(",")
    # Off the loop: autocomplete has the same 3s deadline as the command.
    matches = await asyncio.to_thread(
        kattis_conn.complete_names, kind, last.strip(), 25)
    typed = (head + sep + " ") if sep else ""
    return choices(typed + m for m in matches)


async def _fail_deferred(interaction, msg):
    # We deferred publicly ("thinking…"); delete that placeholder so the error
    # can go out ephemeral instead of as a public message.
    try:
        await interaction.delete_original_response()
    except discord.HTTPException:
        pass
    await interaction.followup.send(clip(msg), ephemeral=True)


async def _run(interaction, kind, names, days, metric, scope, top, log, member=None):
    # metric/scope arrive as raw choice values (str) or None when omitted.
    pmetric = Metric(metric or "score")

    # (name, slug-or-None) identities read before kattis.db is touched (a
    # member's or the caller's /setname). The typed `names` are split and
    # resolved later, in collect.
    extra = []
    # user_conn lookups are a tiny PK read (and that connection is same-thread
    # only), so they stay on the loop, before the defer, with ephemeral errors.
    if member is not None:
        rn = user_conn.get_identity(str(member.id))
        if rn is None:
            await interaction.response.send_message(
                f"{member.display_name} has no name set — they can use /setname.",
                ephemeral=True)
            return
        extra.append(rn)

    # Nothing specified: plot the caller (user subcommand) else top-5 global.
    used_top = top
    typed = any(tok.strip() for tok in names.split(","))
    if not typed and not extra and top == 0:
        if kind == "user":
            rn = user_conn.get_identity(str(interaction.user.id))
            if rn:
                extra.append(rn)
            else:
                used_top = _TOP_FALLBACK
        else:
            used_top = _TOP_FALLBACK

    pscope = Scope(scope) if scope else default_scope(kind, pmetric)

    # Defer BEFORE touching kattis.db: Discord drops the interaction if it isn't
    # acknowledged within 3s, and the reads below are not reliably that fast.
    await interaction.response.defer(thinking=True)
    try:
        requested, series, missing = await asyncio.to_thread(
            collect, kattis_conn, kind, names, extra, used_top, pscope, days, pmetric)
    except Exception as e:
        await _fail_deferred(interaction, f"Failed to read history: {e}")
        return

    if not requested:
        await _fail_deferred(
            interaction, "Nothing to plot — pass `names`, a `member`, or `top`.")
        return
    if not series:
        await _fail_deferred(
            interaction, "Nothing to show — no data for: " + ", ".join(requested))
        return

    req = PlotRequest(metric=pmetric, scope=pscope, days=days, log=log, entity_kind=kind)
    try:
        png = await asyncio.to_thread(plot.render, req, series)
    except Exception as e:
        # Already deferred (public "thinking…"); we MUST follow up or it hangs.
        await interaction.followup.send(clip(f"Failed to render the graph: {e}"))
        return
    content = clip("couldn't find: " + ", ".join(missing)) if missing else None
    await interaction.followup.send(
        content=content, file=discord.File(io.BytesIO(png), filename="graph.png"))


@group.command(name="user", description="Plot Kattis users' score/rank history.")
@app_commands.describe(**_USER_DESC)
@app_commands.choices(metric=METRIC_CHOICES["user"], scope=SCOPE_CHOICES["user"])
@app_commands.autocomplete(names=_names_autocomplete)
async def kattis_user(interaction: discord.Interaction,
                      names: str = "",
                      days: app_commands.Range[int, 1, None] = _DEFAULT_DAYS,
                      metric: Optional[str] = None,
                      scope: Optional[str] = None,
                      top: app_commands.Range[int, 0, 50] = 0,
                      member: Optional[discord.Member] = None,
                      log: bool = False):
    await _run(interaction, "user", names, days, metric, scope, top, log, member=member)


@group.command(name="uni", description="Plot affiliations' score/rank/#users history.")
@app_commands.describe(**_UNI_DESC)
@app_commands.choices(metric=METRIC_CHOICES["uni"], scope=SCOPE_CHOICES["uni"])
@app_commands.autocomplete(names=_names_autocomplete)
async def kattis_uni(interaction: discord.Interaction,
                     names: str = "",
                     days: app_commands.Range[int, 1, None] = _DEFAULT_DAYS,
                     metric: Optional[str] = None,
                     scope: Optional[str] = None,
                     top: app_commands.Range[int, 0, 50] = 0,
                     log: bool = False):
    await _run(interaction, "uni", names, days, metric, scope, top, log)


@group.command(name="country", description="Plot countries' score/rank/#users/#unis history.")
@app_commands.describe(**_COUNTRY_DESC)
@app_commands.choices(metric=METRIC_CHOICES["country"])
@app_commands.autocomplete(names=_names_autocomplete)
async def kattis_country(interaction: discord.Interaction,
                         names: str = "",
                         days: app_commands.Range[int, 1, None] = _DEFAULT_DAYS,
                         metric: Optional[str] = None,
                         top: app_commands.Range[int, 0, 50] = 0,
                         log: bool = False):
    # country has only a global ranklist, so there is no scope option.
    await _run(interaction, "country", names, days, metric, None, top, log)


def setup(k, u):
    """Wire the DB handles; returns the group for client.tree.add_command()."""
    global kattis_conn, user_conn
    kattis_conn, user_conn = k, u
    # Load the name indexes now so the first keystroke after a restart
    # doesn't wait on the DB.
    for kind in ("user", "uni", "country"):
        k.complete_names(kind, "", 1)
    return group
