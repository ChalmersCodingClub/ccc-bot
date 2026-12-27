import asyncio
import traceback

import discord
from discord import app_commands
from discord.ext import commands

import db
import kattis_cmd
from db.kattis_db_conn import user_slug_from_input
from scraper import Scraper
from scraper.scraper import EntityGone

# First, because it creates or migrates kattis.db. It is only for /track-user;
# everything the bot shows goes through the read-only connection.
scraper = Scraper()
kattis_conn = db.KattisReader("db/kattis.db")
user_conn = db.UserDbConn("db/user.db")

TRACK_USER_MAX = 5
TRACK_USER_PER_SECONDS = 3600

# No prefix commands any more — message_content (a privileged intent) is no
# longer needed.
intents = discord.Intents.default()

# Slash-only bot: there are no prefix commands, so the prefix is a harmless
# sentinel (and message_content stays off).
# Replies echo what people typed, so none may ping (applies to followups too).
client = commands.Bot(command_prefix=commands.when_mentioned, help_command=None, intents=intents,
                      allowed_mentions=discord.AllowedMentions.none())

client.tree.add_command(kattis_cmd.setup(kattis_conn, user_conn))


@client.event
async def on_ready():
    if getattr(client, '_synced', False):
        return
    # Global sync (not per-guild copy) so the commands are available in DMs as
    # well as guilds. Global publishes can take up to ~1h to propagate the
    # first time.
    await client.tree.sync()
    client._synced = True
    print('synced slash commands globally', flush=True)


@client.tree.command(name="track-user", description="Start tracking a Kattis user by profile URL or slug.")
# Anyone can run this, each run fetches from Kattis outside the scraper's pacing,
# and each new user is one more daily job for good (see MAX_PACED_JOBS). Counted
# per Discord user.
@app_commands.checks.cooldown(TRACK_USER_MAX, TRACK_USER_PER_SECONDS)
@app_commands.describe(shortname="Profile URL (https://open.kattis.com/users/joshua-andersson) or just the slug (joshua-andersson)")
async def track_user(interaction: discord.Interaction, shortname: str):
    await interaction.response.defer(ephemeral=True)
    typed = shortname
    shortname = user_slug_from_input(typed)
    if shortname is None:
        # Refused before any request: see user_slug_from_input.
        await interaction.followup.send(
            f"`{typed[:100]}` isn't a Kattis user. Paste their profile URL "
            "(`https://open.kattis.com/users/joshua-andersson`) or just the "
            "slug at the end of it (`joshua-andersson`).",
            ephemeral=True,
        )
        return
    try:
        await asyncio.to_thread(scraper.scrape_user, shortname)
    except EntityGone:
        await interaction.followup.send(
            f"No Kattis user with slug `{shortname[:100]}`. Check the URL on their profile page.",
            ephemeral=True,
        )
        return
    except Exception as e:
        await interaction.followup.send(
            kattis_cmd.clip(f"Error checking `{shortname[:100]}`: {e}"),
            ephemeral=True)
        return
    # The scrape wrote through its own connection; without this, /setname and
    # autocomplete wouldn't know the account for up to NAMES_CACHE_SECONDS.
    await asyncio.to_thread(kattis_conn.forget_names, "user")
    await interaction.followup.send(
        f"Now tracking `{shortname}`. Their score will be scraped daily.",
        ephemeral=True,
    )


@track_user.error
async def track_user_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    if isinstance(error, app_commands.CommandOnCooldown):
        minutes = int(error.retry_after // 60) + 1
        await interaction.response.send_message(
            f"You can use `/track-user` {TRACK_USER_MAX} times an hour. "
            f"Try again in {minutes} min.", ephemeral=True)
        return
    # Having this handler turns off discord.py's own logging for the command.
    traceback.print_exception(error)


async def _setname_autocomplete(interaction: discord.Interaction, current: str):
    matches = await asyncio.to_thread(kattis_conn.complete_names, "user", current.strip(), 25)
    return kattis_cmd.choices(matches)


@client.tree.command(name="setname", description="Map your Discord account to your Kattis account.")
@app_commands.describe(name="Your Kattis display name (as it appears on the ranklist), or your slug.")
@app_commands.autocomplete(name=_setname_autocomplete)
async def setname(interaction: discord.Interaction, name: str):
    name = name.strip()
    # Stored as a slug when the name is exactly one known account, so it keeps
    # working after a rename and can't mean a namesake.
    slugs = await asyncio.to_thread(kattis_conn.resolve, "user", name)
    if len(slugs) > 1:
        label = kattis_conn.labels("user", slugs)
        options = "\n".join(f"`/setname {label[s]}`" for s in slugs[:10])
        await interaction.response.send_message(
            f"Several Kattis accounts are called `{name[:100]}`. Pick yours:\n{options}", ephemeral=True)
        return
    if not slugs:
        # Kept as a bare name: it is looked up again on every use, so it
        # starts working once that account shows up on a tracked ranklist.
        user_conn.set_realname(str(interaction.user.id), name)
        await interaction.response.send_message(
            f"Your name was set to `{name[:100]}`, but I haven't seen that name on any ranklist "
            "I track. Check the spelling, or add yourself with `/track-user` and set it again.",
            ephemeral=True)
        return
    slug = slugs[0]
    current = kattis_conn.labels("user", slugs)[slug]     # their name on Kattis today
    user_conn.set_realname(str(interaction.user.id), current, slug)
    await interaction.response.send_message(
        f"You are now `{current}` (Kattis account `{slug}`)!", ephemeral=True)


@client.tree.command(name="whoami", description="Show the Kattis account mapped to your Discord account.")
async def whoami(interaction: discord.Interaction):
    ident = user_conn.get_identity(str(interaction.user.id))
    if ident is None:
        await interaction.response.send_message(
            "I don't know! Set your name with `/setname`.", ephemeral=True)
    elif ident[1]:
        await interaction.response.send_message(
            f"You are `{ident[0]}` (Kattis account `{ident[1]}`)!", ephemeral=True)
    else:
        await interaction.response.send_message(f"You are `{ident[0][:100]}`!", ephemeral=True)


@client.tree.command(name="forgetme", description="Remove the Kattis account mapped to your Discord account.")
async def forgetme(interaction: discord.Interaction):
    user_conn.remove_realname(str(interaction.user.id))
    await interaction.response.send_message("You have been forgotten!", ephemeral=True)


def main():
    with open('token.txt', 'r') as f:
        token = f.read().strip()
    client.run(token)


if(__name__ == "__main__"):
    main()
