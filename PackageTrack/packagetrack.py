import asyncio
import logging
import time
from contextlib import suppress
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import discord
from redbot.core import Config, commands
from redbot.core.bot import Red
from redbot.core.utils.chat_formatting import pagify
from redbot.core.utils.views import SetApiView

from .analytics import compute_stats
from .names import (
    MAX_NAME_LENGTH,
    clean_name,
    escape_name,
    extract_packages,
    name_of,
    package_ref,
    split_name_option,
)
from .providers import (
    MissingKeyError,
    ProviderError,
    TrackingResult,
    TrackingRouter,
    carrier_link,
    is_valid_number,
    normalize_number,
)
from .providers.models import (
    DELIVERED,
    EXCEPTION,
    IN_TRANSIT,
    OUT_FOR_DELIVERY,
    PENDING,
    RETURNED,
    STATUS_LABELS,
    UNKNOWN,
    parse_time,
)
from .watches import apply_result, new_record, snapshot_of

log = logging.getLogger("red.galaxy.packagetrack")

DEFAULT_POLL_INTERVAL = 45  # minutes
MIN_POLL_INTERVAL = 10
MAX_POLL_INTERVAL = 24 * 60
REQUEST_TIMEOUT = 20
POLL_TICK = 60
UPDATE_SPACING = 1.0

PROVIDER_LABELS = {"17track": "17TRACK", "usps": "USPS", "ups": "UPS", "fedex": "FedEx", "dhl": "DHL"}
PROVIDER_SIGNUP = {
    "17track": "https://api.17track.net/",
    "usps": "https://developers.usps.com/",
    "ups": "https://developer.ups.com/",
    "fedex": "https://developer.fedex.com/",
    "dhl": "https://developer.dhl.com/",
}
STATUS_COLORS = {
    PENDING: discord.Color.light_grey(),
    IN_TRANSIT: discord.Color.blue(),
    OUT_FOR_DELIVERY: discord.Color.gold(),
    DELIVERED: discord.Color.green(),
    EXCEPTION: discord.Color.red(),
    RETURNED: discord.Color.dark_orange(),
    UNKNOWN: discord.Color.dark_grey(),
}
NO_MENTIONS = discord.AllowedMentions.none()
PING_MESSAGES = {
    OUT_FOR_DELIVERY: "is out for delivery",
    DELIVERED: "was delivered",
    EXCEPTION: "has a delivery exception",
}
STATS_NAME_LENGTH = 24


def clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


def format_time(value: Optional[str], style: str = "f") -> str:
    if not value:
        return "Unknown"
    if len(value) == 10:
        return value
    stamp = parse_time(value)
    return f"<t:{int(stamp)}:{style}>" if stamp is not None else value


def format_duration(seconds: float) -> str:
    hours = int(seconds // 3600)
    days, hours = divmod(hours, 24)
    if days:
        return f"{days}d {hours}h"
    if hours:
        return f"{hours}h {int(seconds % 3600 // 60)}m"
    return f"{int(seconds // 60)}m"


class PackageTrack(commands.Cog):
    """
    Look up and watch parcels in Discord.

    Uses 17TRACK for most carriers and, when configured, the direct USPS, UPS, FedEx, and DHL APIs.
    """

    __author__ = "Elijah Jero"
    __version__ = "1.0.0"

    def format_help_for_context(self, ctx: commands.Context):
        helpcmd = super().format_help_for_context(ctx)
        return f"{helpcmd}\nCog Version: {self.__version__}\nAuthor: {self.__author__}"

    def __init__(self, bot: Red):
        self.bot = bot
        self.config = Config.get_conf(self, identifier=0x504B4754, force_registration=True)
        self.config.register_global(poll_interval=DEFAULT_POLL_INTERVAL)
        self.config.register_guild(tracking_channel=None, watches={})
        self.session: Optional[aiohttp.ClientSession] = None
        self.router: Optional[TrackingRouter] = None
        self._inflight = set()
        self._poller: Optional[asyncio.Task] = None

    async def cog_load(self):
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
            headers={"User-Agent": "PackageTrackCog/1.0 (+github redbot)"},
        )
        self.router = TrackingRouter(self.session, self.bot.get_shared_api_tokens)
        self._poller = asyncio.create_task(self._poll_loop())

    async def cog_unload(self):
        if self._poller is not None:
            self._poller.cancel()
            with suppress(asyncio.CancelledError):
                await self._poller
            self._poller = None
        if self.session is not None and not self.session.closed:
            await self.session.close()

    async def red_delete_data_for_user(self, *, requester, user_id: int):
        if self.router is not None:
            self.router.forget_user(user_id)
        for guild_id, data in (await self.config.all_guilds()).items():
            watches = data.get("watches") or {}
            if not any(w.get("owner_id") == user_id for w in watches.values()):
                continue
            async with self.config.guild_from_id(guild_id).watches() as stored:
                for number in [n for n, w in stored.items() if w.get("owner_id") == user_id]:
                    del stored[number]

    # ---------------- Helpers ----------------

    def build_embed(
        self, result: TrackingResult, events: int = 5, note: Optional[str] = None, name: Optional[str] = None
    ) -> discord.Embed:
        link = carrier_link(result.carrier, result.tracking_number, result.provider)
        if name:
            title = f"{escape_name(name)} · {result.tracking_number}"
        else:
            title = f"{result.carrier} · {result.tracking_number}"
        embed = discord.Embed(
            title=clip(title, 256),
            description=clip(discord.utils.escape_mentions(result.description or "No details yet."), 1000),
            color=STATUS_COLORS.get(result.status, discord.Color.dark_grey()),
            url=link,
        )
        embed.add_field(name="Carrier", value=clip(result.carrier or "Unknown", 100))
        embed.add_field(name="Status", value=STATUS_LABELS.get(result.status, "Unknown"))
        embed.add_field(name="ETA", value=format_time(result.eta, "D") if result.eta else "Not available")
        embed.add_field(
            name="Last location", value=clip(result.last_location or "Unknown", 200), inline=False
        )
        lines = []
        for event in result.events[:events]:
            when = format_time(event.time, "f") if event.time else ""
            where = f" — {clip(event.location, 60)}" if event.location else ""
            lines.append(f"{when} {clip(event.description or 'Update', 110)}{where}".strip())
        if lines:
            history = clip(discord.utils.escape_mentions("\n".join(lines)), 1024)
            embed.add_field(name="Recent events", value=history, inline=False)
        if link:
            embed.add_field(
                name="Tracking link", value=f"[Open on {clip(result.carrier, 40)}]({link})", inline=False
            )
        footer = f"via {PROVIDER_LABELS.get(result.provider, result.provider)}"
        embed.set_footer(text=f"{footer} · {note}" if note else footer)
        return embed

    async def _key_view(self, service: str) -> SetApiView:
        provider = self.router.providers[service]
        tokens = await self.bot.get_shared_api_tokens(service) or {}
        return SetApiView(
            default_service=service, default_keys={k: tokens.get(k, "") for k in provider.token_keys}
        )

    def _key_help(self, service: str, prefix: str) -> str:
        keys = " ".join(f"{k},<{k}>" for k in self.router.providers[service].token_keys)
        label = PROVIDER_LABELS[service]
        return (
            f"A bot owner can create a {label} key at <{PROVIDER_SIGNUP[service]}> and set it with the "
            f"button below or `{prefix}set api {service} {keys}`."
        )

    async def _send_error(
        self, target: Any, error: ProviderError, prefix: str = "[p]", number: Optional[str] = None
    ) -> None:
        if isinstance(error, MissingKeyError):
            service = error.provider if error.provider in PROVIDER_LABELS else "17track"
            text = (
                f"PackageTrack needs a {PROVIDER_LABELS[service]} API key. {self._key_help(service, prefix)}"
            )
            await target.send(text, view=await self._key_view(service))
            return
        lead = f"Could not track `{number}`: " if number else ""
        text = lead + error.message
        if error.kind == "rate_limit" and error.retry_after:
            text += f" Try again in about {max(1, round(error.retry_after / 60))} minute(s)."
        if error.kind == "auth" and error.provider in PROVIDER_LABELS:
            await target.send(
                f"{text} {self._key_help(error.provider, prefix)}",
                view=await self._key_view(error.provider),
                allowed_mentions=NO_MENTIONS,
            )
            return
        await target.send(clip(text, 1900), allowed_mentions=NO_MENTIONS)

    async def _number(self, ctx: commands.Context, raw: str) -> Optional[str]:
        number = normalize_number(raw)
        if not is_valid_number(number):
            await ctx.send("That doesn't look like a tracking number.")
            return None
        return number

    @staticmethod
    def _can_post(channel: Any, guild: discord.Guild) -> bool:
        if channel is None or not hasattr(channel, "send"):
            return False
        if guild.me is None or not hasattr(channel, "permissions_for"):
            return True
        perms = channel.permissions_for(guild.me)
        send = perms.send_messages_in_threads if isinstance(channel, discord.Thread) else perms.send_messages
        return bool(send and perms.embed_links)

    async def _tracking_channel(self, guild: discord.Guild) -> Optional[discord.TextChannel]:
        channel_id = await self.config.guild(guild).tracking_channel()
        if not channel_id:
            return None
        channel = guild.get_channel(channel_id)
        return channel if isinstance(channel, discord.TextChannel) else None

    async def _lookup(
        self, ctx: commands.Context, number: str, carrier: Optional[str]
    ) -> Optional[TrackingResult]:
        try:
            async with ctx.typing():
                return await self.router.lookup(number, carrier, user_id=ctx.author.id, scope=ctx.guild.id)
        except ProviderError as error:
            await self._send_error(ctx, error, ctx.clean_prefix, number)
            return None

    async def _remember_watch(
        self,
        guild: discord.Guild,
        result: TrackingResult,
        owner_id: int,
        channel_id: int,
        name: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Save a new watch. Returns the existing record if one is already active."""
        async with self.config.guild(guild).watches() as watches:
            existing = watches.get(result.tracking_number)
            if existing and existing.get("active"):
                return dict(existing)
            watches[result.tracking_number] = new_record(result, owner_id, channel_id, name=name)
        return None

    async def _set_message(
        self, guild: discord.Guild, number: str, message: Optional[discord.Message]
    ) -> None:
        if message is None:
            return
        async with self.config.guild(guild).watches() as watches:
            if number in watches:
                watches[number]["message_id"] = message.id

    @staticmethod
    def _watch_note(result: TrackingResult, channel: Any, prefix: str = "[p]", named: bool = False) -> str:
        if result.status == DELIVERED:
            return "Already delivered, so it won't be polled"
        note = f"Watching · updates go to #{channel.name}"
        if named:
            return note
        return f"{note} · Name it with {prefix}track name {result.tracking_number} <name>"

    @staticmethod
    def _already_watched(number: str, name: Optional[str], prefix: str) -> str:
        text = f"`{number}` is already being watched."
        if name:
            text += f" To change its name, use `{prefix}track name {number} <name>`."
        return text

    async def _carrier_and_name(
        self, ctx: commands.Context, number: str, text: Optional[str]
    ) -> Tuple[bool, Optional[str], Optional[str]]:
        """Split the optional ``--name`` part off the carrier. The first value is False on bad input."""
        carrier, raw = split_name_option(text)
        if raw is None:
            return True, carrier, None
        name = clean_name(raw)
        if name is None:
            await ctx.send(
                f"Add a name after `--name`, such as `{ctx.clean_prefix}track watch {number} --name Headphones`."
            )
            return False, None, None
        return True, carrier, name

    async def _is_admin(self, member: discord.Member) -> bool:
        return await self.bot.is_admin(member) or member.guild_permissions.manage_guild

    async def _prefix(self, guild: discord.Guild) -> str:
        prefixes = await self.bot.get_valid_prefixes(guild)
        return prefixes[0] if prefixes else "[p]"

    # ---------------- Tracking channel setup ----------------

    @commands.group(name="trackchannel", invoke_without_command=True)
    @commands.guild_only()
    @commands.admin_or_permissions(manage_guild=True)
    async def trackchannel(self, ctx: commands.Context):
        """Show the channel where pasted tracking numbers are watched."""
        channel = await self._tracking_channel(ctx.guild)
        if channel is None:
            await ctx.send(f"No tracking channel is set. Use `{ctx.clean_prefix}trackchannel set #channel`.")
            return
        await ctx.send(f"The tracking channel is {channel.mention}.")

    @trackchannel.command(name="set")
    @commands.bot_has_permissions(embed_links=True)
    async def trackchannel_set(self, ctx: commands.Context, channel: Optional[discord.TextChannel] = None):
        """Watch tracking numbers pasted in a channel. Defaults to the current channel."""
        channel = channel or ctx.channel
        if not isinstance(channel, discord.TextChannel):
            await ctx.send("Choose a text channel.")
            return
        if not self._can_post(channel, ctx.guild):
            await ctx.send(f"I need permission to send messages and embeds in {channel.mention}.")
            return
        await self.config.guild(ctx.guild).tracking_channel.set(channel.id)
        await ctx.send(
            f"Tracking numbers pasted in {channel.mention} will now be looked up and watched. "
            "To name one, paste it on its own line as `<tracking number> - <name>`."
        )

    @trackchannel.command(name="clear")
    async def trackchannel_clear(self, ctx: commands.Context):
        """Stop watching for tracking numbers pasted in the tracking channel."""
        await self.config.guild(ctx.guild).tracking_channel.set(None)
        await ctx.send("Tracking channel cleared. Existing watches keep posting where they were started.")

    # ---------------- User commands ----------------

    @commands.group(name="track", invoke_without_command=True)
    @commands.guild_only()
    @commands.bot_has_permissions(embed_links=True)
    async def track(
        self, ctx: commands.Context, number: Optional[str] = None, *, carrier: Optional[str] = None
    ):
        """
        Look up a tracking number.

        Pass a carrier such as `ups` or `fedex` to skip automatic detection.
        Lookups in the tracking channel are watched automatically.
        Add `--name <name>` after the number or carrier to label the package.
        """
        if not number:
            await ctx.send_help(ctx.command)
            return
        number = await self._number(ctx, number)
        if number is None:
            return
        ok, carrier, name = await self._carrier_and_name(ctx, number, carrier)
        if not ok:
            return
        if ctx.channel.id == await self.config.guild(ctx.guild).tracking_channel():
            await self._watch(ctx, number, carrier, name)
            return
        result = await self._lookup(ctx, number, carrier)
        if result is not None:
            note = None
            if name:
                note = f"Use {ctx.clean_prefix}track watch {number} --name <name> to save a name"
            else:
                name = name_of((await self.config.guild(ctx.guild).watches()).get(number))
            await ctx.send(embed=self.build_embed(result, note=note, name=name), allowed_mentions=NO_MENTIONS)

    async def _watch(
        self, ctx: commands.Context, number: str, carrier: Optional[str], name: Optional[str] = None
    ) -> None:
        watches = await self.config.guild(ctx.guild).watches()
        existing = watches.get(number)
        if existing and existing.get("active"):
            await ctx.send(
                self._already_watched(number, name, ctx.clean_prefix),
                embed=self.build_embed(snapshot_of(existing), name=name_of(existing)),
                allowed_mentions=NO_MENTIONS,
            )
            return
        channel = await self._tracking_channel(ctx.guild) or ctx.channel
        key = (ctx.guild.id, number)
        if key in self._inflight:
            await ctx.send(f"`{number}` is being looked up right now.")
            return
        self._inflight.add(key)
        try:
            result = await self._lookup(ctx, number, carrier)
            if result is None:
                return
            if await self._remember_watch(ctx.guild, result, ctx.author.id, channel.id, name):
                await ctx.send(self._already_watched(number, name, ctx.clean_prefix))
                return
            note = self._watch_note(result, channel, ctx.clean_prefix, named=bool(name))
            message = await ctx.send(embed=self.build_embed(result, note=note, name=name))
            await self._set_message(ctx.guild, number, message)
        finally:
            self._inflight.discard(key)

    @track.command(name="watch")
    async def track_watch(self, ctx: commands.Context, number: str, *, carrier: Optional[str] = None):
        """Watch a package and post its updates, optionally with `--name <name>`.

        Updates are posted in the tracking channel. Add `--name <name>` at the end to label it, for example:
        `[p]track watch 1Z999AA10123456784 --name Headphones`
        `[p]track watch 1Z999AA10123456784 ups --name Headphones`
        """
        number = await self._number(ctx, number)
        if number is None:
            return
        ok, carrier, name = await self._carrier_and_name(ctx, number, carrier)
        if ok:
            await self._watch(ctx, number, carrier, name)

    @track.command(name="name", aliases=["rename", "title", "label"])
    async def track_name(self, ctx: commands.Context, number: str, *, name: Optional[str] = None):
        """Set, change, or clear the name of a watched package.

        Leave out the name to clear it. The person who added the package or an admin can do this.
        """
        number = normalize_number(number)
        cleaned = clean_name(name)
        if name is not None and cleaned is None:
            await ctx.send(f"Choose a name with some text, up to {MAX_NAME_LENGTH} characters.")
            return
        is_admin = await self._is_admin(ctx.author)
        async with self.config.guild(ctx.guild).watches() as watches:
            record = watches.get(number)
            if record is None:
                reply = f"`{number}` isn't being watched here."
            elif record.get("owner_id") != ctx.author.id and not is_admin:
                reply = "Only the person who added that package or an admin can name it."
            elif cleaned is None and name_of(record) is None:
                reply = (
                    f"`{number}` has no name. Set one with `{ctx.clean_prefix}track name {number} <name>`."
                )
            elif cleaned is None:
                record["name"] = None
                reply = f"Cleared the name of `{number}`."
            else:
                record["name"] = cleaned
                reply = f"Named `{number}` **{escape_name(cleaned)}**."
        await ctx.send(reply, allowed_mentions=NO_MENTIONS)

    @track.command(name="unwatch")
    async def track_unwatch(self, ctx: commands.Context, number: str):
        """Stop watching a package and remove its record."""
        number = normalize_number(number)
        is_admin = await self._is_admin(ctx.author)
        async with self.config.guild(ctx.guild).watches() as watches:
            record = watches.get(number)
            if record is None:
                reply = f"`{number}` isn't being watched here."
            elif record.get("owner_id") != ctx.author.id and not is_admin:
                reply = "Only the person who added that package or an admin can remove it."
            else:
                del watches[number]
                reply = f"Stopped watching {package_ref(number, name_of(record))}."
        await ctx.send(reply, allowed_mentions=NO_MENTIONS)

    @track.command(name="list")
    async def track_list(self, ctx: commands.Context):
        """List active package watches in this server."""
        watches = await self.config.guild(ctx.guild).watches()
        active = [(n, w) for n, w in watches.items() if w.get("active")]
        if not active:
            await ctx.send("No packages are being watched in this server.")
            return
        active.sort(key=lambda item: item[1].get("updated_at") or 0, reverse=True)
        lines = []
        for number, record in active:
            status = STATUS_LABELS.get(record.get("last_status"), "Unknown")
            lines.append(
                f"{package_ref(number, name_of(record))} · {record.get('carrier') or 'Unknown'} · **{status}** · <@{record['owner_id']}>"
            )
        pages = list(pagify("\n".join(lines), page_length=3800))
        for index, page in enumerate(pages):
            title = f"Watched packages ({len(active)})" if index == 0 else "Watched packages"
            await ctx.send(
                embed=discord.Embed(title=title, description=page, color=await ctx.embed_color()),
                allowed_mentions=NO_MENTIONS,
            )

    @track.command(name="info")
    async def track_info(self, ctx: commands.Context, number: str):
        """Show the latest stored status and recent events for a package."""
        number = normalize_number(number)
        record = (await self.config.guild(ctx.guild).watches()).get(number)
        if record:
            result = snapshot_of(record)
            note = "Watching" if record.get("active") else "No longer watched"
        else:
            result = self.router.cached(number, ctx.guild.id)
            note = "Stored lookup"
        if result is None:
            await ctx.send(
                f"No stored status for `{number}`. Look it up with `{ctx.clean_prefix}track {number}`.",
                allowed_mentions=NO_MENTIONS,
            )
            return
        await ctx.send(embed=self.build_embed(result, note=note, name=name_of(record)))

    @track.command(name="stats")
    async def track_stats(self, ctx: commands.Context):
        """Show package statistics for this server."""
        watches = await self.config.guild(ctx.guild).watches()
        if not watches:
            await ctx.send("There is no package history in this server yet.")
            return
        stats = compute_stats(watches)
        embed = discord.Embed(
            title="Package statistics",
            color=await ctx.embed_color(),
            description=f"{stats['total']} tracked · {stats['active']} active",
        )
        embed.add_field(
            name="By status",
            value="\n".join(f"{STATUS_LABELS.get(s, s)}: {n}" for s, n in stats["by_status"]) or "None",
        )
        embed.add_field(
            name="By carrier",
            value=clip("\n".join(f"{clip(c, 40)}: {n}" for c, n in stats["by_carrier"][:10]), 1024) or "None",
        )
        average = stats["average_delivery"]
        embed.add_field(
            name="Average time to delivery",
            inline=False,
            value=(
                f"{format_duration(average)} ({stats['delivered_samples']} delivered)"
                if average is not None
                else "No delivered packages yet"
            ),
        )

        def listing(items: List[Dict[str, Any]], render) -> str:
            if not items:
                return "None"
            text = "\n".join(render(item) for item in items[:5])
            if len(items) > 5:
                text += f"\n…and {len(items) - 5} more"
            return clip(discord.utils.escape_mentions(text), 1024)

        embed.add_field(
            name=f"No new scan in 3+ days ({len(stats['stale'])})",
            inline=False,
            value=listing(
                stats["stale"],
                lambda i: f"{package_ref(i['number'], i.get('name'), STATS_NAME_LENGTH)} · last scan <t:{int(i['last_event_at'])}:R>",
            ),
        )
        embed.add_field(
            name=f"Recent exceptions ({len(stats['exceptions'])})",
            inline=False,
            value=listing(
                stats["exceptions"],
                lambda i: (
                    f"{package_ref(i['number'], i.get('name'), STATS_NAME_LENGTH)} · <t:{int(i['at'])}:R> · "
                    f"{clip(i['text'] or 'Exception', 60 if i.get('name') else 80)}"
                ),
            ),
        )
        await ctx.send(embed=embed)

    # ---------------- Owner setup ----------------

    @commands.group(name="trackset", invoke_without_command=True)
    @commands.is_owner()
    async def trackset(self, ctx: commands.Context):
        """Configure PackageTrack for the whole bot."""
        await ctx.send_help(ctx.command)

    @trackset.command(name="apikey")
    async def trackset_apikey(self, ctx: commands.Context, provider: str = "17track"):
        """Set an API key for 17track, usps, ups, fedex, or dhl."""
        service = TrackingRouter.direct_name(provider) or provider.lower()
        if service not in PROVIDER_LABELS:
            await ctx.send(f"Choose one of: {', '.join(PROVIDER_LABELS)}.")
            return
        await ctx.send(self._key_help(service, ctx.clean_prefix), view=await self._key_view(service))

    @trackset.command(name="status")
    async def trackset_status(self, ctx: commands.Context):
        """Show configured providers, the poll interval, and 17TRACK quota."""
        lines = []
        for name, provider in self.router.providers.items():
            state = "configured" if await provider.configured() else "not set"
            if provider.backoff_remaining:
                state += f" (rate limited, {int(provider.backoff_remaining)}s left)"
            lines.append(f"**{provider.label}**: {state}")
        lines.append(f"**Poll interval**: {await self._poll_interval()} minutes")
        if await self.router.aggregator.configured():
            try:
                quota = await self.router.aggregator.quota()
            except ProviderError as error:
                lines.append(f"**17TRACK quota**: unavailable ({error.message})")
            else:
                remain = quota.get("quota_remain", "unknown")
                total = quota.get("quota_total", "unknown")
                lines.append(f"**17TRACK quota**: {remain} of {total} remaining")
        embed = discord.Embed(
            title="PackageTrack status", description="\n".join(lines), color=await ctx.embed_color()
        )
        await ctx.send(embed=embed)

    @trackset.command(name="interval")
    async def trackset_interval(self, ctx: commands.Context, minutes: int):
        """Set how often watched packages are checked, in minutes."""
        if not MIN_POLL_INTERVAL <= minutes <= MAX_POLL_INTERVAL:
            await ctx.send(f"Choose an interval between {MIN_POLL_INTERVAL} and {MAX_POLL_INTERVAL} minutes.")
            return
        await self.config.poll_interval.set(minutes)
        await ctx.send(f"Watched packages will be checked every {minutes} minutes.")

    async def _poll_interval(self) -> int:
        try:
            value = int(await self.config.poll_interval())
        except (TypeError, ValueError):
            return DEFAULT_POLL_INTERVAL
        return value if value > 0 else DEFAULT_POLL_INTERVAL

    # ---------------- Poller ----------------

    async def _poll_loop(self):
        await self.bot.wait_until_red_ready()
        while True:
            try:
                await self._poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("PackageTrack poll failed")
            await asyncio.sleep(POLL_TICK)

    async def _poll_once(self) -> None:
        interval = await self._poll_interval() * 60
        now = time.time()
        due: Dict[str, List[Tuple[int, float]]] = {}
        requests: Dict[str, Tuple[str, str, Optional[int]]] = {}
        active: List[Tuple[int, str, Dict[str, Any]]] = []
        for guild_id, data in (await self.config.all_guilds()).items():
            watches = data.get("watches") or {}
            if not watches:
                continue
            guild = self.bot.get_guild(guild_id)
            if guild is None or await self.bot.cog_disabled_in_guild(self, guild):
                continue
            active.extend((guild_id, n, r) for n, r in watches.items() if r.get("active"))
        oldest = min((r.get("checked_at") or 0 for _, _, r in active), default=now)
        if now - oldest < interval:
            return
        # Refresh every active watch together so lookups share the same batches.
        for guild_id, number, record in active:
            due.setdefault(number, []).append((guild_id, record.get("created_at")))
            requests.setdefault(
                number, (number, record.get("provider") or "17track", record.get("carrier_code"))
            )
        if not requests:
            return
        outcomes = await self.router.refresh(list(requests.values()))

        for number, owners in due.items():
            outcome = outcomes.get(number)
            for guild_id, created_at in owners:
                update = await self._store_outcome(guild_id, number, created_at, outcome)
                if update is not None:
                    await self._post_update(guild_id, *update)
                    await asyncio.sleep(UPDATE_SPACING)

    async def _store_outcome(
        self, guild_id: int, number: str, created_at: float, outcome: Any
    ) -> Optional[Tuple[Dict[str, Any], TrackingResult, str]]:
        async with self.config.guild_from_id(guild_id).watches() as watches:
            record = watches.get(number)
            if not record or not record.get("active") or record.get("created_at") != created_at:
                return None
            if not isinstance(outcome, TrackingResult):
                record["checked_at"] = time.time()
                if isinstance(outcome, ProviderError):
                    log.debug("Poll for %s failed: %s", number, outcome.message)
                return None
            previous = record.get("last_status")
            if not apply_result(record, outcome):
                return None
            return dict(record), outcome, previous

    async def _post_update(
        self, guild_id: int, record: Dict[str, Any], result: TrackingResult, previous: str
    ) -> None:
        guild = self.bot.get_guild(guild_id)
        if guild is None:
            return
        channel = guild.get_channel_or_thread(record.get("channel_id") or 0)
        if not self._can_post(channel, guild):
            channel = await self._tracking_channel(guild)
            if not self._can_post(channel, guild):
                log.warning("No channel available for PackageTrack updates in guild %s", guild_id)
                return
        name = name_of(record)
        number = result.tracking_number
        content = f"Update for {package_ref(number, name)}" if name else None
        mentions = NO_MENTIONS
        if result.status in PING_MESSAGES and result.status != previous:
            owner = discord.Object(id=record["owner_id"])
            subject = f"your package **{escape_name(name)}**" if name else "your package"
            content = f"<@{owner.id}> {subject} {PING_MESSAGES[result.status]} (`{number}`)."
            mentions = discord.AllowedMentions(users=[owner], roles=False, everyone=False, replied_user=False)
        try:
            embed = self.build_embed(result, name=name)
            message = await channel.send(content, embed=embed, allowed_mentions=mentions)
        except discord.HTTPException as error:
            log.warning("Could not post PackageTrack update: %s", error)
            return
        await self._set_message(guild, result.tracking_number, message)

    # ---------------- Listeners ----------------

    @commands.Cog.listener("on_message_without_command")
    async def tracking_channel_listener(self, message: discord.Message):
        if message.author.bot or message.guild is None or not message.content:
            return
        guild_conf = self.config.guild(message.guild)
        if message.channel.id != await guild_conf.tracking_channel():
            return
        if await self.bot.cog_disabled_in_guild(self, message.guild):
            return
        packages = extract_packages(message.content)
        if not packages or not self._can_post(message.channel, message.guild):
            return
        for number, name in packages:
            if not await self._watch_from_message(message, number, name):
                break

    async def _watch_from_message(
        self, message: discord.Message, number: str, name: Optional[str] = None
    ) -> bool:
        """Handle one pasted number. Returns False when later numbers should be skipped."""
        guild = message.guild
        existing = (await self.config.guild(guild).watches()).get(number)
        if existing and existing.get("active"):
            await self._reply(
                message,
                self._already_watched(number, name, await self._prefix(guild)),
                embed=self.build_embed(snapshot_of(existing), name=name_of(existing)),
            )
            return True
        key = (guild.id, number)
        if key in self._inflight:
            return True
        self._inflight.add(key)
        try:
            try:
                async with message.channel.typing():
                    result = await self.router.lookup(number, user_id=message.author.id, scope=guild.id)
            except ProviderError as error:
                prefix = await self._prefix(guild)
                await self._send_error(message.channel, error, prefix, number)
                return error.kind not in ("missing_key", "auth", "quota", "rate_limit", "unavailable")
            if await self._remember_watch(guild, result, message.author.id, message.channel.id, name):
                return True
            note = self._watch_note(result, message.channel, await self._prefix(guild), named=bool(name))
            sent = await self._reply(message, embed=self.build_embed(result, note=note, name=name))
            await self._set_message(guild, number, sent)
            return True
        finally:
            self._inflight.discard(key)

    @staticmethod
    async def _reply(
        message: discord.Message, content: Optional[str] = None, **kwargs: Any
    ) -> Optional[discord.Message]:
        with suppress(discord.HTTPException):
            return await message.reply(content, mention_author=False, allowed_mentions=NO_MENTIONS, **kwargs)
        with suppress(discord.HTTPException):
            return await message.channel.send(content, allowed_mentions=NO_MENTIONS, **kwargs)
        return None

    @commands.Cog.listener()
    async def on_guild_channel_delete(self, channel: discord.abc.GuildChannel):
        guild_conf = self.config.guild(channel.guild)
        if channel.id == await guild_conf.tracking_channel():
            await guild_conf.tracking_channel.set(None)
