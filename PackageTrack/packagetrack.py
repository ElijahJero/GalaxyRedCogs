import asyncio
import logging

import aiohttp
from redbot.core import Config, commands
from redbot.core.bot import Red

log = logging.getLogger("red.galaxy.packagetrack")

DEFAULT_POLL_INTERVAL = 45  # minutes
REQUEST_TIMEOUT = 20


class PackageTrack(commands.Cog):
    """Look up and watch parcels in Discord."""

    __author__ = "Elijah Jero"
    __version__ = "1.0.0"

    def __init__(self, bot: Red):
        self.bot = bot
        self.config = Config.get_conf(self, identifier=0x504B4754, force_registration=True)
        self.config.register_global(poll_interval=DEFAULT_POLL_INTERVAL)
        self.config.register_guild(tracking_channel=None, watches={})
        self.session: aiohttp.ClientSession = None  # type: ignore[assignment]

    async def cog_load(self):
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
            headers={"User-Agent": "PackageTrackCog/1.0 (+github redbot)"},
        )

    async def cog_unload(self):
        if self.session is not None and not self.session.closed:
            await self.session.close()
