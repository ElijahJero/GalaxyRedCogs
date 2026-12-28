"""Shared HTTP handling for tracking providers."""

import asyncio
import json
import logging
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple, Union

import aiohttp

from .models import TrackingResult, get

log = logging.getLogger("red.galaxy.packagetrack.providers")

MAX_RESPONSE_BYTES = 4_000_000
TOKEN_MARGIN = 60.0

TokenGetter = Callable[[str], Awaitable[Dict[str, str]]]
Outcome = Union[TrackingResult, "ProviderError"]


class ProviderError(Exception):
    """A lookup failure that is safe to show to users."""

    def __init__(self, provider: str, message: str, kind: str = "error",
                 retry_after: Optional[float] = None):
        super().__init__(message)
        self.provider = provider
        self.message = message
        self.kind = kind  # missing_key, auth, not_found, invalid, quota, rate_limit, unavailable, error
        self.retry_after = retry_after

    @property
    def transient(self) -> bool:
        return self.kind in ("rate_limit", "unavailable")


class MissingKeyError(ProviderError):
    def __init__(self, provider: str):
        super().__init__(provider, f"No API key is configured for {provider}.", "missing_key")


def parse_retry_after(header: Optional[str]) -> Optional[float]:
    if not header:
        return None
    try:
        value = float(header)
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


def chunks(items: List[Any], size: int):
    for start in range(0, len(items), size):
        yield items[start:start + size]


class Provider:
    name = ""
    label = ""
    token_keys: Tuple[str, ...] = ("api_key",)
    min_interval = 0.0
    batch_size = 1

    def __init__(self, session: aiohttp.ClientSession, tokens: TokenGetter):
        self.session = session
        self._tokens = tokens
        self._pace_lock = asyncio.Lock()
        self._next_request = 0.0
        self.backoff_until = 0.0
        self._backoff_count = 0

    async def credentials(self) -> Dict[str, str]:
        stored = await self._tokens(self.name) or {}
        creds = {key: str(stored.get(key) or "").strip() for key in self.token_keys}
        if not all(creds.values()):
            raise MissingKeyError(self.name)
        return creds

    async def configured(self) -> bool:
        try:
            await self.credentials()
        except MissingKeyError:
            return False
        return True

    def error(self, message: str, kind: str = "error", retry_after: Optional[float] = None) -> ProviderError:
        return ProviderError(self.name, message, kind, retry_after)

    def back_off(self, retry_after: Optional[float]) -> float:
        self._backoff_count += 1
        delay = retry_after or min(60.0 * (2 ** (self._backoff_count - 1)), 1800.0)
        delay = min(delay, 3600.0)
        self.backoff_until = max(self.backoff_until, time.monotonic() + delay)
        return delay

    @property
    def backoff_remaining(self) -> float:
        return max(0.0, self.backoff_until - time.monotonic())

    async def _pace(self) -> None:
        remaining = self.backoff_remaining
        if remaining > 0:
            raise self.error(f"{self.label} is rate limiting requests.", "rate_limit", remaining)
        async with self._pace_lock:
            wait = self._next_request - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            self._next_request = time.monotonic() + self.min_interval

    async def request(self, method: str, url: str, **kwargs: Any) -> Tuple[int, Any]:
        """Send a request and return ``(status, decoded JSON or None)``."""
        await self._pace()
        try:
            async with self.session.request(method, url, **kwargs) as resp:
                status = resp.status
                retry_after = parse_retry_after(resp.headers.get("Retry-After"))
                raw = await resp.read()
        except asyncio.TimeoutError:
            raise self.error(f"{self.label} timed out.", "unavailable")
        except aiohttp.ClientError:
            raise self.error(f"Could not reach {self.label}.", "unavailable")
        if status == 429:
            delay = self.back_off(retry_after)
            raise self.error(f"{self.label} is rate limiting requests.", "rate_limit", delay)
        if status >= 500:
            raise self.error(f"{self.label} is temporarily unavailable (HTTP {status}).", "unavailable")
        self._backoff_count = 0
        if len(raw) > MAX_RESPONSE_BYTES:
            raise self.error(f"{self.label} returned an oversized response.")
        try:
            data = json.loads(raw.decode("utf-8")) if raw else None
        except (ValueError, UnicodeDecodeError):
            data = None
        return status, data

    def check(self, status: int, data: Any) -> Any:
        if 200 <= status < 300:
            if data is None:
                raise self.error(f"{self.label} returned an unreadable response.")
            return data
        if status in (401, 403):
            raise self.error(f"{self.label} rejected the configured credentials (HTTP {status}).", "auth")
        if status == 404:
            raise self.error(f"{self.label} found no shipment for that number.", "not_found")
        if status in (400, 422):
            raise self.error(f"{self.label} rejected that tracking number.", "invalid")
        raise self.error(f"{self.label} returned HTTP {status}.")

    async def track(self, number: str) -> TrackingResult:
        raise NotImplementedError

    async def track_many(self, numbers: List[str]) -> Dict[str, Outcome]:
        results: Dict[str, Outcome] = {}
        for number in numbers:
            try:
                results[number] = await self.track(number)
            except ProviderError as exc:
                results[number] = exc
        return results


class OAuthProvider(Provider):
    token_keys = ("client_id", "client_secret")
    token_url = ""

    def __init__(self, session: aiohttp.ClientSession, tokens: TokenGetter):
        super().__init__(session, tokens)
        self._token = ""
        self._token_expires = 0.0
        self._token_owner: Tuple[str, str] = ("", "")
        self._token_lock = asyncio.Lock()

    def token_request(self, client_id: str, client_secret: str) -> Dict[str, Any]:
        raise NotImplementedError

    async def access_token(self) -> str:
        creds = await self.credentials()
        owner = (creds["client_id"], creds["client_secret"])
        async with self._token_lock:
            if self._token and owner == self._token_owner and time.monotonic() < self._token_expires:
                return self._token
            status, data = await self.request("POST", self.token_url, **self.token_request(*owner))
            if status in (400, 401, 403):
                raise self.error(f"{self.label} rejected the configured credentials (HTTP {status}).", "auth")
            data = self.check(status, data)
            token = get(data, "access_token")
            if not token:
                raise self.error(f"{self.label} did not return an access token.", "auth")
            try:
                lifetime = float(get(data, "expires_in", default=3600))
            except (TypeError, ValueError):
                lifetime = 3600.0
            margin = min(TOKEN_MARGIN, lifetime / 2)
            self._token = str(token)
            self._token_owner = owner
            self._token_expires = time.monotonic() + max(0.0, lifetime - margin)
            return self._token

    async def authed_request(self, method: str, url: str, headers: Optional[Dict[str, str]] = None,
                             **kwargs: Any) -> Any:
        status, data = 0, None
        for attempt in range(2):
            token = await self.access_token()
            merged = dict(headers or {})
            merged["Authorization"] = f"Bearer {token}"
            status, data = await self.request(method, url, headers=merged, **kwargs)
            if status != 401 or attempt:
                break
            self._token = ""
        return self.check(status, data)
