"""Carrier detection and provider selection."""

import logging
import re
import time
from typing import Dict, List, Optional, Tuple
from urllib.parse import quote

from .base import MissingKeyError, Outcome, Provider, ProviderError, TokenGetter
from .dhl import DHLProvider
from .fedex import FedExProvider
from .models import UNKNOWN, TrackingResult
from .track17 import Track17Provider
from .ups import UPSProvider
from .usps import USPSProvider

log = logging.getLogger("red.galaxy.packagetrack.routing")

DIRECT_CARRIERS = ("usps", "ups", "fedex", "dhl")
CARRIER_ALIASES = {
    "usps": "usps",
    "ups": "ups",
    "fedex": "fedex",
    "dhl": "dhl",
    "dhlexpress": "dhl",
}
CARRIER_CODES = {"usps": 21051, "ups": 100002, "fedex": 100003, "dhl": 100001}

_FORMATS = (
    ("ups", re.compile(r"1Z[0-9A-Z]{16}")),
    ("usps", re.compile(r"9[2-5]\d{18,20}")),
    ("fedex", re.compile(r"\d{12}|\d{15}")),
    ("dhl", re.compile(r"\d{10}|J?JD\d{10,}|GM\d{10,}")),
)
_VALID = re.compile(r"[A-Z0-9-]{5,50}")

_LINKS = {
    "usps": "https://tools.usps.com/go/TrackConfirmAction?tLabels={}",
    "ups": "https://www.ups.com/track?tracknum={}",
    "fedex": "https://www.fedex.com/fedextrack/?trknbr={}",
    "dhl": "https://www.dhl.com/global-en/home/tracking.html?tracking-id={}",
}

_IGNORED = re.compile(r"https?://\S+|<[@#:a-zA-Z0-9!&_]+>")
_TOKEN = re.compile(r"[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*")
_GROUPED = re.compile(r"(?<![\d])\d{4}(?: \d{4}){3,6}(?: \d{1,4})?(?![\d])")


def normalize_number(value: str) -> str:
    return re.sub(r"\s+", "", value or "").strip("`'\"").upper()


def is_valid_number(number: str) -> bool:
    return bool(_VALID.fullmatch(number)) and any(ch.isdigit() for ch in number)


def detect_carrier(number: str) -> Optional[str]:
    for carrier, pattern in _FORMATS:
        if pattern.fullmatch(number):
            return carrier
    return None


def extract_numbers(content: str, limit: int = 5) -> List[str]:
    """Find plausible tracking numbers in a chat message."""
    text = _IGNORED.sub(" ", content or "")
    found: List[str] = []

    def add(candidate: str) -> None:
        number = normalize_number(candidate)
        if number not in found:
            found.append(number)

    for match in _GROUPED.finditer(text):
        joined = normalize_number(match.group(0))
        if detect_carrier(joined):
            add(joined)
            text = text.replace(match.group(0), " ")
    for token in _TOKEN.findall(text):
        number = token.upper()
        digits = sum(ch.isdigit() for ch in number)
        if detect_carrier(number):
            # Bare 10-digit runs are often phone numbers, so only take them on their own.
            if number.isdigit() and len(number) == 10 and text.strip() != token:
                continue
            add(number)
        elif 10 <= len(number) <= 35 and digits >= 8 and digits * 2 >= len(number.replace("-", "")):
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}|(?:1-)?\d{3}-\d{3}-\d{4}", number):
                continue
            add(number)
    return found[:limit]


def carrier_link(carrier: str, number: str, provider: str = "") -> Optional[str]:
    lowered = (carrier or "").lower()
    key = provider if provider in _LINKS else None
    if key is None:
        for candidate in DIRECT_CARRIERS:
            if lowered == candidate or lowered.startswith(candidate + " "):
                key = candidate
                break
    if key is None:
        return None
    return _LINKS[key].format(quote(number, safe=""))


class TrackingRouter:
    def __init__(self, session, tokens: TokenGetter):
        self.aggregator = Track17Provider(session, tokens)
        self.direct: Dict[str, Provider] = {
            p.name: p
            for p in (cls(session, tokens) for cls in (USPSProvider, UPSProvider, FedExProvider, DHLProvider))
        }
        self.providers: Dict[str, Provider] = {"17track": self.aggregator, **self.direct}
        self._cache: Dict[Tuple[int, str], Tuple[float, TrackingResult, Optional[int]]] = {}

    def cache(self, result: TrackingResult, user_id: Optional[int] = None, scope: int = 0) -> None:
        key = (scope, result.tracking_number)
        previous = self._cache.get(key)
        owner = user_id if user_id is not None else (previous[2] if previous else None)
        self._cache[key] = (time.time(), result, owner)
        if len(self._cache) > 500:
            oldest = min(self._cache, key=lambda k: self._cache[k][0])
            self._cache.pop(oldest, None)

    def cached(self, number: str, scope: int = 0) -> Optional[TrackingResult]:
        entry = self._cache.get((scope, number))
        return entry[1] if entry else None

    def forget_user(self, user_id: int) -> None:
        for key in [k for k, (_, _, owner) in self._cache.items() if owner == user_id]:
            del self._cache[key]

    @staticmethod
    def direct_name(carrier: Optional[str]) -> Optional[str]:
        if not carrier:
            return None
        return CARRIER_ALIASES.get(re.sub(r"[^a-z]", "", carrier.lower()))

    async def lookup(
        self, number: str, carrier: Optional[str] = None, user_id: Optional[int] = None, scope: int = 0
    ) -> TrackingResult:
        explicit = self.direct_name(carrier)
        code: Optional[int] = None
        if carrier:
            if explicit:
                code = CARRIER_CODES[explicit]
            else:
                await self.aggregator.credentials()
                code = await self.aggregator.carrier_code(carrier)
        target = explicit if carrier else detect_carrier(number)

        direct_error: Optional[ProviderError] = None
        if target:
            provider = self.direct[target]
            if await provider.configured():
                try:
                    result = await provider.track(number)
                except ProviderError as exc:
                    direct_error = exc
                else:
                    if result.status != UNKNOWN or result.events:
                        self.cache(result, user_id, scope)
                        return result
                    direct_error = provider.error(
                        f"{provider.label} returned no tracking details.", "not_found"
                    )
                log.info("%s lookup failed (%s); falling back to 17TRACK", provider.label, direct_error.kind)

        if not await self.aggregator.configured():
            if direct_error is not None:
                raise direct_error
            if explicit:
                raise MissingKeyError(explicit)
            raise MissingKeyError("17track")
        result = await self.aggregator.track(number, code)
        self.cache(result, user_id, scope)
        return result

    async def refresh(self, watches: List[Tuple[str, str, Optional[int]]]) -> Dict[str, Outcome]:
        """Refresh watched packages given ``(number, provider, carrier_code)`` triples."""
        results: Dict[str, Outcome] = {}
        by_provider: Dict[str, List[Tuple[str, Optional[int]]]] = {}
        for number, provider, code in watches:
            by_provider.setdefault(provider, []).append((number, code))

        aggregator_ready = await self.aggregator.configured()
        queued = by_provider.pop("17track", [])
        if queued:
            if aggregator_ready:
                results.update(await self.aggregator.poll(queued))
            else:
                missing = MissingKeyError("17track")
                results.update({n: missing for n, _ in queued})

        for name, refs in by_provider.items():
            provider = self.direct.get(name)
            if provider is not None and await provider.configured():
                outcomes = await provider.track_many([n for n, _ in refs])
            else:
                missing = MissingKeyError(name or "17track")
                outcomes = {n: missing for n, _ in refs}
            for number, code in refs:
                outcome = outcomes[number]
                # Transient carrier failures wait for the next poll instead of spending 17TRACK quota.
                if isinstance(outcome, ProviderError) and not outcome.transient and aggregator_ready:
                    try:
                        outcome = await self.aggregator.track(number, code or CARRIER_CODES.get(name))
                    except ProviderError as exc:
                        outcome = exc
                results[number] = outcome
        return results
