"""17TRACK Tracking API v2.4 adapter."""

import asyncio
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from .base import Outcome, Provider, ProviderError, TokenGetter, chunks
from .models import (
    DELIVERED,
    EXCEPTION,
    IN_TRANSIT,
    OUT_FOR_DELIVERY,
    PENDING,
    RETURNED,
    UNKNOWN,
    TrackingEvent,
    TrackingResult,
    as_list,
    clean,
    eta_time,
    get,
    iso_time,
    join_location,
)

BASE_URL = "https://api.17track.net/track/v2.4"
CARRIERS_URL = "https://res.17track.net/asset/carrier/info/apicarrier.all.json"

ALREADY_REGISTERED = -18019901
NOT_REGISTERED = -18019902
NO_CARRIER = -18019903
DAILY_LIMIT = -18019907
QUOTA_EXHAUSTED = -18019908
NO_INFO = -18019909
BAD_CARRIER = -18019910
AUTH_CODES = {-18010001, -18010002, -18010004, -18010005}

STATUS_MAP = {
    "NotFound": UNKNOWN,
    "InfoReceived": PENDING,
    "InTransit": IN_TRANSIT,
    "Expired": EXCEPTION,
    "AvailableForPickup": OUT_FOR_DELIVERY,
    "OutForDelivery": OUT_FOR_DELIVERY,
    "DeliveryFailure": EXCEPTION,
    "Delivered": DELIVERED,
    "Exception": EXCEPTION,
}
RETURN_SUBSTATUSES = {"Exception_Returning", "Exception_Returned"}

# Carrier codes for the direct-carrier names accepted by the command interface.
KNOWN_CARRIERS = {
    21051: "USPS",
    100001: "DHL Express",
    100002: "UPS",
    100003: "FedEx",
}


def normalize_status(status: str, sub_status: str = "") -> str:
    if sub_status in RETURN_SUBSTATUSES:
        return RETURNED
    return STATUS_MAP.get(status, UNKNOWN)


def _event(raw: Dict[str, Any]) -> TrackingEvent:
    when = iso_time(raw.get("time_utc")) or iso_time(raw.get("time_iso"))
    if not when:
        date = clean(get(raw, "time_raw", "date"))
        if date:
            when = iso_time(f"{date}T{clean(get(raw, 'time_raw', 'time')) or '00:00:00'}")
    location = clean(raw.get("location")) or join_location(
        get(raw, "address", "city"),
        get(raw, "address", "state"),
        get(raw, "address", "country"),
    )
    text = clean(get(raw, "description_translation", "description")) or clean(raw.get("description"))
    return TrackingEvent(when, location, text)


def parse_track_info(item: Dict[str, Any], number: Optional[str] = None) -> TrackingResult:
    number = number or clean(item.get("number"))
    code = item.get("carrier") if isinstance(item.get("carrier"), int) else None
    info = item.get("track_info") or {}
    providers = [p for p in as_list(get(info, "tracking", "providers")) if isinstance(p, dict)]

    carrier = ""
    for provider in providers:
        meta = provider.get("provider") or {}
        if not carrier or meta.get("key") == code:
            carrier = clean(meta.get("name")) or carrier
            if meta.get("key") == code:
                break
    carrier = carrier or KNOWN_CARRIERS.get(code or 0) or (f"17TRACK carrier {code}" if code else "Unknown")

    events: List[TrackingEvent] = []
    seen = set()
    raw_events = [e for p in providers for e in as_list(p.get("events"))]
    latest = info.get("latest_event")
    if isinstance(latest, dict):
        raw_events.insert(0, latest)
    for raw in raw_events:
        if not isinstance(raw, dict):
            continue
        event = _event(raw)
        key = (event.time, event.location, event.description)
        if key not in seen:
            seen.add(key)
            events.append(event)

    main = clean(get(info, "latest_status", "status"))
    sub = clean(get(info, "latest_status", "sub_status"))
    status = normalize_status(main, sub)
    if not info or (main == "NotFound" and sub != "NotFound_InvalidCode" and not events):
        status = PENDING
        description = "Waiting for tracking details from the carrier."
    elif sub == "NotFound_InvalidCode":
        description = "The carrier reports this tracking number as invalid."
    else:
        description = _event(latest).description if isinstance(latest, dict) else ""
    eta = eta_time(get(info, "time_metrics", "estimated_delivery_date", "to")) or eta_time(
        get(info, "time_metrics", "estimated_delivery_date", "from")
    )
    return TrackingResult(number, carrier, "17track", status, description, eta, events, code)


def has_details(item: Dict[str, Any]) -> bool:
    info = item.get("track_info")
    if not isinstance(info, dict) or not info:
        return False
    main = clean(get(info, "latest_status", "status"))
    sub = clean(get(info, "latest_status", "sub_status"))
    return bool(main) and (
        main != "NotFound" or sub == "NotFound_InvalidCode" or bool(info.get("latest_event"))
    )


class Track17Provider(Provider):
    name = "17track"
    label = "17TRACK"
    batch_size = 40
    min_interval = 0.4  # below the documented 3 requests per second
    retry_delays: Tuple[float, ...] = (2.0, 4.0, 6.0)

    def __init__(self, session, tokens: TokenGetter):
        super().__init__(session, tokens)
        self._registered: Set[Tuple[str, Optional[int]]] = set()
        self._carrier_list: Optional[Dict[str, int]] = None

    async def _call(self, endpoint: str, body: Any) -> Dict[str, Any]:
        creds = await self.credentials()
        status, data = await self.request(
            "POST",
            f"{BASE_URL}/{endpoint}",
            json=body,
            headers={"17token": creds["api_key"], "Content-Type": "application/json"},
        )
        data = self.check(status, data)
        if not isinstance(data, dict):
            raise self.error("17TRACK returned an unexpected response.")
        payload = data.get("data") if isinstance(data.get("data"), dict) else {}
        errors = as_list(payload.get("errors"))
        if errors:
            raise self._item_error(errors[0])
        code = data.get("code", 0)
        if code not in (0, None):
            raise self._item_error({"code": code, "message": data.get("message")})
        return payload

    def _item_error(self, error: Any) -> ProviderError:
        code = get(error, "code")
        message = clean(get(error, "message")) or f"17TRACK error {code}"
        if code in AUTH_CODES:
            return self.error("17TRACK rejected the configured API key.", "auth")
        if code in (QUOTA_EXHAUSTED, DAILY_LIMIT):
            return self.error(message, "quota")
        if code == NO_CARRIER:
            return self.error(
                "17TRACK could not detect the carrier. Try again with a carrier name.", "invalid"
            )
        if code == BAD_CARRIER:
            return self.error(message, "invalid")
        if code == NOT_REGISTERED:
            return self.error(message, "not_registered")
        if code == -18010003:
            return self.error(message, "unavailable")
        return self.error(message, "invalid")

    @staticmethod
    def _ref(number: str, carrier: Optional[int]) -> Dict[str, Any]:
        ref: Dict[str, Any] = {"number": number}
        if carrier:
            ref["carrier"] = int(carrier)
        return ref

    async def register(self, number: str, carrier: Optional[int] = None) -> Optional[int]:
        payload = await self._call("register", [self._ref(number, carrier)])
        for item in as_list(payload.get("accepted")):
            if isinstance(item, dict):
                code = item.get("carrier") if isinstance(item.get("carrier"), int) else carrier
                self._registered.add((number, carrier))
                self._registered.add((number, code))
                return code
        for item in as_list(payload.get("rejected")):
            error = get(item, "error", default={})
            if get(error, "code") == ALREADY_REGISTERED:
                code = get(item, "carrier") or carrier
                self._registered.add((number, carrier))
                self._registered.add((number, code))
                return code
            raise self._item_error(error)
        raise self.error("17TRACK did not accept that tracking number.")

    async def get_info(
        self, refs: Iterable[Tuple[str, Optional[int]]]
    ) -> Dict[str, Tuple[Optional[Dict[str, Any]], Optional[ProviderError]]]:
        """Read tracking details in batches of 40. ``(None, None)`` means not ready yet."""
        items = list(refs)
        out: Dict[str, Tuple[Optional[Dict[str, Any]], Optional[ProviderError]]] = {}
        for batch in chunks(items, self.batch_size):
            try:
                payload = await self._call("gettrackinfo", [self._ref(n, c) for n, c in batch])
            except ProviderError as exc:
                for n, _ in batch:
                    out[n] = (None, exc)
                continue
            lookup = {n.upper(): n for n, _ in batch}
            for item in as_list(payload.get("accepted")):
                key = lookup.get(clean(get(item, "number")).upper())
                if key is None:
                    continue
                previous = out.get(key, (None, None))[0]
                if previous is None or (not has_details(previous) and has_details(item)):
                    out[key] = (item, None)
            for item in as_list(payload.get("rejected")):
                key = lookup.get(clean(get(item, "number")).upper())
                if key is None or key in out:
                    continue
                error = get(item, "error", default={})
                out[key] = (None, None if get(error, "code") == NO_INFO else self._item_error(error))
            for n, _ in batch:
                out.setdefault(n, (None, None))
        return out

    async def track(self, number: str, carrier: Optional[int] = None) -> TrackingResult:
        await self.credentials()
        item: Optional[Dict[str, Any]] = None
        code = carrier
        if (number, carrier) in self._registered:
            item, error = (await self.get_info([(number, code)]))[number]
            if error is not None and error.kind == "not_registered":
                self._registered.discard((number, carrier))
                item = None
            elif error is not None:
                raise error
            elif item is not None and has_details(item):
                return parse_track_info(item, number)
            else:
                return self._pending(item, number, code)
        code = await self.register(number, carrier)
        for delay in (0.0,) + tuple(self.retry_delays):
            if delay:
                await asyncio.sleep(delay)
            item, error = (await self.get_info([(number, code)]))[number]
            if error is not None:
                if error.transient or error.kind == "not_registered":
                    break
                raise error
            if item is not None and has_details(item):
                return parse_track_info(item, number)
        return self._pending(item, number, code)

    @staticmethod
    def _pending(item: Optional[Dict[str, Any]], number: str, code: Optional[int]) -> TrackingResult:
        if item is not None:
            result = parse_track_info(item, number)
            if result.status == UNKNOWN and not result.events:
                result.status = PENDING
                result.description = "Waiting for tracking details from the carrier."
            return result
        return TrackingResult(
            number,
            KNOWN_CARRIERS.get(code or 0) or (f"17TRACK carrier {code}" if code else "Unknown"),
            "17track",
            PENDING,
            "Waiting for tracking details from the carrier.",
            carrier_code=code,
        )

    async def poll(self, refs: List[Tuple[str, Optional[int]]]) -> Dict[str, Outcome]:
        """Refresh already-registered numbers using ``gettrackinfo`` only."""
        results: Dict[str, Outcome] = {}
        codes = dict(refs)
        for number, (item, error) in (await self.get_info(refs)).items():
            if error is not None:
                results[number] = error
            elif item is not None:
                results[number] = parse_track_info(item, number)
            else:
                results[number] = self._pending(None, number, codes.get(number))
        return results

    async def quota(self) -> Dict[str, Any]:
        return await self._call("getquota", {})

    async def carrier_code(self, name: str) -> int:
        """Resolve a carrier name or numeric code to a 17TRACK carrier code."""
        text = name.strip()
        if text.isdigit():
            return int(text)
        wanted = _slug(text)
        for code, known in KNOWN_CARRIERS.items():
            if _slug(known) == wanted:
                return code
        if self._carrier_list is None:
            status, data = await self.request("GET", CARRIERS_URL)
            data = self.check(status, data)
            table: Dict[str, int] = {}
            for entry in as_list(data):
                key, label = get(entry, "key"), clean(get(entry, "_name"))
                if isinstance(key, int) and label:
                    table.setdefault(_slug(label), key)
            self._carrier_list = table
        if wanted in self._carrier_list:
            return self._carrier_list[wanted]
        matches = [k for k in self._carrier_list if wanted and k.startswith(wanted)]
        if len(matches) == 1:
            return self._carrier_list[matches[0]]
        raise self.error(
            f"Unknown carrier `{text}`. Use usps, ups, fedex, dhl, or a 17TRACK carrier name or code.",
            "invalid_carrier",
        )


def _slug(value: str) -> str:
    return "".join(ch for ch in value.lower() if ch.isalnum())
