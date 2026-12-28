"""Normalized tracking result shared by every provider."""

import hashlib
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional

PENDING = "pending"
IN_TRANSIT = "in_transit"
OUT_FOR_DELIVERY = "out_for_delivery"
DELIVERED = "delivered"
EXCEPTION = "exception"
RETURNED = "returned"
UNKNOWN = "unknown"

STATUSES = (PENDING, IN_TRANSIT, OUT_FOR_DELIVERY, DELIVERED, EXCEPTION, RETURNED, UNKNOWN)

STATUS_LABELS = {
    PENDING: "Pending",
    IN_TRANSIT: "In transit",
    OUT_FOR_DELIVERY: "Out for delivery",
    DELIVERED: "Delivered",
    EXCEPTION: "Exception",
    RETURNED: "Returned",
    UNKNOWN: "Unknown",
}

_FRACTION = re.compile(r"(\.\d{1,9})")
_OFFSET = re.compile(r"([+-]\d{2})(\d{2})$")


def clean(value: Any) -> str:
    """Return a trimmed string, treating None and non-scalars as empty."""
    if value is None or isinstance(value, (dict, list, tuple)):
        return ""
    return " ".join(str(value).split())


def join_location(*parts: Any) -> str:
    """Join location fragments, dropping blanks and repeats."""
    seen: List[str] = []
    for part in parts:
        text = clean(part)
        if text and text.lower() not in (s.lower() for s in seen):
            seen.append(text)
    return ", ".join(seen)


def parse_time(value: Optional[str]) -> Optional[float]:
    """Convert an ISO-8601 timestamp to unix seconds. Naive times are read as UTC."""
    if not value:
        return None
    text = str(value).strip().replace(" ", "T", 1)
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    text = _OFFSET.sub(r"\1:\2", text)
    text = _FRACTION.sub(lambda m: (m.group(1) + "00000")[:7], text, count=1)
    try:
        parsed = datetime.fromisoformat(text)
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def iso_time(value: Any) -> Optional[str]:
    """Normalize a provider timestamp to an ISO-8601 UTC string."""
    text = clean(value)
    if not text:
        return None
    stamp = parse_time(text)
    if stamp is None:
        return None
    return datetime.fromtimestamp(stamp, tz=timezone.utc).isoformat()


def eta_time(value: Any) -> Optional[str]:
    """Normalize an ETA, keeping the carrier's calendar date for date-only values."""
    text = clean(value)
    if re.fullmatch(r"\d{8}", text):
        text = f"{text[:4]}-{text[4:6]}-{text[6:]}"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return text if parse_time(text) is not None else None
    return iso_time(text)


def compact_time(date: Any, time_of_day: Any = None) -> Optional[str]:
    """Normalize ``YYYYMMDD`` plus optional ``HHMM[SS]`` values."""
    day = re.sub(r"\D", "", clean(date))
    if len(day) != 8:
        return None
    clock = re.sub(r"\D", "", clean(time_of_day))
    if not clock:
        clock = "000000"
    elif len(clock) <= 4:
        clock = clock.zfill(4) + "00"
    else:
        clock = clock.zfill(6)[:6]
    return iso_time(f"{day[:4]}-{day[4:6]}-{day[6:]}T{clock[:2]}:{clock[2:4]}:{clock[4:]}")


def get(data: Any, *path: Any, default: Any = None) -> Any:
    """Safely walk nested dicts and lists."""
    current = data
    for key in path:
        if isinstance(key, int):
            if not isinstance(current, list) or not -len(current) <= key < len(current):
                return default
            current = current[key]
        elif isinstance(current, dict) and key in current:
            current = current[key]
        else:
            return default
    return default if current is None else current


def as_list(value: Any) -> List[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        return [value]
    return []


@dataclass
class TrackingEvent:
    time: Optional[str]
    location: str
    description: str

    def to_dict(self) -> Dict[str, Any]:
        return {"time": self.time, "location": self.location, "description": self.description}

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TrackingEvent":
        return cls(
            time=data.get("time"),
            location=data.get("location") or "",
            description=data.get("description") or "",
        )


def sort_events(events: Iterable[TrackingEvent]) -> List[TrackingEvent]:
    """Return events newest first. Ties keep the provider's order."""
    items = [e for e in events if e.description or e.location or e.time]
    stamps = [parse_time(e.time) for e in items]
    known = [s for s in stamps if s is not None]
    if not known:
        return items
    # Fill gaps from neighbours so undated events stay near where the provider put them.
    filled: List[float] = []
    last = known[0]
    for stamp in stamps:
        if stamp is not None:
            last = stamp
        filled.append(last)
    order = sorted(range(len(items)), key=lambda i: -filled[i])
    return [items[i] for i in order]


@dataclass
class TrackingResult:
    tracking_number: str
    carrier: str
    provider: str
    status: str = UNKNOWN
    description: str = ""
    eta: Optional[str] = None
    events: List[TrackingEvent] = field(default_factory=list)
    carrier_code: Optional[int] = None
    first_scan: Optional[str] = None

    def __post_init__(self) -> None:
        if self.status not in STATUSES:
            self.status = UNKNOWN
        self.events = sort_events(self.events)
        if not self.description and self.events:
            self.description = self.events[0].description
        dated = [e.time for e in self.events if e.time]
        if dated:
            oldest = dated[-1]
            if not self.first_scan or (parse_time(oldest) or 0) < (parse_time(self.first_scan) or 0):
                self.first_scan = oldest
        if self.status == DELIVERED:
            self.eta = None

    @property
    def latest_event(self) -> Optional[TrackingEvent]:
        return self.events[0] if self.events else None

    @property
    def last_location(self) -> str:
        for event in self.events:
            if event.location:
                return event.location
        return ""

    def fingerprint(self) -> str:
        """Stable id of the latest event, used to detect changes."""
        event = self.latest_event
        if event is None:
            raw = "desc|" + self.description
        else:
            raw = "|".join((event.time or "", event.location, event.description))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]

    def to_dict(self, max_events: int = 20) -> Dict[str, Any]:
        return {
            "tracking_number": self.tracking_number,
            "carrier": self.carrier,
            "provider": self.provider,
            "status": self.status,
            "description": self.description[:300],
            "eta": self.eta,
            "events": [e.to_dict() for e in self.events[:max_events]],
            "carrier_code": self.carrier_code,
            "first_scan": self.first_scan,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TrackingResult":
        return cls(
            tracking_number=data.get("tracking_number") or "",
            carrier=data.get("carrier") or "",
            provider=data.get("provider") or "",
            status=data.get("status") or UNKNOWN,
            description=data.get("description") or "",
            eta=data.get("eta"),
            events=[TrackingEvent.from_dict(e) for e in data.get("events") or [] if isinstance(e, dict)],
            carrier_code=data.get("carrier_code"),
            first_scan=data.get("first_scan"),
        )


def status_from_text(text: str, default: str = UNKNOWN) -> str:
    """Keyword fallback for free-text carrier statuses."""
    value = (text or "").lower()
    if not value:
        return default
    if any(
        k in value
        for k in (
            "return to sender",
            "returned to sender",
            "returning to sender",
            "returned to shipper",
            "return to shipper",
            "returned",
        )
    ):
        return RETURNED
    if any(
        k in value
        for k in (
            "out for delivery",
            "out for redelivery",
            "on vehicle for delivery",
            "on fedex vehicle",
            "with delivery courier",
            "with courier",
        )
    ):
        return OUT_FOR_DELIVERY
    if any(
        k in value
        for k in (
            "undeliverable",
            "could not be delivered",
            "not delivered",
            "delivery exception",
            "exception",
            "delivery attempted",
            "attempted delivery",
            "no access",
            "damaged",
            "refused",
            "delivery failed",
            "delivery delay",
            "delayed",
            "held at",
        )
    ):
        return EXCEPTION
    if (
        value.startswith("delivered")
        or "delivered to" in value
        or "has been delivered" in value
        or "package delivered" in value
        or "successfully delivered" in value
    ):
        return DELIVERED
    if any(
        k in value
        for k in (
            "label created",
            "shipping label",
            "shipment information",
            "pre-shipment",
            "pre-transit",
            "awaiting item",
            "label printed",
            "data received",
            "info received",
            "information received",
        )
    ):
        return PENDING
    if any(
        k in value
        for k in (
            "transit",
            "accepted",
            "arrived",
            "departed",
            "picked up",
            "facility",
            "customs",
            "processed",
            "on the way",
        )
    ):
        return IN_TRANSIT
    return default
