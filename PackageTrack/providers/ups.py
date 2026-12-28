"""UPS Track API adapter."""

import base64
import uuid
from typing import Any, Dict, Optional
from urllib.parse import quote

from .base import OAuthProvider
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
    compact_time,
    eta_time,
    get,
    join_location,
    status_from_text,
)

CODE_MAP: Dict[int, str] = {}
for _codes, _status in (
    ((3, 80, 157, 166), PENDING),
    ((5, 10, 25, 38), IN_TRANSIT),
    ((6, 21, 37, 89, 91, 146, 162), OUT_FOR_DELIVERY),
    ((11, 26, 143), DELIVERED),
    ((7, 13, 17, 22, 24, 29), EXCEPTION),
    ((34, 35, 36, 67, 81), RETURNED),
):
    CODE_MAP.update({c: _status for c in _codes})

TYPE_MAP = {
    "M": PENDING,
    "MV": EXCEPTION,
    "I": IN_TRANSIT,
    "P": IN_TRANSIT,
    "O": OUT_FOR_DELIVERY,
    "D": DELIVERED,
    "X": EXCEPTION,
    "RS": RETURNED,
    "NA": UNKNOWN,
}


def _code(value: Any) -> Optional[int]:
    text = clean(value)
    return int(text) if text.isdigit() else None


def normalize_status(status: Dict[str, Any], current: bool = False) -> str:
    # Only ``currentStatus`` reuses the summary code in ``code``.
    for key in ("statusCode", "code") if current else ("statusCode",):
        mapped = CODE_MAP.get(_code(status.get(key)))  # type: ignore[arg-type]
        if mapped:
            return mapped
    text = clean(status.get("description")) or clean(status.get("simplifiedTextDescription"))
    by_type = TYPE_MAP.get(clean(status.get("type")).upper())
    by_text = status_from_text(text)
    if by_type == IN_TRANSIT and by_text == OUT_FOR_DELIVERY:
        return OUT_FOR_DELIVERY
    if by_type in (EXCEPTION, DELIVERED) and by_text == RETURNED:
        return RETURNED
    return by_type or by_text


def _activity_time(activity: Dict[str, Any]) -> Optional[str]:
    return compact_time(activity.get("gmtDate"), activity.get("gmtTime")) or compact_time(
        activity.get("date"), activity.get("time")
    )


class UPSProvider(OAuthProvider):
    name = "ups"
    label = "UPS"
    token_url = "https://onlinetools.ups.com/security/v1/oauth/token"
    track_url = "https://onlinetools.ups.com/api/track/v1/details/{}"

    def token_request(self, client_id: str, client_secret: str) -> Dict[str, Any]:
        basic = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
        return {"data": {"grant_type": "client_credentials"}, "headers": {"Authorization": f"Basic {basic}"}}

    async def track(self, number: str) -> TrackingResult:
        headers = {"transId": uuid.uuid4().hex, "transactionSrc": "PackageTrack"}
        data = await self.authed_request(
            "GET", self.track_url.format(quote(number, safe="")), headers=headers
        )
        shipment = get(data, "trackResponse", "shipment", 0, default={})
        packages = [p for p in as_list(get(shipment, "package")) if isinstance(p, dict)]
        if not packages:
            warning = clean(get(shipment, "warnings", 0, "message"))
            raise self.error(warning or "UPS found no shipment for that number.", "not_found")
        package = next(
            (p for p in packages if clean(p.get("trackingNumber")).upper() == number.upper()), packages[0]
        )

        activities = [a for a in as_list(package.get("activity")) if isinstance(a, dict)]
        events = []
        for activity in activities:
            status = activity.get("status") or {}
            address = get(activity, "location", "address", default={})
            where = join_location(
                get(address, "city"),
                get(address, "stateProvince"),
                get(address, "countryCode") or get(address, "country"),
            )
            text = clean(get(status, "description")) or clean(get(status, "simplifiedTextDescription"))
            events.append(TrackingEvent(_activity_time(activity), where, text))

        current = package.get("currentStatus") if isinstance(package.get("currentStatus"), dict) else {}
        first = (activities[0].get("status") or {}) if activities else {}
        status = UNKNOWN
        if current:
            status = normalize_status(current, current=True)
            if status == IN_TRANSIT and first:
                from_event = normalize_status(first)
                if from_event == OUT_FOR_DELIVERY:
                    status = OUT_FOR_DELIVERY
        if status == UNKNOWN and first:
            status = normalize_status(first)
        if status == UNKNOWN and package.get("statusCode"):
            status = normalize_status(
                {"statusCode": package.get("statusCode"), "description": package.get("statusDescription")}
            )
        description = (
            clean(current.get("simplifiedTextDescription"))
            or clean(current.get("description"))
            or clean(package.get("statusDescription"))
        )

        dates = {clean(get(d, "type")): get(d, "date") for d in as_list(package.get("deliveryDate"))}
        eta = eta_time(dates.get("RDD") or dates.get("SDD"))
        return TrackingResult(number, "UPS", self.name, status, description, eta, events)
