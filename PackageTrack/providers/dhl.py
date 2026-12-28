"""DHL Shipment Tracking - Unified adapter."""

from typing import Any, Dict

from .base import Provider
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
    status_from_text,
)

CODE_MAP = {
    "pre-transit": PENDING,
    "transit": IN_TRANSIT,
    "delivered": DELIVERED,
    "failure": EXCEPTION,
    "unknown": UNKNOWN,
}


def _text(raw: Dict[str, Any]) -> str:
    return clean(raw.get("description")) or clean(raw.get("statusDetailed")) or clean(raw.get("status"))


def _event(raw: Dict[str, Any]) -> TrackingEvent:
    address = get(raw, "location", "address", default={})
    where = join_location(
        get(address, "addressLocality"), get(address, "addressRegion"), get(address, "countryCode")
    )
    return TrackingEvent(iso_time(raw.get("timestamp")), where, _text(raw))


def normalize_status(raw: Dict[str, Any], returned: bool = False) -> str:
    code = clean(raw.get("statusCode")).lower()
    text = " ".join(clean(raw.get(k)) for k in ("description", "statusDetailed", "status"))
    by_text = status_from_text(text)
    if returned and code in ("delivered", "failure"):
        return RETURNED
    if by_text == RETURNED or "return to origin" in text.lower():
        return RETURNED
    mapped = CODE_MAP.get(code, UNKNOWN)
    if mapped == IN_TRANSIT and (by_text == OUT_FOR_DELIVERY or clean(raw.get("status")).upper() == "WC"):
        return OUT_FOR_DELIVERY
    if mapped == UNKNOWN:
        return by_text
    return mapped


class DHLProvider(Provider):
    name = "dhl"
    label = "DHL"
    track_url = "https://api-eu.dhl.com/track/shipments"
    min_interval = 5.0  # default access is one call every five seconds

    async def track(self, number: str) -> TrackingResult:
        creds = await self.credentials()
        status, data = await self.request(
            "GET",
            self.track_url,
            params={"trackingNumber": number, "language": "en"},
            headers={"DHL-API-Key": creds["api_key"], "Accept": "application/json"},
        )
        data = self.check(status, data)
        shipments = [s for s in as_list(get(data, "shipments")) if isinstance(s, dict)]
        if not shipments:
            raise self.error("DHL found no shipment for that number.", "not_found")
        shipment = next((s for s in shipments if clean(s.get("id")).upper() == number.upper()), shipments[0])
        events = [_event(e) for e in as_list(shipment.get("events")) if isinstance(e, dict)]
        current = shipment.get("status") if isinstance(shipment.get("status"), dict) else {}
        if not current and as_list(shipment.get("events")):
            current = as_list(shipment.get("events"))[0]
        if not events and current:
            events.append(_event(current))
        eta = (
            eta_time(shipment.get("estimatedTimeOfDelivery"))
            or eta_time(get(shipment, "estimatedDeliveryTimeFrame", "estimatedThrough"))
            or eta_time(shipment.get("agreedDeliveryDate"))
        )
        normalized = normalize_status(current, bool(shipment.get("returnFlag")))
        return TrackingResult(number, "DHL", self.name, normalized, _text(current), eta, events)
