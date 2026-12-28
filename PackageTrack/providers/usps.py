"""USPS Tracking 3.2 (v3r2) adapter."""

from typing import Any, Dict, List, Optional

from .base import OAuthProvider, Outcome, ProviderError, chunks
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
    parse_time,
    status_from_text,
)

RETURNED_CODES = {"04", "09", "21", "22", "23", "24", "25", "26", "27", "28", "29"}
DELIVERED_CODES = {"01", "17", "43", "60"}
OUT_FOR_DELIVERY_CODES = {"OF", "59", "14"}
LABEL_CODES = {"GX", "MA"}
EXCEPTION_CODES = {"02", "30", "44", "54", "55", "56", "57", "DX"}


def normalize_status(code: str, text: str, category: str) -> str:
    code = code.upper()
    lowered = text.lower()
    category = category.lower()
    if code in RETURNED_CODES or "original sender" in lowered or "return to sender" in lowered:
        return RETURNED
    if code in DELIVERED_CODES:
        return DELIVERED
    if code in OUT_FOR_DELIVERY_CODES:
        return OUT_FOR_DELIVERY
    if code in LABEL_CODES:
        return EXCEPTION if "cancel" in lowered else PENDING
    if (
        code in EXCEPTION_CODES
        or category.startswith(("alert", "delivery attempt"))
        or "seized" in lowered
        or "unpaid postage" in lowered
    ):
        return EXCEPTION
    if category.startswith("delivered"):
        return DELIVERED
    if category.startswith(("out for delivery", "available for")):
        return OUT_FOR_DELIVERY
    if category.startswith("pre-shipment"):
        return PENDING
    if category.startswith(("in transit", "accepted", "moving through", "on the way", "preparing")):
        return IN_TRANSIT
    return status_from_text(text or category, IN_TRANSIT if (code or category) else UNKNOWN)


class USPSProvider(OAuthProvider):
    name = "usps"
    label = "USPS"
    token_url = "https://apis.usps.com/oauth2/v3/token"
    track_url = "https://apis.usps.com/tracking/v3r2/tracking"
    batch_size = 35

    def token_request(self, client_id: str, client_secret: str) -> Dict[str, Any]:
        return {
            "json": {
                "client_id": client_id,
                "client_secret": client_secret,
                "grant_type": "client_credentials",
            }
        }

    def parse(self, item: Dict[str, Any], number: str) -> TrackingResult:
        if not isinstance(item, dict):
            raise self.error("USPS returned an unexpected response.")
        if item.get("error"):
            code = clean(get(item, "error", "code")) or clean(item.get("statusCode"))
            kind = "auth" if code in ("401", "403") else "not_found"
            raise self.error(
                clean(get(item, "error", "message")) or "USPS could not track that number.", kind
            )
        raw_events = [e for e in as_list(item.get("trackingEvents")) if isinstance(e, dict)]
        status_text = clean(item.get("status"))
        category = clean(item.get("statusCategory"))
        if not raw_events and not status_text and not category:
            raise self.error("USPS found no shipment for that number.", "not_found")

        events = []
        for raw in raw_events:
            when = iso_time(raw.get("GMTTimestamp")) or iso_time(raw.get("eventTimestamp"))
            where = join_location(raw.get("eventCity"), raw.get("eventState"), raw.get("eventCountry"))
            events.append(TrackingEvent(when, where, clean(raw.get("eventType"))))
        latest_code = ""
        if raw_events:
            order = sorted(
                range(len(raw_events)), key=lambda i: -(parse_time(events[i].time) or float("-inf"))
            )
            latest_code = clean(raw_events[order[0]].get("eventCode"))

        expectation = item.get("deliveryDateExpectation") or {}
        eta: Optional[str] = None
        for key in ("expectedDeliveryDate", "predictedDeliveryDate", "guaranteedDeliveryDate"):
            eta = eta_time(get(expectation, key))
            if eta:
                break
        description = clean(item.get("statusSummary")) or status_text
        status = normalize_status(latest_code, status_text, category)
        return TrackingResult(number, "USPS", self.name, status, description, eta, events)

    async def track_many(self, numbers: List[str]) -> Dict[str, Outcome]:
        results: Dict[str, Outcome] = {}
        for batch in chunks(numbers, self.batch_size):
            try:
                data = await self.authed_request(
                    "POST",
                    self.track_url,
                    headers={"Accept": "application/json"},
                    json=[{"trackingNumber": n} for n in batch],
                )
            except ProviderError as exc:
                # One bad number can fail a whole batch; retry individually.
                if exc.kind in ("invalid", "not_found") and len(batch) > 1:
                    for n in batch:
                        results.update(await self.track_many([n]))
                    continue
                results.update({n: exc for n in batch})
                continue
            items = [i for i in as_list(data) if isinstance(i, dict)]
            by_number = {clean(i.get("trackingNumber")).upper(): i for i in items}
            for index, n in enumerate(batch):
                item = by_number.get(n.upper())
                if item is None and (len(batch) == 1 or len(items) == len(batch)):
                    item = items[index] if index < len(items) else None
                if item is None:
                    results[n] = self.error("USPS found no shipment for that number.", "not_found")
                    continue
                try:
                    results[n] = self.parse(item, n)
                except ProviderError as exc:
                    results[n] = exc
        return results

    async def track(self, number: str) -> TrackingResult:
        outcome = (await self.track_many([number]))[number]
        if isinstance(outcome, ProviderError):
            raise outcome
        return outcome
