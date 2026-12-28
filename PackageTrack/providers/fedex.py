"""FedEx Track API (Basic Integrated Visibility) adapter."""

from typing import Any, Dict, List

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
    status_from_text,
)

CODE_MAP = {
    "OC": PENDING,
    "IN": PENDING,
    "DP": IN_TRANSIT,
    "DO": IN_TRANSIT,
    "PU": IN_TRANSIT,
    "IT": IN_TRANSIT,
    "AR": IN_TRANSIT,
    "AF": IN_TRANSIT,
    "AO": IN_TRANSIT,
    "CC": IN_TRANSIT,
    "IX": IN_TRANSIT,
    "PL": IN_TRANSIT,
    "LO": IN_TRANSIT,
    "TR": IN_TRANSIT,
    "SF": IN_TRANSIT,
    "OF": IN_TRANSIT,
    "IP": IN_TRANSIT,
    "PM": IN_TRANSIT,
    "EA": IN_TRANSIT,
    "ED": IN_TRANSIT,
    "OD": OUT_FOR_DELIVERY,
    "HL": OUT_FOR_DELIVERY,
    "HP": OUT_FOR_DELIVERY,
    "DL": DELIVERED,
    "DE": EXCEPTION,
    "SE": EXCEPTION,
    "CA": EXCEPTION,
    "CD": EXCEPTION,
    "DY": EXCEPTION,
    "DD": EXCEPTION,
    "RS": RETURNED,
}


def normalize_status(code: str, derived: str, text: str) -> str:
    by_text = status_from_text(text)
    if by_text == RETURNED:
        return RETURNED
    if code == "OD" or by_text == OUT_FOR_DELIVERY:
        return OUT_FOR_DELIVERY
    mapped = CODE_MAP.get(code) or CODE_MAP.get(derived)
    if mapped in (None, IN_TRANSIT) and by_text in (DELIVERED, EXCEPTION):
        return by_text
    return mapped or by_text


def _location(raw: Any) -> str:
    return join_location(get(raw, "city"), get(raw, "stateOrProvinceCode"), get(raw, "countryCode"))


class FedExProvider(OAuthProvider):
    name = "fedex"
    label = "FedEx"
    token_url = "https://apis.fedex.com/oauth/token"
    track_url = "https://apis.fedex.com/track/v1/trackingnumbers"
    batch_size = 30

    def token_request(self, client_id: str, client_secret: str) -> Dict[str, Any]:
        return {
            "data": {
                "grant_type": "client_credentials",
                "client_id": client_id,
                "client_secret": client_secret,
            }
        }

    def parse(self, entry: Dict[str, Any], number: str) -> TrackingResult:
        results = [r for r in as_list(entry.get("trackResults")) if isinstance(r, dict)]
        usable = [
            r for r in results if not r.get("error") and (r.get("latestStatusDetail") or r.get("scanEvents"))
        ]
        if not usable:
            message = clean(get(results, 0, "error", "message"))
            raise self.error(message or "FedEx found no shipment for that number.", "not_found")
        result = usable[0]
        latest = result.get("latestStatusDetail") or {}
        events = []
        for scan in as_list(result.get("scanEvents")):
            if not isinstance(scan, dict):
                continue
            text = clean(scan.get("eventDescription")) or clean(scan.get("derivedStatus"))
            extra = clean(scan.get("exceptionDescription"))
            if extra and extra.lower() not in text.lower():
                text = f"{text}: {extra}" if text else extra
            events.append(
                TrackingEvent(iso_time(scan.get("date")), _location(scan.get("scanLocation")), text)
            )
        description = clean(get(latest, "description")) or clean(get(latest, "statusByLocale"))
        status = normalize_status(
            clean(get(latest, "code")).upper(), clean(get(latest, "derivedCode")).upper(), description
        )
        if status == UNKNOWN:
            status = normalize_status("", "", clean(get(latest, "statusByLocale")))
        if not events and _location(get(latest, "scanLocation")):
            events.append(TrackingEvent(None, _location(get(latest, "scanLocation")), description))

        eta = eta_time(get(result, "estimatedDeliveryTimeWindow", "window", "ends")) or eta_time(
            get(result, "estimatedDeliveryTimeWindow", "window", "begins")
        )
        if not eta:
            for entry_date in as_list(result.get("dateAndTimes")):
                if clean(get(entry_date, "type")) == "ESTIMATED_DELIVERY":
                    eta = eta_time(get(entry_date, "dateTime"))
                    break
        if not eta:
            eta = eta_time(get(result, "standardTransitTimeWindow", "window", "ends"))
        return TrackingResult(number, "FedEx", self.name, status, description, eta, events)

    async def track_many(self, numbers: List[str]) -> Dict[str, Outcome]:
        results: Dict[str, Outcome] = {}
        for batch in chunks(numbers, self.batch_size):
            body = {
                "includeDetailedScans": True,
                "trackingInfo": [{"trackingNumberInfo": {"trackingNumber": n}} for n in batch],
            }
            try:
                data = await self.authed_request(
                    "POST", self.track_url, headers={"X-locale": "en_US"}, json=body
                )
            except ProviderError as exc:
                results.update({n: exc for n in batch})
                continue
            entries = {
                clean(get(e, "trackingNumber")).upper(): e
                for e in as_list(get(data, "output", "completeTrackResults"))
            }
            for n in batch:
                entry = entries.get(n.upper())
                if entry is None:
                    results[n] = self.error("FedEx found no shipment for that number.", "not_found")
                    continue
                try:
                    results[n] = self.parse(entry, n)
                except ProviderError as exc:
                    results[n] = exc
        return results

    async def track(self, number: str) -> TrackingResult:
        outcome = (await self.track_many([number]))[number]
        if isinstance(outcome, ProviderError):
            raise outcome
        return outcome
