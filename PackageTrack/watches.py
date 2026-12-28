"""Watch record helpers shared by the commands and the poller."""

import time
from typing import Any, Dict, Optional

from .providers.models import DELIVERED, EXCEPTION, PENDING, UNKNOWN, TrackingResult, parse_time

MAX_EVENTS = 10


def is_placeholder(result: TrackingResult) -> bool:
    return not result.events and result.status in (PENDING, UNKNOWN)


def apply_result(record: Dict[str, Any], result: TrackingResult, now: Optional[float] = None) -> bool:
    """Store ``result`` on ``record``. Returns True when status or latest event changed."""
    now = time.time() if now is None else now
    record["checked_at"] = now
    previous = record.get("snapshot") or {}
    if previous.get("events") and is_placeholder(result):
        return False

    fingerprint = result.fingerprint()
    changed = record.get("last_status") != result.status or record.get("fingerprint") != fingerprint
    latest = result.latest_event
    event_at = parse_time(latest.time) if latest and latest.time else None
    first = parse_time(result.first_scan)

    record["provider"] = result.provider
    record["carrier"] = result.carrier
    record["carrier_code"] = result.carrier_code
    record["last_status"] = result.status
    record["fingerprint"] = fingerprint
    record["snapshot"] = result.to_dict(max_events=MAX_EVENTS)
    if first is not None and (record.get("first_scan_at") is None or first < record["first_scan_at"]):
        record["first_scan_at"] = first
    if event_at is not None:
        record["last_event_at"] = event_at
    elif changed and latest is not None:
        record["last_event_at"] = now
    if changed:
        record["updated_at"] = now
    if result.status == EXCEPTION and (changed or not record.get("exception_at")):
        record["exception_at"] = event_at or now
        record["exception_text"] = result.description[:200]
    if result.status == DELIVERED:
        record["delivered_at"] = record.get("delivered_at") or event_at or now
        record["active"] = False
    return changed


def new_record(
    result: TrackingResult,
    owner_id: int,
    channel_id: int,
    now: Optional[float] = None,
    name: Optional[str] = None,
) -> Dict[str, Any]:
    now = time.time() if now is None else now
    record: Dict[str, Any] = {
        "name": name or None,
        "owner_id": owner_id,
        "channel_id": channel_id,
        "message_id": None,
        "created_at": now,
        "updated_at": now,
        "active": True,
        "first_scan_at": None,
        "last_event_at": None,
        "delivered_at": None,
        "exception_at": None,
        "exception_text": None,
    }
    apply_result(record, result, now)
    return record


def snapshot_of(record: Dict[str, Any]) -> TrackingResult:
    return TrackingResult.from_dict(record.get("snapshot") or {})
