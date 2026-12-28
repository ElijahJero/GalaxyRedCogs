"""Server statistics computed from stored watch records."""

import time
from collections import Counter
from typing import Any, Dict, Optional

from .names import name_of
from .providers.models import DELIVERED, RETURNED, UNKNOWN

STALE_AFTER = 3 * 24 * 3600
RECENT_EXCEPTIONS = 14 * 24 * 3600


def compute_stats(watches: Dict[str, Dict[str, Any]], now: Optional[float] = None) -> Dict[str, Any]:
    now = time.time() if now is None else now
    statuses: Counter = Counter()
    carriers: Counter = Counter()
    transit = []
    stale = []
    exceptions = []

    for number, record in watches.items():
        status = record.get("last_status") or UNKNOWN
        statuses[status] += 1
        carriers[record.get("carrier") or "Unknown"] += 1

        start, end = record.get("first_scan_at"), record.get("delivered_at")
        if status == DELIVERED and start is not None and end is not None and end >= start:
            transit.append(end - start)

        if record.get("active") and status not in (DELIVERED, RETURNED):
            last = record.get("last_event_at") or record.get("created_at")
            if last is not None and now - last >= STALE_AFTER:
                stale.append({"number": number, "name": name_of(record), "last_event_at": last})

        happened = record.get("exception_at")
        if happened is not None and now - happened <= RECENT_EXCEPTIONS:
            exceptions.append(
                {
                    "number": number,
                    "name": name_of(record),
                    "at": happened,
                    "text": record.get("exception_text") or "",
                    "status": status,
                }
            )

    stale.sort(key=lambda item: item["last_event_at"])
    exceptions.sort(key=lambda item: item["at"], reverse=True)
    return {
        "total": len(watches),
        "active": sum(1 for r in watches.values() if r.get("active")),
        "by_status": statuses.most_common(),
        "by_carrier": carriers.most_common(),
        "average_delivery": sum(transit) / len(transit) if transit else None,
        "delivered_samples": len(transit),
        "stale": stale,
        "exceptions": exceptions,
    }
