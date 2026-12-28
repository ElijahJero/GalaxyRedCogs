import unittest

from pt_providers_root import analytics, watches
from pt_providers_root.providers import models

DAY = 86400


def result(
    status=models.IN_TRANSIT, when="2026-12-20T00:00:00+00:00", text="In transit", number="N1234567890"
):
    events = [
        models.TrackingEvent(when, "Austin, TX", text),
        models.TrackingEvent("2026-12-18T00:00:00+00:00", "Dallas, TX", "Label created"),
    ]
    return models.TrackingResult(number, "UPS", "ups", status, events=events)


class WatchTests(unittest.TestCase):
    def test_changes_and_delivery(self):
        record = watches.new_record(result(), 1, 2, now=100)
        self.assertTrue(record["active"])
        self.assertFalse(watches.apply_result(record, result(), now=200))
        self.assertEqual(record["checked_at"], 200)
        self.assertEqual(record["updated_at"], 100)
        placeholder = models.TrackingResult("N1234567890", "UPS", "17track", models.PENDING)
        self.assertFalse(watches.apply_result(record, placeholder))
        self.assertEqual(record["provider"], "ups")
        delivered = result(models.DELIVERED, "2026-12-21T00:00:00+00:00", "Delivered")
        self.assertTrue(watches.apply_result(record, delivered))
        self.assertFalse(record["active"])
        self.assertEqual(record["delivered_at"] - record["first_scan_at"], 3 * DAY)
        self.assertEqual(watches.snapshot_of(record).status, models.DELIVERED)

    def test_stats(self):
        start = models.parse_time("2026-12-20T00:00:00+00:00")
        data = {
            "a": watches.new_record(result(models.DELIVERED, text="Delivered"), 1, 2, now=start),
            "b": watches.new_record(result(models.EXCEPTION, text="Damaged"), 1, 2, now=start),
            "c": watches.new_record(result(when="2026-12-24T00:00:00+00:00"), 3, 2, now=start),
        }
        stats = analytics.compute_stats(data, now=start + 4 * DAY)
        self.assertEqual(stats["total"], 3)
        self.assertEqual(stats["active"], 2)
        self.assertEqual(stats["by_carrier"], [("UPS", 3)])
        self.assertEqual(stats["average_delivery"], 2 * DAY)
        self.assertEqual([s["number"] for s in stats["stale"]], ["b"])
        self.assertEqual(stats["exceptions"][0]["text"], "Damaged")
