import json
import unittest

from pt_providers_root import analytics, names, watches
from pt_providers_root.providers import models

from .test_providers import DHL_NO, FEDEX_NO, UPS_NO, USPS_NO
from .test_watches import result


class NameTests(unittest.TestCase):
    def test_clean_name(self):
        self.assertEqual(names.clean_name("  New\n headphones  "), "New headphones")
        self.assertEqual(names.clean_name('"Birthday gift"'), "Birthday gift")
        self.assertEqual(names.clean_name("<@123456789012345678> @everyone Shoes <@&42>"), "Shoes")
        self.assertEqual(names.clean_name("@ev@hereeryone"), "@ev eryone")
        for blank in (None, "", "   ", "---", "@here", 12):
            self.assertIsNone(names.clean_name(blank))
        self.assertEqual(len(names.clean_name("x" * 200)), names.MAX_NAME_LENGTH)

    def test_display(self):
        self.assertEqual(names.package_ref(UPS_NO), f"`{UPS_NO}`")
        self.assertEqual(names.package_ref(UPS_NO, "Shoes"), f"**Shoes** (`{UPS_NO}`)")
        self.assertEqual(names.escape_name("*a*_[b]"), "\\*a\\*\\_\\[b\\]")
        self.assertEqual(names.escape_name("abcdefgh", 5), "abcd…")

    def test_split_name_option(self):
        split = names.split_name_option
        self.assertEqual(split(None), (None, None))
        self.assertEqual(split("Royal Mail"), ("Royal Mail", None))
        self.assertEqual(split("--name New headphones"), (None, "New headphones"))
        self.assertEqual(split("ups --name Shoes"), ("ups", "Shoes"))
        self.assertEqual(split("ups --title=Shoes"), ("ups", "Shoes"))
        self.assertEqual(split("Royal Mail name: Shoes"), ("Royal Mail", "Shoes"))
        self.assertEqual(split("label: Shoes --name inside"), (None, "Shoes --name inside"))
        self.assertEqual(split("ups --name"), ("ups", ""))
        self.assertEqual(split("filename: Shoes"), ("filename: Shoes", None))

    def test_labeled_lines(self):
        cases = {
            f"{UPS_NO} - Shoes": "Shoes",
            f"  {UPS_NO.lower()} — Shoes": "Shoes",
            f"{UPS_NO} -- Shoes": "Shoes",
            f"{UPS_NO}: Shoes": "Shoes",
            f"{UPS_NO} | Shoes": "Shoes",
            f"{UPS_NO} name: Shoes": "Shoes",
            f"{UPS_NO} --name Shoes": "Shoes",
            f"`{UPS_NO}` - A-B Shoes": "A-B Shoes",
        }
        for line, expected in cases.items():
            self.assertEqual(names.labeled_line(line), (UPS_NO, expected), line)
        spaced = "9400 1118 9922 3197 4284 90 - Box"
        self.assertEqual(names.labeled_line(spaced), (USPS_NO, "Box"))

    def test_unlabeled_chat(self):
        for line in (
            UPS_NO,
            f"{UPS_NO} please track this",
            f"here is {UPS_NO} - Shoes",
            f"{UPS_NO} - ",
            f"{UPS_NO} - {USPS_NO}",
            f"{UPS_NO} - {'x' * (names.MAX_NAME_LENGTH + 1)}",
            f"{UPS_NO}-Shoes",
            "hello - there",
        ):
            self.assertIsNone(names.labeled_line(line), line)

    def test_extract_packages(self):
        chat = f"my parcel {UPS_NO} and {FEDEX_NO}"
        self.assertEqual(names.extract_packages(chat), [(UPS_NO, None), (FEDEX_NO, None)])
        text = f"{UPS_NO} - Shoes\n{FEDEX_NO}\n{DHL_NO}: Lamp"
        self.assertEqual(
            dict(names.extract_packages(text)), {UPS_NO: "Shoes", FEDEX_NO: None, DHL_NO: "Lamp"}
        )
        self.assertEqual(len(names.extract_packages(text, limit=2)), 2)

    def test_records_and_stats(self):
        start = models.parse_time("2026-12-20T00:00:00+00:00")
        record = watches.new_record(result(models.EXCEPTION), 1, 2, now=start, name="Lamp")
        watches.apply_result(record, result(models.EXCEPTION, text="Still stuck"), now=start + 1)
        self.assertEqual(names.name_of(record), "Lamp")
        self.assertNotIn("Lamp", json.dumps(record["snapshot"]))

        legacy = watches.new_record(result(), 1, 2, now=start)
        del legacy["name"]
        self.assertIsNone(names.name_of(legacy))
        self.assertIsNone(names.name_of(None))

        stats = analytics.compute_stats({"a": record, "b": legacy}, now=start + 5 * 86400)
        self.assertEqual({s["number"]: s["name"] for s in stats["stale"]}, {"a": "Lamp", "b": None})
        self.assertEqual(stats["exceptions"][0]["name"], "Lamp")
