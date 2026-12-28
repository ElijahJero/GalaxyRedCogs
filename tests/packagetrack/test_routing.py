import unittest

from pt_providers_root.providers import base, models, routing

from .fakes import OAUTH, TOKEN, FakeSession, token_getter
from .test_providers import DHL_NO, FEDEX_NO, UPS_NO, USPS_NO, dhl_body, envelope, info_item, ups_body


class DetectionTests(unittest.TestCase):
    def test_detect(self):
        cases = {
            UPS_NO: "ups",
            USPS_NO: "usps",
            "92001000000000000000": "usps",
            FEDEX_NO: "fedex",
            "123456789012345": "fedex",
            DHL_NO: "dhl",
            "JD014600003000000000": "dhl",
            "GM5555555555555555": "dhl",
            "RR123456789CN": None,
            "1ZABC": None,
        }
        for number, carrier in cases.items():
            self.assertEqual(routing.detect_carrier(number), carrier, number)

    def test_extract(self):
        text = f"my parcel {UPS_NO.lower()} and RR123456789CN from <@123456789012345678>"
        self.assertEqual(routing.extract_numbers(text), [UPS_NO, "RR123456789CN"])
        self.assertEqual(routing.extract_numbers("hello there 2026-12-28 555-123-4567"), [])
        self.assertEqual(routing.extract_numbers(DHL_NO), [DHL_NO])
        self.assertEqual(routing.extract_numbers(f"call {DHL_NO}"), [])
        spaced = "9400 1118 9922 3197 4284 90"
        self.assertEqual(routing.extract_numbers(spaced), [USPS_NO])

    def test_validation_and_links(self):
        self.assertEqual(routing.normalize_number(" 1z 999aa10123456784 "), UPS_NO)
        self.assertFalse(routing.is_valid_number("HELLO"))
        self.assertTrue(routing.is_valid_number("RR123456789CN"))
        self.assertIn("ups.com", routing.carrier_link("UPS", UPS_NO, "17track"))
        self.assertIsNone(routing.carrier_link("China Post", UPS_NO, "17track"))


class RoutingTests(unittest.IsolatedAsyncioTestCase):
    def make(self, **services):
        if services.pop("agg", False):
            services["17track"] = {"api_key": "k"}
        self.session = FakeSession()
        router = routing.TrackingRouter(self.session, token_getter(services))
        for provider in router.providers.values():
            provider.min_interval = 0
        router.aggregator.retry_delays = ()
        return router

    def agg_ok(self, number):
        self.session.add("/v2.4/register", envelope([{"number": number, "carrier": 3011}]))
        self.session.add("/v2.4/gettrackinfo", envelope([info_item(number)]))

    async def test_direct_carrier_first(self):
        router = self.make(ups=OAUTH, agg=True)
        self.session.add("/oauth/token", TOKEN)
        self.session.add("/details/", ups_body())
        result = await router.lookup(UPS_NO, user_id=7, scope=1)
        self.assertEqual(result.provider, "ups")
        self.assertEqual(self.session.count("17track"), 0)
        self.assertIs(router.cached(UPS_NO, 1), result)
        self.assertIsNone(router.cached(UPS_NO, 2))
        router.forget_user(7)
        self.assertIsNone(router.cached(UPS_NO, 1))

    async def test_fallback_without_carrier_key(self):
        router = self.make(agg=True)
        self.agg_ok(UPS_NO)
        result = await router.lookup(UPS_NO)
        self.assertEqual(result.provider, "17track")
        self.assertEqual(self.session.calls[0][2]["json"], [{"number": UPS_NO}])

    async def test_fallback_on_carrier_failure(self):
        router = self.make(dhl={"api_key": "d"}, agg=True)
        self.session.add("/track/shipments", {}, status=404)
        self.agg_ok(DHL_NO)
        self.assertEqual((await router.lookup(DHL_NO)).provider, "17track")

    async def test_weak_guess_uses_autodetect(self):
        router = self.make(ups=OAUTH, usps=OAUTH, fedex=OAUTH, dhl={"api_key": "d"}, agg=True)
        self.agg_ok("RR123456789CN")
        await router.lookup("RR123456789CN")
        self.assertTrue(all("17track" in url for url in self.session.urls()))

    async def test_explicit_carrier(self):
        router = self.make(dhl={"api_key": "d"}, agg=True)
        self.session.add("/track/shipments", dhl_body())
        self.assertEqual((await router.lookup(DHL_NO, "DHL")).provider, "dhl")
        self.agg_ok(FEDEX_NO)
        await router.lookup(FEDEX_NO, "ups")
        self.assertEqual(self.session.calls[1][2]["json"], [{"number": FEDEX_NO, "carrier": 100002}])

    async def test_missing_keys(self):
        router = self.make()
        with self.assertRaises(base.MissingKeyError) as ctx:
            await router.lookup(UPS_NO)
        self.assertEqual(ctx.exception.provider, "17track")
        with self.assertRaises(base.MissingKeyError) as ctx:
            await router.lookup(UPS_NO, "fedex")
        self.assertEqual(ctx.exception.provider, "fedex")

    async def test_direct_error_surfaces_without_aggregator(self):
        router = self.make(dhl={"api_key": "d"})
        self.session.add("/track/shipments", {}, status=404)
        with self.assertRaises(base.ProviderError) as ctx:
            await router.lookup(DHL_NO)
        self.assertEqual(ctx.exception.provider, "dhl")

    async def test_refresh(self):
        router = self.make(dhl={"api_key": "d"}, agg=True)
        self.session.add("/v2.4/gettrackinfo", envelope([info_item("RR123456789CN")]))
        self.session.add("/track/shipments", {}, status=503)
        out = await router.refresh([("RR123456789CN", "17track", 3011), (DHL_NO, "dhl", None)])
        self.assertEqual(out["RR123456789CN"].status, models.IN_TRANSIT)
        self.assertEqual(out[DHL_NO].kind, "unavailable")
        self.assertEqual(self.session.count("/register"), 0)

    async def test_refresh_falls_back_when_carrier_key_removed(self):
        router = self.make(agg=True)
        self.agg_ok(UPS_NO)
        out = await router.refresh([(UPS_NO, "ups", None)])
        self.assertEqual(out[UPS_NO].provider, "17track")
