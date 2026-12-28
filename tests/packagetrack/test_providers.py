import unittest

from pt_providers_root.providers import base, dhl, fedex, models, track17, ups, usps

from .fakes import OAUTH, TOKEN, FakeSession, token_getter

UPS_NO = "1Z999AA10123456784"
USPS_NO = "9400111899223197428490"
FEDEX_NO = "123456789012"
DHL_NO = "1234567890"


def ups_body(code="021", kind="I", text="Out For Delivery Today"):
    status = {"type": kind, "description": text, "statusCode": code}
    return {
        "trackResponse": {
            "shipment": [
                {
                    "inquiryNumber": UPS_NO,
                    "package": [
                        {
                            "trackingNumber": UPS_NO,
                            "currentStatus": {"description": text, "code": code},
                            "deliveryDate": [{"type": "SDD", "date": "20261230"}],
                            "activity": [
                                {
                                    "status": status,
                                    "date": "20261228",
                                    "time": "071356",
                                    "gmtDate": "20261228",
                                    "gmtTime": "74700",
                                    "location": {
                                        "address": {
                                            "city": "ATLANTA",
                                            "stateProvince": "GA",
                                            "countryCode": "US",
                                        }
                                    },
                                },
                                {
                                    "status": {
                                        "type": "M",
                                        "description": "Shipper created a label",
                                        "statusCode": "003",
                                    },
                                    "date": "20261226",
                                    "time": "100000",
                                    "location": {"address": {"countryCode": "US"}},
                                },
                            ],
                        }
                    ],
                }
            ]
        }
    }


def usps_item(number=USPS_NO, code="03", text="USPS in possession of item", category="Accepted"):
    return {
        "trackingNumber": number,
        "status": text,
        "statusCategory": category,
        "statusSummary": "USPS is now in possession of your item.",
        "deliveryDateExpectation": {"expectedDeliveryDate": "2026-12-31"},
        "trackingEvents": [
            {
                "eventType": text,
                "eventTimestamp": "2026-12-28T07:31:00-05:00",
                "GMTTimestamp": "2026-12-28T12:31:00.000Z",
                "eventCity": "RICHMOND",
                "eventState": "VA",
                "eventCountry": None,
                "eventCode": code,
            },
            {"eventType": "Shipping Label Created", "eventTimestamp": "2026-12-27", "eventCode": "GX"},
        ],
    }


def fedex_body(number=FEDEX_NO):
    return {
        "output": {
            "completeTrackResults": [
                {
                    "trackingNumber": number,
                    "trackResults": [
                        {
                            "trackingNumberInfo": {"trackingNumber": number},
                            "latestStatusDetail": {
                                "code": "IT",
                                "derivedCode": "IT",
                                "statusByLocale": "On the way",
                                "description": "On the way",
                            },
                            "scanEvents": [
                                {
                                    "date": "2026-12-28T07:50:11-06:00",
                                    "eventType": "IT",
                                    "eventDescription": "On the way",
                                    "scanLocation": {
                                        "city": "MEMPHIS",
                                        "stateOrProvinceCode": "TN",
                                        "countryCode": "US",
                                    },
                                },
                                {
                                    "date": "2026-12-27T09:00:00-06:00",
                                    "eventType": "OC",
                                    "eventDescription": "Shipment information sent to FedEx",
                                    "scanLocation": {},
                                },
                            ],
                            "dateAndTimes": [
                                {"type": "ESTIMATED_DELIVERY", "dateTime": "2026-12-30T00:00:00-06:00"}
                            ],
                            "estimatedDeliveryTimeWindow": {"window": {}},
                        }
                    ],
                }
            ]
        }
    }


def dhl_body():
    event = {
        "timestamp": "2026-12-28T10:37:00",
        "statusCode": "transit",
        "status": "PU",
        "description": "Shipment picked up",
        "location": {"address": {"addressLocality": "Leipzig", "countryCode": "DE"}},
    }
    return {
        "shipments": [
            {
                "id": DHL_NO,
                "service": "express",
                "status": event,
                "estimatedTimeOfDelivery": "2026-12-30T18:00:00+01:00",
                "events": [event],
            }
        ]
    }


def info_item(number="RR123456789CN", status="InTransit", sub="InTransit_Other"):
    event = {
        "time_iso": "2026-12-28T10:00:00+08:00",
        "time_utc": "2026-12-28T02:00:00Z",
        "description": "Departed facility",
        "location": "Shenzhen",
    }
    older = {
        "time_utc": "2026-12-26T02:00:00Z",
        "description": "Accepted",
        "location": None,
        "address": {"city": "Dongguan", "country": "CN"},
    }
    return {
        "number": number,
        "carrier": 3011,
        "track_info": {
            "latest_status": {"status": status, "sub_status": sub, "sub_status_descr": None},
            "latest_event": event,
            "time_metrics": {
                "estimated_delivery_date": {"source": "Official", "from": None, "to": "2027-01-02T00:00:00Z"}
            },
            "tracking": {
                "providers": [{"provider": {"key": 3011, "name": "China Post"}, "events": [event, older]}]
            },
        },
    }


def envelope(accepted=(), rejected=()):
    return {"code": 0, "data": {"accepted": list(accepted), "rejected": list(rejected)}}


def rejection(number, code, message="nope"):
    return {"number": number, "error": {"code": code, "message": message}}


class ProviderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.session = FakeSession()
        self.tokens = token_getter(
            {
                "ups": OAUTH,
                "usps": OAUTH,
                "fedex": OAUTH,
                "dhl": {"api_key": "dkey"},
                "17track": {"api_key": "k17"},
            }
        )

    def track17(self):
        provider = track17.Track17Provider(self.session, self.tokens)
        provider.min_interval = 0
        provider.retry_delays = (0, 0)
        return provider

    async def test_ups(self):
        self.session.add("/security/v1/oauth/token", TOKEN)
        self.session.add("/api/track/v1/details/", ups_body())
        result = await ups.UPSProvider(self.session, self.tokens).track(UPS_NO)
        _, _, token_req = self.session.calls[0]
        self.assertTrue(token_req["headers"]["Authorization"].startswith("Basic "))
        self.assertEqual(token_req["data"], {"grant_type": "client_credentials"})
        method, url, req = self.session.calls[1]
        self.assertEqual((method, url), ("GET", f"https://onlinetools.ups.com/api/track/v1/details/{UPS_NO}"))
        self.assertEqual(req["headers"]["Authorization"], "Bearer tok")
        self.assertTrue(req["headers"]["transId"])
        self.assertTrue(req["headers"]["transactionSrc"])
        self.assertEqual(result.status, models.OUT_FOR_DELIVERY)
        self.assertEqual(result.eta, "2026-12-30")
        self.assertEqual(result.last_location, "ATLANTA, GA, US")
        self.assertEqual(result.events[0].time, "2026-12-28T07:47:00+00:00")
        self.assertEqual(result.first_scan, "2026-12-26T10:00:00+00:00")

    async def test_ups_not_found_warning(self):
        self.session.add("/oauth/token", TOKEN)
        self.session.add(
            "/details/",
            {
                "trackResponse": {
                    "shipment": [
                        {"warnings": [{"code": "TW0001", "message": "Tracking Information Not Found"}]}
                    ]
                }
            },
        )
        with self.assertRaises(base.ProviderError) as ctx:
            await ups.UPSProvider(self.session, self.tokens).track(UPS_NO)
        self.assertEqual(ctx.exception.kind, "not_found")

    async def test_usps_v3r2(self):
        self.session.add("/oauth2/v3/token", TOKEN)
        self.session.add("/tracking/v3r2/tracking", [usps_item()])
        result = await usps.USPSProvider(self.session, self.tokens).track(USPS_NO)
        self.assertEqual(self.session.calls[0][2]["json"]["grant_type"], "client_credentials")
        method, url, req = self.session.calls[1]
        self.assertEqual(method, "POST")
        self.assertEqual(req["json"], [{"trackingNumber": USPS_NO}])
        self.assertEqual(result.status, models.IN_TRANSIT)
        self.assertEqual(result.eta, "2026-12-31")
        self.assertEqual(result.events[0].time, "2026-12-28T12:31:00+00:00")

    async def test_usps_multi_status_batch(self):
        other = "9200190100000000000001"
        self.session.add("/oauth2/v3/token", TOKEN)
        failed = {"statusCode": "403", "trackingNumber": other, "error": {"code": "403", "message": "Denied"}}
        self.session.add(
            "/v3r2/",
            [dict(usps_item(code="01", text="Delivered", category="Delivered"), statusCode="200"), failed],
            status=207,
        )
        out = await usps.USPSProvider(self.session, self.tokens).track_many([USPS_NO, other])
        self.assertEqual(out[USPS_NO].status, models.DELIVERED)
        self.assertIsNone(out[USPS_NO].eta)
        self.assertEqual(out[other].kind, "auth")

    def test_usps_codes(self):
        self.assertEqual(
            usps.normalize_status("01", "Delivered, To Original Sender", "Delivered"), models.RETURNED
        )
        self.assertEqual(usps.normalize_status("GX", "Label Cancelled", "Pre-Shipment"), models.EXCEPTION)
        self.assertEqual(
            usps.normalize_status("OF", "Out for Delivery", "Out for Delivery"), models.OUT_FOR_DELIVERY
        )

    async def test_fedex(self):
        self.session.add("/oauth/token", TOKEN)
        self.session.add("/track/v1/trackingnumbers", fedex_body())
        result = await fedex.FedExProvider(self.session, self.tokens).track(FEDEX_NO)
        self.assertEqual(self.session.calls[0][2]["data"]["client_id"], "id")
        body = self.session.calls[1][2]["json"]
        self.assertTrue(body["includeDetailedScans"])
        self.assertEqual(body["trackingInfo"][0]["trackingNumberInfo"]["trackingNumber"], FEDEX_NO)
        self.assertEqual(result.status, models.IN_TRANSIT)
        self.assertEqual(result.eta, "2026-12-30T06:00:00+00:00")
        self.assertEqual(len(result.events), 2)

    async def test_fedex_item_error(self):
        self.session.add("/oauth/token", TOKEN)
        self.session.add(
            "/trackingnumbers",
            {
                "output": {
                    "completeTrackResults": [
                        {
                            "trackingNumber": FEDEX_NO,
                            "trackResults": [
                                {
                                    "error": {
                                        "code": "TRACKING.TRACKINGNUMBER.NOTFOUND",
                                        "message": "Not found",
                                    }
                                }
                            ],
                        }
                    ]
                }
            },
        )
        with self.assertRaises(base.ProviderError) as ctx:
            await fedex.FedExProvider(self.session, self.tokens).track(FEDEX_NO)
        self.assertEqual(ctx.exception.kind, "not_found")

    async def test_dhl(self):
        self.session.add("/track/shipments", dhl_body())
        result = await dhl.DHLProvider(self.session, self.tokens).track(DHL_NO)
        method, url, req = self.session.calls[0]
        self.assertEqual(url, "https://api-eu.dhl.com/track/shipments")
        self.assertEqual(req["params"]["trackingNumber"], DHL_NO)
        self.assertEqual(req["headers"]["DHL-API-Key"], "dkey")
        self.assertEqual(result.status, models.IN_TRANSIT)
        self.assertEqual(result.last_location, "Leipzig, DE")
        self.assertEqual(result.eta, "2026-12-30T17:00:00+00:00")

    def test_dhl_status(self):
        self.assertEqual(
            dhl.normalize_status(
                {"statusCode": "transit", "description": "Shipment is out with courier for delivery"}
            ),
            models.OUT_FOR_DELIVERY,
        )
        self.assertEqual(dhl.normalize_status({"statusCode": "failure"}), models.EXCEPTION)

    async def test_oauth_token_is_cached_and_refreshed(self):
        self.session.add("/oauth/token", TOKEN)
        self.session.add("/details/", ups_body())
        services = {"ups": dict(OAUTH)}
        provider = ups.UPSProvider(self.session, lambda n: _async(services[n]))
        await provider.track(UPS_NO)
        await provider.track(UPS_NO)
        self.assertEqual(self.session.count("/oauth/token"), 1)
        services["ups"]["client_secret"] = "changed"
        await provider.track(UPS_NO)
        self.assertEqual(self.session.count("/oauth/token"), 2)
        provider._token_expires = 0
        await provider.track(UPS_NO)
        self.assertEqual(self.session.count("/oauth/token"), 3)

    async def test_rate_limit_backoff(self):
        self.session.add("/track/shipments", {}, status=429, headers={"Retry-After": "30"})
        provider = dhl.DHLProvider(self.session, self.tokens)
        provider.min_interval = 0
        for _ in range(2):
            with self.assertRaises(base.ProviderError) as ctx:
                await provider.track(DHL_NO)
            self.assertEqual(ctx.exception.kind, "rate_limit")
        self.assertEqual(len(self.session.calls), 1)
        self.assertGreater(provider.backoff_remaining, 20)

    async def test_17track_registers_and_retries(self):
        self.session.add("/register", envelope([{"number": "RR123456789CN", "carrier": 3011}]))
        self.session.add("/gettrackinfo", envelope(rejected=[rejection("RR123456789CN", track17.NO_INFO)]))
        self.session.add(
            "/gettrackinfo", envelope([{"number": "RR123456789CN", "carrier": 3011, "track_info": None}])
        )
        self.session.add("/gettrackinfo", envelope([info_item()]))
        provider = self.track17()
        result = await provider.track("RR123456789CN")
        _, url, req = self.session.calls[0]
        self.assertEqual(url, "https://api.17track.net/track/v2.4/register")
        self.assertEqual(req["headers"]["17token"], "k17")
        self.assertEqual(req["json"], [{"number": "RR123456789CN"}])
        self.assertEqual(self.session.count("/gettrackinfo"), 3)
        self.assertEqual(result.carrier, "China Post")
        self.assertEqual(result.status, models.IN_TRANSIT)
        self.assertEqual(len(result.events), 2)
        self.assertEqual(result.events[1].location, "Dongguan, CN")
        self.assertEqual(result.carrier_code, 3011)
        await provider.track("RR123456789CN")
        self.assertEqual(self.session.count("/register"), 1)

    async def test_17track_already_registered_and_pending(self):
        self.session.add(
            "/register", envelope(rejected=[rejection("ABC1234567", track17.ALREADY_REGISTERED)])
        )
        self.session.add("/gettrackinfo", envelope(rejected=[rejection("ABC1234567", track17.NO_INFO)]))
        result = await self.track17().track("ABC1234567")
        self.assertEqual(result.status, models.PENDING)
        self.assertEqual(self.session.count("/gettrackinfo"), 3)

    async def test_17track_quota_error(self):
        self.session.add("/register", envelope(rejected=[rejection("ABC1234567", track17.QUOTA_EXHAUSTED)]))
        with self.assertRaises(base.ProviderError) as ctx:
            await self.track17().track("ABC1234567")
        self.assertEqual(ctx.exception.kind, "quota")

    async def test_17track_poll_batches(self):
        numbers = [f"AB{i:010d}CN" for i in range(85)]
        for start in (0, 40, 80):
            self.session.add("/gettrackinfo", envelope([info_item(n) for n in numbers[start : start + 40]]))
        out = await self.track17().poll([(n, None) for n in numbers])
        self.assertEqual([len(c[2]["json"]) for c in self.session.calls], [40, 40, 5])
        self.assertEqual(self.session.count("/register"), 0)
        self.assertTrue(all(r.status == models.IN_TRANSIT for r in out.values()))

    async def test_17track_quota_and_carrier_lookup(self):
        self.session.add("/getquota", {"code": 0, "data": {"quota_total": 200, "quota_remain": 150}})
        self.session.add("apicarrier.all.json", [{"key": 11031, "_name": "Royal Mail"}])
        provider = self.track17()
        self.assertEqual((await provider.quota())["quota_remain"], 150)
        self.assertEqual(await provider.carrier_code("royal mail"), 11031)
        self.assertEqual(await provider.carrier_code("fedex"), 100003)

    def test_17track_statuses(self):
        self.assertEqual(track17.normalize_status("Exception", "Exception_Returned"), models.RETURNED)
        self.assertEqual(track17.normalize_status("DeliveryFailure"), models.EXCEPTION)
        self.assertEqual(track17.normalize_status("InfoReceived"), models.PENDING)

    def test_round_trip_keeps_first_scan(self):
        result = track17.parse_track_info(info_item())
        restored = models.TrackingResult.from_dict(result.to_dict(max_events=1))
        self.assertEqual(len(restored.events), 1)
        self.assertEqual(restored.first_scan, result.first_scan)
        self.assertEqual(restored.fingerprint(), result.fingerprint())


async def _async(value):
    return dict(value)


if __name__ == "__main__":
    unittest.main()
