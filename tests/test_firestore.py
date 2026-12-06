import asyncio
import os
import unittest
from datetime import UTC, datetime
from uuid import uuid4

import aiohttp
from google.cloud import firestore

from app import Service
from feeds import PublicResolver, fetch_feed, parse_feed
from storage import (
    change_subscription, claim, complete, record_delivery, save_paper, search_query, subscriptions,
)
from test_bot import ATOM, RSS


@unittest.skipUnless(os.getenv("FIRESTORE_EMULATOR_HOST"), "Requires the official Firestore emulator")
class StorageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = firestore.AsyncClient(project=f"demo-rss-{uuid4().hex[:10]}")
        self.user = self.db.collection("users").document("123")

    async def test_legacy_subscription_and_preferences(self):
        url = "https://example.org/feed"
        await self.user.set({"urls": [url], "settings": {"mode": "precise"}, "sent_links": ["old"]})
        self.assertEqual(await change_subscription(self.db.transaction(), self.user, url, "pause"), "ok")
        data = (await self.user.get()).to_dict()
        self.assertEqual(data["settings"], {"mode": "precise"})
        self.assertEqual(data["sent_links"], ["old"])
        self.assertTrue((await subscriptions(self.user, data))[0][1]["paused"])
        await change_subscription(self.db.transaction(), self.user, url, "resume")
        self.assertFalse((await subscriptions(self.user, data))[0][1]["paused"])
        await change_subscription(self.db.transaction(), self.user, url, "delete")
        self.assertEqual((await self.user.get()).get("urls"), [])

    async def test_shared_paper_identity(self):
        rss, = parse_feed(RSS, "https://example.org/feed")
        atom, = parse_feed(ATOM, "https://example.net/feed")
        ids = await asyncio.gather(
            save_paper(self.db, rss, "rss", datetime.now(UTC)),
            save_paper(self.db, atom, "atom", datetime.now(UTC)),
        )
        self.assertEqual(len(set(ids)), 1)
        paper = await self.db.collection("rss_bot_papers").document(ids[0]).get()
        self.assertEqual(paper.get("doi"), "10.1234/abc")
        self.assertEqual(paper.get("abstract"), "Water loss from soil.")

    async def test_replaces_cached_issue_description(self):
        paper, = parse_feed(RSS, "https://example.org/feed")
        old = {**paper, "abstract": "Water Resources Research, Volume 62, Issue 12, December 2026."}
        paper_id = await save_paper(self.db, old, "rss", datetime.now(UTC))
        self.assertEqual(await save_paper(self.db, paper, "rss", datetime.now(UTC)), paper_id)
        saved = await self.db.collection("rss_bot_papers").document(paper_id).get()
        self.assertEqual(saved.get("abstract"), "Water loss from soil.")

    async def test_concurrent_delivery_claim_and_index(self):
        ref = self.user.collection("papers").document("entry")
        results = await asyncio.gather(*(claim(ref, 60) for _ in range(2)))
        self.assertCountEqual(results, ["claimed", "busy"])
        paper, = parse_feed(RSS, "https://example.org/feed")
        await record_delivery(self.db, ref, paper, ["Hydrology"], ["hydrology", "water"])
        self.assertEqual(await claim(ref, 60), "done")
        found = await search_query(self.user, ["hydrology"]).get()
        self.assertEqual([doc.id for doc in found], ["entry"])
        self.assertEqual((await self.user.collection("tag_counts").document("Hydrology").get()).get("count"), 1)
        await ref.update({"saved": True})
        self.assertTrue((await ref.get()).get("saved"))

    async def test_expired_claim_can_be_retried(self):
        ref = self.user.collection("papers").document("retry")
        self.assertEqual(await claim(ref, -1), "claimed")
        self.assertEqual(await claim(ref, 60), "claimed")
        await complete(ref)
        self.assertEqual(await claim(ref, 60), "done")

    @unittest.skipUnless(os.getenv("RSS_LIVE_FEED"), "Set RSS_LIVE_FEED to check a real publisher feed")
    async def test_live_publisher_feed(self):
        url = os.environ["RSS_LIVE_FEED"]
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(resolver=PublicResolver())) as http:
            papers, validators, resolved = await fetch_feed(http, url)
            self.assertTrue(papers)
            if validators:
                repeated = await fetch_feed(http, url, validators, resolved)
                print("Publisher conditional response:", "304" if repeated is None else "200")
            service = Service(self.db, None, None, http, set(), set())
            first, failed = await service.refresh(url)
            self.assertFalse(failed)
            self.assertEqual(first["validator_url"], resolved)
            second, failed = await service.refresh(url)
            self.assertFalse(failed)
            self.assertEqual(first["checked_at"], second["checked_at"])
            print(f"Publisher feed: {len(papers)} papers parsed; {len(second['items'])} recent references cached")
