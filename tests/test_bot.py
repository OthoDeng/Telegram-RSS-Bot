import json
import os
import socket
import unittest
from datetime import UTC, datetime, timedelta

import aiohttp
import httpx
from pydantic import ValidationError
from telegram import Update

from ai import DeepSeek, EXAMPLE, load_vocab, parse_analysis
from app import app, candidate_ids, search_terms
from feeds import PublicResolver, article_abstract, fetch_feed, format_paper, identities, parse_feed, web_url

RSS = b"""
<rss version="2.0" xmlns:prism="http://prismstandard.org/namespaces/basic/2.0/">
<channel><title>Journal &amp; Hydrology</title><link>https://example.org</link><description>Research</description>
<item><title>Water &amp; Climate</title><link>https://example.org/paper?utm_source=rss&amp;a=1#top</link>
<guid isPermaLink="false">article-42</guid><prism:doi>10.1234/AbC</prism:doi>
<description>Water loss from soil.</description>
<pubDate>Sun, 06 Dec 2026 09:30:00 +0800</pubDate></item>
<item><title>Call for papers: Water</title><link>https://example.org/notice</link></item>
</channel></rss>
"""
ATOM = b"""
<feed xmlns="http://www.w3.org/2005/Atom"><title>Earth Science</title>
<entry><title>Water &amp; Climate</title><id>https://doi.org/10.1234/abc</id>
<link href="https://example.net/paper"/><updated>2026-12-06T01:30:00Z</updated>
<author><name>A. Scientist</name></author></entry></feed>
"""


class PaperTests(unittest.TestCase):
    def setUp(self):
        self.paper, = parse_feed(RSS, "https://example.org/journal.rss")

    def test_rss_and_atom_metadata(self):
        atom, = parse_feed(ATOM, "https://example.org/journal.atom")
        self.assertEqual(atom["authors"], ["A. Scientist"])
        self.assertIsNone(atom["published_at"])
        self.assertEqual(self.paper["published_at"], atom["updated_at"])
        self.assertEqual(atom["abstract"], "")
        self.assertEqual(self.paper["canonical"], "https://example.org/paper?a=1")
        self.assertEqual(self.paper["abstract"], "Water loss from soil.")
        self.assertEqual(self.paper["journal"], "Journal & Hydrology")

    def test_wiley_issue_description_does_not_hide_abstract(self):
        feed = RSS.replace(
            b"<description>Water loss from soil.</description>",
            b"<description>Water Resources Research, Volume 62, Issue 12, December 2026.</description>"
            b'<content:encoded xmlns:content="http://purl.org/rss/1.0/modules/content/">'
            b'<![CDATA[<h2>Abstract</h2><p>Water loss from soil.</p>]]></content:encoded>',
        )
        paper, = parse_feed(feed, "https://example.org/journal.rss")
        self.assertEqual(paper["abstract"], "Water loss from soil.")
        self.assertEqual(article_abstract({"summary": "Journal, Volume 62, Issue 12, December 2026."}), "")

    def test_empty_arxiv_channel_is_valid(self):
        feed = b"""<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0"><channel>
        <title>physics.ao-ph updates on arXiv.org</title>
        <link>https://rss.arxiv.org/rss/physics.ao-ph</link>
        <description>Daily announcements</description>
        <skipDays><day>Saturday</day><day>Sunday</day></skipDays>
        </channel></rss>"""
        self.assertEqual(parse_feed(feed, "https://rss.arxiv.org/rss/physics.ao-ph"), [])

    def test_doi_priority_and_search(self):
        atom, = parse_feed(ATOM, "https://example.net/journal.atom")
        self.assertEqual(identities(self.paper, "rss")[0], "doi:10.1234/abc")
        self.assertEqual(identities(self.paper, "rss")[0], identities(atom, "atom")[0])
        self.assertEqual(identities(self.paper, "rss")[1], "guid:rss\narticle-42")
        self.assertEqual(search_terms("https://doi.org/10.1234/ABC"), ["10.1234/abc"])
        self.assertEqual(search_terms("#Groundwater"), ["groundwater"])

    def test_time_window_and_initial_limit(self):
        now = datetime(2026, 12, 6, 12, tzinfo=UTC)
        state = {"first_check": now - timedelta(hours=1), "items": [
            {"id": str(i), "date": now - timedelta(hours=i), "undated": False} for i in range(6, 0, -1)
        ] + [
            {"id": "old", "date": now - timedelta(days=5), "undated": False},
            {"id": "future", "date": now + timedelta(days=1), "undated": False},
        ]}
        self.assertEqual(candidate_ids(state, {"added_at": now - timedelta(hours=2)}, now), ["1", "6", "5", "4"])

    def test_tag_validation(self):
        result = parse_analysis(json.dumps({
            **EXAMPLE, "title_zh": "水与气候", "summary": "评估土壤水分。",
            "tags": {"data": ["GRACE-FO", "#GRACEFO", "Unknown"], "domain": ["GRACE"], "topic": ["Drought"]},
            "suggested_tags": ["GRACEFO", "SnowpackDuration", "synthetic tag"],
        }), self.paper, load_vocab())
        self.assertEqual(result["tags"]["data"], ["GRACEFO"])
        self.assertEqual(result["tags"]["domain"], [])
        self.assertEqual(result["tags"]["topic"], ["Drought"])
        self.assertEqual(result["suggested_tags"], ["SnowpackDuration"])

    def test_invalid_json_and_type(self):
        with self.assertRaises(ValidationError):
            parse_analysis("{}", self.paper, load_vocab())
        with self.assertRaises(ValidationError):
            parse_analysis(json.dumps({**EXAMPLE, "title_zh": 123}), self.paper, load_vocab())

    def test_title_only_and_raw_fallback(self):
        atom, = parse_feed(ATOM, "https://example.org/journal.atom")
        result = parse_analysis(json.dumps({
            **EXAMPLE, "title_zh": "水与气候", "summary": "Unsupported claim",
            "methods": ["Unverified method"],
        }), atom, load_vocab())
        self.assertEqual(result["source_quality"], "title_only")
        self.assertEqual(result["methods"], [])
        self.assertNotIn("Unsupported claim", format_paper(atom, result))
        empty_summary = parse_analysis(json.dumps({**EXAMPLE, "title_zh": "水与气候"}), atom, load_vocab())
        self.assertEqual(empty_summary["source_quality"], "title_only")
        self.assertIn("Source abstract", format_paper(self.paper, None))
        self.assertIn("Water loss from soil.", format_paper(self.paper, None))

    def test_message_escapes_title_and_summary(self):
        paper = {**self.paper, "title": "<b>& title"}
        self.assertIn("&lt;b&gt;&amp; title", format_paper(paper, None))
        result = parse_analysis(json.dumps({
            **EXAMPLE, "title_zh": "水与气候", "summary": "<i>摘要</i>",
        }), paper, load_vocab())
        self.assertIn("&lt;i&gt;摘要&lt;/i&gt;", format_paper(paper, result))

    def test_url_and_update_validation(self):
        for url in ["file:///etc/passwd", "https://a@host.test/", "https://host.test:8443"]:
            with self.subTest(url=url), self.assertRaises(ValueError):
                web_url(url)
        self.assertEqual(Update.de_json({"update_id": 123}, None).update_id, 123)


class RouteTests(unittest.IsolatedAsyncioTestCase):
    async def test_deepseek_unreachable_uses_original_metadata(self):
        paper, = parse_feed(RSS, "https://example.org/journal.rss")
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            endpoint = f"https://127.0.0.1:{reserved.getsockname()[1]}"
            async with httpx.AsyncClient(timeout=1, trust_env=False) as client:
                provider = DeepSeek(client, "", "deepseek-flash", endpoint, "disabled")
                result = await provider.analyze(paper)
        self.assertIsNone(result)
        self.assertIn("Water loss from soil.", format_paper(paper, result))

    async def test_local_network_blocked(self):
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(resolver=PublicResolver())) as session:
            for host in ["127.0.0.1", "[::1]", "localhost", "2130706433"]:
                with self.subTest(host=host), self.assertRaises(ValueError):
                    await fetch_feed(session, f"http://{host}/")
        with self.assertRaises(ValueError):
            await PublicResolver().resolve("localhost", 80, socket.AF_UNSPEC)

    async def test_http_routes(self):
        os.environ["TELEGRAM_WEBHOOK_SECRET"] = "w" * 40
        os.environ["SCHEDULER_SECRET"] = "s" * 40
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            self.assertEqual((await client.get("/")).status_code, 200)
            self.assertEqual((await client.post("/webhook")).status_code, 403)
            response = await client.post("/trigger-daily", headers={"X-Scheduler-Secret": "w" * 40})
            self.assertEqual(response.status_code, 403)
            response = await client.post("/webhook", json={"update_id": "1"}, headers={
                "X-Telegram-Bot-Api-Secret-Token": "w" * 40,
            })
            self.assertEqual(response.status_code, 400)
