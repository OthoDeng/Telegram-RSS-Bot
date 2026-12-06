import asyncio
import ipaddress
import re
import socket
from calendar import timegm
from datetime import UTC, datetime
from html import escape

import aiohttp
import feedparser
from aiohttp.abc import AbstractResolver
from bs4 import BeautifulSoup
from yarl import URL

MAX_FEED_BYTES = 2 * 1024 * 1024
DOI = re.compile(r"^(?:doi:\s*|https?://(?:dx\.)?doi\.org/)?(10\.\d{4,9}/[^\s]+)$", re.I)
ADMIN = re.compile(
    r"^(?:call for (?:papers|proposals)|editorial board|announcement|author guidelines|"
    r"table of contents|masthead|submission guidelines)\b", re.I,
)
TRACKERS = {"fbclid", "gclid", "mc_cid", "mc_eid"}
ISSUE_DESCRIPTION = re.compile(r"^[^\n]+,\s*Volume\s+\d+\s*,\s*Issue\s+[^,]+(?:,\s*[^,]+)?\.?$", re.I)
ABSTRACT_HEADING = re.compile(r"^Abstract(?:\s+|:\s*)", re.I)


def web_url(value):
    url = URL(value)
    if (
        len(value) > 2048 or any(ord(char) < 32 for char in value)
        or url.scheme not in {"http", "https"} or not url.host
        or url.user is not None or url.port not in {80, 443}
    ):
        raise ValueError("Invalid HTTP URL")
    return url


def normalize_link(value):
    url = web_url(value)
    return str(url.with_fragment(None).with_query(sorted(
        (key, val) for key, val in url.query.items()
        if not key.lower().startswith("utm_") and key.lower() not in TRACKERS
    )))


def normalize_doi(value):
    value = value.strip()
    if value.lower().startswith(("https://doi.org/", "http://doi.org/", "https://dx.doi.org/", "http://dx.doi.org/")):
        value = URL(value).path.lstrip("/")
    match = DOI.fullmatch(value)
    return match[1].lower() if match and len(match[1]) <= 255 else ""


def public_address(host):
    address = ipaddress.ip_address(host)
    if address.version == 6:
        if address.ipv4_mapped:
            address = address.ipv4_mapped
        elif address not in ipaddress.ip_network("2000::/3") or address.sixtofour or address.teredo:
            raise ValueError("Unsupported IPv6 address")
    if not address.is_global or address.is_multicast or address.is_reserved:
        raise ValueError("Non-public address")


class PublicResolver(AbstractResolver):
    async def resolve(self, host, port=0, family=socket.AF_UNSPEC):
        records = await asyncio.get_running_loop().getaddrinfo(
            host, port, family=family, type=socket.SOCK_STREAM,
        )
        results = []
        for kind, _, protocol, _, address in records:
            public_address(address[0])
            results.append(dict(
                hostname=host, host=address[0], port=port, family=kind,
                proto=protocol, flags=socket.AI_NUMERICHOST,
            ))
        return results

    async def close(self):
        pass


class TransientFeedError(Exception):
    pass


async def fetch_feed(session, value, validators=None, validator_url=None):
    async with asyncio.timeout(14):
        for attempt in range(2):
            try:
                async with asyncio.timeout(6):
                    return await download(session, value, validators or {}, validator_url)
            except (TransientFeedError, aiohttp.ClientConnectionError, TimeoutError):
                if attempt:
                    raise
                await asyncio.sleep(0.3)


async def download(session, value, validators, validator_url):
    url = web_url(value)
    for _ in range(5):
        # 数字地址可能绕过 DNS 解析器。
        if aiohttp.helpers.is_ip_address(url.raw_host):
            public_address(url.raw_host)
        headers = validators if str(url) == validator_url else {}
        async with session.get(url, headers=headers, allow_redirects=False) as response:
            if response.status in {301, 302, 303, 307, 308}:
                url = web_url(str(url.join(URL(response.headers["Location"]))))
                continue
            if response.status == 304 and headers:
                return None
            if response.status == 429 or response.status >= 500:
                raise TransientFeedError("Temporary HTTP error")
            if response.status != 200:
                raise ValueError("Unexpected HTTP status")
            data = bytearray()
            async for chunk in response.content.iter_chunked(65536):
                data.extend(chunk)
                if len(data) > MAX_FEED_BYTES:
                    raise ValueError("Feed exceeds size limit")
            feed = await asyncio.to_thread(
                parse_feed, bytes(data), str(url),
                response.headers.get("Content-Type", "application/xml"),
            )
            validators = {
                outgoing: response.headers[incoming]
                for incoming, outgoing in (("ETag", "If-None-Match"), ("Last-Modified", "If-Modified-Since"))
                if incoming in response.headers and len(response.headers[incoming]) <= 512
            }
            return feed, validators, str(url)
    raise ValueError("Too many redirects")


def plain_html(value):
    return BeautifulSoup(value, "html.parser").get_text(" ", strip=True)


def article_abstract(entry):
    summary = plain_html(entry.get("summary") or "")
    content = [plain_html(item.get("value", "")) for item in entry.get("content", [])]
    for text in content:
        if ABSTRACT_HEADING.match(text):
            return ABSTRACT_HEADING.sub("", text, count=1).strip()
    for text in (summary, plain_html(entry.get("prism_teaser") or ""), *content):
        if text and not ISSUE_DESCRIPTION.fullmatch(text):
            return ABSTRACT_HEADING.sub("", text, count=1).strip()
    return ""


def parse_feed(body, url, content_type="application/xml"):
    feed = feedparser.parse(body, response_headers={
        "content-location": url, "content-type": content_type,
    })
    if not feed.version or (feed.bozo and not feed.entries):
        raise ValueError("Invalid RSS or Atom feed")
    papers = []
    journal = plain_html(feed.feed.get("title", ""))[:200]
    for entry in feed.entries[:80]:
        title = plain_html(entry.get("title", ""))[:500]
        article_type = plain_html(entry.get("dc_type") or entry.get("type") or "")[:80]
        if not title or ADMIN.match(title) or article_type.lower() in {"announcement", "masthead", "call for papers"}:
            continue
        guid = entry.get("id", "")[:2048]
        link = entry.get("link") or ""
        identifiers = [
            entry.get("prism_doi", ""), entry.get("dc_identifier", ""),
            entry.get("doi", ""), guid, link,
        ]
        doi = next((doi for item in identifiers if isinstance(item, str) and (doi := normalize_doi(item))), "")
        if not link and doi:
            link = str(URL.build(scheme="https", host="doi.org", path=f"/{doi}"))
        try:
            canonical = normalize_link(link)
        except ValueError:
            continue
        date = entry.get("published_parsed") or entry.get("prism_publicationdate_parsed")
        updated = date or entry.get("updated_parsed")
        authors = [plain_html(person.get("name", ""))[:100] for person in entry.get("authors", [])[:24]]
        papers.append({
            "title": title, "abstract": article_abstract(entry)[:6000],
            "authors": [name for name in authors if name], "journal": journal,
            "doi": doi, "guid": guid, "url": link, "canonical": canonical,
            "published_at": datetime.fromtimestamp(timegm(date), UTC) if date else None,
            "updated_at": datetime.fromtimestamp(timegm(updated), UTC) if updated else None,
            "article_type": article_type,
        })
    return papers


def identities(paper, source):
    keys = []
    if paper["doi"]:
        keys.append(f'doi:{paper["doi"]}')
    if paper["guid"]:
        keys.append(f'guid:{source}\n{paper["guid"]}')
    keys.append(f'url:{paper["canonical"]}')
    return keys


def format_paper(paper, result):
    def safe(value, limit):
        return escape(value[:limit])

    lines = []
    if paper["journal"]:
        lines.append(f'<b>{safe(paper["journal"], 180)}</b>')
    lines.append(f'<b>{safe(paper["title"], 450)}</b>')
    if result:
        lines.append(safe(result["title_zh"], 220))
        lines.append("<b>TL;DR</b>\n" + safe(result["summary"], 700))
        if result["research_question"] and result["source_quality"] == "abstract":
            lines.append("研究问题 " + safe(result["research_question"], 200))
        methods_data = result["methods"] + result["datasets"]
        if methods_data:
            lines.append("<b>Methods &amp; Data</b>\n" + safe(" · ".join(methods_data), 280))
        tags = [f"#{tag}" for values in result["tags"].values() for tag in values]
        if tags:
            lines.append(" ".join(tags))
        if result["source_quality"] == "title_only":
            lines.append("仅基于标题分类")
    elif paper["abstract"]:
        lines.append("<b>Source abstract</b>\n" + safe(paper["abstract"], 850))
    else:
        lines.append("来源未提供摘要")
    if paper["authors"]:
        lines.append(safe(", ".join(paper["authors"]), 220))
    date = paper["published_at"]
    footer = [date.date().isoformat() if date else "", paper["doi"], paper["article_type"]]
    if any(footer):
        lines.append(safe(" · ".join(filter(None, footer)), 330))
    return "\n\n".join(lines)
