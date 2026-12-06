import asyncio
import json
import logging
import os
import re
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta
from secrets import compare_digest, randbelow
from time import monotonic

import aiohttp
import httpx
from fastapi import FastAPI, HTTPException, Request
from google.cloud import firestore
from google.cloud.firestore_v1.base_query import FieldFilter
from pydantic import BaseModel, ValidationError
from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup, LinkPreviewOptions, Update
from telegram.error import BadRequest, TelegramError
from telegram.request import HTTPXRequest

from ai import DeepSeek
from feeds import (
    PublicResolver, TransientFeedError, fetch_feed, format_paper, identities,
    normalize_doi, normalize_link, web_url,
)
from storage import (
    IO, change_subscription, claim, complete, digest, receipt, record_delivery,
    save_paper, search_query, subscriptions,
)

LOG = logging.getLogger(__name__)
HELP = (
    "/add URL  添加期刊 RSS\n/del URL  删除订阅\n/list  查看、暂停或恢复订阅\n"
    "/now  获取新论文\n/tags  查看标签数量\n/search  按标题词、DOI 或标签查找\n"
    "/saved  查看收藏\n/settings  设置流式预览\n/status  查看来源状态"
)
NO_PREVIEW = LinkPreviewOptions(is_disabled=True)
DOWNLOAD_ERRORS = (ValueError, KeyError, aiohttp.ClientError, TimeoutError, OSError, TransientFeedError)
WINDOW = timedelta(days=3)


class AnalysisBusy(Exception):
    pass


def secret(name):
    value = os.environ[name]
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,256}", value):
        raise ValueError(f"Invalid {name}")
    return value


def authorize(request, header, name):
    if not compare_digest(request.headers.get(header, "").encode(), secret(name).encode()):
        raise HTTPException(403)


def id_list(name):
    return {int(value.strip()) for value in os.getenv(name, "").split(",") if value.strip()}


def search_terms(value):
    doi = normalize_doi(value)
    return [doi] if doi else list(dict.fromkeys(re.findall(r"[^\W_]+", value.casefold())))


def candidate_ids(state, preference, now):
    cutoff = now - WINDOW
    added = preference.get("added_at")
    first_check = state.get("first_check")
    initial = []
    new = []
    for item in state.get("items", []):
        effective = item["date"]
        if not cutoff <= effective <= now:
            continue
        baseline = added and (
            effective <= added
            or (item["undated"] and first_check and added <= first_check == effective)
        )
        if baseline:
            initial.append(item["id"])
        else:
            new.append(item["id"])
    return new + initial[:3]


class Draft:
    def __init__(self, bot, chat_id, thread_id):
        self.bot = bot
        self.chat_id = chat_id
        self.thread_id = thread_id
        self.id = randbelow(2**31 - 1) + 1
        self.last = float("-inf")
        self.disabled = False

    async def __call__(self, text):
        if self.disabled or monotonic() - self.last < 3:
            return
        self.last = monotonic()
        try:
            async with asyncio.timeout(2):
                await self.bot.send_message_draft(
                    self.chat_id, self.id, text, message_thread_id=self.thread_id,
                )
        except (TelegramError, TimeoutError) as exc:
            self.disabled = True
            LOG.info("Telegram draft unavailable: %s", type(exc).__name__)


class Service:
    def __init__(self, db, bot, ai, feeds, allowed_users, allowed_chats):
        self.db = db
        self.bot = bot
        self.ai = ai
        self.feeds = feeds
        self.allowed_users = allowed_users
        self.allowed_chats = allowed_chats
        self.download_slots = asyncio.Semaphore(6)

    def chat_allowed(self, chat_id):
        return chat_id in (self.allowed_users if chat_id > 0 else self.allowed_chats)

    async def send(self, chat_id, text, **options):
        async with asyncio.timeout(8):
            await self.bot.send_message(chat_id, text, link_preview_options=NO_PREVIEW, **options)

    async def send_chunks(self, chat_id, text):
        for offset in range(0, len(text), 1800):
            await self.send(chat_id, text[offset:offset + 1800])

    async def refresh(self, url):
        ref = receipt(self.db, "feeds", url)
        state = (await ref.get(**IO)).to_dict() or {}
        now = datetime.now(UTC)
        if state.get("checked_at", now - WINDOW) > now - timedelta(seconds=20):
            return state, bool(state.get("error"))
        status = await claim(ref, 90)
        if status == "busy":
            return state, not bool(state.get("first_check"))
        state = (await ref.get(**IO)).to_dict() or {}
        try:
            async with asyncio.timeout(45), self.download_slots:
                try:
                    response = await fetch_feed(
                        self.feeds, url, state.get("validators"), state.get("validator_url"),
                    )
                except DOWNLOAD_ERRORS as exc:
                    LOG.warning("Feed %s failed: %s", ref.id[:12], type(exc).__name__)
                    await ref.set({"checked_at": now, "error": type(exc).__name__, "lease_until": now}, merge=True, **IO)
                    return state, True
                if response is None:
                    state.update(checked_at=now, error=None, lease_until=now)
                    await ref.set(state, **IO)
                    return state, False
                entries, validators, resolved = response
                indexed = {}
                existing = {item["key"]: item for item in state.get("items", [])}
                fresh = [paper for paper in entries if (
                    paper["updated_at"] is None or now - WINDOW <= paper["updated_at"] <= now
                )]
                for paper in fresh:
                    key = digest(identities(paper, url)[0])
                    if key in indexed:
                        continue
                    signature = digest(repr(paper))
                    if key in existing and existing[key].get("signature") == signature:
                        indexed[key] = existing[key]
                    else:
                        paper_id = await save_paper(self.db, paper, url, now)
                        indexed[key] = {
                            "key": key, "id": paper_id,
                            "date": paper["updated_at"] or existing.get(key, {}).get("date", now),
                            "undated": paper["updated_at"] is None, "signature": signature,
                        }
        except TimeoutError:
            await ref.set({"checked_at": now, "error": "TimeoutError", "lease_until": now}, merge=True, **IO)
            return state, True
        pending = dict(existing)
        pending.update(indexed)
        state = {
            "first_check": state.get("first_check", now), "checked_at": now, "error": None,
            "validators": validators, "validator_url": resolved, "lease_until": now,
            "items": sorted(
                pending.values(),
                key=lambda item: item["date"], reverse=True,
            )[:100],
        }
        await ref.set(state, **IO)
        return state, False

    async def enrich(self, paper_id, paper, draft):
        ref = self.db.collection("rss_bot_analysis").document(paper_id)
        state = (await ref.get(**IO)).to_dict() or {}
        now = datetime.now(UTC)
        if state.get("done"):
            return state.get("result"), True
        if state.get("retry_after", now) > now:
            return None, True
        status = await claim(ref, 90)
        if status == "done":
            return (await ref.get(**IO)).to_dict()["result"], True
        if status == "busy":
            current = (await ref.get(**IO)).to_dict() or {}
            if current.get("done") or current.get("retry_after", now) > now:
                return current.get("result"), True
            return None, False
        if draft:
            await draft("正在分析论文…")
        result = await self.ai.analyze(paper, draft)
        if result:
            batch = self.db.batch()
            batch.set(ref, {"done": True, "result": result})
            for tag in result["suggested_tags"]:
                candidate = self.db.collection("rss_bot_tag_candidates").document(tag)
                batch.set(candidate, {"count": firestore.Increment(1), "sample_paper": paper_id}, merge=True)
            await batch.commit(**IO)
        else:
            retry_at = now + timedelta(minutes=15)
            await ref.set({"retry_after": retry_at, "lease_until": retry_at}, **IO)
        return result, True

    async def deliver(self, user, paper_id, history, draft, thread_id):
        chat_id = int(user.id)
        paper = (await self.db.collection("rss_bot_papers").document(paper_id).get(**IO)).to_dict()
        if paper["canonical"] in history or paper["doi"] in history:
            return False
        old = receipt(self.db, "deliveries", f'{chat_id}\n{paper["url"]}')
        if ((await old.get(**IO)).to_dict() or {}).get("done"):
            return False
        ref = user.collection("papers").document(paper_id)
        status = await claim(ref, 100)
        if status != "claimed":
            return False
        async with asyncio.timeout(55):
            result, ready = await self.enrich(paper_id, paper, draft)
            if not ready:
                await ref.delete(**IO)
                raise AnalysisBusy("Another worker is analyzing the paper")
            buttons = InlineKeyboardMarkup([[
                InlineKeyboardButton("阅读原文", url=str(web_url(paper["url"]))),
                InlineKeyboardButton("收藏", callback_data=f"save:{paper_id}"),
            ]])
            await self.send(
                chat_id, format_paper(paper, result), parse_mode="HTML",
                reply_markup=buttons, message_thread_id=thread_id,
            )
            tags = [tag for values in result["tags"].values() for tag in values] if result else []
            terms = list(dict.fromkeys(
                search_terms(paper["title"]) + search_terms(paper["doi"]) + [tag.casefold() for tag in tags]
            ))
            await record_delivery(self.db, ref, paper, tags, terms)
        return True

    async def run(self, user, data, batch_cache=None, draft=None, thread_id=None):
        history = set()
        for link in data.get("sent_links") or []:
            if isinstance(link, str):
                try:
                    history.add(normalize_link(link))
                except ValueError:
                    pass
                doi = normalize_doi(link)
                if doi:
                    history.add(doi)
        active = [(url, pref) for url, pref in await subscriptions(user, data) if not pref.get("paused")]
        cache = {} if batch_cache is None else batch_cache
        missing = [url for url, _ in active if url not in cache]
        updates = await asyncio.gather(*(self.refresh(url) for url in missing), return_exceptions=True)
        cache.update(zip(missing, updates))
        ids = {}
        now = datetime.now(UTC)
        failed = 0
        for url, pref in active:
            outcome = cache[url]
            if isinstance(outcome, BaseException):
                LOG.warning("Feed refresh failed: %s", type(outcome).__name__)
                failed += 1
                continue
            state, has_error = outcome
            failed += has_error
            ids.update(dict.fromkeys(candidate_ids(state, pref, now)))
        sent = 0
        refs = [user.collection("papers").document(paper_id) for paper_id in ids]
        done = {doc.id async for doc in self.db.get_all(refs, **IO) if (doc.to_dict() or {}).get("done")} if refs else set()
        for paper_id in ids:
            if paper_id in done:
                continue
            try:
                sent += await self.deliver(user, paper_id, history, draft, thread_id)
            except Exception as exc:
                LOG.warning("Paper delivery failed: %s", type(exc).__name__)
                failed += 1
        return sent, failed

    async def menu(self, user, data, offset=0):
        entries = await subscriptions(user, data)
        rows = [
            [InlineKeyboardButton(
                f'{"恢复" if pref.get("paused") else "暂停"} {web_url(url).host if _valid_url(url) else url[:30]}',
                callback_data=f'{"resume" if pref.get("paused") else "pause"}:{digest(url)[:40]}',
            )]
            for url, pref in entries[offset:offset + 8]
        ]
        pagination = []
        if offset > 0:
            pagination.append(InlineKeyboardButton("上一页", callback_data=f"list:{max(0, offset - 8)}"))
        if offset + 8 < len(entries):
            pagination.append(InlineKeyboardButton("下一页", callback_data=f"list:{offset + 8}"))
        if pagination:
            rows.append(pagination)
        text = "\n".join(
            f'{i + 1}. {"[暂停] " if pref.get("paused") else ""}{url[:200]}'
            for i, (url, pref) in enumerate(entries[offset:offset + 8], offset)
        ) or "暂无订阅。"
        return text, InlineKeyboardMarkup(rows) if rows else None

    async def callback(self, query, user, data):
        action, _, key = (query.data or "").partition(":")
        if action == "save" and re.fullmatch(r"[a-f0-9]{48}", key):
            ref = user.collection("papers").document(key)
            if ((await ref.get(**IO)).to_dict() or {}).get("done"):
                await ref.update({"saved": True}, **IO)
                await query.answer("已收藏")
                return
        await query.answer()
        if action in {"pause", "resume"}:
            url = next((url for url in data.get("urls", []) if digest(url)[:40] == key), None)
            if url:
                await change_subscription(self.db.transaction(), user, url, action)
        if action in {"pause", "resume", "list"}:
            offset = min(int(key), 10000) if action == "list" and key.isdecimal() and len(key) <= 5 else 0
            text, markup = await self.menu(user, data, offset)
            await edit_menu(query, text, markup)
        elif action == "preview" and key in {"on", "off"}:
            await user.set({"settings": {"stream_preview": key == "on"}}, merge=True, **IO)
            await edit_menu(query, "流式预览已开启。" if key == "on" else "流式预览已关闭。", None)

    async def handle(self, update):
        chat = update.effective_chat
        actor = update.effective_user
        if not chat or not actor or actor.id not in self.allowed_users or not self.chat_allowed(chat.id):
            if update.callback_query:
                await update.callback_query.answer()
            return
        query = update.callback_query
        message = update.message
        if not query and (
            not message or not message.text or not message.entities
            or message.entities[0].offset != 0 or message.entities[0].type != "bot_command"
        ):
            return
        user = self.db.collection("users").document(str(chat.id))
        if query:
            await self.callback(query, user, (await user.get(**IO)).to_dict() or {})
            return
        head, *tail = message.text.split(maxsplit=1)
        command, _, target = head.lower().partition("@")
        args = tail[0].strip() if tail else ""
        if target and target != self.bot.username.lower():
            return
        if command in {"/start", "/help"}:
            await self.send(chat.id, HELP)
        elif command in {"/add", "/del"}:
            if len(args.split()) != 1 or (command == "/add" and not _valid_url(args)):
                await self.send(chat.id, f"用法 {command} URL")
                return
            outcome = await change_subscription(
                self.db.transaction(), user, args, "add" if command == "/add" else "delete",
            )
            replies = {"already": "已订阅该来源。", "limit": "订阅数已达到 50 个。", "missing": "未找到订阅。"}
            await self.send(chat.id, replies.get(outcome, "已订阅。" if command == "/add" else "已删除。"))
        elif command in {"/list", "/now", "/settings", "/status"}:
            data = (await user.get(**IO)).to_dict() or {}
            if command == "/list":
                text, markup = await self.menu(user, data)
                await self.send(chat.id, text, reply_markup=markup)
            elif command == "/status":
                await self.status(user, data)
            elif command == "/settings":
                keyboard = InlineKeyboardMarkup([[
                    InlineKeyboardButton("开启", callback_data="preview:on"),
                    InlineKeyboardButton("关闭", callback_data="preview:off"),
                ]])
                enabled = (data.get("settings") or {}).get("stream_preview", True)
                await self.send(chat.id, f'私聊流式预览 {"开启" if enabled else "关闭"}。', reply_markup=keyboard)
            elif not data.get("urls"):
                await self.send(chat.id, "请先订阅期刊 RSS。")
            else:
                thread = message.message_thread_id if message.is_topic_message else None
                enabled = (data.get("settings") or {}).get("stream_preview", True)
                draft = Draft(self.bot, chat.id, thread) if enabled and chat.type == "private" else None
                if draft:
                    await draft("正在检查期刊订阅…")
                try:
                    async with asyncio.timeout(70):
                        sent, failed = await self.run(user, data, draft=draft, thread_id=thread)
                except TimeoutError:
                    LOG.info("Manual update reached its deadline")
                    await self.send(chat.id, "已到本次处理时间上限。可稍后继续获取。", message_thread_id=thread)
                else:
                    LOG.info("Manual update: sent=%d failures=%d", sent, failed)
                    await self.send(chat.id, f"发送 {sent} 篇，失败 {failed} 项。", message_thread_id=thread)
        elif command in {"/search", "/saved", "/tags"}:
            await self.library(user, command, args)

    async def status(self, user, data):
        active = await subscriptions(user, data)
        refs = [receipt(self.db, "feeds", url) for url, _ in active]
        states = {doc.id: doc.to_dict() or {} async for doc in self.db.get_all(refs, **IO)} if refs else {}
        lines = []
        for (url, pref), ref in zip(active, refs):
            state = states.get(ref.id, {})
            checked = state.get("checked_at")
            status = "已暂停" if pref.get("paused") else state.get("error") or ("正常" if checked else "未检查")
            lines.append(f'{url[:160]}\n{status}' + (checked.strftime(" · %m-%d %H:%M UTC") if checked else ""))
        await self.send_chunks(int(user.id), "\n\n".join(lines) or "暂无订阅。")

    async def library(self, user, command, args):
        chat_id = int(user.id)
        if command == "/tags":
            tags = user.collection("tag_counts").order_by("count", direction=firestore.Query.DESCENDING).limit(80)
            lines = [f'#{doc.id}  {doc.get("count")}' async for doc in tags.stream(**IO)]
            await self.send_chunks(chat_id, "\n".join(lines) or "暂无标签。")
            return
        if command == "/saved":
            offset = int(args) if args.isdecimal() and len(args) <= 4 else 0
            query = user.collection("papers").where(filter=FieldFilter("saved", "==", True))
            docs = await query.offset(offset).limit(11).get(**IO)
            rows = [doc.to_dict() for doc in docs[:10]]
            more = f"\n\n下一页 /saved {offset + 10}" if len(docs) > 10 else ""
        else:
            terms = search_terms(args)[:12]
            if not terms:
                await self.send(chat_id, "用法 /search 标题关键词、DOI 或标签")
                return
            rows = []
            async for doc in search_query(user, terms).stream(**IO):
                data = doc.to_dict()
                if all(term in data["terms"] for term in terms):
                    rows.append(data)
                    if len(rows) == 10:
                        break
            more = ""
        text = "\n\n".join(f'{item["title"][:160]}\n{item["url"][:300]}' for item in rows) or "没有符合条件的文献。"
        await self.send_chunks(chat_id, text + more)


def _valid_url(url):
    try:
        web_url(url)
    except ValueError:
        return False
    return True


async def edit_menu(query, text, markup):
    try:
        await query.edit_message_text(text, reply_markup=markup)
    except BadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise


@asynccontextmanager
async def lifespan(application):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    if secret("TELEGRAM_WEBHOOK_SECRET") == secret("SCHEDULER_SECRET"):
        raise ValueError("Webhook and Scheduler require different secrets")
    users = id_list("TELEGRAM_ALLOWED_USER_IDS")
    if not users or any(user_id <= 0 for user_id in users):
        raise ValueError("TELEGRAM_ALLOWED_USER_IDS requires positive Telegram user IDs")
    chats = id_list("TELEGRAM_ALLOWED_CHAT_IDS")
    db = firestore.AsyncClient(
        project=os.getenv("GOOGLE_CLOUD_PROJECT"), database=os.getenv("FIRESTORE_DATABASE", "(default)"),
    )
    bot = Bot(
        token=os.environ["TELEGRAM_BOT_TOKEN"],
        request=HTTPXRequest(connect_timeout=4, read_timeout=5, write_timeout=5),
    )
    async with AsyncExitStack() as stack:
        ai_http = await stack.enter_async_context(httpx.AsyncClient(timeout=12, trust_env=False))
        ai = DeepSeek(
            ai_http, os.environ["DEEPSEEK_API_KEY"], os.getenv("DEEPSEEK_MODEL", "deepseek-flash"),
            os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com"),
            os.getenv("DEEPSEEK_THINKING", "disabled"),
        )
        try:
            await stack.enter_async_context(bot)
        except Exception as exc:
            raise RuntimeError(f"Telegram initialization failed: {type(exc).__name__}") from None
        rss = await stack.enter_async_context(aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(resolver=PublicResolver(), limit=10),
            cookie_jar=aiohttp.DummyCookieJar(),
            headers={"User-Agent": "AcademicRSSBot/1.0"},
        ))
        application.state.service = Service(db, bot, ai, rss, users, chats)
        yield


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)


@app.get("/")
async def health():
    return {"status": "ok"}


class Envelope(BaseModel):
    update_id: int


@app.post("/webhook")
async def webhook(request: Request):
    authorize(request, "X-Telegram-Bot-Api-Secret-Token", "TELEGRAM_WEBHOOK_SECRET")
    content = bytearray()
    async for chunk in request.stream():
        content.extend(chunk)
        if len(content) > 1024 * 1024:
            raise HTTPException(413)
    try:
        payload = json.loads(content)
        envelope = Envelope.model_validate(payload, strict=True)
    except (ValidationError, ValueError):
        raise HTTPException(400) from None
    service = request.app.state.service
    ref = receipt(service.db, "updates", f"{service.bot.id}:{envelope.update_id}")
    try:
        async with asyncio.timeout(95):
            status = await claim(ref, 120)
            if status == "busy":
                raise HTTPException(503)
            if status == "claimed":
                await service.handle(Update.de_json(payload, service.bot))
                await complete(ref, days=7)
    except HTTPException:
        raise
    except Exception as exc:
        LOG.warning("Telegram update failed: %s", type(exc).__name__)
        raise HTTPException(503) from None
    return {"status": "ok"}


@app.post("/trigger-daily")
async def daily(request: Request):
    authorize(request, "X-Scheduler-Secret", "SCHEDULER_SECRET")
    service = request.app.state.service
    sent = failures = 0
    cache = {}
    try:
        async with asyncio.timeout(540):
            for chat_id in service.allowed_users | service.allowed_chats:
                if not service.chat_allowed(chat_id):
                    continue
                user = service.db.collection("users").document(str(chat_id))
                data = (await user.get(**IO)).to_dict() or {}
                if data.get("urls"):
                    delivered, failed = await service.run(user, data, batch_cache=cache)
                    sent += delivered
                    failures += failed
    except Exception as exc:
        LOG.warning("Scheduled run failed: %s", type(exc).__name__)
        raise HTTPException(503) from None
    LOG.info("Scheduled run: sent=%d failures=%d", sent, failures)
    if failures:
        raise HTTPException(503, detail={"sent": sent, "failures": failures})
    return {"sent": sent, "failures": failures}
