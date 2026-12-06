import asyncio
from datetime import UTC, datetime, timedelta
from hashlib import sha256

from google.api_core.exceptions import AlreadyExists, FailedPrecondition, NotFound
from google.cloud import firestore
from google.cloud.firestore_v1 import LastUpdateOption
from google.cloud.firestore_v1.base_query import FieldFilter

from feeds import ISSUE_DESCRIPTION, identities

IO = {"timeout": 5, "retry": None}


def digest(key):
    return sha256(key.encode()).hexdigest()


async def claim(ref, seconds):
    for _ in range(3):
        record = await ref.get(**IO)
        data = record.to_dict() or {}
        now = datetime.now(UTC)
        if data.get("done"):
            return "done"
        if data.get("lease_until", now) > now:
            return "busy"
        lease = {"lease_until": now + timedelta(seconds=seconds)}
        try:
            if record.exists:
                await ref.update(lease, option=LastUpdateOption(record.update_time), **IO)
            else:
                await ref.create(lease, **IO)
        except (AlreadyExists, FailedPrecondition, NotFound):
            continue
        return "claimed"
    return "busy"


def receipt(db, category, key):
    return db.collection(f"rss_bot_{category}").document(digest(key))


async def complete(ref, days=None):
    data = {"done": True}
    if days:
        data["expires_at"] = datetime.now(UTC) + timedelta(days=days)
    await ref.set(data, **IO)


async def save_paper(db, paper, source, seen_at):
    keys = identities(paper, source)
    aliases = [receipt(db, "paper_keys", key) for key in keys]
    for _ in range(4):
        existing = [record.to_dict() for record in await asyncio.gather(*(alias.get(**IO) for alias in aliases))]
        matches = [row["paper_id"] for row in existing if row]
        # 已登记的 DOI 优先。不同 DOI 即使共用链接也各自保留。
        paper_id = matches[0] if matches else digest(keys[0])[:48]
        ref = db.collection("rss_bot_papers").document(paper_id)
        snapshot = await ref.get(**IO)
        stored = snapshot.to_dict() or {}
        if paper["doi"] and stored.get("doi") and paper["doi"] != stored["doi"]:
            paper_id = digest(keys[0])[:48]
            ref = db.collection("rss_bot_papers").document(paper_id)
            snapshot = await ref.get(**IO)
            stored = snapshot.to_dict() or {}
        batch = db.batch()
        for alias, previous in zip(aliases, existing):
            if previous is None:
                batch.create(alias, {"paper_id": paper_id})
        missing = {key: val for key, val in paper.items() if val and not stored.get(key)}
        if paper["abstract"] and ISSUE_DESCRIPTION.fullmatch(stored.get("abstract") or ""):
            missing["abstract"] = paper["abstract"]
        if not snapshot.exists:
            batch.create(ref, {**paper, "first_seen": seen_at})
        elif missing:
            batch.update(ref, missing, option=LastUpdateOption(snapshot.update_time))
        try:
            await batch.commit(**IO)
        except (AlreadyExists, FailedPrecondition, NotFound):
            continue
        return paper_id
    raise RuntimeError("Concurrent paper writes exceeded retry limit")


@firestore.async_transactional
async def change_subscription(transaction, user, url, action):
    snapshot = (await user.get(transaction=transaction, **IO)).to_dict() or {}
    urls = snapshot.get("urls") or []
    ref = user.collection("subscriptions").document(digest(url))
    if action == "add":
        if url in urls:
            return "already"
        if len(urls) >= 50:
            return "limit"
        transaction.set(user, {"urls": firestore.ArrayUnion([url])}, merge=True)
        transaction.set(ref, {"added_at": datetime.now(UTC), "paused": False})
    elif url not in urls:
        return "missing"
    elif action == "delete":
        transaction.set(user, {"urls": firestore.ArrayRemove([url])}, merge=True)
        transaction.delete(ref)
    else:
        transaction.set(ref, {"paused": action == "pause"}, merge=True)
    return "ok"


async def subscriptions(user, data):
    settings = {doc.id: doc.to_dict() async for doc in user.collection("subscriptions").stream(**IO)}
    return [(url, settings.get(digest(url), {})) for url in dict.fromkeys(data.get("urls") or [])]


async def record_delivery(db, ref, paper, tags, terms):
    async with asyncio.timeout(8):
        batch = db.batch()
        batch.set(ref, {
            "done": True, "saved": False, "sent_at": datetime.now(UTC),
            "title": paper["title"], "url": paper["url"], "doi": paper["doi"],
            "terms": terms,
        })
        for tag in tags:
            batch.set(ref.parent.parent.collection("tag_counts").document(tag), {
                "count": firestore.Increment(1),
            }, merge=True)
        await batch.commit(**IO)


def search_query(user, terms):
    items = user.collection("papers")
    return items.where(filter=FieldFilter("terms", "array_contains", terms[0]))
