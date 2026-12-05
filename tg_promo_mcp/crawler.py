"""Bounded, resumable discovery of channels and groups via public links."""

from __future__ import annotations

import asyncio
import os
import sqlite3
import time
import uuid
from contextlib import AsyncExitStack, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterator

from telethon import errors, functions, types, utils

from .auth import authorized_client
from .config import Config
from .service import entity_kind
from .traces import activity, normalize_locator, people, public_links, sample, traces

MAX_BATCH = 5
MAX_KEYWORDS = 10
KEYWORD_SEARCH_LIMIT = 10  # contacts.Search results per keyword.
KEYWORD_MESSAGE_LIMIT = 20  # Global message search hits per keyword.
MAX_IN_CALL_WAIT = 30  # Longer waits go back to the agent as state "wait".
IN_CALL_WAIT_BUDGET = 60  # Total sleep per call, so one call cannot hang for long.
STALE_RATING_SECONDS = 900  # An unrated visit older than this is visited again.


def _username_locators(entity: Any) -> set[str]:
    username = getattr(entity, "username", None)
    return {"@" + username.lower()} if username else set()


def _chat_locator(entity: Any) -> str | None:
    """@username or numeric peer id of a channel or group; None for anything else."""
    try:
        entity_kind(entity)
    except ValueError:
        return None
    if getattr(entity, "username", None):
        return "@" + entity.username.lower()
    return str(utils.get_peer_id(entity))


async def _keyword_seeds(client: Any, keywords: list[str], limit: int) -> list[str]:
    """Chats found by public search and by global search in the user's own chats."""
    per_keyword: list[list[str]] = []
    for kw in keywords:
        result = await client(functions.contacts.SearchRequest(q=kw, limit=KEYWORD_SEARCH_LIMIT))
        chats = list(result.chats)
        async for msg in client.iter_messages(None, search=kw, limit=KEYWORD_MESSAGE_LIMIT):
            chats.append(msg.chat if getattr(msg, "chat", None) is not None
                         else await msg.get_chat())
        per_keyword.append([loc for loc in map(_chat_locator, chats) if loc])
    # Take keywords in turn, so one broad keyword cannot fill every seed slot.
    found: list[str] = []
    for rank in range(max(map(len, per_keyword), default=0)):
        for locators in per_keyword:
            if rank < len(locators) and locators[rank] not in found:
                found.append(locators[rank])
    return found[:limit]


class CrawlStore:
    def __init__(self, path: Path):
        self.path = path
        old_mask = os.umask(0o077)
        try:
            with self._db() as db:
                db.executescript("""
                    CREATE TABLE IF NOT EXISTS crawls (
                        id TEXT PRIMARY KEY, status TEXT NOT NULL,
                        created_at INTEGER NOT NULL, max_depth INTEGER NOT NULL,
                        max_nodes INTEGER NOT NULL, recent_limit INTEGER NOT NULL,
                        include_recommendations INTEGER NOT NULL DEFAULT 1,
                        next_allowed_at INTEGER NOT NULL DEFAULT 0
                    );
                    CREATE TABLE IF NOT EXISTS crawl_nodes (
                        crawl_id TEXT NOT NULL, locator TEXT NOT NULL,
                        depth INTEGER NOT NULL, status TEXT NOT NULL,
                        peer_id INTEGER, title TEXT, username TEXT, kind TEXT,
                        about TEXT, participants_count INTEGER,
                        error TEXT, started_at INTEGER,
                        PRIMARY KEY(crawl_id, locator)
                    );
                    CREATE TABLE IF NOT EXISTS crawl_edges (
                        crawl_id TEXT NOT NULL, source TEXT NOT NULL,
                        destination TEXT NOT NULL, via TEXT NOT NULL,
                        message_id INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY(crawl_id, source, destination, via, message_id)
                    );
                    CREATE TABLE IF NOT EXISTS crawl_candidates (
                        crawl_id TEXT NOT NULL, source TEXT NOT NULL,
                        destination TEXT NOT NULL, via TEXT NOT NULL,
                        message_id INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY(crawl_id, source, destination, via, message_id)
                    );
                """)
                self._migrate(db)
        finally:
            os.umask(old_mask)

    @staticmethod
    def _migrate(db: sqlite3.Connection) -> None:
        """Add columns introduced after the first release to existing databases."""
        wanted = {
            "crawls": [("topic", "TEXT"),
                       ("min_score", "INTEGER NOT NULL DEFAULT 6"),
                       ("sample_size", "INTEGER NOT NULL DEFAULT 15")],
            "crawl_nodes": [("score", "INTEGER"), ("reason", "TEXT"),
                            ("visited_at", "INTEGER"), ("discussion_peer_id", "INTEGER"),
                            ("messages_7d", "INTEGER"), ("last_message_at", "INTEGER")],
        }
        for table, columns in wanted.items():
            have = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
            for name, ddl in columns:
                if name not in have:
                    db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")

    @contextmanager
    def _db(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def start(self, seeds: list[str], max_depth: int, max_nodes: int,
              recent_limit: int, include_recommendations: bool = True, *,
              topic: str | None = None, min_score: int = 6, sample_size: int = 15) -> str:
        if topic is not None:
            topic = topic.strip()
            if not 1 <= len(topic) <= 500:
                raise ValueError("topic must be 1–500 characters")
            if not 0 <= min_score <= 10:
                raise ValueError("min_score must be between 0 and 10")
            if not 1 <= sample_size <= 30:
                raise ValueError("sample_size must be between 1 and 30")
        if not 0 <= max_depth <= 3 or not 1 <= max_nodes <= 100:
            raise ValueError("max_depth: 0–3; max_nodes: 1–100")
        if not 1 <= recent_limit <= 10:
            raise ValueError("recent_limit must be between 1 and 10")
        seeds = list(dict.fromkeys(normalize_locator(s) for s in seeds))
        if not seeds or len(seeds) > max_nodes:
            raise ValueError("Provide 1 to max_nodes seed chats")
        crawl_id = uuid.uuid4().hex[:12]
        with self._db() as db:
            db.execute("""INSERT INTO crawls(id, status, created_at, max_depth, max_nodes,
                recent_limit, include_recommendations, topic, min_score, sample_size)
                VALUES (?, 'running', ?, ?, ?, ?, ?, ?, ?, ?)""",
                (crawl_id, int(time.time()), max_depth, max_nodes, recent_limit,
                 int(include_recommendations), topic, min_score, sample_size))
            db.executemany("""INSERT INTO crawl_nodes(crawl_id, locator, depth, status)
                VALUES (?, ?, 0, 'pending')""", [(crawl_id, s) for s in seeds])
        return crawl_id

    def claim(self, crawl_id: str, max_unrated: int | None = None) -> dict[str, Any]:
        now = int(time.time())
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            crawl = db.execute("SELECT * FROM crawls WHERE id=?", (crawl_id,)).fetchone()
            if crawl is None:
                raise ValueError("Crawl not found")
            if crawl["status"] != "running":
                return {"state": crawl["status"]}
            topic_mode = crawl["topic"] is not None
            if topic_mode:
                # A rating that never came (agent gone) must not block the crawl forever.
                db.execute("""UPDATE crawl_nodes SET status='pending', visited_at=NULL
                    WHERE crawl_id=? AND status='awaiting_rating' AND visited_at<?""",
                    (crawl_id, now - STALE_RATING_SECONDS))
                rows = db.execute(
                    "SELECT locator, visited_at FROM crawl_nodes WHERE crawl_id=? "
                    "AND status='awaiting_rating' ORDER BY visited_at, locator",
                    (crawl_id,)).fetchall()
                unrated = [r["locator"] for r in rows]
                has_pending = db.execute("SELECT 1 FROM crawl_nodes WHERE crawl_id=? "
                                         "AND status='pending'", (crawl_id,)).fetchone()
                if unrated and ((max_unrated is not None and len(unrated) >= max_unrated)
                                or not has_pending):
                    # When the oldest unrated chat goes stale and can be visited again.
                    stale_in = rows[0]["visited_at"] + STALE_RATING_SECONDS - now
                    return {"state": "needs_rating", "locators": unrated,
                            "retry_after_seconds": max(1, stale_in)}
            if now < crawl["next_allowed_at"]:
                return {"state": "wait", "retry_after_seconds": crawl["next_allowed_at"] - now}
            # A crashed process may have been inspecting a node. Mark it for review.
            db.execute("""UPDATE crawl_nodes SET status='error', error='Worker interrupted'
                WHERE crawl_id=? AND status='visiting' AND started_at<?""",
                (crawl_id, now - 300))
            node = db.execute("""SELECT * FROM crawl_nodes WHERE crawl_id=? AND status='pending'
                ORDER BY depth, rowid LIMIT 1""", (crawl_id,)).fetchone()
            if node is None:
                visiting = db.execute("SELECT 1 FROM crawl_nodes WHERE crawl_id=? AND status='visiting'",
                                      (crawl_id,)).fetchone()
                if visiting:
                    return {"state": "wait", "retry_after_seconds": 5}
                db.execute("UPDATE crawls SET status='done' WHERE id=?", (crawl_id,))
                return {"state": "done"}
            db.execute("""UPDATE crawl_nodes SET status='visiting', started_at=?
                WHERE crawl_id=? AND locator=?""", (now, crawl_id, node["locator"]))
            db.execute("UPDATE crawls SET next_allowed_at=? WHERE id=?", (now + 2, crawl_id))
            result = {"state": "node", **dict(node), "recent_limit": crawl["recent_limit"],
                      "include_recommendations": bool(crawl["include_recommendations"])}
            if topic_mode:
                result.update(topic=crawl["topic"], sample_size=crawl["sample_size"])
            return result

    def settings(self, crawl_id: str) -> dict[str, Any]:
        with self._db() as db:
            crawl = db.execute("SELECT topic, min_score FROM crawls WHERE id=?",
                               (crawl_id,)).fetchone()
            if crawl is None:
                raise ValueError("Crawl not found")
            return dict(crawl)

    def has_ready_node(self, crawl_id: str) -> bool:
        """True if claim() would hand out a node now (no state is changed)."""
        with self._db() as db:
            crawl = db.execute("SELECT status, next_allowed_at FROM crawls WHERE id=?",
                               (crawl_id,)).fetchone()
            if crawl is None or crawl["status"] != "running" \
                    or int(time.time()) < crawl["next_allowed_at"]:
                return False
            return db.execute("""SELECT 1 FROM crawl_nodes WHERE crawl_id=?
                AND status='pending' LIMIT 1""", (crawl_id,)).fetchone() is not None

    def postpone(self, crawl_id: str, locator: str, seconds: int) -> None:
        with self._db() as db:
            db.execute("UPDATE crawl_nodes SET status='pending', started_at=NULL "
                       "WHERE crawl_id=? AND locator=? AND status='visiting'",
                       (crawl_id, locator))
            db.execute("UPDATE crawls SET next_allowed_at=? WHERE id=?",
                       (int(time.time()) + max(1, seconds), crawl_id))

    def finish(self, crawl_id: str, locator: str, *, status: str,
               metadata: dict[str, Any] | None = None,
               links: list[tuple[str, str, int]] | None = None,
               error: str | None = None) -> int:
        metadata = metadata or {}
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            crawl = db.execute("SELECT max_nodes, max_depth FROM crawls WHERE id=?",
                               (crawl_id,)).fetchone()
            node = db.execute("SELECT depth FROM crawl_nodes WHERE crawl_id=? AND locator=?",
                              (crawl_id, locator)).fetchone()
            if not crawl or not node:
                raise ValueError("Unknown crawl node")
            db.execute("""UPDATE crawl_nodes SET status=?, peer_id=?, title=?, username=?,
                kind=?, about=?, participants_count=?, error=?
                WHERE crawl_id=? AND locator=?""",
                (status, metadata.get("peer_id"), metadata.get("title"),
                 metadata.get("username"), metadata.get("kind"),
                 metadata.get("about", "")[:600], metadata.get("participants_count"),
                 error[:300] if error else None, crawl_id, locator))
            added = 0
            for destination, via, message_id in (links or [])[:40]:
                if destination == locator:
                    continue
                db.execute("""INSERT OR IGNORE INTO crawl_edges
                    (crawl_id, source, destination, via, message_id) VALUES (?, ?, ?, ?, ?)""",
                    (crawl_id, locator, destination, via, message_id))
                if node["depth"] >= crawl["max_depth"]:
                    continue
                count = db.execute("SELECT COUNT(*) FROM crawl_nodes WHERE crawl_id=?",
                                   (crawl_id,)).fetchone()[0]
                if count >= crawl["max_nodes"]:
                    continue
                changed = db.execute("""INSERT OR IGNORE INTO crawl_nodes
                    (crawl_id, locator, depth, status) VALUES (?, ?, ?, 'pending')""",
                    (crawl_id, destination, node["depth"] + 1)).rowcount
                added += changed
            return added

    def await_rating(self, crawl_id: str, locator: str, *, metadata: dict[str, Any],
                     candidates: list[tuple[str, str, int]],
                     discussion_peer_id: int | None) -> None:
        """Park a visited node until the agent rates it; candidates wait for the score."""
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM crawl_nodes WHERE crawl_id=? AND locator=?",
                              (crawl_id, locator)).fetchone():
                raise ValueError("Unknown crawl node")
            db.execute("""UPDATE crawl_nodes SET status='awaiting_rating', visited_at=?,
                peer_id=?, title=?, username=?, kind=?, about=?, participants_count=?,
                messages_7d=?, last_message_at=?, discussion_peer_id=?
                WHERE crawl_id=? AND locator=?""",
                (int(time.time()), metadata.get("peer_id"), metadata.get("title"),
                 metadata.get("username"), metadata.get("kind"),
                 (metadata.get("about") or "")[:600], metadata.get("participants_count"),
                 metadata.get("messages_7d"), metadata.get("last_message_at"),
                 discussion_peer_id, crawl_id, locator))
            for destination, via, message_id in candidates[:40]:
                if destination == locator:
                    continue
                # A mention may name a person: its edge waits until rate() keeps it.
                tables = ("crawl_candidates",) if via == "mention" \
                    else ("crawl_edges", "crawl_candidates")
                for table in tables:
                    db.execute(f"""INSERT OR IGNORE INTO {table}
                        (crawl_id, source, destination, via, message_id)
                        VALUES (?, ?, ?, ?, ?)""",
                        (crawl_id, locator, destination, via, message_id))

    def rate(self, crawl_id: str, locator: str, score: int, reason: str) -> dict[str, Any]:
        reason = reason.strip()
        if not isinstance(score, int) or isinstance(score, bool) or not 0 <= score <= 10:
            raise ValueError("score must be an integer between 0 and 10")
        if len(reason) > 300:
            raise ValueError("reason must be at most 300 characters")
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            crawl = db.execute("SELECT * FROM crawls WHERE id=?", (crawl_id,)).fetchone()
            if crawl is None:
                raise ValueError("Crawl not found")
            node = db.execute("SELECT depth, status FROM crawl_nodes WHERE crawl_id=? AND locator=?",
                              (crawl_id, locator)).fetchone()
            if node is None or node["status"] != "awaiting_rating":
                raise ValueError("Chat is not awaiting a rating (unknown, already rated or expired)")
            db.execute("UPDATE crawl_nodes SET status='rated', score=?, reason=? "
                       "WHERE crawl_id=? AND locator=?", (score, reason, crawl_id, locator))
            added = 0
            if score >= crawl["min_score"] and node["depth"] < crawl["max_depth"]:
                destinations = [r["destination"] for r in db.execute(
                    "SELECT DISTINCT destination FROM crawl_candidates "
                    "WHERE crawl_id=? AND source=? ORDER BY rowid", (crawl_id, locator))]
                for destination in destinations:
                    count = db.execute("SELECT COUNT(*) FROM crawl_nodes WHERE crawl_id=?",
                                       (crawl_id,)).fetchone()[0]
                    if count >= crawl["max_nodes"]:
                        break
                    added += db.execute("""INSERT OR IGNORE INTO crawl_nodes
                        (crawl_id, locator, depth, status) VALUES (?, ?, ?, 'pending')""",
                        (crawl_id, destination, node["depth"] + 1)).rowcount
            # Mentions become edges only once they lead to a node of this crawl.
            db.execute("""INSERT OR IGNORE INTO crawl_edges
                (crawl_id, source, destination, via, message_id)
                SELECT crawl_id, source, destination, via, message_id FROM crawl_candidates
                WHERE crawl_id=? AND source=? AND via='mention' AND destination IN
                (SELECT locator FROM crawl_nodes WHERE crawl_id=?)""",
                (crawl_id, locator, crawl_id))
            # Keep edges only to chats of this crawl: an unvisited username may be a person.
            db.execute("""DELETE FROM crawl_edges WHERE crawl_id=? AND source=? AND destination
                NOT IN (SELECT locator FROM crawl_nodes WHERE crawl_id=?)""",
                (crawl_id, locator, crawl_id))
            db.execute("DELETE FROM crawl_candidates WHERE crawl_id=? AND source=?",
                       (crawl_id, locator))
            return {"locator": locator, "score": score, "enqueued": added}

    def drop_person(self, crawl_id: str, locator: str) -> None:
        """Forget a username that turned out to be a person, not a chat."""
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("DELETE FROM crawl_nodes WHERE crawl_id=? AND locator=?",
                       (crawl_id, locator))
            for table in ("crawl_candidates", "crawl_edges"):
                db.execute(f"DELETE FROM {table} WHERE crawl_id=? AND destination=?",
                           (crawl_id, locator))

    def known_peer(self, crawl_id: str, peer_id: int, exclude: str) -> str | None:
        with self._db() as db:
            row = db.execute("""SELECT locator FROM crawl_nodes WHERE crawl_id=? AND locator!=?
                AND (peer_id=? OR discussion_peer_id=?) ORDER BY depth, rowid LIMIT 1""",
                (crawl_id, exclude, peer_id, peer_id)).fetchone()
            return row["locator"] if row else None

    def merge_into(self, crawl_id: str, locator: str, existing: str) -> None:
        """Replace a duplicate node (e.g. a channel's discussion group) by the known one."""
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("DELETE FROM crawl_nodes WHERE crawl_id=? AND locator=?",
                       (crawl_id, locator))
            db.execute("""INSERT OR IGNORE INTO crawl_edges
                (crawl_id, source, destination, via, message_id)
                SELECT crawl_id, source, ?, via, message_id FROM crawl_edges
                WHERE crawl_id=? AND destination=? AND source!=?""",
                (existing, crawl_id, locator, existing))
            db.execute("DELETE FROM crawl_edges WHERE crawl_id=? AND destination=?",
                       (crawl_id, locator))
            db.execute("DELETE FROM crawl_candidates WHERE crawl_id=? AND (destination=? OR source=?)",
                       (crawl_id, locator, locator))

    def stop(self, crawl_id: str) -> None:
        with self._db() as db:
            if not db.execute("UPDATE crawls SET status='stopped' WHERE id=? AND status='running'",
                              (crawl_id,)).rowcount:
                raise ValueError("Crawl not running")

    def report(self, crawl_id: str, query: str = "", edge_offset: int = 0,
               edge_limit: int = 200, min_score: int | None = None) -> dict[str, Any]:
        if edge_offset < 0 or not 1 <= edge_limit <= 500:
            raise ValueError("edge_offset must be nonnegative; edge_limit: 1–500")
        with self._db() as db:
            crawl = db.execute("SELECT * FROM crawls WHERE id=?", (crawl_id,)).fetchone()
            if not crawl:
                raise ValueError("Crawl not found")
            nodes = [dict(row) for row in db.execute("""SELECT locator, depth, status, peer_id,
                title, username, kind, about, participants_count, error, score, reason,
                messages_7d, last_message_at, discussion_peer_id
                FROM crawl_nodes WHERE crawl_id=? AND (? IS NULL OR score>=?)
                ORDER BY score IS NULL, score DESC, depth, locator""",
                (crawl_id, min_score, min_score))]
            if query:
                needle = query.casefold()
                nodes = [n for n in nodes if needle in
                         (str(n["title"] or "") + " " + str(n["about"] or "")).casefold()]
            total_edges = db.execute("SELECT COUNT(*) FROM crawl_edges WHERE crawl_id=?",
                                     (crawl_id,)).fetchone()[0]
            edges = [dict(row) for row in db.execute("""SELECT source, destination, via,
                NULLIF(message_id, 0) AS message_id FROM crawl_edges WHERE crawl_id=?
                ORDER BY source, destination LIMIT ? OFFSET ?""",
                (crawl_id, edge_limit, edge_offset))]
            counts = {r["status"]: r["n"] for r in db.execute("""SELECT status, COUNT(*) AS n
                FROM crawl_nodes WHERE crawl_id=? GROUP BY status""", (crawl_id,))}
            return {"crawl_id": crawl_id, "status": crawl["status"], "topic": crawl["topic"],
                    "max_nodes": crawl["max_nodes"], "max_depth": crawl["max_depth"],
                    "counts": counts, "nodes": nodes, "edges": edges,
                    "total_edges": total_edges,
                    "next_edge_offset": edge_offset + len(edges)
                    if edge_offset + len(edges) < total_edges else None}

    def list_crawls(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._db() as db:
            return [dict(r) for r in db.execute("""SELECT id, status, created_at,
                max_depth, max_nodes FROM crawls ORDER BY created_at DESC LIMIT ?""", (limit,))]


class CrawlerService:
    def __init__(self, config: Config, store: CrawlStore,
                 client_factory: Callable[[Config], Any] = authorized_client,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep):
        self.config = config
        self.store = store
        self.client_factory = client_factory
        self.sleep = sleep
        self._lock = asyncio.Lock()

    async def start(self, seeds: list[str], include_joined: bool = False,
                    max_depth: int = 2, max_nodes: int = 30,
                    recent_limit: int = 5,
                    include_recommendations: bool | None = None, *,
                    topic: str | None = None, keywords: list[str] | None = None,
                    min_score: int = 6, sample_size: int = 15) -> dict[str, Any]:
        if include_recommendations is None:
            include_recommendations = topic is None
        if keywords:
            # Same keyword in another case is one search, and one of the ten.
            unique: dict[str, str] = {}
            for keyword in keywords:
                unique.setdefault(keyword.strip().casefold(), keyword.strip())
            keywords = list(unique.values())
            if topic is None:
                raise ValueError("keywords need a topic")
            if len(keywords) > MAX_KEYWORDS or any(
                    not 2 <= len(k) <= 64 for k in keywords):
                raise ValueError(f"Provide 1-{MAX_KEYWORDS} keywords of 2-64 characters")
        if not seeds and not include_joined and not keywords:
            raise ValueError("Provide seeds, keywords or set include_joined=True")
        normalized = list(dict.fromkeys(normalize_locator(s) for s in seeds))
        if len(normalized) > max_nodes:
            raise ValueError("Too many seeds for max_nodes")
        if include_joined or keywords:
            async with self._lock, self.client_factory(self.config) as client:
                if include_joined:
                    for dialog in await client.get_dialogs(limit=100):
                        locator = _chat_locator(dialog.entity)
                        if locator is None:
                            continue  # Never crawl private user conversations.
                        normalized.append(locator)
                        if len(set(normalized)) >= max_nodes:
                            break
                if keywords:
                    # Keep half of the slots for chats found from well-rated ones.
                    share = max(1, max_nodes // 2) if max_depth > 0 else max_nodes
                    room = max(0, max_nodes - len(set(normalized)))
                    found = await _keyword_seeds(client, keywords, min(share, room))
                    if not found and not normalized:
                        raise ValueError("No chats found for these keywords")
                    normalized.extend(found)
        seeds = list(dict.fromkeys(normalized))[:max_nodes]
        crawl_id = self.store.start(seeds, max_depth, max_nodes,
                                    recent_limit, include_recommendations,
                                    topic=topic, min_score=min_score, sample_size=sample_size)
        return {"crawl_id": crawl_id, "seeds": len(seeds),
                "max_depth": max_depth, "max_nodes": max_nodes,
                "topic": self.store.settings(crawl_id)["topic"]}

    async def next(self, crawl_id: str, batch: int = 1) -> dict[str, Any]:
        settings = self.store.settings(crawl_id)
        if settings["topic"] is not None:
            return await self._next_topic(crawl_id, settings, batch)
        claimed = None
        if not self.store.has_ready_node(crawl_id):
            # Waiting, finished or stopped: answer without connecting to Telegram.
            claimed = self.store.claim(crawl_id)
            if claimed["state"] != "node":
                return claimed
            # Became ready meanwhile and is now claimed, so it must be visited.
        async with self._lock, self.client_factory(self.config) as client:
            if claimed is None:
                claimed = self.store.claim(crawl_id)
                if claimed["state"] != "node":
                    return claimed
            return await self._visit_legacy(client, claimed)

    async def _next_topic(self, crawl_id: str, settings: dict[str, Any],
                          batch: int) -> dict[str, Any]:
        if not 1 <= batch <= MAX_BATCH:
            raise ValueError(f"batch must be between 1 and {MAX_BATCH}")
        result: dict[str, Any] = {"state": "chats", "topic": settings["topic"],
                                  "min_score": settings["min_score"],
                                  "chats": [], "skipped": [], "errors": []}
        visits = slept = 0
        async with self._lock, AsyncExitStack() as stack:
            client = None  # Connect only once a node is claimed, and then visit it.
            while visits < batch:
                claimed = self.store.claim(crawl_id, max_unrated=batch)
                if claimed["state"] == "node":
                    if client is None:
                        try:
                            client = await stack.enter_async_context(
                                self.client_factory(self.config))
                        except BaseException:
                            self.store.postpone(crawl_id, claimed["locator"], 1)
                            raise
                    outcome = await self._visit_topic(client, claimed)
                    if "wait" not in outcome:
                        visits += 1
                        for key in ("chats", "skipped", "errors"):
                            result[key].extend(outcome.get(key, []))
                        continue
                    claimed = {"state": "wait", "retry_after_seconds": outcome["wait"]}
                if claimed["state"] == "wait":
                    seconds = claimed["retry_after_seconds"]
                    if seconds <= MAX_IN_CALL_WAIT and slept + seconds <= IN_CALL_WAIT_BUDGET:
                        await self.sleep(seconds)
                        slept += seconds
                        continue
                if not result["chats"]:
                    result.update(claimed)
                break
        return result

    async def _visit_topic(self, client: Any, claimed: dict[str, Any]) -> dict[str, Any]:
        """Read one chat for the agent to rate.

        Returns {"chats" | "skipped" | "errors": [one item]}, or {"wait": seconds}
        after a flood wait (the node is pending again).
        """
        crawl_id, locator = claimed["crawl_id"], claimed["locator"]
        try:
            entity = await client.get_entity(int(locator) if locator.startswith("-") else locator)
            if isinstance(entity, types.User):
                # A person, not a chat: forget the name entirely.
                self.store.drop_person(crawl_id, locator)
                return {"skipped": [{"reason": "person"}]}
            kind = entity_kind(entity)
            peer_id = utils.get_peer_id(entity)
            existing = self.store.known_peer(crawl_id, peer_id, exclude=locator)
            if existing:
                self.store.merge_into(crawl_id, locator, existing)
                return {"skipped": [{"locator": locator, "reason": "duplicate"}]}
            about = ""
            participants = getattr(entity, "participants_count", None)
            group = parent = None
            parent_peer_id = None
            extra: list[tuple[str, str, int]] = []
            if isinstance(entity, types.Channel):
                full = await client(functions.channels.GetFullChannelRequest(entity))
                about = getattr(full.full_chat, "about", "") or ""
                participants = getattr(full.full_chat, "participants_count", None) or participants
                linked_id = getattr(full.full_chat, "linked_chat_id", None)
                if linked_id and entity.broadcast:
                    group = next((c for c in full.chats if c.id == linked_id), None)
                elif linked_id:
                    # A discussion group links to its parent channel: one node for the pair.
                    parent = next((c for c in full.chats if c.id == linked_id), None)
                    parent_peer_id = utils.get_peer_id(types.PeerChannel(linked_id))
                if entity.broadcast and claimed["include_recommendations"]:
                    extra += await self._recommendations(client, entity)
            elif isinstance(entity, types.Chat):
                full = await client(functions.messages.GetFullChatRequest(entity.id))
                about = getattr(full.full_chat, "about", "") or ""
            # People talk in the discussion group; the channel's posts are the fallback.
            source = group or entity
            try:
                messages = await client.get_messages(source, limit=claimed["sample_size"])
            except (errors.ChannelPrivateError, errors.ChatAdminRequiredError):
                if source is entity:
                    raise
                source = entity
                messages = await client.get_messages(entity, limit=claimed["sample_size"])
            messages = [m for m in messages if m is not None]
            selves = {locator, str(peer_id)} | _username_locators(entity)
            if source is group:
                selves |= _username_locators(group)  # The group is part of this chat.
                selves.add(str(utils.get_peer_id(group)))
            elif group is not None:
                extra += [(name, "discussion", 0) for name in _username_locators(group)]
            if parent_peer_id is not None:
                selves |= _username_locators(parent)  # So is the parent channel.
                selves.add(str(parent_peer_id))
            candidates = [c for c in extra + traces(messages, about, known_people=people(messages))
                          if c[0] not in selves]
            stats = activity(messages, datetime.now(timezone.utc))
            title = getattr(entity, "title", locator)
            metadata = {"peer_id": peer_id, "title": title,
                        "username": getattr(entity, "username", None), "kind": kind,
                        "about": about, "participants_count": participants, **stats}
            self.store.await_rating(
                crawl_id, locator, metadata=metadata, candidates=candidates,
                discussion_peer_id=utils.get_peer_id(group) if source is group
                else parent_peer_id)
            return {"chats": [{"locator": locator, "title": title, "kind": kind,
                               "peer_id": peer_id, "participants_count": participants,
                               "about": about[:600],
                               "discussion": getattr(group, "title", None) if group else None,
                               **stats, "sample": sample(messages)}]}
        except (errors.FloodWaitError, errors.SlowModeWaitError) as exc:
            self.store.postpone(crawl_id, locator, exc.seconds)
            return {"wait": exc.seconds}
        except Exception as exc:
            self.store.finish(crawl_id, locator, status="error",
                              error=f"{type(exc).__name__}: {exc}")
            return {"errors": [{"locator": locator, "error": str(exc)}]}

    @staticmethod
    async def _recommendations(client: Any, entity: Any) -> list[tuple[str, str, int]]:
        try:
            recommended = await client(functions.channels.GetChannelRecommendationsRequest(entity))
        except (errors.FloodWaitError, errors.SlowModeWaitError):
            raise
        except errors.RPCError:
            return []  # Recommendations are optional for this channel.
        return [(normalize_locator("@" + c.username), "recommendation", 0)
                for c in recommended.chats[:5]
                if isinstance(c, types.Channel) and getattr(c, "username", None)]

    async def _visit_legacy(self, client: Any, claimed: dict[str, Any]) -> dict[str, Any]:
        crawl_id, locator = claimed["crawl_id"], claimed["locator"]
        try:
            entity = await client.get_entity(int(locator) if locator.startswith("-") else locator)
            if isinstance(entity, types.User):
                self.store.finish(crawl_id, locator, status="skipped",
                                  error="Private user, not a channel or group")
                return {"state": "skipped", "locator": locator}
            kind = entity_kind(entity)
            title = getattr(entity, "title", locator)
            about = ""
            participants = getattr(entity, "participants_count", None)
            linked: str | None = None
            links: list[tuple[str, str, int]] = []
            if isinstance(entity, types.Channel):
                full = await client(functions.channels.GetFullChannelRequest(entity))
                about = getattr(full.full_chat, "about", "") or ""
                # Channel entities omit the count; the full channel info has it.
                participants = getattr(full.full_chat, "participants_count", None) or participants
                linked_id = getattr(full.full_chat, "linked_chat_id", None)
                if linked_id:
                    linked_entity = next((c for c in full.chats if c.id == linked_id), None)
                    if linked_entity:
                        linked = getattr(linked_entity, "title", None)
                        username = getattr(linked_entity, "username", None)
                        if username:
                            links.append((normalize_locator("@" + username), "discussion", 0))
                if entity.broadcast and claimed["include_recommendations"]:
                    try:
                        recommended = await client(
                            functions.channels.GetChannelRecommendationsRequest(entity))
                        for candidate in recommended.chats[:5]:
                            username = getattr(candidate, "username", None)
                            if isinstance(candidate, types.Channel) and username:
                                links.append((normalize_locator("@" + username),
                                              "recommendation", 0))
                    except (errors.FloodWaitError, errors.SlowModeWaitError):
                        raise
                    except errors.RPCError:
                        pass  # Recommendations are optional for this channel.
            elif isinstance(entity, types.Chat):
                full = await client(functions.messages.GetFullChatRequest(entity.id))
                about = getattr(full.full_chat, "about", "") or ""
            links.extend((dest, "description", 0) for dest in public_links(about))
            messages = await client.get_messages(entity, limit=claimed["recent_limit"])
            for msg in messages:
                if msg is None:
                    continue
                text = getattr(msg, "raw_text", "") or ""
                urls = [e.url for e in (getattr(msg, "entities", None) or [])
                        if isinstance(e, types.MessageEntityTextUrl)]
                for dest in public_links(" ".join([text, *urls])):
                    links.append((dest, "message", msg.id))
            # Drop links back to this chat, whether it was reached by ID or by name.
            own = getattr(entity, "username", None)
            selves = {locator} | ({"@" + own.lower()} if own else set())
            links = [link for link in links if link[0] not in selves]
            metadata = {"peer_id": utils.get_peer_id(entity), "title": title,
                        "username": getattr(entity, "username", None), "kind": kind,
                        "about": about, "participants_count": participants}
            added = self.store.finish(crawl_id, locator, status="found",
                                      metadata=metadata, links=links)
            return {"state": "found", "locator": locator, "title": title,
                    "kind": kind, "peer_id": metadata["peer_id"],
                    "about": about[:600], "linked_discussion": linked,
                    "new_nodes": added, "public_links": list(dict.fromkeys(d for d, _, _ in links))}
        except (errors.FloodWaitError, errors.SlowModeWaitError) as exc:
            self.store.postpone(crawl_id, locator, exc.seconds)
            return {"state": "wait", "retry_after_seconds": exc.seconds}
        except Exception as exc:
            self.store.finish(crawl_id, locator, status="error",
                              error=f"{type(exc).__name__}: {exc}")
            return {"state": "error", "locator": locator, "error": str(exc)}
