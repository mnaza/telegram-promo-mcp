"""Bounded, resumable discovery of channels and groups via public links."""

from __future__ import annotations

import asyncio
import os
import re
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

from telethon import errors, functions, types, utils

from .auth import authorized_client
from .config import Config
from .service import entity_kind


_USERNAME = r"[A-Za-z0-9_]{5,32}"
_PUBLIC_LINK = re.compile(
    rf"(?<![A-Za-z0-9_.])(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/"
    rf"(?:s/)?(?P<name>{_USERNAME})(?=[/?#\s.,;:!)]|$)", re.IGNORECASE
)
_SEED_URL = re.compile(
    rf"^(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/"
    rf"(?:s/)?(?P<name>{_USERNAME})(?:/\d+)?/?$", re.IGNORECASE
)
_RESERVED = {
    "joinchat", "addstickers", "addemoji", "addtheme", "addlist", "proxy",
    "socks", "share", "login", "iv", "c", "s", "username", "setlanguage",
}


def normalize_locator(value: str) -> str:
    value = value.strip()
    if value.startswith("-") and value[1:].isdigit():
        return str(int(value))  # A chat ID from an existing dialog.
    if value.startswith("@"):
        name = value[1:]
        if re.fullmatch(_USERNAME, name) and name.lower() not in _RESERVED:
            return "@" + name.lower()
    match = _SEED_URL.fullmatch(value)
    if match and match.group("name").lower() not in _RESERVED:
        return "@" + match.group("name").lower()
    raise ValueError("Use @public_username, a public t.me link, or a negative ID from your dialogs")


def public_links(text: str) -> list[str]:
    found = []
    for match in _PUBLIC_LINK.finditer(text):
        try:
            locator = normalize_locator("@" + match.group("name"))
        except ValueError:
            continue
        if locator not in found:
            found.append(locator)
    return found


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
                """)
        finally:
            os.umask(old_mask)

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
              recent_limit: int, include_recommendations: bool = True) -> str:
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
                recent_limit, include_recommendations) VALUES (?, 'running', ?, ?, ?, ?, ?)""",
                (crawl_id, int(time.time()), max_depth, max_nodes, recent_limit,
                 int(include_recommendations)))
            db.executemany("""INSERT INTO crawl_nodes(crawl_id, locator, depth, status)
                VALUES (?, ?, 0, 'pending')""", [(crawl_id, s) for s in seeds])
        return crawl_id

    def claim(self, crawl_id: str) -> dict[str, Any]:
        now = int(time.time())
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            crawl = db.execute("SELECT * FROM crawls WHERE id=?", (crawl_id,)).fetchone()
            if crawl is None:
                raise ValueError("Crawl not found")
            if crawl["status"] != "running":
                return {"state": crawl["status"]}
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
            return {"state": "node", **dict(node), "recent_limit": crawl["recent_limit"],
                    "include_recommendations": bool(crawl["include_recommendations"])}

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

    def stop(self, crawl_id: str) -> None:
        with self._db() as db:
            if not db.execute("UPDATE crawls SET status='stopped' WHERE id=? AND status='running'",
                              (crawl_id,)).rowcount:
                raise ValueError("Crawl not running")

    def report(self, crawl_id: str, query: str = "", edge_offset: int = 0,
               edge_limit: int = 200) -> dict[str, Any]:
        if edge_offset < 0 or not 1 <= edge_limit <= 500:
            raise ValueError("edge_offset must be nonnegative; edge_limit: 1–500")
        with self._db() as db:
            crawl = db.execute("SELECT * FROM crawls WHERE id=?", (crawl_id,)).fetchone()
            if not crawl:
                raise ValueError("Crawl not found")
            nodes = [dict(row) for row in db.execute("""SELECT locator, depth, status, peer_id,
                title, username, kind, about, participants_count, error
                FROM crawl_nodes WHERE crawl_id=? ORDER BY depth, locator""", (crawl_id,))]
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
            return {"crawl_id": crawl_id, "status": crawl["status"],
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
                 client_factory: Callable[[Config], Any] = authorized_client):
        self.config = config
        self.store = store
        self.client_factory = client_factory
        self._lock = asyncio.Lock()

    async def start(self, seeds: list[str], include_joined: bool = False,
                    max_depth: int = 2, max_nodes: int = 30,
                    recent_limit: int = 5,
                    include_recommendations: bool = True) -> dict[str, Any]:
        if not seeds and not include_joined:
            raise ValueError("Provide seeds or set include_joined=True")
        normalized = list(dict.fromkeys(normalize_locator(s) for s in seeds))
        if len(normalized) > max_nodes:
            raise ValueError("Too many seeds for max_nodes")
        if include_joined:
            async with self._lock, self.client_factory(self.config) as client:
                for dialog in await client.get_dialogs(limit=100):
                    entity = dialog.entity
                    try:
                        entity_kind(entity)
                    except ValueError:
                        continue  # Never crawl private user conversations.
                    locator = ("@" + entity.username.lower()) if getattr(entity, "username", None) \
                        else str(utils.get_peer_id(entity))
                    normalized.append(locator)
                    if len(set(normalized)) >= max_nodes:
                        break
        seeds = list(dict.fromkeys(normalized))[:max_nodes]
        crawl_id = self.store.start(seeds, max_depth, max_nodes,
                                    recent_limit, include_recommendations)
        return {"crawl_id": crawl_id, "seeds": len(seeds),
                "max_depth": max_depth, "max_nodes": max_nodes}

    async def next(self, crawl_id: str) -> dict[str, Any]:
        if not self.store.has_ready_node(crawl_id):
            # Waiting, finished or stopped: answer without connecting to Telegram.
            return self.store.claim(crawl_id)
        async with self._lock, self.client_factory(self.config) as client:
            claimed = self.store.claim(crawl_id)
            if claimed["state"] != "node":
                return claimed
            locator = claimed["locator"]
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
