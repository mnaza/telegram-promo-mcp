from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


class PublishBlocked(ValueError):
    pass


class Store:
    def __init__(self, path: Path, *, min_interval: int = 30,
                 target_daily_limit: int = 12, global_daily_limit: int = 60,
                 join_daily_limit: int = 5):
        self.path = path
        self.min_interval = min_interval
        self.target_daily_limit = target_daily_limit
        self.global_daily_limit = global_daily_limit
        self.join_daily_limit = join_daily_limit
        path.parent.mkdir(parents=True, exist_ok=True)
        old_mask = os.umask(0o077)
        try:
            with self._db() as db:
                db.executescript("""
                    CREATE TABLE IF NOT EXISTS targets (
                        peer_id INTEGER PRIMARY KEY, title TEXT NOT NULL,
                        username TEXT, kind TEXT NOT NULL, added_at INTEGER NOT NULL,
                        active INTEGER NOT NULL DEFAULT 1
                    );
                    CREATE TABLE IF NOT EXISTS drafts (
                        id TEXT PRIMARY KEY, peer_id INTEGER NOT NULL,
                        kind TEXT NOT NULL, reference_id INTEGER,
                        text TEXT NOT NULL, parts TEXT NOT NULL,
                        disable_preview INTEGER NOT NULL, fingerprint TEXT NOT NULL,
                        status TEXT NOT NULL, next_part INTEGER NOT NULL DEFAULT 0,
                        sent_ids TEXT NOT NULL DEFAULT '[]', created_at INTEGER NOT NULL,
                        approved_at INTEGER, last_attempt_at INTEGER, last_error TEXT,
                        FOREIGN KEY(peer_id) REFERENCES targets(peer_id)
                    );
                    CREATE INDEX IF NOT EXISTS drafts_fingerprint ON drafts(fingerprint, created_at);
                    CREATE TABLE IF NOT EXISTS sends (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        peer_id INTEGER NOT NULL, draft_id TEXT NOT NULL,
                        sent_at INTEGER NOT NULL, message_id INTEGER NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS sends_by_target ON sends(peer_id, sent_at);
                    CREATE TABLE IF NOT EXISTS joins (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        peer_id INTEGER NOT NULL, joined_at INTEGER NOT NULL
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

    def add_target(self, peer_id: int, title: str, username: str | None, kind: str) -> None:
        with self._db() as db:
            db.execute("""INSERT INTO targets
                (peer_id, title, username, kind, added_at, active) VALUES (?, ?, ?, ?, ?, 1)
                ON CONFLICT(peer_id) DO UPDATE SET
                  title=excluded.title, username=excluded.username,
                  kind=excluded.kind, active=1""",
                (peer_id, title, username, kind, int(time.time())))

    def reserve_join(self) -> None:
        with self._db() as db:
            count = db.execute("SELECT COUNT(*) FROM joins WHERE joined_at>?",
                               (int(time.time()) - 86400,)).fetchone()[0]
        if count >= self.join_daily_limit:
            raise ValueError(f"Join limit reached: {self.join_daily_limit} per 24 hours")

    def record_join(self, peer_id: int) -> None:
        with self._db() as db:
            db.execute("INSERT INTO joins(peer_id, joined_at) VALUES(?, ?)",
                       (peer_id, int(time.time())))

    def remove_target(self, peer_id: int) -> bool:
        with self._db() as db:
            return db.execute("UPDATE targets SET active=0 WHERE peer_id=? AND active=1",
                              (peer_id,)).rowcount > 0

    def targets(self) -> list[dict[str, Any]]:
        with self._db() as db:
            return [dict(r) for r in db.execute(
                "SELECT peer_id, title, username, kind FROM targets WHERE active=1 ORDER BY title").fetchall()]

    def target(self, peer_id: int) -> dict[str, Any] | None:
        with self._db() as db:
            row = db.execute("SELECT * FROM targets WHERE peer_id=? AND active=1",
                             (peer_id,)).fetchone()
            return dict(row) if row else None

    def create_draft(self, peer_id: int, kind: str, reference_id: int | None,
                     content: str, parts: list[str], disable_preview: bool) -> dict[str, Any]:
        if self.target(peer_id) is None:
            raise ValueError("Target is not on the local allowlist")
        now = int(time.time())
        fingerprint = hashlib.sha256(json.dumps(
            [peer_id, kind, reference_id, content, disable_preview],
            ensure_ascii=False).encode()).hexdigest()
        with self._db() as db:
            old = db.execute("""SELECT id, status FROM drafts WHERE fingerprint=? AND created_at>?
                ORDER BY created_at DESC LIMIT 1""", (fingerprint, now - 7 * 86400)).fetchone()
            if old and old["status"] == "sent":
                raise ValueError(f"Identical text was already published to this target "
                                 f"in the last 7 days (draft {old['id']})")
            if old:
                return self.draft(old["id"])
            draft_id = uuid.uuid4().hex[:12]
            db.execute("""INSERT INTO drafts
                (id, peer_id, kind, reference_id, text, parts, disable_preview,
                 fingerprint, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'draft', ?)""",
                (draft_id, peer_id, kind, reference_id, content,
                 json.dumps(parts, ensure_ascii=False), int(disable_preview), fingerprint, now))
        return self.draft(draft_id)

    def draft(self, draft_id: str) -> dict[str, Any]:
        with self._db() as db:
            row = db.execute("""SELECT d.*, t.title AS target_title,
                t.kind AS target_kind, t.username AS target_username
                FROM drafts d JOIN targets t ON d.peer_id=t.peer_id WHERE d.id=?""",
                (draft_id,)).fetchone()
            if not row:
                raise ValueError("Draft not found (or target was removed)")
            result = dict(row)
            result["parts"] = json.loads(result["parts"])
            result["sent_ids"] = json.loads(result["sent_ids"])
            return result

    def list_drafts(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._db() as db:
            rows = db.execute("""SELECT d.id, d.kind, d.status, d.next_part,
                d.created_at, t.title AS target_title FROM drafts d
                JOIN targets t ON d.peer_id=t.peer_id
                ORDER BY d.created_at DESC LIMIT ?""", (limit,)).fetchall()
            return [dict(r) for r in rows]

    def approve(self, draft_id: str) -> dict[str, Any]:
        with self._db() as db:
            changed = db.execute("""UPDATE drafts SET status='approved', approved_at=?
                WHERE id=? AND status='draft'""", (int(time.time()), draft_id)).rowcount
            if not changed:
                raise ValueError("Only a new draft can be approved")
        return self.draft(draft_id)

    def reserve_next(self, draft_id: str) -> tuple[dict[str, Any], str]:
        now = int(time.time())
        with self._db() as db:
            # A killed process may have sent before it could record the message ID.
            db.execute("""UPDATE drafts SET status='uncertain',
                last_error='Send process stopped; check Telegram before reconciling'
                WHERE status='sending' AND last_attempt_at<?""", (now - 300,))
            db.commit()
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM drafts WHERE id=?", (draft_id,)).fetchone()
            if row is None:
                raise PublishBlocked("Draft not found")
            if row["status"] not in ("approved", "in_progress"):
                raise PublishBlocked(f"Draft status is {row['status']}; no message was sent")
            parts = json.loads(row["parts"])
            next_part = row["next_part"]
            if next_part >= len(parts):
                raise PublishBlocked("All parts were already sent")
            peer_id = row["peer_id"]
            if db.execute("SELECT 1 FROM targets WHERE peer_id=? AND active=1", (peer_id,)).fetchone() is None:
                raise PublishBlocked("Target is no longer allowed")
            if db.execute("SELECT 1 FROM drafts WHERE peer_id=? AND status='sending'",
                          (peer_id,)).fetchone():
                raise PublishBlocked("Another send to this target is in progress")
            if db.execute("SELECT 1 FROM drafts WHERE peer_id=? AND status='uncertain'",
                          (peer_id,)).fetchone():
                raise PublishBlocked("Resolve an uncertain send to this target first")
            last = db.execute("SELECT MAX(sent_at) FROM sends WHERE peer_id=?", (peer_id,)).fetchone()[0]
            if last is not None and now - last < self.min_interval:
                raise PublishBlocked(f"Wait {self.min_interval - (now - last)} seconds before the next send")
            daily = now - 86400
            target_count = db.execute("SELECT COUNT(*) FROM sends WHERE peer_id=? AND sent_at>?",
                                      (peer_id, daily)).fetchone()[0]
            global_count = db.execute("SELECT COUNT(*) FROM sends WHERE sent_at>?",
                                      (daily,)).fetchone()[0]
            if target_count >= self.target_daily_limit or global_count >= self.global_daily_limit:
                raise PublishBlocked("Daily publication limit reached")
            db.execute("""UPDATE drafts SET status='sending', last_attempt_at=?, last_error=NULL
                WHERE id=?""", (now, draft_id))
            return dict(row), parts[next_part]

    def sent(self, draft_id: str, message_id: int) -> dict[str, Any]:
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM drafts WHERE id=? AND status='sending'",
                             (draft_id,)).fetchone()
            if row is None:
                raise RuntimeError("Send reservation disappeared; inspect the Telegram chat")
            ids = json.loads(row["sent_ids"])
            ids.append(message_id)
            next_part = row["next_part"] + 1
            status = "sent" if next_part == len(json.loads(row["parts"])) else "in_progress"
            db.execute("""UPDATE drafts SET sent_ids=?, next_part=?, status=? WHERE id=?""",
                       (json.dumps(ids), next_part, status, draft_id))
            db.execute("INSERT INTO sends(peer_id, draft_id, sent_at, message_id) VALUES(?, ?, ?, ?)",
                       (row["peer_id"], draft_id, int(time.time()), message_id))
        return self.draft(draft_id)

    def failed(self, draft_id: str, message: str, *, known_not_sent: bool) -> None:
        with self._db() as db:
            row = db.execute("SELECT next_part FROM drafts WHERE id=? AND status='sending'",
                             (draft_id,)).fetchone()
            if row is None:
                return
            status = ("approved" if row["next_part"] == 0 else "in_progress") if known_not_sent else "uncertain"
            db.execute("UPDATE drafts SET status=?, last_error=? WHERE id=?",
                       (status, message[:500], draft_id))

    def reconcile(self, draft_id: str, sent_message_id: int | None) -> dict[str, Any]:
        """Resolve a transport outcome only after the operator inspects Telegram."""
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM drafts WHERE id=? AND status='uncertain'",
                             (draft_id,)).fetchone()
            if row is None:
                raise ValueError("Only an uncertain draft can be reconciled")
            if sent_message_id is not None:
                if sent_message_id <= 0:
                    raise ValueError("Message ID must be positive")
                ids = json.loads(row["sent_ids"])
                ids.append(sent_message_id)
                next_part = row["next_part"] + 1
                status = "sent" if next_part == len(json.loads(row["parts"])) else "in_progress"
                db.execute("""UPDATE drafts SET sent_ids=?, next_part=?, status=?, last_error=NULL
                    WHERE id=?""", (json.dumps(ids), next_part, status, draft_id))
                db.execute("INSERT INTO sends(peer_id, draft_id, sent_at, message_id) VALUES(?, ?, ?, ?)",
                           (row["peer_id"], draft_id, int(time.time()), sent_message_id))
            else:
                status = "approved" if row["next_part"] == 0 else "in_progress"
                db.execute("UPDATE drafts SET status=?, last_error=NULL WHERE id=?",
                           (status, draft_id))
        return self.draft(draft_id)
