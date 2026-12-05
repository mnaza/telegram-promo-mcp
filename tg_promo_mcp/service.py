from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Literal

from telethon import errors, types, utils

from .auth import authorized_client
from .config import Config
from .store import PublishBlocked, Store

Kind = Literal["post", "article", "announcement", "reply", "comment"]


def _units(value: str) -> int:
    return len(value.encode("utf-16-le")) // 2


def split_article(text: str, max_units: int = 3500) -> list[str]:
    """Split at natural boundaries while staying below Telegram's message limit."""
    remaining = text.strip()
    parts: list[str] = []
    while remaining:
        if _units(remaining) <= max_units:
            parts.append(remaining)
            break
        size = 0
        cut = 0
        for index, char in enumerate(remaining):
            size += _units(char)
            if size > max_units:
                break
            cut = index + 1
        threshold = max(1, cut // 2)
        boundaries = [remaining.rfind("\n\n", threshold, cut),
                      remaining.rfind("\n", threshold, cut),
                      remaining.rfind(" ", threshold, cut)]
        boundary = next((pos for pos in boundaries if pos > 0), cut)
        part = remaining[:boundary].strip()
        if not part:  # A paragraph with no usable separator.
            part, boundary = remaining[:cut], cut
        parts.append(part)
        remaining = remaining[boundary:].strip()
    if len(parts) > 8:
        raise ValueError("Article exceeds 8 messages; divide it into separate publications")
    return parts


def entity_kind(entity: Any) -> str:
    if isinstance(entity, types.Channel):
        return "channel" if entity.broadcast else "group"
    if isinstance(entity, types.Chat):
        return "group"
    raise ValueError("Only channels and groups may be publishing targets; private users are excluded")


# Telegram's definite refusals: the message was certainly not sent.
FORBIDDEN_ERRORS = tuple(getattr(errors, name) for name in (
    "ChatWriteForbiddenError", "UserBannedInChannelError", "ChatAdminRequiredError",
    "ChatRestrictedError", "ChatSendPlainForbiddenError", "ChatGuestSendForbiddenError",
    "ChannelPrivateError", "TopicClosedError") if hasattr(errors, name))


def _active(rights: Any, flag: str) -> bool:
    if rights is None or not getattr(rights, flag, False):
        return False
    until = getattr(rights, "until_date", None)
    # until_date unset or in the far future means "forever".
    return until is None or until > datetime.now(timezone.utc)


def write_block(entity: Any, kind: str = "post") -> str | None:
    """Why the account cannot write here, or None. Best effort from the entity's own flags."""
    if isinstance(entity, types.Chat):
        return "the account left this group" if entity.left else None
    if not isinstance(entity, types.Channel):
        return None
    if entity.broadcast:
        if kind == "comment":
            return None  # Comments go to the linked discussion group.
        if entity.creator or getattr(entity.admin_rights, "post_messages", False):
            return None
        return "posting in this channel needs admin rights"
    if entity.left:
        return "the account is not a member; join it locally with `tg-promo allow TARGET --join`"
    if entity.creator or entity.admin_rights:
        return None
    for flag in ("send_messages", "send_plain"):
        if _active(entity.banned_rights, flag):
            until = entity.banned_rights.until_date
            return f"the account is muted here{f' until {until.isoformat()}' if until else ''}"
    for flag in ("send_messages", "send_plain"):
        if _active(entity.default_banned_rights, flag):
            return "only admins can write in this group"
    return None


def _message(msg: Any) -> dict[str, Any]:
    return {"id": msg.id, "date": msg.date.isoformat() if msg.date else None,
            "text": (msg.raw_text or "")[:3000], "reply_to_id": msg.reply_to_msg_id}


def brief(draft: dict[str, Any]) -> dict[str, Any]:
    return {key: draft[key] for key in (
        "id", "target_title", "peer_id", "kind", "reference_id", "text",
        "parts", "status", "next_part", "sent_ids", "disable_preview", "last_error"
    )}


class PromotionService:
    def __init__(self, config: Config, store: Store,
                 client_factory: Callable[[Config], Any] = authorized_client):
        self.config = config
        self.store = store
        self.client_factory = client_factory
        self._lock = asyncio.Lock()

    async def _resolve_allowed(self, client: Any, target: str | int) -> tuple[Any, dict[str, Any]]:
        if isinstance(target, str) and target.strip().lstrip("-").isdigit():
            # MCP passes IDs as strings; Telethon would treat them as usernames.
            target = int(target.strip())
        entity = await client.get_entity(target)
        peer_id = utils.get_peer_id(entity)
        allowed = self.store.target(peer_id)
        if allowed is None:
            raise ValueError("Target is not allowed. Run `tg-promo allow TARGET` locally first.")
        if entity_kind(entity) != allowed["kind"]:
            raise ValueError("Target type changed; add it again locally")
        return entity, allowed

    async def _saved_target(self, client: Any, peer_id: int) -> Any:
        allowed = self.store.target(peer_id)
        if allowed is None:
            raise ValueError("Target is no longer allowed")
        try:
            entity = await client.get_entity(peer_id)
        except (ValueError, TypeError):
            if not allowed["username"]:
                raise ValueError("Target is unavailable in this session; add it again locally") from None
            entity = await client.get_entity(allowed["username"])
        if utils.get_peer_id(entity) != peer_id or entity_kind(entity) != allowed["kind"]:
            raise ValueError("Target identity changed; no message was sent")
        return entity

    async def list_targets(self) -> list[dict[str, Any]]:
        targets = self.store.targets()
        async with self._lock, self.client_factory(self.config) as client:
            for item in targets:
                try:
                    block = write_block(await self._saved_target(client, item["peer_id"]),
                                        "comment" if item["kind"] == "channel" else "reply")
                except Exception as exc:  # One broken target must not hide the rest.
                    item.update(can_write=None, write_block=f"check failed: {type(exc).__name__}")
                    continue
                item.update(can_write=block is None, write_block=block)
        return targets

    async def account_status(self) -> dict[str, Any]:
        async with self._lock, self.client_factory(self.config) as client:
            me = await client.get_me()
            return {"id": me.id, "username": me.username,
                    "first_name": me.first_name, "allowed_targets": len(self.store.targets())}

    async def recent(self, target: str, limit: int = 10,
                     thread_id: int | None = None, offset_id: int = 0) -> dict[str, Any]:
        if not 1 <= limit <= 20:
            raise ValueError("limit must be between 1 and 20")
        if offset_id < 0:
            raise ValueError("offset_id must be 0 or a message ID")
        async with self._lock, self.client_factory(self.config) as client:
            entity, allowed = await self._resolve_allowed(client, target)
            if thread_id is not None and (thread_id <= 0 or allowed["kind"] != "channel"):
                raise ValueError("thread_id requires a channel post ID")
            kwargs: dict[str, Any] = {"reply_to": thread_id} if thread_id else {}
            if offset_id:
                kwargs["offset_id"] = offset_id
            messages = await client.get_messages(entity, limit=limit, **kwargs)
            return {"target": allowed["title"],
                    "messages": [_message(msg) for msg in messages if msg is not None]}

    async def search(self, target: str, query: str, limit: int = 20, offset_id: int = 0,
                     since_days: int | None = None) -> dict[str, Any]:
        """Keyword search inside one allowed chat (all forum topics). Read-only; no authors."""
        q = query.strip()
        if not 1 <= len(q) <= 100:
            raise ValueError("query must be 1-100 characters")
        if not 1 <= limit <= 50:
            raise ValueError("limit must be between 1 and 50")
        if offset_id < 0:
            raise ValueError("offset_id must be 0 or a message ID")
        if since_days is not None and not 1 <= since_days <= 365:
            raise ValueError("since_days must be between 1 and 365")
        async with self._lock, self.client_factory(self.config) as client:
            entity, allowed = await self._resolve_allowed(client, target)
            found = [m for m in await client.get_messages(entity, search=q, offset_id=offset_id, limit=limit)
                     if m is not None]
        full_page = len(found) == limit
        if since_days is not None:
            cutoff = datetime.now(timezone.utc) - timedelta(days=since_days)
            older = any(m.date and m.date < cutoff for m in found)
            found = [m for m in found if m.date and m.date >= cutoff]
            full_page = full_page and not older
        return {"target": allowed["title"], "query": q,
                "messages": [_message(m) for m in found],
                "next_offset_id": found[-1].id if full_page and found else None}

    async def prepare(self, target: str, text: str, kind: Kind = "post",
                      reference_message_id: int | None = None,
                      disable_link_preview: bool = False) -> dict[str, Any]:
        if kind not in ("post", "article", "announcement", "reply", "comment"):
            raise ValueError("Unknown publication kind")
        content = text.strip()
        if not content:
            raise ValueError("Text is empty")
        if kind == "article":
            parts = split_article(content)
        else:
            if _units(content) > 4000:
                raise ValueError("One message may contain at most 4000 UTF-16 units; use kind='article'")
            parts = [content]
        if (kind in ("reply", "comment")) != (reference_message_id is not None):
            raise ValueError("reference_message_id is required only for reply or comment")
        if reference_message_id is not None and reference_message_id <= 0:
            raise ValueError("reference_message_id must be positive")
        async with self._lock, self.client_factory(self.config) as client:
            entity, allowed = await self._resolve_allowed(client, target)
            if kind == "comment" and allowed["kind"] != "channel":
                raise ValueError("A comment requires a broadcast channel with linked discussion")
            if kind == "reply" and allowed["kind"] != "group":
                raise ValueError("A reply requires a group; use comment for a channel post")
            block = write_block(entity, kind)
            if block:
                raise ValueError(f"Cannot write here: {block}; no draft was created")
            if reference_message_id is not None:
                message = await client.get_messages(entity, ids=reference_message_id)
                if message is None:
                    raise ValueError("Referenced message does not exist in the target")
            draft = self.store.create_draft(allowed["peer_id"], kind,
                                            reference_message_id, content,
                                            parts, disable_link_preview)
            return brief(draft)

    async def publish_next_part(self, draft_id: str) -> dict[str, Any]:
        async with self._lock, self.client_factory(self.config) as client:
            draft = self.store.draft(draft_id)
            entity = await self._saved_target(client, draft["peer_id"])
            block = (write_block(entity, draft["kind"])
                     if draft["status"] in ("approved", "in_progress") else None)
            if block:  # Other statuses are refused by reserve_next with their own reason.
                raise PublishBlocked(f"Cannot write here: {block}; no message was sent")
            send_as = None
            if draft["kind"] == "comment" or (isinstance(entity, types.Channel) and entity.megagroup):
                # Telegram may otherwise retain a prior 'send as channel' setting.
                # Resolve it before reserving, so a failure here leaves the draft untouched.
                send_as = await client.get_me()
            row, part = self.store.reserve_next(draft_id)
            kwargs: dict[str, Any] = {
                "parse_mode": None, "link_preview": not bool(row["disable_preview"])
            }
            if send_as is not None:
                kwargs["send_as"] = send_as
            if row["kind"] == "comment":
                kwargs["comment_to"] = row["reference_id"]
            elif row["kind"] == "reply":
                kwargs["reply_to"] = row["reference_id"]
            try:
                sent = await client.send_message(entity, part, **kwargs)
                updated = self.store.sent(draft_id, sent.id)
                return {"sent_message_id": sent.id, "part": updated["next_part"],
                        "total_parts": len(updated["parts"]), "status": updated["status"],
                        "draft_id": draft_id}
            except (errors.FloodWaitError, errors.SlowModeWaitError) as exc:
                self.store.failed(draft_id, str(exc), known_not_sent=True)
                return {"status": "rate_limited", "retry_after_seconds": exc.seconds,
                        "draft_id": draft_id}
            except FORBIDDEN_ERRORS as exc:
                # Telegram refused outright, so nothing was sent: no reconcile needed.
                self.store.failed(draft_id, f"{type(exc).__name__}: {exc}", known_not_sent=True)
                return {"status": "forbidden", "draft_id": draft_id, "error": str(exc),
                        "action": "Join the chat, pass its captcha or wait out the mute, then retry"}
            except Exception as exc:
                # A network failure may occur after Telegram accepts a message.
                # Never retry that part automatically; check the chat first.
                self.store.failed(draft_id, f"{type(exc).__name__}: {exc}", known_not_sent=False)
                return {"status": "uncertain", "draft_id": draft_id,
                        "error": str(exc), "action": "Check the chat manually before retrying"}
