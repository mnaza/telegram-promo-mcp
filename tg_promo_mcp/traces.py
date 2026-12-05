"""Pure helpers: locators, samples, activity and links found in chat messages."""

from __future__ import annotations

import re
from collections import Counter
from datetime import datetime, timedelta, timezone

from telethon import types

_USERNAME = r"[A-Za-z0-9_]{5,32}"
_PUBLIC_LINK = re.compile(
    rf"(?<![A-Za-z0-9_.])(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/"
    rf"(?:s/|boost/)?(?P<name>{_USERNAME})(?=[/?#\s.,;:!)]|$)", re.IGNORECASE
)
_SEED_URL = re.compile(
    rf"^(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/"
    rf"(?:s/|boost/)?(?P<name>{_USERNAME})(?:/\d+)?/?$", re.IGNORECASE
)
_PLAIN_MENTION = re.compile(rf"(?<![A-Za-z0-9_.@/])@(?P<name>{_USERNAME})(?![A-Za-z0-9_])")
_RESERVED = {
    "joinchat", "addstickers", "addemoji", "addtheme", "addlist", "proxy",
    "socks", "share", "login", "iv", "c", "s", "username", "setlanguage", "boost",
}
MAX_MENTIONS = 10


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


def _plain_mentions(text: str) -> list[str]:
    """@usernames written as plain text (a description has no mention entities)."""
    found = []
    for match in _PLAIN_MENTION.finditer(text):
        try:
            locator = normalize_locator("@" + match.group("name"))
        except ValueError:
            continue
        if locator not in found:
            found.append(locator)
    return found


def _is_service(message) -> bool:
    return message is None or isinstance(message, types.MessageService)


def _text(message) -> str:
    return getattr(message, "message", None) or ""


def _has_media(message) -> bool:
    media = getattr(message, "media", None)
    return media is not None and not isinstance(
        media, (types.MessageMediaEmpty, types.MessageMediaWebPage))


def sample(messages: list, max_chars: int = 200) -> list[dict]:
    """Anonymous message excerpts, oldest first: id, date and text only."""
    out = []
    for message in messages:
        if _is_service(message):
            continue
        text = _text(message)
        if len(text) > max_chars:
            text = text[:max_chars] + "…"
        if _has_media(message):
            text = "[media] " + text if text else "[media]"
        date = getattr(message, "date", None)
        out.append({"id": message.id, "date": date.isoformat() if date else None, "text": text})
    out.sort(key=lambda item: item["id"])
    return out


def activity(messages: list, now: datetime) -> dict:
    """Message count over the last 7 days and the newest message time (unix seconds)."""
    cutoff = now - timedelta(days=7)
    count, newest = 0, None
    for message in messages:
        if _is_service(message):
            continue
        date = getattr(message, "date", None)
        if date is None:
            continue
        if date.tzinfo is None:
            date = date.replace(tzinfo=timezone.utc)
        if date >= cutoff:
            count += 1
        if newest is None or date > newest:
            newest = date
    return {"messages_7d": count, "last_message_at": int(newest.timestamp()) if newest else None}


def _entity_text(text: str, offset: int, length: int) -> str:
    # Telegram offsets count UTF-16 code units, not Python characters.
    units = text.encode("utf-16-le")
    return units[offset * 2:(offset + length) * 2].decode("utf-16-le", errors="ignore")


def _mentions(message) -> list[str]:
    text = _text(message)
    found = []
    for entity in getattr(message, "entities", None) or []:
        if isinstance(entity, types.MessageEntityMention):
            try:
                found.append(normalize_locator(_entity_text(text, entity.offset, entity.length)))
            except ValueError:
                continue
    return found


def _links(message) -> list[str]:
    urls = [_text(message)]
    urls += [e.url for e in getattr(message, "entities", None) or []
             if isinstance(e, types.MessageEntityTextUrl)]
    return public_links(" ".join(urls))


def _forward_source(message) -> str | None:
    fwd = getattr(message, "fwd_from", None)
    from_id = getattr(fwd, "from_id", None)
    if not isinstance(from_id, types.PeerChannel):
        return None  # Hidden sender, a user, or nothing to follow.
    chat = getattr(getattr(message, "forward", None), "chat", None)
    username = getattr(chat, "username", None)
    if username:  # Telegram's own data, so no length check (old usernames can be 4 chars).
        return "@" + username.lower()
    return None  # A chat without a public name cannot be visited.


def _is_bot(locator: str) -> bool:
    # Telegram reserves usernames ending in "bot" for bots.
    return locator.endswith("bot")


def traces(messages: list, about: str = "",
           known_people: set[str] = frozenset()) -> list[tuple[str, str, int]]:
    """Chats referenced by a chat: (locator, via, message_id), first seen first."""
    known_people = set(known_people)
    found: dict[tuple[str, str, int], None] = {}
    for locator in public_links(about or "") + _plain_mentions(about or ""):
        if locator not in known_people:
            found[(locator, "description", 0)] = None
    mention_counts: Counter[str] = Counter()
    first_mention: dict[str, int] = {}
    for message in messages:
        if _is_service(message):
            continue
        for locator in _links(message):
            if locator not in known_people:
                found[(locator, "message", message.id)] = None
        source = _forward_source(message)
        if source and source not in known_people:
            found[(source, "forward", message.id)] = None
        for locator in _mentions(message):
            if locator in known_people:
                continue
            mention_counts[locator] += 1
            first_mention.setdefault(locator, message.id)
    for locator, _ in mention_counts.most_common(MAX_MENTIONS):
        found[(locator, "mention", first_mention[locator])] = None
    return [item for item in found if not _is_bot(item[0])]


def people(messages: list) -> set[str]:
    """Lowercase @usernames of message authors who are users, not chats."""
    return {"@" + message.sender.username.lower() for message in messages
            if not _is_service(message)
            and isinstance(getattr(message, "sender", None), types.User)
            and message.sender.username}
