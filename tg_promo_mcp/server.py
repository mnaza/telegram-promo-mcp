from __future__ import annotations

import functools
import inspect
import os
from typing import Any, Callable

from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from telethon import errors

from .config import load_config
from .crawler import CrawlStore, CrawlerService
from .service import Kind, PromotionService, brief
from .store import Store


os.umask(0o077)
config = load_config()
store = Store(config.db_path)
service = PromotionService(config, store)
crawl_store = CrawlStore(config.db_path)
crawler = CrawlerService(config, crawl_store)
mcp = MCPServer("Telegram Publishing")

# Failures the model should read and act on (validation, blocked sends, a missing
# login, Telegram refusals). Anything else is a crash and stays generic.
_ANTICIPATED = (ValueError, RuntimeError, errors.RPCError)


def _explained(fn: Callable[..., Any]) -> Callable[..., Any]:
    if inspect.iscoroutinefunction(fn):
        @functools.wraps(fn)
        async def run_async(*args: Any, **kwargs: Any) -> Any:
            try:
                return await fn(*args, **kwargs)
            except _ANTICIPATED as exc:
                raise ToolError(str(exc)) from exc
        return run_async

    @functools.wraps(fn)
    def run(*args: Any, **kwargs: Any) -> Any:
        try:
            return fn(*args, **kwargs)
        except _ANTICIPATED as exc:
            raise ToolError(str(exc)) from exc
    return run


def tool() -> Callable[[Callable[..., Any]], Any]:
    return lambda fn: mcp.tool()(_explained(fn))


@tool()
async def account_status() -> dict[str, Any]:
    """Identify the signed-in personal Telegram account and count allowed targets."""
    return await service.account_status()


@tool()
async def list_targets() -> list[dict[str, Any]]:
    """List groups and channels authorized by the account owner, with can_write and the reason (write_block) when the account cannot write there."""
    return await service.list_targets()


@tool()
async def recent_messages(target: str, limit: int = 10,
                          thread_id: int | None = None, offset_id: int = 0) -> dict[str, Any]:
    """Read recent context in an allowed group/channel; thread_id reads comments to a channel post; offset_id pages back (messages older than that ID)."""
    return await service.recent(target, limit, thread_id, offset_id)


@tool()
async def search_messages(target: str, query: str, limit: int = 20, offset_id: int = 0,
                          since_days: int | None = None) -> dict[str, Any]:
    """Search messages by keyword in an allowed group/channel (all forum topics), newest first. Read-only. Page with next_offset_id; since_days limits age."""
    return await service.search(target, query, limit, offset_id, since_days)


@tool()
async def prepare_publication(target: str, text: str, kind: Kind = "post",
                              reference_message_id: int | None = None,
                              disable_link_preview: bool = False) -> dict[str, Any]:
    """Save an immutable draft for a post, article, announcement, group reply, or channel comment. Does not publish."""
    return await service.prepare(target, text, kind, reference_message_id,
                                 disable_link_preview)


@tool()
def list_drafts(limit: int = 20) -> list[dict[str, Any]]:
    """List recent drafts and publishing progress."""
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    return store.list_drafts(limit)


@tool()
def view_draft(draft_id: str) -> dict[str, Any]:
    """Show the exact text, target, approval status and sent message IDs of a draft."""
    return brief(store.draft(draft_id))


@tool()
async def publish_next_part(draft_id: str) -> dict[str, Any]:
    """Send one part of a locally approved draft. Repeated calls progress an article, subject to rate limits."""
    return await service.publish_next_part(draft_id)


@tool()
async def start_crawl(seeds: list[str] | None = None, include_joined: bool = False,
                      max_depth: int = 2, max_nodes: int = 30,
                      recent_limit: int = 5,
                      include_recommendations: bool | None = None,
                      topic: str | None = None, keywords: list[str] | None = None,
                      min_score: int = 6, sample_size: int = 15) -> dict[str, Any]:
    """Start a bounded spider from public usernames/links or your joined dialogs. No joining or posting.

    With `topic` the AI rates chats with rate_chat: chats rated min_score or higher are
    explored further. `keywords` (up to 10) add seeds found by searching public chats by
    name and messages in the user's own chats (including private groups the user is in);
    samples of those chats are then shown to the AI.
    Recommendations default to off in topic mode and on otherwise."""
    return await crawler.start(seeds or [], include_joined, max_depth, max_nodes,
                               recent_limit, include_recommendations, topic=topic,
                               keywords=keywords or [], min_score=min_score,
                               sample_size=sample_size)


@tool()
async def crawl_next(crawl_id: str, batch: int = 3) -> dict[str, Any]:
    """Inspect up to `batch` (1-5, default 3) chats and return progress.

    In topic mode `chats` each carry an anonymised `sample` of recent messages. Call
    rate_chat for every returned chat, then call crawl_next again until state is done.
    State `needs_rating` means chats are still to rate: `locators` lists them and
    `retry_after_seconds` says when the oldest unrated one is visited again. `skipped`
    is a list of objects with a `reason` (and `locator`, except for people). Short waits (up to 30 s, at most 60 s
    per call) are handled inside the call; longer ones return `wait` with
    retry_after_seconds."""
    return await crawler.next(crawl_id, batch)


@tool()
def rate_chat(crawl_id: str, locator: str, score: int, reason: str) -> dict[str, Any]:
    """Rate a chat returned by crawl_next: an integer 0-10 for how much people discuss the
    topic in this chat now (not just how related it is). 6 or more means worth exploring
    from. `reason` is at most 300 characters. In `reason`, do not quote messages or
    name people."""
    return crawl_store.rate(crawl_id, locator, score, reason)


@tool()
def crawl_report(crawl_id: str, query: str = "", edge_offset: int = 0,
                 edge_limit: int = 200, min_score: int | None = None) -> dict[str, Any]:
    """Show discovered channels/groups and link sources; query filters titles and descriptions; min_score keeps only chats rated at least that."""
    return crawl_store.report(crawl_id, query, edge_offset, edge_limit, min_score)


@tool()
def list_crawls(limit: int = 20) -> list[dict[str, Any]]:
    """List recent spider runs and their status."""
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    return crawl_store.list_crawls(limit)


@tool()
def stop_crawl(crawl_id: str) -> dict[str, Any]:
    """Stop a spider run without changing any publication permissions."""
    crawl_store.stop(crawl_id)
    return {"crawl_id": crawl_id, "status": "stopped"}


def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
