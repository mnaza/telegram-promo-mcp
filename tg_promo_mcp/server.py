from __future__ import annotations

import os
from typing import Any

from mcp.server import MCPServer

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


@mcp.tool()
async def account_status() -> dict[str, Any]:
    """Identify the signed-in personal Telegram account and count allowed targets."""
    return await service.account_status()


@mcp.tool()
def list_targets() -> list[dict[str, Any]]:
    """List groups and channels explicitly authorized by the account owner."""
    return store.targets()


@mcp.tool()
async def recent_messages(target: str, limit: int = 10,
                          thread_id: int | None = None) -> dict[str, Any]:
    """Read recent context in an allowed group/channel; thread_id reads comments to a channel post."""
    return await service.recent(target, limit, thread_id)


@mcp.tool()
async def prepare_publication(target: str, text: str, kind: Kind = "post",
                              reference_message_id: int | None = None,
                              disable_link_preview: bool = False) -> dict[str, Any]:
    """Save an immutable draft for a post, article, announcement, group reply, or channel comment. Does not publish."""
    return await service.prepare(target, text, kind, reference_message_id,
                                 disable_link_preview)


@mcp.tool()
def list_drafts(limit: int = 20) -> list[dict[str, Any]]:
    """List recent drafts and publishing progress."""
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    return store.list_drafts(limit)


@mcp.tool()
def view_draft(draft_id: str) -> dict[str, Any]:
    """Show the exact text, target, approval status and sent message IDs of a draft."""
    return brief(store.draft(draft_id))


@mcp.tool()
async def publish_next_part(draft_id: str) -> dict[str, Any]:
    """Send one part of a locally approved draft. Repeated calls progress an article, subject to rate limits."""
    return await service.publish_next_part(draft_id)


@mcp.tool()
async def start_crawl(seeds: list[str], include_joined: bool = False,
                      max_depth: int = 2, max_nodes: int = 30,
                      recent_limit: int = 5,
                      include_recommendations: bool = True) -> dict[str, Any]:
    """Start a bounded spider from public usernames/links or your joined group/channel dialogs. No joining or posting."""
    return await crawler.start(seeds, include_joined, max_depth, max_nodes,
                               recent_limit, include_recommendations)


@mcp.tool()
async def crawl_next(crawl_id: str) -> dict[str, Any]:
    """Inspect one channel/group, follow public links and linked discussions, and return progress."""
    return await crawler.next(crawl_id)


@mcp.tool()
def crawl_report(crawl_id: str, query: str = "", edge_offset: int = 0,
                 edge_limit: int = 200) -> dict[str, Any]:
    """Show discovered channels/groups and link sources; query filters titles and descriptions."""
    return crawl_store.report(crawl_id, query, edge_offset, edge_limit)


@mcp.tool()
def list_crawls(limit: int = 20) -> list[dict[str, Any]]:
    """List recent spider runs and their status."""
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    return crawl_store.list_crawls(limit)


@mcp.tool()
def stop_crawl(crawl_id: str) -> dict[str, Any]:
    """Stop a spider run without changing any publication permissions."""
    crawl_store.stop(crawl_id)
    return {"crawl_id": crawl_id, "status": "stopped"}


def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
