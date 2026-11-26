from __future__ import annotations

import tempfile
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from telethon import errors, functions, types, utils

from tg_promo_mcp.config import Config
from tg_promo_mcp.crawler import CrawlStore, CrawlerService, normalize_locator, public_links
from tg_promo_mcp.store import Store


class FakeCrawlClient:
    def __init__(self):
        self.channel = types.Channel(123, "Product Channel", types.ChatPhotoEmpty(),
                                     datetime.now(timezone.utc), broadcast=True,
                                     access_hash=456, username="productchannel")
        self.group = types.Channel(789, "Partner Group", types.ChatPhotoEmpty(),
                                   datetime.now(timezone.utc), megagroup=True,
                                   access_hash=999, username="partnergroup")
        self.related = types.Channel(999, "Related Channel", types.ChatPhotoEmpty(),
                                     datetime.now(timezone.utc), broadcast=True,
                                     access_hash=555, username="relatedchannel")
        self.next_error = None
        self.dialogs = [SimpleNamespace(entity=self.channel), SimpleNamespace(entity=self.group),
                        SimpleNamespace(entity=object())]

    async def get_entity(self, locator):
        if self.next_error:
            error, self.next_error = self.next_error, None
            raise error
        if str(locator) in ("@productchannel", str(utils.get_peer_id(self.channel))):
            return self.channel
        if str(locator) in ("@partnergroup", str(utils.get_peer_id(self.group))):
            return self.group
        if str(locator) in ("@relatedchannel", str(utils.get_peer_id(self.related))):
            return self.related
        raise ValueError("Unknown public target")

    async def __call__(self, request):
        if isinstance(request, functions.channels.GetChannelRecommendationsRequest):
            return SimpleNamespace(chats=[self.related])
        if isinstance(request, functions.channels.GetFullChannelRequest):
            entity = request.channel
            if entity.id == self.channel.id:
                return SimpleNamespace(
                    full_chat=SimpleNamespace(about="See https://t.me/partnergroup "
                                                    "and https://t.me/productchannel",
                                              linked_chat_id=self.group.id,
                                              participants_count=1500),
                    chats=[self.channel, self.group])
            return SimpleNamespace(full_chat=SimpleNamespace(about="Community", linked_chat_id=None),
                                   chats=[self.group])
        raise AssertionError("Unexpected request")

    async def get_messages(self, entity, limit):
        if entity.id == self.channel.id:
            return [SimpleNamespace(id=42,
                                    raw_text="Mention https://t.me/partnergroup/7 and "
                                             "https://t.me/joinchat/secret",
                                    entities=None)]
        return []

    async def get_dialogs(self, limit):
        return self.dialogs


class CrawlerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        directory = Path(self.temp.name)
        self.config = Config(123, "dummy", directory)
        self.publications = Store(directory / "test.sqlite3")
        self.store = CrawlStore(directory / "test.sqlite3")
        self.fake = FakeCrawlClient()
        self.connections = 0

        @asynccontextmanager
        async def factory(_config):
            self.connections += 1
            yield self.fake

        self.service = CrawlerService(self.config, self.store, factory)

    def tearDown(self):
        self.temp.cleanup()

    def ready(self):
        with self.store._db() as db:
            db.execute("UPDATE crawls SET next_allowed_at=0")

    async def test_link_extraction_skips_private_invites_and_fake_domains(self):
        text = ("https://t.me/partnergroup/42 https://t.me/joinchat/secret "
                "https://t.me/+private https://t.me.evil.com/notreal "
                "https://t.me/s/productchannel/10")
        self.assertEqual(public_links(text), ["@partnergroup", "@productchannel"])
        self.assertEqual(normalize_locator("https://t.me/s/ProductChannel/7"), "@productchannel")
        with self.assertRaises(ValueError):
            normalize_locator("https://t.me/+private")

    async def test_crawls_discussion_and_never_allows_publication(self):
        job = await self.service.start(["@productchannel"], max_depth=2, max_nodes=3,
                                       include_recommendations=False)
        first = await self.service.next(job["crawl_id"])
        self.assertEqual(first["state"], "found")
        self.assertEqual(first["linked_discussion"], "Partner Group")
        self.assertEqual(first["new_nodes"], 1)
        self.assertNotIn("@productchannel", first["public_links"])  # Not a link to itself.
        self.assertEqual(self.store.report(job["crawl_id"])["nodes"][0]["participants_count"], 1500)
        self.assertEqual(self.publications.targets(), [])
        report = self.store.report(job["crawl_id"])
        self.assertEqual(len(report["edges"]), 3)  # Discussion, description and post.
        self.assertEqual(len(report["nodes"]), 2)
        paged = self.store.report(job["crawl_id"], edge_limit=1)
        self.assertEqual(paged["total_edges"], 3)
        self.assertEqual(paged["next_edge_offset"], 1)
        self.ready()
        second = await self.service.next(job["crawl_id"])
        self.assertEqual(second["state"], "found")
        self.ready()
        self.assertEqual((await self.service.next(job["crawl_id"]))["state"], "done")
        self.assertIn("Partner Group", [n["title"] for n in
                      self.store.report(job["crawl_id"], query="partner")["nodes"]])

    async def test_joined_dialogs_are_explicit_seeds_and_stop_works(self):
        job = await self.service.start([], include_joined=True, max_nodes=2, max_depth=0)
        self.assertEqual(job["seeds"], 2)
        self.store.stop(job["crawl_id"])
        self.assertEqual((await self.service.next(job["crawl_id"]))["state"], "stopped")

    async def test_recommendations_expand_to_related_channel(self):
        job = await self.service.start(["@productchannel"], max_nodes=3)
        result = await self.service.next(job["crawl_id"])
        self.assertIn("@relatedchannel", result["public_links"])
        self.assertIn("@relatedchannel", [n["locator"] for n in
                                           self.store.report(job["crawl_id"])["nodes"]])

    async def test_node_cap_and_flood_wait(self):
        job = await self.service.start(["@productchannel"], max_nodes=1)
        self.fake.next_error = errors.FloodWaitError(None, 60)
        waiting = await self.service.next(job["crawl_id"])
        self.assertEqual(waiting["state"], "wait")
        self.assertEqual(waiting["retry_after_seconds"], 60)
        self.assertEqual(self.store.report(job["crawl_id"])["counts"], {"pending": 1})
        self.ready()
        result = await self.service.next(job["crawl_id"])
        self.assertEqual(result["new_nodes"], 0)
        self.assertEqual(len(self.store.report(job["crawl_id"])["nodes"]), 1)

    async def test_self_link_dropped_when_seeded_by_id(self):
        job = await self.service.start([str(utils.get_peer_id(self.fake.channel))],
                                       max_nodes=5, include_recommendations=False)
        result = await self.service.next(job["crawl_id"])
        self.assertNotIn("@productchannel", result["public_links"])
        self.assertNotIn("@productchannel",
                         [e["destination"] for e in self.store.report(job["crawl_id"])["edges"]])

    async def test_duplicate_seeds_do_not_crowd_out_unique_ones(self):
        job = await self.service.start(["@productchannel", "@productchannel", "@partnergroup"],
                                       max_nodes=3, max_depth=0)
        self.assertEqual(job["seeds"], 2)
        locators = [n["locator"] for n in self.store.report(job["crawl_id"])["nodes"]]
        self.assertEqual(sorted(locators), ["@partnergroup", "@productchannel"])

    async def test_joined_dialog_duplicates_do_not_crowd_out_unique_ones(self):
        self.fake.dialogs = [SimpleNamespace(entity=self.fake.channel),
                             SimpleNamespace(entity=self.fake.group)]
        job = await self.service.start(["@productchannel"], include_joined=True,
                                       max_nodes=2, max_depth=0)
        self.assertEqual(job["seeds"], 2)

    async def test_no_connection_when_waiting_done_or_stopped(self):
        job = await self.service.start(["@productchannel"], max_nodes=1, max_depth=0)
        await self.service.next(job["crawl_id"])
        self.assertEqual(self.connections, 1)
        self.assertEqual((await self.service.next(job["crawl_id"]))["state"], "wait")
        self.ready()
        self.assertEqual((await self.service.next(job["crawl_id"]))["state"], "done")
        self.assertEqual((await self.service.next(job["crawl_id"]))["state"], "done")
        other = await self.service.start(["@productchannel"], max_nodes=1)
        self.store.stop(other["crawl_id"])
        self.assertEqual((await self.service.next(other["crawl_id"]))["state"], "stopped")
        self.assertEqual(self.connections, 1)


if __name__ == "__main__":
    unittest.main()
