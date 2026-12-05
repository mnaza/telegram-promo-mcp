from __future__ import annotations

import json
import sqlite3
import tempfile
import time
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from telethon import errors, functions, types, utils

from tg_promo_mcp.config import Config
from tg_promo_mcp.crawler import CrawlStore, CrawlerService

NOW = datetime.now(timezone.utc)
GROUP_TEXTS = ["GROUPTEXT one, ask @alice about it", "GROUPTEXT two, forwarded",
               "GROUPTEXT three"]
CHANNEL_TEXT = "CHANNELPOST product news"
OTHER_TEXT = "OTHERTEXT talk to @partnergroup"


def channel(id, title, username, **kw):
    return types.Channel(id, title, types.ChatPhotoEmpty(), NOW, access_hash=id * 7,
                         username=username, **kw)


def message(id, chat_id, text, *, sender=None, mention=None, forward_from=None):
    entities = None
    if mention:
        offset = len(text[:text.index(mention)].encode("utf-16-le")) // 2
        entities = [types.MessageEntityMention(offset, len(mention.encode("utf-16-le")) // 2)]
    fwd_from = None
    if forward_from is not None:
        fwd_from = types.MessageFwdHeader(NOW, from_id=types.PeerChannel(forward_from.id))
    msg = types.Message(id, types.PeerChannel(chat_id), NOW - timedelta(hours=id), text,
                        from_id=types.PeerUser(sender.id) if sender else None,
                        entities=entities, fwd_from=fwd_from)
    # What Telethon fills in from the entities that come with the history.
    msg._sender = sender
    msg._forward = SimpleNamespace(chat=forward_from) if forward_from is not None else None
    return msg


class FakeTopicClient:
    def __init__(self):
        self.channel = channel(123, "Product Channel", "productchannel", broadcast=True)
        self.group = channel(789, "Partner Group", "partnergroup", megagroup=True)
        self.other = channel(555, "Other Chat", "otherchat", megagroup=True)
        self.source = channel(321, "Source Channel", "sourcechan", broadcast=True)
        self.alice = types.User(5, access_hash=5, username="alice", first_name="Alice")
        self.bob = types.User(6, access_hash=6, username="bobby", first_name="Bob")
        self.private_group = False
        self.next_error = None
        self.entity_calls: list[str] = []
        self.history_calls: list[tuple[int, int]] = []
        self.search_results = SimpleNamespace(chats=[], users=[])
        self.search_messages: list = []
        self.search_requests: list[tuple[str, int]] = []
        self.message_searches: list[tuple[str, int]] = []
        self.by_name = {"@" + e.username: e for e in
                        (self.channel, self.group, self.other, self.source, self.alice)}

    async def get_entity(self, locator):
        self.entity_calls.append(str(locator))
        if self.next_error:
            error, self.next_error = self.next_error, None
            raise error
        for entity in self.by_name.values():
            if str(locator) in ("@" + entity.username, str(utils.get_peer_id(entity))):
                return entity
        raise ValueError("Unknown public target")

    async def __call__(self, request):
        if isinstance(request, functions.channels.GetFullChannelRequest):
            if request.channel.id == self.channel.id:
                return SimpleNamespace(
                    full_chat=SimpleNamespace(about="All about products",
                                              linked_chat_id=self.group.id,
                                              participants_count=1500),
                    chats=[self.channel, self.group])
            if request.channel.id == self.group.id:
                # Real Telegram: a discussion group links back to its parent channel.
                return SimpleNamespace(
                    full_chat=SimpleNamespace(about="Discussion", linked_chat_id=self.channel.id,
                                              participants_count=300),
                    chats=[self.group, self.channel])
            return SimpleNamespace(full_chat=SimpleNamespace(about="Community", linked_chat_id=None,
                                                             participants_count=40),
                                   chats=[request.channel])
        if isinstance(request, functions.contacts.SearchRequest):
            self.search_requests.append((request.q, request.limit))
            if isinstance(self.search_results, dict):
                return self.search_results.get(request.q, SimpleNamespace(chats=[], users=[]))
            return self.search_results
        if isinstance(request, functions.channels.GetChannelRecommendationsRequest):
            raise AssertionError("Recommendations are off by default in topic crawls")
        raise AssertionError("Unexpected request")

    async def iter_messages(self, entity, search=None, limit=None):
        assert entity is None
        self.message_searches.append((search, limit))
        for msg in self.search_messages:
            yield msg

    async def get_messages(self, entity, limit):
        self.history_calls.append((entity.id, limit))
        if entity.id == self.group.id:
            if self.private_group:
                raise errors.ChannelPrivateError(None)
            return [message(3, self.group.id, GROUP_TEXTS[0], sender=self.bob, mention="@alice"),
                    message(2, self.group.id, GROUP_TEXTS[1], sender=self.bob,
                            forward_from=self.source),
                    message(1, self.group.id, GROUP_TEXTS[2], sender=self.bob)]
        if entity.id == self.channel.id:
            return [message(1, self.channel.id, CHANNEL_TEXT)]
        if entity.id == self.other.id:
            return [message(1, self.other.id, OTHER_TEXT, sender=self.bob, mention="@partnergroup")]
        return []


class TopicCrawlTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        directory = Path(self.temp.name)
        self.path = directory / "test.sqlite3"
        self.store = CrawlStore(self.path)
        self.fake = FakeTopicClient()
        self.connections = 0
        self.sleeps: list[float] = []

        @asynccontextmanager
        async def factory(_config):
            self.connections += 1
            yield self.fake

        async def sleep(seconds):
            self.sleeps.append(seconds)
            self.ready()  # Time passes without the test waiting.

        self.service = CrawlerService(Config(123, "dummy", directory), self.store, factory,
                                      sleep=sleep)

    def tearDown(self):
        self.temp.cleanup()

    def sql(self, query, *args):
        db = sqlite3.connect(self.path)
        try:
            db.execute(query, args)
            db.commit()
        finally:
            db.close()

    def ready(self):
        self.sql("UPDATE crawls SET next_allowed_at=0")

    async def topic(self, seeds=("@productchannel",), **kw):
        job = await self.service.start(list(seeds), topic="product discussions", **kw)
        self.assertEqual(job["topic"], "product discussions")
        return job["crawl_id"]

    def nodes(self, crawl_id):
        return {n["locator"]: n for n in self.store.report(crawl_id)["nodes"]}

    async def test_keyword_search_seeds_public_and_joined_chats(self):
        pychat = channel(901, "Py Chat", "PyChat", megagroup=True)
        self.fake.search_results = SimpleNamespace(chats=[pychat], users=[self.fake.alice])
        joined = channel(555, "Joined", None, megagroup=True)
        private = types.User(7, access_hash=7, first_name="Eve")
        self.fake.search_messages = [SimpleNamespace(chat=joined), SimpleNamespace(chat=private),
                                     SimpleNamespace(chat=pychat)]
        job = await self.service.start([], topic="python", keywords=["  python  "])
        self.assertEqual(job["seeds"], 2)
        self.assertEqual(set(self.nodes(job["crawl_id"])),
                         {"@pychat", str(utils.get_peer_id(joined))})
        self.assertEqual(self.fake.search_requests, [("python", 10)])
        self.assertEqual(self.fake.message_searches, [("python", 20)])

    async def test_keyword_seeds_follow_explicit_seeds_and_fetch_missing_chat(self):
        pychat = channel(901, "Py Chat", "pychat", megagroup=True)
        self.fake.search_results = SimpleNamespace(chats=[pychat], users=[])
        fetched = SimpleNamespace(chat=None, get_chat=None)

        async def get_chat():
            return pychat
        fetched.get_chat = get_chat
        self.fake.search_messages = [fetched]
        job = await self.service.start(["@productchannel"], topic="python", keywords=["python"])
        self.assertEqual(set(self.nodes(job["crawl_id"])), {"@productchannel", "@pychat"})

    async def test_keywords_deduplicated_before_count_check(self):
        pychat = channel(901, "Py Chat", "pychat", megagroup=True)
        self.fake.search_results = SimpleNamespace(chats=[pychat], users=[])
        keywords = ["Python", " python "] + ["kw%02d" % i for i in range(9)] + ["KW00"]
        await self.service.start([], topic="python", keywords=keywords)
        self.assertEqual([q for q, _ in self.fake.search_requests],
                         ["Python"] + ["kw%02d" % i for i in range(9)])

    async def test_keywords_validation(self):
        for keywords, topic in ((["kw%d" % i for i in range(11)], "t"), (["x"], "t"),
                                (["x" * 65], "t"), (["python"], None)):
            with self.assertRaises(ValueError):
                await self.service.start([], topic=topic, keywords=keywords)
        self.assertEqual(self.connections, 0)

    async def test_keywords_without_results_fail(self):
        with self.assertRaisesRegex(ValueError, "No chats found for these keywords"):
            await self.service.start([], topic="t", keywords=["python"])

    async def test_topic_visit_returns_anonymous_sample_and_waits_for_rating(self):
        cid = await self.topic()
        result = await self.service.next(cid, batch=1)
        self.assertEqual(result["state"], "chats")
        self.assertEqual(result["topic"], "product discussions")
        self.assertEqual(result["min_score"], 6)
        [chat] = result["chats"]
        self.assertEqual(chat["locator"], "@productchannel")
        self.assertEqual(chat["discussion"], "Partner Group")
        self.assertEqual(chat["participants_count"], 1500)
        self.assertEqual(chat["messages_7d"], 3)
        self.assertEqual([m["text"] for m in chat["sample"]], list(reversed(GROUP_TEXTS)))
        self.assertNotIn(CHANNEL_TEXT, json.dumps(result))
        for item in chat["sample"]:
            self.assertEqual(set(item), {"id", "date", "text"})
        self.assertEqual(self.fake.history_calls, [(self.fake.group.id, 15)])
        report = self.store.report(cid)
        node = self.nodes(cid)["@productchannel"]
        self.assertEqual(node["status"], "awaiting_rating")
        self.assertEqual(node["discussion_peer_id"], utils.get_peer_id(self.fake.group))
        dumped = json.dumps(report)
        for text in GROUP_TEXTS:
            self.assertNotIn(text, dumped)
        self.assertNotIn("bobby", dumped)

    async def test_only_well_rated_chats_expand(self):
        good = await self.topic()
        await self.service.next(good, batch=1)
        self.assertEqual(self.store.rate(good, "@productchannel", 8, "on topic")["enqueued"], 2)
        nodes = self.nodes(good)
        self.assertEqual(nodes["@sourcechan"]["status"], "pending")  # Forward source.
        self.assertEqual(nodes["@alice"]["status"], "pending")  # Mention.
        self.assertNotIn("@bobby", nodes)  # A message author, never a candidate.

        bad = await self.topic()
        await self.service.next(bad, batch=1)
        self.assertEqual(self.store.rate(bad, "@productchannel", 2, "off topic")["enqueued"], 0)
        self.assertEqual(list(self.nodes(bad)), ["@productchannel"])

    async def test_mentions_of_low_rated_chat_leave_no_trace(self):
        cid = await self.topic()
        await self.service.next(cid, batch=1)
        self.store.rate(cid, "@productchannel", 1, "off topic")
        report = self.store.report(cid)
        self.assertNotIn("@alice", [n["locator"] for n in report["nodes"]])
        self.assertNotIn("@alice", [e["destination"] for e in report["edges"]])
        db = sqlite3.connect(self.path)
        try:
            for table in ("crawl_edges", "crawl_candidates"):
                self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table} "
                                            "WHERE destination='@alice'").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM crawl_nodes "
                                        "WHERE locator='@alice'").fetchone()[0], 0)
        finally:
            db.close()
        # Links to chats that never became nodes are not kept either.
        self.assertEqual([e for e in report["edges"] if e["source"] == "@productchannel"], [])

    async def test_mention_edge_written_when_enqueued(self):
        cid = await self.topic()
        await self.service.next(cid, batch=1)
        before = self.store.report(cid)["edges"]
        self.assertNotIn("mention", [e["via"] for e in before])
        self.store.rate(cid, "@productchannel", 8, "on topic")
        self.assertIn(("@productchannel", "@alice", "mention"),
                      [(e["source"], e["destination"], e["via"])
                       for e in self.store.report(cid)["edges"]])

    async def test_link_edges_kept_only_to_crawl_nodes(self):
        cid = await self.topic()
        await self.service.next(cid, batch=1)
        self.store.rate(cid, "@productchannel", 8, "on topic")
        edges = [(e["destination"], e["via"]) for e in self.store.report(cid)["edges"]]
        self.assertIn(("@sourcechan", "forward"), edges)

    async def test_keyword_seeds_leave_room_to_expand_and_rotate_keywords(self):
        def chats(prefix, n):
            return SimpleNamespace(users=[], chats=[
                channel(900 + 10 * ord(prefix[0]) + i, f"{prefix}{i}", f"{prefix}chat{i}",
                        megagroup=True) for i in range(n)])
        self.fake.search_results = {"aa": chats("aa", 3), "bb": chats("bb", 2)}
        job = await self.service.start([], topic="t", keywords=["aa", "bb"], max_nodes=4)
        self.assertEqual(set(self.nodes(job["crawl_id"])), {"@aachat0", "@bbchat0"})
        job = await self.service.start([], topic="t", keywords=["aa", "bb"], max_nodes=4,
                                       max_depth=0)
        self.assertEqual(set(self.nodes(job["crawl_id"])),
                         {"@aachat0", "@bbchat0", "@aachat1", "@bbchat1"})

    async def test_mention_of_known_node_kept_even_if_low_rated(self):
        cid = await self.topic(seeds=("@otherchat", "@partnergroup"))
        await self.service.next(cid, batch=1)
        self.store.rate(cid, "@otherchat", 1, "off topic")
        self.assertIn(("@otherchat", "@partnergroup", "mention"),
                      [(e["source"], e["destination"], e["via"])
                       for e in self.store.report(cid)["edges"]])

    async def test_person_mention_is_removed(self):
        cid = await self.topic()
        await self.service.next(cid, batch=1)
        self.store.rate(cid, "@productchannel", 8, "on topic")
        result = await self.service.next(cid, batch=2)
        self.assertEqual(result["state"], "chats")
        self.assertEqual([c["locator"] for c in result["chats"]], ["@sourcechan"])
        self.assertEqual(result["skipped"], [{"reason": "person"}])
        self.assertNotIn("alice", json.dumps(result).lower())
        report = self.store.report(cid)
        self.assertNotIn("@alice", [n["locator"] for n in report["nodes"]])
        self.assertNotIn("@alice", [e["destination"] for e in report["edges"]])

    async def test_linked_group_reached_twice_is_merged(self):
        cid = await self.topic(seeds=("@productchannel", "@otherchat"))
        first = await self.service.next(cid, batch=2)
        self.assertEqual([c["locator"] for c in first["chats"]], ["@productchannel", "@otherchat"])
        self.store.rate(cid, "@otherchat", 8, "on topic")
        self.assertEqual(self.nodes(cid)["@partnergroup"]["status"], "pending")
        result = await self.service.next(cid, batch=2)
        self.assertEqual(result["skipped"], [{"locator": "@partnergroup", "reason": "duplicate"}])
        self.assertEqual(result["chats"], [])
        # Nothing new to read: the channel is still waiting for its rating.
        self.assertEqual(result["state"], "needs_rating")
        self.assertEqual(result["locators"], ["@productchannel"])
        report = self.store.report(cid)
        self.assertNotIn("@partnergroup", [n["locator"] for n in report["nodes"]])
        self.assertIn(("@otherchat", "@productchannel"),
                      [(e["source"], e["destination"]) for e in report["edges"]])

    async def test_discussion_group_visited_first_samples_itself(self):
        cid = await self.topic(seeds=("@partnergroup", "@productchannel"))
        result = await self.service.next(cid, batch=2)
        [chat] = result["chats"]
        self.assertEqual(chat["locator"], "@partnergroup")
        self.assertEqual([m["text"] for m in chat["sample"]], list(reversed(GROUP_TEXTS)))
        self.assertIsNone(chat["discussion"])
        self.assertEqual(self.fake.history_calls, [(self.fake.group.id, 15)])
        self.assertEqual(result["skipped"], [{"locator": "@productchannel", "reason": "duplicate"}])
        node = self.nodes(cid)["@partnergroup"]
        self.assertEqual(node["discussion_peer_id"], utils.get_peer_id(self.fake.channel))
        self.assertNotIn("@productchannel", self.nodes(cid))
        self.assertNotIn("@productchannel",
                         [e["destination"] for e in self.store.report(cid)["edges"]])

    async def test_private_discussion_falls_back_to_channel_posts(self):
        self.fake.private_group = True
        cid = await self.topic()
        result = await self.service.next(cid, batch=1)
        [chat] = result["chats"]
        self.assertEqual([m["text"] for m in chat["sample"]], [CHANNEL_TEXT])
        self.assertEqual(chat["discussion"], "Partner Group")
        self.assertEqual(self.fake.history_calls, [(self.fake.group.id, 15),
                                                   (self.fake.channel.id, 15)])
        # The group was not part of this sample, so it is a chat of its own to visit.
        edges = self.store.report(cid)["edges"]
        self.assertIn(("@partnergroup", "discussion"),
                      [(e["destination"], e["via"]) for e in edges])
        self.assertIsNone(self.nodes(cid)["@productchannel"]["discussion_peer_id"])

    async def test_batch_and_short_waits_are_handled_in_call(self):
        cid = await self.topic(seeds=("@productchannel", "@otherchat", "@sourcechan"))
        self.sql("UPDATE crawls SET next_allowed_at=?", int(time.time()) + 2)
        result = await self.service.next(cid, batch=3)
        self.assertEqual(result["state"], "chats")
        self.assertEqual(len(result["chats"]), 3)
        self.assertTrue(self.sleeps)
        self.assertTrue(all(s <= 30 for s in self.sleeps))

        short = await self.topic()
        self.fake.next_error = errors.FloodWaitError(None, 10)
        result = await self.service.next(short, batch=1)
        self.assertEqual([c["locator"] for c in result["chats"]], ["@productchannel"])
        self.assertIn(10, self.sleeps)

        self.sleeps.clear()
        long = await self.topic()
        self.fake.next_error = errors.FloodWaitError(None, 120)
        result = await self.service.next(long, batch=1)
        self.assertEqual(result["state"], "wait")
        self.assertEqual(result["retry_after_seconds"], 120)
        self.assertEqual(result["chats"], [])
        self.assertNotIn(120, self.sleeps)
        self.assertEqual(self.nodes(long)["@productchannel"]["status"], "pending")

    async def test_unrated_backlog_blocks_new_visits(self):
        cid = await self.topic(seeds=("@productchannel", "@otherchat", "@sourcechan"))
        first = await self.service.next(cid, batch=3)
        self.assertEqual(len(first["chats"]), 3)
        calls, connections = len(self.fake.entity_calls), self.connections
        result = await self.service.next(cid, batch=3)
        self.assertEqual(result["state"], "needs_rating")
        self.assertEqual(sorted(result["locators"]),
                         ["@otherchat", "@productchannel", "@sourcechan"])
        self.assertIn(result["retry_after_seconds"], range(898, 901))
        self.assertEqual(len(self.fake.entity_calls), calls)
        self.assertEqual(self.connections, connections)
        with self.assertRaises(ValueError):
            await self.service.next(cid, batch=6)

    async def test_stale_awaiting_node_is_visited_again(self):
        cid = await self.topic()
        await self.service.next(cid, batch=1)
        self.ready()
        self.sql("UPDATE crawl_nodes SET visited_at=?", int(time.time()) - 901)
        connections = self.connections
        result = await self.service.next(cid, batch=1)
        self.assertEqual(result["state"], "chats")
        [chat] = result["chats"]
        self.assertEqual(chat["locator"], "@productchannel")
        self.assertEqual(len(chat["sample"]), 3)
        self.assertEqual(self.connections, connections + 1)
        self.assertEqual(self.nodes(cid)["@productchannel"]["status"], "awaiting_rating")

    async def test_finished_topic_crawl_answers_without_connecting(self):
        cid = await self.topic()
        await self.service.next(cid, batch=1)
        self.store.rate(cid, "@productchannel", 1, "off topic")
        connections = self.connections
        result = await self.service.next(cid, batch=3)
        self.assertEqual(result["state"], "done")
        self.assertEqual(result["topic"], "product discussions")
        self.assertEqual(self.connections, connections)

    async def test_failed_connection_leaves_node_pending(self):
        cid = await self.topic()

        @asynccontextmanager
        async def broken(_config):
            raise RuntimeError("Not logged in")
            yield

        self.service.client_factory = broken
        with self.assertRaises(RuntimeError):
            await self.service.next(cid, batch=1)
        self.assertEqual(self.nodes(cid)["@productchannel"]["status"], "pending")

    async def test_legacy_crawl_unchanged(self):
        job = await self.service.start(["@productchannel"], max_nodes=1,
                                       include_recommendations=False)
        self.assertIsNone(job["topic"])
        result = await self.service.next(job["crawl_id"])
        self.assertEqual(result["state"], "found")
        self.assertIn("public_links", result)


if __name__ == "__main__":
    unittest.main()
