from __future__ import annotations

import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from tg_promo_mcp.crawler import CrawlStore

OLD_DDL = """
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
"""

META = {"peer_id": -100123, "title": "T", "username": "t", "kind": "channel",
        "about": "about", "participants_count": 10, "messages_7d": 5,
        "last_message_at": 1700000000}


class TopicStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "t.sqlite3"
        self.store = CrawlStore(self.path)

    def tearDown(self):
        self.temp.cleanup()

    def sql(self, query, *args):
        db = sqlite3.connect(self.path)
        try:
            db.execute(query, args)
            db.commit()
        finally:
            db.close()

    def reopen_slot(self, crawl_id):
        self.sql("UPDATE crawls SET next_allowed_at=0 WHERE id=?", crawl_id)

    def topic_crawl(self, seeds=("@seedchat",), **kw):
        kw.setdefault("max_depth", 2)
        kw.setdefault("max_nodes", 20)
        return self.store.start(list(seeds), recent_limit=5, topic="cats", **kw)

    def claim_await(self, crawl_id, candidates=(), discussion_peer_id=None):
        self.reopen_slot(crawl_id)
        node = self.store.claim(crawl_id)
        self.assertEqual(node["state"], "node")
        self.store.await_rating(crawl_id, node["locator"], metadata=META,
                                candidates=list(candidates),
                                discussion_peer_id=discussion_peer_id)
        return node

    def statuses(self, crawl_id):
        return {n["locator"]: n["status"] for n in self.store.report(crawl_id)["nodes"]}

    def test_rate_enqueues_only_good_chats(self):
        cid = self.topic_crawl(["@seed1", "@seed2"])
        first = self.claim_await(cid, [("@alpha", "message", 1), ("@bravo", "message", 2)])
        self.assertEqual(first["topic"], "cats")
        self.assertEqual(first["sample_size"], 15)
        second = self.claim_await(cid, [("@carol", "message", 3)])
        res = self.store.rate(cid, first["locator"], 7, "relevant")
        self.assertEqual(res, {"locator": first["locator"], "score": 7, "enqueued": 2})
        self.assertEqual(self.store.rate(cid, second["locator"], 3, "meh")["enqueued"], 0)
        rep = self.store.report(cid)
        self.assertEqual(self.statuses(cid)["@alpha"], "pending")
        self.assertNotIn("@carol", self.statuses(cid))
        # A low-rated chat keeps no edges to chats outside the crawl.
        self.assertNotIn((second["locator"], "@carol"),
                         {(e["source"], e["destination"]) for e in rep["edges"]})

    def test_rate_respects_depth_and_node_limits(self):
        cid = self.topic_crawl(max_depth=0)
        self.claim_await(cid, [("@alpha", "message", 1)])
        self.assertEqual(self.store.rate(cid, "@seedchat", 9, "x")["enqueued"], 0)
        cid = self.topic_crawl(max_nodes=2)
        self.claim_await(cid, [("@alpha", "message", 1), ("@bravo", "message", 2)])
        self.assertEqual(self.store.rate(cid, "@seedchat", 9, "x")["enqueued"], 1)

    def test_rate_rejects_bad_calls(self):
        cid = self.topic_crawl(["@seed1", "@seed2"])
        node = self.claim_await(cid, [("@alpha", "message", 1)])
        loc = node["locator"]
        other = "@seed2" if loc == "@seed1" else "@seed1"
        with self.assertRaises(ValueError):
            self.store.rate(cid, other, 5, "pending node")
        for score, reason in [(11, "ok"), (-1, "ok"), (5, "x" * 301)]:
            with self.assertRaises(ValueError):
                self.store.rate(cid, loc, score, reason)
        self.assertEqual(self.store.rate(cid, loc, 5, "x" * 300)["score"], 5)
        with self.assertRaises(ValueError):
            self.store.rate(cid, loc, 5, "twice")
        self.assertNotIn("@alpha", self.statuses(cid))

    def test_stale_awaiting_goes_back_to_pending(self):
        cid = self.topic_crawl()
        node = self.claim_await(cid, [("@alpha", "message", 1)])
        self.sql("UPDATE crawl_nodes SET visited_at=? WHERE crawl_id=?",
                 int(time.time()) - 901, cid)
        self.reopen_slot(cid)
        again = self.store.claim(cid)
        self.assertEqual((again["state"], again["locator"]), ("node", node["locator"]))
        with self.assertRaises(ValueError):
            self.store.rate(cid, node["locator"], 8, "late")
        self.assertNotIn("@alpha", self.statuses(cid))

    def test_needs_rating_instead_of_done(self):
        cid = self.topic_crawl()
        node = self.claim_await(cid)
        self.reopen_slot(cid)
        res = self.store.claim(cid)
        self.assertEqual(res["state"], "needs_rating")
        self.assertEqual(res["locators"], [node["locator"]])
        cid = self.topic_crawl(["@seed1", "@seed2"])
        node = self.claim_await(cid)
        self.reopen_slot(cid)
        res = self.store.claim(cid, max_unrated=1)
        self.assertEqual(res["state"], "needs_rating")
        self.assertEqual(res["locators"], [node["locator"]])

    def test_needs_rating_says_when_oldest_goes_stale(self):
        cid = self.topic_crawl()
        node = self.claim_await(cid)
        self.sql("UPDATE crawl_nodes SET visited_at=? WHERE locator=?",
                 int(time.time()) - 600, node["locator"])
        self.reopen_slot(cid)
        res = self.store.claim(cid)
        self.assertEqual(res["state"], "needs_rating")
        self.assertIn(res["retry_after_seconds"], range(298, 301))
        self.sql("UPDATE crawl_nodes SET visited_at=? WHERE locator=?",
                 int(time.time()) - 899, node["locator"])
        self.assertEqual(self.store.claim(cid)["retry_after_seconds"], 1)

    def test_drop_person_frees_slot(self):
        cid = self.topic_crawl(max_nodes=2)
        self.claim_await(cid, [("@alice1", "message", 1)])
        self.assertEqual(self.store.rate(cid, "@seedchat", 9, "x")["enqueued"], 1)
        self.store.drop_person(cid, "@alice1")
        rep = self.store.report(cid)
        self.assertNotIn("@alice1", [n["locator"] for n in rep["nodes"]])
        self.assertEqual(rep["edges"], [])
        self.sql("UPDATE crawl_nodes SET status='awaiting_rating' WHERE crawl_id=?", cid)
        self.store.await_rating(cid, "@seedchat", metadata=META,
                                candidates=[("@carol", "message", 2)], discussion_peer_id=None)
        self.assertEqual(self.store.rate(cid, "@seedchat", 9, "x")["enqueued"], 1)

    def test_merge_into_dedupes_discussion_group(self):
        cid = self.topic_crawl(["@channel", "@other"])
        self.claim_await(cid, [("@partnergroup", "message", 1)], discussion_peer_id=-100789)
        self.claim_await(cid, [("@partnergroup", "message", 2)])
        self.assertEqual(self.store.known_peer(cid, -100789, exclude="@partnergroup"),
                         "@channel")
        self.assertIsNone(self.store.known_peer(cid, -100789, exclude="@channel"))
        self.sql("INSERT INTO crawl_nodes(crawl_id, locator, depth, status) "
                 "VALUES (?, '@partnergroup', 1, 'pending')", cid)
        self.store.merge_into(cid, "@partnergroup", "@channel")
        rep = self.store.report(cid)
        self.assertNotIn("@partnergroup", [n["locator"] for n in rep["nodes"]])
        dests = {(e["source"], e["destination"]) for e in rep["edges"]}
        self.assertIn(("@other", "@channel"), dests)
        self.assertNotIn("@partnergroup", {d for _, d in dests})

    def test_report_sorted_and_filtered_by_score(self):
        cid = self.topic_crawl(["@seed1", "@seed2", "@seed3"])
        for score in (4, 9):
            node = self.claim_await(cid)
            self.store.rate(cid, node["locator"], score, "r")
        rep = self.store.report(cid)
        self.assertEqual([n["score"] for n in rep["nodes"]], [9, 4, None])
        self.assertEqual(rep["topic"], "cats")
        self.assertEqual([n["score"] for n in self.store.report(cid, min_score=5)["nodes"]], [9])

    def test_start_validates_topic_arguments(self):
        for kw in ({"topic": ""}, {"topic": "x" * 501}, {"topic": "t", "min_score": 11},
                   {"topic": "t", "sample_size": 0}, {"topic": "t", "sample_size": 31}):
            with self.assertRaises(ValueError):
                self.store.start(["@alpha"], 1, 5, 5, **kw)

    def test_legacy_crawl_unchanged(self):
        cid = self.store.start(["@alpha"], 1, 5, 5)
        node = self.store.claim(cid)
        self.assertEqual(node["state"], "node")
        self.assertNotIn("topic", node)
        self.store.finish(cid, "@alpha", status="found", metadata={"about": ""})
        self.reopen_slot(cid)
        self.assertEqual(self.store.claim(cid)["state"], "done")

    def test_migrates_old_database(self):
        path = Path(self.temp.name) / "old.sqlite3"
        db = sqlite3.connect(path)
        db.executescript(OLD_DDL)
        db.execute("INSERT INTO crawls VALUES ('old', 'running', 1, 1, 5, 5, 1, 0)")
        db.execute("INSERT INTO crawl_nodes(crawl_id, locator, depth, status) "
                   "VALUES ('old', '@legacy', 0, 'pending')")
        db.commit()
        db.close()
        store = CrawlStore(path)
        CrawlStore(path)  # migration is idempotent
        rep = store.report("old")
        self.assertEqual([n["locator"] for n in rep["nodes"]], ["@legacy"])
        self.assertIsNone(rep["topic"])
        node = store.claim("old")
        self.assertEqual((node["state"], node["locator"]), ("node", "@legacy"))


if __name__ == "__main__":
    unittest.main()
