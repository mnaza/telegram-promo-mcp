from __future__ import annotations

import tempfile
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from telethon import types, utils

from tg_promo_mcp.config import Config
from tg_promo_mcp.service import PromotionService, split_article
from tg_promo_mcp.store import PublishBlocked, Store


class FakeClient:
    def __init__(self):
        self.channel = types.Channel(123, "Product Channel", types.ChatPhotoEmpty(),
                                     datetime.now(timezone.utc), broadcast=True, creator=True,
                                     access_hash=456, username="productchannel")
        self.group = types.Channel(789, "Partner Group", types.ChatPhotoEmpty(),
                                   datetime.now(timezone.utc), megagroup=True,
                                   access_hash=999, username="partnergroup")
        self.sent: list[tuple[object, str, dict]] = []
        self.read_calls: list[dict] = []
        self.next_error: Exception | None = None
        self.get_me_error: Exception | None = None

    async def get_entity(self, target):
        if isinstance(target, str) and target.lstrip("-").isdigit():
            # Real Telethon treats a numeric string as a username/phone and fails.
            raise ValueError(f'Cannot find any entity corresponding to "{target}"')
        if str(target) in ("@productchannel", "productchannel", str(utils.get_peer_id(self.channel))):
            return self.channel
        if str(target) in ("@partnergroup", "partnergroup", str(utils.get_peer_id(self.group))):
            return self.group
        raise ValueError("Unknown entity")

    async def get_me(self):
        if self.get_me_error:
            exc, self.get_me_error = self.get_me_error, None
            raise exc
        return SimpleNamespace(id=1, username="owner", first_name="Owner", bot=False)

    async def get_messages(self, entity, ids=None, limit=None, **kwargs):
        if ids is not None:
            return SimpleNamespace(id=ids) if ids == 42 else None
        self.read_calls.append(dict(kwargs, limit=limit))
        if kwargs.get("search"):
            now = datetime.now(timezone.utc)
            found = [SimpleNamespace(id=i, date=now - timedelta(days=i), raw_text=f"какой vpn {i}",
                                     reply_to_msg_id=None) for i in (3, 2, 1)]
            return found[:limit]
        return [SimpleNamespace(id=42, date=datetime.now(timezone.utc),
                                raw_text="A relevant post", reply_to_msg_id=None)]

    async def send_message(self, entity, text, **kwargs):
        if self.next_error:
            exc, self.next_error = self.next_error, None
            raise exc
        self.sent.append((entity, text, kwargs))
        return SimpleNamespace(id=100 + len(self.sent))


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        path = Path(self.temporary.name)
        self.config = Config(123, "dummy", path)
        self.store = Store(path / "test.sqlite3", min_interval=0,
                           target_daily_limit=20, global_daily_limit=30)
        self.fake = FakeClient()

        @asynccontextmanager
        async def factory(_config):
            yield self.fake

        self.service = PromotionService(self.config, self.store, factory)

    def tearDown(self):
        self.temporary.cleanup()

    def allow(self, entity):
        self.store.add_target(utils.get_peer_id(entity), entity.title, entity.username,
                              "channel" if entity.broadcast else "group")

    async def test_requires_allowlist_and_local_approval(self):
        with self.assertRaisesRegex(ValueError, "not allowed"):
            await self.service.prepare("@productchannel", "Announcement")
        self.allow(self.fake.channel)
        draft = await self.service.prepare("@productchannel", "Announcement")
        with self.assertRaises(PublishBlocked):
            await self.service.publish_next_part(draft["id"])
        self.store.approve(draft["id"])
        result = await self.service.publish_next_part(draft["id"])
        self.assertEqual(result["status"], "sent")
        self.assertEqual(self.fake.sent[0][1], "Announcement")
        with self.assertRaises(PublishBlocked):
            await self.service.publish_next_part(draft["id"])
        with self.assertRaisesRegex(ValueError, "already published"):
            await self.service.prepare("@productchannel", "Announcement")

    async def test_identical_pending_draft_is_reused(self):
        self.allow(self.fake.channel)
        draft = await self.service.prepare("@productchannel", "Announcement")
        duplicate = await self.service.prepare("@productchannel", "Announcement")
        self.assertEqual(duplicate["id"], draft["id"])

    async def test_comment_is_linked_to_channel_post(self):
        self.allow(self.fake.channel)
        draft = await self.service.prepare("@productchannel", "Relevant comment",
                                           kind="comment", reference_message_id=42)
        self.store.approve(draft["id"])
        await self.service.publish_next_part(draft["id"])
        self.assertEqual(self.fake.sent[-1][2]["comment_to"], 42)
        self.assertEqual(self.fake.sent[-1][2]["send_as"].id, 1)
        self.assertNotIn("reply_to", self.fake.sent[-1][2])
        with self.assertRaisesRegex(ValueError, "does not exist"):
            await self.service.prepare("@productchannel", "Comment", kind="comment",
                                       reference_message_id=999)

    async def test_article_advances_one_part_at_a_time(self):
        self.allow(self.fake.group)
        long_text = ("This is a paragraph with product details. " * 140) + "End."
        draft = await self.service.prepare("@partnergroup", long_text, kind="article")
        self.assertGreater(len(draft["parts"]), 1)
        self.assertTrue(all(len(part.encode("utf-16-le")) // 2 <= 3500
                            for part in draft["parts"]))
        self.store.approve(draft["id"])
        first = await self.service.publish_next_part(draft["id"])
        self.assertEqual(first["part"], 1)
        self.assertEqual(first["status"], "in_progress")
        while self.store.draft(draft["id"])["status"] != "sent":
            await self.service.publish_next_part(draft["id"])
        self.assertEqual(len(self.fake.sent), len(draft["parts"]))

    async def test_uncertain_send_needs_manual_reconciliation(self):
        self.allow(self.fake.channel)
        draft = await self.service.prepare("@productchannel", "New launch")
        self.store.approve(draft["id"])
        self.fake.next_error = OSError("connection lost")
        result = await self.service.publish_next_part(draft["id"])
        self.assertEqual(result["status"], "uncertain")
        with self.assertRaises(PublishBlocked):
            await self.service.publish_next_part(draft["id"])
        self.store.reconcile(draft["id"], sent_message_id=None)
        self.assertEqual((await self.service.publish_next_part(draft["id"]))["status"], "sent")

    async def test_get_me_failure_leaves_draft_approved(self):
        # send_as lookup happens before any message can be sent, so its failure
        # must not leave the draft reserved or mark it uncertain.
        self.allow(self.fake.group)
        draft = await self.service.prepare("@partnergroup", "Hello group")
        self.store.approve(draft["id"])
        self.fake.get_me_error = OSError("connection lost")
        with self.assertRaises(OSError):
            await self.service.publish_next_part(draft["id"])
        self.assertEqual(self.store.draft(draft["id"])["status"], "approved")
        self.assertEqual(self.fake.sent, [])
        self.assertEqual((await self.service.publish_next_part(draft["id"]))["status"], "sent")

    async def test_numeric_id_string_from_mcp_resolves_target(self):
        self.allow(self.fake.channel)
        peer = str(utils.get_peer_id(self.fake.channel))
        draft = await self.service.prepare(peer, "By ID")
        self.assertEqual(draft["peer_id"], int(peer))
        result = await self.service.recent(peer)
        self.assertEqual(result["target"], "Product Channel")

    async def test_search_messages_in_allowed_target(self):
        self.allow(self.fake.group)
        result = await self.service.search("@partnergroup", "vpn", limit=2)
        self.assertEqual(self.fake.read_calls[-1], {"search": "vpn", "offset_id": 0, "limit": 2})
        self.assertEqual([m["id"] for m in result["messages"]], [3, 2])
        self.assertEqual(result["next_offset_id"], 2)
        self.assertNotIn("sender", result["messages"][0])
        result = await self.service.search("@partnergroup", "vpn", limit=10, since_days=2)
        self.assertEqual([m["id"] for m in result["messages"]], [1])
        self.assertIsNone(result["next_offset_id"])

    async def test_search_messages_validation_and_allowlist(self):
        with self.assertRaisesRegex(ValueError, "not allowed"):
            await self.service.search("@partnergroup", "vpn")
        self.allow(self.fake.group)
        for kwargs in ({"query": " "}, {"query": "x" * 101}, {"query": "vpn", "limit": 51},
                       {"query": "vpn", "offset_id": -1}, {"query": "vpn", "since_days": 0}):
            with self.assertRaises(ValueError):
                await self.service.search("@partnergroup", **kwargs)

    async def test_recent_pages_back_with_offset_id(self):
        self.allow(self.fake.group)
        await self.service.recent("@partnergroup", 5, offset_id=100)
        self.assertEqual(self.fake.read_calls[-1], {"offset_id": 100, "limit": 5})

    async def test_revocation_blocks_approved_draft(self):
        self.allow(self.fake.channel)
        draft = await self.service.prepare("@productchannel", "Launch")
        self.store.approve(draft["id"])
        self.store.remove_target(utils.get_peer_id(self.fake.channel))
        with self.assertRaisesRegex(ValueError, "no longer allowed"):
            await self.service.publish_next_part(draft["id"])

    async def test_per_target_rate_limit(self):
        self.store.min_interval = 3600
        self.allow(self.fake.channel)
        first = await self.service.prepare("@productchannel", "First")
        second = await self.service.prepare("@productchannel", "Second")
        self.store.approve(first["id"])
        self.store.approve(second["id"])
        await self.service.publish_next_part(first["id"])
        with self.assertRaisesRegex(PublishBlocked, "Wait"):
            await self.service.publish_next_part(second["id"])
        self.assertEqual(len(self.fake.sent), 1)

    async def test_forbidden_send_is_known_not_sent_and_does_not_block_target(self):
        from telethon import errors
        self.allow(self.fake.group)
        draft = await self.service.prepare("@partnergroup", "Hello group")
        self.store.approve(draft["id"])
        self.fake.next_error = errors.ChatWriteForbiddenError(request=None)
        result = await self.service.publish_next_part(draft["id"])
        self.assertEqual(result["status"], "forbidden")
        self.assertIn("can't write", result["error"])
        self.assertEqual(self.store.draft(draft["id"])["status"], "approved")
        # No reconcile needed: the same draft goes out once writing is possible.
        self.assertEqual((await self.service.publish_next_part(draft["id"]))["status"], "sent")

    async def test_banned_in_channel_is_forbidden_too(self):
        from telethon import errors
        self.allow(self.fake.group)
        draft = await self.service.prepare("@partnergroup", "Hello group")
        self.store.approve(draft["id"])
        self.fake.next_error = errors.UserBannedInChannelError(request=None)
        self.assertEqual((await self.service.publish_next_part(draft["id"]))["status"], "forbidden")

    async def test_prepare_refuses_group_the_account_left(self):
        self.allow(self.fake.group)
        self.fake.group.left = True
        with self.assertRaisesRegex(ValueError, "not a member"):
            await self.service.prepare("@partnergroup", "Hello group")

    async def test_prepare_refuses_when_muted(self):
        self.allow(self.fake.group)
        self.fake.group.banned_rights = types.ChatBannedRights(
            until_date=datetime.now(timezone.utc) + timedelta(days=1), send_messages=True)
        with self.assertRaisesRegex(ValueError, "muted"):
            await self.service.prepare("@partnergroup", "Hello group")

    async def test_prepare_refuses_read_only_group(self):
        self.allow(self.fake.group)
        self.fake.group.default_banned_rights = types.ChatBannedRights(until_date=None, send_messages=True)
        with self.assertRaisesRegex(ValueError, "only admins"):
            await self.service.prepare("@partnergroup", "Hello group")

    async def test_prepare_refuses_post_to_foreign_channel(self):
        self.allow(self.fake.channel)
        self.fake.channel.creator = False
        with self.assertRaisesRegex(ValueError, "admin"):
            await self.service.prepare("@productchannel", "Announcement")
        # A comment goes to the discussion group, not the channel itself.
        await self.service.prepare("@productchannel", "Comment", kind="comment", reference_message_id=42)

    async def test_publish_checks_rights_before_reserving(self):
        self.allow(self.fake.group)
        draft = await self.service.prepare("@partnergroup", "Hello group")
        self.store.approve(draft["id"])
        self.fake.group.left = True
        with self.assertRaisesRegex(PublishBlocked, "not a member"):
            await self.service.publish_next_part(draft["id"])
        self.assertEqual(self.store.draft(draft["id"])["status"], "approved")
        self.assertEqual(self.fake.sent, [])

    async def test_list_targets_reports_write_access(self):
        self.allow(self.fake.group)
        self.allow(self.fake.channel)
        self.fake.group.left = True
        targets = {t["title"]: t for t in await self.service.list_targets()}
        self.assertFalse(targets["Partner Group"]["can_write"])
        self.assertIn("not a member", targets["Partner Group"]["write_block"])
        self.assertTrue(targets["Product Channel"]["can_write"])

    def test_utf16_split_emoji(self):
        parts = split_article("😀" * 3500, max_units=3500)
        self.assertEqual(len(parts), 2)
        self.assertEqual("".join(parts), "😀" * 3500)


if __name__ == "__main__":
    unittest.main()
