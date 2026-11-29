from __future__ import annotations

import builtins
import io
import tempfile
import time
import unittest
from contextlib import asynccontextmanager, redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from telethon import errors, functions, types, utils

from tg_promo_mcp import cli
from tg_promo_mcp.store import Store


def channel(left: bool) -> types.Channel:
    return types.Channel(id=1234567890, title="Chat", photo=types.ChatPhotoEmpty(),
                         date=datetime.now(timezone.utc), username="chatroom",
                         megagroup=True, left=left)


class FakeClient:
    def __init__(self, entity, join_error=None):
        self.entity = entity
        self.join_error = join_error
        self.requests = []

    async def get_entity(self, ref):
        return self.entity

    async def __call__(self, request):
        self.requests.append(request)
        if isinstance(request, functions.channels.JoinChannelRequest):
            if self.join_error:
                raise self.join_error
            return None
        return types.messages.ChatFull(
            full_chat=types.ChannelFull(
                id=1, about="", read_inbox_max_id=0, read_outbox_max_id=0,
                unread_count=0, chat_photo=types.PhotoEmpty(id=0), notify_settings=types.PeerNotifySettings(),
                bot_info=[], pts=0, participants_count=42),
            chats=[], users=[])

    def joins(self):
        return [r for r in self.requests if isinstance(r, functions.channels.JoinChannelRequest)]


class JoinTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.temp.name) / "s.sqlite3")

    def tearDown(self):
        self.temp.cleanup()

    async def run_allow(self, client, target="@chatroom", typed="", join=True):
        @asynccontextmanager
        async def factory(_config):
            yield client

        out = io.StringIO()
        with mock.patch.object(builtins, "input", return_value=typed), redirect_stdout(out):
            await cli.allow(None, self.store, target, join=join, client_factory=factory)
        return out.getvalue()

    def join_rows(self):
        with self.store._db() as db:
            return db.execute("SELECT * FROM joins").fetchall()

    async def test_join_requires_typed_confirmation(self):
        client = FakeClient(channel(left=True))
        out = await self.run_allow(client, typed="yes")
        self.assertIn("Cancelled", out)
        self.assertEqual(client.joins(), [])
        self.assertEqual(self.store.targets(), [])

    async def test_join_then_allow(self):
        client = FakeClient(channel(left=True))
        peer_id = utils.get_peer_id(client.entity)
        out = await self.run_allow(client, typed=f"JOIN {peer_id}")
        self.assertEqual(len(client.joins()), 1)
        self.assertEqual([t["peer_id"] for t in self.store.targets()], [peer_id])
        self.assertEqual(len(self.join_rows()), 1)
        self.assertIn("42", out)

    async def test_join_limit(self):
        for _ in range(5):
            self.store.record_join(-100)
        client = FakeClient(channel(left=True))
        peer_id = utils.get_peer_id(client.entity)
        with self.assertRaisesRegex(ValueError, "Join limit"):
            await self.run_allow(client, typed=f"JOIN {peer_id}")
        self.assertEqual(client.joins(), [])
        self.assertEqual(self.store.targets(), [])

    async def test_old_joins_do_not_count(self):
        with self.store._db() as db:
            for _ in range(5):
                db.execute("INSERT INTO joins(peer_id, joined_at) VALUES(1, ?)",
                           (int(time.time()) - 86401,))
        self.store.reserve_join()

    async def test_join_rejects_ids_and_invites(self):
        client = FakeClient(channel(left=True))
        for bad in ("-1001234", "https://t.me/+abc", "https://t.me/joinchat/abc"):
            with self.assertRaisesRegex(ValueError, "--join needs a public"):
                await self.run_allow(client, target=bad)
        self.assertEqual(client.requests, [])

    async def test_already_member_skips_join(self):
        client = FakeClient(channel(left=False))
        await self.run_allow(client)
        self.assertEqual(client.joins(), [])
        self.assertEqual(len(self.store.targets()), 1)
        self.assertEqual(self.join_rows(), [])

    async def test_flood_wait_is_reported_and_not_recorded(self):
        client = FakeClient(channel(left=True), join_error=errors.FloodWaitError(request=None, capture=33))
        peer_id = utils.get_peer_id(client.entity)
        with self.assertRaisesRegex(ValueError, "wait 33 s"):
            await self.run_allow(client, typed=f"JOIN {peer_id}")
        self.assertEqual(self.join_rows(), [])
        self.assertEqual(self.store.targets(), [])


    async def test_join_request_sent_is_counted_but_not_allowed(self):
        client = FakeClient(channel(left=True), join_error=errors.InviteRequestSentError(None))
        peer_id = utils.get_peer_id(client.entity)
        out = await self.run_allow(client, typed=f"JOIN {peer_id}")
        self.assertIn("awaiting approval", out)
        self.assertNotIn("Allowed", out)
        self.assertEqual([r["peer_id"] for r in self.join_rows()], [peer_id])
        self.assertEqual(self.store.targets(), [])

    async def test_other_join_errors_are_reported_and_not_recorded(self):
        client = FakeClient(channel(left=True), join_error=errors.ChannelsTooMuchError(None))
        peer_id = utils.get_peer_id(client.entity)
        with self.assertRaisesRegex(ValueError, "Telegram refused to join"):
            await self.run_allow(client, typed=f"JOIN {peer_id}")
        self.assertEqual(self.join_rows(), [])
        self.assertEqual(self.store.targets(), [])

if __name__ == "__main__":
    unittest.main()
