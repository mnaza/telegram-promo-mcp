from __future__ import annotations

import builtins
import importlib
import io
import os
import sys
import tempfile
import unittest
from contextlib import asynccontextmanager, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from tg_promo_mcp import cli
from tg_promo_mcp.store import Store


class EntrypointTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.state = Path(self.temp.name) / "state"
        env = {"TG_API_ID": "123", "TG_API_HASH": "dummy", "TG_STATE_DIR": str(self.state)}
        self.env = mock.patch.dict(os.environ, env)
        self.env.start()
        self.umask = os.umask(0o022)  # The entry points change it; restore afterwards.

    def tearDown(self):
        os.umask(self.umask)
        self.env.stop()
        self.temp.cleanup()

    def draft(self) -> str:
        store = Store(self.state / "publishing.sqlite3")
        store.add_target(-1001, "Channel", "channel", "channel")
        return store.create_draft(-1001, "post", None, "Hello", ["Hello"], False)["id"]

    def run_cli(self, *args: str, typed: str = "") -> str:
        out = io.StringIO()
        with mock.patch.object(sys, "argv", ["tg-promo", *args]), \
                mock.patch.object(builtins, "input", return_value=typed), \
                redirect_stdout(out), redirect_stderr(io.StringIO()):
            cli.main()
        return out.getvalue()

    def status(self, draft_id: str) -> str:
        return Store(self.state / "publishing.sqlite3").draft(draft_id)["status"]

    def test_cli_approve_requires_exact_confirmation(self):
        self.state.mkdir(mode=0o700)
        draft_id = self.draft()
        self.assertIn("Cancelled", self.run_cli("approve", draft_id, typed="yes"))
        self.assertEqual(self.status(draft_id), "draft")
        self.assertIn("Approved", self.run_cli("approve", draft_id, typed=f"APPROVE {draft_id}"))
        self.assertEqual(self.status(draft_id), "approved")

    def test_cli_reports_unknown_draft_as_error(self):
        with self.assertRaises(SystemExit) as caught:
            self.run_cli("show", "missing")
        self.assertEqual(caught.exception.code, 2)

    async def test_server_registers_tools(self):
        sys.modules.pop("tg_promo_mcp.server", None)
        server = importlib.import_module("tg_promo_mcp.server")
        names = {tool.name for tool in await server.mcp.list_tools()}
        self.assertEqual(names, {
            "account_status", "list_targets", "recent_messages", "search_messages", "prepare_publication",
            "list_drafts", "view_draft", "publish_next_part", "start_crawl", "crawl_next",
            "crawl_report", "list_crawls", "stop_crawl", "rate_chat"})
        self.assertNotIn("approve", " ".join(names))  # Approval stays terminal-only.

    async def test_rate_chat_errors_are_visible(self):
        from mcp.server.mcpserver.exceptions import ToolError
        sys.modules.pop("tg_promo_mcp.server", None)
        server = importlib.import_module("tg_promo_mcp.server")
        with self.assertRaisesRegex(ToolError, "score"):
            await server.mcp.call_tool("rate_chat", {
                "crawl_id": "x", "locator": "@a", "score": 11, "reason": "r"})

    async def test_server_reports_anticipated_errors_to_client(self):
        from mcp.server.mcpserver.exceptions import ToolError, UnexpectedToolError
        sys.modules.pop("tg_promo_mcp.server", None)
        server = importlib.import_module("tg_promo_mcp.server")
        with self.assertRaisesRegex(ToolError, "Draft not found") as caught:
            await server.mcp.call_tool("view_draft", {"draft_id": "missing"})
        self.assertNotIsInstance(caught.exception, UnexpectedToolError)
        with self.assertRaisesRegex(ToolError, "limit must be between"):
            await server.mcp.call_tool("list_drafts", {"limit": 0})
        draft_id = self.draft()

        class Offline:  # Stands in for Telegram; the draft check fails before any send.
            async def get_entity(self, peer_id):
                raise AssertionError("must not resolve an unapproved draft")

        @asynccontextmanager
        async def offline(_config):
            yield Offline()

        with mock.patch.object(server.service, "client_factory", offline), \
                mock.patch.object(server.service, "_saved_target", mock.AsyncMock()):
            with self.assertRaisesRegex(ToolError, "Draft status is draft; no message was sent"):
                await server.mcp.call_tool("publish_next_part", {"draft_id": draft_id})

        @asynccontextmanager
        async def logged_out(_config):
            raise RuntimeError("No user session. Run `tg-promo login` in a terminal first.")
            yield

        with mock.patch.object(server.service, "client_factory", logged_out):
            with self.assertRaisesRegex(ToolError, "tg-promo login"):
                await server.mcp.call_tool("account_status", {})

    async def test_server_keeps_crash_details_private(self):
        from mcp.server.mcpserver.exceptions import UnexpectedToolError
        sys.modules.pop("tg_promo_mcp.server", None)
        server = importlib.import_module("tg_promo_mcp.server")
        with mock.patch.object(server.store, "targets", side_effect=KeyError("secret detail")):
            with self.assertRaises(UnexpectedToolError) as caught:
                await server.mcp.call_tool("list_targets", {})
        self.assertNotIn("secret detail", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
