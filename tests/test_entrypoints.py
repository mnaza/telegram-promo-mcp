from __future__ import annotations

import builtins
import importlib
import io
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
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
            "account_status", "list_targets", "recent_messages", "prepare_publication",
            "list_drafts", "view_draft", "publish_next_part", "start_crawl", "crawl_next",
            "crawl_report", "list_crawls", "stop_crawl"})
        self.assertNotIn("approve", " ".join(names))  # Approval stays terminal-only.


if __name__ == "__main__":
    unittest.main()
