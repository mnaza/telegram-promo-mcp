from __future__ import annotations

import os
from contextlib import asynccontextmanager

from telethon import TelegramClient

from .config import Config


def new_client(config: Config) -> TelegramClient:
    # Telethon creates an SQLite session containing account authorization keys.
    old_mask = os.umask(0o077)
    try:
        return TelegramClient(
            str(config.session_path),
            config.api_id,
            config.api_hash,
            flood_sleep_threshold=0,
        )
    finally:
        os.umask(old_mask)


@asynccontextmanager
async def authorized_client(config: Config):
    old_mask = os.umask(0o077)
    client = None
    try:
        client = new_client(config)
        await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError("No user session. Run `tg-promo login` in a terminal first.")
        me = await client.get_me()
        if me is None or me.bot:
            raise RuntimeError("A personal Telegram account is required, not a bot.")
        yield client
    finally:
        if client is not None:
            await client.disconnect()
        os.umask(old_mask)
