from __future__ import annotations

import argparse
import asyncio
import os
import sys

from telethon import errors, functions, types, utils

from .auth import authorized_client, new_client
from .config import Config, load_config
from .service import brief, entity_kind
from .store import Store
from .traces import normalize_locator


async def login(config: Config, phone: str | None) -> None:
    client = new_client(config)
    try:
        # Interactive login belongs in a real terminal, never in MCP stdio.
        await client.start(phone=phone or (lambda: input("Phone (+...): ")))
        me = await client.get_me()
        if me is None or me.bot:
            raise ValueError("A personal account is required, not a bot")
        print(f"Signed in: {me.first_name} (@{me.username or 'no username'}, id={me.id})")
    finally:
        await client.disconnect()


async def dialogs(config: Config, limit: int) -> None:
    async with authorized_client(config) as client:
        for dialog in await client.get_dialogs(limit=limit):
            try:
                kind = entity_kind(dialog.entity)
            except ValueError:
                continue
            print(f"{utils.get_peer_id(dialog.entity):>16}  {kind:7}  {dialog.name}")


async def allow(config: Config, store: Store, target: str, join: bool = False,
                client_factory=authorized_client) -> None:
    if join:
        try:
            locator = normalize_locator(target)
        except ValueError:
            locator = ""
        if not locator.startswith("@"):
            raise ValueError("--join needs a public @username or t.me link")
        target = locator
    async with client_factory(config) as client:
        entity = await client.get_entity(int(target) if target.lstrip("-").isdigit() else target)
        kind = entity_kind(entity)
        peer_id = utils.get_peer_id(entity)
        title = getattr(entity, "title", str(peer_id))
        username = getattr(entity, "username", None)
        if join and isinstance(entity, types.Channel) and entity.left:
            full = await client(functions.channels.GetFullChannelRequest(entity))
            print(f"Title: {title}\nKind: {kind}\n"
                  f"Participants: {getattr(full.full_chat, 'participants_count', None)}")
            expected = f"JOIN {peer_id}"
            if input(f"Type '{expected}' to join: ") != expected:
                print("Cancelled")
                return
            store.reserve_join()
            try:
                await client(functions.channels.JoinChannelRequest(entity))
            except errors.FloodWaitError as exc:
                raise ValueError(f"Telegram asks to wait {exc.seconds} s before joining") from None
            except errors.InviteRequestSentError:
                # The request was sent, so it counts toward the limit; not a member yet.
                store.record_join(peer_id)
                print("Join request sent; awaiting approval by the chat admins. "
                      "Run allow again once you are a member.")
                return
            except errors.RPCError as exc:
                raise ValueError(f"Telegram refused to join: {exc}") from None
            store.record_join(peer_id)
            print("Joined")
        store.add_target(peer_id, title, username, kind)
        print(f"Allowed {title!r} ({kind}, id={peer_id})")


def show(draft: dict) -> None:
    print(f"Draft: {draft['id']} | {draft['kind']} | {draft['status']}")
    print(f"Target: {draft['target_title']} (id={draft['peer_id']})")
    if draft["reference_id"]:
        print(f"Reply/comment to message: {draft['reference_id']}")
    print(f"Parts: {len(draft['parts'])} | Next part: {draft['next_part'] + 1}")
    for number, part in enumerate(draft["parts"], 1):
        print(f"\n--- Part {number} ---\n{part}")
    if draft["sent_ids"]:
        print(f"Sent message IDs: {draft['sent_ids']}")
    if draft["last_error"]:
        print(f"Last error: {draft['last_error']}")


def main() -> None:
    os.umask(0o077)
    parser = argparse.ArgumentParser(description="Review and manage personal Telegram publishing")
    sub = parser.add_subparsers(dest="command", required=True)
    sign_in = sub.add_parser("login", help="Interactive one-time user login")
    sign_in.add_argument("--phone", help="Phone number; login code remains interactive")
    available = sub.add_parser("dialogs", help="Show group/channel IDs from your dialogs")
    available.add_argument("--limit", type=int, default=50)
    add = sub.add_parser("allow", help="Allow a group/channel by @username or dialog ID")
    add.add_argument("target")
    add.add_argument("--join", action="store_true",
                     help="Join the chat first (typed confirmation, 5 per 24 hours)")
    remove = sub.add_parser("remove", help="Revoke a target ID without erasing history")
    remove.add_argument("peer_id", type=int)
    sub.add_parser("targets", help="Show allowed publishing targets")
    drafts = sub.add_parser("drafts", help="Show recent drafts")
    drafts.add_argument("--limit", type=int, default=20)
    inspect = sub.add_parser("show", help="Display exact draft content")
    inspect.add_argument("draft_id")
    approve = sub.add_parser("approve", help="Review and approve one immutable draft")
    approve.add_argument("draft_id")
    repair = sub.add_parser("reconcile", help="Manually resolve an uncertain send after checking Telegram")
    repair.add_argument("draft_id")
    decision = repair.add_mutually_exclusive_group(required=True)
    decision.add_argument("--sent-message-id", type=int)
    decision.add_argument("--not-sent", action="store_true")
    args = parser.parse_args()
    try:
        config = load_config()
        store = Store(config.db_path)
        if args.command == "login":
            asyncio.run(login(config, args.phone))
        elif args.command == "dialogs":
            if not 1 <= args.limit <= 100:
                raise ValueError("limit must be between 1 and 100")
            asyncio.run(dialogs(config, args.limit))
        elif args.command == "allow":
            asyncio.run(allow(config, store, args.target, args.join))
        elif args.command == "remove":
            print("Revoked" if store.remove_target(args.peer_id) else "Target was not active")
        elif args.command == "targets":
            for item in store.targets():
                print(f"{item['peer_id']:>16}  {item['kind']:7}  {item['title']}")
        elif args.command == "drafts":
            for item in store.list_drafts(args.limit):
                print(f"{item['id']}  {item['status']:12}  {item['kind']:12}  {item['target_title']}")
        elif args.command == "show":
            show(store.draft(args.draft_id))
        elif args.command == "approve":
            draft = store.draft(args.draft_id)
            show(draft)
            expected = f"APPROVE {args.draft_id}"
            if input(f"\nType '{expected}' to authorize publishing: ") != expected:
                print("Cancelled")
                return
            store.approve(args.draft_id)
            print("Approved. MCP can now publish one part at a time.")
        elif args.command == "reconcile":
            draft = store.draft(args.draft_id)
            show(draft)
            expected = f"RECONCILE {args.draft_id}"
            if input(f"\nAfter checking Telegram, type '{expected}': ") != expected:
                print("Cancelled")
                return
            store.reconcile(args.draft_id, args.sent_message_id)
            print("Outcome recorded")
    except (ValueError, RuntimeError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        raise SystemExit(2) from None


if __name__ == "__main__":
    main()
