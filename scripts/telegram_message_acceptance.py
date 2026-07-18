#!/usr/bin/env python3
"""Run one bounded Telegram chat/topic acceptance message.

The bot token is read only from TELEGRAM_BOT_TOKEN. The script sends one tagged,
silent message, validates the exact API acknowledgement, monitors Telegram's
pending-update count for an unexplained burst, and deletes only the returned
message ID.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys

from gateway.telegram_acceptance import run_bounded_message_acceptance


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--chat-id", required=True)
    parser.add_argument("--thread-id", type=int)
    parser.add_argument("--max-messages", type=int, default=1, choices=(1,))
    return parser


async def _run(args: argparse.Namespace) -> dict:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError("TELEGRAM_BOT_TOKEN is not configured")
    from telegram import Bot

    bot = Bot(token=token)

    async def pending_update_count() -> int:
        info = await bot.get_webhook_info()
        return int(info.pending_update_count or 0)

    return await run_bounded_message_acceptance(
        send_message=bot.send_message,
        delete_message=bot.delete_message,
        chat_id=args.chat_id,
        thread_id=args.thread_id,
        observe_updates=pending_update_count,
        max_messages=args.max_messages,
    )


def main() -> int:
    args = _parser().parse_args()
    try:
        result = asyncio.run(_run(args))
    except Exception as exc:
        print(f"telegram acceptance failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
