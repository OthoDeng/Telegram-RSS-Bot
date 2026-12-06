import argparse
import asyncio
import os

from telegram import Bot


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", help="完整 HTTPS webhook 地址")
    args = parser.parse_args()
    async with Bot(os.environ["TELEGRAM_BOT_TOKEN"]) as bot:
        if args.url:
            await bot.set_webhook(
                url=args.url, secret_token=os.environ["TELEGRAM_WEBHOOK_SECRET"],
                allowed_updates=["message", "callback_query"], drop_pending_updates=False,
            )
        info = await bot.get_webhook_info()
        print(f"URL: {info.url}\nPending updates: {info.pending_update_count}")
        print(f"Last delivery error: {info.last_error_date}")


if __name__ == "__main__":
    asyncio.run(main())
