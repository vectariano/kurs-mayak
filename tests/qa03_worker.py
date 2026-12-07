"""A separate delivery process for QA-03 restart and crash tests."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aiohttp import ClientSession
from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from infrastructure.db.unit_of_work import build_open_uow
from outbox_delivery import OutboxDeliveryWorker
from telegram_delivery import TelegramMessenger


class Proxy:
    def __init__(self, target, outbox):
        self.target, self.outbox = target, outbox

    def __getattr__(self, name):
        return getattr(self.target, name)


async def main():
    url, api_root, now = sys.argv[1:4]
    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    original = build_open_uow(sessions)
    open_uow = original
    if len(sys.argv) > 4:
        class BeforeSend:
            def __init__(self, target):
                self.target = target

            def __getattr__(self, name):
                return getattr(self.target, name)

            async def mark_attempt_started(self, *args, **kwargs):
                async with ClientSession() as client:
                    async with client.get(api_root+"before-start") as response:
                        await response.read()
                return await self.target.mark_attempt_started(*args, **kwargs)

        @asynccontextmanager
        async def delayed_uow():
            async with original() as uow:
                yield Proxy(uow, BeforeSend(uow.outbox))
        open_uow = delayed_uow
    clock = type("Clock", (), {"now": lambda _: datetime.fromisoformat(now)})()
    api = TelegramAPIServer.from_base(api_root)
    try:
        async with Bot("123456:TEST", session=AiohttpSession(api=api, timeout=5)) as bot:
            worker = OutboxDeliveryWorker(open_uow, TelegramMessenger(bot), clock, None)
            await worker.step()
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
