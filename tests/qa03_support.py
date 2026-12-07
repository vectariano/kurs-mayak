"""Isolated PostgreSQL and loopback Bot API used only by QA-03."""

import asyncio
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
from uuid import uuid4

from aiohttp import web
from aiohttp.test_utils import TestServer
from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from alembic import command
from alembic.config import Config
import asyncpg
from sqlalchemy import select
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from alert_evaluator import ThresholdAlertEvaluator
from alerts import AlertManagementService
from application import UuidGenerator
from contracts import Quote, TriggerEvent, trigger_payload
from infrastructure.db.models import NotificationOutboxModel
from infrastructure.db.pair_catalog import list_enabled_pairs
from infrastructure.db.session_repository import PostgresSessionRepository
from infrastructure.db.unit_of_work import build_open_uow
from jobs import AlertChecker
from outbox_delivery import OutboxDeliveryWorker
from telegram_delivery import TelegramMessenger

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "123456:TEST"


def postgres_bin():
    configured = os.environ.get("QA03_POSTGRES_BIN")
    candidates = [Path(configured)] if configured else []
    found = shutil.which("pg_ctl")
    if found:
        candidates.append(Path(found).parent)
    candidates.extend([
        Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "PostgreSQL/18/bin",
        Path("/usr/lib/postgresql/18/bin"),
        Path("/usr/local/pgsql/bin"),
    ])
    suffix = ".exe" if os.name == "nt" else ""
    for path in candidates:
        if all((path / (name + suffix)).is_file() for name in ("pg_ctl", "initdb", "postgres")):
            return path
    return None


class Cluster:
    """Never uses DATABASE_URL or an installed PostgreSQL service's data directory."""

    def __init__(self, path, binaries):
        self.path, self.binaries = Path(path), Path(binaries)
        self.data = self.path / "data"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = sock.getsockname()[1]

    def binary(self, name):
        return str(self.binaries / (name + (".exe" if os.name == "nt" else "")))

    def ctl(self, *args):
        with (self.path / "pg_ctl.log").open("a", encoding="utf-8") as output:
            return subprocess.run(
                [self.binary("pg_ctl"), "-D", str(self.data), *args],
                check=True,
                stdout=output,
                stderr=subprocess.STDOUT,
                timeout=30,
            )

    def initialize(self):
        subprocess.run(
            [self.binary("initdb"), "-D", str(self.data), "--auth=trust", "--username=qa03", "--no-locale", "--encoding=UTF8"],
            check=True, capture_output=True, text=True, timeout=60,
        )
        with (self.data / "postgresql.conf").open("a", encoding="utf-8") as config:
            config.write(f"\nlisten_addresses = '127.0.0.1'\nport = {self.port}\nunix_socket_directories = ''\ntimezone = 'UTC'\n")
        self.start()

    def start(self):
        self.ctl("-l", str(self.path / "postgres.log"), "-w", "-t", "20", "start")

    def crash_and_restart(self):
        self.ctl("-w", "-m", "immediate", "stop")
        self.start()

    def stop(self):
        if (self.data / "postmaster.pid").exists():
            self.ctl("-w", "-m", "immediate", "stop")

    def url(self, database):
        return URL.create("postgresql+asyncpg", username="qa03", host="127.0.0.1", port=self.port, database=database)

    async def admin(self):
        return await asyncpg.connect(host="127.0.0.1", port=self.port, user="qa03", database="postgres", ssl=False)


def migrate(url):
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "infrastructure/db/migrations"))
    config.set_main_option("sqlalchemy.url", url.render_as_string(hide_password=False).replace("%", "%%"))
    # Avoid changing the application's loggers while running test migrations.
    config.config_file_name = None
    command.upgrade(config, "head")


@dataclass
class Clock:
    value: datetime

    def now(self):
        return self.value

    def advance(self, seconds):
        self.value += timedelta(seconds=seconds)


class Database:
    def __init__(self, url, cluster):
        self.url, self.cluster = url, cluster
        self.reopen()

    def reopen(self):
        self.engine = create_async_engine(self.url)
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.open_uow = build_open_uow(self.sessions)

    async def initialize(self):
        self.users = {}
        async with self.sessions.begin() as session:
            repository = PostgresSessionRepository(session)
            for actor in (111, 222):
                self.users[actor] = await repository.get_user_id(actor, actor, create=True)
        async with self.sessions() as session:
            pairs = await list_enabled_pairs(session)
        self.pair = next(p for p in pairs if (p.base_code, p.quote_code) == ("BTC", "USD"))

    def service(self):
        return AlertManagementService(self.open_uow, UuidGenerator())

    async def alert(self, actor=111):
        return await self.service().create(self.users[actor], self.pair.id, "ge", Decimal("100"))

    async def quote(self, clock, price):
        quote = Quote(self.pair.id, Decimal(price), "qa03-stub", clock.now(), clock.now())
        async with self.open_uow() as uow:
            await uow.quotes.save([quote], kind="live")
            await uow.commit()
        return quote

    def checker(self, clock, open_uow=None):
        async def pairs():
            return [self.pair]
        return AlertChecker(open_uow or self.open_uow, ThresholdAlertEvaluator(clock, UuidGenerator()), clock, None, pairs)

    def delivery(self, bot, clock, open_uow=None, scheduler=None):
        return OutboxDeliveryWorker(open_uow or self.open_uow, TelegramMessenger(bot), clock, scheduler)

    async def rows(self, model):
        async with self.sessions() as session:
            return list((await session.scalars(select(model))).all())

    async def outbox(self):
        return await self.rows(NotificationOutboxModel)

    async def enqueue(self, alert, clock, seq=1):
        actor = next(actor for actor, uid in self.users.items() if uid == alert.user_id)
        event = TriggerEvent(uuid4(), alert.id, seq, self.pair, Decimal("101"), alert.threshold, alert.condition, clock.now(), clock.now(), actor)
        async with self.open_uow() as uow:
            await uow.outbox.enqueue(alert.id, seq, trigger_payload(event))
            await uow.commit()
        return next(row for row in await self.outbox() if row.alert_id == alert.id and row.trigger_seq == seq)


class BotAPI:
    """Faults are injected after reading the real aiogram HTTP request."""

    def __init__(self):
        self.calls = []
        self.modes = deque()
        self.arrived = asyncio.Event()
        self.release = asyncio.Event()
        self.before_start = asyncio.Event()
        self.before_release = asyncio.Event()
        self.error_description = None

    @property
    def sends(self):
        return [r for r in self.calls if r["method"] == "sendMessage" and r["fields"].get("text", "").startswith("Сработало уведомление")]

    async def handle(self, request):
        method, fields = request.match_info["method"], dict(await request.post())
        self.calls.append({"method": method, "fields": fields, "received_at": datetime.now(UTC)})
        is_alert = method == "sendMessage" and fields.get("text", "").startswith("Сработало уведомление")
        mode = self.modes.popleft() if is_alert and self.modes else "ok"
        if is_alert:
            self.arrived.set()
        if mode.startswith("hold"):
            await self.release.wait()
            mode = mode.removeprefix("hold_")
        if mode == "disconnect":
            request.transport.close()
            return web.Response()
        if mode == "invalid":
            return web.Response(text="not-json")
        codes = {"forbidden": (403, "Forbidden"), "bad_request": (400, "Bad Request"), "server_error": (500, "Internal Server Error"), "rate_limit": (429, "Too Many Requests")}
        if mode in codes:
            code, description = codes[mode]
            description = self.error_description or description
            body = {"ok": False, "error_code": code, "description": description}
            if code == 429:
                body["parameters"] = {"retry_after": 2}
            return web.json_response(body, status=code)
        if method == "answerCallbackQuery":
            return web.json_response({"ok": True, "result": True})
        message = {"message_id": int(fields.get("message_id", len(self.calls))), "date": int(datetime.now(UTC).timestamp()), "chat": {"id": int(fields["chat_id"]), "type": "private"}, "text": fields["text"]}
        return web.json_response({"ok": True, "result": message})

    async def phase(self, request):
        self.before_start.set()
        await self.before_release.wait()
        return web.Response(text="continue")

    @asynccontextmanager
    async def serve(self):
        app = web.Application()
        app.router.add_post(f"/bot{TOKEN}/{{method:sendMessage|editMessageText|answerCallbackQuery}}", self.handle)
        app.router.add_get("/before-start", self.phase)
        async with TestServer(app) as server:
            self.root = str(server.make_url("/"))
            api = TelegramAPIServer.from_base(self.root)
            async with Bot(TOKEN, session=AiohttpSession(api=api, timeout=5)) as bot:
                self.bot = bot
                try:
                    yield self
                finally:
                    self.release.set()
                    self.before_release.set()


class RepoProxy:
    def __init__(self, target, **overrides):
        self._target, self._overrides = target, overrides

    def __getattr__(self, name):
        return self._overrides.get(name, getattr(self._target, name))


def wrapped_uow(factory, wrap_outbox):
    @asynccontextmanager
    async def opened():
        async with factory() as uow:
            yield RepoProxy(uow, outbox=wrap_outbox(uow.outbox))
    return opened


async def start_worker(database, api, clock, *, pause_before_start=False):
    args = [sys.executable, str(Path(__file__).with_name("qa03_worker.py")), database.url.render_as_string(hide_password=False), api.root, clock.now().isoformat()]
    if pause_before_start:
        args.append("pause")
    return await asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)


async def finish_worker(process):
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
        assert process.returncode == 0, (stdout+stderr).decode(errors="replace")
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
