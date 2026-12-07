"""Load, latency, quote-freshness, and availability helpers for QA-04."""

import asyncio
from collections.abc import Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
import json
import math
from time import perf_counter
from uuid import UUID

from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.types import CallbackQuery, Chat, Message, Update, User
from aiohttp import web
from aiohttp.test_utils import TestServer
import httpx
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from application import Adapters, UtcClock, UuidGenerator, build_application
from bot import create_dispatcher
from contracts import AssetPair
from dynamics import HourlyDynamicsService
from infrastructure.db.models import AlertModel, DialogSessionModel, UserModel
from infrastructure.db.pair_catalog import list_enabled_pairs
from infrastructure.db.unit_of_work import build_open_uow
from infrastructure.providers.market_fallbacks import MarketFallbackQuoteProvider
from market import build_market
from monitoring import Monitoring
from ports import Clock, Messenger, Scheduler
from telegram_delivery import TelegramMessenger

from qa03_support import BotAPI, TOKEN


@dataclass(frozen=True, slots=True)
class LatencyStats:
    count: int
    minimum: float
    p50: float
    p95: float
    p99: float
    maximum: float

    def to_dict(self) -> dict[str, float | int]:
        return {
            "count": self.count,
            "min_ms": round(self.minimum * 1000, 2),
            "p50_ms": round(self.p50 * 1000, 2),
            "p95_ms": round(self.p95 * 1000, 2),
            "p99_ms": round(self.p99 * 1000, 2),
            "max_ms": round(self.maximum * 1000, 2),
        }


def percentile(samples: Sequence[float], pct: float) -> float:
    if not samples:
        raise ValueError("samples must not be empty")
    ordered = sorted(samples)
    index = max(0, math.ceil((pct / 100.0) * len(ordered)) - 1)
    return ordered[index]


def summarize_latencies(samples: Sequence[float]) -> LatencyStats:
    ordered = sorted(samples)
    return LatencyStats(
        count=len(ordered),
        minimum=ordered[0],
        p50=percentile(ordered, 50),
        p95=percentile(ordered, 95),
        p99=percentile(ordered, 99),
        maximum=ordered[-1],
    )


class QuoteProviderStub:
    """Local HTTP stub for Bitstamp and TwelveData with controlled latency and age."""

    def __init__(
        self,
        clock: Clock,
        *,
        latency_seconds: float | Callable[[], float] = 0.05,
        quote_age_seconds: float = 2.0,
    ) -> None:
        self.clock = clock
        self.latency_seconds = latency_seconds
        self.quote_age_seconds = quote_age_seconds
        self.failing = False
        self.bitstamp_latencies: list[float] = []
        self.twelvedata_latencies: list[float] = []
        self.requests_count = 0
        self.root = ""

    def _next_delay(self) -> float:
        return self.latency_seconds() if callable(self.latency_seconds) else self.latency_seconds

    def _timestamp(self) -> str:
        return str(int(self.clock.now().timestamp() - self.quote_age_seconds))

    async def handle_bitstamp(self, request: web.Request) -> web.Response:
        self.requests_count += 1
        delay = self._next_delay()
        self.bitstamp_latencies.append(delay)
        if delay > 0:
            await asyncio.sleep(delay)
        if self.failing:
            return web.json_response({"error": "unavailable"}, status=503)
        ts = self._timestamp()
        return web.json_response(
            [
                {"pair": "BTC/USD", "last": "100000.00", "timestamp": ts},
                {"pair": "BTC/EUR", "last": "90000.00", "timestamp": ts},
                {"pair": "ETH/USD", "last": "3000.00", "timestamp": ts},
                {"pair": "ETH/EUR", "last": "2700.00", "timestamp": ts},
                {"pair": "EUR/USD", "last": "1.1000", "timestamp": ts},
            ]
        )

    async def handle_twelvedata(self, request: web.Request) -> web.Response:
        self.requests_count += 1
        delay = self._next_delay()
        self.twelvedata_latencies.append(delay)
        if delay > 0:
            await asyncio.sleep(delay)
        if self.failing:
            return web.json_response({"status": "error"}, status=503)
        return web.json_response(
            {
                "symbol": "USD/RUB",
                "rate": "95.50",
                "timestamp": self._timestamp(),
            }
        )

    @asynccontextmanager
    async def serve(self):
        app = web.Application()
        app.router.add_get("/api/v2/ticker/", self.handle_bitstamp)
        app.router.add_get("/exchange_rate", self.handle_twelvedata)
        async with TestServer(app) as server:
            self.root = str(server.make_url("/")).rstrip("/")
            yield self

    def build_provider(self, client: httpx.AsyncClient, key: str = "qa04-key") -> MarketFallbackQuoteProvider:
        return MarketFallbackQuoteProvider(
            client,
            key,
            self.clock,
            bitstamp_url=f"{self.root}/api/v2/ticker/",
            twelvedata_url=f"{self.root}/exchange_rate",
        )


@dataclass
class SeededUser:
    actor_id: int
    user_id: UUID
    alert_ids: list[UUID] = field(default_factory=list)


class QA04Environment:
    """Real PostgreSQL + Dispatcher + Monitoring + HTTP BotAPI + QuoteProviderStub."""

    def __init__(self, url, *, pool_size: int = 20, max_overflow: int = 30) -> None:
        self.url = url
        self.engine = create_async_engine(
            url,
            pool_size=pool_size,
            max_overflow=max_overflow,
        )
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.open_uow = build_open_uow(self.sessions)
        self.pairs: list[AssetPair] = []
        self._update_seq = 0

    async def close(self) -> None:
        await self.engine.dispose()

    async def load_pairs(self) -> Sequence[AssetPair]:
        if not self.pairs:
            async with self.sessions() as session:
                self.pairs = list(await list_enabled_pairs(session))
        return self.pairs

    def pair_by_codes(self, base: str, quote: str) -> AssetPair:
        return next(p for p in self.pairs if (p.base_code, p.quote_code) == (base, quote))

    async def seed_users(self, count: int, *, alerts_per_user: int = 2) -> list[SeededUser]:
        await self.load_pairs()
        btc_usd = self.pair_by_codes("BTC", "USD")
        usd_rub = self.pair_by_codes("USD", "RUB")
        seeded: list[SeededUser] = []
        ids = UuidGenerator()

        async with self.sessions.begin() as session:
            pending_users: list[tuple[int, UUID]] = []
            for offset in range(count):
                actor_id = 10_000 + offset
                user_id = ids.next()
                session.add(
                    UserModel(
                        id=user_id,
                        telegram_user_id=actor_id,
                        chat_id=actor_id,
                    )
                )
                pending_users.append((actor_id, user_id))
            await session.flush()

            for actor_id, user_id in pending_users:
                session.add(
                    DialogSessionModel(
                        user_id=user_id,
                        state="idle",
                        payload={},
                        version=1,
                    )
                )
                user_alerts: list[UUID] = []
                for idx in range(alerts_per_user):
                    alert_id = ids.next()
                    pair = btc_usd if idx % 2 == 0 else usd_rub
                    session.add(
                        AlertModel(
                            id=alert_id,
                            user_id=user_id,
                            pair_id=pair.id,
                            condition="ge" if idx % 2 == 0 else "le",
                            threshold=Decimal("100000") if pair == btc_usd else Decimal("95"),
                            active=True,
                        )
                    )
                    user_alerts.append(alert_id)
                seeded.append(SeededUser(actor_id=actor_id, user_id=user_id, alert_ids=user_alerts))
        return seeded

    def build_monitoring(self) -> Monitoring:
        from sqlalchemy import text

        async def check_database() -> None:
            async with self.engine.connect() as connection:
                await connection.execute(text("SELECT 1 FROM dialog_sessions LIMIT 1"))

        async def read_outbox() -> tuple[dict[str, int], float]:
            return {}, 0.0

        return Monitoring(check_database, read_outbox)

    def build_app(
        self,
        *,
        quote_provider,
        clock: Clock,
        monitoring: Monitoring,
        bot: Bot,
    ):
        class _DummyHistory:
            async def get_series(self, pair, start, end):
                return []

        class _NoopScheduler(Scheduler):
            async def tick(self) -> None:
                await asyncio.sleep(0)

        adapters = Adapters(
            quote_provider=quote_provider,
            history_provider=_DummyHistory(),
            open_uow=self.open_uow,
            scheduler=_NoopScheduler(),
            messenger=TelegramMessenger(bot),
            clock=clock,
        )
        return build_application(
            adapters,
            build_market=build_market,
            build_dynamics=lambda _p, open_uow, clk: HourlyDynamicsService(open_uow, clk),
            build_bot=lambda services, *_: create_dispatcher(
                self.sessions,
                services.market.rates,
                dynamics_service=services.dynamics,
                conversion_service=services.market.conversion,
                alert_ids=adapters.ids,
                monitoring=monitoring,
            ),
            build_worker=lambda _services, _deps: None,
            monitoring=monitoring,
        )

    def next_update_id(self) -> int:
        self._update_seq += 1
        return self._update_seq

    def make_message_update(self, actor_id: int, text: str) -> Update:
        seq = self.next_update_id()
        return Update(
            update_id=seq,
            message=Message(
                message_id=seq,
                date=datetime.now(UTC),
                chat=Chat(id=actor_id, type="private"),
                from_user=User(id=actor_id, is_bot=False, first_name="QA04"),
                text=text,
            ),
        )

    def make_callback_update(self, actor_id: int, data: str, *, message_id: int = 1) -> Update:
        seq = self.next_update_id()
        return Update(
            update_id=seq,
            callback_query=CallbackQuery(
                id=f"cb-{seq}",
                from_user=User(id=actor_id, is_bot=False, first_name="QA04"),
                chat_instance=str(actor_id),
                data=data,
                message=Message(
                    message_id=message_id,
                    date=datetime.now(UTC),
                    chat=Chat(id=actor_id, type="private"),
                    from_user=User(id=1, is_bot=True, first_name="Bot"),
                    text="screen",
                ),
            ),
        )


@asynccontextmanager
async def serve_bot_api():
    async with BotAPI().serve() as api:
        # Increase session pool & timeout for 100 simultaneous requests.
        api_server = TelegramAPIServer.from_base(api.root)
        async with Bot(TOKEN, session=AiohttpSession(api=api_server, limit=200, timeout=15)) as bot:
            api.bot = bot
            yield api


async def timed_dispatch(dispatcher, bot: Bot, update: Update) -> float:
    started = perf_counter()
    await dispatcher.feed_update(bot, update)
    return perf_counter() - started


def latest_reply_version(api: BotAPI, actor_id: int) -> int:
    for call in reversed(api.calls):
        fields = call["fields"]
        if str(fields.get("chat_id")) != str(actor_id):
            continue
        markup_raw = fields.get("reply_markup")
        if not markup_raw:
            continue
        markup = json.loads(markup_raw)
        for row in markup.get("inline_keyboard", []):
            for button in row:
                cb = button.get("callback_data", "")
                if ":" in cb:
                    _, _, ver = cb.rpartition(":")
                    if ver.isdecimal():
                        return int(ver)
    return 1


def parse_prometheus_metrics(text: str) -> dict[str, dict[tuple[tuple[str, str], ...], float]]:
    parsed: dict[str, dict[tuple[tuple[str, str], ...], float]] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        metric_part, _, value_str = line.rpartition(" ")
        value = float(value_str)
        if "{" in metric_part and metric_part.endswith("}"):
            name, _, labels_raw = metric_part[:-1].partition("{")
            labels: list[tuple[str, str]] = []
            for item in labels_raw.split(","):
                k, _, v = item.partition("=")
                labels.append((k.strip(), v.strip().strip('"')))
            label_key = tuple(sorted(labels))
        else:
            name = metric_part
            label_key = ()
        parsed.setdefault(name, {})[label_key] = value
    return parsed
