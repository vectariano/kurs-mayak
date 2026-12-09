"""End-to-end acceptance verification for resolved requirements and worker resilience."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

from aiogram.methods import AnswerCallbackQuery, EditMessageText, SendMessage
from aiogram.types import CallbackQuery, Chat, Message, PhotoSize, Update, User
import httpx
import pytest
import pytest_asyncio

import bot as entrypoint
from contracts import Alert, AppError, AssetPair, DialogSession, ErrorCode, OutboxEvent, Quote
from infrastructure.db.catalog import PAIRS
from infrastructure.providers.market_fallbacks import BITSTAMP_URL, MarketFallbackQuoteProvider
from market import build_market
from outbox_delivery import OutboxDeliveryWorker
from telegram_alerts import ALERTS, THRESHOLD
from telegram_conversion import AMOUNT, RESULT
from telegram_menu import MENU, STALE_BUTTON
from telegram_pair_selection import BASE, QUOTE, SAME_ASSETS

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)


@dataclass
class _MemoryStore:
    pairs: dict[UUID, AssetPair] = field(
        default_factory=lambda: {
            p["id"]: AssetPair(p["id"], p["base_code"], p["quote_code"], p["kind"])
            for p in PAIRS
        }
    )
    dialogs: dict[UUID, DialogSession] = field(default_factory=dict)
    quotes: dict[UUID, Quote] = field(default_factory=dict)
    alerts: dict[tuple[UUID, UUID], Alert] = field(default_factory=dict)

    async def get_pair(self, pair_id: UUID) -> AssetPair | None:
        return self.pairs.get(pair_id)

    async def latest(self, pair_id: UUID, *, kind: str, source: str | None = None) -> Quote | None:
        return self.quotes.get(pair_id) if kind == "live" else None

    async def save_quotes(self, items, *, kind: str) -> None:
        for quote in items:
            self.quotes[quote.pair_id] = quote


class _AcceptanceHarness:
    def __init__(self, monkeypatch, bot) -> None:
        self.store = _MemoryStore()
        self.clock = SimpleNamespace(now=lambda: NOW)
        self.bot = bot
        self.network = AsyncMock(wraps=bot.session.make_request)
        self.bot.session.make_request = self.network
        self.seq = 0

        def respond(request: httpx.Request) -> httpx.Response:
            ts = str(int(NOW.timestamp()))
            if str(request.url) == BITSTAMP_URL:
                return httpx.Response(
                    200,
                    json=[
                        {"pair": "BTC/USD", "last": "100000", "timestamp": ts},
                        {"pair": "BTC/EUR", "last": "90000", "timestamp": ts},
                        {"pair": "ETH/USD", "last": "2000", "timestamp": ts},
                        {"pair": "ETH/EUR", "last": "1800", "timestamp": ts},
                        {"pair": "EUR/USD", "last": "1.10", "timestamp": ts},
                    ],
                )
            return httpx.Response(200, json={"symbol": "USD/RUB", "rate": "95.5", "timestamp": ts})

        self.http = httpx.AsyncClient(transport=httpx.MockTransport(respond))
        provider = MarketFallbackQuoteProvider(self.http, "fixture-key", self.clock)

        store = self.store
        quote_repo = SimpleNamespace(
            get_pair=store.get_pair,
            latest=store.latest,
            save=store.save_quotes,
        )
        alert_repo = SimpleNamespace(
            get=AsyncMock(side_effect=lambda uid, aid: store.alerts.get((uid, aid))),
            list_for_user=AsyncMock(
                side_effect=lambda uid: [a for (owner, _), a in store.alerts.items() if owner == uid]
            ),
            save=AsyncMock(side_effect=self._save_alert),
            delete=AsyncMock(),
        )
        outbox_repo = SimpleNamespace(cancel_for_alert=AsyncMock())

        @asynccontextmanager
        async def open_uow():
            yield SimpleNamespace(
                quotes=quote_repo,
                alerts=alert_repo,
                outbox=outbox_repo,
                commit=AsyncMock(),
            )

        market = build_market(provider, open_uow, self.clock)

        class _SessionRepo:
            async def get_user_id(self, telegram_user_id: int, chat_id: int, *, create: bool):
                uid = UUID(int=telegram_user_id)
                if telegram_user_id != chat_id:
                    return None
                return uid if create or uid in store.dialogs else None

            async def get(self, user_id: UUID):
                return store.dialogs.get(user_id)

            async def save(self, value: DialogSession, *, expected_version: int | None):
                current = store.dialogs.get(value.user_id)
                version = current.version if current else None
                if version != expected_version:
                    raise AppError(
                        ErrorCode.CONFLICT,
                        STALE_BUTTON,
                        retryable=False,
                        correlation_id=value.user_id,
                    )
                saved = replace(value, version=(version or 0) + 1)
                store.dialogs[value.user_id] = saved
                return saved

        @asynccontextmanager
        async def transaction():
            yield SimpleNamespace(connection=AsyncMock())

        class _Sessions:
            def __call__(self):
                return transaction()

            begin = staticmethod(transaction)

        monkeypatch.setattr(entrypoint, "PostgresSessionRepository", lambda _: _SessionRepo())
        monkeypatch.setattr(entrypoint, "build_open_uow", lambda _: open_uow)
        monkeypatch.setattr(
            entrypoint,
            "list_enabled_pairs",
            AsyncMock(return_value=list(store.pairs.values())),
        )
        monkeypatch.setattr(
            entrypoint,
            "list_pairs_by_id",
            AsyncMock(side_effect=lambda _, ids: [store.pairs[pid] for pid in ids]),
        )

        self.dispatcher = entrypoint.create_dispatcher(
            _Sessions(),
            rate_service=market.rates,
            conversion_service=market.conversion,
            alert_ids=SimpleNamespace(next=uuid4),
        )

    async def _save_alert(self, alert: Alert, *, expected_version: int | None) -> Alert:
        saved = replace(alert, version=(expected_version or 0) + 1)
        self.store.alerts[(alert.user_id, alert.id)] = saved
        return saved

    @property
    def current(self) -> DialogSession:
        return self.store.dialogs[UUID(int=1)]

    async def send(self, text: str | None) -> list:
        self.seq += 1
        self.network.reset_mock()
        kwargs: dict[str, object] = {}
        if text is None:
            kwargs["photo"] = [PhotoSize(file_id="p1", file_unique_id="pu1", width=10, height=10)]
        message = Message(
            message_id=self.seq,
            date=NOW,
            chat=Chat(id=1, type="private"),
            from_user=User(id=1, is_bot=False, first_name="Tester"),
            text=text,
            **kwargs,
        )
        await self.dispatcher.feed_update(self.bot, Update(update_id=self.seq, message=message))
        return [call.args[1] for call in self.network.await_args_list]

    async def click(self, route: str, *, version: int | None = None) -> list:
        self.seq += 1
        self.network.reset_mock()
        ver = self.current.version if version is None else version
        message = Message(
            message_id=10,
            date=NOW,
            chat=Chat(id=1, type="private"),
            text="screen",
        )
        query = CallbackQuery(
            id=f"cb-{self.seq}",
            from_user=User(id=1, is_bot=False, first_name="Tester"),
            chat_instance="acc",
            message=message,
            data=f"{route}:{ver}",
        )
        await self.dispatcher.feed_update(self.bot, Update(update_id=self.seq, callback_query=query))
        return [call.args[1] for call in self.network.await_args_list]


@pytest_asyncio.fixture
async def harness(monkeypatch, telegram_api):
    bot, _ = telegram_api
    item = _AcceptanceHarness(monkeypatch, bot)
    async with item.http:
        yield item


def _rendered(calls):
    return next(c for c in calls if isinstance(c, (EditMessageText, SendMessage)))


def _labels(calls) -> list[str]:
    return [row[0].text for row in _rendered(calls).reply_markup.inline_keyboard]


@pytest.mark.asyncio
async def test_fiat_same_currency_button_triggers_error_in_ui(harness: _AcceptanceHarness) -> None:
    await harness.send("/start")
    await harness.click("m:rate")
    quote_screen = await harness.click("b:USD")
    assert _labels(quote_screen) == ["EUR", "RUB", "USD", "Назад", "Главное меню"]

    rejected = await harness.click("q:USD")
    assert len(rejected) == 1 and isinstance(rejected[0], AnswerCallbackQuery)
    assert rejected[0].text == SAME_ASSETS
    assert harness.current.state == QUOTE

    rate_screen = await harness.click("q:RUB")
    assert "1 USD = 95,5 RUB" in _rendered(rate_screen).text


@pytest.mark.asyncio
async def test_crypto_labels_and_text_rejection_in_ui(harness: _AcceptanceHarness) -> None:
    await harness.send("/start")
    crypto_menu = await harness.click("m:crypto")
    assert _labels(crypto_menu) == ["Bitcoin (BTC)", "Ethereum (ETH)", "Назад", "Главное меню"]

    for user_input in ("DOGE", None):
        calls = await harness.send(user_input)
        reply = _rendered(calls)
        assert "Криптовалюта не поддерживается" in reply.text
        assert _labels(calls) == ["Bitcoin (BTC)", "Ethereum (ETH)", "Назад", "Главное меню"]
        assert harness.current.state == BASE

    quote_screen = await harness.send("Bitcoin")
    assert harness.current.state == QUOTE
    assert _labels(quote_screen) == ["EUR", "RUB", "USD", "Назад", "Главное меню"]

    rate_screen = await harness.click("q:USD")
    assert "BTC/USD" in _rendered(rate_screen).text
    assert "1 BTC = 100000 USD" in _rendered(rate_screen).text


@pytest.mark.asyncio
async def test_conversion_non_text_input_shows_numeric_error(harness: _AcceptanceHarness) -> None:
    await harness.send("/start")
    await harness.click("m:rate")
    await harness.click("b:USD")
    await harness.click("q:RUB")
    await harness.click("c:start")
    assert harness.current.state == AMOUNT

    calls = await harness.send(None)
    reply = _rendered(calls)
    assert "Введите числовое значение" in reply.text
    assert _labels(calls) == ["Назад", "Главное меню"]
    assert harness.current.state == AMOUNT

    result = await harness.send("2")
    assert harness.current.state == RESULT
    assert "Результат: 191,00 RUB" in _rendered(result).text


@pytest.mark.asyncio
async def test_alert_threshold_errors_keep_navigation_and_handle_non_text(
    harness: _AcceptanceHarness,
) -> None:
    await harness.send("/start")
    await harness.click("m:alerts")
    await harness.click("a:new")
    await harness.click("k:crypto")
    await harness.click("b:BTC")
    await harness.click("q:USD")
    await harness.click("a:ge")
    assert harness.current.state == THRESHOLD

    for payload, expected in [
        ("abc", "Введите числовое значение"),
        ("-5", "Значение должно быть больше нуля"),
        (None, "Введите числовое значение"),
    ]:
        calls = await harness.send(payload)
        assert expected in _rendered(calls).text
        assert _labels(calls) == ["Назад", "Главное меню"]
        assert harness.current.state == THRESHOLD
        assert harness.store.alerts == {}

    back_calls = await harness.click("n:back")
    assert harness.current.state == ALERTS
    assert "Выберите условие срабатывания" in _rendered(back_calls).text


@pytest.mark.asyncio
async def test_background_workers_survive_transient_errors() -> None:
    class _ManualScheduler:
        def __init__(self, ticks: int) -> None:
            self._left = ticks

        async def tick(self) -> None:
            if self._left <= 0:
                raise asyncio.CancelledError
            self._left -= 1

    class _FlakyWorker:
        def __init__(self) -> None:
            self.steps = 0

        async def sync_on_startup(self) -> bool:
            raise RuntimeError("startup db glitch")

        async def step(self) -> bool:
            self.steps += 1
            if self.steps == 1:
                raise RuntimeError("step db glitch")
            return True

    class _HealthyWorker:
        def __init__(self) -> None:
            self.startup_calls = 0
            self.steps = 0

        async def sync_on_startup(self) -> bool:
            self.startup_calls += 1
            return True

        async def step(self) -> bool:
            self.steps += 1
            return True

    flaky = _FlakyWorker()
    healthy = _HealthyWorker()
    composite = entrypoint.CompositeWorker(_ManualScheduler(2), [flaky, healthy])
    with pytest.raises(asyncio.CancelledError):
        await composite.run_forever()
    assert healthy.startup_calls == 1
    assert healthy.steps == 2
    assert flaky.steps == 2

    attempts = 0
    delivered: list[UUID] = []
    event = OutboxEvent(
        id=uuid4(),
        alert_id=uuid4(),
        trigger_seq=1,
        payload={
            "pair_id": str(uuid4()),
            "base_code": "BTC",
            "quote_code": "USD",
            "kind": "crypto",
            "price": "100000",
            "threshold": "99000",
            "condition": "ge",
            "detected_at": NOW.isoformat(),
            "quoted_at": NOW.isoformat(),
            "chat_id": 1,
        },
        status="pending",
        attempts=0,
        next_attempt_at=None,
        lease_until=None,
        sent_at=None,
        telegram_message_id=None,
        last_error_code=None,
    )

    outbox_repo = SimpleNamespace(
        expire_leases=AsyncMock(),
        fetch_due=AsyncMock(side_effect=[[event], []]),
        lease=AsyncMock(return_value=True),
        mark_attempt_started=AsyncMock(return_value=True),
        finish_delivery=AsyncMock(return_value="sent"),
    )

    @asynccontextmanager
    async def flaky_uow():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient postgres outage")
        yield SimpleNamespace(outbox=outbox_repo, commit=AsyncMock())

    messenger = SimpleNamespace(
        send_alert=AsyncMock(side_effect=lambda ev: delivered.append(ev.id) or 42)
    )
    delivery = OutboxDeliveryWorker(
        flaky_uow,
        messenger,
        SimpleNamespace(now=lambda: NOW),
        _ManualScheduler(1),
    )
    with pytest.raises(asyncio.CancelledError):
        await delivery.run_forever()
    assert delivered == [event.id]
