"""Dispatcher tests for current quote display and manual refresh."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from aiogram import Bot, Dispatcher
from aiogram.enums import ChatType
from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import AnswerCallbackQuery, EditMessageText
from aiogram.types import CallbackQuery, Chat, Message, Update, User

from contracts import AppError, AssetPair, DialogSession, ErrorCode, Quote
from infrastructure.db.catalog import PAIRS
from telegram_menu import MENU, STALE_BUTTON, create_menu_router
from telegram_pair_selection import create_pair_selection_router
from telegram_rates import (
    RATE_SECTION,
    RATE_TITLES,
    create_rate_router,
    format_rate_value,
    render_rate_for_session,
)

QUOTED_AT = datetime(2026, 11, 30, 14, 55, tzinfo=UTC)


@dataclass
class Dialogs:
    sessions: dict[UUID, DialogSession] = field(default_factory=dict)

    async def get(self, user_id: UUID) -> DialogSession | None:
        return self.sessions.get(user_id)

    async def save(self, value: DialogSession, *, expected_version: int | None) -> DialogSession:
        current = self.sessions.get(value.user_id)
        version = current.version if current else None
        if version != expected_version:
            raise AppError(
                ErrorCode.CONFLICT, STALE_BUTTON, retryable=False, correlation_id=value.user_id
            )
        saved = replace(value, version=(version or 0) + 1)
        self.sessions[value.user_id] = saved
        return saved


@dataclass
class StubRateService:
    responses: list[Quote | AppError] = field(default_factory=list)
    calls: list[UUID] = field(default_factory=list)
    refreshes: list[UUID] = field(default_factory=list)

    async def get_current(self, pair_id: UUID) -> Quote:
        self.calls.append(pair_id)
        return self._next_response()

    async def refresh_current(self, pair_id: UUID) -> Quote:
        self.refreshes.append(pair_id)
        return self._next_response()

    def _next_response(self) -> Quote:
        outcome = self.responses.pop(0)
        if isinstance(outcome, AppError):
            raise outcome
        return outcome


class RateBotScenario:
    def __init__(self, rate_service: StubRateService) -> None:
        self.dialogs = Dialogs({UUID(int=1): DialogSession(UUID(int=1), MENU, {}, 1)})
        self.pairs = [
            AssetPair(row["id"], row["base_code"], row["quote_code"], row["kind"])
            for row in PAIRS
        ]
        self.rate_service = rate_service
        self.network = AsyncMock(return_value=True)
        self.bot = Bot("123456:TEST")
        self.bot.session.make_request = self.network

        async def render_selected(session: DialogSession):
            if session.state in RATE_TITLES:
                return await render_rate_for_session(session, self.rate_service)
            return None

        self.dispatcher = Dispatcher()
        self.dispatcher.include_router(
            create_pair_selection_router(
                self.open_dialog, self.load_pairs, render_selected=render_selected
            )
        )
        self.dispatcher.include_router(create_rate_router(self.open_dialog, self.rate_service))
        self.dispatcher.include_router(create_menu_router(self.open_dialog))

    @asynccontextmanager
    async def open_dialog(
        self, telegram_user_id: int, chat_id: int, create: bool
    ) -> AsyncIterator:
        user_id = UUID(int=telegram_user_id)
        if telegram_user_id != chat_id:
            yield None, self.dialogs
            return
        if create and user_id not in self.dialogs.sessions:
            self.dialogs.sessions[user_id] = DialogSession(user_id, MENU, {}, 1)
        yield user_id if user_id in self.dialogs.sessions else None, self.dialogs

    async def load_pairs(self):
        return self.pairs

    @property
    def current(self) -> DialogSession:
        return self.dialogs.sessions[UUID(int=1)]

    async def click(self, route: str, *, version: int | None = None, actor: int = 1) -> list:
        self.network.reset_mock()
        session = self.dialogs.sessions.get(UUID(int=actor))
        if version is None:
            version = session.version if session else 1
        message = Message(
            message_id=10,
            date=datetime.now(UTC),
            chat=Chat(id=actor, type=ChatType.PRIVATE),
            text="Меню",
        )
        query = CallbackQuery(
            id="query",
            from_user=User(id=actor, is_bot=False, first_name="User"),
            chat_instance="test",
            message=message,
            data=f"{route}:{version}",
        )
        await self.dispatcher.feed_update(self.bot, Update(update_id=1, callback_query=query))
        return [call.args[1] for call in self.network.await_args_list]


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("95.5000", "95,5"),
        ("100.00000", "100"),
        ("0.01047", "0,0105"),
        ("95.12344", "95,1234"),
        ("0.00001", "0,00001"),
    ],
)
def test_format_rate_value_trims_decimal_up_to_4_decimals(raw: str, expected: str) -> None:
    assert format_rate_value(Decimal(raw)) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "section, base, quote, source",
    [("rate", "USD", "RUB", "twelvedata"), ("crypto", "BTC", "USD", "bitstamp")],
)
async def test_pair_selection_shows_rate_timestamp_and_refresh_button(
    section: str, base: str, quote: str, source: str
) -> None:
    pair_id = next(
        p for p in PAIRS if p["base_code"] == base and p["quote_code"] == quote
    )["id"]
    service = StubRateService(
        responses=[
            Quote(pair_id, Decimal("95.500000"), source, QUOTED_AT, QUOTED_AT),
            Quote(
                pair_id,
                Decimal("96.12345"),
                source,
                QUOTED_AT.replace(minute=57),
                QUOTED_AT.replace(minute=57),
            ),
        ]
    )
    scenario = RateBotScenario(service)

    await scenario.click(f"m:{section}")
    await scenario.click(f"b:{base}")
    calls = await scenario.click(f"q:{quote}")

    edited = next(c for c in calls if isinstance(c, EditMessageText))
    assert edited.text.startswith(f"{RATE_TITLES[section]}\n{base}/{quote}\n")
    assert f"1 {base} = 95,5 {quote}" in edited.text
    assert f"Источник: {source}" in edited.text
    assert "30.11.2026 14:55 UTC" in edited.text
    buttons = [row[0] for row in edited.reply_markup.inline_keyboard]
    assert [b.text for b in buttons] == ["Обновить", "Назад", "Главное меню"]
    for button in buttons:
        assert len(button.callback_data.encode()) <= 64

    refresh_calls = await scenario.click("r:refresh")
    refreshed = next(c for c in refresh_calls if isinstance(c, EditMessageText))
    assert f"1 {base} = 96,1235 {quote}" in refreshed.text
    assert "30.11.2026 14:57 UTC" in refreshed.text
    assert service.calls == [pair_id]
    assert service.refreshes == [pair_id]


@pytest.mark.asyncio
async def test_unavailable_rate_shows_error_message_and_allows_retry() -> None:
    eur_rub = next(
        p for p in PAIRS if p["base_code"] == "EUR" and p["quote_code"] == "RUB"
    )["id"]
    service = StubRateService(
        responses=[
            AppError(
                ErrorCode.QUOTE_UNAVAILABLE,
                "Данные о курсе временно недоступны. Попробуйте позже.",
                retryable=True,
                correlation_id=UUID(int=7),
            ),
            Quote(eur_rub, Decimal("101.25"), "currencyapi", QUOTED_AT, QUOTED_AT),
        ]
    )
    scenario = RateBotScenario(service)

    await scenario.click("m:rate")
    await scenario.click("b:EUR")
    calls = await scenario.click("q:RUB")

    edited = next(c for c in calls if isinstance(c, EditMessageText))
    assert "EUR/RUB" in edited.text
    assert "временно недоступны" in edited.text
    assert [row[0].text for row in edited.reply_markup.inline_keyboard] == [
        "Обновить",
        "Назад",
        "Главное меню",
    ]
    assert scenario.current.state == RATE_SECTION

    retry_calls = await scenario.click("r:refresh")
    retried = next(c for c in retry_calls if isinstance(c, EditMessageText))
    assert "1 EUR = 101,25 RUB" in retried.text


@pytest.mark.asyncio
async def test_stale_refresh_button_and_unchanged_message_handling() -> None:
    usd_rub = next(
        p for p in PAIRS if p["base_code"] == "USD" and p["quote_code"] == "RUB"
    )["id"]
    quote = Quote(usd_rub, Decimal("95.5"), "currencyapi", QUOTED_AT, QUOTED_AT)
    service = StubRateService(responses=[quote, quote])
    scenario = RateBotScenario(service)

    await scenario.click("m:rate")
    await scenario.click("b:USD")
    await scenario.click("q:RUB")

    stale_calls = await scenario.click("r:refresh", version=1)
    assert len(stale_calls) == 1
    assert isinstance(stale_calls[0], AnswerCallbackQuery)
    assert stale_calls[0].text == STALE_BUTTON

    async def make_request(bot, method, timeout=None):
        if isinstance(method, EditMessageText):
            raise TelegramBadRequest(method=method, message="Bad Request: message is not modified")
        return True

    scenario.network.side_effect = make_request
    unchanged_calls = await scenario.click("r:refresh")
    answered = [c for c in unchanged_calls if isinstance(c, AnswerCallbackQuery)]
    assert len(answered) == 1
    assert answered[0].text == "Данные не изменились"


@pytest.mark.asyncio
async def test_bot_create_dispatcher_wires_rate_selection_and_refresh(monkeypatch) -> None:
    import bot as entrypoint

    usd_rub = next(
        p for p in PAIRS if p["base_code"] == "USD" and p["quote_code"] == "RUB"
    )["id"]
    service = StubRateService(
        responses=[
            Quote(usd_rub, Decimal("95.5"), "currencyapi", QUOTED_AT, QUOTED_AT),
            Quote(usd_rub, Decimal("95.75"), "currencyapi", QUOTED_AT, QUOTED_AT),
        ]
    )
    scenario = RateBotScenario(service)

    @asynccontextmanager
    async def transaction():
        yield object()

    class SessionFactory:
        def __call__(self):
            return transaction()

        def begin(self):
            return transaction()

    def make_repository(_session):
        repository = AsyncMock()
        repository.get_user_id.return_value = UUID(int=1)
        repository.get.side_effect = scenario.dialogs.get
        repository.save.side_effect = scenario.dialogs.save
        return repository

    monkeypatch.setattr(entrypoint, "PostgresSessionRepository", make_repository)
    monkeypatch.setattr(entrypoint, "list_enabled_pairs", AsyncMock(return_value=scenario.pairs))
    scenario.dispatcher = entrypoint.create_dispatcher(SessionFactory(), rate_service=service)

    await scenario.click("m:rate")
    await scenario.click("b:USD")
    selected = await scenario.click("q:RUB")
    assert "1 USD = 95,5 RUB" in next(c for c in selected if isinstance(c, EditMessageText)).text

    refreshed = await scenario.click("r:refresh")
    assert "1 USD = 95,75 RUB" in next(c for c in refreshed if isinstance(c, EditMessageText)).text
