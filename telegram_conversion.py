"""Telegram screens for the existing decimal conversion service (KURS-28)."""

from dataclasses import replace
from datetime import UTC
from decimal import Decimal
from typing import cast
from uuid import UUID

from aiogram import F, Router
from aiogram.dispatcher.event.bases import SkipHandler
from aiogram.enums import ChatType
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from contracts import AppError, ConversionDirection, ConversionResult, DialogSession
from conversion import parse_amount
from services import ConversionService, RateService
from telegram_menu import BACK, HOME, MENU, STALE_BUTTON, OpenDialog, screen, versioned_keyboard
from telegram_rates import RATE_TITLES, render_rate_for_session

DIRECTION = "conversion:direction"
AMOUNT = "conversion:amount"
RESULT = "conversion:result"
CONVERSION_STATES = {DIRECTION, AMOUNT, RESULT}
START = "c:start"
DIRECTIONS = {"c:to_quote": "to_quote", "c:to_base": "to_base"}
NAVIGATION = [("Назад", BACK), ("Главное меню", HOME)]


def _heading(session: DialogSession) -> str:
    return f"Конвертация\n{session.payload['base_code']}/{session.payload['quote_code']}"


def _input_currency(session: DialogSession) -> str:
    key = "quote_code" if session.payload["direction"] == "to_base" else "base_code"
    return str(session.payload[key])


def _input_screen(
    session: DialogSession, *, notice: str = ""
) -> tuple[str, InlineKeyboardMarkup]:
    if session.state == DIRECTION:
        base, quote = session.payload["base_code"], session.payload["quote_code"]
        text = f"{_heading(session)}\n\nВыберите направление расчёта"
        buttons = [(f"{base} в {quote}", "c:to_quote"), (f"{quote} в {base}", "c:to_base")]
    else:
        text = f"{_heading(session)}\n\nВведите сумму в {_input_currency(session)}"
        buttons = []
    if notice:
        text = f"{text}\n\n{notice}"
    return text, versioned_keyboard([*buttons, *NAVIGATION], session.version)


def _number(value: Decimal) -> str:
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text.replace(".", ",")


def _result_screen(
    session: DialogSession, result: ConversionResult
) -> tuple[str, InlineKeyboardMarkup]:
    # The quote in the conversion result is the one actually used by the service.
    quote = result.quote
    quoted_at = quote.quoted_at.astimezone(UTC).strftime("%d.%m.%Y %H:%M UTC")
    text = (
        f"{_heading(session)}\n\n"
        f"Введено: {_number(result.input_amount)} {_input_currency(session)}\n"
        f"Результат: {result.display_value}\n"
        f"Источник: {quote.source}\n"
        f"Данные: {quoted_at}"
    )
    return text, versioned_keyboard(NAVIGATION, session.version)


def create_conversion_router(
    open_dialog: OpenDialog,
    rates: RateService,
    conversion: ConversionService,
) -> Router:
    router = Router(name="telegram_conversion")

    @router.callback_query(F.data.regexp(r"^(?:c:|n:(?:back|home):)"))
    async def navigate(query: CallbackQuery) -> None:
        message = query.message
        route, _, version = (query.data or "").rpartition(":")
        if not isinstance(message, Message) or message.chat.type != ChatType.PRIVATE:
            if route.startswith("n:"):
                raise SkipHandler
            await query.answer(STALE_BUTTON)
            return

        saved = None
        try:
            async with open_dialog(query.from_user.id, message.chat.id, False) as (user_id, sessions):
                current = await sessions.get(user_id) if user_id is not None else None
                if route.startswith("n:") and (
                    current is None or current.state not in CONVERSION_STATES
                ):
                    raise SkipHandler
                if (
                    current is None or str(current.version) != version
                    or "pair_id" not in current.payload
                ):
                    await query.answer(STALE_BUTTON)
                    return

                payload = dict(current.payload)
                state = None
                if route == START and current.state in RATE_TITLES:
                    if current.state == "crypto":
                        state = DIRECTION
                        payload.pop("direction", None)
                    else:
                        state = AMOUNT
                        payload["direction"] = "to_quote"
                elif route in DIRECTIONS and current.state == DIRECTION:
                    state = AMOUNT
                    payload["direction"] = DIRECTIONS[route]
                elif route == HOME and current.state in CONVERSION_STATES:
                    state, payload = MENU, {}
                elif route == BACK:
                    if current.state == RESULT:
                        state = AMOUNT
                    elif current.state == AMOUNT and payload.get("kind") == "crypto":
                        state = DIRECTION
                        payload.pop("direction", None)
                    elif current.state in (AMOUNT, DIRECTION):
                        state = str(payload["section"])
                        payload.pop("direction", None)
                if state is not None:
                    saved = await sessions.save(
                        replace(current, state=state, payload=payload),
                        expected_version=current.version,
                    )
        except AppError as error:
            await query.answer(error.user_message, show_alert=True)
            return

        if saved is None:
            await query.answer(STALE_BUTTON)
            return
        if saved.state == MENU:
            title, keyboard = screen(saved)
        elif saved.state in RATE_TITLES:
            title, keyboard = await render_rate_for_session(saved, rates, include_conversion=True)
        else:
            title, keyboard = _input_screen(saved)
        await query.answer()
        await message.edit_text(title, reply_markup=keyboard)

    @router.message(F.chat.type == ChatType.PRIVATE)
    async def enter_amount(message: Message) -> None:
        if message.from_user is None or (message.text and message.text.startswith("/")):
            raise SkipHandler
        actor_id, chat_id = message.from_user.id, message.chat.id
        async with open_dialog(actor_id, chat_id, False) as (user_id, sessions):
            current = await sessions.get(user_id) if user_id is not None else None
        if current is None or current.state != AMOUNT:
            raise SkipHandler

        error_message = ""
        try:
            amount = parse_amount(message.text or "")
            result = await conversion.convert(
                UUID(str(current.payload["pair_id"])),
                cast(ConversionDirection, current.payload["direction"]), amount,
            )
        except AppError as error:
            result = None
            error_message = error.user_message

        # A calculation can outlive /cancel or a navigation callback.
        saved = None
        try:
            async with open_dialog(actor_id, chat_id, False) as (user_id, sessions):
                latest = await sessions.get(user_id) if user_id is not None else None
                if latest == current:
                    saved = await sessions.save(
                        replace(current, state=RESULT if result is not None else AMOUNT),
                        expected_version=current.version,
                    )
        except AppError as error:
            await message.answer(error.user_message)
            return

        if saved is None:
            await message.answer(STALE_BUTTON)
            return
        title, keyboard = (
            _result_screen(saved, result) if result is not None
            else _input_screen(saved, notice=error_message)
        )
        await message.answer(title, reply_markup=keyboard)

    return router
