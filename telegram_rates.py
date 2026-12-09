"""Telegram presentation and refresh handler for current quotes."""

from datetime import UTC
from decimal import Decimal, ROUND_HALF_UP
from uuid import UUID

from aiogram import F, Router
from aiogram.enums import ChatType
from aiogram.exceptions import TelegramBadRequest
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

from contracts import AppError, DialogSession, Quote
from services import RateService
from telegram_menu import BACK, HOME, STALE_BUTTON, OpenDialog

REFRESH = "r:refresh"
RATE_SECTION = "rate"
RATE_TITLES = {RATE_SECTION: "Курс валют", "crypto": "Курс криптовалют"}


def format_rate_value(price: Decimal) -> str:
    """Format Decimal rate up to 4 fractional digits with trailing zeros trimmed."""
    quantized = price.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
    text = format(price if quantized == 0 else quantized, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text.replace(".", ",")


def _rate_keyboard(version: int, *, include_conversion: bool = False) -> InlineKeyboardMarkup:
    buttons = [
        ("Обновить", REFRESH),
    ]
    if include_conversion:
        buttons.append(("Рассчитать", "c:start"))
    buttons.extend([("Назад", BACK), ("Главное меню", HOME)])
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=label,
                    callback_data=f"{route}:{version}",
                )
            ]
            for label, route in buttons
        ]
    )


def format_rate_screen(
    session: DialogSession, quote: Quote, *, include_conversion: bool = False
) -> tuple[str, InlineKeyboardMarkup]:
    base_code = session.payload["base_code"]
    quote_code = session.payload["quote_code"]
    quoted_utc = quote.quoted_at.astimezone(UTC).strftime("%d.%m.%Y %H:%M UTC")
    text = (
        f"{RATE_TITLES[session.state]}\n"
        f"{base_code}/{quote_code}\n"
        f"1 {base_code} = {format_rate_value(quote.price)} {quote_code}\n"
        f"Источник: {quote.source}\n"
        f"Данные: {quoted_utc}"
    )
    return text, _rate_keyboard(session.version, include_conversion=include_conversion)


def format_rate_error_screen(
    session: DialogSession, error: AppError, *, include_conversion: bool = False
) -> tuple[str, InlineKeyboardMarkup]:
    base_code = session.payload["base_code"]
    quote_code = session.payload["quote_code"]
    text = f"{RATE_TITLES[session.state]}\n{base_code}/{quote_code}\n\n{error.user_message}"
    return text, _rate_keyboard(session.version, include_conversion=include_conversion)


async def render_rate_for_session(
    session: DialogSession, rate_service: RateService, *, refresh: bool = False,
    include_conversion: bool = False,
) -> tuple[str, InlineKeyboardMarkup]:
    pair_id = UUID(str(session.payload["pair_id"]))
    try:
        if refresh:
            quote = await rate_service.refresh_current(pair_id)
        else:
            quote = await rate_service.get_current(pair_id)
    except AppError as error:
        return format_rate_error_screen(session, error, include_conversion=include_conversion)
    return format_rate_screen(session, quote, include_conversion=include_conversion)


def create_rate_router(
    open_dialog: OpenDialog, rate_service: RateService, *, include_conversion: bool = False
) -> Router:
    router = Router(name="telegram_rates")

    @router.callback_query(F.data.regexp(r"^r:refresh:"))
    async def refresh_rate(query: CallbackQuery) -> None:
        message = query.message
        if not isinstance(message, Message) or message.chat.type != ChatType.PRIVATE:
            await query.answer(STALE_BUTTON)
            return

        _, _, version = (query.data or "").rpartition(":")
        async with open_dialog(query.from_user.id, message.chat.id, False) as (
            user_id,
            sessions,
        ):
            current = await sessions.get(user_id) if user_id is not None else None

        if (
            current is None
            or version != str(current.version)
            or current.state not in RATE_TITLES
            or "pair_id" not in current.payload
        ):
            await query.answer(STALE_BUTTON)
            return

        title, markup = await render_rate_for_session(
            current, rate_service, refresh=True, include_conversion=include_conversion
        )
        try:
            await message.edit_text(title, reply_markup=markup)
        except TelegramBadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                raise
            await query.answer("Данные не изменились")
            return

        await query.answer()

    return router
