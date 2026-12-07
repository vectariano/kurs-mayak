import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal, DecimalException, InvalidOperation
from uuid import UUID, uuid4

import httpx

from contracts import AppError, AssetPair, ErrorCode, Quote
from ports import Clock

BITSTAMP_URL = "https://www.bitstamp.net/api/v2/ticker/"
TWELVEDATA_URL = "https://api.twelvedata.com/exchange_rate"
FIAT = {"USD", "EUR", "RUB"}
CRYPTO = {"BTC", "ETH"}
BITSTAMP_MARKETS = {"BTC/USD", "BTC/EUR", "ETH/USD", "ETH/EUR", "EUR/USD"}

type Rate = tuple[Decimal, datetime]


def _error(code: ErrorCode, message: str, *, retryable: bool = True) -> AppError:
    return AppError(code, message, retryable=retryable, correlation_id=uuid4())


def _parse_rate(value: object, timestamp: object) -> Rate | None:
    if isinstance(value, bool) or not isinstance(value, (int, Decimal, str)):
        return None
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, str)):
        return None
    try:
        price = Decimal(value)
        seconds = int(timestamp)
        if price.is_finite() and price > 0 and seconds > 0:
            return price, datetime.fromtimestamp(seconds, tz=UTC)
    except (InvalidOperation, ValueError, OverflowError, OSError):
        pass
    return None


def _alternate_rate(
    pair: AssetPair, markets: dict[str, Rate], usd_rub: Rate | None
) -> tuple[Decimal, datetime, str] | None:
    base, quote = pair.base_code, pair.quote_code
    if "RUB" not in (base, quote):
        inverse = (base, quote) == ("USD", "EUR")
        rate = markets.get("EUR/USD" if inverse else f"{base}/{quote}")
        if rate is None:
            return None
        price, quoted_at = rate
        return (1 / price if inverse else price), quoted_at, "bitstamp"

    if usd_rub is None:
        return None
    inverse = base == "RUB"
    currency = quote if inverse else base
    price, quoted_at = usd_rub
    source = "twelvedata"
    if currency != "USD":
        base_usd = markets.get(f"{currency}/USD")
        if base_usd is None:
            return None
        price *= base_usd[0]
        quoted_at = min(quoted_at, base_usd[1])
        source = "bitstamp+twelvedata"
    return (1 / price if inverse else price), quoted_at, source


class MarketFallbackQuoteProvider:
    def __init__(
        self,
        client: httpx.AsyncClient,
        twelvedata_api_key: str | None,
        clock: Clock,
        *,
        bitstamp_url: str = BITSTAMP_URL,
        twelvedata_url: str = TWELVEDATA_URL,
    ) -> None:
        self._client = client
        self._twelvedata_api_key = (twelvedata_api_key or "").strip()
        self._clock = clock
        self._bitstamp_url = bitstamp_url
        self._twelvedata_url = twelvedata_url

    async def _get_json(
        self,
        url: str,
        *,
        params: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> object:
        try:
            response = await self._client.get(url, params=params, headers=headers)
            response.raise_for_status()
            return response.json(parse_float=Decimal)
        except (httpx.HTTPError, ValueError):
            return None

    async def _bitstamp(self, needed: bool) -> dict[str, Rate]:
        payload = await self._get_json(self._bitstamp_url) if needed else None
        if not isinstance(payload, list):
            return {}
        markets: dict[str, Rate] = {}
        now = self._clock.now()
        for row in payload:
            if not isinstance(row, dict) or row.get("market_type", "SPOT") != "SPOT":
                continue
            symbol = row.get("pair") or row.get("market")
            if not isinstance(symbol, str) or symbol not in BITSTAMP_MARKETS:
                continue
            rate = _parse_rate(row.get("last"), row.get("timestamp"))
            if rate is not None and rate[1] <= now:
                markets[symbol] = rate
        return markets

    async def _usd_rub(self, needed: bool) -> Rate | None:
        if not needed or not self._twelvedata_api_key:
            return None
        payload = await self._get_json(
            self._twelvedata_url,
            params={"symbol": "USD/RUB"},
            headers={"Authorization": f"apikey {self._twelvedata_api_key}"},
        )
        if not isinstance(payload, dict) or payload.get("symbol") != "USD/RUB":
            return None
        rate = _parse_rate(payload.get("rate"), payload.get("timestamp"))
        return rate if rate is not None and rate[1] <= self._clock.now() else None

    async def get_results(self, pairs: Sequence[AssetPair]) -> dict[UUID, Quote | AppError]:
        """Return the quote or a typed error for each requested pair ID."""
        results: dict[UUID, Quote | AppError] = {}
        supported: list[AssetPair] = []
        for pair in pairs:
            bases = CRYPTO if pair.kind == "crypto" else FIAT
            if (
                pair.base_code in bases
                and pair.quote_code in FIAT
                and pair.base_code != pair.quote_code
            ):
                supported.append(pair)
            else:
                results[pair.id] = _error(
                    ErrorCode.INVALID_PAIR, "Пара не поддерживается.", retryable=False
                )
        if not supported:
            return results

        markets, usd_rub = await asyncio.gather(
            self._bitstamp(
                any({pair.base_code, pair.quote_code} != {"USD", "RUB"} for pair in supported)
            ),
            self._usd_rub(any("RUB" in (pair.base_code, pair.quote_code) for pair in supported)),
        )
        now = self._clock.now()
        for pair in supported:
            try:
                rate = _alternate_rate(pair, markets, usd_rub)
            except DecimalException:
                rate = None
            if rate is None or not rate[0].is_finite() or rate[0] <= 0:
                results[pair.id] = _error(
                    ErrorCode.QUOTE_UNAVAILABLE, "Данные о курсе временно недоступны."
                )
                continue
            price, quoted_at, source = rate
            quote = Quote(pair.id, price, source, quoted_at, now)
            results[pair.id] = quote if quote.is_fresh(now) else _error(
                ErrorCode.STALE_QUOTE, "Свежая котировка временно недоступна."
            )
        return results

    async def get_batch(self, pairs: Sequence[AssetPair]) -> list[Quote]:
        results = await self.get_results(pairs)
        quotes = []
        for pair in pairs:
            result = results[pair.id]
            if isinstance(result, AppError):
                raise result
            quotes.append(result)
        return quotes
