import json
import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiohttp.test_utils import TestClient, TestServer

from contracts import AppError, AssetPair, ErrorCode, Quote
from monitored_adapters import ObservedQuoteProvider, ObservedScheduler
from monitoring import Monitoring, SafeJsonFormatter


@pytest.mark.asyncio
async def test_health_and_metrics_expose_dependency_degradation_safely(caplog):
    database = {"available": True}

    async def check_database():
        if not database["available"]:
            raise RuntimeError("postgres password and full private message")

    async def read_outbox():
        return {"pending": 2, "retry": 1, "unknown": 1}, 75.0

    provider = SimpleNamespace(
        get_batch=AsyncMock(side_effect=RuntimeError("api key and private message"))
    )
    monitoring = Monitoring(check_database, read_outbox)
    quotes = ObservedQuoteProvider(provider, monitoring)
    scheduler = ObservedScheduler(SimpleNamespace(tick=AsyncMock()), monitoring)
    scheduler._scheduler.tick.side_effect = None

    with caplog.at_level(logging.INFO):
        async with TestClient(TestServer(monitoring.web_app())) as client:
            assert (await client.get("/health/live")).status == 200
            assert (await client.get("/health/ready")).status == 200
            first_check = datetime.now(UTC) - timedelta(seconds=350)
            monitoring.quote_observed(first_check)
            await scheduler.tick()
            await scheduler.tick()

            with pytest.raises(RuntimeError):
                await quotes.get_batch([])

            metrics = await (await client.get("/metrics")).text()
            assert "mayak_ready 1" in metrics
            assert 'mayak_dependency_up{dependency="quote_provider"} 0' in metrics
            assert 'mayak_dependency_errors_total{dependency="quote_provider"} 1' in metrics
            assert 'mayak_outbox_rows{status="unknown"} 1' in metrics
            assert "mayak_outbox_oldest_due_seconds 75.0" in metrics
            assert "mayak_check_interval_seconds " in metrics
            assert float(next(
                row.split()[1] for row in metrics.splitlines()
                if row.startswith("mayak_quote_age_seconds ")
            )) >= 350

            database["available"] = False
            assert (await client.get("/health/live")).status == 200
            assert (await client.get("/health/ready")).status == 503
            assert "mayak_ready 0" in await (await client.get("/metrics")).text()

    records = [
        json.loads(SafeJsonFormatter().format(record))
        for record in caplog.records
        if record.name == "kurs_mayak.ops"
    ]
    failed = next(record for record in records if record["operation"] == "quote_provider_get_batch")
    assert failed["code"] == "InternalError"
    assert failed["correlation_id"]
    assert "password" not in caplog.text
    assert "private message" not in caplog.text


@pytest.mark.asyncio
async def test_internal_errors_counter_and_observe_age_flag():
    async def check_database():
        return None

    async def read_outbox():
        return {}, 0.0

    monitoring = Monitoring(check_database, read_outbox)
    pair = AssetPair(
        id=uuid4(),
        base_code="USD",
        quote_code="RUB",
        kind="fiat",
    )
    old_quote = Quote(
        pair_id=pair.id,
        price=Decimal("95"),
        source="currencyapi",
        quoted_at=datetime.now(UTC) - timedelta(hours=12),
        received_at=datetime.now(UTC),
    )

    daily_provider = SimpleNamespace(get_batch=AsyncMock(return_value=[old_quote]))
    observed_daily = ObservedQuoteProvider(
        daily_provider, monitoring, source="currencyapi", observe_age=False
    )
    assert getattr(observed_daily, "get_results", None) is None
    await observed_daily.get_batch([pair])

    async with TestClient(TestServer(monitoring.web_app())) as client:
        # AppError is a domain/source error, not an InternalError.
        with pytest.raises(AppError):
            async with monitoring.operation("telegram_update"):
                raise AppError(
                    ErrorCode.QUOTE_UNAVAILABLE,
                    "unavailable",
                    retryable=True,
                    correlation_id=uuid4(),
                )
        # Unhandled exception increments mayak_internal_errors_total.
        with pytest.raises(RuntimeError):
            async with monitoring.operation("telegram_update"):
                raise RuntimeError("boom")

        metrics = await (await client.get("/metrics")).text()
        assert "mayak_quote_age_seconds" not in metrics
        assert 'mayak_internal_errors_total{operation="telegram_update"} 1' in metrics
        assert 'mayak_operation_total{operation="telegram_update",result="error"} 2' in metrics


@pytest.mark.asyncio
async def test_observed_quote_provider_proxies_get_results_and_updates_age():
    async def check_database():
        return None

    async def read_outbox():
        return {}, 0.0

    monitoring = Monitoring(check_database, read_outbox)
    pair = AssetPair(
        id=uuid4(),
        base_code="BTC",
        quote_code="USD",
        kind="crypto",
    )
    fresh_quote = Quote(
        pair_id=pair.id,
        price=Decimal("100000"),
        source="bitstamp",
        quoted_at=datetime.now(UTC) - timedelta(seconds=15),
        received_at=datetime.now(UTC),
    )
    provider = SimpleNamespace(
        get_batch=AsyncMock(return_value=[fresh_quote]),
        get_results=AsyncMock(return_value={pair.id: fresh_quote}),
    )
    observed = ObservedQuoteProvider(provider, monitoring, source="quote_provider")
    results = await observed.get_results([pair])
    assert results[pair.id] == fresh_quote

    async with TestClient(TestServer(monitoring.web_app())) as client:
        metrics = await (await client.get("/metrics")).text()
        assert "mayak_quote_age_seconds " in metrics
        assert 'mayak_dependency_up{dependency="quote_provider"} 1' in metrics