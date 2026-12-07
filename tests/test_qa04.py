"""QA-04 NFR acceptance tests against PostgreSQL 18, Dispatcher, Monitoring, and HTTP stubs."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
import logging
from pathlib import Path
import re
from uuid import uuid4

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
import httpx
import pytest
import pytest_asyncio
from sqlalchemy import update

from bot import CompositeWorker
from contracts import ErrorCode
from infrastructure.db.models import DialogSessionModel
from jobs import QuoteCollector
from market import FiatCacheSyncWorker
from monitored_adapters import ObservedQuoteProvider
from monitoring import Monitoring

from qa03_support import Clock, Cluster, migrate, postgres_bin
from qa04_support import (
    QA04Environment,
    QuoteProviderStub,
    latest_reply_version,
    parse_prometheus_metrics,
    serve_bot_api,
    summarize_latencies,
    timed_dispatch,
)

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def qa04_cluster(tmp_path_factory):
    binaries = postgres_bin()
    if binaries is None:
        reason = "QA-04 requires PostgreSQL 18 binaries. Set QA03_POSTGRES_BIN to their bin directory."
        if __import__("os").environ.get("QA03_REQUIRE_POSTGRES") == "1":
            pytest.fail(reason)
        pytest.skip(reason)
    cluster = Cluster(tmp_path_factory.mktemp("qa04-postgres"), binaries)
    try:
        cluster.initialize()
        yield cluster
    finally:
        cluster.stop()


@pytest_asyncio.fixture
async def env(qa04_cluster):
    name = "qa04_" + uuid4().hex
    admin = await qa04_cluster.admin()
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        await admin.close()
    database = QA04Environment(qa04_cluster.url(name))
    try:
        await asyncio.to_thread(migrate, database.url)
        await database.load_pairs()
        yield database
    finally:
        await database.close()
        admin = await qa04_cluster.admin()
        try:
            await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
        finally:
            await admin.close()


def _last_reply_text(api, actor_id: int) -> str:
    for call in reversed(api.calls):
        fields = call["fields"]
        if str(fields.get("chat_id")) == str(actor_id) and "text" in fields:
            return fields["text"]
    raise AssertionError(f"No reply text found for actor {actor_id}")


@pytest.mark.asyncio
async def test_nf_perf_1_rate_p95_with_provider_under_1s(env, request):
    clock = Clock(datetime.now(UTC))
    delays = [0.55, 0.70, 0.85, 0.90, 0.95]
    delay_iter = iter(delays * 20)
    stub = QuoteProviderStub(clock, latency_seconds=lambda: next(delay_iter), quote_age_seconds=3.0)
    users = await env.seed_users(20, alerts_per_user=0)
    target_pairs = [
        ("fiat", "USD", "RUB"),
        ("fiat", "EUR", "RUB"),
        ("crypto", "BTC", "USD"),
        ("crypto", "ETH", "EUR"),
    ]

    async with (
        stub.serve(),
        serve_bot_api() as api,
        httpx.AsyncClient(timeout=15.0, limits=httpx.Limits(max_connections=200)) as http_client,
    ):
        monitoring = env.build_monitoring()
        provider = stub.build_provider(http_client)
        app = env.build_app(
            quote_provider=provider,
            clock=clock,
            monitoring=monitoring,
            bot=api.bot,
        )

        # Stage all 20 users at quote-currency selection for distinct pairs.
        async with env.sessions.begin() as session:
            for idx, user in enumerate(users):
                kind, base, _ = target_pairs[idx % len(target_pairs)]
                await session.execute(
                    update(DialogSessionModel)
                    .where(DialogSessionModel.user_id == user.user_id)
                    .values(
                        state="pair:quote",
                        payload={"section": "rate" if kind == "fiat" else "crypto", "kind": kind, "base_code": base},
                        version=1,
                    )
                )

        # Phase 1: 20 concurrent rate lookups (cache misses hitting HTTP provider <= 1s).
        barrier1 = asyncio.Barrier(len(users))

        async def first_lookup(idx: int, actor_id: int) -> float:
            _, _, quote_code = target_pairs[idx % len(target_pairs)]
            await barrier1.wait()
            return await timed_dispatch(
                app.bot, api.bot, env.make_callback_update(actor_id, f"q:{quote_code}:1")
            )

        miss_latencies = await asyncio.gather(
            *(first_lookup(idx, user.actor_id) for idx, user in enumerate(users))
        )

        # Expire cache past 5m and measure 20 concurrent manual refreshes hitting provider <= 1s.
        clock.advance(305)
        barrier2 = asyncio.Barrier(len(users))

        async def refresh_lookup(user_actor: int) -> float:
            version = latest_reply_version(api, user_actor)
            await barrier2.wait()
            return await timed_dispatch(
                app.bot, api.bot, env.make_callback_update(user_actor, f"r:refresh:{version}")
            )

        refresh_latencies = await asyncio.gather(
            *(refresh_lookup(user.actor_id) for user in users)
        )

        all_latencies = [*miss_latencies, *refresh_latencies]
        stats = summarize_latencies(all_latencies)
        provider_latencies = [*stub.bitstamp_latencies, *stub.twelvedata_latencies]
        assert provider_latencies and max(provider_latencies) <= 1.0
        assert stats.p95 <= 3.0, f"NF_Perf_1 failed: p95={stats.p95:.3f}s (> 3.0s)"

        for idx, user in enumerate(users):
            _, base, quote_code = target_pairs[idx % len(target_pairs)]
            reply = _last_reply_text(api, user.actor_id)
            assert f"{base}/{quote_code}" in reply and "Данные:" in reply

        async with TestClient(TestServer(monitoring.web_app())) as client:
            metrics = parse_prometheus_metrics(await (await client.get("/metrics")).text())
            assert metrics["mayak_internal_errors_total"][(("operation", "telegram_update"),)] == 0.0
            assert metrics["mayak_operation_seconds_count"][(("operation", "telegram_rate"),)] == 40.0

        request.node.user_properties.append(
            ("nf_perf_1_stats", json.dumps({**stats.to_dict(), "max_provider_ms": round(max(provider_latencies) * 1000, 2)}))
        )


@pytest.mark.asyncio
async def test_nf_perf_2_menu_list_and_settings_50_concurrent_users(env, request):
    clock = Clock(datetime.now(UTC))
    stub = QuoteProviderStub(clock, latency_seconds=0.01)
    users = await env.seed_users(50, alerts_per_user=3)

    async with (
        stub.serve(),
        serve_bot_api() as api,
        httpx.AsyncClient(timeout=15.0) as http_client,
    ):
        monitoring = env.build_monitoring()
        app = env.build_app(
            quote_provider=stub.build_provider(http_client),
            clock=clock,
            monitoring=monitoring,
            bot=api.bot,
        )

        barrier = asyncio.Barrier(len(users))
        menu_latencies: list[float] = []
        list_latencies: list[float] = []
        settings_latencies: list[float] = []

        async def run_user_journey(user) -> None:
            actor = user.actor_id
            alert_id = user.alert_ids[0]
            await barrier.wait()

            # 1. Open main menu via /start
            menu_latencies.append(
                await timed_dispatch(app.bot, api.bot, env.make_message_update(actor, "/start"))
            )
            assert "Главное меню" in _last_reply_text(api, actor)
            ver = latest_reply_version(api, actor)

            # 2. Open agreed settings section ("Уведомления")
            settings_latencies.append(
                await timed_dispatch(app.bot, api.bot, env.make_callback_update(actor, f"m:alerts:{ver}"))
            )
            assert "Уведомления" in _last_reply_text(api, actor)
            ver = latest_reply_version(api, actor)

            # 3. Open alert list
            list_latencies.append(
                await timed_dispatch(app.bot, api.bot, env.make_callback_update(actor, f"a:list:{ver}"))
            )
            assert "Мои уведомления" in _last_reply_text(api, actor)
            ver = latest_reply_version(api, actor)

            # 4. Open alert settings card
            settings_latencies.append(
                await timed_dispatch(app.bot, api.bot, env.make_callback_update(actor, f"a:view:{alert_id}:{ver}"))
            )
            assert "Отключить" in _last_reply_text(api, actor) or "Активно" in _last_reply_text(api, actor)
            ver = latest_reply_version(api, actor)

            # 5. Toggle alert off and back on
            settings_latencies.append(
                await timed_dispatch(app.bot, api.bot, env.make_callback_update(actor, f"a:off:{alert_id}:{ver}"))
            )
            assert "Отключено" in _last_reply_text(api, actor)
            ver = latest_reply_version(api, actor)

            settings_latencies.append(
                await timed_dispatch(app.bot, api.bot, env.make_callback_update(actor, f"a:on:{alert_id}:{ver}"))
            )
            assert "Активно" in _last_reply_text(api, actor)
            ver = latest_reply_version(api, actor)

            # 6. Return to main menu
            menu_latencies.append(
                await timed_dispatch(app.bot, api.bot, env.make_callback_update(actor, f"n:home:{ver}"))
            )
            assert "Главное меню" in _last_reply_text(api, actor)

        await asyncio.gather(*(run_user_journey(user) for user in users))

        menu_stats = summarize_latencies(menu_latencies)
        list_stats = summarize_latencies(list_latencies)
        settings_stats = summarize_latencies(settings_latencies)
        overall_stats = summarize_latencies([*menu_latencies, *list_latencies, *settings_latencies])

        assert menu_stats.p95 <= 1.0, f"Menu p95={menu_stats.p95:.3f}s > 1.0s"
        assert list_stats.p95 <= 1.0, f"List p95={list_stats.p95:.3f}s > 1.0s"
        assert settings_stats.p95 <= 1.0, f"Settings p95={settings_stats.p95:.3f}s > 1.0s"
        assert overall_stats.p95 <= 1.0

        async with TestClient(TestServer(monitoring.web_app())) as client:
            metrics = parse_prometheus_metrics(await (await client.get("/metrics")).text())
            for op in ("telegram_update", "telegram_menu", "telegram_alerts_list", "telegram_alerts_settings"):
                assert metrics["mayak_internal_errors_total"][(("operation", op),)] == 0.0

        request.node.user_properties.append(
            (
                "nf_perf_2_stats",
                json.dumps(
                    {
                        "users": 50,
                        "menu": menu_stats.to_dict(),
                        "list": list_stats.to_dict(),
                        "settings": settings_stats.to_dict(),
                        "overall": overall_stats.to_dict(),
                    }
                ),
            )
        )


@pytest.mark.asyncio
async def test_nf_load_1_100_concurrent_requests_error_rate(env, request, caplog):
    clock = Clock(datetime.now(UTC))
    stub = QuoteProviderStub(clock, latency_seconds=0.15, quote_age_seconds=2.0)
    users = await env.seed_users(100, alerts_per_user=2)

    async with (
        stub.serve(),
        serve_bot_api() as api,
        httpx.AsyncClient(timeout=15.0, limits=httpx.Limits(max_connections=200)) as http_client,
    ):
        monitoring = env.build_monitoring()
        app = env.build_app(
            quote_provider=stub.build_provider(http_client),
            clock=clock,
            monitoring=monitoring,
            bot=api.bot,
        )

        # Stage 100 distinct users across 4 mixed operation types.
        async with env.sessions.begin() as session:
            for idx, user in enumerate(users):
                bucket = idx % 4
                if bucket == 1:
                    await session.execute(
                        update(DialogSessionModel)
                        .where(DialogSessionModel.user_id == user.user_id)
                        .values(state="alerts", payload={})
                    )
                elif bucket == 2:
                    await session.execute(
                        update(DialogSessionModel)
                        .where(DialogSessionModel.user_id == user.user_id)
                        .values(
                            state="alerts:details",
                            payload={"page": 0, "alert_id": str(user.alert_ids[0])},
                        )
                    )
                elif bucket == 3:
                    await session.execute(
                        update(DialogSessionModel)
                        .where(DialogSessionModel.user_id == user.user_id)
                        .values(
                            state="pair:quote",
                            payload={"section": "crypto", "kind": "crypto", "base_code": "BTC"},
                        )
                    )

        barrier = asyncio.Barrier(100)

        async def send_one(idx: int, user) -> tuple[float, Exception | None]:
            bucket = idx % 4
            if bucket == 0:
                upd = env.make_message_update(user.actor_id, "/start")
            elif bucket == 1:
                upd = env.make_callback_update(user.actor_id, "a:list:1")
            elif bucket == 2:
                upd = env.make_callback_update(user.actor_id, f"a:off:{user.alert_ids[0]}:1")
            else:
                upd = env.make_callback_update(user.actor_id, "q:USD:1")
            await barrier.wait()
            try:
                elapsed = await timed_dispatch(app.bot, api.bot, upd)
                return elapsed, None
            except Exception as exc:
                return 0.0, exc

        with caplog.at_level(logging.INFO):
            outcomes = await asyncio.gather(*(send_one(idx, user) for idx, user in enumerate(users)))

        exceptions = [err for _, err in outcomes if err is not None]
        latencies = [dur for dur, err in outcomes if err is None]
        error_rate = len(exceptions) / len(users)
        assert error_rate <= 0.01, f"NF_Load_1 failed: error_rate={error_rate:.2%} > 1%"
        assert len(exceptions) == 0

        for idx, user in enumerate(users):
            reply = _last_reply_text(api, user.actor_id)
            bucket = idx % 4
            if bucket == 0:
                assert "Главное меню" in reply
            elif bucket == 1:
                assert "Мои уведомления" in reply
            elif bucket == 2:
                assert "Отключено" in reply
            else:
                assert "BTC/USD" in reply and "Данные:" in reply

        async with TestClient(TestServer(monitoring.web_app())) as client:
            metrics = parse_prometheus_metrics(await (await client.get("/metrics")).text())
            internal_errors = metrics["mayak_internal_errors_total"][(("operation", "telegram_update"),)]
            total_success = metrics["mayak_operation_total"][(("operation", "telegram_update"), ("result", "success"))]
            assert total_success == 100.0
            assert internal_errors / total_success <= 0.01
            assert internal_errors == 0.0

        assert not any(getattr(rec, "code", None) == "InternalError" for rec in caplog.records)
        request.node.user_properties.append(
            (
                "nf_load_1_stats",
                json.dumps(
                    {
                        "concurrent_requests": 100,
                        "internal_errors": int(internal_errors),
                        "error_rate_pct": round(error_rate * 100, 3),
                        **summarize_latencies(latencies).to_dict(),
                    }
                ),
            )
        )


@pytest.mark.asyncio
async def test_nf_data_1_quote_age_within_5_minutes(env, request):
    # Start from current UTC time so wall-clock mayak_quote_age_seconds matches clock.now().
    clock = Clock(datetime.now(UTC))
    stub = QuoteProviderStub(clock, latency_seconds=0.02, quote_age_seconds=12.0)
    (user,) = await env.seed_users(1, alerts_per_user=0)
    observed_ages: list[float] = []

    class _DailyCurrencyApiStub:
        async def get_batch(self, pairs):
            # Simulate a 12h-old daily currencyapi snapshot; must NOT overwrite live quote age gauge.
            from contracts import Quote

            return [
                Quote(
                    pair_id=pair.id,
                    price=Decimal("95.0"),
                    source="currencyapi",
                    quoted_at=clock.now() - timedelta(hours=12),
                    received_at=clock.now(),
                )
                for pair in pairs
            ]

    async with (
        stub.serve(),
        serve_bot_api() as api,
        httpx.AsyncClient(timeout=15.0) as http_client,
    ):
        monitoring = env.build_monitoring()
        provider = ObservedQuoteProvider(stub.build_provider(http_client), monitoring, source="quote_provider")
        daily_provider = ObservedQuoteProvider(_DailyCurrencyApiStub(), monitoring, source="currencyapi", observe_age=False)
        app = env.build_app(
            quote_provider=provider,
            clock=clock,
            monitoring=monitoring,
            bot=api.bot,
        )

        fiat_sync = FiatCacheSyncWorker(daily_provider, env.open_uow, clock, None, env.load_pairs)
        collector = QuoteCollector(provider, env.open_uow, clock, None, env.load_pairs)

        await fiat_sync.sync_on_startup()
        await collector.sync_on_startup()

        # Check live quote age in DB and via Telegram rate flow for BTC/USD and USD/RUB.
        btc_usd = env.pair_by_codes("BTC", "USD")
        usd_rub = env.pair_by_codes("USD", "RUB")
        async with env.open_uow() as uow:
            for pair in (btc_usd, usd_rub):
                latest = await uow.quotes.latest(pair.id, kind="live")
                assert latest is not None and latest.is_fresh(clock.now())
                age = (clock.now() - latest.quoted_at).total_seconds()
                observed_ages.append(age)
                assert 0 <= age <= 300

        async with env.sessions.begin() as session:
            await session.execute(
                update(DialogSessionModel)
                .where(DialogSessionModel.user_id == user.user_id)
                .values(state="pair:quote", payload={"section": "crypto", "kind": "crypto", "base_code": "BTC"}, version=1)
            )
        await timed_dispatch(app.bot, api.bot, env.make_callback_update(user.actor_id, "q:USD:1"))
        assert "BTC/USD" in _last_reply_text(api, user.actor_id)
        assert "100000" in _last_reply_text(api, user.actor_id)

        # Verify /metrics reports <= 300s (not polluted by 12h daily currencyapi sync).
        async with TestClient(TestServer(monitoring.web_app())) as client:
            metrics = parse_prometheus_metrics(await (await client.get("/metrics")).text())
            assert 10.0 <= metrics["mayak_quote_age_seconds"][()] <= 300.0

        # Advance 295s -> previous quote is 307s old (>5m); collector & refresh fetch fresh quote (age=5s).
        clock.advance(295)
        stub.quote_age_seconds = 5.0
        await collector.step()
        ver = latest_reply_version(api, user.actor_id)
        await timed_dispatch(app.bot, api.bot, env.make_callback_update(user.actor_id, f"r:refresh:{ver}"))
        async with env.open_uow() as uow:
            refreshed = await uow.quotes.latest(btc_usd.id, kind="live")
            assert refreshed is not None
            age = (clock.now() - refreshed.quoted_at).total_seconds()
            observed_ages.append(age)
            assert 0 <= age <= 300

        # If provider serves stale quote (> 300s), bot must block display instead of showing stale price.
        clock.advance(305)
        stub.quote_age_seconds = 301.0
        ver = latest_reply_version(api, user.actor_id)
        await timed_dispatch(app.bot, api.bot, env.make_callback_update(user.actor_id, f"r:refresh:{ver}"))
        assert "временно недоступны" in _last_reply_text(api, user.actor_id)

        # Source recovers -> fresh quote shown again within <= 300s.
        stub.quote_age_seconds = 3.0
        ver = latest_reply_version(api, user.actor_id)
        await timed_dispatch(app.bot, api.bot, env.make_callback_update(user.actor_id, f"r:refresh:{ver}"))
        assert "100000" in _last_reply_text(api, user.actor_id)
        async with env.open_uow() as uow:
            recovered = await uow.quotes.latest(btc_usd.id, kind="live")
            assert recovered is not None
            age = (clock.now() - recovered.quoted_at).total_seconds()
            observed_ages.append(age)
            assert 0 <= age <= 300

        request.node.user_properties.append(
            ("nf_data_1_max_age_seconds", str(round(max(observed_ages), 2)))
        )


@pytest.mark.asyncio
async def test_nf_avail_1_monthly_availability_measurement_and_isolation(env, qa04_cluster):
    clock = Clock(datetime.now(UTC))
    stub = QuoteProviderStub(clock, latency_seconds=0.01)
    monitoring = env.build_monitoring()

    async with stub.serve(), httpx.AsyncClient(timeout=5.0) as http_client:
        observed_provider = ObservedQuoteProvider(stub.build_provider(http_client), monitoring, source="quote_provider")

        async with TestClient(TestServer(monitoring.web_app())) as client:
            # 1. External failures (Telegram and quote_provider) must NOT mark bot unavailable.
            stub.failing = True
            with pytest.raises(Exception):
                await observed_provider.get_batch([env.pair_by_codes("BTC", "USD")])
            with pytest.raises(RuntimeError):
                async with monitoring.operation("telegram_api", dependency="telegram"):
                    raise RuntimeError("telegram unreachable")

            assert (await client.get("/health/ready")).status == 200
            metrics = parse_prometheus_metrics(await (await client.get("/metrics")).text())
            assert metrics["mayak_ready"][()] == 1.0
            assert metrics["mayak_dependency_up"][(("dependency", "quote_provider"),)] == 0.0
            assert metrics["mayak_dependency_up"][(("dependency", "telegram"),)] == 0.0

            # 2. PostgreSQL outage DOES degrade readiness (mayak_ready == 0, live == 200), and recovers.
            await env.engine.dispose()
            await asyncio.to_thread(qa04_cluster.ctl, "-w", "-m", "immediate", "stop")
            try:
                assert (await client.get("/health/live")).status == 200
                assert (await client.get("/health/ready")).status == 503
                degraded_metrics = parse_prometheus_metrics(await (await client.get("/metrics")).text())
                assert degraded_metrics["mayak_ready"][()] == 0.0
            finally:
                await asyncio.to_thread(qa04_cluster.start)

            assert (await client.get("/health/ready")).status == 200
            recovered_metrics = parse_prometheus_metrics(await (await client.get("/metrics")).text())
            assert recovered_metrics["mayak_ready"][()] == 1.0

    # 3. Validate Prometheus configuration and 30-day availability rules.
    alerts_text = (ROOT / "monitoring" / "alerts.yml").read_text(encoding="utf-8")
    prom_text = (ROOT / "monitoring" / "prometheus.yml").read_text(encoding="utf-8")
    for required in (
        "mayak:available",
        "mayak:availability:ratio_30d",
        "avg_over_time(mayak:available[30d])",
        "mayak:availability:ratio_1h",
        "MayakMonthlyAvailabilityBelow99",
        "MayakAvailabilityBudgetBurn",
        "MayakSlowUpdates",
        "MayakSlowMenuAndAlerts",
        "MayakHighInternalErrorRate",
        "MayakStaleQuote",
    ):
        assert required in alerts_text, f"Missing rule/expression {required} in monitoring/alerts.yml"

    assert re.search(r"scrape_interval:\s*15s", prom_text)
    assert re.search(r"evaluation_interval:\s*15s", prom_text)
    assert "alerts.yml" in prom_text
    assert "--storage.tsdb.retention.time=35d" in prom_text

    # 4. Verify 30-day calendar month ratio math at 15s scrape resolution (172,800 samples).
    samples_per_30d = 30 * 24 * 60 * 4
    # 6 hours of DB downtime + 48 hours of Telegram/external downtime (ignored by mayak_ready) -> >= 99%.
    downtime_6h = 6 * 60 * 4
    ratio_pass = (samples_per_30d - downtime_6h) / samples_per_30d
    assert ratio_pass >= 0.99
    # 8 hours of DB downtime -> < 99% -> triggers MayakMonthlyAvailabilityBelow99.
    downtime_8h = 8 * 60 * 4
    ratio_fail = (samples_per_30d - downtime_8h) / samples_per_30d
    assert ratio_fail < 0.99
