"""QA-03 acceptance checks against disposable PostgreSQL and HTTP Bot API."""

import asyncio
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
import logging
import os
import socket
from uuid import uuid4

import pytest
import pytest_asyncio
from aiogram.types import CallbackQuery, Chat, Message, Update, User
from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from sqlalchemy import select, update

from application import UtcClock, UuidGenerator
from bot import IntervalScheduler, create_dispatcher
from contracts import AppError, ErrorCode
from infrastructure.db.models import AlertModel, NotificationOutboxModel
from monitoring import Monitoring, SafeJsonFormatter
from outbox_delivery import LEASE_FOR
from telegram_menu import STALE_BUTTON

from qa03_support import (
    BotAPI, Clock, Cluster, Database, RepoProxy, finish_worker, migrate,
    postgres_bin, start_worker, wrapped_uow,
)


@pytest.fixture(scope="session")
def qa_cluster(tmp_path_factory):
    binaries = postgres_bin()
    if binaries is None:
        reason = "QA-03 requires PostgreSQL 18 binaries. Set QA03_POSTGRES_BIN to their bin directory."
        if os.environ.get("QA03_REQUIRE_POSTGRES") == "1":
            pytest.fail(reason)
        pytest.skip(reason)
    cluster = Cluster(tmp_path_factory.mktemp("qa03-postgres"), binaries)
    try:
        cluster.initialize()
        yield cluster
    finally:
        cluster.stop()


@pytest_asyncio.fixture
async def db(qa_cluster):
    name = "qa03_" + uuid4().hex
    admin = await qa_cluster.admin()
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        await admin.close()
    database = Database(qa_cluster.url(name), qa_cluster)
    try:
        await asyncio.to_thread(migrate, database.url)
        await database.initialize()
        yield database
    finally:
        await database.engine.dispose()
        admin = await qa_cluster.admin()
        try:
            await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
        finally:
            await admin.close()


@pytest.fixture
def clock():
    # Logical fault tests use controlled time. Real latency is measured separately.
    return Clock(datetime.now(UTC) + timedelta(hours=1))


@pytest_asyncio.fixture
async def api():
    async with BotAPI().serve() as api:
        yield api


@pytest.mark.asyncio
async def test_two_users_cannot_read_change_or_delete_each_others_alerts(db):
    a, b = await db.alert(111), await db.alert(222)
    assert [row.id for row in await db.service().list(db.users[111])] == [a.id]
    assert [row.id for row in await db.service().list(db.users[222])] == [b.id]
    for actor, foreign in [(111, b), (222, a)]:
        async with db.open_uow() as uow:
            assert await uow.alerts.get(db.users[actor], foreign.id) is None
        for operation, extra in [("set_active", (False,)), ("set_active", (True,)), ("delete", ())]:
            responses = []
            for target in [foreign.id, uuid4()]:
                with pytest.raises(AppError) as error:
                    await getattr(db.service(), operation)(db.users[actor], target, *extra)
                responses.append((error.value.code, error.value.user_message))
            assert responses == [(ErrorCode.NOT_FOUND, "Уведомление не найдено.")] * 2
    rows = await db.rows(AlertModel)
    assert len(rows) == 2 and all(row.active for row in rows)


class Dialog:
    def __init__(self, database, api, monitoring=None):
        self.db, self.api, self.seq = database, api, 0
        self.dispatcher = create_dispatcher(database.sessions, alert_ids=UuidGenerator(), monitoring=monitoring)

    async def current(self, actor):
        async with self.db.open_uow() as uow:
            return await uow.sessions.get(self.db.users[actor])

    async def send(self, value, actor=111):
        self.seq += 1
        message = Message(message_id=self.seq, date=datetime.now(UTC), chat=Chat(id=actor, type="private"), from_user=User(id=actor, is_bot=False, first_name="QA"), text=value)
        start = len(self.api.calls)
        await self.dispatcher.feed_update(self.api.bot, Update(update_id=self.seq, message=message))
        return self.api.calls[start:]

    async def click(self, route, actor=111, version=None, chat_id=None):
        self.seq += 1
        session = await self.current(actor)
        version = session.version if version is None else version
        message = Message(message_id=1, date=datetime.now(UTC), chat=Chat(id=actor if chat_id is None else chat_id, type="private"), text="QA")
        query = CallbackQuery(id=str(self.seq), from_user=User(id=actor, is_bot=False, first_name="QA"), chat_instance="qa03", message=message, data=f"{route}:{version}")
        start = len(self.api.calls)
        await self.dispatcher.feed_update(self.api.bot, Update(update_id=self.seq, callback_query=query))
        return self.api.calls[start:]


@pytest.mark.asyncio
async def test_real_dispatcher_rejects_foreign_callback_and_repeated_create(db, api):
    dialog = Dialog(db, api)
    await dialog.send("/start")
    await dialog.send("/start", actor=222)
    await dialog.click("m:alerts")
    await dialog.click("a:new")
    await dialog.click("k:crypto")
    await dialog.click("b:BTC")
    await dialog.click("q:USD")
    version = (await dialog.current(111)).version
    await dialog.click("a:ge")
    replay = await dialog.click("a:ge", version=version)
    assert any(r["fields"].get("text") == STALE_BUTTON for r in replay)
    await asyncio.gather(dialog.send("100"), dialog.send("100"))
    rows = await db.rows(AlertModel)
    assert len(rows) == 1 and rows[0].user_id == db.users[111]
    alert = rows[0]
    await dialog.click("m:alerts", actor=222)
    await dialog.click("a:list", actor=222)
    before = await dialog.current(222)
    forged = await dialog.click(f"a:view:{alert.id}", actor=222)
    assert any(r["fields"].get("text") == "Уведомление не найдено." for r in forged)
    assert await dialog.current(222) == before
    assert (await db.rows(AlertModel))[0].active
    cross_chat = await dialog.click(f"a:view:{alert.id}", actor=222, chat_id=111)
    assert any(r["fields"].get("text") == STALE_BUTTON for r in cross_chat)
    await dialog.click(f"a:view:{alert.id}")
    version = (await dialog.current(111)).version
    await dialog.click(f"a:off:{alert.id}")
    replay = await dialog.click(f"a:off:{alert.id}", version=version)
    assert any(r["fields"].get("text") == STALE_BUTTON for r in replay)
    after = (await db.rows(AlertModel))[0]
    assert not after.active and after.version == 2


@pytest.mark.asyncio
async def test_each_users_delivery_goes_to_its_own_chat(db, api, clock):
    await db.alert(111)
    await db.service().create(db.users[222], db.pair.id, "ge", Decimal("200"))
    await db.quote(clock, "99")
    await db.checker(clock).step()
    clock.advance(1)
    await db.quote(clock, "201")
    await db.checker(clock).step()
    await db.delivery(api.bot, clock).step()
    assert len(api.sends) == 2
    messages = {call["fields"]["chat_id"]: call["fields"]["text"] for call in api.sends}
    assert "≥ 100 USD" in messages["111"] and "≥ 200 USD" not in messages["111"]
    assert "≥ 200 USD" in messages["222"] and "≥ 100 USD" not in messages["222"]


@pytest.mark.asyncio
async def test_two_checkers_and_two_delivery_workers_create_and_send_one_event(db, api, clock):
    alert = await db.alert()
    await db.quote(clock, "99")
    await db.checker(clock).step()
    clock.advance(1)
    await db.quote(clock, "100")
    other = Database(db.url, db.cluster)
    other.pair = db.pair
    try:
        await asyncio.gather(db.checker(clock).step(), other.checker(clock).step())
        assert len(await db.outbox()) == 1
        assert (await db.rows(AlertModel))[0].trigger_seq == 1
        barrier = asyncio.Barrier(2)
        def synchronize(repo):
            async def fetch(*args, **kwargs):
                rows = await repo.fetch_due(*args, **kwargs)
                await barrier.wait()
                return rows
            return RepoProxy(repo, fetch_due=fetch)
        await asyncio.gather(
            db.delivery(api.bot, clock, wrapped_uow(db.open_uow, synchronize)).step(),
            other.delivery(api.bot, clock, wrapped_uow(other.open_uow, synchronize)).step(),
        )
        assert len(api.sends) == 1 and api.sends[0]["fields"]["chat_id"] == "111"
        row, = await db.outbox()
        assert row.status == "sent" and row.attempts == 1 and row.telegram_message_id > 0
        await db.delivery(api.bot, clock).step()
        await db.checker(clock).sync_on_startup()
        assert len(await db.outbox()) == 1 and len(api.sends) == 1
    finally:
        await other.engine.dispose()


@pytest.mark.asyncio
async def test_alert_update_and_outbox_enqueue_roll_back_together(db, clock):
    await db.alert()
    await db.quote(clock, "99")
    await db.checker(clock).step()
    before = (await db.rows(AlertModel))[0]
    clock.advance(1)
    await db.quote(clock, "100")
    async def fail(*args, **kwargs):
        raise RuntimeError("Injected outbox write failure")
    broken = wrapped_uow(db.open_uow, lambda repo: RepoProxy(repo, enqueue=fail))
    with pytest.raises(RuntimeError, match="Injected"):
        await db.checker(clock, broken).step()
    after = (await db.rows(AlertModel))[0]
    assert (after.last_match, after.last_quote_at, after.trigger_seq, after.version) == (before.last_match, before.last_quote_at, before.trigger_seq, before.version)
    assert await db.outbox() == []
    await db.checker(clock).step()
    assert len(await db.outbox()) == 1


@pytest.mark.asyncio
async def test_worker_process_restart_preserves_retry_and_success_is_not_replayed(db, api, clock):
    await db.enqueue(await db.alert(), clock)
    api.modes.append("rate_limit")
    await finish_worker(await start_worker(db, api, clock))
    row, = await db.outbox()
    assert row.status == "retry" and row.attempts == 1
    first = row.first_attempt_at
    clock.advance(3)
    await finish_worker(await start_worker(db, api, clock))
    row, = await db.outbox()
    assert row.status == "sent" and row.attempts == 2 and row.first_attempt_at == first
    await finish_worker(await start_worker(db, api, clock))
    assert len(api.sends) == 2


@pytest.mark.asyncio
async def test_database_crash_preserves_active_state_and_pending_event(db, api, clock):
    alert = await db.alert()
    await db.quote(clock, "99")
    await db.checker(clock).step()
    clock.advance(1)
    await db.quote(clock, "101")
    await db.checker(clock).step()
    before, = await db.rows(AlertModel)
    await db.engine.dispose()
    await asyncio.to_thread(db.cluster.crash_and_restart)
    db.reopen()
    after, = await db.rows(AlertModel)
    assert after.active and after.id == alert.id
    assert (after.last_match, after.last_quote_at, after.trigger_seq, after.version) == (before.last_match, before.last_quote_at, before.trigger_seq, before.version)
    await db.checker(clock).sync_on_startup()
    assert len(await db.outbox()) == 1
    await finish_worker(await start_worker(db, api, clock))
    assert (await db.outbox())[0].status == "sent" and len(api.sends) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("before_send", [True, False], ids=["crash-before-request", "crash-after-request"])
async def test_killed_worker_recovers_unstarted_lease_but_does_not_repeat_uncertain_send(db, api, clock, before_send):
    await db.enqueue(await db.alert(), clock)
    if not before_send:
        api.modes.append("hold_ok")
    process = await start_worker(db, api, clock, pause_before_start=before_send)
    try:
        await asyncio.wait_for((api.before_start if before_send else api.arrived).wait(), timeout=15)
        row, = await db.outbox()
        assert row.status == "sending"
        assert (row.attempt_started_at is None) is before_send
    finally:
        if process.returncode is None:
            process.kill()
        await process.communicate()
        api.release.set()
        api.before_release.set()
    clock.advance(LEASE_FOR.total_seconds()+1)
    await finish_worker(await start_worker(db, api, clock))
    row, = await db.outbox()
    assert row.status == ("sent" if before_send else "unknown")
    assert len(api.sends) == 1
    clock.advance(3600)
    await finish_worker(await start_worker(db, api, clock))
    assert len(api.sends) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,expected", [
    ("ok", "sent"), ("rate_limit", "retry"), ("forbidden", "failed"),
    ("bad_request", "failed"), ("server_error", "unknown"),
    ("disconnect", "unknown"), ("invalid", "unknown"),
])
async def test_real_http_telegram_results_follow_delivery_policy(db, api, clock, mode, expected):
    await db.enqueue(await db.alert(), clock)
    api.modes.append(mode)
    await db.delivery(api.bot, clock).step()
    row, = await db.outbox()
    assert row.status == expected and row.attempts == 1
    assert row.first_attempt_at is not None
    assert (row.telegram_message_id is not None) is (expected == "sent")
    await db.delivery(api.bot, clock).step()
    assert len(api.sends) == 1  # Retry is not due yet; terminal states are not replayed.
    clock.advance(3600)
    await db.delivery(api.bot, clock).step()
    assert len(api.sends) == (2 if expected == "retry" else 1)


@pytest.mark.asyncio
async def test_connection_refused_before_sending_is_retryable(db, api, clock):
    await db.enqueue(await db.alert(), clock)
    with socket.socket() as unavailable:
        unavailable.bind(("127.0.0.1", 0))
        port = unavailable.getsockname()[1]
    server = TelegramAPIServer.from_base(f"http://127.0.0.1:{port}/")
    async with Bot("123456:TEST", session=AiohttpSession(api=server, timeout=1)) as bot:
        await db.delivery(bot, clock).step()
    row, = await db.outbox()
    assert row.status == "retry" and row.last_error_code == "TelegramConnectFailed"
    assert api.sends == []
    clock.advance(6)
    await db.delivery(api.bot, clock).step()
    assert (await db.outbox())[0].status == "sent" and len(api.sends) == 1


@pytest.mark.asyncio
async def test_retry_limit_stops_repeated_known_failures(db, api, clock):
    await db.enqueue(await db.alert(), clock)
    api.modes.extend(["rate_limit"] * 5)
    for _ in range(5):
        await db.delivery(api.bot, clock).step()
        clock.advance(3)
    row, = await db.outbox()
    assert row.status == "failed" and row.attempts == 5
    await db.delivery(api.bot, clock).step()
    assert len(api.sends) == 5


@pytest.mark.asyncio
async def test_timeout_after_request_is_unknown_and_never_automatically_retried(db, api, clock, monkeypatch):
    import outbox_delivery
    monkeypatch.setattr(outbox_delivery, "SEND_TIMEOUT", 0.1)
    await db.enqueue(await db.alert(), clock)
    api.modes.append("hold_ok")
    try:
        await db.delivery(api.bot, clock).step()
        assert (await db.outbox())[0].status == "unknown"
        clock.advance(3600)
        await db.delivery(api.bot, clock).step()
        assert len(api.sends) == 1
    finally:
        api.release.set()


@pytest.mark.asyncio
async def test_disabling_during_failed_request_cancels_retry(db, api, clock):
    alert = await db.alert()
    await db.enqueue(alert, clock)
    api.modes.append("hold_rate_limit")
    task = asyncio.create_task(db.delivery(api.bot, clock).step())
    try:
        await asyncio.wait_for(api.arrived.wait(), timeout=5)
        await db.service().set_active(db.users[111], alert.id, False)
    finally:
        api.release.set()
        await task
    assert (await db.outbox())[0].status == "cancelled"
    clock.advance(3600)
    await db.delivery(api.bot, clock).step()
    assert len(api.sends) == 1


@pytest.mark.asyncio
async def test_corrupt_payload_is_failed_without_blocking_a_valid_event(db, api, clock):
    alert = await db.alert()
    broken = await db.enqueue(alert, clock)
    await db.enqueue(alert, clock, seq=2)
    async with db.sessions.begin() as session:
        await session.execute(update(NotificationOutboxModel).where(NotificationOutboxModel.id == broken.id).values(payload={"kind": "wrong"}))
    await db.delivery(api.bot, clock).step()
    assert {row.status for row in await db.outbox()} == {"sent", "failed"}
    assert len(api.sends) == 1


@pytest.mark.asyncio
async def test_expired_lease_holder_cannot_start_or_finish_the_new_owner_attempt(db, clock):
    row = await db.enqueue(await db.alert(), clock)
    old_until = clock.now()+LEASE_FOR
    async with db.open_uow() as uow:
        assert await uow.outbox.lease(row.id, now=clock.now(), until=old_until, expected_attempts=0)
        await uow.commit()
    clock.advance(31)
    new_until = clock.now()+LEASE_FOR
    async with db.open_uow() as uow:
        await uow.outbox.expire_leases(clock.now())
        assert await uow.outbox.lease(row.id, now=clock.now(), until=new_until, expected_attempts=0)
        await uow.commit()
    async with db.open_uow() as uow:
        assert not await uow.outbox.mark_attempt_started(row.id, attempt=1, lease_until=old_until, started_at=clock.now())
        assert await uow.outbox.finish_delivery(row.id, attempt=1, lease_until=old_until, status="sent", finished_at=clock.now(), attempted_at=clock.now(), message_id=1) is None
    current, = await db.outbox()
    assert current.status == "sending" and current.lease_until == new_until


@pytest.mark.asyncio
async def test_first_attempt_latency_is_measured_from_detection(db, api, request, caplog):
    clock = UtcClock()
    await db.alert()
    await db.quote(clock, "99")
    await db.checker(clock).step()
    async def wait_sent(sequence):
        async with asyncio.timeout(10):
            while True:
                rows = await db.outbox()
                if len(rows) == sequence and all(row.status == "sent" for row in rows):
                    return
                await asyncio.sleep(0.01)

    # Use the same one-second delivery schedule as bot.main, not manual delivery ticks.
    with caplog.at_level(logging.INFO):
        task = asyncio.create_task(db.delivery(api.bot, clock, scheduler=IntervalScheduler(1.0)).run_forever())
        try:
            for sequence in range(1, 6):
                await db.quote(clock, "100")
                await db.checker(clock).step()
                await wait_sent(sequence)
                await db.quote(clock, "99")
                await db.checker(clock).step()
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
    rows = sorted(await db.outbox(), key=lambda row: row.trigger_seq)
    assert len(rows) == len(api.sends) == 5
    persisted, observed = [], []
    for row, call in zip(rows, api.sends):
        detected = datetime.fromisoformat(row.payload["detected_at"])
        persisted.append((row.first_attempt_at-detected).total_seconds())
        observed.append((call["received_at"]-detected).total_seconds())
        assert row.status == "sent" and 0 <= persisted[-1] <= observed[-1] <= 60
    records = [r for r in caplog.records if getattr(r, "operation", None) == "outbox.first_attempt"]
    assert len(records) == 5 and all(r.code == "OK" and 0 <= r.age_seconds <= 60 for r in records)
    request.node.user_properties.extend([("persisted_first_attempt_seconds", json.dumps(persisted)), ("observed_http_attempt_seconds", json.dumps(observed))])


@pytest.mark.asyncio
@pytest.mark.parametrize("delay,code", [(60, "OK"), (61, "DeadlineExceeded")])
async def test_deadline_boundary_is_visible_in_operations_log(db, api, clock, caplog, delay, code):
    await db.enqueue(await db.alert(), clock)
    clock.advance(delay)
    with caplog.at_level(logging.INFO):
        await db.delivery(api.bot, clock).step()
    record = next(r for r in caplog.records if getattr(r, "operation", None) == "outbox.first_attempt")
    assert record.age_seconds == delay and record.code == code


@pytest.mark.asyncio
async def test_private_input_and_error_details_are_absent_from_structured_logs(db, api, clock, caplog):
    async def probe():
        return None
    async def queue():
        return {}, 0.0
    dialog = Dialog(db, api, Monitoring(probe, queue))
    secrets = ("QA03_PRIVATE_DIALOG", "QA03_API_SECRET", "QA03_PASSWORD")
    with caplog.at_level(logging.INFO):
        await dialog.send("/start")
        await dialog.send(secrets[0])
        await db.enqueue(await db.alert(), clock)
        api.error_description = " ".join(secrets)
        api.modes.append("bad_request")
        await db.delivery(api.bot, clock).step()
    records = [r for r in caplog.records if r.name == "kurs_mayak.ops" or getattr(r, "operation", "").startswith("outbox.")]
    assert records
    encoded = "\n".join(SafeJsonFormatter().format(r) for r in records)
    assert "correlation_id" in encoded and "outbox.failed" in encoded
    assert all(secret not in encoded and secret not in caplog.text for secret in secrets)
    assert (await db.outbox())[0].last_error_code == "TelegramBadRequest"


@pytest.mark.asyncio
async def test_postgres_health_reports_degradation_and_recovers(db):
    from aiohttp.test_utils import TestClient, TestServer
    async def probe():
        async with db.engine.connect() as connection:
            await connection.execute(select(1))
    async def queue():
        return {}, 0.0
    monitoring = Monitoring(probe, queue)
    async with TestClient(TestServer(monitoring.web_app())) as client:
        assert (await client.get("/health/ready")).status == 200
        await db.engine.dispose()
        await asyncio.to_thread(db.cluster.ctl, "-w", "-m", "immediate", "stop")
        try:
            assert (await client.get("/health/live")).status == 200
            assert (await client.get("/health/ready")).status == 503
        finally:
            await asyncio.to_thread(db.cluster.start)
        assert (await client.get("/health/ready")).status == 200
