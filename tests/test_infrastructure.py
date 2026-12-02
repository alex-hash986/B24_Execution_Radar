"""Integration and failure-path checks without network or paid models."""

import asyncio
import hashlib
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
import pytest

from adapters.bitrix_client import (
    BitrixAdapter,
    BitrixClient,
    Document,
    PortalError,
    RateLimiter,
    RiskWrite,
)
from adapters.emulator import ARBITER_AUTHOR_ID, ORIGIN, Emulator
from core.contracts import (
    CycleContext,
    EvidenceQuote,
    EvidenceQuoteGuard,
    audit_session,
)
from core.llm_gateway import LLMGateway, ModelContext, Pricing, Usage
from infra.db import Conflict, Database, LeaseLost

NOW = ORIGIN + timedelta(days=12)
RANKS = {(1, "1"): 0, (1, "2"): 1}


@pytest.fixture
def db(tmp_path: Path) -> Database:
    """Initialize an isolated emulator database."""
    database = Database(tmp_path, "emulator", "tenant", "portal")
    database.initialize()
    return database


def test_sqlite_schema_and_mode_separation(db: Database, tmp_path: Path) -> None:
    cloud = Database(tmp_path, "cloud", "tenant", "portal")
    cloud.initialize()
    assert cloud.path != db.path and cloud.path.exists()
    with closing(db.connect()) as conn:
        for pragma, value in (
            ("journal_mode", "wal"),
            ("foreign_keys", 1),
            ("busy_timeout", 5000),
            ("integrity_check", "ok"),
        ):
            assert conn.execute(f"PRAGMA {pragma}").fetchone()[0] == value
        tables = [
            row
            for row in conn.execute("PRAGMA table_list")
            if row[0] == "main" and not row[1].startswith("sqlite_")
        ]
        assert len(tables) == 6
        assert all(row["strict"] for row in tables)
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO portal_writes VALUES ('t','p','k','risk',?,'bad')",
                ("a" * 64,),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO sync_watermarks VALUES ('t','p','s','x','z',1,'x','z')"
            )
        conn.execute("DROP TABLE portal_writes")
        conn.execute("PRAGMA user_version=1")
    db.initialize()
    with closing(db.connect()) as conn:
        assert conn.execute("SELECT count(*) FROM portal_writes").fetchone()[0] == 0


def test_cycle_claim_race_and_fenced_completion(db: Database) -> None:
    context = CycleContext(
        tenant_id="tenant",
        portal_id="portal",
        idempotency_key="key",
        context_sha256="a" * 64,
        as_of=NOW,
    )
    ttl = timedelta(seconds=2)
    with ThreadPoolExecutor(max_workers=2) as executor:
        a, b = executor.map(lambda _: db.claim(context, NOW, ttl), range(2))
    claimed, pending = sorted((a, b), key=lambda item: item.state)
    assert claimed.state == "claimed" and pending.state == "running"
    assert pending.retry_after == ttl
    with pytest.raises(Conflict):
        db.claim(context.model_copy(update={"context_sha256": "b" * 64}), NOW, ttl)
    renewed = db.claim(context, NOW + ttl, ttl)
    assert renewed.token != claimed.token and renewed.cycle_id == claimed.cycle_id
    with pytest.raises(LeaseLost):
        db.finish(claimed, NOW + ttl)
    db.finish(renewed, NOW + ttl, response={"risk": 10})
    assert db.claim(context, NOW + ttl, ttl).response_json == '{"risk":10}'


class Interrupted(Emulator):
    """Abort after a successfully served stage history page."""

    async def call(self, method: str, payload: Document) -> Document:
        if method == "crm.stagehistory.list" and payload.get("start") != 0:
            raise PortalError("synthetic_break")
        return await super().call(method, payload)


def test_import_rollback_and_incremental_capture(db: Database) -> None:
    async def run() -> None:
        adapter = BitrixAdapter(Emulator(page_size=1), db)
        initial = await adapter.sync_deal(1, RANKS, NOW - timedelta(days=2))
        assert len(initial.transitions) == 1
        before = db.watermark("stagehistory", "1")
        with pytest.raises(PortalError, match="synthetic_break"):
            await BitrixAdapter(Interrupted(page_size=1), db).sync_deal(1, RANKS, NOW)
        assert db.watermark("stagehistory", "1") == before
        assert db.watermark("timeline", "1") is None
        loaded = await adapter.sync_deal(1, RANKS, NOW, overlap=timedelta(0))
        assert len(loaded.full_history) == 3
        assert db.watermark("timeline", "1") is not None
        repeated = await adapter.sync_deal(1, RANKS, NOW, overlap=timedelta(0))
        assert [item.history_id for item in repeated.transitions] == [3]
        assert not any(item.arbiter_excluded for item in loaded.full_history)

    asyncio.run(run())


def test_arbiter_requires_trusted_unique_match(db: Database) -> None:
    async def run() -> None:
        adapter = BitrixAdapter(Emulator(scenario="arbiter", page_size=1), db)
        untrusted = await adapter.sync_deal(1, RANKS, NOW, arbiter_author_id=123)
        assert not any(row.arbiter_excluded for row in untrusted.full_history)
        trusted = await adapter.sync_deal(
            1, RANKS, NOW, arbiter_author_id=ARBITER_AUTHOR_ID
        )
        assert [
            row.history_id for row in trusted.full_history if row.arbiter_excluded
        ] == [2, 3]
        assert trusted.history_complete
        ambiguous = await adapter.sync_deal(
            1,
            RANKS,
            NOW,
            arbiter_author_id=ARBITER_AUTHOR_ID,
            correlation_window=timedelta(seconds=1),
        )
        assert not ambiguous.history_complete
        assert ambiguous.history_snapshot_id is None
        with closing(db.connect()) as conn:
            payloads = [
                row[0]
                for row in conn.execute("SELECT payload_json FROM portal_snapshots")
            ]
        assert not any("synthetic-rollback" in payload for payload in payloads)

    asyncio.run(run())


def test_emulator_quiet_drop_and_write_idempotency(db: Database) -> None:
    async def run() -> None:
        transport = Emulator(scenario="quiet_drop")
        adapter = BitrixAdapter(transport, db)
        history = await adapter.read_openlines(2, 1)
        assert len(history.messages) == 9
        assert (await adapter.read_openlines(1, 1)).verdict == "insufficient_evidence"
        assert (await adapter.read_openlines(2, 2)).verdict == "insufficient_evidence"
        resolved = ORIGIN + timedelta(minutes=10)
        calendar = await adapter.calendar(ORIGIN, resolved, ZoneInfo("UTC"))
        data, source = history.e2_input(
            ORIGIN, resolved, resolved, frozenset({11}), frozenset({22}), calendar
        )
        proof = EvidenceQuoteGuard(
            session_id=102,
            evidence=EvidenceQuote(source_id=9, quote="Synthetic customer request"),
        )
        outcome = audit_session(data, proof, source)
        assert outcome.net_first_response_sec == 120
        assert outcome.verdict == "quiet_drop"
        friday = datetime(2026, 1, 9, 10, tzinfo=UTC)
        monday = friday + timedelta(days=3)
        label, days = await adapter.calendar(
            friday,
            monday,
            ZoneInfo("Asia/Novosibirsk"),
            verified_days={date(2026, 1, 9): ()},
        )
        assert label == "fallback"
        assert [interval.start.weekday() for interval in days] == [0]
        request = RiskWrite(
            deal_id=1,
            score=Decimal("99.10"),
            level="CRITICAL",
            bounces=4,
            responsible_id=22,
        )
        await adapter.write_risk(request, "demo")
        assert not transport.deal_fields and not transport.tasks
        request = request.model_copy(update={"dry_run": False})
        await adapter.write_risk(request, "demo")
        await adapter.write_risk(request, "demo")
        assert transport.deal_fields[1] == {
            "UF_CRM_RISK_SCORE": "99.10",
            "UF_CRM_RISK_LEVEL": "CRITICAL",
            "UF_CRM_STAGE_BOUNCES": 4,
        }
        assert len(transport.tasks) == 1
        with pytest.raises(Conflict):
            await adapter.write_risk(request.model_copy(update={"bounces": 5}), "demo")

    asyncio.run(run())


class FakeClock:
    """Advance monotonic time without real sleeps."""

    now = 0.0

    def clock(self) -> float:
        return self.now

    async def sleep(self, delay: float) -> None:
        self.now += delay


def test_httpx_retries_rate_and_access_error(db: Database) -> None:
    clock = FakeClock()
    starts: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        starts.append(clock.clock())
        assert request.url.scheme == "https"
        if len(starts) == 1:
            return httpx.Response(429, headers={"Retry-After": "2"})
        if len(starts) == 2:
            return httpx.Response(503)
        if len(starts) == 3:
            raise httpx.ReadTimeout("unavailable")
        if len(starts) == 4:
            return httpx.Response(200, json={"result": {}})
        return httpx.Response(400, json={"error": "ACCESS_ERROR"})

    async def run() -> None:
        limiter = RateLimiter(clock.clock, clock.sleep)
        async with BitrixClient(
            "https://test.invalid/rest/1/secret",
            transport=httpx.MockTransport(handler),
            limiter=limiter,
            max_attempts=4,
        ) as client:
            await client.call("timeman.settings", {})
            history = await BitrixAdapter(client, db).read_openlines(2, 1)
            assert history.status == "no_access"
            assert history.verdict == "insufficient_evidence"
            with pytest.raises(PortalError, match="method_not_allowed"):
                await client.call("crm.deal.delete", {})

    asyncio.run(run())
    assert starts == [0.0, 2.0, 3.0, 5.0, 5.5]


class FakeProvider:
    """Return an invalid answer with known usage."""

    name = "fake"
    keys: list[str]

    def __init__(self) -> None:
        self.keys = []

    def input_token_bound(self, model: str, prompt: str, context: ModelContext) -> int:
        return 10

    async def generate(
        self,
        model: str,
        prompt: str,
        context: ModelContext,
        *,
        max_input_tokens: int,
        max_output_tokens: int,
        idempotency_key: str,
    ) -> Usage:
        self.keys.append(idempotency_key)
        assert model == "smart-model"
        assert max_input_tokens == 10 and max_output_tokens == 2
        return Usage(result={"probability": "bad"}, tokens_in=5, tokens_out=2)


def test_gateway_attempts_budget_and_fallback() -> None:
    async def run() -> None:
        provider = FakeProvider()
        gateway = LLMGateway(
            routing_key=b"test",
            smart_percent=100,
            max_output_tokens=2,
            provider=provider,
            environment={
                "SMART_LLM_MODEL": "smart-model",
                "MAX_CYCLE_COST_RUB": "0.000012",
            },
            pricing={"smart-model": Pricing("r1", Decimal(1), Decimal(1))},
        )
        ctx = ModelContext(closed=8, won=3, risk=Decimal("0.25"))
        budget = gateway.new_budget()
        inputs = {
            "subject_key": "opaque",
            "cycle_key": "cycle",
            "template": "prompt",
            "prompt_version": "1",
        }
        first = await gateway.evaluate(ctx, stage="E1", budget=budget, **inputs)
        second = await gateway.evaluate(ctx, stage="E2", budget=budget, **inputs)
        assert first.tier == gateway.route("opaque") == "smart"
        assert first.manifest.sha256 == hashlib.sha256(b"prompt").hexdigest()
        assert first.result == second.result
        assert first.result.probability == Decimal("0.3")
        assert [x.cost_rub_e8 for x in first.attempts] == [700, 0]
        assert first.attempts[-1].fallback_reason == "invalid_result"
        assert second.attempts[-1].fallback_reason == "budget"
        assert len(provider.keys) == 1

    asyncio.run(run())
