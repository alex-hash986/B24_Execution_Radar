"""Regression checks for interrupted writes and uncertain model charges."""

import asyncio
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from adapters.bitrix_client import (
    BitrixAdapter,
    BitrixClient,
    Document,
    PortalError,
    RiskWrite,
)
from adapters.emulator import ORIGIN, Emulator
from core.llm_gateway import LLMGateway, ModelContext, Pricing, ProviderError, Usage
from infra.db import Conflict, Database


class LostTaskReply(Emulator):
    """Commit a task before simulating the loss of the response."""

    async def call(self, method: str, payload: Document) -> Document:
        reply = await super().call(method, payload)
        if method == "tasks.task.add":
            raise PortalError("timeout")
        return reply


def test_uncertain_task_write_is_never_replayed(tmp_path: Path) -> None:
    async def run() -> None:
        transport = LostTaskReply()
        db = Database(tmp_path, "emulator", "tenant", "portal")
        db.initialize()
        request = RiskWrite(
            deal_id=1,
            score=Decimal(100),
            level="CRITICAL",
            bounces=3,
            responsible_id=22,
            dry_run=False,
        )
        with pytest.raises(PortalError, match="timeout"):
            await BitrixAdapter(transport, db).write_risk(request, "retry")
        reopened = Database(tmp_path, "emulator", "tenant", "portal")
        with pytest.raises(Conflict, match="outcome pending"):
            await BitrixAdapter(transport, reopened).write_risk(request, "retry")
        assert len(transport.tasks) == 1

    asyncio.run(run())


def test_shared_limiter_stops_after_429_without_retry_after() -> None:
    async def run() -> None:
        count = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal count
            count += 1
            return httpx.Response(429)

        transport = httpx.MockTransport(handler)
        # The two webhook paths represent distinct credentials on one portal.
        async with (
            BitrixClient(
                "https://cooldown.invalid/rest/1/a", transport=transport
            ) as first,
            BitrixClient(
                "https://cooldown.invalid/rest/2/b", transport=transport
            ) as second,
        ):
            for client in (first, second):
                with pytest.raises(PortalError, match="portal_rate_limited"):
                    await client.call("timeman.settings", {})
        assert count == 1

    asyncio.run(run())


def test_calendar_uses_dated_evidence_and_reads_timeman(tmp_path: Path) -> None:
    async def run() -> None:
        from zoneinfo import ZoneInfo

        from core.contracts import WorkInterval

        db = Database(tmp_path, "emulator", "tenant", "portal")
        adapter = BitrixAdapter(Emulator(), db)
        assert "UF_TM_MAX_START" in await adapter.read_timeman_settings()
        end = ORIGIN + timedelta(hours=7)
        interval = WorkInterval(start=ORIGIN, end=end)
        source, periods = await adapter.calendar(
            ORIGIN, end, ZoneInfo("UTC"), verified_days={ORIGIN.date(): (interval,)}
        )
        assert source == "timeman"
        assert periods == (interval,)

    asyncio.run(run())


class UncertainProvider:
    """Simulate loss of billing data from a vendor call."""

    name = "fake"

    def input_token_bound(self, model: str, prompt: str, context: ModelContext) -> int:
        return 1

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
        raise ProviderError("timeout")


def test_unknown_cost_blocks_further_attempts() -> None:
    async def run() -> None:
        gateway = LLMGateway(
            routing_key=b"test",
            pricing={"fast": Pricing("r1", Decimal(1), Decimal(2))},
            provider=UncertainProvider(),
            smart_percent=0,
            max_output_tokens=1,
            environment={"FAST_LLM_MODEL": "fast", "MAX_CYCLE_COST_RUB": "1"},
        )
        context = ModelContext(closed=0, won=0, risk=Decimal(0))
        budget = gateway.new_budget()
        inputs = {
            "subject_key": "subject",
            "cycle_key": "cycle",
            "template": "template",
            "prompt_version": "1",
        }
        failure = await gateway.evaluate(context, stage="E1", budget=budget, **inputs)
        limited = await gateway.evaluate(context, stage="E2", budget=budget, **inputs)
        assert failure.attempts[0].cost_rub_e8 is None
        assert failure.attempts[1].fallback_reason == "provider"
        assert (
            len(limited.attempts) == 1
            and limited.attempts[0].fallback_reason == "budget"
        )

    asyncio.run(run())
