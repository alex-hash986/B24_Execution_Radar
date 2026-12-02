"""End-to-end tests of local cycles, safe write-back and API exports."""

import asyncio
import sqlite3
from contextlib import closing
from decimal import Decimal
from io import BytesIO
from pathlib import Path

import httpx
import pytest
from openpyxl import load_workbook

from adapters.bitrix_client import BitrixAdapter, Document, NoAccess, PortalError
from adapters.emulator import Emulator
from app.main import create_app, emulator_plan
from core.llm_gateway import LLMGateway
from core.orchestrator import CycleResult, Orchestrator
from infra.db import Claim, Conflict, Database
from reports.excel_builder import EXCEL_FILENAME, TITLES, build_excel


def runner(tmp_path: Path, transport: Emulator) -> Orchestrator:
    db = Database(tmp_path, "emulator", "tenant", "portal")
    return Orchestrator(
        BitrixAdapter(transport, db),
        "emulator",
        emulator_plan(),
        LLMGateway(routing_key=b"test", pricing={}, environment={}),
    )


def test_cycle_replay_finops_and_forecast(tmp_path: Path) -> None:
    emulator = Emulator(scenario="quiet_drop", page_size=1)
    radar = runner(tmp_path, emulator)

    async def run() -> None:
        first = await radar.run("same-key")
        assert isinstance(first, CycleResult)
        assert first.dry_run and await radar.run("same-key") == first
        with pytest.raises(Conflict):
            await radar.run("same-key", dry_run=False)
        row = first.deals[0]
        assert row.level == "CRITICAL" and row.bounces == 1 and row.negative_flag
        assert row.verdict == "quiet_drop" and row.quiet_drop_message_id == 9
        assert row.first_response_sec == Decimal(120)
        assert row.resolution_sec == Decimal(600)
        assert first.forecast.expected_revenue_rub > 0
        expected = (
            Decimal(280000)
            * Decimal("0.7")
            * (Decimal(1) - (row.score or Decimal(0)) / 100)
            * Decimal("0.8")
        )
        expected = expected.quantize(Decimal("0.01"))
        assert first.forecast.expected_revenue_rub == expected
        assert first.forecast.cash_gap_rub == Decimal(130000) - expected

    asyncio.run(run())
    assert not emulator.deal_fields and not emulator.tasks
    with closing(radar.db.connect()) as db:
        assert db.execute("SELECT count(*) FROM evaluation_cycles").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM portal_snapshots").fetchone()[0] == 4
        assert db.execute("SELECT count(*) FROM sync_watermarks").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM cycle_audits").fetchone()[0] == 3
        assert db.execute("SELECT count(*) FROM portal_writes").fetchone()[0] == 0
        metric = db.execute(
            "SELECT stage, mode, tokens_in, tokens_out, cost_rub_e8 FROM cycle_telemetry"
        ).fetchall()
        assert [tuple(row) for row in metric] == [("E2", "fallback", 0, 0, 0)]
        assert "Synthetic" not in "\n".join(db.iterdump())


class LostTaskReply(Emulator):
    async def call(self, method: str, payload: Document) -> Document:
        reply = await super().call(method, payload)
        if method == "tasks.task.add":
            raise PortalError("timeout")
        return reply


def test_ambiguous_task_write_survives_replay(tmp_path: Path) -> None:
    emulator = LostTaskReply(scenario="quiet_drop")
    radar = runner(tmp_path, emulator)
    first = asyncio.run(radar.run("write", dry_run=False))
    assert isinstance(first, CycleResult)
    assert radar.write_status(first) == {1: "pending_reconciliation"}
    assert asyncio.run(runner(tmp_path, emulator).run("write", dry_run=False)) == first
    next_cycle = asyncio.run(radar.run("write-new-cycle", dry_run=False))
    assert isinstance(next_cycle, CycleResult) and next_cycle.cycle_id != first.cycle_id
    assert radar.write_status(next_cycle) == {1: "pending_reconciliation"}
    assert len(emulator.tasks) == 1
    assert emulator.deal_fields[1]["UF_CRM_RISK_LEVEL"] == "CRITICAL"
    with closing(radar.db.connect()) as db:
        assert [
            tuple(row)
            for row in db.execute("SELECT step, done FROM portal_writes ORDER BY step")
        ] == [("risk", 1), ("task", 0)]


class NoHistoryAccess(Emulator):
    async def call(self, method: str, payload: Document) -> Document:
        if method == "imopenlines.session.history.get":
            raise NoAccess("no_access")
        return await super().call(method, payload)


def test_excel_preserves_money_percentages_and_evidence_gaps(tmp_path: Path) -> None:
    result = asyncio.run(runner(tmp_path, NoHistoryAccess()).run("excel"))
    assert isinstance(result, CycleResult)
    assert result.forecast.missing_e2_count == 1
    assert result.deals[0].e2_gap == "no_access"
    with BytesIO(build_excel(result)) as data:
        book = load_workbook(data, data_only=True)
        try:
            assert book.sheetnames == list(TITLES)
            assert (
                Decimal(str(book[TITLES[0]]["B8"].value))
                == result.forecast.expected_revenue_rub
            )
            assert "₽" in book[TITLES[0]]["B8"].number_format
            assert len(book[TITLES[1]].conditional_formatting) == 2
            assert book[TITLES[2]]["G2"].value == "no_access"
            assert book[TITLES[3]]["F2"].number_format == "0.00%"
            assert book[TITLES[3]]["F2"].value == 1
        finally:
            book.close()


def test_http_endpoints(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("B24_RADAR_WEBHOOK_URL", raising=False)
    app = create_app(tmp_path)

    async def check() -> None:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1"
        ) as client:
            health = await client.get("/health")
            assert health.status_code == 200
            assert health.json()["sqlite"]["emulator"] == {
                "journal_mode": "wal",
                "schema_version": 2,
            }
            url = "/api/v1/radar/run"
            headers = {"Idempotency-Key": "api"}
            assert (await client.post(url)).status_code == 422
            assert (
                await client.post(url, params={"mode": "unknown"}, headers=headers)
            ).status_code == 422
            assert (
                await client.post(url, params={"mode": "cloud"}, headers=headers)
            ).status_code == 503
            assert "Нет завершённых циклов" in (await client.get("/dashboard")).text
            response = await client.post(url, headers=headers)
            assert response.status_code == 200
            payload = response.json()
            assert payload["dry_run"] is True and payload["portal_writes"] == {}
            assert (await client.post(url, headers=headers)).json() == payload
            assert (
                await client.post(url, headers=headers, params={"dry_run": "false"})
            ).status_code == 409
            for path, expected in (
                ("/dashboard", "hx-target"),
                ("/dashboard/fragments/summary", "Кассовый разрыв"),
                ("/dashboard/fragments/risk", "CRITICAL"),
                ("/dashboard/fragments/sla", "quiet_drop"),
            ):
                page = await client.get(path)
                assert page.status_code == 200 and expected in page.text
            report = "/api/v1/reports/excel"
            assert (await client.get(f"{report}/unknown")).status_code == 404
            excel = await client.get(f"{report}/{payload['cycle_id']}")
            assert excel.status_code == 200 and excel.content.startswith(b"PK")
            assert EXCEL_FILENAME in excel.headers["Content-Disposition"]

    asyncio.run(check())


def test_atomic_completion_rolls_back_snapshots_and_cursors(tmp_path: Path) -> None:
    radar = runner(tmp_path, Emulator(scenario="quiet_drop"))
    radar.db.initialize()
    with closing(radar.db.connect()) as db:
        db.execute(
            "CREATE TRIGGER fail_e2 BEFORE INSERT ON cycle_audits "
            "WHEN NEW.module='E2' BEGIN SELECT RAISE(ABORT, 'test'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="test"):
            asyncio.run(radar.run("atomic"))
        for table in ("portal_snapshots", "sync_watermarks", "cycle_audits"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
        assert (
            db.execute("SELECT state FROM evaluation_cycles").fetchone()[0] == "failed"
        )
        assert radar.db.response() is None
        db.execute("DROP TRIGGER fail_e2")
        result = asyncio.run(radar.run("atomic"))
        assert isinstance(result, CycleResult)
        assert (
            db.execute(
                "SELECT count(*) FROM cycle_audits WHERE snapshot_id IS NOT NULL"
            ).fetchone()[0]
            == 2
        )
        assert [
            row[0]
            for row in db.execute(
                "SELECT attempt FROM cycle_telemetry ORDER BY attempt"
            )
        ] == [1, 2]


def test_active_lease_prevents_a_second_import(tmp_path: Path) -> None:
    async def check() -> None:
        import_started = asyncio.Event()
        release_import = asyncio.Event()

        class BlockingEmulator(Emulator):
            async def call(self, method: str, payload: Document) -> Document:
                if method == "crm.stagehistory.list":
                    import_started.set()
                    await release_import.wait()
                return await super().call(method, payload)

        radar = runner(tmp_path, BlockingEmulator())
        active = asyncio.create_task(radar.run("concurrent"))
        await import_started.wait()
        try:
            pending = await radar.run("concurrent")
            assert isinstance(pending, Claim) and pending.state == "running"
            assert pending.retry_after is not None
        finally:
            release_import.set()
        result = await active
        assert isinstance(result, CycleResult)
        assert result.cycle_id == pending.cycle_id

    asyncio.run(check())
