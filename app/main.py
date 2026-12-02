"""Local FastAPI entry point for cycle runs, reports and the ROP dashboard."""

import asyncio
import math
import os
import sqlite3
from contextlib import closing
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.trustedhost import TrustedHostMiddleware

from adapters.bitrix_client import BitrixAdapter, BitrixClient, PortalError
from adapters.emulator import ARBITER_AUTHOR_ID, ORIGIN, Emulator
from core.contracts import ForecastPeriod, HistoricalStageConversion
from core.llm_gateway import LLMGateway
from core.orchestrator import (
    POLICY_VERSION,
    CyclePlan,
    CycleResult,
    Deal,
    Orchestrator,
    Session,
    StageRank,
)
from infra.db import Claim, Conflict, Database, LeaseLost, Mode
from reports.excel_builder import EXCEL_FILENAME, build_excel

PROJECT = Path(__file__).resolve().parents[1]
Section = Literal["summary", "risk", "sla"]


def emulator_plan() -> CyclePlan:
    """Supply a reproducible fixture plan with verified synthetic inputs."""
    day = (ORIGIN + timedelta(days=21)).date()
    return CyclePlan(
        as_of=ORIGIN + timedelta(days=21),
        timezone="UTC",
        ranks=(
            StageRank(category_id=1, stage_id="1", rank=0),
            StageRank(category_id=1, stage_id="2", rank=1),
        ),
        deals=(
            Deal(
                deal_id=1,
                responsible_id=22,
                amount_rub=Decimal(280000),
                revenue_date=day,
                receipt_date=day + timedelta(days=5),
                session=Session(
                    dialog_id=2,
                    opened_at=ORIGIN,
                    resolved_at=ORIGIN + timedelta(minutes=10),
                    customers=(11,),
                    operators=(22,),
                ),
            ),
        ),
        cohorts=(
            HistoricalStageConversion(
                category_id=1, stage_rank=0, observed_closed=10, won=7
            ),
        ),
        period=ForecastPeriod(
            start_date=day,
            end_date=day + timedelta(days=30),
            opening_cash_rub=Decimal(20000),
            outflows_rub=Decimal(150000),
        ),
        arbiter_author_id=ARBITER_AUTHOR_ID,
    )


def create_app(
    root: Path = Path("D:/B24Radar"),
    *,
    gateway: LLMGateway | None = None,
) -> FastAPI:
    """Bind the API to local per-mode databases and trusted cloud configuration."""
    app = FastAPI(title="B24 Execution Radar", version=POLICY_VERSION)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1"])
    app.mount(
        "/static", StaticFiles(directory=PROJECT / "app" / "static"), name="static"
    )
    templates = Jinja2Templates(directory=PROJECT / "templates")
    webhook = os.getenv("B24_RADAR_WEBHOOK_URL")
    plan_path = os.getenv("B24_RADAR_CLOUD_PLAN")
    tenant = os.getenv("B24_RADAR_TENANT_ID")
    portal = os.getenv("B24_RADAR_PORTAL_ID")
    databases: dict[Mode, Database] = {
        "emulator": Database(root, "emulator", "local", "emulator"),
    }
    cloud_plan = None
    if webhook and plan_path and tenant and portal:
        cloud_plan = CyclePlan.model_validate_json(Path(plan_path).read_bytes())
        databases["cloud"] = Database(root, "cloud", tenant, portal)
    emulator = Emulator(scenario="quiet_drop")
    model_gateway = gateway or LLMGateway(routing_key=os.urandom(32), pricing={})

    def read(mode: Mode, cycle: str | None = None) -> CycleResult | None:
        database = databases.get(mode)
        if database is None:
            return None
        database.initialize()
        payload = database.response(cycle)
        return CycleResult.model_validate_json(payload) if payload else None

    @app.get("/health")
    def health() -> JSONResponse:
        """Inspect WAL and schema state for every configured mode."""
        states = {}
        for mode, database in databases.items():
            try:
                database.initialize()
                with closing(database.connect()) as db:
                    states[mode] = {
                        "journal_mode": db.execute("PRAGMA journal_mode").fetchone()[0],
                        "schema_version": db.execute("PRAGMA user_version").fetchone()[
                            0
                        ],
                    }
            except (sqlite3.Error, RuntimeError):
                states[mode] = {"status": "unavailable"}
        failed = any("status" in state for state in states.values())
        return JSONResponse(
            {
                "status": "degraded" if failed else "ok",
                "available_modes": list(databases),
                "sqlite": states,
            },
            status_code=503 if failed else 200,
        )

    @app.post("/api/v1/radar/run")
    async def run(
        idempotency_key: Annotated[
            str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
        ],
        mode: Mode = "emulator",
        dry_run: Literal["true", "false"] = "true",
    ) -> JSONResponse:
        """Run the configured plan or replay the response for the same key."""
        if not idempotency_key.strip():
            raise HTTPException(422, "Invalid Idempotency-Key")
        if mode not in databases:
            raise HTTPException(503, "Mode is not configured")

        async def evaluate(adapter: BitrixAdapter, plan: CyclePlan) -> JSONResponse:
            runner = Orchestrator(adapter, mode, plan, model_gateway)
            result = await runner.run(idempotency_key, dry_run=dry_run == "true")
            if isinstance(result, Claim):
                assert result.retry_after is not None
                return JSONResponse(
                    {"state": "running", "cycle_id": result.cycle_id},
                    status_code=202,
                    headers={
                        "Retry-After": str(
                            max(1, math.ceil(result.retry_after.total_seconds()))
                        )
                    },
                )
            return JSONResponse(
                {
                    **result.model_dump(mode="json"),
                    "portal_writes": runner.write_status(result),
                }
            )

        database = databases[mode]
        try:
            async with asyncio.timeout(840):
                if mode == "emulator":
                    return await evaluate(
                        BitrixAdapter(emulator, database), emulator_plan()
                    )
                assert webhook is not None and cloud_plan is not None
                async with BitrixClient(webhook) as client:
                    return await evaluate(BitrixAdapter(client, database), cloud_plan)
        except (Conflict, LeaseLost) as exc:
            raise HTTPException(409, str(exc)) from None
        except (PortalError, TimeoutError):
            raise HTTPException(502, "Upstream operation failed") from None

    @app.get("/api/v1/reports/excel/{cycle_id}")
    def excel(cycle_id: str, mode: Mode | None = None) -> Response:
        """Download a report for a completed cycle within the configured scope."""
        result = (
            read(mode, cycle_id)
            if mode is not None
            else next(
                (
                    found
                    for candidate in databases
                    if (found := read(candidate, cycle_id))
                ),
                None,
            )
        )
        if result is None:
            raise HTTPException(404, "Cycle not found")
        return Response(
            build_excel(result),
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f'attachment; filename="{EXCEL_FILENAME}"'},
        )

    @app.get("/dashboard", response_class=HTMLResponse)
    def dashboard(request: Request, mode: Mode = "emulator") -> Response:
        """Render the dashboard with the latest completed result."""
        return templates.TemplateResponse(
            request,
            "dashboard.html",
            {
                "result": read(mode),
                "modes": list(databases),
                "mode": mode,
                "section": "summary",
            },
        )

    @app.get("/dashboard/fragments/{section}", response_class=HTMLResponse)
    def fragment(
        request: Request, section: Section, mode: Mode = "emulator"
    ) -> Response:
        """Render one HTMX dashboard view."""
        return templates.TemplateResponse(
            request,
            "panel.html",
            {
                "result": read(mode),
                "mode": mode,
                "section": section,
            },
        )

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=8061)
