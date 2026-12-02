"""Scoped execution of the three Radar stages and recoverable write-back."""

from asyncio import CancelledError
from collections.abc import Callable
from contextlib import suppress
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from pydantic import AwareDatetime, Field, model_validator

from adapters.bitrix_client import BitrixAdapter, DealImport, PortalError, RiskWrite
from core.contracts import (
    DTO,
    AntiBlameGuard,
    Count,
    CycleContext,
    E1Outcome,
    E2Outcome,
    E3Outcome,
    EvidenceQuote,
    EvidenceQuoteGuard,
    ForecastDeal,
    ForecastPeriod,
    HistoricalStageConversion,
    Nonnegative,
    PositiveID,
    WorkInterval,
    audit_session,
    forecast,
    score_deal,
)
from core.llm_gateway import Attempt, LLMGateway, ModelContext
from infra.db import (
    Audit,
    Claim,
    ImportBatch,
    LeaseLost,
    Mode,
    PendingWrite,
    Snapshot,
    canonical_json,
    digest,
    utc,
)

POLICY_VERSION = "0.3.0"
E2_PROMPT = (
    "Estimate quiet-drop probability from the normalized evidence signal only. "
    "An unanswered closing message is a candidate. Return probability in [0, 1]."
)
RiskLevel = Literal["LOW", "MEDIUM", "CRITICAL"]
Gap = Literal["no_access", "insufficient_evidence"]


class StageRank(DTO):
    """Portal stage mapping verified by the deployment."""

    category_id: Count
    stage_id: Annotated[str, Field(min_length=1)]
    rank: Count


class Session(DTO):
    """Verified lifecycle and participant roles supplied by the deployment."""

    dialog_id: PositiveID
    opened_at: AwareDatetime
    resolved_at: AwareDatetime | None = None
    customers: tuple[PositiveID, ...]
    operators: tuple[PositiveID, ...]


class Deal(DTO):
    """An active, scoped deal with optional confirmed forecast inputs."""

    deal_id: PositiveID
    responsible_id: PositiveID | None = None
    session: Session | None = None
    amount_rub: Nonnegative | None = None
    revenue_date: date | None = None
    receipt_date: date | None = None


class CyclePlan(DTO):
    """Trusted scoped inputs for a single as-of forecast period."""

    as_of: AwareDatetime
    timezone: str
    ranks: tuple[StageRank, ...]
    deals: tuple[Deal, ...]
    cohorts: tuple[HistoricalStageConversion, ...]
    period: ForecastPeriod
    arbiter_author_id: PositiveID | None = None
    verified_days: dict[date, tuple[WorkInterval, ...]] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_plan(self) -> "CyclePlan":
        """Reject ambiguous mappings and lifecycle data."""
        ZoneInfo(self.timezone)
        keys = (
            [(r.category_id, r.stage_id) for r in self.ranks],
            [d.deal_id for d in self.deals],
            [(c.category_id, c.stage_rank) for c in self.cohorts],
        )
        if any(len(values) != len(set(values)) for values in keys):
            raise ValueError("duplicate plan identity")
        for deal in self.deals:
            session = deal.session
            if session is not None and (
                not session.customers
                or set(session.customers) & set(session.operators)
                or not session.opened_at
                <= (session.resolved_at or self.as_of)
                <= self.as_of
            ):
                raise ValueError("invalid session lifecycle or participants")
        return self


class DealResult(DTO):
    """Report projection with checked verdicts and evidence references."""

    deal_id: PositiveID
    manager_alias: str | None
    score: Decimal | None
    level: RiskLevel | None
    bounces: Count | None
    e1_gap: Gap | None
    e2_gap: Gap | None
    negative_flag: bool
    e1_history_ids: tuple[int, ...]
    timeline_comment_id: int | None
    session_id: int | None
    quiet_drop_message_id: int | None
    verdict: Literal["quiet_drop", "no_finding", "insufficient_evidence"]
    first_response_sec: Decimal | None
    resolution_sec: Decimal | None
    schedule_source: Literal["timeman", "fallback"] | None
    forecast_gap: bool


class CycleResult(DTO):
    """Serializable, export-safe completed cycle."""

    cycle_id: str
    mode: Mode
    dry_run: bool
    as_of: AwareDatetime
    context_sha256: str
    deals: tuple[DealResult, ...]
    period: ForecastPeriod
    forecast: E3Outcome
    forecast_excluded_count: Count
    write_deals: tuple[PositiveID, ...]


class Orchestrator:
    """Execute a plan against exactly one adapter and database."""

    def __init__(
        self,
        adapter: BitrixAdapter,
        mode: Mode,
        plan: CyclePlan,
        gateway: LLMGateway,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.adapter, self.db = adapter, adapter.db
        if self.db.path.name != f"{mode}.sqlite3":
            raise ValueError("adapter mode mismatch")
        self.mode, self.plan, self.gateway, self.clock = mode, plan, gateway, clock

    async def run(self, key: str, dry_run: bool = True) -> CycleResult | Claim:
        """Claim an idempotency key and commit results before external writes."""
        self.db.initialize()
        plan = self.plan
        intent = digest(
            canonical_json(
                {
                    "version": POLICY_VERSION,
                    "scope": self.db.scope,
                    "mode": self.mode,
                    "dry_run": dry_run,
                    "plan": _canonical_plan(plan),
                }
            )
        )
        context = CycleContext(
            tenant_id=self.db.scope[0],
            portal_id=self.db.scope[1],
            idempotency_key=key,
            context_sha256=intent,
            as_of=plan.as_of,
        )
        claim = self.db.claim(context, self.clock(), timedelta(minutes=15))
        if claim.state == "running":
            return claim
        if claim.response_json is not None:
            result = CycleResult.model_validate_json(claim.response_json)
            await self.write_back(result)
            return result
        telemetry: list[Attempt] = []
        try:
            result = await self._evaluate(claim, context, dry_run, telemetry)
        except (Exception, CancelledError):
            with suppress(LeaseLost):
                self.db.finish(
                    claim,
                    self.clock(),
                    failed=True,
                    telemetry=[item.model_dump(mode="json") for item in telemetry],
                )
            raise
        await self.write_back(result)
        return result

    async def _evaluate(
        self,
        claim: Claim,
        context: CycleContext,
        dry_run: bool,
        telemetry: list[Attempt],
    ) -> CycleResult:
        plan = self.plan
        deals = sorted(plan.deals, key=lambda deal: deal.deal_id)
        ranks = {(r.category_id, r.stage_id): r.rank for r in plan.ranks}
        e1: dict[int, E1Outcome] = {}
        imports: list[tuple[str, ImportBatch]] = []
        snapshots: list[Snapshot] = []
        stages: dict[int, tuple[int, int]] = {}
        crm_links: dict[int, str] = {}
        for deal in deals:
            loaded = await self.adapter.sync_deal(
                deal.deal_id,
                ranks,
                plan.as_of,
                arbiter_author_id=plan.arbiter_author_id,
                defer_commit=True,
            )
            imports.append((str(deal.deal_id), loaded.staged_imports))
            if loaded.staged_imports:
                crm_links[deal.deal_id] = loaded.staged_imports[0][3].snapshot_id
            else:
                capture = Snapshot(
                    "crm",
                    {
                        "deal_id": deal.deal_id,
                        "transitions": [
                            row.model_dump(mode="json") for row in loaded.full_history
                        ],
                        "comment_ids": sorted(loaded.timeline),
                    },
                    loaded.history_complete,
                )
                snapshots.append(capture)
                crm_links[deal.deal_id] = capture.snapshot_id
            outcome = _score(deal.deal_id, loaded, plan.as_of)
            if outcome is not None:
                e1[deal.deal_id] = outcome
                latest = max(
                    (row for row in loaded.full_history if not row.arbiter_excluded),
                    key=lambda row: (row.at, row.history_id),
                )
                stages[deal.deal_id] = (latest.category_id, latest.stage_rank)

        e2, gaps, line_links = await self._audit(deals, claim, telemetry, snapshots)
        cohort = {(c.category_id, c.stage_rank): c for c in plan.cohorts}
        observed: list[ForecastDeal] = []
        results: list[DealResult] = []
        eligible: list[int] = []
        aliases = {
            manager: f"M{index}"
            for index, manager in enumerate(
                sorted(
                    {
                        deal.responsible_id
                        for deal in deals
                        if deal.responsible_id is not None
                    }
                ),
                1,
            )
        }
        for deal in deals:
            first = e1.get(deal.deal_id)
            second = e2.get(deal.deal_id)
            stage = stages.get(deal.deal_id)
            conversion = cohort.get(stage) if stage is not None else None
            forecast_gap = (
                first is None
                or conversion is None
                or deal.amount_rub is None
                or deal.revenue_date is None
                or deal.receipt_date is None
            )
            if (
                first is not None
                and conversion is not None
                and deal.amount_rub is not None
                and deal.revenue_date is not None
                and deal.receipt_date is not None
            ):
                observed.append(
                    ForecastDeal(
                        deal_id=deal.deal_id,
                        amount_rub=deal.amount_rub,
                        revenue_date=deal.revenue_date,
                        receipt_date=deal.receipt_date,
                        conversion=conversion,
                        e1=first,
                        e2=second,
                    )
                )
            row = _projection(
                deal,
                first,
                second,
                gaps.get(deal.deal_id),
                forecast_gap,
                aliases.get(deal.responsible_id) if deal.responsible_id else None,
            )
            results.append(row)
            if (
                not dry_run
                and row.e1_gap is None
                and (row.level != "CRITICAL" or deal.responsible_id is not None)
            ):
                eligible.append(deal.deal_id)

        result = CycleResult(
            cycle_id=claim.cycle_id,
            mode=self.mode,
            dry_run=dry_run,
            as_of=plan.as_of,
            context_sha256=digest(
                canonical_json(
                    {
                        "intent": context.context_sha256,
                        "sources": [
                            digest(canonical_json(snapshot.payload))
                            for _, batch in imports
                            for _, _, _, snapshot in batch
                        ]
                        + [
                            digest(canonical_json(snapshot.payload))
                            for snapshot in snapshots
                        ],
                    }
                )
            ),
            deals=tuple(results),
            period=plan.period,
            forecast=forecast(plan.period, tuple(observed)),
            forecast_excluded_count=len(deals) - len(observed),
            write_deals=tuple(eligible),
        )
        audits: list[Audit] = []
        for row in result.deals:
            first = e1.get(row.deal_id)
            audits.extend(
                (
                    Audit(
                        "E1",
                        str(row.deal_id),
                        {
                            "status": row.e1_gap,
                            "level": row.level,
                            "outcome": first.model_dump(
                                mode="json", exclude={"evidence"}
                            )
                            if first
                            else None,
                            "history_ids": row.e1_history_ids,
                            "comment_id": row.timeline_comment_id,
                        },
                        snapshot_id=crm_links[row.deal_id],
                    ),
                    Audit(
                        "E2",
                        str(row.deal_id),
                        {
                            "status": row.e2_gap,
                            "session_id": row.session_id,
                            "verdict": row.verdict,
                            "message_id": row.quiet_drop_message_id,
                            "first_response_sec": str(row.first_response_sec)
                            if row.first_response_sec is not None
                            else None,
                            "resolution_sec": str(row.resolution_sec)
                            if row.resolution_sec is not None
                            else None,
                            "schedule_source": row.schedule_source,
                        },
                        snapshot_id=line_links.get(row.deal_id),
                    ),
                )
            )

        audits.append(Audit("E3", "period", result.forecast.model_dump(mode="json")))
        self.db.finish(
            claim,
            self.clock(),
            response=result.model_dump(mode="json"),
            audits=audits,
            imports=imports,
            snapshots=snapshots,
            telemetry=[attempt.model_dump(mode="json") for attempt in telemetry],
        )
        return result

    async def _audit(
        self,
        deals: list[Deal],
        claim: Claim,
        telemetry: list[Attempt],
        snapshots: list[Snapshot],
    ) -> tuple[dict[int, E2Outcome], dict[int, Gap], dict[int, str]]:
        outcomes: dict[int, E2Outcome] = {}
        gaps: dict[int, Gap] = {}
        links: dict[int, str] = {}
        budget = self.gateway.new_budget(recovered=claim.reclaimed)
        for deal in deals:
            session = deal.session
            if session is None:
                gaps[deal.deal_id] = "insufficient_evidence"
                continue
            history = await self.adapter.read_openlines(session.dialog_id, deal.deal_id)
            if history.status != "observed" or history.session_id is None:
                gaps[deal.deal_id] = (
                    "no_access"
                    if history.status == "no_access"
                    else "insufficient_evidence"
                )
                snapshots.append(
                    Snapshot(
                        "openlines",
                        {
                            "deal_id": deal.deal_id,
                            "status": history.status,
                            "session_id": history.session_id,
                        },
                        False,
                    )
                )
                links[deal.deal_id] = snapshots[-1].snapshot_id
                continue
            calendar = await self.adapter.calendar(
                session.opened_at,
                session.resolved_at or self.plan.as_of,
                ZoneInfo(self.plan.timezone),
                verified_days=self.plan.verified_days,
            )
            data, messages = history.e2_input(
                session.opened_at,
                self.plan.as_of,
                session.resolved_at,
                frozenset(session.customers),
                frozenset(session.operators),
                calendar,
            )
            proof = None
            message_id = data.unanswered_customer_message_id
            if data.history_complete and data.resolved_at is not None and message_id:
                detection = await self.gateway.evaluate(
                    ModelContext(
                        closed=0, won=0, risk=Decimal(0), unresolved_at_close=True
                    ),
                    stage="E2",
                    subject_key=str(history.session_id),
                    cycle_key=claim.cycle_id,
                    template=E2_PROMPT,
                    prompt_version="e2-v1",
                    budget=budget,
                )
                telemetry.extend(detection.attempts)
                original = messages[message_id]
                if detection.result.probability >= Decimal("0.5") and original.strip():
                    proof = EvidenceQuoteGuard(
                        session_id=history.session_id,
                        evidence=EvidenceQuote(source_id=message_id, quote=original),
                    )
            output = audit_session(data, proof, messages)
            outcomes[deal.deal_id] = output
            if output.verdict == "insufficient_evidence":
                gaps[deal.deal_id] = "insufficient_evidence"
            safe_input = data.model_dump(mode="json", exclude={"work_intervals"})
            snapshots.extend(
                (
                    Snapshot(
                        "openlines",
                        {"deal_id": deal.deal_id, **safe_input},
                        data.history_complete,
                    ),
                    Snapshot(
                        "timeman",
                        {
                            "deal_id": deal.deal_id,
                            "source": calendar[0],
                            "intervals": [
                                i.model_dump(mode="json") for i in calendar[1]
                            ],
                        },
                    ),
                )
            )
            links[deal.deal_id] = snapshots[-2].snapshot_id
        return outcomes, gaps, links

    async def write_back(self, result: CycleResult) -> None:
        """Resume external writes from the completed cycle."""
        if result.dry_run:
            return
        managers = {deal.deal_id: deal.responsible_id for deal in self.plan.deals}
        for row in result.deals:
            if row.deal_id not in result.write_deals:
                continue
            assert (
                row.score is not None
                and row.level is not None
                and row.bounces is not None
            )
            key = _write_key(result.cycle_id, row.deal_id)
            try:
                await self.adapter.write_risk(
                    RiskWrite(
                        deal_id=row.deal_id,
                        score=row.score,
                        level=row.level,
                        bounces=row.bounces,
                        responsible_id=managers[row.deal_id],
                        dry_run=False,
                    ),
                    key,
                    group=f"{row.deal_id}:",
                )
            except (PortalError, PendingWrite):
                pass

    def write_status(self, result: CycleResult) -> dict[int, str]:
        """Read the current receipt status without contacting the portal."""
        if result.dry_run:
            return {}
        statuses = {}
        for row in result.deals:
            if row.deal_id not in result.write_deals:
                statuses[row.deal_id] = "skipped"
                continue
            key = _write_key(result.cycle_id, row.deal_id)
            confirmed = self.db.write_done(key, "risk") and (
                row.level != "CRITICAL" or self.db.write_done(key, "task")
            )
            statuses[row.deal_id] = (
                "confirmed" if confirmed else "pending_reconciliation"
            )
        return statuses


def _write_key(cycle_id: str, deal_id: int) -> str:
    return f"{deal_id}:{digest(cycle_id)}"


def _canonical_plan(plan: CyclePlan) -> object:
    data = plan.model_dump(mode="json")
    data["as_of"] = utc(plan.as_of)
    data["ranks"].sort(key=lambda row: (row["category_id"], row["stage_id"]))
    data["cohorts"].sort(key=lambda row: (row["category_id"], row["stage_rank"]))
    data["deals"].sort(key=lambda row: row["deal_id"])
    for row in data["deals"]:
        if session := row["session"]:
            for field in ("opened_at", "resolved_at"):
                if session[field] is not None:
                    session[field] = utc(datetime.fromisoformat(session[field]))
            for role in ("customers", "operators"):
                session[role] = sorted(set(session[role]))
        if row["amount_rub"] is not None:
            row["amount_rub"] = _decimal_text(row["amount_rub"])
    for field in ("opening_cash_rub", "outflows_rub"):
        data["period"][field] = _decimal_text(data["period"][field])
    data["verified_days"] = {
        day.isoformat(): sorted((utc(i.start), utc(i.end)) for i in intervals)
        for day, intervals in plan.verified_days.items()
    }
    return data


def _decimal_text(value: str) -> str:
    text = format(Decimal(value), "f")
    return (
        "0"
        if Decimal(text).is_zero()
        else text.rstrip("0").rstrip(".")
        if "." in text
        else text
    )


def _score(deal_id: int, history: DealImport, as_of: datetime) -> E1Outcome | None:
    ids = tuple(
        row.history_id for row in history.full_history if not row.arbiter_excluded
    )
    if not ids:
        return None
    quote = next(
        (
            EvidenceQuote(source_id=key, quote=text)
            for key, text in sorted(history.timeline.items())
            if text.strip() and "[stage-arbiter:" not in text
        ),
        None,
    )
    return (
        score_deal(
            deal_id,
            history.full_history,
            as_of,
            AntiBlameGuard(history_ids=ids, quotes=(quote,) if quote else ()),
            history.timeline,
            history_complete=history.history_complete,
        )
        if history.history_complete
        else None
    )


def _projection(
    deal: Deal,
    e1: E1Outcome | None,
    e2: E2Outcome | None,
    e2_gap: Gap | None,
    forecast_gap: bool,
    manager_alias: str | None,
) -> DealResult:
    score = e1.slippage_risk_score if e1 else None
    level: RiskLevel | None = None
    e1_gap: Gap | None = None
    if e1 is None:
        e1_gap = "insufficient_evidence"
    elif score is not None:
        level = "LOW" if score < 30 else "MEDIUM" if score < 60 else "CRITICAL"
        if level == "CRITICAL" and not e1.negative_flag:
            level, e1_gap = None, "insufficient_evidence"
    return DealResult(
        deal_id=deal.deal_id,
        manager_alias=manager_alias,
        score=score,
        level=level,
        bounces=e1.backward_transitions_count if e1 else None,
        e1_gap=e1_gap,
        e2_gap=e2_gap,
        negative_flag=e1.negative_flag if e1 else False,
        e1_history_ids=e1.evidence.history_ids if e1 else (),
        timeline_comment_id=e1.evidence.quotes[0].source_id
        if e1 and e1.evidence.quotes
        else None,
        session_id=e2.session_id if e2 else None,
        quiet_drop_message_id=e2.evidence.evidence.source_id
        if e2 and e2.evidence
        else None,
        verdict=e2.verdict if e2 else "insufficient_evidence",
        first_response_sec=e2.net_first_response_sec if e2 else None,
        resolution_sec=e2.net_resolution_sec if e2 else None,
        schedule_source=e2.schedule_source if e2 else None,
        forecast_gap=forecast_gap,
    )
