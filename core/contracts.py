"""Strict v1 contracts and deterministic metric calculations."""

from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Context, Decimal, localcontext
from itertools import pairwise
from typing import Annotated, Literal, Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

ZERO = Decimal(0)
ONE = Decimal(1)
HUNDRED = Decimal(100)
CENT = Decimal("0.01")
METRIC_CONTEXT = Context(prec=50, rounding=ROUND_HALF_UP)

PositiveID = Annotated[int, Field(gt=0)]
Count = Annotated[int, Field(ge=0)]
Nonnegative = Annotated[Decimal, Field(ge=0, allow_inf_nan=False, max_digits=24)]
Probability = Annotated[Decimal, Field(ge=0, le=1, max_digits=24)]
SlippageRiskScore = Annotated[Decimal, Field(ge=0, le=100, decimal_places=2)]
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class DTO(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class CycleContext(DTO):
    tenant_id: Annotated[str, Field(min_length=1)]
    portal_id: Annotated[str, Field(min_length=1)]
    idempotency_key: Annotated[str, Field(min_length=1, max_length=128)]
    context_sha256: Digest
    as_of: AwareDatetime


class EvidenceQuote(DTO):
    source_id: PositiveID
    quote: Annotated[str, Field(pattern=r"\S")]


class StageTransition(DTO):
    history_id: PositiveID
    at: AwareDatetime
    category_id: Count
    stage_rank: Count
    type_id: Literal[1, 2, 3, 5]
    arbiter_excluded: bool = False


class AntiBlameGuard(DTO):
    history_ids: tuple[PositiveID, ...] = ()
    quotes: tuple[EvidenceQuote, ...] = ()

    def permits(self, eligible_history: set[int], timeline: dict[int, str]) -> bool:
        return (
            bool(self.history_ids and self.quotes)
            and set(self.history_ids) <= eligible_history
            and all(
                item.quote in timeline.get(item.source_id, "") for item in self.quotes
            )
        )


def elapsed_seconds(delta: timedelta) -> Decimal:
    """Convert a timedelta without a binary float intermediate."""
    with localcontext(METRIC_CONTEXT):
        return (
            Decimal(delta.days) * Decimal(86400)
            + Decimal(delta.seconds)
            + Decimal(delta.microseconds) / Decimal(1000000)
        )


class E1Outcome(DTO):
    deal_id: PositiveID
    net_stage_hours: Nonnegative
    backward_transitions_count: Count
    stagnation_days: Nonnegative
    slippage_risk_score: SlippageRiskScore
    negative_flag: bool
    evidence: AntiBlameGuard

    @model_validator(mode="after")
    def require_evidence(self) -> Self:
        if self.negative_flag and not (
            self.evidence.history_ids and self.evidence.quotes
        ):
            raise ValueError("negative flag requires history IDs and timeline quotes")
        return self


def score_deal(
    deal_id: int,
    transitions: tuple[StageTransition, ...],
    as_of: datetime,
    evidence: AntiBlameGuard,
    scoped_timeline: dict[int, str],
    *,
    history_complete: bool,
) -> E1Outcome:
    """Score active deal history and gate negative flags on original evidence."""
    if as_of.utcoffset() is None:
        raise ValueError("as_of must be timezone-aware")
    if len({row.history_id for row in transitions}) != len(transitions):
        raise ValueError("duplicate history IDs")
    effective = sorted(
        (
            row
            for row in transitions
            if row.at.astimezone(UTC) <= as_of.astimezone(UTC)
            and not row.arbiter_excluded
        ),
        key=lambda row: (row.at.astimezone(UTC), row.history_id),
    )
    if not effective:
        raise ValueError("effective stage history is required")
    backward = sum(
        previous.category_id == current.category_id
        and current.type_id in (2, 3)
        and current.stage_rank < previous.stage_rank
        for previous, current in pairwise(effective)
    )
    # UTC instants avoid wall-clock subtraction across offset changes.
    seconds = elapsed_seconds(as_of.astimezone(UTC) - effective[-1].at.astimezone(UTC))
    with localcontext(METRIC_CONTEXT):
        days = seconds / Decimal(86400)
        score = min(HUNDRED, days * Decimal(5) + Decimal(backward) * Decimal(15))
        return E1Outcome(
            deal_id=deal_id,
            net_stage_hours=(seconds / Decimal(3600)).quantize(CENT),
            backward_transitions_count=backward,
            stagnation_days=days.quantize(CENT),
            slippage_risk_score=score.quantize(CENT),
            negative_flag=history_complete
            and score >= Decimal(60)
            and evidence.permits(
                {row.history_id for row in effective}, scoped_timeline
            ),
            evidence=evidence,
        )


class EvidenceQuoteGuard(DTO):
    session_id: PositiveID
    evidence: EvidenceQuote

    def permits(self, session_id: int, scoped_messages: dict[int, str]) -> bool:
        return (
            self.session_id == session_id
            and self.evidence.quote in scoped_messages.get(self.evidence.source_id, "")
        )


class WorkInterval(DTO):
    start: AwareDatetime
    end: AwareDatetime

    @model_validator(mode="after")
    def ordered(self) -> Self:
        if self.start.astimezone(UTC) >= self.end.astimezone(UTC):
            raise ValueError("work interval must have positive duration")
        return self


class E2Input(DTO):
    session_id: PositiveID
    opened_at: AwareDatetime
    first_human_response_at: AwareDatetime | None = None
    resolved_at: AwareDatetime | None = None
    as_of: AwareDatetime
    schedule_source: Literal["timeman", "fallback"]
    work_intervals: tuple[WorkInterval, ...]
    history_complete: bool
    unanswered_customer_message_id: PositiveID | None = None


class E2Outcome(DTO):
    session_id: PositiveID
    net_first_response_sec: Nonnegative | None
    net_resolution_sec: Nonnegative | None
    schedule_source: Literal["timeman", "fallback"]
    verdict: Literal["quiet_drop", "no_finding", "insufficient_evidence"]
    evidence: EvidenceQuoteGuard | None = None

    @model_validator(mode="after")
    def require_evidence(self) -> Self:
        if self.verdict == "quiet_drop" and (
            self.evidence is None or self.evidence.session_id != self.session_id
        ):
            raise ValueError("quiet_drop requires evidence from the session")
        return self


def audit_session(
    data: E2Input, proof: EvidenceQuoteGuard | None, scoped_messages: dict[int, str]
) -> E2Outcome:
    """Measure business seconds and verify the quiet-drop evidence."""
    opened = data.opened_at.astimezone(UTC)
    as_of = data.as_of.astimezone(UTC)
    first = data.first_human_response_at
    resolved = data.resolved_at
    if (
        opened > as_of
        or any(
            point is not None and not opened <= point.astimezone(UTC) <= as_of
            for point in (first, resolved)
        )
        or (
            first is not None
            and resolved is not None
            and first.astimezone(UTC) > resolved.astimezone(UTC)
        )
    ):
        raise ValueError("invalid session timeline")
    windows = sorted(
        (item.start.astimezone(UTC), item.end.astimezone(UTC))
        for item in data.work_intervals
    )

    def net(point: AwareDatetime | None) -> Decimal | None:
        if point is None:
            return None
        end = point.astimezone(UTC)
        cursor = opened
        total = ZERO
        with localcontext(METRIC_CONTEXT):
            for start, stop in windows:
                left, right = max(cursor, start), min(end, stop)
                if left < right:
                    total += elapsed_seconds(right - left)
                    cursor = right
            return total.quantize(CENT)

    verdict: Literal["quiet_drop", "no_finding", "insufficient_evidence"] = "no_finding"
    if not data.history_complete:
        verdict = "insufficient_evidence"
    elif resolved is not None and data.unanswered_customer_message_id is not None:
        verdict = "insufficient_evidence"
        if (
            proof is not None
            and proof.evidence.source_id == data.unanswered_customer_message_id
            and proof.permits(data.session_id, scoped_messages)
        ):
            verdict = "quiet_drop"
    return E2Outcome(
        session_id=data.session_id,
        net_first_response_sec=net(first),
        net_resolution_sec=net(resolved),
        schedule_source=data.schedule_source,
        verdict=verdict,
        evidence=proof if verdict == "quiet_drop" else None,
    )


class HistoricalStageConversion(DTO):
    category_id: Count
    stage_rank: Count
    observed_closed: PositiveID
    won: Count

    @model_validator(mode="after")
    def validate_sample(self) -> Self:
        if self.won > self.observed_closed:
            raise ValueError("wins exceed sample")
        return self

    @property
    def probability(self) -> Decimal:
        with localcontext(METRIC_CONTEXT):
            return Decimal(self.won) / Decimal(self.observed_closed)


class ForecastDeal(DTO):
    deal_id: PositiveID
    amount_rub: Nonnegative
    revenue_date: date
    receipt_date: date
    conversion: HistoricalStageConversion
    e1: E1Outcome
    e2: E2Outcome | None = None

    @model_validator(mode="after")
    def validate_deal(self) -> Self:
        if self.e1.deal_id != self.deal_id:
            raise ValueError("E1 result must belong to the forecast deal")
        return self


class ForecastPeriod(DTO):
    start_date: date
    end_date: date
    opening_cash_rub: Annotated[Decimal, Field(allow_inf_nan=False, max_digits=24)]
    outflows_rub: Nonnegative

    @model_validator(mode="after")
    def validate_period(self) -> Self:
        if self.end_date <= self.start_date:
            raise ValueError("forecast period must have positive duration")
        return self


class E3Outcome(DTO):
    expected_revenue_rub: Nonnegative
    expected_receipts_rub: Nonnegative
    closing_cash_rub: Annotated[Decimal, Field(allow_inf_nan=False)]
    cash_gap_rub: Nonnegative
    missing_e2_count: Count


def forecast(period: ForecastPeriod, deals: tuple[ForecastDeal, ...]) -> E3Outcome:
    """Forecast accrual revenue and cash receipts for one period."""
    if len({deal.deal_id for deal in deals}) != len(deals):
        raise ValueError("duplicate forecast deal")
    with localcontext(METRIC_CONTEXT):
        revenue = receipts = ZERO
        for deal in deals:
            e1_factor = ONE - deal.e1.slippage_risk_score / HUNDRED
            e2_factor = (
                Decimal("0.80") if deal.e2 and deal.e2.verdict == "quiet_drop" else ONE
            )
            weighted = (
                deal.amount_rub * deal.conversion.probability * e1_factor * e2_factor
            )
            if period.start_date <= deal.revenue_date < period.end_date:
                revenue += weighted
            if period.start_date <= deal.receipt_date < period.end_date:
                receipts += weighted
        receipts = receipts.quantize(CENT)
        closing = (period.opening_cash_rub + receipts - period.outflows_rub).quantize(
            CENT
        )
        return E3Outcome(
            expected_revenue_rub=revenue.quantize(CENT),
            expected_receipts_rub=receipts,
            closing_cash_rub=closing,
            cash_gap_rub=max(ZERO, -closing).quantize(CENT),
            missing_e2_count=sum(
                deal.e2 is None or deal.e2.verdict == "insufficient_evidence"
                for deal in deals
            ),
        )
