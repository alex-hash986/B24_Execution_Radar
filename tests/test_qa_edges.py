"""Regression checks for metric boundaries and missing evidence."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from core.contracts import (
    AntiBlameGuard,
    E2Input,
    EvidenceQuote,
    EvidenceQuoteGuard,
    ForecastDeal,
    ForecastPeriod,
    HistoricalStageConversion,
    StageTransition,
    audit_session,
    forecast,
    score_deal,
)

ORIGIN = datetime(2026, 1, 1, tzinfo=UTC)
HISTORY = (
    StageTransition(history_id=1, at=ORIGIN, category_id=0, stage_rank=0, type_id=1),
)


@pytest.mark.parametrize(
    ("days", "expected"),
    [(0, "0.00"), (7, "35.00"), (14, "70.00"), (20, "100.00"), (21, "100.00")],
)
def test_slippage_score(days: int, expected: str) -> None:
    outcome = score_deal(
        1,
        HISTORY,
        ORIGIN + timedelta(days=days),
        AntiBlameGuard(),
        {},
        history_complete=True,
    )
    assert str(outcome.slippage_risk_score) == expected
    assert not outcome.negative_flag


def test_antiblame_requires_original_quote() -> None:
    quote = EvidenceQuote(source_id=2, quote="Synthetic evidence")
    guard = AntiBlameGuard(history_ids=(1,), quotes=(quote,))
    as_of = ORIGIN + timedelta(days=14)
    assert not score_deal(
        1, HISTORY, as_of, guard, {}, history_complete=True
    ).negative_flag
    assert score_deal(
        1, HISTORY, as_of, guard, {2: quote.quote}, history_complete=True
    ).negative_flag


def test_quiet_drop_requires_original_unanswered_message() -> None:
    session = E2Input(
        session_id=1,
        opened_at=ORIGIN,
        as_of=ORIGIN + timedelta(hours=1),
        resolved_at=ORIGIN + timedelta(minutes=5),
        schedule_source="fallback",
        work_intervals=(),
        history_complete=True,
        unanswered_customer_message_id=2,
    )
    quote = EvidenceQuote(source_id=2, quote="Synthetic unanswered message")
    guard = EvidenceQuoteGuard(session_id=1, evidence=quote)
    for proof, originals in (
        (None, {2: quote.quote}),
        (guard, {}),
        (guard, {2: "Other text"}),
    ):
        outcome = audit_session(session, proof, originals)
        assert outcome.verdict == "insufficient_evidence" and outcome.evidence is None
    assert audit_session(session, guard, {2: quote.quote}).verdict == "quiet_drop"


def test_cash_gap_with_zero_weighted_revenue() -> None:
    as_of = ORIGIN + timedelta(days=20)
    day = as_of.date()
    period = ForecastPeriod(
        start_date=day,
        end_date=day + timedelta(days=1),
        opening_cash_rub=Decimal("100.25"),
        outflows_rub=Decimal("250.50"),
    )
    deal = ForecastDeal(
        deal_id=1,
        amount_rub=Decimal(500),
        revenue_date=day,
        receipt_date=day,
        conversion=HistoricalStageConversion(
            category_id=0, stage_rank=0, observed_closed=1, won=1
        ),
        e1=score_deal(1, HISTORY, as_of, AntiBlameGuard(), {}, history_complete=True),
    )
    result = forecast(period, (deal,))
    assert (
        result.expected_revenue_rub == result.expected_receipts_rub == Decimal("0.00")
    )
    assert result.closing_cash_rub == Decimal("-150.25")
    assert result.cash_gap_rub == Decimal("150.25")
