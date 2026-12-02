"""Vendor-neutral model routing, bounded spending and deterministic fallback."""

import asyncio
import hashlib
import hmac
import os
import time
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal, InvalidOperation, localcontext
from typing import Annotated, Literal, Protocol

from pydantic import Field, ValidationError

from core.contracts import DTO, METRIC_CONTEXT, Count, Digest, PositiveID, Probability

SCALE = Decimal(100_000_000)
ModelTier = Literal["fast", "smart"]


class ModelContext(DTO):
    """Only aggregate, de-identified statistics cross the model boundary."""

    closed: Count
    won: Count
    risk: Probability
    unresolved_at_close: bool | None = None


class ModelResult(DTO):
    """Structured advisory probability independent of domain scoring."""

    probability: Probability


class PromptManifest(DTO):
    """Version and digest of the exact UTF-8 prompt template."""

    version: Annotated[str, Field(min_length=1)]
    sha256: Digest

    @classmethod
    def build(cls, version: str, template: str) -> "PromptManifest":
        """Pin the exact template bytes, including line breaks."""
        return cls(
            version=version, sha256=hashlib.sha256(template.encode("utf-8")).hexdigest()
        )


class Attempt(DTO):
    """One provider attempt or a separate zero-cost fallback entry."""

    stage: Literal["E1", "E2", "E3"]
    attempt: PositiveID
    mode: Literal["llm", "fallback"]
    elapsed_ms: Count
    provider: str | None = None
    model: str | None = None
    pricing_revision: str | None = None
    tokens_in: Count | None = None
    tokens_out: Count | None = None
    cost_rub_e8: Count | None = None
    fallback_reason: (
        Literal["disabled", "budget", "provider", "invalid_result"] | None
    ) = None


@dataclass(frozen=True)
class GatewayResult:
    """Validated output and separate accounting entries."""

    result: ModelResult
    manifest: PromptManifest
    tier: ModelTier
    attempts: tuple[Attempt, ...]


@dataclass(frozen=True)
class Pricing:
    """Decimal RUB per million tokens, with a pinned tariff revision."""

    revision: str
    input_rub_per_million: Decimal
    output_rub_per_million: Decimal

    def cost(self, tokens_in: int, tokens_out: int) -> int:
        """Round per-attempt RUB cost HALF_UP in 10^-8 RUB units."""
        with localcontext(METRIC_CONTEXT):
            amount = (
                (
                    tokens_in * self.input_rub_per_million
                    + tokens_out * self.output_rub_per_million
                )
                * SCALE
                / 1_000_000
            )
            return int(amount.quantize(Decimal(1)))


class Usage(DTO):
    """Provider output with separately validated, optional billing counts."""

    result: object
    tokens_in: Count | None = None
    tokens_out: Count | None = None


class ProviderError(RuntimeError):
    """A vendor adapter reports a sanitized operational failure."""


class Provider(Protocol):
    """Adapter must enforce these total billable token limits without hidden retries."""

    name: str

    def input_token_bound(self, model: str, prompt: str, context: ModelContext) -> int:
        """Return a conservative bound including provider framing."""
        ...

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
        """Make one attempt, translating vendor errors to ProviderError."""
        ...


class CycleBudget:
    """Shared per-cycle ledger for all E1 through E3 gateway calls."""

    def __init__(self, limit_rub: Decimal) -> None:
        if not limit_rub.is_finite() or limit_rub < 0:
            raise ValueError("invalid cycle budget")
        with localcontext(METRIC_CONTEXT):
            self.limit_e8 = int(
                (limit_rub * SCALE).to_integral_value(rounding=ROUND_DOWN)
            )
        self.spent_e8 = 0
        self._reserved = 0
        self._unknown = False
        self._attempts = 0

    def next_attempt(self) -> int:
        """Allocate a unique telemetry attempt number within this cycle."""
        self._attempts += 1
        return self._attempts

    def reserve(self, amount: int) -> bool:
        """Reserve the quoted upper bound before awaiting a network call."""
        if self._unknown or self.spent_e8 + self._reserved + amount > self.limit_e8:
            return False
        self._reserved += amount
        return True

    def settle(self, reserved: int, actual: int | None) -> None:
        """Record known cost or stop further calls if billing is uncertain."""
        self._reserved -= reserved
        if actual is None:
            self._unknown = True
        else:
            self.spent_e8 += actual
            if actual > reserved:
                self._unknown = True


class LLMGateway:
    """Route via keyed buckets and use deterministic fallback on any evidence gap."""

    def __init__(
        self,
        *,
        routing_key: bytes,
        pricing: Mapping[str, Pricing],
        provider: Provider | None = None,
        environment: Mapping[str, str] | None = None,
        smart_percent: int = 50,
        max_output_tokens: int = 256,
        timeout: float = 15,
    ) -> None:
        env = os.environ if environment is None else environment
        if (
            not routing_key
            or not 0 <= smart_percent <= 100
            or max_output_tokens < 1
            or timeout <= 0
        ):
            raise ValueError("invalid gateway configuration")
        for tariff in pricing.values():
            rates = (tariff.input_rub_per_million, tariff.output_rub_per_million)
            if not tariff.revision or any(
                not rate.is_finite() or rate < 0 for rate in rates
            ):
                raise ValueError("invalid tariff")
        self._key = routing_key
        self._smart_percent = smart_percent
        self._provider, self._pricing = provider, dict(pricing)
        self._models = {
            "fast": env.get("FAST_LLM_MODEL", ""),
            "smart": env.get("SMART_LLM_MODEL", ""),
        }
        self._limit = Decimal(env.get("MAX_CYCLE_COST_RUB", "0"))
        self._max_output_tokens, self._timeout = max_output_tokens, timeout

    def new_budget(self, *, recovered: bool = False) -> CycleBudget:
        """Create the ledger to pass to every stage of one cycle."""
        budget = CycleBudget(self._limit)
        if recovered:
            budget.settle(0, None)
        return budget

    def route(self, subject_key: str) -> ModelTier:
        """Bucket a stable opaque subject key with HMAC-SHA256."""
        value = int.from_bytes(
            hmac.digest(self._key, subject_key.encode("utf-8"), "sha256"), "big"
        )
        return "smart" if value * 100 < self._smart_percent * 2**256 else "fast"

    async def evaluate(
        self,
        context: ModelContext,
        *,
        stage: Literal["E1", "E2", "E3"],
        subject_key: str,
        cycle_key: str,
        template: str,
        prompt_version: str,
        budget: CycleBudget,
    ) -> GatewayResult:
        """Attempt one bounded request and return validated output and accounting."""
        if context.won > context.closed:
            raise ValueError("wins exceed closed cohort")
        manifest = PromptManifest.build(prompt_version, template)
        tier = self.route(subject_key)
        model = self._models[tier]
        provider, tariff = self._provider, self._pricing.get(model)
        reason: Literal["disabled", "budget", "provider", "invalid_result"] = "disabled"
        entries: tuple[Attempt, ...] = ()
        if provider is not None and model and tariff is not None:
            bound = provider.input_token_bound(model, template, context)
            if type(bound) is not int or bound < 0:
                raise ValueError("invalid input token bound")
            reserved = tariff.cost(bound, self._max_output_tokens)
            reason = "budget"
            if budget.reserve(reserved):
                attempt = budget.next_attempt()
                actual: int | None = None
                usage: Usage | None = None
                result: ModelResult | None = None
                start = time.monotonic_ns()
                reason = "provider"
                try:
                    identity = repr(
                        (cycle_key, stage, subject_key, manifest.sha256, model)
                    )
                    key = hmac.new(
                        self._key, identity.encode("utf-8"), "sha256"
                    ).hexdigest()
                    async with asyncio.timeout(self._timeout):
                        usage = Usage.model_validate(
                            await provider.generate(
                                model,
                                template,
                                context,
                                max_input_tokens=bound,
                                max_output_tokens=self._max_output_tokens,
                                idempotency_key=key,
                            )
                        )
                    reason = "invalid_result"
                    if usage.tokens_in is not None and usage.tokens_out is not None:
                        actual = tariff.cost(usage.tokens_in, usage.tokens_out)
                        if (
                            usage.tokens_in <= bound
                            and usage.tokens_out <= self._max_output_tokens
                        ):
                            raw = usage.result
                            if isinstance(raw, dict) and isinstance(
                                raw.get("probability"), str
                            ):
                                raw = {
                                    **raw,
                                    "probability": Decimal(raw["probability"]),
                                }
                            result = ModelResult.model_validate(raw)
                except (ValidationError, InvalidOperation):
                    reason = "invalid_result"
                except (ProviderError, TimeoutError):
                    reason = "provider"
                finally:
                    budget.settle(reserved, actual)
                entries = (
                    Attempt(
                        stage=stage,
                        attempt=attempt,
                        mode="llm",
                        elapsed_ms=(time.monotonic_ns() - start) // 1_000_000,
                        provider=provider.name,
                        model=model,
                        pricing_revision=tariff.revision,
                        tokens_in=usage.tokens_in if usage else None,
                        tokens_out=usage.tokens_out if usage else None,
                        cost_rub_e8=actual,
                    ),
                )
                if result is not None:
                    return GatewayResult(result, manifest, tier, entries)
        with localcontext(METRIC_CONTEXT):
            probability = (
                Decimal(context.won + 1)
                / Decimal(context.closed + 2)
                * (1 - context.risk)
            ).quantize(Decimal("0.000001"))
        if context.unresolved_at_close is not None:
            probability = Decimal(int(context.unresolved_at_close))
        fallback = Attempt(
            stage=stage,
            attempt=budget.next_attempt(),
            mode="fallback",
            elapsed_ms=0,
            tokens_in=0,
            tokens_out=0,
            cost_rub_e8=0,
            fallback_reason=reason,
        )
        return GatewayResult(
            ModelResult(probability=probability), manifest, tier, (*entries, fallback)
        )
