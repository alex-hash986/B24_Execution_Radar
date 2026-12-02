"""Asynchronous Bitrix24 REST and shared cloud/emulator normalization."""

import asyncio
import logging
import re
import threading
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from datetime import time as day_time
from email.utils import parsedate_to_datetime
from typing import Literal, Protocol, Self, cast
from zoneinfo import ZoneInfo

import httpx

from core.contracts import (
    DTO,
    Count,
    E2Input,
    PositiveID,
    SlippageRiskScore,
    StageTransition,
    WorkInterval,
)
from infra.db import Cursor, Database, ImportBatch, Snapshot, canonical_json, digest

Document = dict[str, object]
READ_METHODS = frozenset(
    {
        "crm.stagehistory.list",
        "crm.timeline.comment.list",
        "imopenlines.dialog.get",
        "imopenlines.session.history.get",
        "timeman.settings",
    }
)
WRITE_METHODS = frozenset({"crm.deal.update", "tasks.task.add"})
MAX_PAGES = 1000
MARKER = re.compile(r"\[stage-arbiter:([^\s\[\]]+)\]")
_WEBHOOK_PATH = re.compile(r"(/rest/\d+/)[A-Za-z0-9_%*-]+")


class _WebhookLogFilter(logging.Filter):
    """Mask webhook path credentials before handlers receive the record."""

    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        sanitized = _WEBHOOK_PATH.sub(r"\g<1>***", message)
        if sanitized != message:
            record.msg = sanitized
            record.args = ()
        exception = record.exc_text
        if exception is None and record.exc_info:
            exception = logging.Formatter().formatException(record.exc_info)
        if exception is not None:
            record.exc_text = _WEBHOOK_PATH.sub(r"\g<1>***", exception)
        return True


_WEBHOOK_LOG_FILTER = _WebhookLogFilter()


def _install_webhook_log_filter() -> None:
    # Logger filters do not run on propagated records. Attach to HTTP Core emitters.
    for name in (
        None,
        "httpx",
        "httpcore",
        "httpcore.connection",
        "httpcore.http11",
        "httpcore.http2",
        "httpcore.proxy",
        "httpcore.socks",
    ):
        logging.getLogger(name).addFilter(_WEBHOOK_LOG_FILTER)


class PortalError(RuntimeError):
    """A sanitized REST or source contract failure."""


class NoAccess(PortalError):
    """Open Lines history or dialog access was denied."""


class Transport(Protocol):
    """REST boundary implemented by the HTTP client and offline emulator."""

    async def call(self, method: str, payload: Document) -> Document:
        """Return a checked REST envelope."""
        ...


class RateLimiter:
    """Space request starts at least 500 ms apart across event loops."""

    def __init__(
        self,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._clock, self._sleep = clock, sleep
        self._next = float("-inf")
        self._stopped = False
        self._lock = threading.Lock()

    def defer(self, seconds: float | None) -> None:
        """Apply a shared cooldown or stop following a 429 without Retry-After."""
        with self._lock:
            if seconds is None:
                self._stopped = True
            else:
                self._next = max(self._next, self._clock() + seconds)

    async def acquire(self) -> None:
        """Wait until a request can start."""
        while True:
            with self._lock:
                if self._stopped:
                    raise PortalError("portal_rate_limited")
                now = self._clock()
                delay = self._next - now
                if delay <= 0:
                    self._next = now + 0.5
                    return
            await self._sleep(delay)


_HOST_LIMITERS: dict[str, RateLimiter] = {}


def obj(value: object) -> Document:
    """Validate a JSON object."""
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise PortalError("invalid_object")
    return dict(value)


def number(value: object, *, minimum: int = 0) -> int:
    """Normalize Bitrix JSON integer strings and integers."""
    if type(value) is int:
        normalized = int(str(value))
    elif isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value):
        normalized = int(value)
    else:
        raise PortalError("invalid_integer")
    if not minimum <= normalized <= 2**63 - 1:
        raise PortalError("invalid_integer")
    return normalized


def instant(value: object) -> datetime:
    """Normalize a Bitrix timestamp to UTC."""
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
            if parsed.utcoffset() is not None:
                return parsed.astimezone(UTC)
        except ValueError:
            pass
    raise PortalError("invalid_timestamp")


def retry_delay(value: str | None) -> float | None:
    """Parse Retry-After delay-seconds or an HTTP date."""
    if value is None:
        return None
    if re.fullmatch(r"[0-9]{1,9}", value.strip()):
        return float(value)
    try:
        stamp = parsedate_to_datetime(value)
        if stamp.utcoffset() is not None:
            return max(0.0, (stamp - datetime.now(UTC)).total_seconds())
    except (ValueError, OverflowError):
        pass
    return None


class BitrixClient:
    """HTTPS-only webhook transport with a fixed REST allowlist."""

    def __init__(
        self,
        webhook: str,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        limiter: RateLimiter | None = None,
        max_attempts: int = 3,
    ) -> None:
        parsed = httpx.URL(webhook)
        if (
            parsed.scheme != "https"
            or not parsed.host
            or parsed.userinfo
            or parsed.query
            or parsed.fragment
            or not re.fullmatch(r"/rest/\d+/[A-Za-z0-9_-]+/?", parsed.path)
            or max_attempts < 1
        ):
            raise ValueError("invalid Bitrix webhook configuration")
        _install_webhook_log_filter()
        self._base = str(parsed).rstrip("/")
        self._limiter = limiter or _HOST_LIMITERS.setdefault(
            parsed.host.rstrip(".").lower(), RateLimiter()
        )
        self._attempts = max_attempts
        self._http = httpx.AsyncClient(
            verify=True,
            timeout=10,
            follow_redirects=False,
            transport=transport,
            trust_env=False,
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self._http.aclose()

    async def call(self, method: str, payload: Document) -> Document:
        """Call a permitted method, retrying only reads after ambiguous failures."""
        if method not in READ_METHODS | WRITE_METHODS:
            raise PortalError("method_not_allowed")
        for attempt in range(self._attempts):
            await self._limiter.acquire()
            try:
                response = await self._http.post(
                    f"{self._base}/{method}.json", json=payload
                )
            except httpx.TimeoutException:
                if method not in READ_METHODS or attempt + 1 == self._attempts:
                    raise PortalError("timeout") from None
                self._limiter.defer(0.5 * 2**attempt)
                continue
            except httpx.HTTPError:
                raise PortalError("transport_error") from None
            status = response.status_code
            if status in (429, 503):
                delay = retry_delay(response.headers.get("Retry-After"))
                if status == 429 and delay is None:
                    self._limiter.defer(None)
                    raise PortalError("portal_rate_limited")
                self._limiter.defer(delay if delay is not None else 0.5 * 2**attempt)
                if (
                    attempt + 1 == self._attempts
                    or method in WRITE_METHODS
                    or (delay is not None and delay > 60)
                ):
                    raise PortalError(f"http_{status}")
                continue
            if not response.is_success and status != 400:
                raise PortalError(f"http_{status}")
            try:
                envelope = obj(response.json())
            except (ValueError, PortalError):
                raise PortalError("invalid_envelope") from None
            if (
                status == 400
                and envelope.get("error") == "ACCESS_ERROR"
                and method.startswith("imopenlines.")
            ):
                raise NoAccess("no_access")
            if (
                not response.is_success
                or "error" in envelope
                or "result" not in envelope
            ):
                raise PortalError("rest_error")
            return envelope
        raise PortalError("retry_exhausted")


@dataclass(frozen=True)
class DealImport:
    """Completed traversal with incremental DTOs and in-memory evidence."""

    transitions: tuple[StageTransition, ...]
    timeline: dict[int, str]
    history_complete: bool
    history_snapshot_id: str | None
    timeline_snapshot_id: str | None
    full_history: tuple[StageTransition, ...]
    timeline_delta: dict[int, str]
    staged_imports: ImportBatch = ()


@dataclass(frozen=True)
class OpenLinesHistory:
    """Scoped session history or an evidence gap."""

    status: Literal["observed", "no_access", "incomplete"]
    session_id: int | None = None
    messages: tuple[Document, ...] = ()

    @property
    def verdict(self) -> Literal["insufficient_evidence"] | None:
        """Expose the evidence verdict when retrieval could not finish."""
        return None if self.status == "observed" else "insufficient_evidence"

    def e2_input(
        self,
        opened_at: datetime,
        as_of: datetime,
        resolved_at: datetime | None,
        customer_ids: frozenset[int],
        operator_ids: frozenset[int],
        calendar: tuple[Literal["timeman", "fallback"], tuple[WorkInterval, ...]],
    ) -> tuple[E2Input, dict[int, str]]:
        """Use verified participant IDs and lifecycle times to build E2 evidence."""
        if self.session_id is None or customer_ids & operator_ids or not customer_ids:
            raise ValueError("verified session and participant roles required")
        first, unanswered = None, None
        texts: dict[int, str] = {}
        complete = self.status == "observed"
        if complete:
            try:
                ordered = sorted(
                    (instant(row.get("date")), number(row.get("id"), minimum=1), row)
                    for row in self.messages
                )
                for at, message_id, row in ordered:
                    if not opened_at <= at <= (resolved_at or as_of):
                        raise PortalError("message_outside_session")
                    author = number(row.get("author_id"))
                    if (
                        author == 0
                        or row.get("is_bot") is True
                        or row.get("system") is True
                    ):
                        continue
                    text = row.get("text")
                    if not isinstance(text, str):
                        raise PortalError("invalid_message_text")
                    if author in customer_ids:
                        unanswered = message_id
                        texts[message_id] = text
                    elif author in operator_ids:
                        first = first or at
                        unanswered = None
                    else:
                        raise PortalError("unknown_message_author")
            except PortalError:
                complete, first, unanswered, texts = False, None, None, {}
        return E2Input(
            session_id=self.session_id,
            opened_at=opened_at,
            first_human_response_at=first,
            resolved_at=resolved_at,
            as_of=as_of,
            schedule_source=calendar[0],
            work_intervals=calendar[1],
            history_complete=complete,
            unanswered_customer_message_id=unanswered,
        ), texts


class RiskWrite(DTO):
    """An explicitly authorized write-back input."""

    deal_id: PositiveID
    score: SlippageRiskScore
    level: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    bounces: Count
    responsible_id: PositiveID | None = None
    dry_run: bool = True


class BitrixAdapter:
    """Normalize scoped portal reads and perform explicitly authorized writes."""

    def __init__(self, transport: Transport, database: Database) -> None:
        self.transport, self.db = transport, database

    async def _pages(self, method: str, params: Document) -> list[Document]:
        start = 0
        rows: list[Document] = []
        for _ in range(MAX_PAGES):
            envelope = await self.transport.call(method, {**params, "start": start})
            result = envelope.get("result")
            if method == "crm.stagehistory.list":
                result = obj(result).get("items")
            if not isinstance(result, list):
                raise PortalError("invalid_page")
            rows.extend(obj(row) for row in result)
            cursor = envelope.get("next")
            if cursor is None:
                if "total" in envelope and number(envelope["total"]) != len(rows):
                    raise PortalError("total_mismatch")
                return rows
            next_start = number(cursor)
            if next_start <= start or next_start != len(rows):
                raise PortalError("invalid_pagination")
            start = next_start
        raise PortalError("page_limit")

    async def sync_deal(
        self,
        deal_id: int,
        stage_ranks: Mapping[tuple[int, str], int],
        as_of: datetime,
        *,
        arbiter_author_id: int | None = None,
        correlation_window: timedelta = timedelta(seconds=15),
        overlap: timedelta = timedelta(minutes=5),
        defer_commit: bool = False,
    ) -> DealImport:
        """Read all pages, correlate scoped evidence, and return overlap deltas."""
        deal_id = number(deal_id, minimum=1)
        as_of = instant(as_of.isoformat())
        if correlation_window <= timedelta(0) or overlap < timedelta(0):
            raise ValueError("invalid cursor or correlation window")
        partition = str(deal_id)
        stages_stream, comments_stream = "stagehistory", "timeline"
        stage_cursor = self.db.watermark(stages_stream, partition)
        comment_cursor = self.db.watermark(comments_stream, partition)
        stages = await self._pages(
            "crm.stagehistory.list",
            {
                "entityTypeId": 2,
                "order": {"ID": "ASC"},
                "filter": {"OWNER_ID": deal_id},
                "select": [
                    "ID",
                    "OWNER_ID",
                    "TYPE_ID",
                    "CATEGORY_ID",
                    "STAGE_ID",
                    "CREATED_TIME",
                ],
            },
        )
        comments = await self._pages(
            "crm.timeline.comment.list",
            {
                "order": {"ID": "ASC"},
                "filter": {"ENTITY_TYPE": "deal", "ENTITY_ID": deal_id},
                "select": [
                    "ID",
                    "CREATED",
                    "ENTITY_ID",
                    "ENTITY_TYPE",
                    "AUTHOR_ID",
                    "COMMENT",
                ],
            },
        )
        stage_rows: dict[int, StageTransition] = {}
        complete = True
        stage_ids: set[int] = set()
        for row in stages:
            row_id = number(row.get("ID"), minimum=1)
            if row_id in stage_ids or number(row.get("OWNER_ID")) != deal_id:
                raise PortalError("history_scope_or_duplicate")
            stage_ids.add(row_id)
            at = instant(row.get("CREATED_TIME"))
            if at > as_of:
                continue
            category = number(row.get("CATEGORY_ID"))
            stage = row.get("STAGE_ID")
            rank = (
                stage_ranks.get((category, stage)) if isinstance(stage, str) else None
            )
            type_id = number(row.get("TYPE_ID"))
            if type_id not in (1, 2, 3, 5) or rank is None or rank < 0:
                complete = False
                continue
            stage_rows[row_id] = StageTransition(
                history_id=row_id,
                at=at,
                category_id=category,
                stage_rank=rank,
                type_id=cast(Literal[1, 2, 3, 5], type_id),
            )
        complete = complete and bool(stage_rows)
        comment_ids: set[int] = set()
        comments_at: dict[int, datetime] = {}
        timeline: dict[int, str] = {}
        trusted: dict[int, tuple[str, ...]] = {}
        for row in comments:
            row_id = number(row.get("ID"), minimum=1)
            if (
                row_id in comment_ids
                or row.get("ENTITY_TYPE") != "deal"
                or number(row.get("ENTITY_ID")) != deal_id
            ):
                raise PortalError("timeline_scope_or_duplicate")
            comment_ids.add(row_id)
            at = instant(row.get("CREATED"))
            if at > as_of:
                continue
            text = row.get("COMMENT")
            if not isinstance(text, str):
                raise PortalError("invalid_comment")
            comments_at[row_id], timeline[row_id] = at, text
            if (
                "[stage-arbiter:" in text
                and arbiter_author_id is not None
                and number(row.get("AUTHOR_ID")) == arbiter_author_id
            ):
                trusted[row_id] = tuple(MARKER.findall(text))
        ordered = sorted(stage_rows.values(), key=lambda r: (r.at, r.history_id))
        reversals = [
            (move, rollback)
            for previous, move, rollback in zip(ordered, ordered[1:], ordered[2:])
            if previous.category_id == move.category_id == rollback.category_id
            and previous.stage_rank == rollback.stage_rank != move.stage_rank
            and move.type_id in (2, 3)
            and rollback.type_id in (2, 3)
            and rollback.at - move.at <= correlation_window
        ]
        matches: dict[int, tuple[int, ...]] = {}
        excluded: set[int] = set()
        seen_markers: set[str] = set()
        for row_id, markers in trusted.items():
            candidates = [
                (move.history_id, rollback.history_id)
                for move, rollback in reversals
                if timedelta(0)
                <= comments_at[row_id] - rollback.at
                <= correlation_window
            ]
            if (
                len(markers) != 1
                or markers[0] in seen_markers
                or len(candidates) != 1
                or excluded.intersection(candidates[0])
            ):
                complete = False
                continue
            seen_markers.add(markers[0])
            matches[row_id] = candidates[0]
            excluded.update(candidates[0])
        if not complete:
            excluded.clear()
            matches.clear()
        normalized = tuple(
            row.model_copy(update={"arbiter_excluded": True})
            if row.history_id in excluded
            else row
            for row in ordered
        )
        stage_snapshot = comment_snapshot = None
        current_view = all(
            cursor is None or cursor.at <= as_of
            for cursor in (stage_cursor, comment_cursor)
        )
        imports: ImportBatch = ()
        if complete and current_view:
            captures = (
                (
                    stages_stream,
                    stage_cursor,
                    [Cursor(row.at, row.history_id) for row in normalized],
                    [row.model_dump(mode="json") for row in normalized],
                ),
                (
                    comments_stream,
                    comment_cursor,
                    [Cursor(at, row_id) for row_id, at in comments_at.items()],
                    [
                        {
                            "id": row_id,
                            "at": at.isoformat(),
                            "rollback_ids": matches.get(row_id, ()),
                        }
                        for row_id, at in sorted(comments_at.items())
                    ],
                ),
            )
            imports = tuple(
                (
                    stream,
                    cursor,
                    max(positions + ([cursor] if cursor else []), default=None),
                    Snapshot("crm", projection),
                )
                for stream, cursor, positions, projection in captures
            )
            if not defer_commit:
                stage_snapshot, comment_snapshot = self.db.commit_imports(
                    partition,
                    imports,
                    as_of,
                )
        # Include old transitions affected by a newly correlated marker.
        delta = tuple(
            row
            for row in normalized
            if stage_cursor is None
            or row.at >= stage_cursor.at - overlap
            or row.history_id in excluded
        )
        comment_delta = {
            key: timeline[key]
            for key, at in comments_at.items()
            if comment_cursor is None or at >= comment_cursor.at - overlap
        }
        return DealImport(
            delta,
            timeline,
            complete,
            stage_snapshot,
            comment_snapshot,
            normalized,
            comment_delta,
            imports,
        )

    async def read_openlines(self, dialog_id: int, deal_id: int) -> OpenLinesHistory:
        """Read a classical dialog and verified deal-bound session history."""
        session_id = None
        try:
            dialog = obj(
                (
                    await self.transport.call(
                        "imopenlines.dialog.get",
                        {
                            "CHAT_ID": number(dialog_id, minimum=1),
                        },
                    )
                ).get("result")
            )
            encoded = dialog.get("entity_data_1")
            parts = encoded.split("|") if isinstance(encoded, str) else []
            if (
                number(dialog.get("id")) != dialog_id
                or dialog.get("entity_type") != "LINES"
                or len(parts) < 6
                or parts[:2] != ["Y", "DEAL"]
                or number(parts[2]) != number(deal_id, minimum=1)
            ):
                raise PortalError("dialog_scope")
            session_id = number(parts[5], minimum=1)
            params: Document = {"SESSION_ID": session_id}
            messages: dict[int, Document] = {}
            cursors: set[int] = set()
            for _ in range(MAX_PAGES):
                result = obj(
                    (
                        await self.transport.call(
                            "imopenlines.session.history.get", params
                        )
                    ).get("result")
                )
                if number(result.get("sessionId")) != session_id:
                    raise PortalError("session_scope")
                raw = result.get("message")
                page = {} if raw == [] else obj(raw)
                page_ids: set[int] = set()
                for key, value in page.items():
                    message_id, row = number(key, minimum=1), obj(value)
                    if message_id in messages or number(row.get("id")) != message_id:
                        raise PortalError("invalid_message_id")
                    messages[message_id] = row
                    page_ids.add(message_id)
                more = result.get("hasNextPage")
                if more is False:
                    return OpenLinesHistory(
                        "observed",
                        session_id,
                        tuple(messages[key] for key in sorted(messages)),
                    )
                cursor = number(result.get("nextId"), minimum=1)
                stamp = number(result.get("nextDate"), minimum=1)
                if more is not True or cursor in cursors or cursor not in page_ids:
                    raise PortalError("invalid_pagination")
                cursors.add(cursor)
                params.update(LAST_ID=cursor, LAST_DATE=stamp)
            raise PortalError("page_limit")
        except NoAccess:
            return OpenLinesHistory("no_access", session_id)
        except PortalError:
            return OpenLinesHistory("incomplete", session_id)

    async def read_timeman_settings(self) -> Document:
        """Read current Timeman constraints for date-specific schedule verification."""
        return obj((await self.transport.call("timeman.settings", {})).get("result"))

    async def calendar(
        self,
        opened_at: datetime,
        as_of: datetime,
        timezone: ZoneInfo,
        *,
        verified_days: Mapping[date, tuple[WorkInterval, ...]] | None = None,
    ) -> tuple[Literal["timeman", "fallback"], tuple[WorkInterval, ...]]:
        """Materialize proven dated schedules and use weekday fallback for gaps."""
        start, stop = instant(opened_at.isoformat()), instant(as_of.isoformat())
        if stop < start:
            raise ValueError("invalid calendar range")

        day, last = start.astimezone(timezone).date(), stop.astimezone(timezone).date()
        intervals: list[WorkInterval] = []
        source: Literal["timeman", "fallback"] = "timeman"
        while day <= last:
            if verified_days is not None and day in verified_days:
                for interval in verified_days[day]:
                    next_day = (
                        interval.end.astimezone(timezone) - timedelta(microseconds=1)
                    ).date()
                    if (
                        interval.start.astimezone(timezone).date() != day
                        or next_day != day
                    ):
                        raise ValueError(
                            "split verified intervals by portal-local date"
                        )
                    intervals.append(interval)
            else:
                source = "fallback"
                if day.weekday() < 5:
                    intervals.append(
                        WorkInterval(
                            start=datetime.combine(day, day_time(9), timezone),
                            end=datetime.combine(day, day_time(18), timezone),
                        )
                    )
            if day == last:
                break
            day += timedelta(days=1)
        return source, tuple(intervals)

    async def write_risk(
        self,
        request: RiskWrite,
        key: str,
        *,
        group: str | None = None,
    ) -> None:
        """Apply the specified score and create at most one CRITICAL task per key."""
        if request.dry_run:
            return
        if not key.strip() or len(key) > 128:
            raise ValueError("invalid idempotency key")
        if request.level == "CRITICAL" and request.responsible_id is None:
            raise ValueError("CRITICAL task requires a responsible ID")
        score = format(
            abs(request.score) if request.score.is_zero() else request.score, ".2f"
        )
        payload_hash = digest(
            canonical_json({**request.model_dump(mode="json"), "score": score})
        )
        if self.db.reserve_write(key, "risk", payload_hash, group=group):
            reply = await self.transport.call(
                "crm.deal.update",
                {
                    "id": request.deal_id,
                    "fields": {
                        "UF_CRM_RISK_SCORE": score,
                        "UF_CRM_RISK_LEVEL": request.level,
                        "UF_CRM_STAGE_BOUNCES": request.bounces,
                    },
                },
            )
            if reply.get("result") is not True:
                raise PortalError("risk_write_unconfirmed")
            self.db.complete_write(key, "risk")
        if not self.db.write_done(key, "risk"):
            raise PortalError("risk_write_pending")
        if request.level == "CRITICAL" and self.db.reserve_write(
            key,
            "task",
            payload_hash,
            group=group,
        ):
            reply = await self.transport.call(
                "tasks.task.add",
                {
                    "fields": {
                        "TITLE": "Review CRITICAL deal risk",
                        "RESPONSIBLE_ID": request.responsible_id,
                        "UF_CRM_TASK": [f"D_{request.deal_id}"],
                    },
                },
            )
            number(obj(obj(reply.get("result")).get("task")).get("id"), minimum=1)
            self.db.complete_write(key, "task")
