"""Capture allowlisted, minimized Bitrix24 observations without portal writes."""

import argparse
import json
import os
import re
import sys
import tempfile
import time
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4

HOST = "b24-c53p0d.bitrix24.ru"
WEBHOOK_ENV = "B24_RADAR_WEBHOOK_URL"
V2_DIALOG = "imopenlines.v2.dialog.get"
V2_HISTORY = "imopenlines.v2.session.history.get"
METHODS = frozenset(
    {
        "methods",
        "method.get",
        "crm.stagehistory.list",
        "crm.deal.userfield.list",
        "timeman.status",
        "timeman.settings",
        "imopenlines.dialog.get",
        "imopenlines.session.history.get",
        V2_DIALOG,
        V2_HISTORY,
    }
)
MAX_PAGES = 100
MAX_BODY = 8 * 1024 * 1024
OUT = Path(__file__).resolve().parents[1] / "fixtures" / "live_snapshots"
Document = dict[str, Any]  # Untrusted JSON boundary. Export only explicit projections.


class CaptureError(Exception):
    """A fixed diagnostic code suitable for logs and fixture output."""


class NoRedirect(HTTPRedirectHandler):
    """Keep the webhook credential on the configured origin."""

    def http_error_302(
        self, req: Any, fp: Any, code: int, msg: str, headers: Any
    ) -> Any:
        raise CaptureError("redirect")

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


class Portal:
    """Origin-pinned, rate-limited transport for read methods."""

    def __init__(self, webhook: str) -> None:
        if not re.fullmatch(
            rf"https://{re.escape(HOST)}/rest/[1-9][0-9]*/[A-Za-z0-9_-]+/?", webhook
        ):
            raise CaptureError("invalid_webhook")
        self._base = webhook.rstrip("/")
        self._opener = build_opener(NoRedirect())
        self._last_start: float | None = None
        self._paused = False

    def call(self, method: str, payload: Document) -> Document:
        """Call a fixed read method and return the response envelope."""
        if self._paused:
            raise CaptureError("rate_limited")
        if method not in METHODS:
            raise CaptureError("method_not_allowed")
        if self._last_start is not None:
            while (remaining := 0.5 - (time.monotonic() - self._last_start)) > 0:
                time.sleep(remaining)
        request = Request(
            f"{self._base}/{method}.json",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            method="POST",
        )
        self._last_start = time.monotonic()
        try:
            with self._opener.open(request, timeout=20) as response:
                raw = response.read(MAX_BODY + 1)
            if len(raw) > MAX_BODY:
                raise CaptureError("response_too_large")
            envelope = object_json(json.loads(raw))
        except HTTPError as exc:
            codes = {
                401: "no_access",
                403: "no_access",
                404: "unsupported",
                429: "rate_limited",
            }
            self._paused = exc.code == 429
            with exc:
                code = codes.get(exc.code, "http_error")
                if exc.code == 400:
                    try:
                        body = exc.read(MAX_BODY + 1)
                        if len(body) <= MAX_BODY:
                            error_payload = json.loads(body)
                            if (
                                isinstance(error_payload, dict)
                                and error_payload.get("error") == "ACCESS_ERROR"
                            ):
                                code = "no_access"
                    except (OSError, ValueError):
                        pass
            raise CaptureError(code) from None
        except (URLError, OSError):
            raise CaptureError("transport_error") from None
        except (UnicodeError, ValueError):
            raise CaptureError("invalid_json") from None
        error = envelope.get("error")
        if isinstance(error, str):
            code = {
                "ERROR_METHOD_NOT_FOUND": "unsupported",
                "METHOD_NOT_FOUND": "unsupported",
                "insufficient_scope": "no_access",
                "ACCESS_DENIED": "no_access",
                "ACCESS_ERROR": "no_access",
                "QUERY_LIMIT_EXCEEDED": "rate_limited",
                "OPERATION_TIME_LIMIT": "rate_limited",
                "INVALID_CREDENTIALS": "no_access",
            }.get(error, "api_error")
            self._paused = code == "rate_limited"
            raise CaptureError(code)
        if "result" not in envelope:
            raise CaptureError("invalid_shape")
        return envelope


def object_json(value: object) -> Document:
    """Narrow an API JSON object."""
    if not isinstance(value, dict):
        raise CaptureError("invalid_shape")
    return value


def number(value: object) -> int:
    """Parse a nonnegative integer from REST."""
    if type(value) is int and 0 <= value <= 2**63 - 1:
        return value
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,18}", value):
        return int(value)
    raise CaptureError("invalid_integer")


def rows_json(value: object) -> list[Document]:
    """Validate a list response before projection."""
    if not isinstance(value, list):
        raise CaptureError("invalid_shape")
    return [object_json(row) for row in value]


def paged(
    portal: Portal, method: str, params: Document, *, nested: bool = False
) -> tuple[list[Document], int]:
    """Traverse all next/start pages and reject malformed or stalled cursors."""
    rows: list[Document] = []
    start = 0
    for page in range(1, MAX_PAGES + 1):
        reply = portal.call(method, {**params, "start": start})
        result = reply["result"]
        if nested:
            result = object_json(result).get("items")
        items = rows_json(result)
        rows.extend(items)
        cursor = reply.get("next")
        if cursor is None:
            if "total" in reply and number(reply["total"]) != len(rows):
                raise CaptureError("total_mismatch")
            return rows, page
        next_start = number(cursor)
        if not items or next_start <= start or next_start != start + len(items):
            raise CaptureError("invalid_pagination")
        start = next_start
    raise CaptureError("page_limit")


def stage_capture(portal: Portal, deal_id: int) -> Document:
    """Collect stage movement types and elapsed chronology using local aliases."""
    rows, pages = paged(
        portal,
        "crm.stagehistory.list",
        {
            "entityTypeId": 2,
            "order": {"ID": "ASC"},
            "filter": {"OWNER_ID": deal_id},
            "select": [
                "ID",
                "OWNER_ID",
                "TYPE_ID",
                "CREATED_TIME",
                "CATEGORY_ID",
                "STAGE_ID",
                "STAGE_SEMANTIC_ID",
            ],
        },
        nested=True,
    )
    previous_id = 0
    times: list[datetime] = []
    projected: list[Document] = []
    stages: dict[tuple[int, str], int] = {}
    categories: dict[int, int] = {}
    for ordinal, row in enumerate(rows, 1):
        history_id = number(row.get("ID"))
        if history_id <= previous_id or number(row.get("OWNER_ID")) != deal_id:
            raise CaptureError("history_scope_or_order")
        previous_id = history_id
        history_type = number(row.get("TYPE_ID"))
        if history_type not in (1, 2, 3, 5):
            raise CaptureError("unexpected_type_id")
        category = number(row.get("CATEGORY_ID"))
        stage, semantic = row.get("STAGE_ID"), row.get("STAGE_SEMANTIC_ID")
        if not isinstance(stage, str) or not stage or semantic not in ("P", "S", "F"):
            raise CaptureError("invalid_stage")
        raw_date = row.get("CREATED_TIME")
        if not isinstance(raw_date, str):
            raise CaptureError("invalid_timestamp")
        try:
            instant = datetime.fromisoformat(raw_date)
        except ValueError:
            raise CaptureError("invalid_timestamp") from None
        if instant.utcoffset() is None:
            raise CaptureError("invalid_timestamp")
        times.append(instant.astimezone(UTC))
        projected.append(
            {
                "history_alias": ordinal,
                "type_id": history_type,
                "category_alias": categories.setdefault(category, len(categories) + 1),
                "stage_alias": stages.setdefault((category, stage), len(stages) + 1),
                "semantic": semantic,
            }
        )
    if not times:
        raise CaptureError("empty_history")
    origin = min(times)
    for row, instant in zip(projected, times, strict=True):
        delta = instant - origin
        row["relative_us"] = (
            delta.days * 86400 + delta.seconds
        ) * 1000000 + delta.microseconds
    return {"pages": pages, "rows": projected}


def probe_method(portal: Portal, method: str) -> Document:
    """Preserve only boolean capability flags."""
    result = object_json(portal.call("method.get", {"name": method})["result"])
    exists, available = result.get("isExisting"), result.get("isAvailable")
    if not isinstance(exists, bool) or not isinstance(available, bool):
        raise CaptureError("invalid_shape")
    return {"exists": exists, "available": available}


def session_history(portal: Portal, method: str, session_id: int) -> Document:
    """Read history pages and export shape/counts without source text or IDs."""
    params: Document = {"SESSION_ID": session_id}
    seen: set[int] = set()
    message_ids: set[int] = set()
    for page in range(1, MAX_PAGES + 1):
        result = object_json(portal.call(method, params)["result"])
        if number(result.get("sessionId")) != session_id:
            raise CaptureError("session_scope")
        message = result.get("message")
        if message != []:
            for source_id, raw in object_json(message).items():
                item = object_json(raw)
                key = number(source_id)
                if not key or key in message_ids or number(item.get("id")) != key:
                    raise CaptureError("invalid_message_id")
                message_ids.add(key)
        more = result.get("hasNextPage")
        if more is False:
            return {"pages": page, "message_count": len(message_ids)}
        if more is not True:
            raise CaptureError("invalid_pagination")
        cursor = number(result.get("nextId"))
        stamp = number(result.get("nextDate"))
        if not cursor or not stamp or cursor in seen or cursor not in message_ids:
            raise CaptureError("invalid_pagination")
        seen.add(cursor)
        params.update({"LAST_ID": cursor, "LAST_DATE": stamp})
    raise CaptureError("page_limit")


def dialog_capture(portal: Portal, dialog_id: int, preferred: set[str]) -> Document:
    """Check the dialog and its current session, trying confirmed v2 readers first."""
    dialog = "imopenlines.dialog.get"
    history = "imopenlines.session.history.get"
    route = "classic"
    for candidate in (V2_DIALOG, dialog):
        if candidate == V2_DIALOG and candidate not in preferred:
            continue
        try:
            data = object_json(portal.call(candidate, {"CHAT_ID": dialog_id})["result"])
            if (
                number(data.get("id")) != dialog_id
                or data.get("entity_type") != "LINES"
            ):
                raise CaptureError("dialog_scope")
            encoded = data.get("entity_data_1")
            parts = encoded.split("|") if isinstance(encoded, str) else []
            if len(parts) < 6 or not (session_id := number(parts[5])):
                raise CaptureError("missing_session")
        except CaptureError:
            if candidate == dialog:
                raise
        else:
            route = "v2" if candidate == V2_DIALOG else "classic"
            break
    if V2_HISTORY in preferred:
        try:
            stats = session_history(portal, V2_HISTORY, session_id)
        except CaptureError:
            pass
        else:
            return {"dialog_route": route, "history_route": "v2", **stats}
    return {
        "dialog_route": route,
        "history_route": "classic",
        **session_history(portal, history, session_id),
    }


def timeman_capture(portal: Portal, method: str) -> Document:
    """Describe recognizable workday fields without employee data or actual times."""
    result = object_json(portal.call(method, {})["result"])
    if method == "timeman.status":
        state = result.get("STATUS")
        if state not in ("OPENED", "CLOSED", "PAUSED", "EXPIRED"):
            raise CaptureError("invalid_workday_status")
        return {"workday_status": state}
    keys = ("UF_TM_MAX_START", "UF_TM_MIN_FINISH", "UF_TM_MIN_DURATION")
    return {"schedule_fields": [key for key in keys if key in result]}


def capture(portal: Portal) -> Document:
    """Collect independent observations with fixed error codes."""
    from collections.abc import Callable

    observations: dict[str, Document] = {}

    def observe(key: str, operation: Callable[[], Document]) -> Document:
        try:
            item = {"status": "observed", **operation()}
        except CaptureError as exc:
            item = {"status": str(exc)}
        observations[key] = item
        return item

    def namespace() -> Document:
        methods = portal.call("methods", {})["result"]
        if not isinstance(methods, list) or not all(
            isinstance(x, str) for x in methods
        ):
            raise CaptureError("invalid_shape")
        return {
            "visible_v2_count": len(
                {m for m in methods if m.startswith("imopenlines.v2.")}
            )
        }

    observe("openlines_namespace", namespace)
    preferred = {
        method
        for method in (V2_DIALOG, V2_HISTORY)
        if observe(method, partial(probe_method, portal, method)).get("available")
        is True
    }
    for ordinal, deal in enumerate((9, 31, 33), 1):
        observe(f"deal_{ordinal}", partial(stage_capture, portal, deal))
    for ordinal, dialog in enumerate((69, 71, 73), 1):
        observe(f"dialog_{ordinal}", partial(dialog_capture, portal, dialog, preferred))
    for method in ("timeman.status", "timeman.settings"):
        observe(method, partial(timeman_capture, portal, method))

    def userfields() -> Document:
        fields, pages = paged(
            portal, "crm.deal.userfield.list", {"order": {"ID": "ASC"}}
        )
        ids = [number(field.get("ID")) for field in fields]
        if ids != sorted(set(ids)) or 0 in ids:
            raise CaptureError("invalid_field_ids")
        return {"pages": pages, "field_count": len(fields)}

    observe("crm.deal.userfield.list", userfields)
    return {"fixture_version": 1, "observations": observations}


def main() -> int:
    """Collect explicitly requested live observations and atomically export JSON."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--live", action="store_true", help=f"Read {HOST} via {WEBHOOK_ENV}"
    )
    args = parser.parse_args()
    if not args.live:
        parser.print_help()
        return 0
    try:
        portal = Portal(os.environ.get(WEBHOOK_ENV, ""))
        OUT.mkdir(parents=True, exist_ok=True)
        lock = OUT / ".capture.lock"
        try:
            fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            raise CaptureError("capture_already_locked") from None
        try:
            os.close(fd)
            artifact = capture(portal)
            target = OUT / f"capture-{uuid4().hex}.json"
            temp = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w", encoding="utf-8", newline="\n", dir=OUT, delete=False
                ) as handle:
                    temp = Path(handle.name)
                    json.dump(
                        artifact, handle, indent=2, sort_keys=True, allow_nan=False
                    )
                    handle.write("\n")
                temp.replace(target)
            finally:
                if temp is not None:
                    temp.unlink(missing_ok=True)
        finally:
            lock.unlink()
        print(target)
        return (
            0
            if all(
                item["status"] == "observed"
                for item in artifact["observations"].values()
            )
            else 2
        )
    except CaptureError as exc:
        print(f"capture failed: {exc}", file=sys.stderr)
    except OSError:
        print("capture failed: local_io_error", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
