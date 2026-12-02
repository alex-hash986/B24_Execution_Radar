"""Offline regression checks for the live smoke findings."""

from datetime import datetime
from decimal import Decimal
from email.message import Message
from io import BytesIO
from unittest import TestCase
from unittest.mock import patch
from urllib.error import HTTPError

from core.contracts import E2Input, WorkInterval, audit_session
from ops.capture_live_fixtures import HOST, CaptureError, Portal


class LiveSmokeTests(TestCase):
    """Check fixed REST diagnostics and the E2 fallback calculation."""

    def test_bad_request_diagnostics(self) -> None:
        portal = Portal(f"https://{HOST}/rest/1/synthetic/")
        cases = (
            (b'{"error":"ACCESS_ERROR"}', "no_access"),
            (b'{"error":"OTHER_ERROR"}', "http_error"),
            (b"not JSON", "http_error"),
        )
        for body, expected in cases:
            with self.subTest(expected=expected, body=body):
                error = HTTPError(HOST, 400, "Bad Request", Message(), BytesIO(body))
                with (
                    patch.object(portal._opener, "open", side_effect=error),
                    self.assertRaises(CaptureError) as caught,
                ):
                    portal.call("imopenlines.dialog.get", {"CHAT_ID": 1})
                self.assertEqual(str(caught.exception), expected)

    def test_fallback_counts_working_time_across_weekend(self) -> None:
        def at(day: int, hour: int) -> datetime:
            return datetime.fromisoformat(f"2026-12-{day:02}T{hour:02}:00:00+07:00")

        data = E2Input(
            session_id=1,
            opened_at=at(4, 17),
            first_human_response_at=at(7, 10),
            resolved_at=at(7, 11),
            as_of=at(7, 12),
            schedule_source="fallback",
            work_intervals=tuple(
                WorkInterval(start=at(day, 9), end=at(day, 18)) for day in (4, 7)
            ),
            history_complete=False,
        )
        result = audit_session(data, None, {})
        self.assertEqual(result.net_first_response_sec, Decimal("7200.00"))
        self.assertEqual(result.net_resolution_sec, Decimal("10800.00"))
        self.assertEqual(result.schedule_source, "fallback")
        self.assertEqual(result.verdict, "insufficient_evidence")
