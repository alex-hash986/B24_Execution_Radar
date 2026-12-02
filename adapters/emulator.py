"""Offline REST emulator built from the sanitized live coverage fixture."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

from adapters.bitrix_client import Document, NoAccess, PortalError, number, obj

Scenario = Literal["ping_pong", "arbiter", "quiet_drop", "access_error"]
FIXTURE = (
    Path(__file__).resolve().parents[1]
    / "fixtures"
    / "live_snapshots"
    / "capture-a4ebf62d67af452c909c29beaae500bd.json"
)
ORIGIN = datetime(2026, 1, 5, 9, tzinfo=UTC)
ARBITER_AUTHOR_ID = 9001


class Emulator:
    """Provide deterministic pages and keep write effects in memory."""

    def __init__(
        self,
        fixture: Path = FIXTURE,
        *,
        scenario: Scenario = "ping_pong",
        page_size: int = 2,
    ) -> None:
        self.observations = obj(
            obj(json.loads(fixture.read_text(encoding="utf-8"))).get("observations")
        )
        self.scenario = scenario
        self.page_size = number(page_size, minimum=1)
        self.deal_fields: dict[int, Document] = {}
        self.tasks: list[Document] = []

    def _page(
        self, rows: list[Document], payload: Document, *, nested: bool
    ) -> Document:
        start = number(payload.get("start", 0))
        batch = rows[start : start + self.page_size]
        result: Document = {
            "result": {"items": batch} if nested else batch,
            "total": len(rows),
        }
        if start + len(batch) < len(rows):
            result["next"] = start + len(batch)
        return result

    def _stages(self, deal: int) -> list[Document]:
        observation = obj(self.observations.get(f"deal_{deal}", {}))
        rows = observation.get("rows", [])
        if not isinstance(rows, list):
            raise PortalError("invalid_fixture")
        return [
            {
                "ID": str(row["history_alias"]),
                "OWNER_ID": str(deal),
                "CATEGORY_ID": str(row["category_alias"]),
                "TYPE_ID": str(row["type_id"]),
                "STAGE_ID": str(row["stage_alias"]),
                "CREATED_TIME": (
                    ORIGIN + timedelta(microseconds=number(row["relative_us"]))
                ).isoformat(),
            }
            for row in map(obj, rows)
        ]

    def _history(self, payload: Document) -> Document:
        session = number(payload.get("SESSION_ID"), minimum=1)
        if session != 102 or self.scenario == "access_error":
            raise NoAccess("no_access")
        count = number(obj(self.observations["dialog_2"])["message_count"], minimum=1)
        start = count if "LAST_ID" not in payload else number(payload["LAST_ID"]) - 1
        ids = list(range(start, max(0, start - self.page_size), -1))
        messages: dict[str, Document] = {}
        for message_id in ids:
            author = 11 if message_id % 2 else 22
            if message_id == count and self.scenario != "quiet_drop":
                author = 22
            at = ORIGIN + timedelta(minutes=message_id)
            messages[str(message_id)] = {
                "id": message_id,
                "date": at.isoformat(),
                "author_id": author,
                "text": "Synthetic customer request"
                if author == 11
                else "Synthetic reply",
            }
        more = bool(ids and ids[-1] > 1)
        result: Document = {
            "sessionId": session,
            "message": messages,
            "hasNextPage": more,
        }
        if more:
            boundary = ids[-1]
            result.update(
                nextId=boundary,
                nextDate=int((ORIGIN + timedelta(minutes=boundary)).timestamp()),
            )
        return {"result": result}

    async def call(self, method: str, payload: Document) -> Document:
        """Serve the same allowlisted REST envelope as the cloud transport."""
        if method == "crm.stagehistory.list":
            if payload.get("entityTypeId") != 2:
                raise PortalError("invalid_entity")
            deal = number(obj(payload["filter"])["OWNER_ID"], minimum=1)
            return self._page(self._stages(deal), payload, nested=True)
        if method == "crm.timeline.comment.list":
            deal = number(obj(payload["filter"])["ENTITY_ID"], minimum=1)
            stages = self._stages(deal)
            comments: list[Document] = []
            if len(stages) >= 3:
                comments.append(
                    {
                        "ID": 200,
                        "CREATED": stages[-1]["CREATED_TIME"],
                        "ENTITY_ID": deal,
                        "ENTITY_TYPE": "deal",
                        "AUTHOR_ID": ARBITER_AUTHOR_ID
                        if self.scenario == "arbiter"
                        else 11,
                        "COMMENT": "[stage-arbiter:synthetic-rollback]"
                        if self.scenario == "arbiter"
                        else "Synthetic transition note",
                    }
                )
            return self._page(comments, payload, nested=False)
        if method == "imopenlines.dialog.get":
            dialog = number(payload.get("CHAT_ID"), minimum=1)
            observation = obj(self.observations.get(f"dialog_{dialog}", {}))
            if (
                self.scenario == "access_error"
                or observation.get("status") != "observed"
            ):
                raise NoAccess("no_access")
            return {
                "result": {
                    "id": dialog,
                    "entity_type": "LINES",
                    "entity_data_1": f"Y|DEAL|1|N|N|{100 + dialog}|0|0|0|0",
                }
            }
        if method == "imopenlines.session.history.get":
            return self._history(payload)
        if method == "timeman.settings":
            keys = obj(self.observations["timeman.settings"]).get("schedule_fields")
            if not isinstance(keys, list):
                raise PortalError("invalid_fixture")
            return {"result": {key: 0 for key in keys if isinstance(key, str)}}
        if method == "crm.deal.update":
            deal = number(payload.get("id"), minimum=1)
            self.deal_fields.setdefault(deal, {}).update(obj(payload.get("fields")))
            return {"result": True}
        if method == "tasks.task.add":
            self.tasks.append(obj(payload.get("fields")))
            return {"result": {"task": {"id": len(self.tasks)}}}
        raise PortalError("method_not_allowed")
