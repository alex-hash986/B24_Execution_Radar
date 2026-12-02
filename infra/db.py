"""Scoped SQLite storage for imports, cycle leases and write receipts."""

import hashlib
import json
import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal
from uuid import uuid4

from core.contracts import CycleContext

SCHEMA_VERSION = 2
Mode = Literal["emulator", "cloud"]
Source = Literal["crm", "openlines", "timeman"]


def utc(value: datetime) -> str:
    """Serialize an aware instant as fixed-width UTC."""
    if value.utcoffset() is None:
        raise ValueError("timezone required")
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def canonical_json(value: object) -> str:
    """Encode pre-normalized JSON data for storage and hashing."""
    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )


def digest(value: str) -> str:
    """Hash UTF-8 text for exact comparison."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


@dataclass(frozen=True, order=True)
class Cursor:
    """Ordered source position."""

    at: datetime
    source_id: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "at", datetime.fromisoformat(utc(self.at)))
        if self.source_id < 0:
            raise ValueError("negative source ID")


@dataclass(frozen=True)
class Snapshot:
    """An export-safe projection of a source traversal."""

    source: Source
    payload: object
    complete: bool = True
    snapshot_id: str = field(default_factory=lambda: uuid4().hex)


@dataclass(frozen=True)
class Claim:
    """Result of checking a cycle idempotency key."""

    state: Literal["claimed", "running", "completed"]
    cycle_id: str
    token: str | None = None
    retry_after: timedelta | None = None
    response_json: str | None = None
    reclaimed: bool = False


@dataclass(frozen=True)
class Audit:
    """One export-safe cycle audit."""

    module: Literal["E1", "E2", "E3"]
    subject: str
    payload: object
    snapshot_id: str | None = None
    contract_version: str = "v1"


ImportBatch = Sequence[tuple[str, Cursor | None, Cursor | None, Snapshot]]


class Conflict(RuntimeError):
    """The key or expected watermark conflicts with stored state."""


class PendingWrite(Conflict):
    """A receipt exists and the portal outcome requires reconciliation."""


class LeaseLost(RuntimeError):
    """The caller no longer owns an active lease."""


class Database:
    """Bind one tenant and portal to one local SQLite mode."""

    def __init__(self, root: Path, mode: Mode, tenant_id: str, portal_id: str) -> None:
        if mode not in ("emulator", "cloud") or not tenant_id or not portal_id:
            raise ValueError("invalid database scope")
        self.path = root / "var" / f"{mode}.sqlite3"
        self.scope = (tenant_id, portal_id)

    def connect(self) -> sqlite3.Connection:
        """Open a configured connection. The caller owns its lifetime."""
        if sqlite3.sqlite_version_info < (3, 37):
            raise RuntimeError("SQLite 3.37+ required")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, isolation_level=None)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA busy_timeout=5000")
            db.execute("PRAGMA foreign_keys=ON")
            if db.execute("PRAGMA user_version").fetchone()[0] not in (
                0,
                1,
                SCHEMA_VERSION,
            ):
                raise RuntimeError("unsupported SQLite schema")
            if (
                db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal"
                or db.execute("PRAGMA foreign_keys").fetchone()[0] != 1
                or db.execute("PRAGMA busy_timeout").fetchone()[0] != 5000
            ):
                raise RuntimeError("SQLite configuration failed")
        except BaseException:
            db.close()
            raise
        return db

    def initialize(self) -> None:
        """Create the schema or add the v2 receipt table to a v1 database."""
        with closing(self.connect()) as db:
            if db.execute("PRAGMA user_version").fetchone()[0] < SCHEMA_VERSION:
                schema = (
                    Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
                )
                db.executescript(schema)
            if db.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION:
                raise RuntimeError("SQLite schema version mismatch")

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            yield db

    def _cursor(
        self, db: sqlite3.Connection, stream: str, partition: str
    ) -> Cursor | None:
        row = db.execute(
            "SELECT cursor_time_utc, cursor_source_id FROM sync_watermarks "
            "WHERE tenant_id=? AND portal_id=? AND stream=? AND partition_key=?",
            (*self.scope, stream, partition),
        ).fetchone()
        return Cursor(datetime.fromisoformat(row[0]), row[1]) if row else None

    def watermark(self, stream: str, partition: str) -> Cursor | None:
        """Load the last fully committed position."""
        with closing(self.connect()) as db:
            return self._cursor(db, stream, partition)

    def commit_import(
        self,
        stream: str,
        partition: str,
        expected: Cursor | None,
        position: Cursor | None,
        snapshot: Snapshot,
        now: datetime,
    ) -> str | None:
        """Atomically store a complete snapshot and advance its cursor by CAS."""
        if not snapshot.complete:
            return None
        return self.commit_imports(
            partition, ((stream, expected, position, snapshot),), now
        )[0]

    def commit_imports(
        self,
        partition: str,
        imports: Sequence[tuple[str, Cursor | None, Cursor | None, Snapshot]],
        now: datetime,
    ) -> tuple[str, ...]:
        """Commit related complete streams together, or reject all of them."""
        with self._write() as db:
            return self._commit_imports(db, partition, imports, now)

    def _commit_imports(
        self,
        db: sqlite3.Connection,
        partition: str,
        imports: Sequence[tuple[str, Cursor | None, Cursor | None, Snapshot]],
        now: datetime,
    ) -> tuple[str, ...]:
        stamp = utc(now)
        ids = []
        for stream, expected, position, snapshot in imports:
            if not snapshot.complete:
                raise ValueError("snapshot is incomplete")
            if expected is not None and (position is None or position < expected):
                raise ValueError("cursor regression")
            if self._cursor(db, stream, partition) != expected:
                raise Conflict("watermark changed")
            self._insert_snapshot(db, snapshot, stamp)
            snapshot_id = snapshot.snapshot_id
            if position is not None:
                db.execute(
                    "INSERT INTO sync_watermarks VALUES (?,?,?,?,?,?,?,?) "
                    "ON CONFLICT (tenant_id, portal_id, stream, partition_key) DO UPDATE SET "
                    "cursor_time_utc=excluded.cursor_time_utc, "
                    "cursor_source_id=excluded.cursor_source_id, "
                    "snapshot_id=excluded.snapshot_id, updated_at_utc=excluded.updated_at_utc",
                    (
                        *self.scope,
                        stream,
                        partition,
                        utc(position.at),
                        position.source_id,
                        snapshot_id,
                        stamp,
                    ),
                )
            ids.append(snapshot_id)
        return tuple(ids)

    def _insert_snapshot(
        self,
        db: sqlite3.Connection,
        snapshot: Snapshot,
        stamp: str,
    ) -> None:
        payload = canonical_json(snapshot.payload)
        db.execute(
            "INSERT INTO portal_snapshots VALUES (?,?,?,?,?,?,?,?)",
            (
                *self.scope,
                snapshot.snapshot_id,
                stamp,
                snapshot.source,
                digest(payload),
                int(snapshot.complete),
                payload,
            ),
        )

    def claim(self, context: CycleContext, now: datetime, ttl: timedelta) -> Claim:
        """Claim a cycle, return its saved response or report the active lease."""
        if (context.tenant_id, context.portal_id) != self.scope or ttl <= timedelta(0):
            raise ValueError("invalid cycle scope or lease")
        stamp, deadline = utc(now), utc(now + ttl)
        key = (*self.scope, context.idempotency_key)
        with self._write() as db:
            row = db.execute(
                "SELECT * FROM evaluation_cycles WHERE tenant_id=? AND portal_id=? "
                "AND idempotency_key=?",
                key,
            ).fetchone()
            token = uuid4().hex
            if row is None:
                cycle_id = uuid4().hex
                db.execute(
                    "INSERT INTO evaluation_cycles VALUES (?,?,?,?,?,?,?,?,?,NULL)",
                    (
                        *self.scope,
                        cycle_id,
                        context.idempotency_key,
                        context.context_sha256,
                        utc(context.as_of),
                        "running",
                        token,
                        deadline,
                    ),
                )
            else:
                if row["context_sha256"] != context.context_sha256 or row[
                    "as_of_utc"
                ] != utc(context.as_of):
                    raise Conflict("idempotency context mismatch")
                cycle_id = str(row["cycle_id"])
                if row["state"] == "completed":
                    return Claim(
                        "completed", cycle_id, response_json=row["response_json"]
                    )
                if row["state"] == "running" and row["lease_until_utc"] > stamp:
                    return Claim(
                        "running",
                        cycle_id,
                        retry_after=(
                            datetime.fromisoformat(row["lease_until_utc"]) - now
                        ),
                    )
                db.execute(
                    "UPDATE evaluation_cycles SET state='running', claim_token=?, "
                    "lease_until_utc=? WHERE tenant_id=? AND portal_id=? AND cycle_id=?",
                    (token, deadline, *self.scope, cycle_id),
                )
        return Claim("claimed", cycle_id, token, reclaimed=row is not None)

    def finish(
        self,
        claim: Claim,
        now: datetime,
        *,
        response: object = None,
        failed: bool = False,
        audits: Sequence[Audit] = (),
        telemetry: Sequence[Mapping[str, object]] = (),
        imports: Sequence[tuple[str, ImportBatch]] = (),
        snapshots: Sequence[Snapshot] = (),
    ) -> None:
        """Finish a current claim with atomic audits, telemetry and response."""
        with self._write() as db:
            changed = db.execute(
                "UPDATE evaluation_cycles SET state=?, response_json=? "
                "WHERE tenant_id=? AND portal_id=? AND cycle_id=? AND claim_token=? "
                "AND state='running' AND lease_until_utc>?",
                (
                    "failed" if failed else "completed",
                    None if failed else canonical_json(response),
                    *self.scope,
                    claim.cycle_id,
                    claim.token,
                    utc(now),
                ),
            ).rowcount
            if changed != 1:
                raise LeaseLost("cycle lease expired or replaced")
            for partition, batch in imports:
                self._commit_imports(db, partition, batch, now)
            for snapshot in snapshots:
                self._insert_snapshot(db, snapshot, utc(now))
            db.executemany(
                "INSERT INTO cycle_audits VALUES (?,?,?,?,?,?,?,?)",
                (
                    (
                        *self.scope,
                        claim.cycle_id,
                        item.module,
                        item.subject,
                        item.snapshot_id,
                        item.contract_version,
                        canonical_json(item.payload),
                    )
                    for item in audits
                ),
            )
            previous_attempt: int = db.execute(
                "SELECT coalesce(max(attempt), 0) FROM cycle_telemetry "
                "WHERE tenant_id=? AND portal_id=? AND cycle_id=?",
                (*self.scope, claim.cycle_id),
            ).fetchone()[0]
            db.executemany(
                "INSERT INTO cycle_telemetry VALUES "
                "(:tenant_id,:portal_id,:cycle_id,:stage,:attempt,:mode,:elapsed_ms,"
                ":provider,:model,:pricing_revision,:tokens_in,:tokens_out,:cost_rub_e8,"
                ":fallback_reason)",
                (
                    {
                        **item,
                        "attempt": previous_attempt + int(str(item["attempt"])),
                        "tenant_id": self.scope[0],
                        "portal_id": self.scope[1],
                        "cycle_id": claim.cycle_id,
                    }
                    for item in telemetry
                ),
            )

    def response(self, cycle_id: str | None = None) -> str | None:
        """Read a completed response in the configured scope."""
        query = (
            "SELECT response_json FROM evaluation_cycles "
            "WHERE tenant_id=? AND portal_id=? AND state='completed'"
        )
        args: tuple[str, ...] = self.scope
        if cycle_id is not None:
            query += " AND cycle_id=?"
            args = (*args, cycle_id)
        with closing(self.connect()) as db:
            row = db.execute(query + " ORDER BY rowid DESC LIMIT 1", args).fetchone()
        return str(row[0]) if row else None

    def write_done(self, key: str, step: str) -> bool:
        """Check whether a prior portal write was confirmed."""
        with closing(self.connect()) as db:
            row = db.execute(
                "SELECT done FROM portal_writes WHERE tenant_id=? AND portal_id=? "
                "AND write_key=? AND step=?",
                (*self.scope, key, step),
            ).fetchone()
        return bool(row and row[0])

    def reserve_write(
        self,
        key: str,
        step: str,
        payload_hash: str,
        *,
        group: str | None = None,
    ) -> bool:
        """Reserve an external write. Pending reservations require reconciliation."""
        with self._write() as db:
            scope = (*self.scope, key, step)
            row = db.execute(
                "SELECT payload_sha256, done FROM portal_writes WHERE tenant_id=? "
                "AND portal_id=? AND write_key=? AND step=?",
                scope,
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash:
                    raise Conflict("write payload conflict")
                if not row[1]:
                    raise PendingWrite("write outcome pending")
                return False
            if group is not None:
                if not key.startswith(group):
                    raise ValueError("invalid write group")
                pending = db.execute(
                    "SELECT 1 FROM portal_writes WHERE tenant_id=? AND portal_id=? "
                    "AND done=0 AND write_key<>? AND substr(write_key, 1, ?) = ? LIMIT 1",
                    (*self.scope, key, len(group), group),
                ).fetchone()
                if pending:
                    raise PendingWrite("previous cycle has a pending write")
            db.execute(
                "INSERT INTO portal_writes VALUES (?,?,?,?,?,0)", (*scope, payload_hash)
            )
        return True

    def complete_write(self, key: str, step: str) -> None:
        """Record the server's confirmation of a reserved write."""
        with self._write() as db:
            db.execute(
                "UPDATE portal_writes SET done=1 WHERE tenant_id=? AND portal_id=? "
                "AND write_key=? AND step=?",
                (*self.scope, key, step),
            )
