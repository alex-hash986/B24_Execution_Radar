PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;

BEGIN IMMEDIATE;

CREATE TABLE IF NOT EXISTS portal_snapshots (
    tenant_id TEXT NOT NULL,
    portal_id TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    captured_at_utc TEXT NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('crm', 'openlines', 'timeman')),
    content_sha256 TEXT NOT NULL CHECK (
        length(content_sha256) = 64 AND content_sha256 NOT GLOB '*[^0-9a-f]*'
    ),
    complete INTEGER NOT NULL CHECK (complete IN (0, 1)),
    payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),
    PRIMARY KEY (tenant_id, portal_id, snapshot_id)
) STRICT;

CREATE TABLE IF NOT EXISTS evaluation_cycles (
    tenant_id TEXT NOT NULL,
    portal_id TEXT NOT NULL,
    cycle_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 128),
    context_sha256 TEXT NOT NULL CHECK (
        length(context_sha256) = 64 AND context_sha256 NOT GLOB '*[^0-9a-f]*'
    ),
    as_of_utc TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('running', 'completed', 'failed')),
    claim_token TEXT NOT NULL,
    lease_until_utc TEXT NOT NULL,
    response_json TEXT CHECK (response_json IS NULL OR json_valid(response_json)),
    CHECK ((state = 'completed') = (response_json IS NOT NULL)),
    PRIMARY KEY (tenant_id, portal_id, cycle_id),
    UNIQUE (tenant_id, portal_id, idempotency_key)
) STRICT;

CREATE TABLE IF NOT EXISTS cycle_audits (
    tenant_id TEXT NOT NULL,
    portal_id TEXT NOT NULL,
    cycle_id TEXT NOT NULL,
    module TEXT NOT NULL CHECK (module IN ('E1', 'E2', 'E3')),
    subject_key TEXT NOT NULL,
    snapshot_id TEXT,
    contract_version TEXT NOT NULL,
    audit_json TEXT NOT NULL CHECK (json_valid(audit_json)),
    PRIMARY KEY (tenant_id, portal_id, cycle_id, module, subject_key),
    FOREIGN KEY (tenant_id, portal_id, cycle_id)
        REFERENCES evaluation_cycles (tenant_id, portal_id, cycle_id),
    FOREIGN KEY (tenant_id, portal_id, snapshot_id)
        REFERENCES portal_snapshots (tenant_id, portal_id, snapshot_id)
) STRICT;

CREATE TABLE IF NOT EXISTS sync_watermarks (
    tenant_id TEXT NOT NULL,
    portal_id TEXT NOT NULL,
    stream TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    cursor_time_utc TEXT NOT NULL,
    cursor_source_id INTEGER NOT NULL CHECK (cursor_source_id >= 0),
    snapshot_id TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    PRIMARY KEY (tenant_id, portal_id, stream, partition_key),
    FOREIGN KEY (tenant_id, portal_id, snapshot_id)
        REFERENCES portal_snapshots (tenant_id, portal_id, snapshot_id)
) STRICT;

CREATE TABLE IF NOT EXISTS cycle_telemetry (
    tenant_id TEXT NOT NULL,
    portal_id TEXT NOT NULL,
    cycle_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    mode TEXT NOT NULL CHECK (mode IN ('deterministic', 'llm', 'fallback')),
    elapsed_ms INTEGER NOT NULL CHECK (elapsed_ms >= 0),
    provider TEXT,
    model TEXT,
    pricing_revision TEXT,
    tokens_in INTEGER CHECK (tokens_in >= 0),
    tokens_out INTEGER CHECK (tokens_out >= 0),
    cost_rub_e8 INTEGER CHECK (cost_rub_e8 >= 0),
    fallback_reason TEXT,
    CHECK (mode <> 'fallback' OR (
        fallback_reason IS NOT NULL AND tokens_in IS 0 AND tokens_out IS 0 AND cost_rub_e8 IS 0
    )),
    PRIMARY KEY (tenant_id, portal_id, cycle_id, stage, attempt, mode),
    FOREIGN KEY (tenant_id, portal_id, cycle_id)
        REFERENCES evaluation_cycles (tenant_id, portal_id, cycle_id)
) STRICT;

CREATE TABLE IF NOT EXISTS portal_writes (
    tenant_id TEXT NOT NULL,
    portal_id TEXT NOT NULL,
    write_key TEXT NOT NULL,
    step TEXT NOT NULL CHECK (step IN ('risk', 'task')),
    payload_sha256 TEXT NOT NULL CHECK (
        length(payload_sha256) = 64 AND payload_sha256 NOT GLOB '*[^0-9a-f]*'
    ),
    done INTEGER NOT NULL CHECK (done IN (0, 1)),
    PRIMARY KEY (tenant_id, portal_id, write_key, step)
) STRICT;

PRAGMA user_version = 2;
COMMIT;
