CREATE TABLE IF NOT EXISTS users (
    id bigserial PRIMARY KEY,
    username text NOT NULL UNIQUE,
    password_hash text NOT NULL,
    role text NOT NULL DEFAULT 'operator',
    created_at timestamptz NOT NULL DEFAULT now()
);

-- 一组构建 = 一条 builds 记录 + 多条 build_logs。expires_at 是整组的到期时间，
-- 取组内日志最早到期时间；清理时按它排序并整组删除。
CREATE TABLE IF NOT EXISTS builds (
    id bigserial PRIMARY KEY,
    name text NOT NULL UNIQUE,
    project text NOT NULL,
    branch text,
    status text NOT NULL DEFAULT 'succeeded',
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS builds_expires_idx ON builds (expires_at, id);

CREATE TABLE IF NOT EXISTS build_logs (
    id bigserial PRIMARY KEY,
    build_id bigint NOT NULL REFERENCES builds(id) ON DELETE CASCADE,
    seq integer NOT NULL,
    content text NOT NULL,
    bytes integer NOT NULL DEFAULT 0,
    expires_at timestamptz NOT NULL,
    UNIQUE (build_id, seq)
);

CREATE INDEX IF NOT EXISTS build_logs_build_idx ON build_logs (build_id);

-- 保全事务：一条记录即一次保全事务，open -> committed 或 open -> rolled_back。
CREATE TABLE IF NOT EXISTS guard_events (
    id bigserial PRIMARY KEY,
    build_id bigint NOT NULL REFERENCES builds(id) ON DELETE CASCADE,
    state text NOT NULL CHECK (state IN ('open', 'committed', 'rolled_back')),
    reason text,
    actor text NOT NULL,
    opened_at timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    resolved_by text
);

CREATE UNIQUE INDEX IF NOT EXISTS guard_events_one_open
    ON guard_events (build_id) WHERE state = 'open';
CREATE INDEX IF NOT EXISTS guard_events_build_idx ON guard_events (build_id, state);

CREATE TABLE IF NOT EXISTS cleanup_runs (
    id bigserial PRIMARY KEY,
    actor text NOT NULL,
    batch_limit integer NOT NULL,
    deleted_builds integer NOT NULL DEFAULT 0,
    deleted_logs bigint NOT NULL DEFAULT 0,
    skipped_locked integer NOT NULL DEFAULT 0,
    skipped_preserved integer NOT NULL DEFAULT 0,
    remaining_eligible integer NOT NULL DEFAULT 0,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);

-- 清理批次实际删除的构建快照；构建记录删除后仍可追溯。
CREATE TABLE IF NOT EXISTS cleanup_run_items (
    id bigserial PRIMARY KEY,
    run_id bigint NOT NULL REFERENCES cleanup_runs(id) ON DELETE CASCADE,
    build_id bigint NOT NULL,
    build_name text NOT NULL,
    project text,
    log_count integer NOT NULL DEFAULT 0,
    expires_at timestamptz NOT NULL,
    outcome text NOT NULL DEFAULT 'deleted'
);

CREATE INDEX IF NOT EXISTS cleanup_run_items_run_idx ON cleanup_run_items (run_id);

