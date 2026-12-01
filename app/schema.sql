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
    created_at timestamptz NOT NULL DEFAULT now(),
    -- 回收机制：清理批次不再物理删除，而是"移出操作台"（moved_out_at 置位）。
    -- 记录与全部日志原样保留，恢复窗口内可整组恢复；窗口结束后由后续批次永久删除。
    moved_out_at timestamptz,
    moved_out_run_id bigint,
    recover_deadline timestamptz,
    recovered_at timestamptz,
    recovered_by text,
    purged_at timestamptz
);

CREATE INDEX IF NOT EXISTS builds_expires_idx ON builds (expires_at, id);
-- 依赖回收列的部分索引统一在文件末尾（迁移 ALTER 之后）创建，兼容旧版表结构升级。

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
-- auto_preserved：移出后被整组恢复时系统自动生成的"已保全"记录（不可回滚）。
CREATE TABLE IF NOT EXISTS guard_events (
    id bigserial PRIMARY KEY,
    build_id bigint NOT NULL REFERENCES builds(id) ON DELETE CASCADE,
    state text NOT NULL CHECK (state IN ('open', 'committed', 'rolled_back', 'auto_preserved')),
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
    -- 本批次顺带永久删除的"已超恢复窗口"的移出构建，不占用每批上限。
    purged_builds integer NOT NULL DEFAULT 0,
    purged_logs bigint NOT NULL DEFAULT 0,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);

-- 清理批次处理明细快照；构建记录物理删除后仍可追溯。
-- outcome：moved_out=整组移出（可恢复）；locked=保全进行中跳过；
-- preserved=已保全保留；failed=移出失败（整组日志仍可查）；purged=超期永久删除；
-- deleted=旧版本遗留的硬删除记录。
CREATE TABLE IF NOT EXISTS cleanup_run_items (
    id bigserial PRIMARY KEY,
    run_id bigint NOT NULL REFERENCES cleanup_runs(id) ON DELETE CASCADE,
    build_id bigint NOT NULL,
    build_name text NOT NULL,
    project text,
    log_count integer NOT NULL DEFAULT 0,
    expires_at timestamptz NOT NULL,
    outcome text NOT NULL DEFAULT 'moved_out'
);

CREATE INDEX IF NOT EXISTS cleanup_run_items_run_idx ON cleanup_run_items (run_id);
CREATE INDEX IF NOT EXISTS cleanup_run_items_build_idx ON cleanup_run_items (build_id);

-- ---------------------------------------------------------------- 兼容既有数据卷
-- 旧版本库没有回收字段 / 计数列 / 新状态约束，启动时幂等补齐，沿用原 pgdata 卷。
-- 全部使用 IF NOT EXISTS / 命名约束，保持"按分号逐条执行"的初始化方式不变。
ALTER TABLE builds ADD COLUMN IF NOT EXISTS moved_out_at timestamptz;
ALTER TABLE builds ADD COLUMN IF NOT EXISTS moved_out_run_id bigint;
ALTER TABLE builds ADD COLUMN IF NOT EXISTS recover_deadline timestamptz;
ALTER TABLE builds ADD COLUMN IF NOT EXISTS recovered_at timestamptz;
ALTER TABLE builds ADD COLUMN IF NOT EXISTS recovered_by text;
ALTER TABLE builds ADD COLUMN IF NOT EXISTS purged_at timestamptz;
ALTER TABLE cleanup_runs ADD COLUMN IF NOT EXISTS purged_builds integer NOT NULL DEFAULT 0;
ALTER TABLE cleanup_runs ADD COLUMN IF NOT EXISTS purged_logs bigint NOT NULL DEFAULT 0;

-- 旧约束只允许三种状态：删掉重建为含 auto_preserved 的新约束（命名固定，幂等）。
ALTER TABLE guard_events DROP CONSTRAINT IF EXISTS guard_events_state_check;
ALTER TABLE guard_events ADD CONSTRAINT guard_events_state_check
    CHECK (state IN ('open', 'committed', 'rolled_back', 'auto_preserved'));

CREATE INDEX IF NOT EXISTS builds_active_idx
    ON builds (expires_at, id) WHERE moved_out_at IS NULL;
CREATE INDEX IF NOT EXISTS builds_purge_idx
    ON builds (recover_deadline)
    WHERE moved_out_at IS NOT NULL AND recovered_at IS NULL AND purged_at IS NULL;
CREATE INDEX IF NOT EXISTS cleanup_run_items_build_idx ON cleanup_run_items (build_id);

