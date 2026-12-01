"""领域逻辑：保全事务、整组移出（可恢复）与超期永久删除。

回收机制（"误清理可找回"）：

* 清理批次不再物理删除构建，而是把构建 **整组移出操作台**：``moved_out_at`` 置位、
  记录所属批次与恢复截止时间；构建记录和全部日志原样保留。
* 恢复窗口内可在批次详情（或构建详情）一键 **整组恢复**：沿用原构建编号与链接，
  系统自动写入一条 ``auto_preserved`` 保全，整组日志重新可查且不再被清理。
* 同一组只能恢复一次（``recovered_at`` 置位后恢复入口关闭）；到期未恢复的记录
  在批次详情提示"已超期"，由后续清理批次 **永久删除**（级联删日志），原批次
  记录与快照保留。
* 恢复与永久删除并发时，对构建行 ``SELECT ... FOR UPDATE NOWAIT`` 裁决：同一组
  只可能出现一种结果，其他构建照常清理。

并发语义（同一构建维度）：

* 开启保全：事务内 ``SELECT ... FOR KEY SHARE`` 锁定构建行（与 UPDATE/DELETE 的
  排他行锁互斥），写入 ``state='open'`` 的 guard_events；open 记录即"保全事务锁"。
* 清理单组构建：事务内 ``SELECT ... FOR UPDATE NOWAIT``：
  - 拿不到行锁（保全开启/提交或恢复事务正在处理该行）-> locked，跳过，继续下一个；
  - 拿到锁后复核 guard：open -> locked，committed/auto_preserved -> preserved；
  - 都没有 -> 同一事务 UPDATE 构建为"已移出"（日志不动，仍在库里，可恢复）。
  提交先后即竞争裁决；被跳过的构建留在候选集合里，下一批仍会检查。
* 提交保全：事务内 ``FOR UPDATE`` 锁构建行后把 open 改为 committed。若构建已被
  移出操作台，返回 ``logs_moved_out``，提示"该构建已被移出，请在恢复窗口内找回"。
* 清理批次互斥：同一时刻只允许一个批次，避免批次上限被并发批次放大。

"整组"语义：``builds`` 是一条构建记录，``build_logs`` 是它的多条日志，外键
``ON DELETE CASCADE``；只有超期永久删除才真正删构建并级联删日志。
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from psycopg import Connection
from psycopg.errors import LockNotAvailable, UniqueViolation

from .db import try_cleanup_mutex


class DomainError(Exception):
    """可直接展示给值班员的业务错误。"""


# 移出后的默认恢复窗口（小时），可由环境变量 RECOVERY_WINDOW_HOURS 覆盖。
DEFAULT_RECOVERY_WINDOW_HOURS = 72


@dataclass
class GuardInfo:
    id: int
    state: str
    reason: str
    actor: str
    opened_at: Any
    resolved_at: Any = None
    resolved_by: Optional[str] = None

    @property
    def is_open(self) -> bool:
        return self.state == "open"

    @property
    def is_committed(self) -> bool:
        return self.state in ("committed", "auto_preserved")

    def label(self) -> str:
        return {
            "open": "保全事务进行中",
            "committed": "已保全",
            "auto_preserved": "恢复后自动保全",
            "rolled_back": "已回滚",
        }.get(self.state, self.state)


@dataclass
class BuildRow:
    id: int
    name: str
    project: str
    branch: Optional[str]
    status: str
    expires_at: Any
    created_at: Any
    log_count: int
    total_bytes: int
    guard: Optional[GuardInfo] = None
    expired: bool = False
    # ---- 回收（移出 / 恢复 / 永久删除）生命周期字段 ----
    moved_out_at: Any = None
    moved_out_run_id: Optional[int] = None
    recover_deadline: Any = None
    recovered_at: Any = None
    recovered_by: Optional[str] = None
    purged_at: Any = None

    @property
    def guard_state(self) -> str:
        return self.guard.state if self.guard else "none"

    @property
    def is_moved_out(self) -> bool:
        """已被移出操作台（恢复窗口内或已超期，但尚未物理删除）。"""
        return self.moved_out_at is not None and self.purged_at is None

    @property
    def is_recovered(self) -> bool:
        return self.recovered_at is not None

    @property
    def recovery_expired(self) -> bool:
        """已移出、未恢复且恢复窗口已过（等待后续批次永久删除）。"""
        return (
            self.is_moved_out
            and not self.is_recovered
            and self.recover_deadline is not None
            and self.recover_deadline <= _utcnow()
        )

    @property
    def superlocked(self) -> bool:
        """整组不能清理：保全进行中或已保全。"""
        return bool(self.guard and self.guard.state in ("open", "committed", "auto_preserved"))


@dataclass
class DeleteOutcome:
    run_id: Optional[int]
    batch_limit: int
    moved_out: list[dict] = field(default_factory=list)
    skipped: list[dict] = field(default_factory=list)
    skipped_locked: list[dict] = field(default_factory=list)
    skipped_preserved: list[dict] = field(default_factory=list)
    failed: list[dict] = field(default_factory=list)
    purge_failed: list[dict] = field(default_factory=list)
    purged: list[dict] = field(default_factory=list)
    remaining_eligible: int = 0
    total_moved_logs: int = 0
    total_purged_logs: int = 0
    mutex_busy: bool = False
    elapsed_ms: int = 0

    # 向后兼容：旧代码 / 旧测试以 deleted 命名访问。
    @property
    def deleted(self) -> list[dict]:
        return self.moved_out

    @property
    def total_deleted_logs(self) -> int:
        return self.total_moved_logs

    @property
    def reached_limit(self) -> bool:
        return len(self.moved_out) >= self.batch_limit


_GUARD_COLUMNS = "g.id, g.state, g.reason, g.actor, g.opened_at, g.resolved_at, g.resolved_by"

_BUILD_COLUMNS = (
    "b.id, b.name, b.project, b.branch, b.status, b.expires_at, b.created_at, "
    "COALESCE(l.log_count, 0), COALESCE(l.total_bytes, 0), "
    "b.moved_out_at, b.moved_out_run_id, b.recover_deadline, b.recovered_at, "
    "b.recovered_by, b.purged_at"
)

_BUILD_SELECT = f"""
    SELECT {_BUILD_COLUMNS},
           {_GUARD_COLUMNS}
      FROM builds b
      LEFT JOIN (
          SELECT build_id, count(*) AS log_count, sum(bytes) AS total_bytes
            FROM build_logs GROUP BY build_id
      ) l ON l.build_id = b.id
      LEFT JOIN LATERAL (
          SELECT g.* FROM guard_events g
           WHERE g.build_id = b.id AND g.state IN ('open', 'committed', 'auto_preserved')
           ORDER BY (g.state = 'open') DESC, g.id DESC
           LIMIT 1
      ) g ON TRUE
"""


def _guard_from_row(row: Optional[tuple]) -> Optional[GuardInfo]:
    if not row:
        return None
    return GuardInfo(
        id=row[0], state=row[1], reason=row[2] or "", actor=row[3],
        opened_at=row[4], resolved_at=row[5], resolved_by=row[6],
    )


def _build_from_row(row: tuple, now: datetime) -> BuildRow:
    build = BuildRow(
        id=row[0], name=row[1], project=row[2], branch=row[3], status=row[4],
        expires_at=row[5], created_at=row[6], log_count=row[7], total_bytes=row[8],
        moved_out_at=row[9], moved_out_run_id=row[10], recover_deadline=row[11],
        recovered_at=row[12], recovered_by=row[13], purged_at=row[14],
        guard=_guard_from_row(row[15:22]),
    )
    build.expired = build.expires_at <= now
    return build


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def load_builds(conn: Connection, *, expired_only: bool = False,
                limit: Optional[int] = None, now: Optional[datetime] = None,
                include_moved_out: bool = False) -> list[BuildRow]:
    """操作台构建列表。默认只看待在操作台上（未移出、未物理删除）的构建。"""
    now = now or _utcnow()
    sql = _BUILD_SELECT
    clauses = []
    params: list[Any] = []
    if not include_moved_out:
        clauses.append("b.moved_out_at IS NULL")
    if expired_only:
        clauses.append("b.expires_at <= %s")
        params.append(now)
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY b.expires_at ASC, b.id ASC"
    if limit is not None:
        sql += " LIMIT %s"
        params.append(limit)
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    return [_build_from_row(r, now) for r in rows]


def fetch_build(conn: Connection, build_id: int) -> Optional[BuildRow]:
    """取单个构建（含已移出的，供恢复页使用）；已物理删除返回 None。"""
    with conn.cursor() as cur:
        cur.execute(_BUILD_SELECT + " WHERE b.id = %s", (build_id,))
        row = cur.fetchone()
    return _build_from_row(row, _utcnow()) if row else None


def fetch_logs(conn: Connection, build_id: int) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT seq, content, bytes, expires_at FROM build_logs "
            "WHERE build_id = %s ORDER BY seq",
            (build_id,),
        )
        return [
            {"seq": r[0], "content": r[1], "bytes": r[2], "expires_at": r[3]}
            for r in cur.fetchall()
        ]


def build_exists(conn: Connection, build_id: int) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM builds WHERE id = %s", (build_id,))
        return cur.fetchone() is not None


def count_logs(conn: Connection, build_id: int) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
        return int(cur.fetchone()[0])


# ---------------------------------------------------------------- 保全事务

def begin_guard(conn: Connection, build_id: int, actor: str, reason: str = "") -> GuardInfo:
    """开启保全事务（open 记录即锁）。构建已被移出/物理删除时立即提示。"""
    reason = reason.strip()
    try:
        with conn.cursor() as cur:
            # FOR KEY SHARE 与 UPDATE/DELETE 的排他行锁互斥：要么拿到构建，要么得知已被删除。
            cur.execute(
                "SELECT moved_out_at, purged_at FROM builds WHERE id = %s FOR KEY SHARE",
                (build_id,),
            )
            row = cur.fetchone()
            if row is None:
                conn.rollback()
                raise DomainError("该构建不存在，可能已被永久删除。")
            if row[1] is not None:
                conn.rollback()
                raise DomainError("该构建已被永久删除，无法再开启保全。")
            if row[0] is not None:
                conn.rollback()
                raise DomainError(
                    "该构建已被移出操作台，请在恢复窗口内从批次详情整组恢复后再操作。"
                )

            cur.execute(
                f"SELECT {_GUARD_COLUMNS} FROM guard_events g "
                "WHERE g.build_id = %s AND g.state = 'open'",
                (build_id,),
            )
            existing = _guard_from_row(cur.fetchone())
            if existing is not None:
                conn.rollback()
                raise DomainError(
                    f"该构建已有进行中的保全事务（{existing.actor} 开启），"
                    "请先提交或回滚。"
                )

            cur.execute(
                "INSERT INTO guard_events (build_id, state, reason, actor) "
                "VALUES (%s, 'open', %s, %s) "
                "RETURNING id, state, reason, actor, opened_at, resolved_at, resolved_by",
                (build_id, reason, actor),
            )
            guard = _guard_from_row(cur.fetchone())
        conn.commit()
        return guard
    except UniqueViolation:
        conn.rollback()
        raise DomainError("该构建已有进行中的保全事务，请刷新后重试。") from None
    except DomainError:
        raise
    except Exception:
        conn.rollback()
        raise


def commit_guard(conn: Connection, build_id: int, actor: str) -> dict:
    """提交保全：保留整组日志。

    若构建已被移出操作台（软删、可恢复），提示从批次详情找回；
    若已被永久删除，提示无法保全。两种情况都不会伪成功。
    """
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT moved_out_at, purged_at FROM builds WHERE id = %s FOR UPDATE",
                (build_id,),
            )
            row = cur.fetchone()
            if row is None or row[1] is not None:
                conn.rollback()
                return {
                    "status": "logs_cleaned",
                    "message": "提交失败：该构建的日志已被永久删除，无法再保全。",
                }
            if row[0] is not None:
                conn.rollback()
                return {
                    "status": "logs_moved_out",
                    "message": "提交失败：该构建已被移出操作台，请在恢复截止时间前从批次详情整组恢复。",
                }

            cur.execute(
                "SELECT id, actor FROM guard_events "
                "WHERE build_id = %s AND state = 'open' FOR UPDATE",
                (build_id,),
            )
            grow = cur.fetchone()
            if grow is None:
                conn.rollback()
                raise DomainError("没有可提交的保全事务（可能已回滚）。")
            if grow[1] != actor:
                conn.rollback()
                raise DomainError(f"该保全事务由 {grow[1]} 开启，不能由你提交。")

            cur.execute(
                "UPDATE guard_events SET state = 'committed', resolved_at = now(), "
                "resolved_by = %s WHERE id = %s RETURNING id, resolved_at",
                (actor, grow[0]),
            )
            event_id, resolved_at = cur.fetchone()
        conn.commit()
        return {
            "status": "committed",
            "message": "保全已提交，该构建整组日志将被保留，不再参与清理。",
            "guard_id": event_id,
            "resolved_at": resolved_at,
        }
    except Exception:
        conn.rollback()
        raise


def force_rollback_guard(conn: Connection, build_id: int, actor: str, *,
                         forced: bool = False) -> dict:
    """回滚保全。forced=True 仅允许管理员，用于回收他人遗留的 open 事务。"""
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, actor FROM guard_events "
                "WHERE build_id = %s AND state = 'open' FOR UPDATE",
                (build_id,),
            )
            row = cur.fetchone()
            if row is None:
                conn.rollback()
                raise DomainError("没有可回滚的保全事务。")
            if row[1] != actor and not forced:
                conn.rollback()
                raise DomainError(f"该保全事务由 {row[1]} 开启，不能由你回滚。")
            cur.execute(
                "UPDATE guard_events SET state = 'rolled_back', resolved_at = now(), "
                "resolved_by = %s WHERE id = %s",
                (f"{actor}:force" if forced else actor, row[0]),
            )
        conn.commit()
        return {"status": "rolled_back", "message": "保全已回滚，该构建恢复为可清理状态。"}
    except Exception:
        conn.rollback()
        raise


def rollback_guard(conn: Connection, build_id: int, actor: str) -> dict:
    return force_rollback_guard(conn, build_id, actor, forced=False)


def release_stale_open_guards(conn: Connection, max_age_hours: int = 12) -> int:
    """回收超龄未处理的 open 保全。

    本实现的 open 记录跨请求存活，不依赖某条数据库会话，因此进程重启不会遗留
    不可回滚的锁；但值班员忘记提交/回滚时会一直挡住清理，故按超龄回滚。
    管理员也可在操作台手动强制回滚。
    """
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE guard_events SET state = 'rolled_back', resolved_at = now(), "
            "resolved_by = 'system:stale-timeout' "
            "WHERE state = 'open' AND opened_at < now() - make_interval(secs => %s)",
            (max_age_hours * 3600,),
        )
        count = cur.rowcount
    conn.commit()
    return count


def list_open_guards(conn: Connection) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT g.id, g.build_id, b.name, b.project, g.reason, g.actor, g.opened_at, "
            "b.expires_at "
            "FROM guard_events g JOIN builds b ON b.id = g.build_id "
            "WHERE g.state = 'open' AND b.moved_out_at IS NULL "
            "ORDER BY g.opened_at ASC"
        )
        return [
            {"guard_id": r[0], "build_id": r[1], "build_name": r[2], "project": r[3],
             "reason": r[4] or "", "actor": r[5], "opened_at": r[6], "expires_at": r[7]}
            for r in cur.fetchall()
        ]


# ------------------------------------------------- 移出 / 恢复 / 永久删除

def _move_out_build(conn: Connection, build_id: int, run_id: int,
                    recovery_window: timedelta) -> tuple[str, int]:
    """在独立事务里把一组构建移出操作台（软删，日志原样保留，可恢复）。

    返回 outcome：moved_out / locked / preserved / gone。
    """
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM builds WHERE id = %s FOR UPDATE NOWAIT", (build_id,)
            )
            if cur.fetchone() is None:
                conn.rollback()
                return "gone", 0

            # 拿到行锁后复核：覆盖"扫描时无保全、随后才写入保全"的窗口。
            cur.execute(
                "SELECT state FROM guard_events WHERE build_id = %s "
                "AND state IN ('open', 'committed', 'auto_preserved') "
                "ORDER BY (state = 'open') DESC, id DESC LIMIT 1",
                (build_id,),
            )
            guard = cur.fetchone()
            if guard is not None:
                conn.rollback()
                return (
                    "preserved" if guard[0] in ("committed", "auto_preserved")
                    else "locked"
                ), 0

            # 复核到期：不让"扫描之后才到期"的构建被提前移出。
            cur.execute(
                "SELECT b.expires_at <= now(), b.moved_out_at IS NOT NULL "
                "FROM builds b WHERE b.id = %s",
                (build_id,),
            )
            check = cur.fetchone()
            if not check[0] or check[1]:
                conn.rollback()
                return "gone", 0

            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
            log_count = int(cur.fetchone()[0])

            # 整组移出：只置位标记与恢复截止时间，构建记录与日志一律保留，
            # 因此移出动作本身不丢数据；任何异常都会回滚，整组日志仍可查。
            cur.execute(
                "UPDATE builds SET moved_out_at = now(), moved_out_run_id = %s, "
                "recover_deadline = now() + %s, recovered_at = NULL, purged_at = NULL "
                "WHERE id = %s AND moved_out_at IS NULL",
                (run_id, recovery_window, build_id),
            )
            if cur.rowcount != 1:
                conn.rollback()
                return "gone", 0
        conn.commit()
        return "moved_out", log_count
    except LockNotAvailable:
        conn.rollback()
        return "locked", 0
    except Exception:
        conn.rollback()
        raise


def _purge_build(conn: Connection, build_id: int) -> tuple[str, int]:
    """物理删除一个已超恢复窗口且未恢复的移出构建（日志级联删除）。

    与恢复并发时由行锁裁决：恢复拿到锁则本事务 NOWAIT 失败 -> locked，跳过；
    本事务拿到锁后复核窗口与恢复标记，确保同一组只会出现一种结果。
    返回 outcome：purged / locked / gone / not_due。
    """
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM builds WHERE id = %s FOR UPDATE NOWAIT", (build_id,)
            )
            if cur.fetchone() is None:
                conn.rollback()
                return "gone", 0
            cur.execute(
                "SELECT moved_out_at, recovered_at, purged_at, "
                "       (recover_deadline IS NOT NULL AND recover_deadline <= now()) "
                "FROM builds WHERE id = %s",
                (build_id,),
            )
            moved, recovered, purged, due = cur.fetchone()
            if purged is not None or moved is None:
                conn.rollback()
                return "gone", 0
            if recovered is not None:
                # 已被恢复：整组重新受保全保护，永不永久删除。
                conn.rollback()
                return "gone", 0
            if not due:
                conn.rollback()
                return "not_due", 0

            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
            log_count = int(cur.fetchone()[0])
            cur.execute(
                "UPDATE builds SET purged_at = now() WHERE id = %s AND purged_at IS NULL",
                (build_id,),
            )
            if cur.rowcount != 1:
                conn.rollback()
                return "gone", 0
            # 物理删除：构建记录与整组日志级联删除；批次快照不受影响，仍可追溯。
            cur.execute("DELETE FROM builds WHERE id = %s", (build_id,))
            if cur.rowcount != 1:
                conn.rollback()
                return "gone", 0
        conn.commit()
        return "purged", log_count
    except LockNotAvailable:
        conn.rollback()
        return "locked", 0
    except Exception:
        conn.rollback()
        raise


def recover_build(conn: Connection, build_id: int, actor: str) -> dict:
    """整组恢复一个已移出的构建：沿用原编号/链接，恢复后自动保全，整组不再被清理。

    并发与幂等语义：
    * 行锁 ``FOR UPDATE NOWAIT`` 与永久删除互斥；拿不到锁时短暂重试若干次，
      覆盖"另一事务短暂持锁（如复核后回滚）"的窗口；持续拿不到说明永久删除正在
      进行，本次恢复失败并提示，同一组只会落地一种结果。
    * 同一组只能恢复一次：``recovered_at`` 已置位 -> recovered_before；
      已过恢复截止时间 -> expired；已被物理删除 -> purged。
    """
    attempts = _RECOVER_LOCK_ATTEMPTS
    while True:
        try:
            return _recover_build_once(conn, build_id, actor)
        except _RecoverLockBusy:
            attempts -= 1
            if attempts <= 0:
                return {
                    "status": "busy",
                    "message": "该构建正在被永久删除处理，本次恢复未生效，请刷新后查看最终结果。",
                }
            time.sleep(_RECOVER_LOCK_RETRY_SLEEP)


class _RecoverLockBusy(Exception):
    """内部信号：恢复时行锁被占用，可重试。"""


_RECOVER_LOCK_ATTEMPTS = 5
_RECOVER_LOCK_RETRY_SLEEP = 0.2


def _recover_build_once(conn: Connection, build_id: int, actor: str) -> dict:
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM builds WHERE id = %s FOR UPDATE NOWAIT", (build_id,)
            )
            if cur.fetchone() is None:
                conn.rollback()
                return {
                    "status": "purged",
                    "message": "恢复失败：该构建已被永久删除，无法找回。",
                }
            cur.execute(
                "SELECT moved_out_at, moved_out_run_id, recovered_at, recovered_by, "
                "       purged_at, recover_deadline, name "
                "FROM builds WHERE id = %s",
                (build_id,),
            )
            (moved_at, moved_run, recovered_at, recovered_by,
             purged_at, deadline, name) = cur.fetchone()

            # 注意判定顺序：恢复成功后 moved_out_at 会被清空（NULL），因此不能用
            # moved_at IS NULL 推断"已永久删除"——必须先认 recovered_at，再认 purged_at。
            if recovered_at is not None:
                conn.rollback()
                return {
                    "status": "recovered_before",
                    "message": f"该构建已由 {recovered_by or '系统'} 恢复过，同一组只能恢复一次。",
                }
            if purged_at is not None or moved_at is None:
                conn.rollback()
                return {
                    "status": "purged",
                    "message": "恢复失败：该构建已被永久删除，无法找回。",
                }
            if deadline is not None and deadline <= _utcnow():
                conn.rollback()
                return {
                    "status": "expired",
                    "message": "恢复失败：已超过恢复截止时间，该组日志将由后续清理批次永久删除。",
                }

            # 整组恢复：清除移出标记（id 不变，原链接继续可用），记录恢复人。
            cur.execute(
                "UPDATE builds SET moved_out_at = NULL, moved_out_run_id = NULL, "
                "recover_deadline = NULL, recovered_at = now(), recovered_by = %s "
                "WHERE id = %s",
                (actor, build_id),
            )
            # 恢复即保全：系统自动生成一条不可回滚的 auto_preserved 记录，
            # 保证"整组日志重新可查时，构建必须已保全"。
            cur.execute(
                "INSERT INTO guard_events (build_id, state, reason, actor, "
                "                          opened_at, resolved_at, resolved_by) "
                "VALUES (%s, 'auto_preserved', %s, %s, now(), now(), %s) "
                "RETURNING id",
                (build_id,
                 f"误清理找回：由批次 #{moved_run} 整组恢复（截止 {deadline}）",
                 actor, actor),
            )
            guard_id = int(cur.fetchone()[0])
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
            log_count = int(cur.fetchone()[0])
        conn.commit()
        return {
            "status": "recovered",
            "message": (
                f"构建 {name}（#{build_id}）已整组恢复：{log_count} 条日志重新可查，"
                "并已自动保全，后续清理将整组跳过。"
            ),
            "guard_id": guard_id,
            "log_count": log_count,
            "build_id": build_id,
        }
    except LockNotAvailable:
        conn.rollback()
        raise _RecoverLockBusy()
    except Exception:
        conn.rollback()
        raise


def list_moved_out_builds(conn: Connection, *, limit: int = 50) -> list[BuildRow]:
    """操作台"待恢复"面板：经历过移出且尚未物理删除的构建。

    含三种状态——窗口内可恢复、已超期待永久删除、已整组恢复（保留展示以便值班员
    确认找回结果；恢复后 moved_out_at 已清空，故用 recovered_at 一并捞回）。
    """
    with conn.cursor() as cur:
        cur.execute(
            _BUILD_SELECT
            + " WHERE b.purged_at IS NULL "
            "AND (b.moved_out_at IS NOT NULL OR b.recovered_at IS NOT NULL) "
            "ORDER BY b.moved_out_at DESC NULLS LAST, b.id DESC LIMIT %s",
            (limit,),
        )
        rows = cur.fetchall()
    now = _utcnow()
    return [_build_from_row(r, now) for r in rows]


def run_cleanup(conn: Connection, actor: str, limit: int,
                recovery_window_hours: Optional[int] = None) -> DeleteOutcome:
    """清理批次：先永久删除超期未恢复的移出构建，再按到期先后整组移出过期构建。

    规则：
    * 每批上限只统计 **新移出的构建数**；永久删除、保全跳过都不消耗上限。
    * 保全进行中/已保全（含恢复后自动保全）的构建只跳过，继续处理其他构建；
      它们仍留在可清理集合，下一批会再次检查。
    * 永久删除与恢复并发时由行锁裁决（见 ``_purge_build`` / ``recover_build``）。
    """
    if limit < 1:
        raise DomainError("每批构建数上限必须大于 0。")
    if recovery_window_hours is None:
        recovery_window_hours = DEFAULT_RECOVERY_WINDOW_HOURS
    recovery_window = timedelta(hours=recovery_window_hours)

    outcome = DeleteOutcome(run_id=None, batch_limit=limit)

    with try_cleanup_mutex(conn) as got:
        if not got:
            outcome.mutex_busy = True
            outcome.remaining_eligible = count_eligible(conn)
            return outcome

        started = _utcnow()
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO cleanup_runs (actor, batch_limit, started_at) "
                "VALUES (%s, %s, %s) RETURNING id",
                (actor, limit, started),
            )
            outcome.run_id = int(cur.fetchone()[0])
        conn.commit()

        # 阶段 1：永久删除"已移出且过了恢复窗口、未恢复"的构建。
        # 不占每批上限；原批次记录与快照保留，这里只写本批次的 purged 明细。
        purge_candidates = _load_purge_candidates(conn)
        conn.commit()
        for build_id in purge_candidates:
            try:
                result, log_count = _purge_build(conn, build_id)
            except Exception as exc:  # 单个失败不拖垮整批
                outcome.purge_failed.append({
                    "build_id": build_id, "build_name": f"#{build_id}",
                    "project": None, "log_count": 0,
                    "expires_at": started, "error": str(exc)[:200],
                })
                continue
            if result == "purged":
                outcome.purged.append({"build_id": build_id, "log_count": log_count})
                outcome.total_purged_logs += log_count
            # locked（恢复正在进行）/ gone（已被其他处理终结）：跳过即可。

        # 阶段 2：按到期先后整组移出仍在操作台上的过期构建，上限按移出数算。
        candidates = load_builds(conn, expired_only=True, now=_utcnow())
        conn.commit()

        try:
            for build in candidates:
                if len(outcome.moved_out) >= limit:
                    break
                try:
                    result, log_count = _move_out_build(
                        conn, build.id, outcome.run_id, recovery_window
                    )
                except Exception as exc:  # 单个构建失败不拖垮整批
                    outcome.failed.append({
                        "build_id": build.id, "build_name": build.name,
                        "project": build.project, "log_count": build.log_count,
                        "expires_at": build.expires_at,
                        "error": str(exc)[:200],
                    })
                    continue
                item = {
                    "build_id": build.id,
                    "build_name": build.name,
                    "project": build.project,
                    "branch": build.branch,
                    "expires_at": build.expires_at,
                    "log_count": build.log_count,
                }
                if result == "moved_out":
                    item["log_count"] = log_count
                    outcome.moved_out.append(item)
                    outcome.total_moved_logs += log_count
                elif result in ("locked", "preserved"):
                    outcome.skipped.append(item)
                    if result == "locked":
                        outcome.skipped_locked.append(item)
                    else:
                        outcome.skipped_preserved.append(item)
                # gone：扫描后被其他批次处理，不记录
        finally:
            outcome.remaining_eligible = count_eligible(conn)
            outcome.elapsed_ms = int((_utcnow() - started).total_seconds() * 1000)
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE cleanup_runs SET deleted_builds = %s, deleted_logs = %s, "
                    "skipped_locked = %s, skipped_preserved = %s, remaining_eligible = %s, "
                    "purged_builds = %s, purged_logs = %s, finished_at = now() WHERE id = %s",
                    (len(outcome.moved_out), outcome.total_moved_logs,
                     len(outcome.skipped_locked), len(outcome.skipped_preserved),
                     outcome.remaining_eligible,
                     len(outcome.purged), outcome.total_purged_logs,
                     outcome.run_id),
                )
                for item, kind in (
                    [(i, "moved_out") for i in outcome.moved_out]
                    + [(i, "locked") for i in outcome.skipped_locked]
                    + [(i, "preserved") for i in outcome.skipped_preserved]
                    + [(i, "failed") for i in outcome.failed]
                ):
                    cur.execute(
                        "INSERT INTO cleanup_run_items (run_id, build_id, build_name, "
                        "project, log_count, expires_at, outcome) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                        (outcome.run_id, item["build_id"], item["build_name"],
                         item.get("project"), item.get("log_count", 0),
                         item["expires_at"], kind),
                    )
                for purged in outcome.purged:
                    # 永久删除的构建行已不存在，快照信息从历史批次明细里补全。
                    snap = _latest_item_snapshot(cur, purged["build_id"])
                    cur.execute(
                        "INSERT INTO cleanup_run_items (run_id, build_id, build_name, "
                        "project, log_count, expires_at, outcome) "
                        "VALUES (%s, %s, %s, %s, %s, %s, 'purged')",
                        (outcome.run_id, purged["build_id"],
                         snap["build_name"], snap["project"],
                         purged["log_count"] or snap["log_count"], snap["expires_at"]),
                    )
                for failed in outcome.purge_failed:
                    snap = _latest_item_snapshot(cur, failed["build_id"])
                    cur.execute(
                        "INSERT INTO cleanup_run_items (run_id, build_id, build_name, "
                        "project, log_count, expires_at, outcome) "
                        "VALUES (%s, %s, %s, %s, %s, %s, 'failed')",
                        (outcome.run_id, failed["build_id"],
                         snap["build_name"], snap["project"], snap["log_count"],
                         snap["expires_at"]),
                    )
            conn.commit()
    return outcome


def _load_purge_candidates(conn: Connection) -> list[int]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id FROM builds "
            "WHERE moved_out_at IS NOT NULL AND recovered_at IS NULL "
            "  AND purged_at IS NULL AND recover_deadline <= now() "
            "ORDER BY recover_deadline ASC, id ASC"
        )
        return [int(r[0]) for r in cur.fetchall()]


def _latest_item_snapshot(cur, build_id: int) -> dict:
    """物理删除后从历史批次快照补全构建名称等展示信息。"""
    cur.execute(
        "SELECT build_name, project, log_count, expires_at FROM cleanup_run_items "
        "WHERE build_id = %s ORDER BY id DESC LIMIT 1",
        (build_id,),
    )
    row = cur.fetchone()
    if row is None:
        return {"build_name": f"#{build_id}", "project": None,
                "log_count": 0, "expires_at": _utcnow()}
    return {"build_name": row[0], "project": row[1],
            "log_count": row[2], "expires_at": row[3]}


# 兼容旧名称：测试与脚本可能仍引用 _delete_build。
def _delete_build(conn: Connection, build_id: int,
                  recovery_window: timedelta = timedelta(hours=DEFAULT_RECOVERY_WINDOW_HOURS)):
    return _move_out_build(conn, build_id, run_id=0, recovery_window=recovery_window)


def post_cleanup_summary(outcome: DeleteOutcome) -> str:
    """把一次批次结果压缩成值班员可读的一句话。"""
    if outcome.mutex_busy:
        return "另一个清理批次正在执行，请稍后再试。"
    if not outcome.moved_out and not outcome.skipped and not outcome.purged:
        return "没有可清理的过期构建。"
    msg = (
        f"批次 #{outcome.run_id} 完成：整组移出 {len(outcome.moved_out)} 个构建、"
        f"{outcome.total_moved_logs} 条日志（可在恢复窗口内从批次详情找回）。"
    )
    if outcome.purged:
        msg += (
            f" 永久删除 {len(outcome.purged)} 个超期未恢复的移出构建、"
            f"{outcome.total_purged_logs} 条日志。"
        )
    if outcome.skipped_locked:
        msg += f" 跳过 {len(outcome.skipped_locked)} 个被保全事务锁住的构建（下一批仍会检查）。"
    if outcome.skipped_preserved:
        msg += f" 保留 {len(outcome.skipped_preserved)} 个已保全构建。"
    if outcome.failed or outcome.purge_failed:
        msg += f" {len(outcome.failed) + len(outcome.purge_failed)} 个构建处理失败，详见批次记录。"
    if outcome.remaining_eligible:
        msg += f" 仍有 {outcome.remaining_eligible} 个过期构建待处理。"
    return msg


def count_eligible(conn: Connection) -> int:
    """待清理候选：仍在操作台上、已到期、未被移出的构建。"""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM builds "
            "WHERE moved_out_at IS NULL AND purged_at IS NULL AND expires_at <= now()"
        )
        count = int(cur.fetchone()[0])
    conn.commit()
    return count


_RUN_COLUMNS = (
    "id, actor, batch_limit, deleted_builds, deleted_logs, skipped_locked, "
    "skipped_preserved, remaining_eligible, purged_builds, purged_logs, "
    "started_at, finished_at"
)


def _run_from_row(r: tuple) -> dict:
    return {"id": r[0], "actor": r[1], "batch_limit": r[2], "deleted_builds": r[3],
            "deleted_logs": r[4], "skipped_locked": r[5], "skipped_preserved": r[6],
            "remaining_eligible": r[7], "purged_builds": r[8], "purged_logs": r[9],
            "started_at": r[10], "finished_at": r[11]}


def fetch_run(conn: Connection, run_id: int) -> Optional[dict]:
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT {_RUN_COLUMNS} FROM cleanup_runs WHERE id = %s", (run_id,)
        )
        r = cur.fetchone()
    conn.commit()
    return _run_from_row(r) if r else None


def fetch_runs(conn: Connection, limit: int = 20) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT {_RUN_COLUMNS} FROM cleanup_runs ORDER BY id DESC LIMIT %s",
            (limit,),
        )
        return [_run_from_row(r) for r in cur.fetchall()]


def fetch_run_items(conn: Connection, run_ids: list[int]) -> dict[int, list[dict]]:
    """批次明细快照，并 LEFT JOIN builds 带出每条移出记录当前的恢复状态。

    构建已被物理删除时 JOIN 不到行；此时借助 cleanup_run_items 里是否存在该构建
    的 purged 明细来区分"超期永久删除"与"旧版本遗留硬删除"，快照本身始终保留。
    """
    if not run_ids:
        return {}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT i.run_id, i.build_id, i.build_name, i.project, i.log_count, "
            "       i.expires_at, i.outcome, "
            "       b.moved_out_at, b.recover_deadline, b.recovered_at, b.recovered_by, "
            "       b.purged_at, "
            "       EXISTS (SELECT 1 FROM cleanup_run_items p "
            "                WHERE p.build_id = i.build_id AND p.outcome = 'purged') "
            "FROM cleanup_run_items i "
            "LEFT JOIN builds b ON b.id = i.build_id "
            "WHERE i.run_id = ANY(%s) ORDER BY i.expires_at, i.build_id",
            (run_ids,),
        )
        out: dict[int, list[dict]] = {}
        now = _utcnow()
        for r in cur.fetchall():
            item = {
                "build_id": r[1], "build_name": r[2], "project": r[3],
                "log_count": r[4], "expires_at": r[5], "outcome": r[6],
                "moved_out_at": r[7], "recover_deadline": r[8],
                "recovered_at": r[9], "recovered_by": r[10], "purged_at": r[11],
                "has_purge_record": r[12],
            }
            item["recovery_state"] = _recovery_state(item, now)
            out.setdefault(r[0], []).append(item)
        return out


def _recovery_state(item: dict, now: datetime) -> str:
    """批次明细里一条移出记录当前处于恢复生命周期的哪一段。"""
    if item["outcome"] in ("locked", "preserved"):
        return "n/a"
    if item["outcome"] == "purged" or item["purged_at"] is not None:
        return "purged"
    if item["recovered_at"] is not None:
        return "recovered"
    if item["moved_out_at"] is None:
        # 构建行已不在：有 purged 明细说明是本机制超期永久删除，否则是旧版硬删除。
        return "purged" if item.get("has_purge_record") else "legacy_deleted"
    if item["recover_deadline"] is not None and item["recover_deadline"] <= now:
        return "overdue"
    return "recoverable"


def fetch_stats(conn: Connection) -> dict:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
              (SELECT count(*) FROM builds
                 WHERE moved_out_at IS NULL AND purged_at IS NULL),
              (SELECT count(*) FROM builds
                 WHERE moved_out_at IS NULL AND purged_at IS NULL
                   AND expires_at <= now()),
              (SELECT count(*) FROM build_logs bl
                 JOIN builds b ON b.id = bl.build_id
                 WHERE b.moved_out_at IS NULL AND b.purged_at IS NULL),
              (SELECT count(*) FROM guard_events WHERE state = 'open'),
              (SELECT count(*) FROM guard_events
                 WHERE state IN ('committed', 'auto_preserved')),
              (SELECT count(*) FROM builds b
                 WHERE b.moved_out_at IS NULL AND b.purged_at IS NULL
                   AND b.expires_at <= now()
                   AND EXISTS (SELECT 1 FROM guard_events g
                                WHERE g.build_id = b.id
                                  AND g.state IN ('open', 'committed', 'auto_preserved'))),
              (SELECT count(*) FROM builds
                 WHERE moved_out_at IS NOT NULL AND purged_at IS NULL
                   AND recovered_at IS NULL),
              (SELECT count(*) FROM builds
                 WHERE moved_out_at IS NOT NULL AND purged_at IS NULL
                   AND recovered_at IS NULL AND recover_deadline <= now()),
              (SELECT count(*) FROM builds
                 WHERE recovered_at IS NOT NULL AND purged_at IS NULL)
            """
        )
        row = cur.fetchone()
    conn.commit()
    return {
        "builds": int(row[0]),
        "expired_builds": int(row[1]),
        "logs": int(row[2]),
        "open_guards": int(row[3]),
        "committed_guards": int(row[4]),
        "protected_expired": int(row[5]),
        "moved_out": int(row[6]),
        "recovery_overdue": int(row[7]),
        "recovered": int(row[8]),
    }
