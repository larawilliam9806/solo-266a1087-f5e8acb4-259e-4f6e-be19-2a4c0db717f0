"""端到端并发与回收演示脚本（可选，需要 PostgreSQL + 已安装 Flask）。

覆盖关键路径：保全先提交 / 清理先提交、批次上限、误清理找回、超期永久删除。

    DATABASE_URL=postgresql://... python3 tests/manual_scenario.py

脚本在 public schema 写数据，运行前请确认连的是演示库。
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import psycopg  # noqa: E402

from app import domain  # noqa: E402

DB_URL = os.environ.get("DATABASE_URL")
if not DB_URL:
    sys.exit("请先设置 DATABASE_URL")

BUILD_NAMES = ("scenario-a", "scenario-b", "scenario-c")


def connect():
    return psycopg.connect(DB_URL)


def reset(conn):
    with conn.cursor() as cur:
        cur.execute("DELETE FROM cleanup_run_items")
        cur.execute("DELETE FROM cleanup_runs")
        cur.execute("DELETE FROM guard_events")
        cur.execute("DELETE FROM build_logs")
        cur.execute("DELETE FROM builds")
        cur.execute(
            "INSERT INTO builds (name, project, branch, status, expires_at) VALUES "
            "('scenario-a', 'demo', 'main', 'failed', now() - interval '3 hours'), "
            "('scenario-b', 'demo', 'main', 'failed', now() - interval '2 hours'), "
            "('scenario-c', 'demo', 'main', 'succeeded', now() - interval '1 hour') "
            "RETURNING id, name"
        )
        ids = {name: bid for bid, name in cur.fetchall()}
        for name, bid in ids.items():
            for seq in range(4):
                cur.execute(
                    "INSERT INTO build_logs (build_id, seq, content, bytes, expires_at) "
                    "VALUES (%s, %s, %s, 8, now() - interval '1 hour')",
                    (bid, seq, f"{name} log {seq}"),
                )
    conn.commit()
    return ids


def scenario_guard_wins(ids):
    """保全先提交：清理期间被跳过，提交后整组日志保留。"""
    conn = connect()
    domain.begin_guard(conn, ids["scenario-a"], "oncall", "排查中")

    other = connect()
    outcome = domain.run_cleanup(other, "admin", limit=10, recovery_window_hours=72)
    assert ids["scenario-a"] in [s["build_id"] for s in outcome.skipped_locked], outcome
    print("  · 保全进行中：清理跳过 scenario-a，继续移出其他过期构建 ->",
          [d["build_name"] for d in outcome.moved_out])

    domain.commit_guard(conn, ids["scenario-a"], "oncall")
    outcome2 = domain.run_cleanup(other, "admin", limit=10, recovery_window_hours=72)
    assert ids["scenario-a"] not in [d["build_id"] for d in outcome2.moved_out]
    with other.cursor() as cur:
        cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s",
                    (ids["scenario-a"],))
        assert cur.fetchone()[0] == 4
    print("  · 保全已提交：scenario-a 整组 4 条日志保留")
    conn.close()
    other.close()


def scenario_cleanup_wins(ids):
    """清理先提交：构建被整组移出，再提交保全时提示从批次详情找回。"""
    conn = connect()
    domain.begin_guard(conn, ids["scenario-b"], "oncall")
    # 真实竞争由行锁裁决；这里用"强制回滚 + 清理"串行复现"清理先提交"。
    domain.force_rollback_guard(conn, ids["scenario-b"], "admin", forced=True)
    outcome = domain.run_cleanup(conn, "admin", limit=10, recovery_window_hours=72)
    assert ids["scenario-b"] in [d["build_id"] for d in outcome.moved_out]

    result = domain.commit_guard(conn, ids["scenario-b"], "oncall")
    assert result["status"] == "logs_moved_out", result
    print("  · 清理先提交：保全提交返回 ->", result["message"])
    # 数据仍在，可整组恢复
    assert domain.count_logs(conn, ids["scenario-b"]) == 4
    conn.close()


def scenario_batch_limit(ids):
    conn = connect()
    outcome = domain.run_cleanup(conn, "oncall", limit=1, recovery_window_hours=72)
    print("  · 每批上限 1：实际移出", [d["build_name"] for d in outcome.moved_out],
          "剩余待清理", outcome.remaining_eligible)
    assert len(outcome.moved_out) == 1
    conn.close()


def scenario_recovery(ids):
    """误清理找回：移出后在窗口内整组恢复，沿用原编号并自动保全。"""
    conn = connect()
    # 确保 scenario-c 处于已移出状态
    row = domain.fetch_build(conn, ids["scenario-c"])
    if row is None or not row.is_moved_out:
        domain.run_cleanup(conn, "oncall", limit=10, recovery_window_hours=72)
    before = domain.fetch_build(conn, ids["scenario-c"])
    assert before.is_moved_out
    result = domain.recover_build(conn, ids["scenario-c"], "oncall")
    assert result["status"] == "recovered", result
    after = domain.fetch_build(conn, ids["scenario-c"])
    assert after.id == ids["scenario-c"]  # 原编号不变
    assert after.is_recovered and after.guard.state == "auto_preserved"
    assert domain.count_logs(conn, ids["scenario-c"]) == 4
    # 只能恢复一次
    again = domain.recover_build(conn, ids["scenario-c"], "oncall")
    assert again["status"] == "recovered_before"
    print("  · 整组恢复：scenario-c 沿用原编号，4 条日志重新可查并自动保全；",
          "重复恢复 ->", again["status"])
    conn.close()


def scenario_overdue_purge(ids):
    """超期未恢复：后续批次永久删除，原批次记录保留。"""
    conn = connect()
    bid = ids["scenario-b"]
    # reset 后该构建是全新数据，先把它整组移出再制造超期。
    domain.run_cleanup(conn, "oncall", limit=10, recovery_window_hours=72)
    assert domain.fetch_build(conn, bid).is_moved_out
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE builds SET recover_deadline = now() - interval '1 hour' WHERE id = %s",
            (bid,))
    conn.commit()
    assert domain.fetch_build(conn, bid).recovery_expired
    expired_result = domain.recover_build(conn, bid, "oncall")
    assert expired_result["status"] == "expired"
    print("  · 超期恢复被拒 ->", expired_result["message"])

    outcome = domain.run_cleanup(conn, "oncall", limit=10, recovery_window_hours=72)
    assert bid in [p["build_id"] for p in outcome.purged]
    assert domain.fetch_build(conn, bid) is None
    # 原批次快照仍可追溯
    items = domain.fetch_run_items(conn, [outcome.run_id])[outcome.run_id]
    assert any(i["build_id"] == bid and i["outcome"] == "purged" for i in items)
    print("  · 后续批次永久删除 scenario-b，本批次快照保留其追溯记录")
    conn.close()


def main():
    for title, scenario in (
        ("场景 1：保全先提交", scenario_guard_wins),
        ("场景 2：清理先提交（移出可找回）", scenario_cleanup_wins),
        ("场景 3：批次上限", scenario_batch_limit),
        ("场景 4：误清理整组恢复", scenario_recovery),
        ("场景 5：超期永久删除", scenario_overdue_purge),
    ):
        conn = connect()
        ids = reset(conn)
        conn.close()
        print(title)
        scenario(ids)
    print("全部场景通过")


if __name__ == "__main__":
    main()
