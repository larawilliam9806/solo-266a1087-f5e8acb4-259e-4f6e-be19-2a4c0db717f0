"""端到端并发演示脚本（可选，需要 PostgreSQL + 已安装 Flask）。

覆盖需求里最关键的竞争：保全事务先提交 / 清理先提交。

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
    outcome = domain.run_cleanup(other, "admin", limit=10)
    assert ids["scenario-a"] in [s["build_id"] for s in outcome.skipped_locked], outcome
    print("  · 保全进行中：清理跳过 scenario-a，继续删其他过期构建 ->",
          [d["build_name"] for d in outcome.deleted])

    domain.commit_guard(conn, ids["scenario-a"], "oncall")
    outcome2 = domain.run_cleanup(other, "admin", limit=10)
    assert ids["scenario-a"] not in [d["build_id"] for d in outcome2.deleted]
    with other.cursor() as cur:
        cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s",
                    (ids["scenario-a"],))
        assert cur.fetchone()[0] == 4
    print("  · 保全已提交：scenario-a 整组 4 条日志保留")
    conn.close()
    other.close()


def scenario_cleanup_wins(ids):
    """清理先提交：再提交保全时必须提示日志已清理。"""
    conn = connect()
    domain.begin_guard(conn, ids["scenario-b"], "oncall")
    # 真实竞争由行锁裁决；这里用"强制回滚 + 清理"串行复现"清理先提交"。
    domain.force_rollback_guard(conn, ids["scenario-b"], "admin", forced=True)
    outcome = domain.run_cleanup(conn, "admin", limit=10)
    assert ids["scenario-b"] in [d["build_id"] for d in outcome.deleted]

    result = domain.commit_guard(conn, ids["scenario-b"], "oncall")
    assert result["status"] == "logs_cleaned", result
    print("  · 清理先提交：保全提交返回 ->", result["message"])
    conn.close()


def scenario_batch_limit(ids):
    conn = connect()
    outcome = domain.run_cleanup(conn, "oncall", limit=1)
    print("  · 每批上限 1：实际删除", [d["build_name"] for d in outcome.deleted],
          "剩余待清理", outcome.remaining_eligible)
    assert len(outcome.deleted) == 1
    conn.close()


def main():
    for title, scenario in (
        ("场景 1：保全先提交", scenario_guard_wins),
        ("场景 2：清理先提交", scenario_cleanup_wins),
        ("场景 3：批次上限", scenario_batch_limit),
    ):
        conn = connect()
        ids = reset(conn)
        conn.close()
        print(title)
        scenario(ids)
    print("全部场景通过")


if __name__ == "__main__":
    main()
