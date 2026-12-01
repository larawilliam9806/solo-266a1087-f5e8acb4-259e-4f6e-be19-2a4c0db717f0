"""演示数据：到期时间、日志条数各不相同的构建。

可用 SEED_DEMO=0 关闭。按构建名幂等，重复启动不会重复插入。
日志保留期刻意错开，方便演示"按到期先后"整组清理。
"""
from __future__ import annotations

import os

from psycopg import Connection

# (构建名, 项目, 分支, 状态, 相对现在到期小时数, 日志条数, 是否已提交保全)
# now_h 为负表示已过期。
BUILD_SPECS = [
    ("build-1042", "payment-api", "release/2026.11", "failed", -72, 7, False),
    ("build-1041", "payment-api", "main", "succeeded", -60, 4, False),
    ("build-1039", "order-service", "main", "failed", -48, 12, False),
    ("build-1036", "order-service", "feature/refund", "succeeded", -30, 3, False),
    ("build-1031", "gateway", "main", "failed", -20, 6, False),
    ("build-1028", "gateway", "hotfix/timeout", "succeeded", -10, 9, False),
    # 已提交保全、但已过期：清理必须整组保留。
    ("build-990", "gateway", "main", "succeeded", -5, 5, True),
    # 尚未到期、但组内已有个别日志到期的构建。
    ("build-980", "billing", "main", "failed", 30, 8, False),
    # 还没到期的普通构建。
    ("build-975", "billing", "main", "succeeded", 120, 4, False),
    ("build-1010", "search", "main", "succeeded", 800, 6, False),
]

LOG_TEMPLATES = [
    "[{ts}] INFO  build {name} started on agent-{agent}",
    "[{ts}] INFO  checkout {name} ({branch})",
    "[{ts}] INFO  restore cache: {n} entries",
    "[{ts}] WARN  dependency resolution took {ms}ms",
    "[{ts}] DEBUG docker build ... step {n}/12",
    "[{ts}] DEBUG compile module {n}: ok",
    "[{ts}] ERROR test case #{n} failed: expected 200, got 500",
    "[{ts}] INFO  artifact bundle-{name}-{n}.tar.gz uploaded ({kb} KiB)",
    "[{ts}] INFO  build finished with status {status}",
    "[{ts}] INFO  log retention scheduled, expires soon",
]


def seed_demo(conn: Connection) -> int:
    if os.environ.get("SEED_DEMO", "1") not in ("1", "true", "yes", "on"):
        return 0

    inserted = 0
    with conn.cursor() as cur:
        for idx, spec in enumerate(BUILD_SPECS):
            name, project, branch, status, now_h, log_count, guarded = spec
            cur.execute("SELECT 1 FROM builds WHERE name = %s", (name,))
            if cur.fetchone() is not None:
                continue

            cur.execute(
                "INSERT INTO builds (name, project, branch, status, expires_at, created_at) "
                "VALUES (%s, %s, %s, %s, now() + make_interval(secs => %s), "
                "        now() - make_interval(secs => %s)) RETURNING id",
                (name, project, branch, status, now_h * 3600, (abs(now_h) + 4) * 3600),
            )
            build_id = int(cur.fetchone()[0])

            for seq in range(log_count):
                # 组内日志保留期略有差异：最后一条最晚，其余依次提前。
                log_offset_h = now_h + (log_count - seq - 1) * 0.5
                content = LOG_TEMPLATES[(idx + seq) % len(LOG_TEMPLATES)].format(
                    ts=f"2026-11-{14 + (idx % 10):02d}T{seq:02d}:{(seq * 7) % 60:02d}:00Z",
                    name=name,
                    branch=branch,
                    agent=(idx % 4) + 1,
                    n=seq + 1,
                    ms=120 + seq * 31,
                    kb=48 + seq * 17,
                    status=status,
                )
                cur.execute(
                    "INSERT INTO build_logs (build_id, seq, content, bytes, expires_at) "
                    "VALUES (%s, %s, %s, %s, now() + make_interval(secs => %s))",
                    (build_id, seq, content, len(content.encode("utf-8")),
                     log_offset_h * 3600),
                )
            # 构建到期时间 = 组内最早到期日志，保证"整组"语义一致。
            cur.execute(
                "UPDATE builds SET expires_at = (SELECT min(expires_at) FROM build_logs "
                "WHERE build_id = %s) WHERE id = %s",
                (build_id, build_id),
            )

            if guarded:
                cur.execute(
                    "INSERT INTO guard_events (build_id, state, reason, actor, resolved_at, "
                    "resolved_by) VALUES (%s, 'committed', %s, 'oncall', now(), 'oncall')",
                    (build_id, "客诉排查：网关超时复现基线"),
                )
            inserted += 1
    conn.commit()
    return inserted
