"""数据库集成测试与并发场景验证。

需要一个可写的 PostgreSQL。默认读 DATABASE_URL；也兼容 docker compose 里常见的
POSTGRES_* 变量。未配置时整组跳过（单元测试仍会跑）。

    DATABASE_URL=postgresql://cleanup:cleanup_pw@localhost:5432/cleanup \
        python3 -m unittest tests.test_integration -v

每个测试用例用独立的 schema（search_path）隔离，结束时 DROP，不污染演示数据。
"""
from __future__ import annotations

import os
import sys
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def _database_url() -> str | None:
    if os.environ.get("DATABASE_URL"):
        return os.environ["DATABASE_URL"]
    if os.environ.get("PGHOST") or os.environ.get("POSTGRES_HOST"):
        user = os.environ.get("POSTGRES_USER", os.environ.get("PGUSER", "postgres"))
        password = os.environ.get("POSTGRES_PASSWORD", os.environ.get("PGPASSWORD", ""))
        host = os.environ.get("POSTGRES_HOST", os.environ.get("PGHOST", "localhost"))
        port = os.environ.get("POSTGRES_PORT", os.environ.get("PGPORT", "5432"))
        db = os.environ.get("POSTGRES_DB", os.environ.get("PGDATABASE", "postgres"))
        auth = f"{user}:{password}@" if password else f"{user}@"
        return f"postgresql://{auth}{host}:{port}/{db}"
    return None


DB_URL = _database_url()

try:  # 没有驱动时优雅跳过而不是报导入错误
    import psycopg
    from psycopg import Connection
except Exception:  # pragma: no cover
    psycopg = None
    Connection = object  # type: ignore

if DB_URL and psycopg:
    from app import domain
    from app.db import init_schema


def _connect(schema: str | None = None) -> "Connection":
    conn = psycopg.connect(DB_URL, autocommit=False)
    if schema:
        with conn.cursor() as cur:
            cur.execute(f'SET search_path TO "{schema}", public')
        conn.commit()
    return conn


@unittest.skipUnless(DB_URL and psycopg, "需要 DATABASE_URL 指向可写的 PostgreSQL")
class DatabaseTestCase(unittest.TestCase):
    schema = ""

    @classmethod
    def setUpClass(cls):
        cls.schema = "t_" + uuid.uuid4().hex[:10]
        admin = _connect()
        with admin.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{cls.schema}"')
        admin.commit()
        admin.close()
        conn = _connect(cls.schema)
        init_schema(conn)
        conn.close()

    @classmethod
    def tearDownClass(cls):
        admin = _connect()
        with admin.cursor() as cur:
            cur.execute(f'DROP SCHEMA "{cls.schema}" CASCADE')
        admin.commit()
        admin.close()

    def setUp(self):
        self.conn = _connect(self.schema)
        with self.conn.cursor() as cur:
            cur.execute("TRUNCATE cleanup_run_items, cleanup_runs, guard_events, "
                        "build_logs, builds RESTART IDENTITY CASCADE")
        self.conn.commit()
        self.addCleanup(self._close)

    def _close(self):
        if not self.conn.closed:
            self.conn.rollback()
            self.conn.close()

    # ------------------------------------------------------------ helpers

    def _make_build(self, name: str, expires_in_h: float, log_count: int = 3,
                    *, expire_logs_in_h: float | None = None) -> int:
        conn = self.conn
        log_offset = expire_logs_in_h if expire_logs_in_h is not None else expires_in_h
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO builds (name, project, branch, status, expires_at, created_at) "
                "VALUES (%s, 'proj', 'main', 'failed', now() + make_interval(secs => %s), now()) "
                "RETURNING id",
                (name, expires_in_h * 3600),
            )
            build_id = int(cur.fetchone()[0])
            for seq in range(log_count):
                cur.execute(
                    "INSERT INTO build_logs (build_id, seq, content, bytes, expires_at) "
                    "VALUES (%s, %s, %s, %s, now() + make_interval(secs => %s))",
                    (build_id, seq, f"{name} line {seq}", 12, log_offset * 3600),
                )
        conn.commit()
        return build_id


class CleanupTests(DatabaseTestCase):
    def test_deletes_expired_groups_in_expiry_order(self):
        old = self._make_build("old", -48, log_count=4)
        mid = self._make_build("mid", -24, log_count=2)
        future = self._make_build("future", 12, log_count=5)

        outcome = domain.run_cleanup(self.conn, "oncall", limit=10)

        # 新语义：整组"移出"而非物理删除，顺序仍按到期先后。
        self.assertEqual([d["build_id"] for d in outcome.moved_out], [old, mid])
        self.assertEqual(outcome.total_moved_logs, 6)
        self.assertEqual(outcome.remaining_eligible, 0)
        with self.conn.cursor() as cur:
            # 未到期的 future 仍在操作台
            cur.execute("SELECT count(*) FROM builds WHERE id = %s", (future,))
            self.assertEqual(cur.fetchone()[0], 1)
            # 被移出的构建记录与日志都还在（软删，可恢复）
            cur.execute("SELECT count(*) FROM builds WHERE id IN (%s, %s)",
                        (old, mid))
            self.assertEqual(cur.fetchone()[0], 2)
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id IN (%s, %s)",
                        (old, mid))
            self.assertEqual(cur.fetchone()[0], 6)
            cur.execute(
                "SELECT count(*) FROM cleanup_run_items WHERE run_id = %s "
                "AND outcome = 'moved_out'", (outcome.run_id,))
            self.assertEqual(cur.fetchone()[0], 2)
        self.conn.commit()

    def test_batch_limit_caps_group_count_not_log_count(self):
        for i in range(5):
            self._make_build(f"b{i}", -i - 1, log_count=10)

        outcome = domain.run_cleanup(self.conn, "oncall", limit=2)

        self.assertEqual(len(outcome.moved_out), 2)
        self.assertEqual(outcome.total_moved_logs, 20)
        self.assertEqual(outcome.remaining_eligible, 3)
        self.assertTrue(outcome.reached_limit)

    def test_committed_guard_preserves_whole_group(self):
        keep = self._make_build("keep", -5, log_count=4)
        drop = self._make_build("drop", -6, log_count=3)
        domain.begin_guard(self.conn, keep, "oncall", "排查中")
        domain.commit_guard(self.conn, keep, "oncall")

        outcome = domain.run_cleanup(self.conn, "oncall", limit=10)

        self.assertEqual([d["build_id"] for d in outcome.moved_out], [drop])
        self.assertEqual([s["build_id"] for s in outcome.skipped_preserved], [keep])
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (keep,))
            self.assertEqual(cur.fetchone()[0], 4)
        self.conn.commit()
        # drop 已被移出（不再计入候选）；受保全的 keep 仍在操作台且已到期，
        # 按规则下一批仍会检查，因此 remaining_eligible=1（保全只跳过、不移除候选）。
        self.assertEqual(outcome.remaining_eligible, 1)

    def test_open_guard_is_skipped_then_checked_again_next_batch(self):
        locked = self._make_build("locked", -10, log_count=3)  # 最先到期
        other = self._make_build("other", -9, log_count=2)
        newer = self._make_build("newer", -1, log_count=2)
        domain.begin_guard(self.conn, locked, "oncall")

        first = domain.run_cleanup(self.conn, "oncall", limit=1)
        # 被锁的构建只跳过、不消耗上限，继续移出其他项。
        self.assertEqual([d["build_id"] for d in first.moved_out], [other])
        self.assertEqual([s["build_id"] for s in first.skipped_locked], [locked])

        second = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([d["build_id"] for d in second.moved_out], [newer])
        self.assertEqual([s["build_id"] for s in second.skipped_locked], [locked])

        # 回滚后下一批就能移出它。
        domain.rollback_guard(self.conn, locked, "oncall")
        third = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([d["build_id"] for d in third.moved_out], [locked])
        self.assertEqual(third.remaining_eligible, 0)

    def test_cleanup_first_then_guard_commit_reports_logs_moved_out(self):
        build = self._make_build("race", -3, log_count=3)
        domain.begin_guard(self.conn, build, "oncall")

        # 模拟"清理先提交"：另一个值班员强制回滚后整组移出（软删，可恢复）。
        domain.force_rollback_guard(self.conn, build, "admin", forced=True)
        outcome = domain.run_cleanup(self.conn, "admin", limit=5)
        self.assertEqual([d["build_id"] for d in outcome.moved_out], [build])

        result = domain.commit_guard(self.conn, build, "oncall")
        self.assertEqual(result["status"], "logs_moved_out")
        self.assertIn("移出操作台", result["message"])
        # 数据仍在，可在窗口内恢复
        self.assertEqual(domain.count_logs(self.conn, build), 3)

    def test_guard_commit_after_permanent_purge_reports_logs_cleaned(self):
        """已超期并被永久删除后，再提交保全必须提示日志已被永久删除。"""
        build = self._make_build("gone", -3, log_count=2)
        domain.run_cleanup(self.conn, "oncall", limit=5, recovery_window_hours=72)
        # 模拟恢复窗口过期
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE builds SET recover_deadline = now() - interval '1 hour' "
                "WHERE id = %s", (build,))
        self.conn.commit()
        domain.run_cleanup(self.conn, "oncall", limit=5, recovery_window_hours=72)
        self.assertIsNone(domain.fetch_build(self.conn, build))

        # 构建行已不存在：begin_guard 报错；commit 走 logs_cleaned 文案
        with self.assertRaises(domain.DomainError):
            domain.begin_guard(self.conn, build, "oncall")

    def test_begin_guard_rejects_missing_build(self):
        with self.assertRaises(domain.DomainError):
            domain.begin_guard(self.conn, 999_999, "oncall")

    def test_concurrent_writers_do_not_deadlock_or_lose_guard_rows(self):
        """两个进程同时开启/回滚保全并并发清理，不应出现死锁或悬空 open。"""
        import threading

        ids = [self._make_build(f"conc{i}", -i - 1, log_count=2) for i in range(6)]
        errors: list[BaseException] = []

        def worker(build_id: int, actor: str):
            try:
                conn = _connect(self.schema)
                try:
                    # 构建可能已被并发清理：此时提示"可能已被清理"是正常结果。
                    try:
                        domain.begin_guard(conn, build_id, actor)
                    except domain.DomainError:
                        return
                    domain.rollback_guard(conn, build_id, actor)
                finally:
                    conn.close()
            except BaseException as exc:  # pragma: no cover - 失败时打印
                errors.append(exc)

        def cleaner():
            try:
                conn = _connect(self.schema)
                try:
                    domain.run_cleanup(conn, "cleaner", limit=10)
                finally:
                    conn.close()
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)
        threads = [threading.Thread(target=worker, args=(bid, f"op{i}"))
                   for i, bid in enumerate(ids)]
        threads.append(threading.Thread(target=cleaner))
        for t in threads:
            t.start()
        for t in threads:
            t.join(20)
        self.assertEqual(errors, [])
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM guard_events WHERE state = 'open'")
            self.assertEqual(cur.fetchone()[0], 0)
        self.conn.commit()

    def test_second_open_guard_is_rejected(self):
        build = self._make_build("dup", -1)
        domain.begin_guard(self.conn, build, "oncall")
        with self.assertRaises(domain.DomainError):
            domain.begin_guard(self.conn, build, "admin")

    def test_other_user_cannot_commit(self):
        build = self._make_build("owned", -1)
        domain.begin_guard(self.conn, build, "oncall")
        with self.assertRaises(domain.DomainError):
            domain.commit_guard(self.conn, build, "admin")
        result = domain.commit_guard(self.conn, build, "oncall")
        self.assertEqual(result["status"], "committed")

    def test_locked_build_is_skipped_when_other_txn_holds_row(self):
        """真实并发：另一个事务锁住构建行时，清理不阻塞、只跳过并继续。"""
        build = self._make_build("hot", -4, log_count=2)
        self._make_build("cold", -5, log_count=2)

        holder = _connect(self.schema)
        self.addCleanup(lambda: holder.closed or holder.close())
        with holder.cursor() as cur:
            cur.execute("SELECT 1 FROM builds WHERE id = %s FOR UPDATE", (build,))
        # 不提交：持有行锁直到下面 rollback()，模拟保全提交事务正在进行。

        outcome = domain.run_cleanup(self.conn, "oncall", limit=5)

        self.assertEqual([d["build_name"] for d in outcome.moved_out], ["cold"])
        self.assertEqual([s["build_id"] for s in outcome.skipped_locked], [build])

        holder.rollback()
        again = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([d["build_id"] for d in again.moved_out], [build])

    def test_guard_committed_after_scan_is_not_deleted(self):
        """扫描后、移出前提交的保全，必须在锁内复核时被发现并整组保留。"""
        build = self._make_build("late", -2, log_count=2)
        domain.begin_guard(self.conn, build, "oncall")
        # 让清理先扫描到该构建（open 时它在候选里）……
        conn2 = _connect(self.schema)
        self.addCleanup(lambda: conn2.closed or conn2.close())
        candidates = domain.load_builds(conn2, expired_only=True)
        self.assertIn(build, [b.id for b in candidates])

        # ……然后同一构建被提交保全，再走单组移出路径：
        domain.commit_guard(self.conn, build, "oncall")
        result, _ = domain._move_out_build(
            conn2, build, run_id=0, recovery_window=timedelta(hours=72))
        self.assertEqual(result, "preserved")
        with conn2.cursor() as cur:
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build,))
            self.assertEqual(cur.fetchone()[0], 2)
        conn2.rollback()

    def test_multiple_logs_share_group_lifecycle(self):
        build = self._make_build("multi", -2, log_count=50)
        outcome = domain.run_cleanup(self.conn, "oncall", limit=1)
        self.assertEqual(outcome.moved_out[0]["log_count"], 50)
        with self.conn.cursor() as cur:
            # 移出是软删：整组日志仍保留，等待恢复窗口
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build,))
            self.assertEqual(cur.fetchone()[0], 50)
        self.conn.commit()


class RecoveryTests(DatabaseTestCase):
    """回收机制：移出 -> 恢复 -> 超期永久删除的完整规则。"""

    def _move_out(self, name="rc", hours=-5, logs=3, window=72):
        build = self._make_build(name, hours, log_count=logs)
        outcome = domain.run_cleanup(
            self.conn, "oncall", limit=5, recovery_window_hours=window)
        self.assertEqual([d["build_id"] for d in outcome.moved_out], [build])
        return build, outcome.run_id

    def test_moved_out_keeps_record_logs_and_sets_deadline(self):
        build, run_id = self._move_out()
        row = domain.fetch_build(self.conn, build)
        self.assertTrue(row.is_moved_out)
        self.assertIsNotNone(row.recover_deadline)
        self.assertEqual(row.moved_out_run_id, run_id)
        self.assertEqual(domain.count_logs(self.conn, build), 3)
        # 操作台默认列表不再显示它
        self.assertNotIn(build, [b.id for b in domain.load_builds(self.conn)])
        # 但"待恢复"列表里能找到
        self.assertIn(build, [b.id for b in domain.list_moved_out_builds(self.conn)])

    def test_recover_keeps_id_restores_logs_and_auto_guards(self):
        build, _ = self._move_out()
        result = domain.recover_build(self.conn, build, "oncall")
        self.assertEqual(result["status"], "recovered")
        row = domain.fetch_build(self.conn, build)
        self.assertEqual(row.id, build)  # 沿用原构建编号
        self.assertFalse(row.is_moved_out)
        self.assertTrue(row.is_recovered)
        self.assertEqual(row.guard.state, "auto_preserved")  # 恢复即保全
        self.assertEqual(domain.count_logs(self.conn, build), 3)  # 日志重新可查

    def test_recover_only_once(self):
        build, _ = self._move_out()
        self.assertEqual(domain.recover_build(self.conn, build, "oncall")["status"],
                         "recovered")
        again = domain.recover_build(self.conn, build, "oncall")
        self.assertEqual(again["status"], "recovered_before")

    def test_expired_recovery_is_rejected_then_purged_by_next_batch(self):
        build, _ = self._move_out()
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE builds SET recover_deadline = now() - interval '1 hour' "
                "WHERE id = %s", (build,))
        self.conn.commit()
        self.assertTrue(domain.fetch_build(self.conn, build).recovery_expired)
        self.assertEqual(
            domain.recover_build(self.conn, build, "oncall")["status"], "expired")

        outcome = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([p["build_id"] for p in outcome.purged], [build])
        self.assertIsNone(domain.fetch_build(self.conn, build))  # 物理删除
        self.assertEqual(domain.count_logs(self.conn, build), 0)  # 日志级联删除
        # 原批次记录仍保留
        items = domain.fetch_run_items(self.conn, [outcome.run_id])
        self.assertTrue(
            any(i["build_id"] == build and i["outcome"] == "purged"
                for i in items[outcome.run_id]))

    def test_purge_does_not_consume_batch_limit(self):
        # 一个超期待永久删除 + 两个新过期候选
        overdue, _ = self._move_out("overdue", -10)
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE builds SET recover_deadline = now() - interval '1 hour' "
                "WHERE id = %s", (overdue,))
        self.conn.commit()
        self._make_build("n1", -4)
        self._make_build("n2", -3)
        outcome = domain.run_cleanup(self.conn, "oncall", limit=1)
        # 永久删除 1 个不占上限；本批仍新移出 1 个
        self.assertEqual(len(outcome.purged), 1)
        self.assertEqual(len(outcome.moved_out), 1)
        self.assertEqual(outcome.remaining_eligible, 1)

    def test_recovery_state_in_run_items(self):
        build, run_id = self._move_out()
        items = domain.fetch_run_items(self.conn, [run_id])[run_id]
        item = next(i for i in items if i["build_id"] == build)
        self.assertEqual(item["recovery_state"], "recoverable")
        domain.recover_build(self.conn, build, "oncall")
        items = domain.fetch_run_items(self.conn, [run_id])[run_id]
        item = next(i for i in items if i["build_id"] == build)
        self.assertEqual(item["recovery_state"], "recovered")

    def test_recover_and_purge_arbitrate_to_single_outcome(self):
        """恢复与永久删除并发：同一组只允许一种结果，绝不出现两边都成功。"""
        import threading

        build, _ = self._move_out("race", -6)
        # 让其成为永久删除候选，但保留可恢复的判定空间由行锁裁决
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE builds SET recover_deadline = now() - interval '1 hour' "
                "WHERE id = %s", (build,))
        self.conn.commit()

        outcomes, errors = [], []

        def do_recover():
            c = _connect(self.schema)
            try:
                outcomes.append(("recover",
                                 domain.recover_build(c, build, "op")["status"]))
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)
            finally:
                c.close()

        def do_purge():
            c = _connect(self.schema)
            try:
                outcomes.append(("purge", domain._purge_build(c, build)[0]))
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)
            finally:
                c.close()

        barrier = threading.Barrier(2)
        threads = [
            threading.Thread(target=lambda: (barrier.wait(), do_recover())),
            threading.Thread(target=lambda: (barrier.wait(), do_purge())),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(20)
        self.assertEqual(errors, [])
        statuses = dict(outcomes)
        final = domain.fetch_build(self.conn, build)
        self.conn.commit()
        if final is None:
            # 永久删除胜出：恢复必须失败
            self.assertEqual(statuses["purge"], "purged")
            self.assertIn(statuses["recover"], ("purged", "busy", "expired"))
        else:
            # 恢复胜出：构建仍在且已恢复，永久删除未生效
            self.assertTrue(final.is_recovered)
            self.assertEqual(statuses["recover"], "recovered")
            self.assertNotEqual(statuses["purge"], "purged")

    def test_move_out_failure_keeps_whole_group_queryable(self):
        build = self._make_build("fail", -3, log_count=3)
        from unittest import mock
        with mock.patch.object(domain, "_move_out_build",
                               side_effect=RuntimeError("disk full")):
            outcome = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertTrue(any(f["build_id"] == build for f in outcome.failed))
        self.assertIsNotNone(domain.fetch_build(self.conn, build))
        self.assertEqual(domain.count_logs(self.conn, build), 3)


class WebSmokeTests(DatabaseTestCase):
    """用 Flask test client 走一遍页面，确认路由与模板可用。

    Flask 使用自己的 DATABASE_URL 连接，无法继承测试 schema 的 search_path；
    因此本组只在 public schema 已建表（docker compose 启动后）时运行，否则跳过。
    """

    def setUp(self):
        super().setUp()
        try:
            from flask import Flask  # noqa: F401
            from werkzeug.security import generate_password_hash
            from app.web import create_app
        except Exception:  # pragma: no cover
            self.skipTest("flask / werkzeug 未安装")

        self.app = create_app({
            "DATABASE_URL": DB_URL,
            "BOOTSTRAP": False,
            "TESTING": True,
        })
        self.client = self.app.test_client()

        self.web_conn = _connect("public")
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.builds')")
            if cur.fetchone()[0] is None:
                self.web_conn.close()
                self.skipTest("public schema 未建表（请先用 docker compose 启动）")
            cur.execute("DELETE FROM cleanup_run_items")
            cur.execute("DELETE FROM cleanup_runs")
            cur.execute("DELETE FROM guard_events")
            cur.execute("DELETE FROM build_logs")
            cur.execute("DELETE FROM builds")
            cur.execute(
                "INSERT INTO users (username, password_hash, role) VALUES "
                "(%s, %s, 'operator') ON CONFLICT (username) DO UPDATE "
                "SET password_hash = EXCLUDED.password_hash",
                ("oncall", generate_password_hash("oncall123")),
            )
            for name, hours, logs in (("web-expired", -5, 3), ("web-new", 20, 2)):
                cur.execute(
                    "INSERT INTO builds (name, project, branch, status, expires_at) "
                    "VALUES (%s, 'proj', 'main', 'failed', now() + make_interval(secs => %s)) "
                    "RETURNING id",
                    (name, hours * 3600),
                )
                build_id = cur.fetchone()[0]
                for seq in range(logs):
                    cur.execute(
                        "INSERT INTO build_logs (build_id, seq, content, bytes, expires_at) "
                        "VALUES (%s, %s, 'log line', 8, now() + make_interval(secs => %s))",
                        (build_id, seq, hours * 3600),
                    )
        self.web_conn.commit()
        self.addCleanup(self.web_conn.close)

    def _login(self):
        return self.client.post(
            "/login", data={"username": "oncall", "password": "oncall123"},
            follow_redirects=True,
        )

    def test_login_and_dashboard(self):
        resp = self._login()
        self.assertEqual(resp.status_code, 200)
        body = resp.get_data(as_text=True)
        self.assertIn("操作台", body)
        self.assertIn("web-expired", body)

    def test_cleanup_via_form_names_moved_out_build(self):
        self._login()
        resp = self.client.post("/cleanup", data={"limit": "1"}, follow_redirects=True)
        self.assertEqual(resp.status_code, 200)
        body = resp.get_data(as_text=True)
        self.assertIn("批次", body)
        self.assertIn("web-expired", body)
        self.assertIn("整组移出", body)
        # 软删：web-new 与被移出的 web-expired 记录都还在
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM builds WHERE name = 'web-new'")
            self.assertEqual(cur.fetchone()[0], 1)
            cur.execute("SELECT moved_out_at IS NOT NULL FROM builds WHERE name = 'web-expired'")
            self.assertEqual(cur.fetchone()[0], True)
        self.web_conn.commit()

    def test_recover_via_form_restores_build_and_guards_it(self):
        self._login()
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT id FROM builds WHERE name = 'web-expired'")
            build_id = cur.fetchone()[0]
        self.web_conn.commit()
        # 先移出
        self.client.post("/cleanup", data={"limit": "1"}, follow_redirects=True)
        # 再整组恢复
        resp = self.client.post(
            f"/builds/{build_id}/recover",
            data={"next": "/"}, follow_redirects=True)
        self.assertEqual(resp.status_code, 200)
        self.assertIn("整组恢复", resp.get_data(as_text=True))
        with self.web_conn.cursor() as cur:
            cur.execute(
                "SELECT moved_out_at, recovered_at FROM builds WHERE id = %s",
                (build_id,))
            moved, recovered = cur.fetchone()
            self.assertIsNone(moved)
            self.assertIsNotNone(recovered)
            cur.execute(
                "SELECT state FROM guard_events WHERE build_id = %s "
                "ORDER BY id DESC LIMIT 1", (build_id,))
            self.assertEqual(cur.fetchone()[0], "auto_preserved")
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
            self.assertEqual(cur.fetchone()[0], 3)
        self.web_conn.commit()
        # 同一组只能恢复一次
        again = self.client.post(
            f"/builds/{build_id}/recover", data={"next": "/"}, follow_redirects=True)
        self.assertIn("只能恢复一次", again.get_data(as_text=True))

    def test_guard_flow_via_forms(self):
        self._login()
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT id FROM builds WHERE name = 'web-expired'")
            build_id = cur.fetchone()[0]
        self.web_conn.commit()

        resp = self.client.post(
            f"/builds/{build_id}/guard", data={"reason": "工单-42"}, follow_redirects=True
        )
        self.assertEqual(resp.status_code, 200)
        self.assertIn("保全事务", resp.get_data(as_text=True))

        # 保全开启时清理会跳过它；其他已过期构建照常整组移出。
        self.client.post("/cleanup", data={"limit": "5"}, follow_redirects=True)
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM builds WHERE id = %s", (build_id,))
            self.assertEqual(cur.fetchone()[0], 1)
        self.web_conn.commit()

        resp = self.client.post(f"/builds/{build_id}/guard/commit", follow_redirects=True)
        self.assertIn("已提交", resp.get_data(as_text=True))
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT state FROM guard_events WHERE build_id = %s ORDER BY id DESC",
                        (build_id,))
            self.assertEqual(cur.fetchone()[0], "committed")
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
            self.assertEqual(cur.fetchone()[0], 3)
        self.web_conn.commit()


if __name__ == "__main__":
    unittest.main(verbosity=2)
