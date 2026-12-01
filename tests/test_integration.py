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

        self.assertEqual([d["build_id"] for d in outcome.deleted], [old, mid])
        self.assertEqual(outcome.total_deleted_logs, 6)
        self.assertEqual(outcome.remaining_eligible, 0)
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM builds WHERE id = %s", (future,))
            self.assertEqual(cur.fetchone()[0], 1)
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id IN (%s, %s)",
                        (old, mid))
            self.assertEqual(cur.fetchone()[0], 0)  # 日志整组级联删除
            cur.execute("SELECT count(*) FROM cleanup_run_items WHERE run_id = %s",
                        (outcome.run_id,))
            self.assertEqual(cur.fetchone()[0], 2)
        self.conn.commit()

    def test_batch_limit_caps_group_count_not_log_count(self):
        for i in range(5):
            self._make_build(f"b{i}", -i - 1, log_count=10)

        outcome = domain.run_cleanup(self.conn, "oncall", limit=2)

        self.assertEqual(len(outcome.deleted), 2)
        self.assertEqual(outcome.total_deleted_logs, 20)
        self.assertEqual(outcome.remaining_eligible, 3)
        self.assertTrue(outcome.reached_limit)

    def test_committed_guard_preserves_whole_group(self):
        keep = self._make_build("keep", -5, log_count=4)
        drop = self._make_build("drop", -6, log_count=3)
        domain.begin_guard(self.conn, keep, "oncall", "排查中")
        domain.commit_guard(self.conn, keep, "oncall")

        outcome = domain.run_cleanup(self.conn, "oncall", limit=10)

        self.assertEqual([d["build_id"] for d in outcome.deleted], [drop])
        self.assertEqual([s["build_id"] for s in outcome.skipped_preserved], [keep])
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (keep,))
            self.assertEqual(cur.fetchone()[0], 4)
        self.conn.commit()
        self.assertEqual(outcome.remaining_eligible, 0)

    def test_open_guard_is_skipped_then_checked_again_next_batch(self):
        locked = self._make_build("locked", -10, log_count=3)  # 最先到期
        other = self._make_build("other", -9, log_count=2)
        newer = self._make_build("newer", -1, log_count=2)
        domain.begin_guard(self.conn, locked, "oncall")

        first = domain.run_cleanup(self.conn, "oncall", limit=1)
        # 被锁的构建只跳过、不消耗上限，继续删掉其他项。
        self.assertEqual([d["build_id"] for d in first.deleted], [other])
        self.assertEqual([s["build_id"] for s in first.skipped_locked], [locked])

        second = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([d["build_id"] for d in second.deleted], [newer])
        self.assertEqual([s["build_id"] for s in second.skipped_locked], [locked])

        # 回滚后下一批就能清理它。
        domain.rollback_guard(self.conn, locked, "oncall")
        third = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([d["build_id"] for d in third.deleted], [locked])
        self.assertEqual(third.remaining_eligible, 0)

    def test_cleanup_first_then_guard_commit_reports_logs_cleaned(self):
        build = self._make_build("race", -3, log_count=3)
        domain.begin_guard(self.conn, build, "oncall")

        # 模拟"清理先提交"：另一个值班员强制回滚后清理掉整组。
        domain.force_rollback_guard(self.conn, build, "admin", forced=True)
        outcome = domain.run_cleanup(self.conn, "admin", limit=5)
        self.assertEqual([d["build_id"] for d in outcome.deleted], [build])

        result = domain.commit_guard(self.conn, build, "oncall")
        self.assertEqual(result["status"], "logs_cleaned")
        self.assertIn("已被清理", result["message"])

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

        self.assertEqual([d["build_name"] for d in outcome.deleted], ["cold"])
        self.assertEqual([s["build_id"] for s in outcome.skipped_locked], [build])

        holder.rollback()
        again = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([d["build_id"] for d in again.deleted], [build])

    def test_guard_committed_after_scan_is_not_deleted(self):
        """扫描后、删除前提交的保全，必须在锁内复核时被发现并整组保留。"""
        build = self._make_build("late", -2, log_count=2)
        domain.begin_guard(self.conn, build, "oncall")
        # 让清理先扫描到该构建（open 时它在候选里）……
        conn2 = _connect(self.schema)
        self.addCleanup(lambda: conn2.closed or conn2.close())
        candidates = domain.load_builds(conn2, expired_only=True)
        self.assertIn(build, [b.id for b in candidates])

        # ……然后同一构建被提交保全，再走单组删除路径：
        domain.commit_guard(self.conn, build, "oncall")
        result, _ = domain._delete_build(conn2, build)
        self.assertEqual(result, "preserved")
        with conn2.cursor() as cur:
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build,))
            self.assertEqual(cur.fetchone()[0], 2)
        conn2.rollback()

    def test_multiple_logs_share_group_lifecycle(self):
        build = self._make_build("multi", -2, log_count=50)
        outcome = domain.run_cleanup(self.conn, "oncall", limit=1)
        self.assertEqual(outcome.deleted[0]["log_count"], 50)
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build,))
            self.assertEqual(cur.fetchone()[0], 0)
        self.conn.commit()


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

    def test_cleanup_via_form_names_deleted_build(self):
        self._login()
        resp = self.client.post("/cleanup", data={"limit": "1"}, follow_redirects=True)
        self.assertEqual(resp.status_code, 200)
        body = resp.get_data(as_text=True)
        self.assertIn("批次", body)
        self.assertIn("web-expired", body)
        self.assertIn("已删除", body)
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM builds WHERE name = 'web-new'")
            self.assertEqual(cur.fetchone()[0], 1)
        self.web_conn.commit()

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

        # 保全开启时清理会跳过它；另一个已过期的构建照常删除。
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
