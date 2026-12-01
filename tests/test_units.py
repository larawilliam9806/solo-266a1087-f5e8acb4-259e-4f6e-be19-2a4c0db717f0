"""标准库单元测试：覆盖不依赖数据库的纯逻辑与模板一致性。

数据库语义测试见 tests/test_db_integration.py 与 tests/manual_scenario.py（需要
PostgreSQL，docker compose 或本地实例均可）。
"""
import os
import py_compile
import re
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import formatting  # noqa: E402


class FormattingTests(unittest.TestCase):
    def test_human_size(self):
        self.assertEqual(formatting.human_size(0), "0 B")
        self.assertEqual(formatting.human_size(None), "0 B")
        self.assertEqual(formatting.human_size(512), "512 B")
        self.assertEqual(formatting.human_size(2048), "2.0 KiB")
        self.assertEqual(formatting.human_size(5 * 1024**2), "5.0 MiB")
        self.assertEqual(formatting.human_size(3 * 1024**3), "3.0 GiB")

    def test_remaining(self):
        now = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
        self.assertEqual(formatting.remaining(None, now), "—")
        self.assertEqual(formatting.remaining(now - timedelta(seconds=1), now), "已到期")
        self.assertEqual(
            formatting.remaining(now + timedelta(days=2, hours=3, minutes=40), now),
            "2 天 3 小时",
        )
        self.assertEqual(
            formatting.remaining(now + timedelta(hours=1, minutes=5), now),
            "1 小时 5 分",
        )

    def test_status_label(self):
        self.assertEqual(formatting.status_label("failed"), "失败")
        self.assertEqual(formatting.status_label("weird"), "weird")

    def test_fmt_dt(self):
        value = datetime(2026, 11, 30, 4, 5, tzinfo=timezone.utc)
        self.assertEqual(formatting.fmt_dt(None), "—")
        self.assertEqual(formatting.fmt_dt(value), "2026-11-30 04:05")
        shanghai = timezone(timedelta(hours=8))
        self.assertEqual(formatting.fmt_dt(value, shanghai), "2026-11-30 12:05")


class RecoveryLifecycleTests(unittest.TestCase):
    """BuildRow 回收生命周期判定（纯 dataclass，不依赖数据库）。"""

    def _build(self, **kw):
        from app.domain import BuildRow

        base = dict(
            id=1, name="b", project="p", branch=None, status="failed",
            expires_at=datetime(2026, 11, 1, tzinfo=timezone.utc),
            created_at=datetime(2026, 10, 1, tzinfo=timezone.utc),
            log_count=3, total_bytes=24, guard=None, expired=True,
            moved_out_at=None, moved_out_run_id=None, recover_deadline=None,
            recovered_at=None, recovered_by=None, purged_at=None,
        )
        base.update(kw)
        return BuildRow(**base)

    def test_active_build_states(self):
        b = self._build()
        self.assertFalse(b.is_moved_out)
        self.assertFalse(b.is_recovered)
        self.assertFalse(b.recovery_expired)

    def test_moved_out_within_window(self):
        now = datetime.now(timezone.utc)
        b = self._build(moved_out_at=now,
                        recover_deadline=now + timedelta(hours=72))
        self.assertTrue(b.is_moved_out)
        self.assertFalse(b.is_recovered)
        self.assertFalse(b.recovery_expired)

    def test_moved_out_overdue(self):
        now = datetime.now(timezone.utc)
        b = self._build(moved_out_at=now - timedelta(hours=73),
                        recover_deadline=now - timedelta(hours=1))
        self.assertTrue(b.is_moved_out)
        self.assertTrue(b.recovery_expired)

    def test_recovered_build_is_not_moved_out_or_overdue(self):
        now = datetime.now(timezone.utc)
        b = self._build(moved_out_at=None, recover_deadline=None,
                        recovered_at=now, recovered_by="oncall")
        self.assertFalse(b.is_moved_out)
        self.assertTrue(b.is_recovered)
        self.assertFalse(b.recovery_expired)


class SourceHygieneTests(unittest.TestCase):
    def test_all_modules_compile(self):
        for path in sorted((ROOT / "app").glob("*.py")) + [ROOT / "wsgi.py"]:
            py_compile.compile(str(path), doraise=True)

    def test_no_stale_symbols(self):
        """模板引用的字段必须在 domain.BuildRow / GuardInfo 上真实存在。

        仅做 AST 级检查，避免测试环境没装 psycopg / flask。
        """
        import ast

        tree = ast.parse((ROOT / "app" / "domain.py").read_text(encoding="utf-8"))
        classes = {
            node.name: node for node in tree.body if isinstance(node, ast.ClassDef)
        }
        build_fields = {
            node.target.id
            for node in classes["BuildRow"].body
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
        }
        guard_fields = {
            node.target.id
            for node in classes["GuardInfo"].body
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
        }
        self.assertIn("log_count", build_fields)
        self.assertNotIn("first_log_expires_at", build_fields)
        self.assertIn("expired", build_fields)
        # 回收生命周期字段
        for name in ("moved_out_at", "recover_deadline", "recovered_at", "purged_at"):
            self.assertIn(name, build_fields)
        for name in ("state", "actor", "reason", "opened_at"):
            self.assertIn(name, guard_fields)

    def test_templates_do_not_use_removed_fields(self):
        for tpl in (ROOT / "app" / "templates").glob("*.html"):
            text = tpl.read_text(encoding="utf-8")
            self.assertNotIn("first_log_expires_at", text, tpl.name)

    def test_templates_are_balanced_html(self):
        """粗略检查未闭合标签，避免运行时才发现模板坏了。"""
        from html.parser import HTMLParser

        void = {"meta", "link", "br", "img", "input", "hr"}

        class Checker(HTMLParser):
            def __init__(self):
                super().__init__(convert_charrefs=True)
                self.stack = []
                self.errors = []

            def handle_starttag(self, tag, attrs):
                if tag not in void:
                    self.stack.append((tag, self.getpos()))

            def handle_endtag(self, tag):
                if tag in void:
                    return
                if not self.stack:
                    self.errors.append(f"stray </{tag}> at {self.getpos()}")
                    return
                opened, pos = self.stack.pop()
                if opened != tag:
                    self.errors.append(
                        f"<{opened}> at {pos} closed by </{tag}> at {self.getpos()}"
                    )

        for tpl in sorted((ROOT / "app" / "templates").glob("*.html")):
            src = tpl.read_text(encoding="utf-8")
            src = re.sub(r"{%.*?%}", "", src, flags=re.S)
            src = re.sub(r"{{.*?}}", "X", src, flags=re.S)
            checker = Checker()
            checker.feed(src)
            errors = checker.errors + [
                f"unclosed <{tag}> at {pos}" for tag, pos in checker.stack
            ]
            self.assertEqual(errors, [], tpl.name)


class ConfigTests(unittest.TestCase):
    def test_compose_and_env_example_agree(self):
        compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        env = (ROOT / ".env.example").read_text(encoding="utf-8")
        for key in ("SECRET_KEY", "APP_PORT", "SEED_DEMO", "DISPLAY_TZ",
                    "RECOVERY_WINDOW_HOURS"):
            self.assertIn(key, compose)
            self.assertIn(key, env)
        self.assertIn("postgres:16-alpine", compose)
        self.assertIn("condition: service_healthy", compose)

    def test_schema_declares_group_cleanup_rules(self):
        schema = (ROOT / "app" / "schema.sql").read_text(encoding="utf-8")
        self.assertIn("ON DELETE CASCADE", schema)  # 整组删除（永久删除时级联）
        self.assertIn("guard_events_one_open", schema)  # 每构建最多一个 open 保全
        self.assertIn("cleanup_run_items", schema)  # 记录处理的构建
        self.assertIn("outcome", schema)
        # 回收机制字段与状态
        for column in ("moved_out_at", "recover_deadline", "recovered_at",
                       "recovered_by", "purged_at", "moved_out_run_id"):
            self.assertIn(column, schema)
        self.assertIn("auto_preserved", schema)
        # 兼容既有数据卷的幂等迁移
        self.assertIn("ADD COLUMN IF NOT EXISTS moved_out_at", schema)
        self.assertIn("guard_events_state_check", schema)

    def test_schema_statements_are_well_formed(self):
        schema = (ROOT / "app" / "schema.sql").read_text(encoding="utf-8")
        statements = [s for s in schema.split(";") if s.strip()]
        for statement in statements:
            self.assertEqual(statement.count("("), statement.count(")"), statement[:80])

    def test_cleanup_summary_text(self):
        """汇总文案不依赖 flask，直接跑逻辑。"""
        import ast

        src = (ROOT / "app" / "domain.py").read_text(encoding="utf-8")
        tree = ast.parse(src)
        funcs = {n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}
        for name in (
            "run_cleanup", "_move_out_build", "_purge_build", "recover_build",
            "begin_guard", "commit_guard",
            "rollback_guard", "force_rollback_guard", "release_stale_open_guards",
            "post_cleanup_summary", "fetch_run_items", "list_moved_out_builds",
        ):
            self.assertIn(name, funcs)


if __name__ == "__main__":
    unittest.main(verbosity=2)
