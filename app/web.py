"""Web 层：登录、操作台、构建详情、保全事务、清理批次。

无 JS 依赖：所有操作都是普通表单 POST + 服务端渲染结果（PRG 模式）。
"""
from __future__ import annotations

import functools
import os
from datetime import timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import psycopg
from flask import (
    Blueprint, Flask, abort, flash, g, redirect, render_template, request,
    session, url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

from . import domain, formatting
from .db import close_conn, get_conn, seed_bootstrap_lock, wait_for_db
from .domain import DomainError
from .seed import seed_demo

bp = Blueprint("main", __name__)

DEFAULT_ADMIN_PASSWORD = "admin123"
DEFAULT_ONCALL_PASSWORD = "oncall123"


# ---------------------------------------------------------------- 应用装配

def create_app(config: dict | None = None) -> Flask:
    app = Flask(__name__)
    app.config.update(
        DATABASE_URL=os.environ.get(
            "DATABASE_URL", "postgresql://cleanup:cleanup_pw@localhost:5432/cleanup"
        ),
        SECRET_KEY=os.environ.get("SECRET_KEY", "dev-only-change-me"),
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Lax",
        PERMANENT_SESSION_LIFETIME=timedelta(hours=12),
        DEFAULT_BATCH_LIMIT=int(os.environ.get("DEFAULT_BATCH_LIMIT", "5")),
        MAX_BATCH_LIMIT=int(os.environ.get("MAX_BATCH_LIMIT", "100")),
        RECOVERY_WINDOW_HOURS=int(os.environ.get("RECOVERY_WINDOW_HOURS", "72")),
        DISPLAY_TZ=os.environ.get("DISPLAY_TZ", "Asia/Shanghai").strip(),
        SHOW_DEMO_HINTS=os.environ.get("SHOW_DEMO_HINTS", "1")
        in ("1", "true", "yes", "on"),
        BOOTSTRAP=True,
    )
    if config:
        app.config.update(config)

    app.teardown_appcontext(close_conn)
    app.register_blueprint(bp)

    @app.cli.command("init-db")
    def init_db_command() -> None:
        """建表并写入演示数据（幂等）。"""
        with app.app_context():
            _bootstrap(app)
        print("database initialized")

    if app.config["BOOTSTRAP"]:
        with app.app_context():
            _bootstrap(app)

    return app


def _bootstrap(app: Flask) -> None:
    wait_for_db(app.config["DATABASE_URL"])
    with psycopg.connect(app.config["DATABASE_URL"]) as conn:
        # 多 gunicorn worker 同时启动：建表、写账号、灌演示数据整体串行化。
        with seed_bootstrap_lock(conn):
            from .db import init_schema

            init_schema(conn)
            ensure_users(conn)
            seed_demo(conn)
            domain.release_stale_open_guards(conn)


def ensure_users(conn) -> None:
    users = [
        ("admin", os.environ.get("SEED_ADMIN_PASSWORD", DEFAULT_ADMIN_PASSWORD), "admin"),
        ("oncall", os.environ.get("SEED_ONCALL_PASSWORD", DEFAULT_ONCALL_PASSWORD), "operator"),
    ]
    with conn.cursor() as cur:
        for username, password, role in users:
            cur.execute("SELECT 1 FROM users WHERE username = %s", (username,))
            if cur.fetchone() is None:
                cur.execute(
                    "INSERT INTO users (username, password_hash, role) VALUES (%s, %s, %s)",
                    (username, generate_password_hash(password), role),
                )
    conn.commit()


# ---------------------------------------------------------------- 模板辅助

def _display_tz() -> timezone | ZoneInfo:
    from flask import current_app

    name = current_app.config.get("DISPLAY_TZ") or "UTC"
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        return timezone.utc


def fmt_dt(value) -> str:
    """统一按配置时区展示；None 显示为破折号。"""
    return formatting.fmt_dt(value, _display_tz())


def human_size(num: int | None) -> str:
    return formatting.human_size(num)


def remaining(expires_at) -> str:
    return formatting.remaining(expires_at)


def status_label(value: str) -> str:
    return formatting.status_label(value)


# ---------------------------------------------------------------- 认证

def login_required(view):
    @functools.wraps(view)
    def wrapped(*args, **kwargs):
        if not g.user:
            return redirect(url_for("main.login", next=request.path))
        return view(*args, **kwargs)

    return wrapped


def admin_required(view):
    @functools.wraps(view)
    def wrapped(*args, **kwargs):
        if not g.user:
            return redirect(url_for("main.login", next=request.path))
        if g.user["role"] != "admin":
            abort(403)
        return view(*args, **kwargs)

    return wrapped


@bp.before_app_request
def load_user() -> None:
    g.user = None
    user_id = session.get("user_id")
    if user_id is not None:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT id, username, role FROM users WHERE id = %s", (user_id,))
            row = cur.fetchone()
        conn.commit()
        if row is not None:
            g.user = {"id": row[0], "username": row[1], "role": row[2]}
        else:
            session.clear()


@bp.app_template_filter("dt")
def _dt_filter(value):
    return fmt_dt(value)


@bp.app_template_filter("remaining")
def _remaining_filter(value):
    return remaining(value)


@bp.app_template_filter("size")
def _size_filter(value):
    return human_size(value)


@bp.app_template_filter("status_label")
def _status_filter(value):
    return status_label(value)


@bp.route("/login", methods=["GET", "POST"])
def login():
    if g.user:
        return redirect(url_for("main.index"))
    error = None
    if request.method == "POST":
        username = (request.form.get("username") or "").strip()
        password = request.form.get("password") or ""
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, username, role, password_hash FROM users WHERE username = %s",
                (username,),
            )
            row = cur.fetchone()
        conn.commit()
        if row and check_password_hash(row[3], password):
            session.clear()
            session["user_id"] = row[0]
            session.permanent = True
            target = request.args.get("next") or ""
            # 只允许站内相对路径，避免登录后被带去外站。
            if not target.startswith("/") or target.startswith("//"):
                target = url_for("main.index")
            return redirect(target)
        error = "用户名或密码错误。"
    return render_template("login.html", error=error)


@bp.route("/logout", methods=["POST"])
def logout():
    session.clear()
    return redirect(url_for("main.login"))


# ---------------------------------------------------------------- 操作台

def _clamp_limit(raw: str | None) -> int:
    from flask import current_app

    default = int(current_app.config["DEFAULT_BATCH_LIMIT"])
    maximum = int(current_app.config["MAX_BATCH_LIMIT"])
    try:
        value = int(raw) if raw is not None and raw != "" else default
    except ValueError:
        value = default
    return max(1, min(value, maximum))


@bp.route("/")
@login_required
def index():
    from flask import current_app

    conn = get_conn()
    builds = domain.load_builds(conn)
    stats = domain.fetch_stats(conn)
    open_guards = domain.list_open_guards(conn)
    moved_out = domain.list_moved_out_builds(conn)
    runs = domain.fetch_runs(conn, limit=12)
    items = domain.fetch_run_items(conn, [r["id"] for r in runs])
    for run in runs:
        run["items"] = items.get(run["id"], [])
    conn.commit()
    return render_template(
        "index.html",
        builds=builds,
        stats=stats,
        open_guards=open_guards,
        moved_out=moved_out,
        runs=runs,
        default_limit=_clamp_limit(request.args.get("limit")),
        max_limit=int(current_app.config["MAX_BATCH_LIMIT"]),
        recovery_window_hours=int(current_app.config["RECOVERY_WINDOW_HOURS"]),
    )


@bp.route("/builds/<int:build_id>")
@login_required
def build_detail(build_id: int):
    conn = get_conn()
    build = domain.fetch_build(conn, build_id)
    if build is None:
        abort(404)
    # 已移出操作台：原详情停止显示日志正文，只给出移出说明与恢复入口/截止时间。
    logs = [] if build.is_moved_out else domain.fetch_logs(conn, build_id)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, state, reason, actor, opened_at, resolved_at, resolved_by "
            "FROM guard_events WHERE build_id = %s ORDER BY id DESC",
            (build_id,),
        )
        history = [
            {"id": r[0], "state": r[1], "reason": r[2] or "", "actor": r[3],
             "opened_at": r[4], "resolved_at": r[5], "resolved_by": r[6]}
            for r in cur.fetchall()
        ]
    conn.commit()
    return render_template("build_detail.html", build=build, logs=logs, history=history)


# ---------------------------------------------------------------- 保全事务

@bp.route("/builds/<int:build_id>/guard", methods=["POST"])
@login_required
def guard_begin(build_id: int):
    reason = request.form.get("reason") or ""
    conn = get_conn()
    try:
        guard = domain.begin_guard(conn, build_id, g.user["username"], reason)
    except DomainError as exc:
        conn.rollback()
        flash(str(exc), "error")
    else:
        flash(
            f"已为构建 #{build_id} 开启保全事务 #{guard.id}；"
            "提交前该构建不会被清理，可稍后提交或回滚。",
            "success",
        )
    return redirect(url_for("main.build_detail", build_id=build_id))


@bp.route("/builds/<int:build_id>/guard/commit", methods=["POST"])
@login_required
def guard_commit(build_id: int):
    conn = get_conn()
    try:
        result = domain.commit_guard(conn, build_id, g.user["username"])
    except DomainError as exc:
        conn.rollback()
        flash(str(exc), "error")
    else:
        if result["status"] == "committed":
            flash(result["message"], "success")
        else:  # logs_cleaned（已永久删除）/ logs_moved_out（已移出，可恢复）
            flash(result["message"], "warn")
    return redirect(url_for("main.build_detail", build_id=build_id))


@bp.route("/builds/<int:build_id>/guard/rollback", methods=["POST"])
@login_required
def guard_rollback(build_id: int):
    conn = get_conn()
    try:
        result = domain.rollback_guard(conn, build_id, g.user["username"])
    except DomainError as exc:
        conn.rollback()
        flash(str(exc), "error")
    else:
        flash(result["message"], "success")
    return redirect(url_for("main.build_detail", build_id=build_id))


@bp.route("/guards/<int:guard_id>/rollback", methods=["POST"])
@admin_required
def guard_force_rollback(guard_id: int):
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute(
            "SELECT build_id, actor FROM guard_events WHERE id = %s AND state = 'open'",
            (guard_id,),
        )
        row = cur.fetchone()
    conn.commit()
    if row is None:
        flash("该保全事务已结束。", "error")
    else:
        try:
            domain.force_rollback_guard(conn, row[0], g.user["username"], forced=True)
            flash(f"已强制回滚 {row[1]} 开启的保全事务 #{guard_id}。", "success")
        except DomainError as exc:
            conn.rollback()
            flash(str(exc), "error")
    return redirect(url_for("main.index"))


# ---------------------------------------------------------------- 清理批次

@bp.route("/cleanup", methods=["POST"])
@login_required
def cleanup():
    from flask import current_app

    limit = _clamp_limit(request.form.get("limit"))
    conn = get_conn()
    try:
        outcome = domain.run_cleanup(
            conn, g.user["username"], limit,
            recovery_window_hours=int(current_app.config["RECOVERY_WINDOW_HOURS"]),
        )
    except DomainError as exc:
        conn.rollback()
        flash(str(exc), "error")
        return redirect(url_for("main.index"))

    if outcome.mutex_busy:
        flash(domain.post_cleanup_summary(outcome), "warn")
        return redirect(url_for("main.index"))

    flash(
        domain.post_cleanup_summary(outcome),
        "success" if outcome.moved_out else "warn",
    )
    return redirect(url_for("main.index", run=outcome.run_id))


@bp.route("/builds/<int:build_id>/recover", methods=["POST"])
@login_required
def recover(build_id: int):
    """整组恢复已移出的构建（同一组只能恢复一次，窗口内有效）。"""
    conn = get_conn()
    next_url = request.form.get("next") or ""
    # 只允许站内相对路径。
    if not next_url.startswith("/") or next_url.startswith("//"):
        next_url = url_for("main.build_detail", build_id=build_id)
    try:
        result = domain.recover_build(conn, build_id, g.user["username"])
    except DomainError as exc:
        conn.rollback()
        flash(str(exc), "error")
    else:
        category = {
            "recovered": "success",
            "recovered_before": "warn",
            "expired": "error",
            "purged": "error",
            "busy": "warn",
        }.get(result["status"], "warn")
        flash(result["message"], category)
    return redirect(next_url)


@bp.route("/cleanup/runs/<int:run_id>")
@login_required
def run_detail(run_id: int):
    conn = get_conn()
    run = domain.fetch_run(conn, run_id)
    if run is None:
        abort(404)
    run["items"] = domain.fetch_run_items(conn, [run_id]).get(run_id, [])
    return render_template("run_detail.html", run=run)


@bp.route("/healthz")
def healthz():
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute("SELECT 1")
        cur.fetchone()
    conn.commit()
    return {"status": "ok"}


@bp.app_errorhandler(403)
def forbidden(_error):
    return render_template("error.html", code=403, message="只有管理员可以执行该操作。"), 403


@bp.app_errorhandler(404)
def not_found(_error):
    return render_template(
        "error.html", code=404, message="页面或构建不存在，可能已被清理。"
    ), 404
