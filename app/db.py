"""数据库连接、Schema 初始化与清理批次互斥锁。"""
from __future__ import annotations

import os
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import psycopg
from flask import current_app, g
from psycopg import Connection

SCHEMA_PATH = Path(__file__).with_name("schema.sql")

# 清理批次互斥：同一时刻只允许一个批次在跑，避免批次上限被并发批次放大。
CLEANUP_MUTEX_LOCK = 0x5A_F2
SCHEMA_INIT_LOCK = 0x5A_F3


def get_conn() -> Connection:
    """每个 Flask 请求复用一条连接，请求结束由 teardown 关闭。"""
    if "db" not in g:
        g.db = psycopg.connect(current_app.config["DATABASE_URL"], autocommit=False)
    return g.db


def close_conn(exc: BaseException | None = None) -> None:
    conn: Connection | None = g.pop("db", None)
    if conn is None:
        return
    try:
        if not conn.closed:
            if exc is not None:
                conn.rollback()
            conn.close()
    except Exception:  # 关闭阶段的错误不应覆盖原始异常
        pass


def wait_for_db(database_url: str, timeout_s: float = 40.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(database_url, connect_timeout=3):
                return
        except psycopg.OperationalError as exc:  # 数据库容器尚未就绪
            last_error = exc
            time.sleep(0.75)
    raise RuntimeError(f"数据库在 {timeout_s:.0f}s 内不可用: {last_error}")


def init_schema(conn: Connection) -> None:
    """幂等建表。调用方应持有 seed_bootstrap_lock，多 worker 启动时才不会互相打架。

    逐条执行：schema 中没有函数体/美元引号，按分号切分安全，也兼容不支持一次
    执行多语句的驱动配置。
    """
    statements = [s.strip() for s in SCHEMA_PATH.read_text(encoding="utf-8").split(";")]
    with conn.cursor() as cur:
        for statement in statements:
            if statement:
                cur.execute(statement)
    conn.commit()


def database_url_from_env() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://cleanup:cleanup_pw@localhost:5432/cleanup",
    )


@contextmanager
def seed_bootstrap_lock(conn: Connection) -> Iterator[None]:
    """启动期串行锁：建表 / 建账号 / 灌演示数据在多 worker 下只做一遍。

    advisory lock 需要一张已存在的表？不需要——它是会话级的，先加锁再建表。
    """
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (SCHEMA_INIT_LOCK,))
    conn.commit()
    try:
        yield
    finally:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s)", (SCHEMA_INIT_LOCK,))
        conn.commit()


def _acquire_mutex(conn: Connection) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (CLEANUP_MUTEX_LOCK,))
        got = bool(cur.fetchone()[0])
    conn.commit()
    return got


@contextmanager
def try_cleanup_mutex(conn: Connection) -> Iterator[bool]:
    """会话级 advisory lock：拿不到立即返回 False，由调用方提示稍后再试。"""
    try:
        got = _acquire_mutex(conn)
    except Exception:
        conn.rollback()
        got = False
    try:
        yield got
    finally:
        if got:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (CLEANUP_MUTEX_LOCK,))
            conn.commit()
