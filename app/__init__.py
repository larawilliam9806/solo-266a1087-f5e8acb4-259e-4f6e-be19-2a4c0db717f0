"""内网构建日志清理操作台。

``create_app`` 延迟导入，使不依赖 Flask / psycopg 的纯逻辑模块可被标准库测试直接引用。
"""
from __future__ import annotations

__all__ = ["create_app"]


def create_app(config=None):
    from .web import create_app as _create

    return _create(config)
