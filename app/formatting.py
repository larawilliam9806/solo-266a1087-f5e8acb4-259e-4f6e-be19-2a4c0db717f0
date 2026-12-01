"""纯格式化辅助：不依赖 Flask，便于用标准库单元测试。"""
from __future__ import annotations

from datetime import datetime, timezone


def human_size(num: int | None) -> str:
    if not num:
        return "0 B"
    size = float(num)
    for unit in ("B", "KiB", "MiB"):
        if size < 1024:
            return f"{size:.0f} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GiB"


def remaining(expires_at, now: datetime | None = None) -> str:
    if expires_at is None:
        return "—"
    now = now or datetime.now(timezone.utc)
    seconds = int((expires_at - now).total_seconds())
    if seconds <= 0:
        return "已到期"
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    if days:
        return f"{days} 天 {hours} 小时"
    return f"{hours} 小时 {rem // 60} 分"


STATUS_LABELS = {
    "succeeded": "成功",
    "failed": "失败",
    "running": "运行中",
    "aborted": "中止",
}


def status_label(value: str) -> str:
    return STATUS_LABELS.get(value, value)


def fmt_dt(value, tz=timezone.utc) -> str:
    if value is None:
        return "—"
    try:
        local = value.astimezone(tz)
    except Exception:
        return str(value)
    return local.strftime("%Y-%m-%d %H:%M")
