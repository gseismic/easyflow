from __future__ import annotations

from datetime import UTC, datetime
from functools import lru_cache

from croniter import CroniterError, croniter

from easyflow._time import utc_datetime


@lru_cache(maxsize=256)
def validate_cron(expression: str) -> None:
    if len(expression.split()) != 5:
        raise ValueError(
            f"cron schedule {expression!r} 必须是 5 字段表达式：minute hour day month weekday。"
        )
    if not croniter.is_valid(expression):
        raise ValueError(f"cron schedule {expression!r} 不是有效 cron 表达式。")
    # is_valid 只验证语法。固定日历起点，沿用实际调度的搜索范围和 day_or 规则。
    try:
        croniter(expression, datetime(2000, 1, 1), day_or=True).get_next(datetime)
    except (CroniterError, OverflowError) as exc:
        raise ValueError(f"cron schedule {expression!r} 找不到运行时间。") from exc


def cron_next_after(expression: str, value: datetime) -> datetime:
    return _search(expression, value, forward=True, inclusive=False)


def cron_next_at_or_after(expression: str, value: datetime) -> datetime:
    return _search(expression, value, forward=True, inclusive=True)


def cron_previous_before(expression: str, value: datetime) -> datetime:
    return _search(expression, value, forward=False, inclusive=False)


def cron_previous_at_or_before(expression: str, value: datetime) -> datetime:
    return _search(expression, value, forward=False, inclusive=True)


def is_cron_schedule(schedule: object) -> bool:
    return isinstance(schedule, str) and not schedule.startswith("@")


def _search(
    expression: str, value: datetime, *, forward: bool, inclusive: bool
) -> datetime:
    validate_cron(expression)
    instant = utc_datetime(value)
    minute = instant.replace(second=0, microsecond=0)
    if croniter.match(expression, minute, day_or=True) and (
        (minute == instant and inclusive) or (not forward and minute < instant)
    ):
        return minute
    try:
        iterator = croniter(expression, minute.replace(tzinfo=None), day_or=True)
        result = iterator.get_next(datetime) if forward else iterator.get_prev(datetime)
        return result.replace(tzinfo=UTC)
    except CroniterError as exc:
        raise ValueError(f"cron schedule {expression!r} 找不到运行时间。") from exc
