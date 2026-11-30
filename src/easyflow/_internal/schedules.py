from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, tzinfo
from itertools import islice
from typing import Any

from easyflow._internal.cron import (
    cron_next_after,
    cron_next_at_or_after,
    cron_previous_at_or_before,
    is_cron_schedule,
    validate_cron,
)
from easyflow._time import timestamp_us, utc_datetime

_PRESETS = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
    "@yearly": "0 0 1 1 *",
}
MAX_CATCHUP_PER_SCAN = 1000


@dataclass(frozen=True, init=False)
class DataInterval:
    logical_timestamp: int
    start_timestamp: int
    end_timestamp: int

    def __init__(
        self,
        logical_date: int | datetime,
        data_interval_start: int | datetime,
        data_interval_end: int | datetime,
    ) -> None:
        object.__setattr__(self, "logical_timestamp", timestamp_us(logical_date))
        object.__setattr__(self, "start_timestamp", timestamp_us(data_interval_start))
        object.__setattr__(self, "end_timestamp", timestamp_us(data_interval_end))

    @property
    def logical_date(self) -> datetime:
        return utc_datetime(self.logical_timestamp)

    @property
    def data_interval_start(self) -> datetime:
        return utc_datetime(self.start_timestamp)

    @property
    def data_interval_end(self) -> datetime:
        return utc_datetime(self.end_timestamp)


def _utc(value: datetime) -> datetime:
    return value.astimezone(UTC)


def _expression(schedule: str) -> str:
    return _PRESETS.get(schedule, schedule)


def validate_schedule(schedule: str | timedelta | None) -> None:
    if schedule is None:
        return
    if isinstance(schedule, timedelta):
        if schedule <= timedelta(0):
            raise ValueError("timedelta schedule 必须大于 0。")
        return
    if schedule == "@once" or schedule in _PRESETS:
        return
    if is_cron_schedule(schedule):
        validate_cron(schedule)
        return
    raise ValueError(f"暂不支持 schedule {schedule!r}。")


def scheduler_intervals(
    dag: Any,
    now: datetime,
    *,
    last_automated_date: datetime | None = None,
    max_intervals: int = MAX_CATCHUP_PER_SCAN,
) -> list[DataInterval]:
    return list(
        iter_scheduler_intervals(
            dag,
            now,
            last_automated_date=last_automated_date,
            max_intervals=max_intervals,
        )
    )


def iter_scheduler_intervals(
    dag: Any,
    now: datetime,
    *,
    last_automated_date: datetime | None = None,
    max_intervals: int = MAX_CATCHUP_PER_SCAN,
) -> Iterator[DataInterval]:
    now = utc_datetime(now)
    if max_intervals < 1:
        raise ValueError("max_intervals 必须大于 0。")
    schedule = dag.schedule
    if schedule is None:
        return
    last = (
        utc_datetime(last_automated_date) if last_automated_date is not None else None
    )
    if schedule == "@once":
        if last is not None:
            return
        logical_date = dag.start_date or now
        if _utc(logical_date) > _utc(now) or (
            dag.end_date and _utc(logical_date) > _utc(dag.end_date)
        ):
            return
        yield DataInterval(logical_date, logical_date, logical_date)
        return

    if last is not None:
        first = next_logical_date(schedule, last)
        if dag.start_date is not None:
            start = dag.start_date.astimezone(now.tzinfo)
            if _utc(first) < _utc(start):
                first = (
                    start
                    if isinstance(schedule, timedelta)
                    else cron_next_at_or_after(_expression(schedule), start)
                )
    elif dag.start_date is not None:
        first = (
            dag.start_date.astimezone(now.tzinfo)
            if isinstance(schedule, timedelta)
            else cron_next_at_or_after(
                _expression(schedule), dag.start_date.astimezone(now.tzinfo)
            )
        )
    elif isinstance(schedule, timedelta):
        first = now
    else:
        previous = cron_previous_at_or_before(_expression(schedule), now)
        following = cron_next_after(_expression(schedule), previous)
        tolerance = max((_utc(following) - _utc(previous)) / 10, timedelta(minutes=5))
        first = previous if _utc(now) - _utc(previous) <= tolerance else following

    if not dag.catchup:
        latest = (
            now
            if isinstance(schedule, timedelta)
            else cron_previous_at_or_before(_expression(schedule), now)
        )
        if _utc(first) > _utc(latest):
            return
        first = latest

    for _ in range(max_intervals):
        if first > now:
            return
        if dag.end_date is not None and _utc(first) > _utc(dag.end_date):
            break
        yield interval_for_logical_date(schedule, first)
        if not dag.catchup:
            break
        first = next_logical_date(schedule, first)


def backfill_intervals(
    schedule: str | timedelta | None,
    start_date: date | datetime,
    end_date: date | datetime,
    tz: tzinfo = UTC,
    *,
    anchor: datetime | None = None,
    max_intervals: int | None = None,
    start_bound: datetime | None = None,
    end_bound: datetime | None = None,
) -> list[DataInterval]:
    if max_intervals is not None and max_intervals < 1:
        raise ValueError("max_intervals 必须大于 0。")
    ranges = backfill_logical_date_ranges(
        schedule,
        start_date,
        end_date,
        anchor=anchor,
        start_bound=start_bound,
        end_bound=end_bound,
    )
    intervals = (
        interval
        for first, last in ranges
        for interval in iter_backfill_intervals(schedule, first, last)
    )
    if max_intervals is None:
        return list(intervals)
    preview = list(islice(intervals, max_intervals + 1))
    if len(preview) > max_intervals:
        raise ValueError(
            f"回补预览最多支持 {max_intervals} 个区间；请缩小范围或使用带时区的精确时间分段预览。"
        )
    return preview


def backfill_logical_date_ranges(
    schedule: str | timedelta | None,
    start_date: date | datetime,
    end_date: date | datetime,
    *,
    anchor: datetime | None = None,
    start_bound: datetime | None = None,
    end_bound: datetime | None = None,
) -> list[tuple[datetime, datetime]]:
    """以 UTC 日历边界裁剪包含两端的回补范围。"""
    if schedule is None:
        raise ValueError("无 schedule 的 DAG 不支持 backfill。")
    start = (
        datetime.combine(start_date, time.min, UTC)
        if type(start_date) is date
        else utc_datetime(start_date)
    )
    end = (
        datetime.combine(end_date, time.max, UTC)
        if type(end_date) is date
        else utc_datetime(end_date)
    )
    if end < start:
        raise ValueError("end-date 必须大于等于 start-date。")
    anchor = utc_datetime(anchor) if anchor is not None else start
    if start_bound is not None:
        start = max(start, utc_datetime(start_bound))
    if end_bound is not None:
        end = min(end, utc_datetime(end_bound))
    if start > end:
        return []
    bounds = _logical_date_bounds(schedule, start, end, anchor)
    return [bounds] if bounds is not None else []


def _logical_date_bounds(
    schedule: str | timedelta, start: datetime, end: datetime, anchor: datetime
) -> tuple[datetime, datetime] | None:
    start_utc, end_utc = _utc(start), _utc(end)
    if schedule == "@once":
        logical = anchor.astimezone(start.tzinfo)
        return (logical, logical) if start_utc <= _utc(anchor) <= end_utc else None
    first = _ceil_logical_date(schedule, start, anchor=anchor)
    if _utc(first) > end_utc:
        return None
    if isinstance(schedule, timedelta):
        steps = (end_utc - _utc(first)) // schedule
        last = (_utc(first) + steps * schedule).astimezone(start.tzinfo)
    else:
        last = cron_previous_at_or_before(_expression(schedule), end)
    return first, last


def iter_backfill_intervals(
    schedule: str | timedelta, first: datetime, last: datetime
) -> Iterator[DataInterval]:
    current = first
    end = _utc(last)
    while _utc(current) <= end:
        yield interval_for_logical_date(schedule, current)
        if _utc(current) == end:
            break
        next_value = next_logical_date(schedule, current)
        if _utc(next_value) <= _utc(current):
            raise ValueError("schedule 产生了非递增区间。")
        current = next_value


def parse_backfill_boundary(value: str | int) -> date | datetime:
    if isinstance(value, str) and len(value) == 10 and value[4:5] == "-":
        return date.fromisoformat(value)
    return utc_datetime(value)


def interval_for_logical_date(
    schedule: str | timedelta, logical_date: datetime
) -> DataInterval:
    return DataInterval(logical_date, logical_date, logical_date)


def next_logical_date(schedule: str | timedelta, logical_date: datetime) -> datetime:
    if isinstance(schedule, timedelta):
        return utc_datetime(logical_date) + schedule
    if schedule == "@once":
        return utc_datetime(logical_date)
    return cron_next_after(_expression(schedule), logical_date)


def _ceil_logical_date(
    schedule: str | timedelta, value: datetime, *, anchor: datetime
) -> datetime:
    if isinstance(schedule, timedelta):
        delta = _utc(value) - _utc(anchor)
        count = -(-delta // schedule)
        return (_utc(anchor) + count * schedule).astimezone(value.tzinfo)
    if schedule == "@once":
        return value
    return cron_next_at_or_after(_expression(schedule), value)


def align_logical_date(schedule: str | timedelta, value: datetime) -> datetime:
    if isinstance(schedule, timedelta) or schedule == "@once":
        return value
    if is_cron_schedule(schedule):
        return cron_next_at_or_after(schedule, value)
    return cron_previous_at_or_before(_expression(schedule), value)


def add_months(value: datetime, months: int) -> datetime:
    month_index = value.month - 1 + months
    return value.replace(
        year=value.year + month_index // 12, month=month_index % 12 + 1, day=1
    )
