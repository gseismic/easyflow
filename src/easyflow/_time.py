"""服务时间戳以 Unix 微秒表示，SDK 日历对象统一投影至 UTC。"""

import time
from datetime import UTC, datetime, timedelta

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)


def now_us() -> int:
    return time.time_ns() // 1000


def timestamp_us(value: datetime | str | int) -> int:
    if isinstance(value, str):
        if value.removeprefix("-").isascii() and value.removeprefix("-").isdigit():
            value = int(value)
        else:
            value = datetime.fromisoformat(value)
    if type(value) is int:
        if not -62135596800000000 <= value <= 253402300799999999:
            raise ValueError("时间戳超出支持的日期范围。")
        return value
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("时间须为 Unix 微秒时间戳或带时区 datetime。")
    try:
        return (value.astimezone(UTC) - _EPOCH) // _MICROSECOND
    except OverflowError as exc:
        raise ValueError("时间戳超出支持的日期范围。") from exc


def utc_datetime(value: datetime | str | int) -> datetime:
    return _EPOCH + timedelta(microseconds=timestamp_us(value))
