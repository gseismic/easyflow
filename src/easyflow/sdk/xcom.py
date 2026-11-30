from __future__ import annotations

import json

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any


RETURN_VALUE_KEY = "return_value"


@dataclass(frozen=True)
class XComArg:
    operator: Any
    key: str = RETURN_VALUE_KEY

    def __getitem__(self, key: str) -> "XComArg":
        if not isinstance(key, str):
            raise TypeError("XComArg key must be a string")
        return XComArg(self.operator, key)

    def set_upstream(self, other: Any) -> None:
        self.operator.set_upstream(other)

    def set_downstream(self, other: Any) -> None:
        self.operator.set_downstream(other)

    def __rshift__(self, other: Any) -> Any:
        self.operator.__rshift__(other)
        return other

    def __lshift__(self, other: Any) -> Any:
        self.operator.__lshift__(other)
        return other

    def __rrshift__(self, other: Any) -> "XComArg":
        self.operator.__rrshift__(other)
        return self

    def __rlshift__(self, other: Any) -> "XComArg":
        self.operator.__rlshift__(other)
        return self


def iter_xcom_args(value: Any) -> Iterator[XComArg]:
    if isinstance(value, XComArg):
        yield value
    elif isinstance(value, Mapping):
        for item in value.values():
            yield from iter_xcom_args(item)
    elif isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            yield from iter_xcom_args(item)


def encode_xcom(value: Any) -> bytes:
    from easyflow.sdk.exceptions import XComSerializationError

    try:
        encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        # 编码器已检查循环引用；再检查它会静默转换的字典键。
        pending = [value]
        while pending:
            item = pending.pop()
            if isinstance(item, dict):
                if any(not isinstance(key, str) for key in item):
                    raise TypeError("XCom 字典的键必须是字符串。")
                pending.extend(item.values())
            elif isinstance(item, (tuple, list)):
                pending.extend(item)
        return encoded.encode("utf-8")
    except (ValueError, TypeError, RecursionError) as exc:
        raise XComSerializationError(f"XCom value is not JSON serializable: {exc}") from exc
