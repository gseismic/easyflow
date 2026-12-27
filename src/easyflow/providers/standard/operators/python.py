from __future__ import annotations

import inspect
from collections.abc import Callable, Sequence
from typing import Any

from easyflow.sdk.operators.base import BaseOperator


class PythonOperator(BaseOperator):
    template_fields = ("op_args", "op_kwargs")

    def __init__(
        self,
        *,
        python_callable: Callable[..., Any],
        op_args: Sequence[Any] | None = None,
        op_kwargs: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        if any(
            inspect.iscoroutinefunction(callback) or inspect.isasyncgenfunction(callback)
            for callback in (python_callable, type(python_callable).__call__)
        ):
            raise TypeError("PythonOperator 仅支持同步可调用对象。")
        if any(
            inspect.isgeneratorfunction(callback)
            for callback in (python_callable, type(python_callable).__call__)
        ):
            raise TypeError("PythonOperator 不支持生成器函数。")
        super().__init__(**kwargs)
        self.python_callable = python_callable
        self.op_args = list(op_args or [])
        self.op_kwargs = dict(op_kwargs or {})
        self.set_xcom_dependencies()

    def execute(self, context: dict[str, Any]) -> Any:
        from easyflow.sdk.context import call_with_context

        result = call_with_context(
            self.python_callable, self.op_args, self.op_kwargs, context
        )
        if inspect.isgenerator(result):
            result.close()
            raise TypeError("PythonOperator 的可调用对象不能返回生成器。")
        if inspect.isawaitable(result) or inspect.isasyncgen(result):
            if inspect.iscoroutine(result):
                result.close()
            raise TypeError("PythonOperator 的可调用对象不能返回异步结果。")
        return result
