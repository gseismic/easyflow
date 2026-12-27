from __future__ import annotations

import json
import sys
from datetime import UTC, datetime

import pytest

from easyflow._internal.persistent_runner import PersistentDagRunner
from easyflow._internal.state_store import SQLiteStateStore
from easyflow.cli import main
from easyflow.providers.standard.operators.bash import BashOperator
from easyflow.providers.standard.operators.empty import EmptyOperator
from easyflow.providers.standard.operators.python import PythonOperator
from easyflow.sdk import (
    DAG,
    ContextNotAvailableError,
    DagDefinitionError,
    DuplicateTaskIdError,
    TemplateRenderError,
    TriggerRule,
    XComSerializationError,
    dag,
    get_current_context,
    task,
)
from easyflow.sdk.states import TaskInstanceState


def test_python_operators_reject_async_callables_and_results(tmp_path):
    async def work():
        return "不能报告成功"

    class AsyncCallable:
        async def __call__(self):
            return "不能报告成功"

    with DAG("async_task") as dag:
        with pytest.raises(TypeError, match="仅支持同步"):
            PythonOperator(task_id="async_function", python_callable=work, do_xcom_push=False)
        with pytest.raises(TypeError, match="仅支持同步"):
            PythonOperator(task_id="async_object", python_callable=AsyncCallable())
        with pytest.raises(TypeError, match="仅支持同步"):
            task(work)()
        PythonOperator(task_id="work", python_callable=lambda: work(), do_xcom_push=False)

    logical_date = datetime(2026, 7, 6, tzinfo=UTC)
    assert dag.test(logical_date).task_states["work"] == TaskInstanceState.FAILED
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    run_id = runner.create_manual_run(dag, file_path=None, logical_date=logical_date)
    result = runner.run_existing(dag, run_id=run_id)
    assert result.task_states["work"] == TaskInstanceState.FAILED
    assert "不能返回异步结果" in runner._log_path(dag.dag_id, run_id, "work", 1).read_text()


def test_dag_factory_rejects_async_functions_and_return_values():
    async def build():
        EmptyOperator(task_id="work")

    with pytest.raises(DagDefinitionError, match="仅支持同步工厂"):
        dag(build)
    with pytest.raises(DagDefinitionError, match="不能返回异步结果"):
        dag(dag_id="wrapped")(lambda: build())()


def test_system_exit_is_retried_as_a_task_failure():
    calls = []
    with DAG("retry_exit") as workflow:
        @task(retries=1)
        def first():
            calls.append("first")
            if len(calls) == 1:
                sys.exit(0)
            return "完成"

        @task
        def second(value):
            calls.append("second")
            return value

        second(first())

    result = workflow.test()
    assert result.success and result.try_numbers["first"] == 2
    assert result.task_results["second"] == "完成"
    assert calls == ["first", "first", "second"]


def test_cli_dag_test_reports_exhausted_system_exit(tmp_path, capsys):
    path = tmp_path / "exit_zero.py"
    path.write_text(
        """from sys import exit
from easyflow.sdk import DAG, task
with DAG('exit_zero') as dag:
    @task(retries=1)
    def first():
        print('执行 first')
        exit(0)
    @task
    def second(value):
        print('执行 second')
    second(first())
""",
        encoding="utf-8",
    )
    assert main(["dags", "test", "exit_zero", "--file", str(path)]) == 1
    output = capsys.readouterr().out
    assert output.count("执行 first") == 2 and "执行 second" not in output
    assert output.splitlines()[-1].endswith(" failed")


def test_taskflow_resolves_xcom_and_auto_dependency() -> None:
    calls: list[str] = []
    with DAG("taskflow_demo") as workflow:

        @task
        def extract() -> dict[str, int]:
            calls.append("extract")
            return {"value": 41}

        @task
        def transform(data: dict[str, int]) -> int:
            calls.append("transform")
            return data["value"] + 1

        result = transform(extract())

    assert calls == []
    assert result.operator.upstream_task_ids == {"extract"}
    outcome = workflow.test(datetime(2026, 7, 6, tzinfo=UTC))
    assert outcome.success
    assert outcome.task_results["transform"] == 42
    assert calls == ["extract", "transform"]


def test_multiple_outputs_xcomarg_key_lookup() -> None:
    with DAG("multi_outputs") as workflow:

        @task(multiple_outputs=True)
        def extract() -> dict[str, int]:
            return {"rows": 10}

        @task
        def consume(rows: int) -> int:
            return rows + 1

        consume(extract()["rows"])

    outcome = workflow.test(datetime(2026, 7, 6, tzinfo=UTC))
    assert outcome.task_results["consume"] == 11


def test_dependency_operators_and_chain_lists() -> None:
    with DAG("deps") as workflow:
        a = EmptyOperator(task_id="a")
        b = EmptyOperator(task_id="b")
        c = EmptyOperator(task_id="c")
        d = EmptyOperator(task_id="d")
        a >> [b, c] >> d

    assert b.upstream_task_ids == {"a"}
    assert c.upstream_task_ids == {"a"}
    assert d.upstream_task_ids == {"b", "c"}
    assert workflow.test(datetime(2026, 7, 6, tzinfo=UTC)).success


def test_duplicate_explicit_task_id_fails() -> None:
    with pytest.raises(DuplicateTaskIdError), DAG("dupe"):
        EmptyOperator(task_id="same")
        EmptyOperator(task_id="same")


def test_taskflow_repeated_call_gets_suffix() -> None:
    with DAG("suffix") as workflow:

        @task
        def work() -> int:
            return 1

        first = work()
        second = work()

    assert first.operator.task_id == "work"
    assert second.operator.task_id == "work__1"
    assert workflow.test(datetime(2026, 7, 6, tzinfo=UTC)).success


def test_template_context_and_get_current_context() -> None:
    seen: dict[str, str] = {}

    def record() -> str:
        context = get_current_context()
        seen["run_id"] = context["run_id"]
        return context["ds"]

    with DAG("template", params={"symbol": "AAPL"}) as workflow:
        bash = BashOperator(
            task_id="bash",
            bash_command="printf '{{ ds }} {{ params.symbol }}'",
        )
        py = PythonOperator(task_id="py", python_callable=record)
        bash >> py

    outcome = workflow.test(datetime(2026, 7, 6, tzinfo=UTC))
    assert outcome.task_results["bash"] == "2026-07-06 AAPL"
    assert outcome.task_results["py"] == "2026-07-06"
    assert seen["run_id"].startswith("test__")


def test_get_current_context_outside_task_fails() -> None:
    with pytest.raises(ContextNotAvailableError):
        get_current_context()


def test_template_missing_variable_fails_task() -> None:
    with DAG("bad_template") as workflow:
        BashOperator(task_id="bad", bash_command="{{ missing }}")

    outcome = workflow.test(datetime(2026, 7, 6, tzinfo=UTC))
    assert outcome.task_states["bad"] == TaskInstanceState.FAILED
    assert isinstance(outcome.task_results["bad"], TemplateRenderError)


def test_xcom_rejects_non_json_value() -> None:
    with DAG("bad_xcom") as workflow:

        @task
        def bad() -> object:
            return object()

        bad()

    outcome = workflow.test(datetime(2026, 7, 6, tzinfo=UTC))
    assert outcome.task_states["bad"] == TaskInstanceState.FAILED
    assert isinstance(outcome.task_results["bad"], XComSerializationError)


def test_retries_before_failure() -> None:
    calls = 0

    def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls < 2:
            raise RuntimeError("boom")
        return "ok"

    with DAG("retries") as workflow:
        PythonOperator(task_id="flaky", python_callable=flaky, retries=1)

    outcome = workflow.test(datetime(2026, 7, 6, tzinfo=UTC))
    assert outcome.success
    assert calls == 2
    assert outcome.try_numbers["flaky"] == 2


def test_trigger_rule_marks_upstream_failed() -> None:
    def fail() -> None:
        raise RuntimeError("boom")

    with DAG("trigger") as workflow:
        a = PythonOperator(task_id="a", python_callable=fail)
        b = EmptyOperator(task_id="b")
        c = EmptyOperator(
            task_id="c",
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )
        [a, b] >> c

    outcome = workflow.test(datetime(2026, 7, 6, tzinfo=UTC))
    assert outcome.task_states["a"] == TaskInstanceState.FAILED
    assert outcome.task_states["c"] == TaskInstanceState.UPSTREAM_FAILED


def test_dag_decorator_builds_dag() -> None:
    @dag(dag_id="decorated")
    def build() -> None:
        EmptyOperator(task_id="a")

    workflow = build()
    assert workflow.dag_id == "decorated"
    assert workflow.test(datetime(2026, 7, 6, tzinfo=UTC)).success


def test_quant_data_task_uses_data_interval_and_idempotent_partition(tmp_path) -> None:
    with DAG(
        "quant_partition",
        schedule="@daily",
        params={"data_root": str(tmp_path), "symbol": "AAPL"},
    ) as workflow:

        @task(retries=1)
        def fetch() -> dict[str, object]:
            context = get_current_context()
            partition = (
                tmp_path
                / f"symbol={context['params']['symbol']}"
                / f"date={context['ds']}"
            )
            partition.mkdir(parents=True, exist_ok=True)
            tmp_file = partition / "data.tmp"
            final_file = partition / "data.json"
            payload = {
                "symbol": context["params"]["symbol"],
                "start": context["data_interval_start"].isoformat(),
                "end": context["data_interval_end"].isoformat(),
                "rows": [{"close": 100.0}],
            }
            tmp_file.write_text(json.dumps(payload), encoding="utf-8")
            tmp_file.replace(final_file)
            return {"path": str(final_file), "row_count": 1}

        fetch()

    logical_date = datetime(2026, 7, 6, tzinfo=UTC)
    first = workflow.test(logical_date)
    second = workflow.test(logical_date)
    assert first.success and second.success
    output = tmp_path / "symbol=AAPL" / "date=2026-07-06" / "data.json"
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["start"] == "2026-07-06T00:00:00+00:00"
    assert payload["end"] == "2026-07-06T00:00:00+00:00"
    assert first.task_results["fetch"]["path"] == second.task_results["fetch"]["path"]


@pytest.mark.parametrize("value", [None, "", "  ", 1, 0, False, []])
def test_invalid_task_id_rejected_before_binding(value):
    with DAG("ids") as workflow:
        with pytest.raises(DagDefinitionError, match="task_id"):
            EmptyOperator(task_id=value)
        with pytest.raises(DagDefinitionError, match="task_id"):
            task(task_id=value)(lambda: 1)()
    assert not workflow.tasks


def test_generator_callables_and_return_values_are_not_success(tmp_path):
    from easyflow.sdk.dag import collect_registered_dags

    def generate():
        raise AssertionError("不支持的生成器不应迭代")
        yield 1

    class Factory:
        def __call__(self):
            yield 2

    with collect_registered_dags() as registered:
        for callback in (generate, Factory()):
            with pytest.raises(DagDefinitionError, match="生成器"):
                dag(callback)
        with pytest.raises(DagDefinitionError, match="生成器"):
            dag(dag_id="wrapped")(lambda: generate())()
        assert not registered

    with DAG("generator_result") as workflow:
        with pytest.raises(TypeError, match="生成器"):
            task(do_xcom_push=False)(generate)()
        with pytest.raises(TypeError, match="生成器"):
            PythonOperator(task_id="generator", python_callable=Factory())
        PythonOperator(task_id="work", python_callable=lambda: generate(), do_xcom_push=False)
    result = workflow.test()
    assert not result.success and "生成器" in str(result.task_results["work"])
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    run = runner.create_manual_run(workflow, file_path=None, logical_date=datetime.now(UTC))
    assert runner.run_existing(workflow, run_id=run).state == "failed"
    assert "生成器" in runner._log_path(workflow.dag_id, run, "work", 1).read_text()


def test_nested_params_and_conf_are_private_to_each_attempt():
    attempts = []
    conf = {"nested": {"list": [3]}}
    with DAG("params", params={"days": [], "source": ["dag"], "nested": [1]}) as workflow:
        @task(retries=1, params={"source": ["task"], "nested": [2]})
        def mutate(params, dag_run, task):
            assert params == {"days": [], "source": ["task"], "nested": {"list": [3]}}
            assert dag_run.conf["nested"]["list"] == [3]
            assert task.params["source"] == ["task"]
            params["days"].append(2)
            params["source"].append("changed")
            params["nested"]["list"].append(4)
            task.params["source"].clear()
            dag_run.conf["nested"]["list"].clear()
            attempts.append(1)
            if len(attempts) % 2:
                raise RuntimeError("重试")
            return params["days"]

        @task
        def verify(params, dag_run):
            assert params == {"days": [], "source": ["dag"], "nested": {"list": [3]}}
            assert dag_run.conf == {"nested": {"list": [3]}}

        mutate() >> verify()

    for _ in range(2):
        result = workflow.test(run_conf=conf)
        assert result.success and result.task_results["mutate"] == [2]
        assert result.try_numbers["mutate"] == 2
    assert conf == {"nested": {"list": [3]}}


def test_readonly_params_preserve_nested_isolation_and_aliases(tmp_path):
    from types import MappingProxyType

    items = []
    options = MappingProxyType({"n": 3, "items": items})
    attempts = []

    with DAG("readonly", params={"options": options, "alias": [options]}) as workflow:
        @task(retries=1, params={"nested": (options,)})
        def read(params, task, dag_run):
            current = params["options"]
            assert current is params["alias"][0]
            assert current["items"] == []
            with pytest.raises(TypeError):
                current["n"] = 4
            current["items"].append(1)
            assert task.params["nested"][0]["items"] == []
            task.params["nested"][0]["items"].append(2)
            if dag_run.conf:
                assert dag_run.conf["options"]["items"] == []
                dag_run.conf["options"]["items"].append(3)
            attempts.append(1)
            if len(attempts) == 1:
                raise RuntimeError("重试")
            return current["n"]

        read()

    result = workflow.test(run_conf={"options": options})
    assert result.success, result.task_results
    assert result.task_results["read"] == 3 and result.try_numbers["read"] == 2
    store = SQLiteStateStore(str(tmp_path / "db"))
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    run = runner.create_manual_run(workflow, file_path=None, logical_date=0)
    assert runner.run_existing(workflow, run_id=run).state == "success"
    assert items == []
