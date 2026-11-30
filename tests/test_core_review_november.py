"""核心审查中需要跨模块复现的回归。"""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Barrier

import pytest

from easyflow._internal.dag_parser import DagSource, definition_matches, load_dag_snapshot, loaded_definition_hash
from easyflow._internal.persistent_runner import PersistentDagRunner
from easyflow._internal.schedules import DataInterval
from easyflow._internal.state_store import SQLiteStateStore
from easyflow.operators import EmptyOperator
from easyflow.sdk import DAG
from easyflow.sdk.exceptions import TaskBindingError, XComSerializationError
from easyflow.sdk.testing import InMemoryXComStore


def test_new_package_displaces_cached_module_before_clear(tmp_path):
    """旧文件仍存在时也须识别 Python 实际选择的新包。"""
    path = tmp_path / "flow.py"
    path.write_text("import settings\nfrom easyflow.sdk import DAG\nd=DAG('sample')\n")
    (tmp_path / "settings.py").write_text("value=1\n")
    source = DagSource("sample", path, load_dag_snapshot(path, "sample"))
    digest = loaded_definition_hash(source)
    package = tmp_path / "settings"
    package.mkdir()
    (package / "__init__.py").write_text("value=2\n")
    assert not definition_matches(source, digest)


def test_unbound_downstream_and_concurrent_contexts():
    """依赖校验拒绝遗漏节点，交错的 DAG 上下文各自拥有其任务。"""
    a, b = EmptyOperator(task_id="a"), EmptyOperator(task_id="b")
    a >> b
    with DAG("dangling") as graph:
        EmptyOperator(task_id="root") >> a
    with pytest.raises(TaskBindingError):
        graph.test()
    barrier = Barrier(2)
    def build(name):
        with DAG(name) as dag:
            barrier.wait(timeout=3)
            EmptyOperator(task_id=name)
            barrier.wait(timeout=3)
        return list(dag.task_dict)
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(build, ("first", "second"))) == [["first"], ["second"]]


def test_nested_xcom_key_collision_preserves_prior_value():
    """嵌套键冲突必须在原值被覆盖之前报告。"""
    store = InMemoryXComStore({})
    store.push("job", "key", "saved")
    with pytest.raises(XComSerializationError):
        store.push("job", "key", [{"1": "first", 1: "second"}])
    assert store.pull("job", "key") == "saved"


def test_historical_manual_id_does_not_block_scheduled_date(tmp_path):
    """旧记录保留 ID，调度器仍可实际创建该逻辑日期的运行。"""
    import sqlite3

    now = datetime(2026, 7, 1, tzinfo=UTC)
    dag = DAG("a", max_active_runs=2)
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    reserved = f"scheduled__{now.isoformat()}"
    with pytest.raises(ValueError, match="scheduled__"):
        runner.create_manual_run(dag, file_path=None, logical_date=now, run_id=reserved)
    runner.create_manual_run(dag, file_path=None, logical_date=now, run_id="legacy")
    with sqlite3.connect(store.path) as connection:
        connection.execute("UPDATE dag_run SET run_id=? WHERE run_id='legacy'", (reserved,))
    created = runner.create_scheduled_run(dag, file_path=None, interval=DataInterval(now, now, now))
    assert created != reserved
    assert store.get_dag_run("a", reserved).run_type == "manual"
    assert store.get_dag_run("a", created).run_type == "scheduled"


def test_directory_daemon_waits_for_duplicate_ids(tmp_path):
    """目录中慢文件稍后声明同名 DAG 时，首个快照仍不得创建运行。"""
    from easyflow.cli import main

    dags = tmp_path / "dags"
    dags.mkdir()
    source = "from easyflow.sdk import DAG\nd = DAG('shared', schedule='@once')\n"
    (dags / "a.py").write_text(source)
    (dags / "b.py").write_text("import time\ntime.sleep(0.4)\n" + source)
    database = str(tmp_path / "state.db")
    main(["scheduler", "--dags-folder", str(dags), "--database-url", database,
          "--max-loops", "8", "--interval-seconds", "0.1", "--log-root", str(tmp_path / "logs")])
    assert SQLiteStateStore(database).count_dag_runs(dag_id="shared") == 0
