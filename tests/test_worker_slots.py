import multiprocessing
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Barrier, Event

import pytest

from easyflow._internal.dag_parser import DagSourceChanged, load_dag_from_file
from easyflow._internal.persistent_runner import PersistentDagRunner
from easyflow._internal.state_store import SQLiteStateStore, TaskCapacityFull
from easyflow.operators import EmptyOperator
from easyflow.sdk import DAG


def create_runs(tmp_path):
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    store.configure_parallelism(1)
    for name in ("one", "two", "three"):
        with DAG(name) as dag:
            EmptyOperator(task_id="work")
        runner.create_manual_run(dag, file_path=None, run_id="run", logical_date=datetime.now(UTC))
        store.queue_task(name, "run", "work")
    return store, runner


def test_atomic_reservation_counts_each_process_once_until_reaped(tmp_path):
    store, _ = create_runs(tmp_path)
    barrier = Barrier(2)

    def compete(name):
        barrier.wait(timeout=5)
        return SQLiteStateStore(store.database_url).reserve_worker_slot(name, "run", "work", name)

    with ThreadPoolExecutor(2) as pool:
        won = list(pool.map(compete, ["one", "two"]))
    assert sum(won) == 1
    winner = "one" if won[0] else "two"
    with pytest.raises(TaskCapacityFull):
        store.start_task_try("three", "run", "work")
    with pytest.raises(TaskCapacityFull):
        store.start_task_try(winner, "run", "work", worker_token="stale")
    assert store.start_task_try(winner, "run", "work", worker_token=winner) == 1
    store.configure_parallelism(2, override=True)
    assert store.reserve_worker_slot("three", "run", "work", "other")
    store.configure_parallelism(1, override=True)
    with pytest.raises(TaskCapacityFull):
        store.start_task_try("three", "run", "work", worker_token="other")
    store.release_worker_slot("other")
    store.commit_task_terminal(
        dag_id=winner, run_id="run", task_id="work", try_number=1, xcom_values={}
    )
    assert not store.reserve_worker_slot("three", "run", "work", "new")
    store.release_worker_slot(winner)
    assert store.reserve_worker_slot("three", "run", "work", "new")
    with sqlite3.connect(store.path) as db:
        db.execute("UPDATE worker_slot SET expires_at=0")
    assert store.reserve_worker_slot("three", "run", "work", "replacement")
    store.release_worker_slot("new")
    assert store.start_task_try("three", "run", "work", worker_token="replacement") == 1


@pytest.mark.parametrize(("executor", "change"), [
    ("local", "edit"), ("sequential", "edit"), ("local", "rename"), ("local", "delete"),
])
def test_wait_for_capacity_precedes_worker_and_source_check(tmp_path, monkeypatch, executor, change):
    store, runner = create_runs(tmp_path)
    store.start_task_try("one", "run", "work")
    path = tmp_path / "demo.py"
    marker = tmp_path / "executed"
    source = (
        "from pathlib import Path\nfrom easyflow.sdk import DAG, task\n"
        "with DAG('demo') as dag:\n    @task\n    def work():\n"
        f"        Path({str(marker)!r}).write_text('old')\n    work()\n"
    )
    path.write_text(source)
    dag = load_dag_from_file(path, "demo")
    run = runner.create_manual_run(dag, file_path=path, logical_date=datetime.now(UTC))
    waited = Event()
    starts = []
    process = multiprocessing.get_context("spawn").Process
    launch = process.start

    def start(worker):
        starts.append(worker)
        return launch(worker)

    monkeypatch.setattr(process, "start", start)
    method = "reserve_worker_slot" if executor == "local" else "start_task_try"
    original = getattr(store, method)

    def observe(*args, **kwargs):
        try:
            return original(*args, **kwargs)
        finally:
            waited.set()

    monkeypatch.setattr(store, method, observe)
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(runner.run_existing, dag, file_path=path, run_id=run, executor=executor)
        try:
            assert waited.wait(5)
            assert store.get_task_state("demo", run, "work") == "queued"
            assert not starts
            if change == "delete":
                path.unlink()
            elif change == "rename":
                path.write_text(source.replace("'demo'", "'renamed'"))
            else:
                path.write_text(source.replace("'old'", "'new'"))
        finally:
            store.commit_task_terminal(
                dag_id="one", run_id="run", task_id="work", try_number=1, xcom_values={}
            )
        assert future.result(timeout=10).state == "failed"
    assert not marker.exists()
    assert store.task_try_number("demo", run, "work") == 0
    assert store.list_audit_actions().count(("dag_definition_changed", "demo", run)) == 1
    with sqlite3.connect(store.path) as db:
        assert not db.execute("SELECT * FROM worker_slot").fetchall()


def test_failed_worker_start_releases_reservation(tmp_path, monkeypatch):
    store, runner = create_runs(tmp_path)
    path = tmp_path / "demo.py"
    path.write_text(
        "from easyflow.sdk import DAG\nfrom easyflow.operators import EmptyOperator\n"
        "with DAG('demo') as dag:\n    EmptyOperator(task_id='work')"
    )
    dag = load_dag_from_file(path, "demo")
    run = runner.create_manual_run(dag, file_path=path, logical_date=datetime.now(UTC))

    def fail(_process):
        raise OSError("模拟进程创建失败")

    monkeypatch.setattr(multiprocessing.get_context("spawn").Process, "start", fail)
    assert runner.run_existing(dag, run_id=run, file_path=path, executor="local").state == "failed"
    assert store.start_task_try("one", "run", "work") == 1


@pytest.mark.parametrize("before_worker", [True, False])
def test_definition_restored_before_missing_audit(tmp_path, monkeypatch, before_worker):
    store = SQLiteStateStore(str(tmp_path / "db"))
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    path = tmp_path / "demo.py"
    config = tmp_path / "settings.py"
    config.write_text("enabled = 1")
    path.write_text(
        "from settings import enabled\nfrom easyflow.sdk import DAG\n"
        "from easyflow.operators import EmptyOperator\n"
        "if enabled:\n    with DAG('demo') as dag:\n        EmptyOperator(task_id='work')"
    )
    dag = load_dag_from_file(path, "demo")
    run = runner.create_manual_run(dag, file_path=path, logical_date=0)
    reserve = store.reserve_worker_slot
    fail = store.fail_dag_run_definition_changed

    def disable_after_reservation(*args, **kwargs):
        reserved = reserve(*args, **kwargs)
        config.write_text("enabled = 0")
        return reserved

    def restore_before_write(**kwargs):
        config.write_text("enabled = 1")
        return fail(**kwargs)

    with monkeypatch.context() as context:
        if before_worker:
            config.write_text("enabled = 0")
        else:
            context.setattr(store, "reserve_worker_slot", disable_after_reservation)
        context.setattr(store, "fail_dag_run_definition_changed", restore_before_write)
        result = runner.run_existing(dag, run_id=run, file_path=path, executor="local")
    assert result.state in {"queued", "running"}
    assert store.task_try_number("demo", run, "work") == 0
    assert not store.list_audit_actions()
    assert runner.run_existing(dag, run_id=run, file_path=path, executor="local").state == "success"


def test_inconclusive_removal_does_not_loop_or_fail_run(tmp_path):
    store = SQLiteStateStore(str(tmp_path / "db"))
    path = tmp_path / "demo.py"
    path.write_text("from easyflow.sdk import DAG\na = DAG('demo')")
    dag = load_dag_from_file(path, "demo")
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    run = runner.create_manual_run(dag, file_path=path, logical_date=0)
    path.write_text(
        "from easyflow.sdk import DAG\na = DAG('renamed')\n"
        "bad = DAG('bad', schedule='0 0 31 2 *')"
    )
    with pytest.raises(DagSourceChanged):
        runner.run_existing(dag, run_id=run, file_path=path)
    assert store.get_dag_run("demo", run).state == "queued"
    assert not store.list_audit_actions()
