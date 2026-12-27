import logging
import sqlite3
import sys
from datetime import UTC, datetime

import pytest

from easyflow._internal import scheduler
from easyflow._internal.dag_parser import (
    DagSource,
    inspect_dags_from_file,
    load_dag_snapshot,
)
from easyflow._internal.persistent_runner import PersistentDagRunner
from easyflow._internal.state_store import SQLiteStateStore
from easyflow.cli import main
from easyflow.sdk import DAG, task


@pytest.mark.parametrize("limit", [None, 1])
def test_trigger_commits_parallelism_with_run(tmp_path, monkeypatch, limit):
    path = tmp_path / "demo.py"
    path.write_text("from easyflow.sdk import DAG\ndemo = DAG('demo')")
    store = SQLiteStateStore(str(tmp_path / "db"))
    store.configure_parallelism(2)
    create = SQLiteStateStore.create_dag_run
    observed = []

    def observe_commit(self, **kwargs):
        run_id = create(self, **kwargs)
        # 调度器一旦能看到排队记录，就必须在独立连接中读到新上限。
        with sqlite3.connect(self.path) as db:
            observed.append(db.execute(
                "SELECT state, value FROM dag_run, runtime_config "
                "WHERE run_id=? AND key='parallelism'", (run_id,),
            ).fetchone())
        return run_id

    monkeypatch.setattr(SQLiteStateStore, "create_dag_run", observe_commit)
    args = ["dags", "trigger", "demo", "--file", str(path), "--database-url", store.database_url]
    if limit is not None:
        args += ["--parallelism", str(limit)]
    assert main(args) == 0
    assert observed == [("queued", limit if limit is not None else 2)]


def test_trigger_rolls_back_run_on_config_write_error(tmp_path):
    path = tmp_path / "demo.py"
    path.write_text("from easyflow.sdk import DAG\ndemo = DAG('demo')")
    store = SQLiteStateStore(str(tmp_path / "db"))
    store.configure_parallelism(2)
    with sqlite3.connect(store.path) as db:
        db.execute("CREATE TRIGGER reject_update BEFORE UPDATE ON runtime_config "
                   "BEGIN SELECT RAISE(ABORT, 'config write failed'); END")
    with pytest.raises(sqlite3.IntegrityError, match="config write failed"):
        main(["dags", "trigger", "demo", "--file", str(path), "--parallelism", "1",
              "--database-url", store.database_url])
    assert store.count_dag_runs(dag_id="demo") == 0
    assert store.configure_parallelism(3) == 2


@pytest.mark.parametrize("command", [
    ["dags", "trigger", "demo", "--run-id", "fixed"],
    ["backfill", "create", "--dag-id", "demo", "--start-date", "2026-12-27",
     "--end-date", "2026-12-27", "--backfill-id", "fixed"],
])
def test_parallelism_overflow_can_retry_same_id(tmp_path, command, capsys):
    path = tmp_path / "demo.py"
    path.write_text("from easyflow.sdk import DAG\ndemo = DAG('demo', schedule='@daily')")
    store = SQLiteStateStore(str(tmp_path / "db"))
    store.configure_parallelism(2)
    args = [*command, "--file", str(path), "--database-url", store.database_url, "--parallelism"]
    assert main([*args, str(2**63)]) != 0
    assert "parallelism" in capsys.readouterr().err
    assert store.configure_parallelism(3) == 2
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM backfill").fetchone() == (0,)
    assert store.count_dag_runs(dag_id="demo") == 0
    assert main([*args, str(2**63 - 1)]) == 0
    assert store.configure_parallelism(3) == 2**63 - 1
    assert store.count_dag_runs(dag_id="demo") == 1


@pytest.mark.parametrize("dag_id", ["bad", "good"])
def test_unstorable_active_runs_limit_does_not_create_backfill(tmp_path, dag_id):
    path = tmp_path / "demo.py"
    path.write_text(
        "from easyflow.sdk import DAG\n"
        "bad = DAG('bad', schedule='@daily', max_active_runs=2**63)\n"
        "good = DAG('good', schedule='@daily')\n"
    )
    store = SQLiteStateStore(str(tmp_path / "db"))
    store.configure_parallelism(2)
    assert [s.dag_id for s in inspect_dags_from_file(path).sources] == ["good"]
    args = ["backfill", "create", "--dag-id", dag_id, "--start-date", "2026-12-27",
            "--end-date", "2026-12-27", "--file", str(path), "--parallelism", "8",
            "--database-url", store.database_url]
    if dag_id == "good":
        args.extend(["--max-active-runs", str(2**63)])
    assert main(args) != 0
    assert store.configure_parallelism(3) == 2
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM backfill").fetchone() == (0,)


@pytest.mark.parametrize("command", [
    ["dags", "trigger", "demo", "--logical-date", "oops"],
    ["dags", "trigger", "demo", "--run-id", "scheduled__reserved"],
    ["backfill", "create", "--dag-id", "demo", "--start-date", "2026-12-27", "--end-date", "2026-12-26"],
    ["backfill", "create", "--dag-id", "demo", "--start-date", "2026-12-27", "--end-date", "2026-12-27",
     "--max-active-runs", "0"],
    ["backfill", "create", "--dag-id", "demo", "--start-date", "2026-12-27", "--end-date", "2026-12-27",
     "--reprocessing-behavior", "invalid"],
])
def test_invalid_command_preserves_global_parallelism(tmp_path, command):
    path = tmp_path / "demo.py"
    path.write_text("from easyflow.sdk import DAG\ndemo = DAG('demo', schedule='@daily')")
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    store.configure_parallelism(1)
    assert main([*command, "--file", str(path), "--parallelism", "8",
                 "--database-url", store.database_url]) != 0
    assert store.configure_parallelism(9) == 1
    assert store.count_dag_runs(dag_id="demo") == 0


def test_bad_calendar_rejects_only_impossible_schedule(tmp_path):
    path = tmp_path / "demo.py"
    path.write_text(
        "from easyflow.sdk import DAG\n"
        "bad = DAG('bad', schedule='0 0 31 2 *')\n"
        "leap = DAG('leap', schedule='0 0 29 2 *')\n"
    )
    result = inspect_dags_from_file(path)
    assert [s.dag_id for s in result.sources] == ["leap"]
    assert [i.dag_id for i in result.issues] == ["bad"]
    assert "找不到运行时间" in result.issues[0].message


@pytest.mark.parametrize("once", [False, True])
def test_date_failure_still_dispatches_manual_runs(tmp_path, monkeypatch, once):
    path = tmp_path / "demo.py"
    path.write_text(
        "from easyflow.sdk import DAG\nfrom easyflow.operators import EmptyOperator\n"
        "with DAG('demo', schedule='@daily', max_active_runs=2) as dag:\n"
        "    EmptyOperator(task_id='work')"
    )
    dag = load_dag_snapshot(path, "demo")
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    run = runner.create_manual_run(dag, file_path=path, logical_date=datetime.now(UTC))

    def fail(*args, **kwargs):
        raise ValueError("模拟日历计算失败")

    monkeypatch.setattr(scheduler, "iter_scheduler_intervals", fail)
    if once:
        summaries, issues = scheduler.run_scheduler_once_for_sources(
            sources=[DagSource("demo", path, dag)], store=store, log_root=tmp_path / "logs"
        )
        assert [(s.run_id, s.state) for s in summaries] == [(run, "success")]
        assert [i.message for i in issues] == ["模拟日历计算失败"]
    else:
        with pytest.raises(RuntimeError, match="模拟日历计算失败"):
            scheduler.run_scheduler_loop(
                dag_id="demo", file_path=path, store=store, log_root=tmp_path / "logs",
                max_loops=2, interval_seconds=0,
            )
    assert store.get_dag_run("demo", run).state == "success"


def test_worker_captures_preconfigured_logging(tmp_path):
    path = tmp_path / "demo.py"
    path.write_text(
        "import logging\nfrom easyflow.sdk import DAG, task\n"
        "logging.basicConfig(level=logging.INFO, format='test:%(message)s')\n"
        "with DAG('demo') as dag:\n"
        "    @task\n    def work():\n        logging.info('business')\n"
        "        print('printed')\n    work()"
    )
    store = SQLiteStateStore(str(tmp_path / "state.db"))
    assert main(["dags", "trigger", "demo", "--file", str(path), "--run-id", "test",
                 "--log-root", str(tmp_path / "logs"), "--database-url", store.database_url]) == 0
    log = (tmp_path / "logs" / store.latest_task_log_path("demo", "test", "work")).read_text()
    assert log.count("test:business") == 1 and log.count("printed") == 1


def test_failed_task_restores_existing_logging_handler(tmp_path):
    logger = logging.getLogger("test.easyflow.existing")
    handler = logging.StreamHandler(sys.stderr)
    logger.addHandler(handler)
    try:
        with DAG("demo") as dag:
            @task
            def work():
                logger.warning("record")
                raise ValueError("failed")

            work()
        store = SQLiteStateStore(str(tmp_path / "db"))
        runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
        run = runner.create_manual_run(dag, file_path=None, logical_date=datetime.now(UTC))
        assert runner.run_existing(dag, run_id=run).state == "failed"
        assert handler.stream is sys.stderr
        assert "record" in runner._log_path("demo", run, "work", 1).read_text()
    finally:
        logger.removeHandler(handler)
