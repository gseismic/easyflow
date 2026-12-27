from contextlib import closing
from time import monotonic

from easyflow._internal.dag_parser import AsyncDagDiscovery, discover_dag_sources
from easyflow._internal.state_store import SQLiteStateStore
from easyflow.cli import main


def complete_scan(discovery):
    deadline = monotonic() + 5
    while monotonic() < deadline:
        result = discovery.scan(wait_seconds=0.2)
        if not result.pending:
            return result
    raise AssertionError("发现未完成")


def test_nested_package_becoming_namespace_invalidates_only_affected_snapshot(tmp_path):
    package = tmp_path / "pkg" / "utils"
    package.mkdir(parents=True)
    (package.parent / "__init__.py").touch()
    init = package / "__init__.py"
    init.touch()
    (tmp_path / "a.py").write_text("import pkg.utils\nfrom easyflow.sdk import DAG\na = DAG('a')")
    (tmp_path / "b.py").write_text("from easyflow.sdk import DAG\nb = DAG('b')")
    with closing(AsyncDagDiscovery(tmp_path)) as discovery:
        first = complete_scan(discovery)
        assert [s.dag_id for s in first.sources] == ["a", "b"]
        init.unlink()
        second = complete_scan(discovery)
        assert [s.dag_id for s in second.sources] == ["a", "b"]
        assert second.sources[0].dag is not first.sources[0].dag
        assert str(init) not in second.sources[0].dag._easyflow_dependency_hashes


def test_file_conflicts_are_carried_to_directory_and_never_dispatched(tmp_path):
    definition = "from easyflow.sdk import DAG\na = DAG('x', schedule='@once')\n"
    (tmp_path / "a.py").write_text(definition + "b = DAG('x')\n")
    (tmp_path / "b.py").write_text(definition + "b = DAG('healthy')\n")
    with closing(AsyncDagDiscovery(tmp_path)) as discovery:
        for result in (discover_dag_sources(tmp_path), complete_scan(discovery)):
            assert [s.dag_id for s in result.sources] == ["healthy"]
            assert {i.file_path.name for i in result.issues if i.duplicate} == {"a.py", "b.py"}
        assert not discovery.scan(dag_id="x").sources
    assert not discover_dag_sources(tmp_path, dag_id="x").sources
    store = SQLiteStateStore(str(tmp_path / "db"))
    assert main(["scheduler", "--once", "--dags-folder", str(tmp_path),
                 "--database-url", store.database_url]) == 0
    assert store.count_dag_runs(dag_id="x") == 0


def test_scheduler_once_reports_total_discovery_failure(tmp_path, capsys):
    args = ["scheduler", "--once", "--dags-folder", str(tmp_path),
            "--database-url", str(tmp_path / "db")]
    assert main(args) == 0
    (tmp_path / "bad.py").write_text("def oops(")
    assert main(args) == 1
    assert "DAG_PARSE_ISSUE" in capsys.readouterr().err


def test_removed_id_requires_clean_scan_and_stable_definition(tmp_path, monkeypatch):
    from datetime import UTC, datetime

    from easyflow._internal.dag_parser import load_dag_snapshot
    from easyflow._internal.persistent_runner import PersistentDagRunner

    path = tmp_path / "multi.py"
    original = "from easyflow.sdk import DAG\na = DAG('old')\nb = DAG('keep')\n"
    path.write_text(original)
    store = SQLiteStateStore(str(tmp_path / "db"))
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    run = runner.create_manual_run(
        load_dag_snapshot(path, "old"), file_path=path, logical_date=datetime.now(UTC)
    )
    args = ["scheduler", "--once", "--dags-folder", str(tmp_path), "--database-url", store.database_url]
    renamed = original.replace("'old'", "'renamed'")
    path.write_text(renamed)
    broken = tmp_path / "broken.py"
    broken.write_text("bad syntax")
    assert main(args) == 0
    assert store.get_dag_run("old", run).state == "queued"
    broken.unlink()
    fail = SQLiteStateStore.fail_dag_run_definition_changed

    def restore_before_write(self, **kwargs):
        path.write_text(renamed + "c = DAG('old')\n")
        return fail(self, **kwargs)

    with monkeypatch.context() as context:
        context.setattr(SQLiteStateStore, "fail_dag_run_definition_changed", restore_before_write)
        assert main(args) == 0
        assert store.get_dag_run("old", run).state == "queued"
    path.write_text(renamed)
    assert main(args) == 0
    assert store.get_dag_run("old", run).state == "failed"
    assert store.list_audit_actions().count(("dag_definition_changed", "old", run)) == 1


def test_upgrade_v4_adds_worker_slots_and_uses_active_run_index(tmp_path):
    import sqlite3

    store = SQLiteStateStore(str(tmp_path / "db"))
    store.init_db()
    with sqlite3.connect(store.path) as db:
        db.executescript("DROP TABLE worker_slot; DROP INDEX ix_dag_run_active; PRAGMA user_version=4;")
    assert "worker_slot" in store.list_tables()
    with sqlite3.connect(store.path) as db:
        plan = db.execute(
            "EXPLAIN QUERY PLAN SELECT r.dag_id, r.run_id, r.definition_hash, d.file_path "
            "FROM dag_run r JOIN dag_definition d ON r.dag_id=d.dag_id "
            "WHERE r.state IN ('queued','running') AND d.file_path IS NOT NULL"
        ).fetchall()
        assert any("ix_dag_run_active" in step[-1] for step in plan), plan


def test_filtered_directory_scan_reconciles_only_requested_id(tmp_path):
    from datetime import UTC, datetime

    from easyflow._internal.dag_parser import load_dag_snapshot
    from easyflow._internal.persistent_runner import PersistentDagRunner

    path = tmp_path / "multi.py"
    path.write_text("from easyflow.sdk import DAG\na = DAG('old')\nb = DAG('other')\n")
    store = SQLiteStateStore(str(tmp_path / "db"))
    store.configure_parallelism(1)
    runner = PersistentDagRunner(store, log_root=tmp_path / "logs")
    for name in ("old", "other"):
        runner.create_manual_run(
            load_dag_snapshot(path, name), file_path=path, run_id="run", logical_date=datetime.now(UTC)
        )
    path.write_text("# 两个定义均已移除\n")
    assert main([
        "scheduler", "--once", "--dags-folder", str(tmp_path), "--dag-id", "old",
        "--database-url", store.database_url, "--parallelism", "8",
    ]) == 1
    assert store.get_dag_run("old", "run").state == "failed"
    assert store.get_dag_run("other", "run").state == "queued"
    assert store.configure_parallelism(9) == 1


def test_invalid_calendar_still_reserves_declared_id(tmp_path):
    (tmp_path / "a.py").write_text(
        "from easyflow.sdk import DAG\n"
        "a = DAG('cross', schedule='0 0 31 2 *')\n"
        "b = DAG('same', schedule='0 0 31 2 *')\n"
        "c = DAG('same', schedule='@once')\n"
    )
    (tmp_path / "b.py").write_text(
        "from easyflow.sdk import DAG\n"
        "a = DAG('cross', schedule='@once')\n"
        "b = alias = DAG('healthy', schedule='@once')\n"
    )
    with closing(AsyncDagDiscovery(tmp_path)) as discovery:
        for result in (discover_dag_sources(tmp_path), complete_scan(discovery)):
            assert [s.dag_id for s in result.sources] == ["healthy"]
            assert sorted((i.dag_id, i.file_path.name) for i in result.issues if i.duplicate) == [
                ("cross", "a.py"), ("cross", "b.py"), ("same", "a.py"),
            ]
            assert {i.dag_id for i in result.issues if "找不到运行时间" in i.message} == {"same", "cross"}
        assert not discovery.scan(dag_id="cross").sources
    assert not discover_dag_sources(tmp_path, dag_id="cross").sources
    store = SQLiteStateStore(str(tmp_path / "db"))
    assert main(["scheduler", "--once", "--dags-folder", str(tmp_path),
                 "--database-url", store.database_url]) == 0
    assert store.count_dag_runs(dag_id="healthy") == 1
    assert store.count_dag_runs(dag_id="same") == store.count_dag_runs(dag_id="cross") == 0


def test_empty_snapshot_rechecks_dependencies_before_failing_run(tmp_path, monkeypatch):
    from easyflow._internal.dag_parser import load_dag_snapshot
    from easyflow._internal.persistent_runner import PersistentDagRunner

    config = tmp_path / "settings.py"
    config.write_text("enabled = 1")
    path = tmp_path / "dynamic.py"
    path.write_text(
        "from settings import enabled\nfrom easyflow.sdk import DAG\n"
        "if enabled:\n    a = DAG('dynamic')\n"
    )
    store = SQLiteStateStore(str(tmp_path / "db"))
    run = PersistentDagRunner(store).create_manual_run(
        load_dag_snapshot(path, "dynamic"), file_path=path, logical_date=0
    )
    config.write_text("enabled = 0")
    fail = SQLiteStateStore.fail_dag_run_definition_changed

    def restore_before_write(self, **kwargs):
        config.write_text("enabled = 1")
        return fail(self, **kwargs)

    args = ["scheduler", "--once", "--dags-folder", str(tmp_path), "--database-url", store.database_url]
    with closing(AsyncDagDiscovery(tmp_path, file_path=path)) as discovery:
        assert not complete_scan(discovery).sources
        with monkeypatch.context() as context:
            context.setattr(SQLiteStateStore, "fail_dag_run_definition_changed", restore_before_write)
            assert main(args) == 0
        assert store.get_dag_run("dynamic", run).state == "queued"
        assert not store.list_audit_actions()
        assert [s.dag_id for s in complete_scan(discovery).sources] == ["dynamic"]
    config.write_text("enabled = 0")
    assert main(args) == 0
    assert store.get_dag_run("dynamic", run).state == "failed"


def test_invalid_only_snapshot_detects_new_conflict_on_config_change(tmp_path):
    config = tmp_path / "settings.py"
    config.write_text("enabled = 0")
    (tmp_path / "dynamic.py").write_text(
        "from settings import enabled\nfrom easyflow.sdk import DAG\n"
        "bad = DAG('bad', schedule='0 0 31 2 *')\n"
        "if enabled:\n    a = DAG('shared')\n"
    )
    (tmp_path / "scheduled.py").write_text(
        "from easyflow.sdk import DAG\nb = DAG('shared', schedule='@once')"
    )
    with closing(AsyncDagDiscovery(tmp_path)) as discovery:
        assert [s.dag_id for s in complete_scan(discovery).sources] == ["shared"]
        config.write_text("enabled = 1")
        for result in (complete_scan(discovery), discover_dag_sources(tmp_path)):
            assert not result.sources
            assert {i.dag_id for i in result.issues if i.duplicate} == {"shared"}


def test_locked_runs_skip_reparse_and_unlocked_runs_share_it(tmp_path, monkeypatch):
    from unittest.mock import Mock

    from easyflow._internal import dag_parser
    from easyflow._internal.persistent_runner import PersistentDagRunner
    from easyflow._internal.scheduler import scheduler_session

    path = tmp_path / "demo.py"
    path.write_text("from easyflow.sdk import DAG\na = DAG('demo', max_active_runs=2)")
    dag = dag_parser.load_dag_snapshot(path, "demo")
    store = SQLiteStateStore(str(tmp_path / "db"))
    for name in ("a", "b"):
        PersistentDagRunner(store).create_manual_run(dag, file_path=path, run_id=name, logical_date=0)
    path.write_text("# 已移除")
    inspect = Mock(wraps=dag_parser.inspect_remaining_definitions)
    monkeypatch.setattr(dag_parser, "inspect_remaining_definitions", inspect)
    with scheduler_session(store=store, owner="test", lease_seconds=30) as heartbeat:
        with store.run_lock("demo", "a"), store.run_lock("demo", "b"):
            store.reconcile_removed_sources(tmp_path, set(), heartbeat.fence)
            inspect.assert_not_called()
        store.reconcile_removed_sources(tmp_path, set(), heartbeat.fence)
        inspect.assert_called_once_with(path)
    assert all(store.get_dag_run("demo", name).state == "failed" for name in ("a", "b"))
