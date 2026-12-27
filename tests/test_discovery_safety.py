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
