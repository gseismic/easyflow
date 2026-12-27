from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import timedelta
from functools import cache
from importlib.machinery import PathFinder
from pathlib import Path
from types import FunctionType, MethodType, ModuleType
from typing import Any

from easyflow._internal.schedules import validate_schedule
from easyflow._internal.source_imports import LocalSourceFinder, local_source_imports
from easyflow._internal.state_store import (
    task_retry_settings,
    validate_concurrency_limit,
)
from easyflow._time import timestamp_us
from easyflow.sdk.dag import DAG, collect_registered_dags
from easyflow.sdk.operators.base import BaseOperator
from easyflow.sdk.testing import _resolve_retries

PARSER_TIMEOUT_SECONDS = 30
CLEAR_DEFINITION_MISMATCH = "当前 DAG 定义无法与该运行确认匹配，不能清理后重跑。"


class DagSourceChanged(ValueError):
    pass


class DagNotFound(ValueError):
    pass


@dataclass(frozen=True)
class DagSource:
    dag_id: str
    file_path: Path
    dag: DAG


@dataclass(frozen=True)
class DagParseIssue:
    file_path: Path
    dag_id: str | None
    message: str
    duplicate: bool = False


@dataclass(frozen=True)
class _SourceSnapshot:
    source_sha256: str
    dependency_hashes: dict[str, str]
    dependency_targets: dict[str, str]
    imports: dict[str, tuple[str, list[str]]]
    missing_imports: list[tuple[str, list[str]]]

    def attach(self, dag: DAG) -> None:
        dag._easyflow_source_snapshot = self
        dag._easyflow_source_sha256 = self.source_sha256
        dag._easyflow_dependency_hashes = self.dependency_hashes
        dag._easyflow_dependency_targets = self.dependency_targets


@dataclass(frozen=True)
class DagDiscoveryResult:
    sources: list[DagSource]
    issues: list[DagParseIssue]
    # 当前文件尚无解析快照；已有同签名快照的后台刷新不影响完整性。
    pending: bool = False
    # 单文件解析即使没有生成 DAG，也需要保留实际导入的源码和查找路径。
    file_snapshot: _SourceSnapshot | None = None


class AsyncDagDiscovery:
    """逐文件刷新快照，慢文件不会阻止其他文件完成发现。"""

    def __init__(
        self, dags_folder: str | Path, *, file_path: str | Path | None = None
    ) -> None:
        self.dags_folder = Path(dags_folder)
        self.file_path = Path(file_path).resolve() if file_path else None
        self.pool = ThreadPoolExecutor(
            max_workers=8, thread_name_prefix="easyflow-parse"
        )
        self.entries: dict[Path, tuple[tuple[int, int, int], float, DagDiscoveryResult]] = {}
        self.pending: dict[
            Path, tuple[tuple[int, int, int], Future[DagDiscoveryResult]]
        ] = {}

    def close(self) -> None:
        self.pool.shutdown(wait=False, cancel_futures=True)

    def scan(
        self, *, dag_id: str | None = None, wait_seconds: float = 0
    ) -> DagDiscoveryResult:
        files = (
            [self.file_path] if self.file_path else discover_dag_files(self.dags_folder)
        )
        if self.file_path is not None and not self.file_path.is_file():
            raise ValueError(f"DAG 文件不存在: {self.file_path}")
        signatures = {}
        for path in files:
            try:
                stat = path.stat()
            except OSError:
                continue
            signatures[path] = (stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size)
        for path in set(self.pending) - signatures.keys():
            self.pending.pop(path)[1].cancel()

        PathFinder.invalidate_caches()
        file_hash = cache(_file_hash)
        dependency_target = cache(_dependency_target)

        def current(result: DagDiscoveryResult) -> bool:
            if result.file_snapshot is not None:
                target = next((s.file_path for s in result.sources if s.dag_id == dag_id), None)
                return _source_is_current(result.file_snapshot, target, file_hash, dependency_target)
            return all(
                _source_is_current(
                    getattr(source.dag, "_easyflow_source_snapshot", None),
                    source.file_path if source.dag_id == dag_id else None,
                    file_hash,
                    dependency_target,
                )
                for source in result.sources
            )

        def discard_stale() -> None:
            for path, (signature, _, result) in list(self.entries.items()):
                if signatures.get(path) != signature or not current(result):
                    self.entries.pop(path)

        def harvest() -> None:
            for path, (signature, future) in list(self.pending.items()):
                if not future.done():
                    continue
                self.pending.pop(path)
                if signatures.get(path) != signature:
                    continue
                try:
                    result = future.result()
                except Exception as exc:  # noqa: BLE001 - 解析异常只影响当前文件。
                    result = DagDiscoveryResult(
                        [], [DagParseIssue(path, None, str(exc))]
                    )
                if current(result):
                    self.entries[path] = (signature, time.monotonic(), result)

        discard_stale()
        harvest()
        for path, signature in signatures.items():
            entry = self.entries.get(path)
            if path not in self.pending and (
                entry is None or time.monotonic() - entry[1] > 5
            ):
                self.pending[path] = (
                    signature,
                    self.pool.submit(inspect_dags_from_file, path),
                )
        missing = [
            future
            for path, (_, future) in self.pending.items()
            if path not in self.entries
        ]
        target_ready = (
            dag_id is not None
            and sum(
                source.dag_id == dag_id
                for _, _, result in self.entries.values()
                for source in result.sources
            )
            == 1
        )
        if wait_seconds and missing and not target_ready:
            wait(
                missing,
                timeout=wait_seconds,
                return_when=FIRST_COMPLETED,
            )
            file_hash.cache_clear()
            dependency_target.cache_clear()
            discard_stale()
            harvest()
        sources = [
            source
            for _, _, result in self.entries.values()
            for source in result.sources
            if dag_id is None or source.dag_id == dag_id
        ]
        issues = [
            issue for _, _, result in self.entries.values() for issue in result.issues
        ]
        sources, duplicate_issues = _remove_duplicate_dag_ids(sources, issues)
        issues.extend(duplicate_issues)
        return DagDiscoveryResult(
            sorted(
                sources, key=lambda source: (source.dag_id, source.file_path.as_posix())
            ),
            issues,
            any(path not in self.entries for path in signatures),
        )


def load_dag_from_file(file_path: str | Path, dag_id: str) -> DAG:
    with open_dag_from_file(file_path, dag_id) as dag:
        return dag


@contextmanager
def open_dag_from_file(file_path: str | Path, dag_id: str) -> Iterator[DAG]:
    path = Path(file_path).resolve()
    with _inspect_dag_file(path) as result:
        yield _select_dag(result, path, dag_id)


def load_dag_snapshot(file_path: str | Path, dag_id: str) -> DAG:
    path = Path(file_path).resolve()
    for _ in range(2):
        dag = _select_dag(inspect_dags_from_file(path), path, dag_id)
        if dag_source_is_current(dag, path):
            return dag
    raise DagSourceChanged("解析期间 DAG 源码或本地依赖持续变化，请重试。")


def inspect_remaining_definitions(path: Path) -> Callable[[str], bool]:
    """在写事务外复核缺失 ID，返回可在事务内快速复查的判断。"""
    try:
        before = path.stat()
    except FileNotFoundError:
        def still_missing(_dag_id: str) -> bool:
            try:
                path.stat()
            except FileNotFoundError:
                return True
            return False

        return still_missing
    if path.resolve() != path or path.suffix != ".py":
        raise DagSourceChanged("无法确认原 DAG 文件路径，请重新扫描。")
    result = inspect_dags_from_file(path)
    if result.issues or result.file_snapshot is None:
        raise DagSourceChanged("当前 DAG 无法稳定加载，请重新扫描。")
    remaining = {source.dag_id for source in result.sources}

    def confirmed_missing(dag_id: str) -> bool:
        current = path.stat()
        return (
            dag_id not in remaining
            and current.st_ino == before.st_ino
            and current.st_ctime_ns == before.st_ctime_ns
            and current.st_mtime_ns == before.st_mtime_ns
            and current.st_size == before.st_size
            and _snapshot_is_current(result.file_snapshot, path)
        )

    return confirmed_missing


def missing_source_check(file_path: str | Path) -> tuple[Path, Callable[[str], bool]]:
    path = Path(file_path).absolute()
    return path, inspect_remaining_definitions(path)


def refresh_dag_source(source: DagSource) -> DagSource:
    if dag_source_is_current(source.dag, source.file_path):
        return source
    return DagSource(
        source.dag_id,
        source.file_path,
        load_dag_snapshot(source.file_path, source.dag_id),
    )


def _select_dag(result: DagDiscoveryResult, path: Path, dag_id: str) -> DAG:
    candidates = result.sources
    for source in candidates:
        if source.dag_id == dag_id:
            return source.dag
    issue = next(
        (item for item in result.issues if item.dag_id in (None, dag_id)), None
    )
    if issue is not None:
        raise ValueError(f"文件 {path} DAG {dag_id!r} 解析失败：{issue.message}")
    available = ", ".join(source.dag_id for source in candidates) or "<none>"
    raise DagNotFound(f"文件 {path} 中找不到 DAG {dag_id!r}。可用 DAG: {available}")


def load_dags_from_file(file_path: str | Path) -> list[DagSource]:
    result = inspect_dags_from_file(file_path)
    if result.issues and not result.sources:
        first = result.issues[0]
        dag_part = f" DAG {first.dag_id!r}" if first.dag_id else ""
        raise ValueError(f"文件 {first.file_path}{dag_part} 解析失败：{first.message}")
    return result.sources


def inspect_dags_from_file(
    file_path: str | Path, *, timeout: float = PARSER_TIMEOUT_SECONDS
) -> DagDiscoveryResult:
    path = Path(file_path).resolve()
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(str(item or Path.cwd()) for item in sys.path)
    with tempfile.TemporaryDirectory(prefix="easyflow-parser-") as directory:
        output_path = Path(directory) / "snapshot.json"
        try:
            process = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "easyflow._internal.dag_parser",
                    str(path),
                    str(output_path),
                ],
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=False,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return DagDiscoveryResult(
                [], [DagParseIssue(path, None, f"DAG 解析超时（{timeout} 秒）。")]
            )
        if process.returncode != 0 or not output_path.exists():
            detail = process.stderr[-8000:].decode("utf-8", errors="replace").strip()[-2000:]
            message = f"DAG 解析进程退出，退出码 {process.returncode}。"
            return DagDiscoveryResult(
                [], [DagParseIssue(path, None, f"{message} {detail}".strip())]
            )
        try:
            payload = json.loads(output_path.read_text(encoding="utf-8"))
            metadata = payload["file_snapshot"]
            file_snapshot = _SourceSnapshot(**metadata) if metadata is not None else None
            sources = [
                DagSource(item["dag_id"], path, _restore_snapshot(item))
                for item in payload["dags"]
            ]
            issues = [
                DagParseIssue(path, item["dag_id"], item["message"], item["duplicate"])
                for item in payload["issues"]
            ]
        except (KeyError, TypeError, ValueError, OSError) as exc:
            return DagDiscoveryResult(
                [], [DagParseIssue(path, None, f"DAG 解析结果无效：{exc}")]
            )
    return DagDiscoveryResult(sources, issues, file_snapshot=file_snapshot)


@contextmanager
def _inspect_dag_file(path: Path) -> Iterator[DagDiscoveryResult]:
    with ExitStack() as scope:
        try:
            finder = scope.enter_context(local_source_imports(path))
            module = scope.enter_context(_load_module(path))
            sources, issues, file_snapshot = _sources_from_module(module, path, finder)
        except Exception as exc:  # noqa: BLE001 - 隔离用户 DAG 模块顶层代码的异常。
            file_snapshot = None
            sources, issues = [], [DagParseIssue(path, None, str(exc))]
        sources, duplicate_issues = _remove_duplicate_dag_ids(sources, issues)
        issues.extend(duplicate_issues)
        yield DagDiscoveryResult(sources, issues, file_snapshot=file_snapshot)


def discover_dag_files(dags_folder: str | Path) -> list[Path]:
    root = Path(dags_folder).resolve()
    if not root.exists():
        raise ValueError(f"DAG 目录不存在: {root}")
    if not root.is_dir():
        raise ValueError(f"DAG 路径不是目录: {root}")
    files = []
    for path in root.rglob("*.py"):
        relative_parts = path.relative_to(root).parts
        if any(
            part.startswith(".") or part == "__pycache__" for part in relative_parts
        ):
            continue
        files.append(path.resolve())
    return sorted(files)


def discover_dag_sources(
    dags_folder: str | Path,
    *,
    dag_id: str | None = None,
) -> DagDiscoveryResult:
    sources: list[DagSource] = []
    issues: list[DagParseIssue] = []
    for path in discover_dag_files(dags_folder):
        result = inspect_dags_from_file(path)
        issues.extend(result.issues)
        sources.extend(
            source
            for source in result.sources
            if dag_id is None or source.dag_id == dag_id
        )
    sources, duplicate_issues = _remove_duplicate_dag_ids(sources, issues)
    issues.extend(duplicate_issues)
    return DagDiscoveryResult(
        sources=sorted(
            sources, key=lambda source: (source.dag_id, source.file_path.as_posix())
        ),
        issues=issues,
    )


def definition_hash_for_dag(
    dag: DAG, file_path: str | Path | None = None, *, source_sha256: str | None = None
) -> str:
    payload: dict[str, Any] = {
        "dag_id": dag.dag_id,
        "schedule": str(dag.schedule),
        "tasks": [
            {
                "task_id": task.task_id,
                "type": getattr(task, "_easyflow_operator_type", type(task).__name__),
                "upstream": sorted(task.upstream_task_ids),
                "trigger_rule": str(task.trigger_rule),
                "depends_on_past": task.depends_on_past,
            }
            for task in sorted(dag.tasks, key=lambda item: item.task_id)
        ],
    }
    if file_path is not None:
        path = Path(file_path)
        if source_sha256 is not None or path.exists():
            payload["source_sha256"] = source_sha256 or _file_hash(path)
        dependencies = getattr(dag, "_easyflow_dependency_hashes", {})
        targets = getattr(dag, "_easyflow_dependency_targets", None)
        if targets is None:
            targets = {name: name for name in dependencies}
        if source_sha256 is None:
            targets = {name: _dependency_target(name) for name in targets}
            dependencies = {
                target or name: _file_hash(Path(target)) if target else "<missing>"
                for name, target in targets.items()
            }
        payload["dependencies"] = dependencies
        links = {
            name: target for name, target in targets.items() if name != target
        }
        # 普通文件沿用既有指纹；链接映射用于区分目标集合相同的切换。
        if links:
            payload["dependency_links"] = links
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def loaded_definition_hash(source: DagSource) -> str:
    return definition_hash_for_dag(
        source.dag,
        source.file_path,
        source_sha256=getattr(source.dag, "_easyflow_source_sha256", None),
    )


def definition_matches(source: DagSource, expected: str | None) -> bool:
    return (
        expected is not None
        and expected == loaded_definition_hash(source)
        and dag_source_is_current(source.dag, source.file_path)
    )


def _dependency_target(name: str) -> str | None:
    try:
        return str(Path(name).resolve())
    except (OSError, RuntimeError):
        return None


def _source_is_current(
    snapshot: _SourceSnapshot | None,
    file_path: Path | None,
    file_hash: Callable[[Path], str],
    dependency_target: Callable[[str], str | None],
) -> bool:
    if snapshot is None:
        return True
    if file_path is not None and file_hash(file_path) != snapshot.source_sha256:
        return False
    try:
        for origin, (module_name, search_path) in snapshot.imports.items():
            spec = PathFinder.find_spec(module_name, search_path)
            if spec is None or spec.origin != origin:
                return False
        for module_name, search_path in snapshot.missing_imports:
            if PathFinder.find_spec(module_name, search_path) is not None:
                return False
    except Exception:  # noqa: BLE001 - 包结构或导入器异常只使此文件的快照失效。
        return False
    return all(
        dependency_target(name) == target
        for name, target in snapshot.dependency_targets.items()
    ) and all(
        file_hash(Path(name)) == digest
        for name, digest in snapshot.dependency_hashes.items()
    )


def _snapshot_is_current(snapshot: _SourceSnapshot | None, file_path: Path) -> bool:
    if snapshot and (snapshot.imports or snapshot.missing_imports):
        PathFinder.invalidate_caches()
    return _source_is_current(snapshot, file_path, _file_hash, _dependency_target)


def dag_source_is_current(dag: DAG, file_path: str | Path) -> bool:
    return _snapshot_is_current(getattr(dag, "_easyflow_source_snapshot", None), Path(file_path))


@contextmanager
def _load_module(path: Path) -> Iterator[ModuleType]:
    module_name = f"_easyflow_dag_{hashlib.sha256(str(path).encode()).hexdigest()}"
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise ValueError(f"不能加载 DAG 文件: {path}")
    module = importlib.util.module_from_spec(spec)
    old_module = sys.modules.get(module_name)
    sys.modules[module_name] = module
    try:
        # 直接编译当前源码，避免同秒且同大小的修改命中陈旧的 pyc。
        source = path.read_bytes()
        module.__easyflow_source_sha256__ = hashlib.sha256(source).hexdigest()
        with collect_registered_dags() as dags:
            exec(compile(source, str(path), "exec"), module.__dict__)  # noqa: S102 - 执行用户指定的 DAG 文件。
        module.__easyflow_registered_dags__ = dags
        yield module
    finally:
        if old_module is not None:
            sys.modules[module_name] = old_module
        else:
            sys.modules.pop(module_name, None)


def _source_snapshot(
    module: ModuleType, finder: LocalSourceFinder, dependencies: dict[str, tuple[str, str]]
) -> _SourceSnapshot:
    hashes: dict[str, str] = {}
    for target, digest in dependencies.values():
        if hashes.setdefault(target, digest) != digest:
            raise DagSourceChanged(f"解析期间本地依赖已改变：{target}")
    return _SourceSnapshot(
        module.__easyflow_source_sha256__, hashes,
        {name: target for name, (target, _) in dependencies.items()},
        finder.resolutions.copy(), finder.missing_imports.copy(),
    )


def _sources_from_module(
    module: ModuleType, path: Path, finder: LocalSourceFinder
) -> tuple[list[DagSource], list[DagParseIssue], _SourceSnapshot | None]:
    candidates = [value for value in vars(module).values() if isinstance(value, DAG)]
    candidates.extend(module.__easyflow_registered_dags__)
    sources: list[DagSource] = []
    issues: list[DagParseIssue] = []
    seen_object_ids: set[int] = set()
    file_dependencies = {}
    for dag in sorted(candidates, key=lambda item: item.dag_id):
        if id(dag) in seen_object_ids:
            continue
        seen_object_ids.add(id(dag))
        try:
            dag.validate()
            validate_schedule(dag.schedule)
            if dag.max_active_runs is not None:
                validate_concurrency_limit(dag.max_active_runs, "max_active_runs")
            dependencies = _local_dependencies(module, path, dag, finder)
            _source_snapshot(module, finder, dependencies).attach(dag)
            file_dependencies.update(dependencies)
        except Exception as exc:  # noqa: BLE001 - 单个 DAG 无效不应阻塞同文件其他 DAG。
            issues.append(DagParseIssue(path, dag.dag_id, str(exc)))
            continue
        sources.append(DagSource(dag_id=dag.dag_id, file_path=path, dag=dag))
    # 即使所有定义均未通过校验，依赖变化也可能产生新的同名定义。
    try:
        file_snapshot = _source_snapshot(module, finder, file_dependencies | finder.dependencies)
    except DagSourceChanged as exc:
        # 不一致的导入不能生成快照，保留逐个定义报告的 ID 和错误。
        file_snapshot = None
        if not issues:
            issues.append(DagParseIssue(path, None, str(exc)))
    return sources, issues, file_snapshot


def _remove_duplicate_dag_ids(
    sources: list[DagSource],
    prior_issues: list[DagParseIssue],
) -> tuple[list[DagSource], list[DagParseIssue]]:
    # 有效定义和带 ID 的解析错误共同覆盖全部声明。同文件的不同对象也分别计数。
    declarations: dict[str, list[Path]] = {}
    reported = set()
    for issue in prior_issues:
        if issue.dag_id is not None:
            declarations.setdefault(issue.dag_id, []).append(issue.file_path)
            if issue.duplicate:
                reported.add((issue.dag_id, issue.file_path))
    for source in sources:
        declarations.setdefault(source.dag_id, []).append(source.file_path)

    unique_sources = [s for s in sources if len(declarations[s.dag_id]) == 1]
    issues: list[DagParseIssue] = []
    for dag_id, candidates in declarations.items():
        if len(candidates) == 1:
            continue
        paths = sorted(set(candidates))
        files = ", ".join(path.as_posix() for path in paths)
        for path in paths:
            if (dag_id, path) in reported:
                continue
            issues.append(
                DagParseIssue(
                    path,
                    dag_id,
                    f"发现重复 dag_id {dag_id!r}，候选文件: {files}",
                    duplicate=True,
                )
            )
    return unique_sources, issues


def _encode_delta(value: timedelta | None) -> list[int] | None:
    return None if value is None else [value.days, value.seconds, value.microseconds]


def _decode_delta(value: list[int] | None) -> timedelta | None:
    return (
        None
        if value is None
        else timedelta(days=value[0], seconds=value[1], microseconds=value[2])
    )


def _snapshot_task(dag: DAG, task: BaseOperator) -> dict[str, Any]:
    delay, _, maximum = task_retry_settings(dag, task)
    return {
        "task_id": task.task_id,
        "operator_type": type(task).__name__,
        "owner": task.owner,
        "retries": _resolve_retries(dag, task),
        "retry_delay": _encode_delta(delay),
        "retry_exponential_backoff": task.retry_exponential_backoff,
        "max_retry_delay": _encode_delta(maximum),
        "trigger_rule": task.trigger_rule.value,
        "depends_on_past": task.depends_on_past,
        "upstream": sorted(task.upstream_task_ids),
    }


def _snapshot_dag(dag: DAG) -> dict[str, Any]:
    return {
        "dag_id": dag.dag_id,
        "description": dag.description,
        "schedule": _encode_delta(dag.schedule)
        if isinstance(dag.schedule, timedelta)
        else dag.schedule,
        "schedule_is_delta": isinstance(dag.schedule, timedelta),
        "start_date": timestamp_us(dag.start_date) if dag.start_date is not None else None,
        "end_date": timestamp_us(dag.end_date) if dag.end_date is not None else None,
        "catchup": dag.catchup,
        "tags": list(dag.tags),
        "max_active_tasks": dag.max_active_tasks,
        "max_active_runs": dag.max_active_runs,
        "source": vars(dag._easyflow_source_snapshot),
        "tasks": [_snapshot_task(dag, task) for task in dag.tasks],
    }


def _restore_snapshot(snapshot: dict[str, Any]) -> DAG:
    schedule = snapshot["schedule"]
    if snapshot["schedule_is_delta"]:
        schedule = _decode_delta(schedule)
    dag = DAG(
        snapshot["dag_id"],
        description=snapshot["description"],
        schedule=schedule,
        start_date=snapshot["start_date"],
        end_date=snapshot["end_date"],
        catchup=snapshot["catchup"],
        tags=snapshot["tags"],
        max_active_tasks=snapshot["max_active_tasks"],
        max_active_runs=snapshot["max_active_runs"],
        auto_register=False,
    )
    for item in snapshot["tasks"]:
        operator = BaseOperator(
            task_id=item["task_id"],
            dag=dag,
            owner=item["owner"],
            retries=item["retries"],
            retry_delay=_decode_delta(item["retry_delay"]),
            retry_exponential_backoff=item["retry_exponential_backoff"],
            max_retry_delay=_decode_delta(item["max_retry_delay"]),
            trigger_rule=item["trigger_rule"],
            depends_on_past=item["depends_on_past"],
        )
        operator._easyflow_operator_type = item["operator_type"]
    for item in snapshot["tasks"]:
        for upstream in item["upstream"]:
            dag.get_task(upstream).set_downstream(dag.get_task(item["task_id"]))
    _SourceSnapshot(**snapshot["source"]).attach(dag)
    dag._easyflow_snapshot = True
    return dag


def _file_hash(path: Path) -> str:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return "<missing>"


def _local_dependencies(
    module: ModuleType, dag_path: Path, dag: DAG, finder: LocalSourceFinder
) -> dict[str, tuple[str, str]]:
    pending: list[ModuleType] = [module]
    seen: set[str] = set()
    files: dict[str, tuple[str, str]] = {}

    def include(value: Any) -> None:
        if isinstance(value, ModuleType):
            candidate = value
        elif isinstance(value, (FunctionType, MethodType, type)):
            candidate = sys.modules.get(getattr(value, "__module__", ""))
        else:
            return
        filename = getattr(candidate, "__file__", None)
        if not isinstance(filename, (str, os.PathLike)):
            return
        origin = Path(filename).absolute()
        loaded = finder.dependencies.get(str(origin))
        target = Path(loaded[0]) if loaded is not None else origin.resolve()
        if target == dag_path or not finder.is_local(origin, target):
            return
        if str(origin) not in files:
            digest = getattr(candidate, "__easyflow_source_sha256__", None)
            if digest is None:
                raise ValueError(f"无法确认本地依赖实际加载的源码：{origin}")
            files[str(origin)] = (str(target), digest)
            pending.append(candidate)

    for task in dag.tasks:
        include(getattr(task, "python_callable", None))
    while pending:
        current = pending.pop()
        if current.__name__ in seen:
            continue
        seen.add(current.__name__)
        for value in vars(current).values():
            include(value)
    return files | finder.dependencies


def _write_snapshot(file_path: str, output_path: str) -> None:
    path = Path(file_path).resolve()
    with _inspect_dag_file(path) as result:
        dags = []
        issues = list(result.issues)
        for source in result.sources:
            try:
                snapshot = _snapshot_dag(source.dag)
                json.dumps(snapshot, ensure_ascii=False, allow_nan=False).encode("utf-8")
                dags.append(snapshot)
            except Exception as exc:  # noqa: BLE001 - 序列化错误只影响对应 DAG。
                issues.append(DagParseIssue(path, source.dag_id, str(exc)))
        payload = {
            "dags": dags,
            "file_snapshot": vars(result.file_snapshot) if result.file_snapshot else None,
            "issues": [
                {"dag_id": issue.dag_id, "message": issue.message, "duplicate": issue.duplicate}
                for issue in issues
            ],
        }
    Path(output_path).write_text(json.dumps(payload, allow_nan=False), encoding="utf-8")


if __name__ == "__main__":
    _write_snapshot(sys.argv[1], sys.argv[2])
