# 运行与管理进阶

> 创建时间：2026-11-09 01:29 Asia/Shanghai；更新时间：2026-11-10 04:36 Asia/Shanghai。创建和更新模型：Codex，基于 GPT-6；环境未提供完整模型 ID。创建基准为提交 `d4778622be685143381220ed86a5917b84e282fc`；本次整理依据提交 `6fc1614feae89124a5040f22dbd1b41b791bbaa6` 的 easyflow 0.1.0 源码。
> 2026-11-30 17:49（Asia/Shanghai），gpt-6.2-astra 根据 EasyFlow 0.1.4 的核心修复与时间戳迁移更新。
> 2026-12-25 02:27（Asia/Shanghai），Codex（基于 GPT-6，完整模型 ID 未提供）依据 easyflow 0.1.4 提交 `874a6caf7aa5f85ae06885927ecd68c6fc4d38fb` 更新 Web 与调度器的启动和重启说明。

安装、启动 Web、触发运行、查询日志，以及清理和回补的基本操作，见[使用教程](quickstart.md)。本文补充独立调度器和其他进阶选项。

## 环境和路径

默认 DAG 目录是当前工作目录下的 `dags`，默认数据库为 `sqlite:///./.easyflow/easyflow.db`，默认日志目录为 `./.easyflow/logs`；教程为了隔离演示显式指定了其他路径。也可将本地 easyflow 源码安装到目标 Python 环境，例如 `python -m pip install -e /path/to/easyflow`，再直接运行 `easyflow`。常规操作通过 CLI 或 Web，不要直接修改 SQLite 中的状态表。

## 发现、测试和触发

`--file` 指定 DAG 源文件，也可以用 `--dags-folder` 从目录发现；`--logical-date` 可传 Unix 微秒或带偏移的 ISO 时间，省略时为当前时刻；`--conf-json` 必须是 JSON 对象。发现时应检查标准错误：即使命令返回码为 0，也可能存在其他文件的解析错误或重复 DAG ID。常驻模式按文件异步发现。初次扫描及文件变更后，调度派发、Web 触发和清理会等待本轮待解析文件完成，并检查重复 ID。

`dags test` 的逻辑时刻早于 `start_date` 时，所有任务均为 `skipped`，尝试次数为 0。要验证实际任务输出，请选择达到 `start_date` 的时刻。

## Web 和 scheduler

Web 和调度器（scheduler）是两个进程。网页触发运行时，Web 把运行写入 SQLite，返回运行 ID。调度器从同一个库读取排队记录并派发任务。命令行的 `dags trigger` 可以自行执行任务并等待结果，无需先启动 Web 或常驻调度器。

默认启动 Web 时，如果同一状态库中没有有效的调度器租约，Web 会启动一个调度器子进程。已有独立调度器在线时，Web 不会再启动一个。这个检查只在 Web 启动时执行。子进程意外退出后，Web 不会自动重启它。

### 独立启动

需要单独维护 Web 时，分别启动两个进程。以下命令沿用[使用教程](quickstart.md#4-启动-web-并运行工作流)的账号、DAG 目录、状态库和日志目录，在同一仓库根目录执行。若从 README 的 `hello` 示例继续，请沿用 README 的默认路径，避免切到空库。

切换前先确认当前调度器由哪个进程启动。可以查看启动命令和进程的父子关系，单看页面上的“调度器在线”无法判断。

- **Web 自启的调度器**会随 Web 正常退出。先等正在执行的任务结束，再按 `Ctrl+C` 停止原 Web，确认旧调度器已退出后执行 A 和 B。
- **已有独立调度器**使用同一状态库和 DAG 目录时，保留它，跳过 A。若原 Web 仍在运行，先停止原 Web，再执行 B。

**终端 A** 运行调度器。下面沿用 Web 自启时的本机进程执行器和 2 秒扫描间隔。

```bash
uv run easyflow scheduler --dags-folder tutorial-work/dags \
  --database-url sqlite:///./tutorial-work/easyflow.db \
  --log-root tutorial-work/logs --executor local --interval-seconds 2
```

**终端 B** 启动 Web。`--no-scheduler` 仅关闭自启功能，管理员仍可提交运行。

```bash
uv run easyflow web --dags-folder tutorial-work/dags \
  --database-url sqlite:///./tutorial-work/easyflow.db \
  --log-root tutorial-work/logs --no-scheduler
```

登录后确认页面显示“调度器在线”，并能看到原来的运行历史。在教程环境中，可触发一次 `tutorial_order_report`，核对运行成功且能读取 `report` 的日志。

### 重启与恢复

| 操作 | 对运行的影响 |
| --- | --- |
| 刷新或关闭浏览器 | Web 和调度器继续运行。 |
| 重启默认方式启动的 Web | Web 正常退出时会停止自己启动的调度器。如果它启动时已有独立调度器，该调度器继续运行。 |
| 只重启终端 B 的 Web | 终端 A 的调度器和正在执行的任务继续运行。 |
| 停止或重启调度器 | Web 仍可查看历史和日志，也可提交运行。停机期间新提交的运行排队，调度器恢复后会处理符合执行条件的运行。 |

**重启调度器前，尽量等正在执行的任务完成。** 使用 `local` 时，调度器退出可能终止任务进程。重新启动后，若任务未提交结果且任务租约已过期，系统会根据剩余重试次数安排重试或标记失败。重试会重新执行任务，可能重复写入外部系统。先核对任务日志和实际写入结果，再决定是否手动重跑。

“调度器在线”表示状态库中的租约仍有效。异常退出后，旧租约到期前页面可能仍显示在线，新调度器也可能无法启动。默认租约为 30 秒。先确认原进程已退出，待旧租约失效后再启动调度器。若工作流仍在排队，检查暂停状态、DAG 解析错误和可用并发。

以上说明适用于同一版本的日常重启。涉及状态库迁移时，按[时间与升级](#时间与升级)处理。

<details>
<summary>源码依据（easyflow 0.1.4，路径相对仓库根目录）</summary>

- Web 自启和退出见 `src/easyflow/web/app.py:155-186`，调度器状态见 `src/easyflow/web/service.py:238-253`。
- 网页入队见 `src/easyflow/web/service.py:818-834` 和 `src/easyflow/_internal/state_store.py:455-475`，命令行触发见 `src/easyflow/cli.py:226-240`。
- 调度器派发见 `src/easyflow/_internal/scheduler.py:333-357`，扫描见 `src/easyflow/_internal/scheduler.py:388-399`。默认租约和执行器见 `src/easyflow/cli.py:374-388`，租约获取与释放见 `src/easyflow/_internal/scheduler.py:214-236`。
- 本机执行器退出见 `src/easyflow/_internal/local_executor.py:137-159`，终止任务进程见 `src/easyflow/_internal/local_executor.py:71-87`，过期任务恢复见 `src/easyflow/_internal/state_store.py:1251-1283`。

</details>

### 并发和账户

`scheduler` 命令默认使用 `sequential` 执行器。`--parallelism` 设置整个状态库的任务并发上限，设置后会持久保存。新库默认值为 1，省略该参数会保留已有值。需要最多两个任务并发执行时，可在终端 A 的命令中加上 `--parallelism 2`。降低上限不会中断已运行任务，实际并发还受 DAG 限制。

除教程中的管理员外，还可创建 `viewer` 只读账户。它可以查看状态、运行和日志，但不能触发或管理工作流。用 `easyflow users create NAME --role viewer`、`users list`、`users passwd NAME` 和 `users remove NAME --yes` 管理账户，指定同一个 `--database-url`。最后一个管理员不能移除。

## 暂停、清理和回补

在教程的基本用法之外，`tasks clear` 可多次指定 `--task-id` 选择多个任务；不指定时选择整个运行。

回补的 `--max-active-runs` 是独立的运行上限，仍受实例任务并发约束；默认一次一个运行。CLI 的精确时间起止均包含端点，可使用 Unix 微秒或带偏移的 ISO 时间；Web 的精确时间按浏览器本地时区输入。若回补报告未完成，已创建运行可由 scheduler 继续，尚未创建的日期可再次回补。

## 调度和排查要点

scheduler 在线只代表租约有效；任务心跳不保证业务内部推进。常见排查步骤见[使用教程](quickstart.md#8-常见问题)。如果有 easyflow 源码仓库，可查看仓库根目录的 `docs/KNOWN-ISSUES.md`，以及对应版本的源码与测试。

## 时间与升级

SQLite 和 HTTP API 中的绝对时刻采用 Unix 整数微秒。调度按 UTC 计算，Web 按浏览器本地时区展示并选取日期。任务上下文中的 `logical_timestamp` 为整数微秒，`logical_date`、`ds`、`ts` 和数据区间按 UTC 派生。

0.1.4 首次打开旧状态库时，会在事务中迁移时间列，并保留既有运行 ID、日志关联和有效会话。升级前先停止使用该库的旧版 Web、调度器和执行器，再备份 SQLite 数据库。回退时使用升级前的程序和备份。还需将旧 DAG 中使用其他时区的 cron 换算为 UTC，并核对按 `ds` 分区的日期边界。
