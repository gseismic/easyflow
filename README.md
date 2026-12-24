# easyflow

<!-- 首次入库于 2026-07-02 16:22（Asia/Shanghai）。2026-12-25 02:27（Asia/Shanghai），Codex（基于 GPT-6，完整模型 ID 未提供）依据 easyflow 0.1.4 提交 `874a6caf7aa5f85ae06885927ecd68c6fc4d38fb` 更新 Web 与调度器的启动和重启说明。 -->

easyflow 是轻量的单机 Python 工作流调度库，适合定时跑数据处理脚本和批任务。用 Airflow 风格的 DAG 定义任务和依赖，支持手动或定时运行。运行状态保存在本地 SQLite，可在 Web 界面查看状态和任务日志。

## 快速开始

### 1. 安装

需要 Python 3.11 或更高版本，以及 [uv](https://docs.astral.sh/uv/)。以下命令都在本仓库根目录执行。

```bash
uv sync
```

### 2. 运行第一个工作流

创建 `dags` 目录，把下面的代码保存为 `dags/hello.py`。`schedule=None` 表示手动触发，`@task` 把 Python 函数声明为任务。

```python
from easyflow.sdk import DAG, task

with DAG("hello", schedule=None) as dag:
    @task
    def say_hello():
        print("Hello, easyflow!")

    say_hello()
```

```bash
uv run easyflow dags trigger hello --file dags/hello.py
```

终端显示 `hello <运行 ID> success`，这次运行会出现在 Web 历史中。

### 3. 在 Web 查看状态

首次使用时创建管理员，按提示输入并确认至少 10 个字符的密码，再启动 Web。默认情况下，如果同一状态库没有在线的调度器，Web 会自动启动一个。

```bash
uv run easyflow users create admin --role admin
uv run easyflow web --dags-folder dags
```

1. 打开 <http://127.0.0.1:8790>，使用 `admin` 登录。
2. 在「全部工作流」选择 `hello`，到「运行历史」查看刚才的运行状态。
3. 到「日志」选择该次运行和任务 `say_hello`，可看到 `Hello, easyflow!`。点击「触发运行」也可以从网页再跑一次。

在网页点击「触发运行」后，Web 将运行写入 SQLite 并返回运行 ID，调度器异步执行任务。关闭浏览器不影响执行。**正常退出 Web 服务会同时停止它启动的调度器**，正在执行的任务可能中断。

## 独立运行 Web 和调度器

需要在任务运行期间重启 Web 时，建议分开启动两个进程。从上面的默认方式切换时，先等任务结束，再按 `Ctrl+C` 停止 Web。如果已有独立调度器使用同一状态库和 DAG 目录，跳过终端 A。

在同一个仓库根目录打开两个终端，共用 `dags/`、`.easyflow/easyflow.db` 和 `.easyflow/logs/`。

```bash
# 终端 A
uv run easyflow scheduler --dags-folder dags --executor local --interval-seconds 2
```

```bash
# 终端 B
uv run easyflow web --dags-folder dags --no-scheduler
```

只重启终端 B 的 Web 服务时，终端 A 的调度器和正在执行的任务会继续运行。重启调度器仍可能中断任务。调度器离线期间，Web 可以查看历史，新提交的运行会排队。详见[重启与恢复](skills/easyflow-usage/references/operations.md#重启与恢复)。

## 更多用法

- [定时、任务依赖和重试示例](examples/README.md)
- [完整使用教程](skills/easyflow-usage/references/quickstart.md)
- [账户、独立调度器、回补和升级](skills/easyflow-usage/references/operations.md)
