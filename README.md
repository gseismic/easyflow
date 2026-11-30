# easyflow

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

首次使用时创建管理员，按提示输入并确认至少 10 个字符的密码，再启动 Web。Web 默认同时启动本机调度器。

```bash
uv run easyflow users create admin --role admin
uv run easyflow web --dags-folder dags
```

1. 打开 <http://127.0.0.1:8790>，使用 `admin` 登录。
2. 在「全部工作流」选择 `hello`，到「运行历史」查看刚才的运行状态。
3. 到「日志」选择该次运行和任务 `say_hello`，可看到 `Hello, easyflow!`。点击「触发运行」也可以从网页再跑一次。

命令行与 Web 默认共用当前目录下的 `.easyflow/easyflow.db` 和 `.easyflow/logs`。

## 更多用法

- [定时、任务依赖和重试示例](examples/README.md)
- [完整使用教程](skills/easyflow-usage/references/quickstart.md)
- [账户、独立调度器、回补和升级](skills/easyflow-usage/references/operations.md)
