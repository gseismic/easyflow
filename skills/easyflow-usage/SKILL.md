---
name: easyflow-usage
description: easyflow 单机工作流调度器的使用指南。用于编写和测试 DAG、配置依赖与调度、使用 CLI、独立启动或重启 Web 和调度器、排查运行排队与失败、管理回补。
---

# easyflow 使用指南

> 创建时间：2026-11-09 01:29 Asia/Shanghai；更新时间：2026-11-10 04:36 Asia/Shanghai。创建和更新模型：Codex，基于 GPT-6；环境未提供完整模型 ID。创建基准为提交 `d4778622be685143381220ed86a5917b84e282fc`；本次整理依据 easyflow 0.1.0 源码提交 `6fc1614feae89124a5040f22dbd1b41b791bbaa6`。
> 2026-12-25 02:27（Asia/Shanghai），Codex（基于 GPT-6，完整模型 ID 未提供）依据 easyflow 0.1.4 提交 `874a6caf7aa5f85ae06885927ecd68c6fc4d38fb` 更新 Web 与调度器的启动和重启说明。

easyflow 是单机、SQLite 状态存储的轻量工作流调度器，提供 Python DAG、CLI 和本机 Web，实现 Airflow 3.2 常用接口的子集。先确认实际使用的 easyflow 版本、DAG 目录、工作目录及状态库；版本不同时，以对应版本的代码、命令帮助和测试为准。

## 按任务查阅

- 从零安装、编写第一个 DAG、使用 Web、测试、定时、重跑和回补：读[使用教程](references/quickstart.md)。教程可直接供用户阅读。
- 使用 `@dag`、Operator、触发规则、XCom、模板或其他进阶任务配置：读 [DAG 编写进阶](references/dag-authoring.md)。
- 启动、切换或重启 Web 和调度器时，先读[独立启动](references/operations.md#独立启动)和[重启与恢复](references/operations.md#重启与恢复)。账户、并发和回补选项也见[运行与管理进阶](references/operations.md)。

教程是基本使用流程的主要维护位置；两个进阶参考补充教程未覆盖的细节。只按任务读取需要的参考资料。Skill 可以单独复制；其中提及的 easyflow 源码仓库路径只在用户确有该仓库时适用。

## 执行边界

重启前核对启动命令、进程父子关系、状态库和运行中的任务。页面显示“调度器在线”只能说明租约有效。若调度器由 Web 启动，正常停止 Web 也会停止它。需要独立重启 Web 时，使用单独运行的调度器和 `web --no-scheduler`。切换前先评估对运行中任务的影响。

发现 DAG 会执行文件顶层代码，测试会真实执行任务。启动调度器后，排队的运行和到期的定时任务都可能执行。运行前确认用户授权、目标、路径和实际副作用。清理、重试或回补也可能重复产生外部影响，具体说明和示例见[使用教程](references/quickstart.md)。
