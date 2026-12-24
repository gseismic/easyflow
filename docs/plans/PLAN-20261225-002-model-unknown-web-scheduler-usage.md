# 同步 Web 和调度器的启动与重启说明

创建于 2026-12-25 02:26（Asia/Shanghai）。Codex 基于 GPT-6，环境未提供完整模型 ID。依据 easyflow 0.1.4，提交 `874a6caf7aa5f85ae06885927ecd68c6fc4d38fb`。

## 目标与范围

让读者能判断关闭 Web 是否中断任务，并按需切换到独立调度器。仅同步 `README.md`、`skills/easyflow-usage/SKILL.md`、`references/quickstart.md` 和 `references/operations.md`（后两项位于该 skill 内）。保留现有入门流程，不改程序、版本、部署或运行中的 Demo。

## 依据、步骤与验收

1. 按 `src/easyflow/web/app.py:155-186` 核对调度器归属，按 `src/easyflow/web/service.py:818-834` 和 `src/easyflow/cli.py:226-240` 区分网页入队与 CLI 直接执行。
2. 在 README 给出两终端启动示例，skill 入口指向相应章节，教程和进阶指南说明切换、排队、重启与故障恢复的边界。
3. 在临时目录分别验证默认路径和教程路径，检查登录、调度器状态、独立重启 Web、离线入队和恢复执行。检查 skill 元数据、文档链接和 Git 差异。

## 自查与回滚

两套示例使用不同的数据库和日志目录，不能混用。对已在运行的调度器避免重复启动，说明正常退出和意外中断的区别。若说明有误，仅撤销本次文档增量。
