# Web 与调度器使用说明更新结果

创建于 2026-12-25 02:31（Asia/Shanghai）。Codex 基于 GPT-6，环境未提供完整模型 ID。核对版本为 `874a6caf7aa5f85ae06885927ecd68c6fc4d38fb`。文档更新为 `WORKTREE`，尚未提交，涉及 `README.md`、`skills/easyflow-usage/SKILL.md`、该 skill 的 `references/quickstart.md` 和 `references/operations.md`，以及本次计划、结果和计划索引。

## 完成情况

按[计划](PLAN-20261225-002-model-unknown-web-scheduler-usage.md)完成。[README](../../README.md#独立运行-web-和调度器)沿用默认目录。[使用指南](../../skills/easyflow-usage/SKILL.md)和[教程](../../skills/easyflow-usage/references/quickstart.md#4-启动-web-并运行工作流)指向[独立启动](../../skills/easyflow-usage/references/operations.md#独立启动)与[重启和恢复](../../skills/easyflow-usage/references/operations.md#重启与恢复)。两套命令都显式使用本机进程执行器和 2 秒扫描间隔，保留已有的并发设置。

## 验证

- 从文档提取 DAG 和命令，在独立源码副本中用 Python 3.14.2 和 uv 验证。默认路径的 `hello` 与教程路径的 `tutorial_order_report` 都通过账号创建、CLI 运行、默认 Web 自启及退出、独立调度、登录和日志读取。
- 两套路径均验证单独重启 Web 后调度器进程和租约持有者不变。停止独立调度器后，原 Web 仍可提交运行。运行先排队，调度器恢复后执行成功，日志可读。
- 首次验证脚本误将教程指定的 USD 与默认的 CNY 比较。改用教程中的 USD 参数和预期后，在新建的临时库中完整复验通过。未修改业务代码或运行中的 Demo。
- `quick_validate.py`、Shell 示例语法和 `git diff --check` 通过。README 和 skill 的 19 个本地链接（含 9 个标题锚点）和 12 处源码行范围检查通过。

无计划偏差。此次未模拟进程强制退出或任务租约过期，这些边界依据[进阶指南中的源码记录](../../skills/easyflow-usage/references/operations.md#重启与恢复)说明。
