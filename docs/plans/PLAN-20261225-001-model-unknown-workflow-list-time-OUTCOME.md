# 工作流列表时间修复结果

创建于 2026-12-25 01:40（Asia/Shanghai）。执行者为 Codex，基于 GPT-6，环境未提供完整模型 ID。验证范围为 `WORKTREE`，基准提交 `9c46390cb7bbbb113d0ee5ff8bc23cb03a34a980`。本次改动尚未提交，涉及 `web/src/pages/DagList.jsx`、`web/checks/workflow-list-time.js`、`src/easyflow/web/static/index.html` 和 `src/easyflow/web/static/assets/index-rLpUsTiT.js`，以及本计划、结果、计划索引和 KI-20261130-2120-001 相关记录。

按[计划](PLAN-20261225-001-model-unknown-workflow-list-time.md)完成。`web/src/pages/DagList.jsx:201` 优先使用开始时间，缺失时使用入队时间。保留原标签和无记录提示。构建产物与原脚本的差异仅涉及这一处取值。未修改后端、用户数据或告警功能。

## 验证

- 修复前在临时库创建实际成功、排队和未运行的工作流。前两行都误显为 1970 年。新增的浏览器检查在旧构建上也复现了开始时间错误。
- `pnpm --dir web test` 40 项通过，`pnpm --dir web build` 成功。Chrome 加载新资源后，[列表时间回归](../../web/checks/workflow-list-time.js)的四种场景通过，覆盖开始和入队时间相差两秒、仅入队、有效零时间戳及尚无运行。
- 同一临时库在新页面显示开始时间 `2026/12/25 01:38:17` 和入队时间 `2026/12/25 01:38:37`，与 SQLite 和接口一致，空记录显示“尚无运行”。浏览器未发生页面异常。临时服务和浏览器已关闭。
- `.venv/bin/python -m pytest -q tests/test_web*.py` 93 项通过，Starlette 测试客户端报告一条关于 httpx 的弃用警告。

无计划偏差或本次修复遗留问题。关联[已知问题 KI-20261130-2120-001](../known-issues/KI-20261130-2120-001-workflow-list-run-time.md)。
