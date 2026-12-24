# KI-20261130-2120-001 工作流列表中的最近运行时间显示为 1970 年

创建于 2026-11-30 21:20（Asia/Shanghai）。记录模型为 Codex，基于 GPT-6，环境未提供完整模型 ID。初始状态为 **未解决**。

来源为 README 入门流程的浏览器验证。确认版本为 easyflow 0.1.4，应用代码和已打包页面取自提交 `8c8b277913cec5f647c8a379a273807216c37f59`。引入提交为 `a203fd615bab604c33fc7d9253f29a657155111c`。

## 触发条件与影响

工作流已有运行记录时，“全部工作流”的“最近开始 / 入队”列会显示 Unix 纪元附近的时间。在北京时间环境下，已成功的运行显示为 `1970/01/01 08:00:00`。依赖这一列判断最近一次运行时间会得到错误结果。

## 确认依据

- 在临时目录执行 README 中的 `dags trigger hello --file dags/hello.py`，启动 Web 并登录。列表中的 `hello` 状态为“成功”，该列显示 `1970/01/01 08:00:00`。SQLite 中这次运行的 `start_date` 为 `1796044675460229` 微秒，对应北京时间 2026-11-30 21:17:55。
- `web/src/pages/DagList.jsx:201` 把 `start_date != null` 的布尔值传给 `formatTime`。布尔值使 `??` 的回退分支永远不会取到 `queued_at`，并在 `web/src/time.js:3` 构造日期时被转换为 0 或 1 毫秒。

## 临时查看方式

打开相应工作流的“运行历史”，查看该次运行的入队时间和状态。打开该次运行详情可查看开始时间。

## 2026-12-25 01:40（Asia/Shanghai）修复并验证

执行者为 Codex，基于 GPT-6，环境未提供完整模型 ID。状态由“未解决”变为“已解决”。修复版本为 `WORKTREE`，基准提交 `9c46390cb7bbbb113d0ee5ff8bc23cb03a34a980`，尚未提交。`web/src/pages/DagList.jsx:201` 已改为传递实际开始或入队时间，随包入口 `src/easyflow/web/static/index.html` 已指向新构建的 `src/easyflow/web/static/assets/index-rLpUsTiT.js`。

`web/checks/workflow-list-time.js` 在旧页面复现错误，新页面通过全部四个场景。实际成功、排队和尚无运行的记录在隔离 Web 验证通过，时间与接口及库中记录一致。详见[计划](../plans/PLAN-20261225-001-model-unknown-workflow-list-time.md)和[验收结果](../plans/PLAN-20261225-001-model-unknown-workflow-list-time-OUTCOME.md)。

## 2026-12-25 01:45（Asia/Shanghai）确认修复版本

执行者为 Codex，基于 GPT-6，环境未提供完整模型 ID。上次验收的列表修复、回归用例和静态资源已提交至 `0476d73da5093dd8cde7b73426545709ba93c07f`。提交前复跑 40 项前端测试全部通过，已核对构建脚本差异和入口引用，状态保持“已解决”。
