VERDICT: PASS

# MiniCI 最终对抗式复测报告

复测范围：本阶段只读检查源码与测试，运行 `npm test`，并以真实 HTTP 服务对 queued、running 两种磁盘 Run 重启恢复后的 SSE 回放进行独立黑盒核验。源码、示例、`package.json` 和 `DESIGN.md` 均未修改；仅覆写本报告。黑盒临时数据目录已删除，HTTP 服务已关闭。

## 最终裁决

P0：0 项。P1：0 项未通过。P1.8 修复通过，本轮最终裁决为 **PASS**。

恢复时，queued/running Run 会被置为 failed，并依次持久化递增的 `run_status`、失败节点状态、系统日志和 `run_done` 事件。SSE 路由能从 `Last-Event-ID` 之后回放持久化事件；终态快照若回放历史缺少 `run_done`，会补发终态帧并结束 HTTP 响应。

## 验证结果

| 检查项 | 结果 | 证据 |
|---|---|---|
| `npm test` | PASS | 19 tests，19 pass，0 fail，退出码 0；耗时约 2.46 秒 |
| queued 磁盘 Run 重启恢复及 HTTP SSE | PASS（独立黑盒） | HTTP 200；带 `Last-Event-ID: 1` 收到 ID 2、3、4、5 的 `run_status → node_status → node_log → run_done`；ID 严格递增，流自然关闭 |
| running 磁盘 Run 重启恢复及 HTTP SSE | PASS（独立黑盒） | HTTP 200；带 `Last-Event-ID: 1` 收到 ID 2、3、4、5 的 `run_status → node_status → node_log → run_done`；ID 严格递增，流自然关闭 |
| 新增 HTTP 重启回归测试 | PASS | `src/test/p1-regression.test.js` 覆盖 running 磁盘快照、Last-Event-ID 回放、递增 ID、`run_done` 及流关闭；queued 分支由本轮独立黑盒补测 |
| 黑盒资源清理 | PASS | 临时目录在 `finally` 中删除，服务在 `finally` 中关闭；未创建持久探测文件 |

## P1 修复对照

| 项目 | 裁决 | 复核依据 |
|---|---|---|
| P1.1 活跃 SSE 订阅 | 已修复 | 路由订阅 RunManager 并经 broker 推送；活动 SSE 测试通过 |
| P1.2 Windows timeout | 已修复 | 回归测试通过；既有第二轮黑盒记录确认孙进程被清理 |
| P1.3 缺失 Run action | 已修复 | cancel/retry 不存在 Run 返回结构化 404；测试通过 |
| P1.4 持久化失败继续派发 | 修复存在，覆盖偏窄 | scheduler 持久化失败熔断测试通过；既有复核指出未模拟节点运行后日志写盘失败的完整序列 |
| P1.5 queued cancel/restart | 已修复 | queued 取消与恢复相关回归测试通过；本轮 queued 重启 HTTP 回放也通过 |
| P1.6 环错误方向 | 已修复 | 精确环路径断言通过 |
| P1.7 DAG 排布与连线 | 源码修复存在，运行时 UI 证据有限 | 当前回归测试检查拓扑顺序独立性与 SVG 边实现标记；本轮未执行浏览器几何验证 |
| P1.8 重启后 SSE 补齐 | **已修复** | 恢复事件追加 `run_done`；独立 HTTP 黑盒覆盖 queued/running 两类磁盘快照，验证递增事件及流自然关闭 |
| P1.9 SSE 背压 | 已修复 | 有界队列暂停与 drain 恢复测试通过 |

## 测试有效性与限制

- `npm test` 的 19 项测试均真实执行并通过。
- P1.8 自动化 HTTP 回归目前使用 running 快照；本轮额外用真实 HTTP 服务和临时磁盘数据验证 queued 与 running 两种恢复路径，均观测到完整终态序列和自然关闭。
- P1.4 与 P1.7 的覆盖边界沿用此前审查结论：P1.4 未覆盖节点已开始运行后某次日志持久化失败的完整故障序列；P1.7 未通过真实浏览器断言多父节点连线几何。本轮未发现新的 P1 阻断问题。

最终结论：指定修复已通过自动化测试及 queued/running 两种真实 HTTP 重启 SSE 黑盒核验，**VERDICT: PASS**。
