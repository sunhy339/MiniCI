VERDICT: FAIL

# MiniCI 第二轮对抗式复测报告

复测环境：Windows，Node.js v24.14.0。源码和测试只读；本轮仅覆写本报告。指定命令与临时黑盒脚本均有界运行。黑盒脚本和数据目录已清理，测试服务已关闭，未发现残留探测 Node 进程。

## 裁决摘要

P0：0 项。P1：1 项仍未通过，故本轮为 FAIL。

剩余问题是 **P1.8 重启恢复后终态 SSE 回放不完整**：queued/running Run 被恢复为 failed 并写入重启日志，但恢复过程没有追加 `run_done` 事件。对这类 Run 请求带 `Last-Event-ID: 1` 时，服务只发送历史 id=2 `node_log`，之后连接保持打开；既没有 `run_done`，也没有正常结束。

## 第二轮实测矩阵

| 检查项 | 结果 | 证据 |
|---|---|---|
| `npm test` | PASS | 18 tests，18 pass，0 fail，退出码 0；耗时约 2.48 秒 |
| `node --check src/public/app.js` | PASS | 退出码 0 |
| 活跃 Run SSE | PASS（黑盒） | HTTP 200；事件序列包含 `run_status → node_status → node_log → run_done`，结束帧可读；Run 进入终态。服务还会发送多个 `run_status`（创建 queued、启动 running 及快照），允许出现重复状态事件 |
| 活跃 SSE 自动化回归断言 | PARTIAL | 新增测试断言了 `run_status`、`node_status`、`run_done`，没有断言 `node_log`，且循环上限按读取次数而非时钟超时。黑盒补足了本次实测证据 |
| Windows 超时杀孙进程树 | PASS（黑盒） | 主命令生成孙进程 PID 文件并休眠；超时配置 1000ms。Run=`failed`、节点=`failed`；`tasklist` 未找到孙进程 PID |
| 不存在 Run 的 cancel/retry | PASS | 两个端点均 HTTP 404，响应体 `error.code=NOT_FOUND` |
| queued 与 running 重启恢复 | PASS | 两个磁盘 Run 均恢复为 Run=`failed`、节点=`failed`，节点日志包含 `服务重启时任务仍未完成` |
| 重启后 `Last-Event-ID` 回放 | FAIL | 两个恢复 Run 均 HTTP 200，只收到 `id:2 event:node_log`；1.2 秒观察窗口内没有 `run_done`，连接未自然关闭 |

## P1 修复对照

| 项目 | 上轮缺陷 | 本轮源码/验证 | 裁决 |
|---|---|---|---|
| P1.1 活跃 SSE 订阅 | 未定义 `subscribeManager` 阻断活动流 | `createRouter` 接收订阅函数；黑盒确认状态、日志、完成帧和终态 | 已修复 |
| P1.2 Windows timeout | taskkill 未等待，孙进程可能残留 | `terminate()` 等待 taskkill close，并等待主进程 close；真实孙 PID 检查不存在 | 已修复 |
| P1.3 缺失 Run action | cancel/retry 返回 202 null | 路由对 null 返回结构化 404；两个黑盒请求均为 404 | 已修复 |
| P1.4 持久化失败继续派发 | scheduler 没有熔断 | scheduler 保存 `persistenceError` 并禁止后续派发；测试注入 onUpdate 持续抛错，确认 runner 启动数为 0。该测试验证首次状态持久化失败路径，未覆盖节点已运行后某次日志写失败的磁盘故障场景；静态控制流显示熔断会阻止后续派发 | 修复存在；测试覆盖偏窄 |
| P1.5 queued cancel/restart | 取消时节点仍 pending，重启时 queued 未恢复 | queued cancel 将 pending 节点设为 cancelled 并产生事件；恢复将 queued/running pending/running 节点置 failed并记录日志。单测及真实磁盘重启探测通过 | 已修复 |
| P1.6 环错误方向 | 环路径顺序和设计约定不符 | `dag.js` 规范环方向并旋转到稳定起点；回归测试逐字匹配 `DAG cycle: a -> b -> c -> a` | 已修复 |
| P1.7 DAG 排布与连线 | 输入顺序影响层级，UI 无依赖线 | `layerFor` 递归计算父层，SVG 根据父子卡片位置绘边；新增测试只检查源代码标记，不运行 DOM/浏览器，也未断言具体多父边几何。未发现新的源码层级缺陷 | 源码修复存在；运行时 UI 验证不足 |
| P1.8 重启后 SSE 补齐 | 事件历史未持久化恢复 | `events`/`eventSeq` 已持久化恢复，Last-Event-ID 能重放已有记录；但恢复转换没有发 `run_done`。真实探测确认终态回放不结束连接 | **未修复，P1** |
| P1.9 SSE 背压 | 忽略 `write()` false | 每客户端有界队列、drain 恢复、close 清队列；单测验证暂停、恢复及移除订阅后不再写 | 已修复 |

## 测试有效性审查

`npm test` 中既有验收测试执行真实 HTTP 服务和部分真实命令；新增 P1 测试包含以下强弱差异：

- 有实质行为断言：P1.5 queued cancel 状态/事件，P1.5 queued 恢复状态/日志，P1.6 完整环错误，P1.9 背压队列暂停与 drain 恢复。
- P1.4 使用故障注入，但其 `onUpdate` 从第一次节点状态更新起就失败，`started === 0` 证明未派发；没有模拟“一个节点运行后日志持久化失败，再阻止另一个节点派发”的完整序列。
- P1.2 单测在当前 Windows 环境通过并确认 runner 失败返回，但只启动单个 Node 进程；杀孙进程树结论来自本轮独立 HTTP 黑盒探测。
- P1.7 测试以源文件正则断言函数名和 SVG class 存在，不执行拓扑布局或 SVG 边绘制。
- P1.8 单测只验证 MemoryStore 中已有事件的 `eventsSince` 过滤结果，不经过 HTTP，不断言重启生成终态事件或 SSE 关闭。
- 新增活动 SSE 集成测试未断言 `node_log`；本轮黑盒实际确认了 `node_log`。

没有发现测试伪造结果；上述静态字符串与内存存储测试是真实执行的测试，但对集成契约证明力有限。

## 剩余修复要求

RunManager 将 queued/running 恢复为 failed 后，应持久化并广播终态事件（至少确保回放可以补齐 `run_done`），同时为已终态快照的 Last-Event-ID 回放保证发送后续终态帧并关闭 SSE。增加真实 HTTP 重启回归：历史事件停在非终态序号，重启后带 Last-Event-ID 连接必须收到可递增 ID 的补齐事件及 `run_done`，然后自然结束。
