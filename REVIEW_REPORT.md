VERDICT: FAIL

# MiniCI 对抗式代码审查报告

审查基线：`DESIGN.md`（136 行）、仓库当前实现。测试运行于 Windows，Node.js v24.14.0。报告只写本文件；`src/`、`examples/`、`package.json`、`DESIGN.md` 均未修改。

## P0（阻塞/严重 Bug）

未发现可确认的 P0。

## P1（契约偏差/重要缺陷）

### P1.1 活跃 Run 的 SSE 连接抛出 `ReferenceError`，看板无法接收实时事件

- **位置：** [src/api/router.js](/D:/py/test_pro/MiniCI/src/api/router.js:94)
- **现象：** `handleSse` 调用 `subscribeManager?.(runId)`，但 `subscribeManager` 既不是函数参数，也未在此模块定义。可选调用不会保护未声明变量。`src/server.js:29` 虽然向 `createRouter` 传了该属性，但 `createRouter` 的解构参数（router.js:54）没有接收它。
- **实测：** 活跃 Run 的 SSE 请求在客户端等待中未收到事件，Run 查询仍为 `running`；连接代码在订阅阶段触发未捕获异常。当前测试探针因请求等待超时退出，未把这次错误包装成通过。静态调用链已足以确认异常位置。
- **修复要求：** 将 `subscribeManager` 纳入 `createRouter` 参数并正确订阅/释放，或移除无效调用并确保 broker 与 manager 的桥接在连接前建立；增加活跃 Run SSE 的首帧、增量和关闭清理测试。

### P1.2 Windows 超时未能证明杀死孙进程，实测出现超时后后代仍存活且 Run 未终结

- **位置：** [src/engine/process-runner.js](/D:/py/test_pro/MiniCI/src/engine/process-runner.js:7)；[src/engine/run-manager.js](/D:/py/test_pro/MiniCI/src/engine/run-manager.js:104)
- **现象：** Windows 分支启动 `taskkill /PID <pid> /T /F` 后不等待 taskkill 完成就调用 `child.kill()`。shell 主进程先退出时可能导致 runner 收到 `close` 并释放槽位，而 taskkill 仍未完成；当前回归探针中主 shell 和孙进程在超时后仍可见，Run 查询仍为 `running`。第二轮临时探针最终达到命令时限，未获取最终 node 状态，故不能宣称进程树测试通过。
- **实测输出：** `timeout tree result {"status":"running","node":null,"grandchildPid":"1744","grandchild":"still-present"}`。随后的受控命令超时；检查进程时 PID 已消失，符合外层超时清理发生的情况，不能作为实现杀树成功的证据。
- **修复要求：** 等待 `taskkill` 进程完成并确认目标进程树终止后才结束 attempt/释放槽位；覆盖 shell 主进程、子进程、孙进程，并验证 Run 最终进入 failed、没有遗留进程。

### P1.3 不存在的 Run 执行 cancel/retry 返回 `202 null`，违反 404 契约

- **位置：** [src/api/router.js](/D:/py/test_pro/MiniCI/src/api/router.js:146)
- **现象：** manager 的 `cancelRun` / `retryRun` 对不存在 ID 返回 `null`，路由没有判空，直接响应 `202 null`。设计要求不存在资源返回 404。
- **实测输出：** `missing cancel 202 null`；`missing retry 202 null`。
- **修复要求：** 路由检测操作结果为 null 并返回 `{error:{code:"NOT_FOUND",message:...}}`、状态 404；为两条端点增加黑盒用例。

### P1.4 持久化更新失败不会停止调度器继续派发

- **位置：** [src/engine/scheduler.js](/D:/py/test_pro/MiniCI/src/engine/scheduler.js:36)；[src/engine/scheduler.js](/D:/py/test_pro/MiniCI/src/engine/scheduler.js:37)；[src/engine/run-manager.js](/D:/py/test_pro/MiniCI/src/engine/run-manager.js:104)
- **现象：** `onUpdate` 持久化拒绝时，`executeNode` Promise 被 catch 分支再次更新状态；catch 自身的 `onUpdate` 若继续失败，会形成未处理的拒绝，而 `.finally()` 仍移除 active 项。主循环没有持久化失败熔断，会继续派发其他 pending 节点。与设计中“持久化写失败时停止继续派发”不符。
- **验证：** 静态调用链确认；本轮未通过磁盘故障注入触发，属于代码审查发现，未标为实测通过。
- **修复要求：** 将持久化错误显式传回 scheduler 主循环，阻止新节点派发，稳定地将 Run 标记为失败并返回 500/可读错误；增加注入式存储写失败测试。

### P1.5 Run 已在 queued 阶段取消时，节点保持 pending 而非 cancelled

- **位置：** [src/engine/run-manager.js](/D:/py/test_pro/MiniCI/src/engine/run-manager.js:125)
- **现象：** queued Run 的 cancel 只设置 Run 状态和结束时间，没有将所有 pending 节点转成 cancelled。`startRun` 随后因状态不再是 queued 而直接返回，因此节点永久保持 pending，与状态机约定冲突。
- **验证：** 静态竞态路径审查；当前取消测试覆盖 running 阶段，未覆盖刚创建即取消。
- **修复要求：** queued 取消时原子地取消所有 pending 节点并持久化节点状态事件；验证紧邻创建时取消和重复取消。

### P1.6 环路径闭合但顺序与设计示例不一致

- **位置：** [src/domain/dag.js](/D:/py/test_pro/MiniCI/src/domain/dag.js:15)
- **现象：** 按节点定义 `a -> b -> c -> a`（即 a 依赖 c、b 依赖 a、c 依赖 b）提交时，实际错误为 `DAG cycle: a -> c -> b -> a`。路径闭合且有效，但方向与 DESIGN.md 明示的 `a -> b -> c -> a` 不一致，难以将依赖箭头解释为节点依赖方向。
- **实测输出：** `cycle: [400,{"error":{"code":"VALIDATION_ERROR","message":"DAG cycle: a -> c -> b -> a"}}]`。
- **修复要求：** 明确错误路径边的方向，并按设计契约输出稳定闭合路径；测试应逐字断言指定的三节点环，而非只匹配任意闭合路径。

### P1.7 DAG UI 没有绘制依赖连线，且层级计算依赖定义顺序

- **位置：** [src/public/app.js](/D:/py/test_pro/MiniCI/src/public/app.js:43)；[src/public/app.js](/D:/py/test_pro/MiniCI/src/public/app.js:48)；[src/public/styles.css](/D:/py/test_pro/MiniCI/src/public/styles.css:24)
- **现象：** 仅按 `run.nodes` 当前顺序读取父层级；合法 pipeline 可将依赖节点放在依赖者之后，此时父层尚未计算，层级默认为 0，造成错误分层。HTML/CSS 只渲染各层卡片，未渲染任何依赖边，直接违背设计中的 CSS Grid 连线要求。
- **验证：** 静态实现核查；没有浏览器自动化运行结果。
- **修复要求：** 基于拓扑排序计算层级，确保与 nodes 输入顺序无关；渲染明确的依赖连接，并覆盖乱序节点定义与多父节点 DAG。

### P1.8 `Last-Event-ID` 仅对当前进程内 broker 历史有效，重启后不重放持久化事件

- **位置：** [src/api/router.js](/D:/py/test_pro/MiniCI/src/api/router.js:75)；[src/engine/run-manager.js](/D:/py/test_pro/MiniCI/src/engine/run-manager.js:62)
- **现象：** SSE 重放只读 `broker.getHistory`；RunManager 重启加载记录时将 `_events` 重置为空，也未从持久化记录恢复事件历史。因此服务重启后带 `Last-Event-ID` 的连接无法重放该 ID 后的原始事件，只会生成当前快照。
- **验证：** 静态审查。当前运行期终态 SSE 探测确认 `Last-Event-ID: 1` 可以返回后续 broker 事件；跨重启续传未实测。
- **修复要求：** 持久化并恢复事件历史/序号，或明确实现基于 Run 日志和状态的等价重放，防止重启后丢失事件序列。

### P1.9 SSE 写入未处理背压

- **位置：** [src/api/sse.js](/D:/py/test_pro/MiniCI/src/api/sse.js:56)
- **现象：** `writeSseFrame` 忽略 `response.write()` 的布尔返回值；broker 同步向订阅者写入，慢客户端会持续积压 socket 缓冲，无法暂停该客户端队列。与 DESIGN.md 的背压要求不符。
- **验证：** 静态审查；未进行慢客户端内存压力测试。
- **修复要求：** 为每个客户端维护有界发送队列，`write()` 返回 false 时暂停，`drain` 后恢复，并在关闭时清队列和订阅。

## P2（改进建议）

### P2.1 CSS 未提供 DAG 依赖连线或节点数量布局策略

此项的契约缺陷已按 P1.7 记录；后续实现时建议使用可滚动的显式边层，避免仅增加装饰性线条而与依赖关系不一致。

### P2.2 请求错误结构覆盖完整性建议增加矩阵测试

路由的主要校验错误使用统一 `{error:{code,message,details?}}`；但意外异常依靠 `sendError` 的默认路径，server 外层也自行拼装结构。建议对 API 每类状态码与错误体做契约矩阵断言，尤其是存储异常、未知方法和缺失资源。

## 静态核查摘要

- `pipeline.js`：未知顶层/节点字段拒绝；ID 正则、并发 1–32、超时 1–86,400,000、retries 0–10 及 `dependsOn=[]`、`env={}`、`timeoutMs=300000`、`retries=0` 缺省值与设计一致。
- `dag.js`：重复 ID 在 schema 阶段拒绝；缺失依赖、自依赖和环检测存在；Kahn 队列按输入节点顺序选择。环错误闭合，但当前实测方向与设计示例不同（P1.6）。
- `process-runner.js`：spawn 配置符合 `shell: true`、`windowsHide: true` 和 UTF-8 StringDecoder；关闭事件后才 resolve；taskkill 调用存在但没有等待其完成，实际孙进程探测未通过（P1.2）。日志截断在 scheduler 中按每节点 10,000 条或 2 MiB 清理并设置标志，未完成 2 MiB 上限实测。
- `scheduler.js` / `run-manager.js`：正常并发上限、失败依赖跳过逻辑存在；成功节点续跑复制日志并置 `reused: true`。Run terminal 冲突与 retry 状态冲突有映射。queued 取消节点状态和持久化失败派发存在缺陷（P1.4/P1.5）。
- `json-store.js`：唯一 tmp 文件 + rename、按目标文件 Promise 队列、仅缺失时导入示例；`loadIfExists` 只吞 ENOENT，损坏 JSON 会向上抛出。实测损坏 JSON 重启退出码为 1。
- `router.js` / `sse.js`：实测 400/404/409/413 和 202；DELETE in-use 返回正确 409。SSE 头正确，心跳 15 秒，断开时清理 interval/订阅函数设计存在，但活跃 SSE 受未定义变量阻断；背压未实现。
- 前端：`node --check` 通过；HTML 引用的主要 DOM ID 均存在，动态文本大多经 `escapeHtml`，编辑器使用 `textContent/value`。事件更新节点/日志与按钮防重存在；切换详情时会关闭旧 EventSource。拓扑层级与连线缺陷见 P1.7。窄屏使用单列布局，DAG 容器允许滚动。

## 实测命令摘要与通过/失败矩阵

| 项目 | 结果 | 真实证据 |
|---|---|---|
| `npm test` | PASS | `tests 8; pass 8; fail 0; duration_ms 3324.4574` |
| `node --check src/public/app.js` | PASS | 退出码 0 |
| 未知 Pipeline 字段 | PASS（拒绝） | `400 VALIDATION_ERROR: Unknown pipeline field: extra` |
| 请求体超过 1 MiB | PASS（拒绝） | `413 BODY_TOO_LARGE: Request body exceeds 1 MiB` |
| 路径遍历 Pipeline ID | PASS（拒绝） | `404 NOT_FOUND: Pipeline not found` |
| 三节点环 | PARTIAL | 返回 400 且闭合；消息为 `DAG cycle: a -> c -> b -> a`，顺序不符设计示例 |
| 删除运行中 Pipeline | PASS | `409 PIPELINE_IN_USE` |
| 损坏 JSON 重启 | PASS | 探针记录 `{"exited":true,"code":1}` |
| queued/running 恢复 | PARTIAL | running 节点转 failed 并有 system 日志；同一 fixture 的 queued 节点保持 queued，违反要求 |
| retry 失败 Run | PASS（核心行为） | 返回 202；成功节点 `reused:true` 且复制 2 条日志，失败节点重置 pending |
| retry succeeded/cancelled | PASS | 两者均实测 `409 RUN_NOT_FAILED` |
| Last-Event-ID 同进程重放 | PASS（终态历史） | `Last-Event-ID: 1` 返回从事件 id 1 起的后续事件，data 带 `replay:true` |
| 活跃 SSE 与断开清理 | FAIL | 活跃连接触发 router 未定义 `subscribeManager`；不能验证正常实时订阅清理 |
| Windows 孙进程超时终止 | FAIL / 未完成 | 探针观察孙进程仍存在且 Run 仍 running；外层命令超时，最终状态未取得 |
| 10,000 条 / 2 MiB 日志上限 | 未验证 | 静态代码实现存在，未取得黑盒上限结果 |
| 持久化写故障停止派发 | 未验证 | 静态控制流显示不满足；未进行存储故障注入 |
| API 字段逐项匹配 | PARTIAL | 静态核对主要字段；确认 SSE 运行期和缺失 Run 响应存在契约问题 |

实际 `npm test` 输出摘要：

```text
✔ acceptance 1 and 9: serves API and static dashboard without dependencies
✔ acceptance 2: rejects invalid DAGs and keeps valid topological order stable
✔ acceptance 3: respects concurrency and waits for all dependencies
✔ acceptance 4: records nonzero failure, timeout, startup errors, and retries
✔ acceptance 5: cancellation is idempotent and leaves no running nodes
✔ acceptance 6: retry creates a run, reuses successes, and leaves original immutable
✔ acceptance 7: preserves UTF-8 logs and sends snapshot before SSE increment
✔ acceptance 8: persists runs across restart and exposes complete JSON records
ℹ tests 8
ℹ pass 8
ℹ fail 0
ℹ duration_ms 3324.4574
```

黑盒探测脚本写在系统临时目录，运行后删除；临时数据目录在正常完成的脚本中通过 `finally` 删除。超时探针被外层执行器终止后，已按发现 PID 清理可能遗留的 shell/孙进程，并复查无 `src/server.js` 或测试长休眠子进程残留。