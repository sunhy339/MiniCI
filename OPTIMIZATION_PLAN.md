# MiniCI 优化方案（技术裁决版）

> 面向实现工程师 `gpt-6.2-sol`。本方案以 `DESIGN.md` 为契约基线，对 `AGY_AUDIT.md` 逐类裁决。目标是最小改动修正正确性、安全与高频路径，不引入依赖、不改 API/SSE 数据契约。实现阶段不得修改 `DESIGN.md`、`package.json` 或 `examples/`；现有 19 个测试必须原样通过。下列文件是后续实现目标，不是本阶段改动范围。

## 1. 总体裁决与优先级

| 审查项 | 裁决 | 技术决策 |
|---|---|---|
| P0-1 日志换行、节点状态色 | **采纳 / P0 必做** | 纯 UI 缺陷，零契约风险。 |
| P0-2 SSE 前端重绘、日志重复、展开态丢失 | **采纳 / P0 必做** | 日志按 `seq` 幂等消费，事件局部更新；保留原生 EventSource 和接口。 |
| P0-3 Run 双写与日志 I/O 风暴 | **采纳 / P0 必做** | 状态/终态同步持久化；普通日志 50ms 合批，任何 flush 错误必须传播并熔断，不得静默丢失。 |
| P0-4 日志落盘失败后的 Promise 挂起/熔断 | **采纳 / P0 必做** | 串行日志回调链、单次 settle、持久化故障取消其它执行节点并结束 Run。 |
| P0-5 retry 快照与日志元数据 | **采纳 / P0 必做** | 新 Run 完全依据旧快照创建，保留复用日志序号语义和截断标志。 |
| P1-1 前端 CRUD 与交互状态 | **采纳 / P1 建议做** | 补删除、草稿/请求态、防乱序和独立反馈，不改变 API。 |
| P1-2 DAG 连线重排 | **采纳 / P1 建议做** | ResizeObserver + rAF 合批 + 贝塞尔路径；仅增强展示。 |
| P1-3 宽日志检查面板 | **采纳 / P1 建议做（收敛范围）** | 优先交付全宽节点日志、stream 色彩、元信息、自动滚底、复制；关键字过滤可做，暂不做多维过滤/复杂交互。 |
| P1-4 SSE 缓存/快照 ID/背压 | **采纳 / P1 建议做** | Broker 不重复存历史；快照不伪造未来 ID；心跳不绕过背压。连接上限采用保守可配置常量或仅单 Run 上限。 |
| P1-5 Host/Origin 与路由校验 | **采纳 / P0 必做（安全）** | Host 与写请求 Origin 校验、精确路由/方法边界；拒绝不可信请求后才读 body/执行动作。 |
| P1-6 取消/终止边界 | **采纳 / P1 建议做** | 修复全成功竞态、已退出进程取消误判、创建失败脏内存及终止等待无界。避免引入平台相关过度抽象。 |
| P2-1 全量 Run 内存 LRU/懒加载 | **延后** | 需重构同步/异步查询与恢复模型，改变 `getRun` 行为和测试面；先去除 SSE 重复缓存，收集真实规模数据后再做。单机轻量定位下收益未证明。 |
| P2-2 SIGINT/SIGTERM 优雅关闭 | **延后** | 有价值但不是当前主要正确性路径；涉及 CLI 生命周期和 Windows 信号差异。独立排期，不能挤占日志/安全 P0。 |
| P2-3 杂项契约与清理 | **部分采纳 / P1 建议做；其余延后** | 坏 JSON 错误附文件路径是 DESIGN 明确契约，纳入 P1；env key、配置严格解析、DAG 排序、死代码清理延后，除非实现中碰到对应文件且无额外行为变化。 |

### 执行顺序

1. 安全路由（P1-5 提升 P0）与 `retryRun` 快照正确性（P0-5）。
2. 日志持久化/熔断闭环（P0-3、P0-4），先写回归测试再改实现，避免合批把错误吞掉。
3. 前端幂等增量渲染与基础可读性（P0-1、P0-2）。
4. SSE 内存/重放、取消竞态（P1-4、P1-6）。
5. 前端 CRUD、连线及日志检查面板（P1-1 至 P1-3）。
6. 坏 JSON 路径诊断；全量测试与边界验证。

## 2. 采纳项精确改动清单

### 2.1 P0-1：日志与状态色

**目标：** `src/public/app.js`、`src/public/styles.css`。

- 渲染日志文本时至少以 `\n` 分隔记录；`process-runner.js` 仍按现状输出不带行尾换行的 `log.text`，不得为前端显示去改变持久化/API 格式。
- 节点 class 统一为 `node status-${node.status}`；CSS 中五种节点状态选择器与之完全一致，补 `.status-pending` badge 和 pending 左边框。保留状态文字，不以颜色作为唯一表达。
- 日志内容继续通过 `textContent` 或既有 HTML escape 输出，不能将命令/日志拼进未转义 HTML。

### 2.2 P0-2：前端 SSE 增量、去重与状态保留

**目标：** `src/public/app.js`（若需挂载面板结构再改 `src/public/index.html` / `styles.css`）。

- state 增加 `openNodes`、`selectedNodeId`、当前 `selectRunToken`；每次选择 Run 先递增 token，详情 GET 返回后若 token 已过期则丢弃，防止旧响应覆盖新选择。
- 初次 `selectRun` 以 API 完整日志初始化每个节点的已见 `seq`（集合或严格单调 max；若日志可截断/乱序，使用集合更稳妥），然后只渲染一次 DAG 骨架。EventSource 连接仍按既有 API，不要求修改事件 schema。
- `node_log` 仅读取 `nodeId/seq/timestamp/stream/text`，禁止 `Object.assign(node,data)` 把 `runId`、`replay` 等协议字段污染节点。按 `seq` 去重；新日志有序追加到节点数据和相应 DOM，不重建整个 DAG/Run 列表。批量 DOM append 可用一帧一个 `DocumentFragment` / rAF 队列。
- `node_status` 只更新对应节点状态 class、badge、attempt、error、exitCode/reused；`run_status` 和 `run_done` 更新 Run、Run 列表对应摘要状态。每条日志不得触发 `renderRuns()`。
- 节点展开/折叠写入 `openNodes`；任何因必要状态重绘发生的骨架替换均恢复展开状态。日志容器滚动位置保持；后续宽面板启用时，仅当用户原本接近底部才自动滚底。
- 收到 `run_done` 后关闭当前 source 并更新连接文字；绑定的 source 必须与当前 run/token 一致，防止旧 Run 事件串台。

### 2.3 P0-3：单写路径与 50ms 日志合批

**目标：** `src/engine/run-manager.js`、`src/storage/json-store.js`，配合 `src/engine/scheduler.js`（节点收尾/关键状态调用）。

- 先梳理每个持久化调用点，消除 `persist()` 后紧接着 `emit()`（而 emit 又 persist）造成的重复全量写。每个逻辑事件只能有一个权威持久化路径，避免“删双写”后留下只有广播没有落盘的路径。
- 每个 Run 维护一个串行写盘队列/dirty 状态和最多一个 50ms timer。`node_log` 更新内存并入 SSE 之前，允许短暂合批，但需明确边界：其对应事件先进入有界内存事件历史；timer 到期执行一次串行持久化后再广播批次内事件。不要对每条日志单独全量 stringify/write。
- `run_status`、`node_status`、`run_done`、创建 Run、取消以及节点 attempt 结束均要求立即 flush：先等待该 Run 之前排队的日志 flush，再保存状态快照，再广播该状态/终态。节点日志队列必须在节点结束状态落盘前 drain，不能出现终态已保存但此前日志被晚写覆盖/遗失。
- 任一延迟 flush 失败必须 reject 其等待者，设置该 Run 的持久化故障并进入熔断；不能 catch 后当成功广播或静默继续。错误应令相关 `onLog` Promise reject，从而让 scheduler 得知故障。最终应尽最大努力持久化 failed 终态；若存储层持续故障，记录原始错误并通过内存订阅确保客户端收到终结信号。
- `persist(run)` 构造 API 兼容的持久化对象，不能直接序列化含 `_abort` 等内部对象；可直接构造普通对象后 stringify，不必先 `structuredClone` 再 stringify。紧凑 JSON 可采纳，但不是正确性前提。`json-store.js` rename 成功后用 `renamed` 标记，避免无意义 unlink；异常时仍清理 temp 并保留目标文件。
- 微批定时器在 flush/终态/失败时清理，写盘严格串行；同一 Run 多次 immediate flush 不得并行产生旧快照覆盖新快照。不要引入跨 Run 全局队列锁。

### 2.4 P0-4：日志回调失败与持久化熔断联动

**目标：** `src/engine/process-runner.js`、`src/engine/scheduler.js`、`src/engine/run-manager.js`。

- `process-runner` 删除随日志量无限增长的 `callbackPromises` 数组，改成按输出顺序推进的 `logChain`。必须在链的每个环节捕获 rejection 并保存第一个 `logError`，防止 unhandled rejection；close 后 drain 链，若日志持久化错误则返回/抛出可由 scheduler 捕获的失败，不允许 attempt Promise 永不 settle。
- 实现 `runAttempt` 单次 settle（settled guard）。`error`、`close`、termination、timeout 交错时只完成一次；spawn error 即使没有 close 也要有有限时间内的失败返回，且清除 timer/listener。不能因忽略 log error 而报告节点成功。
- scheduler 建内部 AbortController，并将外部取消信号单向联动。第一次 `onUpdate` 持久化错误时记录唯一 `persistenceError`、立即 abort 所有 active runner、停止派发新节点；等待子进程关闭后将非终态节点收敛为失败并使 Run 返回 failed。外部取消语义与存储熔断区分，不要把磁盘错误误报 cancelled。
- `failRun` 需尽力保存 failed Run；若正常 emit 无法持久化，至少向当前内存 subscribers 发送一次 `run_done`（事件 ID 使用现有单调序号，不制造冲突），并确保调用方不会因广播错误再次挂起。广播失败不覆盖根因。
- 修复并发度大于 1 的启动窗口：某个节点 running 状态持久化失败后不得再继续派发同轮新节点；dispatch 循环需观察熔断标记。

### 2.5 P0-5：失败续跑从原快照创建

**目标：** `src/engine/run-manager.js`。

- `createRun(pipelineId, { reuse, pipelineSnapshot }={})` 有快照参数时以其为唯一 pipeline 定义，不要求当前 pipeline Map 中还存在，也不允许混用最新定义；新 Run 的 `pipelineSnapshot` 深拷贝旧快照。
- `retryRun` 仅接受原 Run 为 failed，且每个节点状态属于 `succeeded|failed|skipped`；不满足时抛带 `409` 映射的冲突错误。保留已有 `NOTHING_TO_RETRY` 错误语义及 API code，检查顺序需避免改变现有测试的断言。
- 复用成功节点保留日志、attempt、exitCode、时间和 `reused:true`。初始化新 Run `_logSeq` 为复用日志中最大 seq；run-level `logsTruncated` 为所有复用节点截断标志的 OR。新节点日志 seq 必须在已复制日志的全局最大值之后递增，不能重复。
- 首次创建持久化失败时从 `this.runs` 回滚（这是 P1-6 交叉项），不返回 queued 成功响应。

### 2.6 P1-1：流水线删除与 UI 交互状态

**目标：** `src/public/index.html`、`src/public/app.js`、`src/public/styles.css`。

- 编辑器标题操作区新增删除按钮，调用既有 `DELETE /api/pipelines/:id`，二次确认；409 等错误展示在独立反馈区域，成功后刷新列表并清空/选择下一条。草稿态禁止删除、运行。
- 引入 `isDraft`，新建未保存 Pipeline 不可触发 Run；保存成功后退出 draft。保存成功提示使用 success 样式，错误提示保留 error 样式；运行操作错误不得覆盖 `run-summary`，使用独立 `run-error`。
- 保存/运行/删除/刷新按钮请求期间禁用并在 `finally` 恢复；不要堆叠多个相同请求。切换 Run 使用 token 防乱序。切换流水线是否提示未保存改动不作为阻塞项，可先在有编辑器 dirty 标志时给明确提示。
- 初始 GET 完成显示“服务已就绪”；EventSource open/error/终态分别反映连接状态；`beforeunload` 关闭 source。始终保留同源请求。

### 2.7 P1-2：DAG 连线

**目标：** `src/public/app.js`、`src/public/styles.css`。

- 为 DAG canvas 建立单一可清理的 `ResizeObserver`，尺寸变化通过 `requestAnimationFrame` 合并重绘；Run 切换/DOM 替换时 disconnect 旧 observer，避免 observer 泄漏。展开/折叠及节点状态布局变化同样请求重绘。
- 边改为 SVG `<path>`，以父节点底部和子节点顶部为端点，控制点沿纵向中点形成三次贝塞尔曲线；使用 SVG viewBox 与 canvas 实际内容尺寸，绘制前清空 path，不得通过 SVG 自身扩大测量宽度形成反复撑大。
- 依赖状态描边色可做轻量增强，但保证对比度且不增加节点数量时的重排成本。跨层连线端点不得穿过节点卡片；必要时控制点向左右绕行，不要求复杂避障引擎。

### 2.8 P1-3：全宽日志检查面板（范围受控）

**目标：** `src/public/index.html`、`src/public/app.js`、`src/public/styles.css`。

- 在 DAG 下提供固定全宽详情面板，选中节点后显示节点名、命令、状态、attempt、退出码、耗时、`reused` 标签及 `logsTruncated` 提示。避免把完整长日志塞入 220px 卡片；卡片保持简洁并可选择节点。
- 日志按现有 `seq` 顺序展示，stdout/stderr/system 以 class 着色；追加日志走 P0-2 增量路径。提供复制当前筛选结果、关键字过滤、自动滚底开关（底部附近才自动滚）。过滤只影响视图，不更改 `node.logs` 或 SSE 消费游标。
- 所有动态值使用 `textContent`/HTML escape；复制失败给用户反馈。键盘语义可在本次以 `button`/`tabindex` 做简易支持，不做完整无障碍重构。

### 2.9 P1-4：SSE 有界内存、快照 ID 与背压

**目标：** `src/api/sse.js`、`src/api/router.js`、必要时 `src/server.js`。

- RunManager 已持久化/保留事件历史；Broker 收敛为实时订阅分发，不再为所有历史 Run 额外永久保存 20,000 帧。若为测试/兼容暂留 broker history，必须设清晰上限并在 terminal run_done 后清理；优先使用前者，避免双份历史来源。
- 快照 fallback frame 使用 `snapshot.eventSeq` 当前最新序号，不使用 `after + 快照帧数量` 生成未来 ID。DESIGN 约定快照事件使用当前最新序号；快照多帧允许同一 id。后续实时事件由 RunManager 的真实 `eventSeq` 递增。若 eventSeq 缺失，使用已知最新历史 ID，不得虚构会超过下一个真实序号的 ID。
- 建立订阅和取快照的顺序需避免丢实时事件：先订阅缓冲实时帧、读取快照/历史、确定快照基线，再发送基线之后的实时增量；通过 ID 去重，避免快照与订阅窗口事件重复/倒序。保留现有 `replay` 字段语义以及历史完整时按原 ID 重放。
- 心跳用与 client 背压状态共用的安全写入方法；写入阻塞时跳过 ping，不进入无限队列。心跳 interval 在 cleanup 时 clear，并调用 `.unref?.()`。检查 `destroyed/writableEnded`。
- 连接数上限可采纳单 Run 50 个的简单保护，超出返回 503；必须在发送 SSE headers 前计数并在 close/异常时释放。若实现复杂度会危及清理正确性，本期只做单 Run 上限，不做跨进程/用户限额。

### 2.10 P1-5：本地服务安全与严格 API 路由

**目标：** `src/api/router.js`（仅在需要返回之前设置状态码时可辅助 `src/server.js`）。

- API 请求入口校验 `Host`：只接受绑定本地服务的 `127.0.0.1`、`localhost`（及明确支持的 IPv6 loopback 若 server 支持），可带合法端口；拒绝任意外部 hostname / DNS rebinding Host，返回结构化 403。不要仅按 `hostname.endsWith('localhost')` 放行。测试使用真实 Host 头确认。
- 对 `POST/PUT/DELETE`：若有 `Origin`，解析并要求其 host/port 与允许的本地 Host 同源；非法或跨源返回 403。无 Origin 的本地 CLI/自动化请求仍可用（不要误伤 Node fetch/现有 19 测试）。Host 校验仍是首要防线。写请求验证在 body 解析和 manager 调用之前。
- 精确匹配路径段数和 method：pipeline collection 只允许 `GET`；`/api/pipelines/:id` 只允许 GET/PUT/DELETE；`/api/pipelines/:id/runs` 只允许 POST；run collection 只允许 GET；`/api/runs/:id` 只允许 GET；`/events` 只允许 GET；`cancel|retry` 只允许 POST。多余段返回 404；已知资源路径不支持 method 返回 405，并可设置 `Allow`。确保 `/api/pipelines/x/extra` 不再命中 Pipeline GET。
- `runs/:id` 使用与 pipeline 一致的 ID 正则。静态路由只允许 GET/HEAD，HEAD 不发送 body；映射已知 MIME（html/css/js/json/svg/ico/png），未知扩展返回 404 或 `application/octet-stream`，不得默认标成 JS。`Content-Length` 超 1 MiB 可提前 413，保留流式实际长度保护。
- 维持统一错误 JSON 外形 `{error:{code,message,...}}`；403 使用 `FORBIDDEN`，405 使用 `METHOD_NOT_ALLOWED`，不改变已有成功响应结构。

### 2.11 P1-6：取消竞态和资源边界

**目标：** `src/engine/scheduler.js`、`src/engine/process-runner.js`、`src/engine/run-manager.js`。

- Scheduler 结束判定先看持久化错误；若无存储错误且全部节点成功，Run 必须成功，即使外部 abort 恰在循环完成后到达。仅存在取消节点/尚未完成任务时才为 cancelled。
- ProcessRunner abort handler 在 child 已有 `exitCode` 或 `signalCode` 时不把已自然完成的任务改成 cancelled；竞争语义遵循 DESIGN“先处理的终态事件为准”。清理 abort listener 与 timeout。
- `terminate()` 的 taskkill 和 close 等待都必须有有限兜底（例如 5s），超时不使 Promise 永久挂起；Windows 仍先 taskkill `/T /F` 并 child.kill 兜底。非 Windows 仅在采用 `detached:true` 时按负 PID 发进程组信号，勿在 Windows 启用 detached；平台分支需单测/可注入，不要误杀其他进程。
- `createRun` 写盘失败删除内存 Run，且清理该 Run 的 timer/subscriber 状态；不广播 queued 成功。Queued cancel 并发要幂等：保留一个进行中的 cancel Promise 或让重复请求返回同一取消结果，不能在已进入取消流程时提前产生 RUN_TERMINAL；仍保持 DESIGN 对已终态 Run 的 409 约定。
- Scheduler 预建 `nodeById` Map 做依赖查询，避免每轮 `nodes.find`；这是简单局部改动，不改变原始节点稳定顺序。

### 2.12 P2-3 中采纳：坏 JSON 文件路径

**目标：** `src/storage/json-store.js`。

- `load(id)` 对 `JSON.parse` SyntaxError 添加目标文件绝对路径并保留 `cause`（Node 20 支持 Error cause），再抛出；不得静默重置。其他 P2-3（环境变量命名、配置正则、拓扑排序等）本期不展开，以免顺手修改改变输入兼容性。

## 3. 延后/不做项的理由与再评估条件

- **RunManager 全历史对象 LRU（P2-1）：** 当前所有 Run 启动即加载，长时间累积确有潜在内存问题；但改成按需异步读取会改变 `getRun/listRuns/init/eventsSince` 的架构边界，并需处理磁盘快照、事件历史、删除/恢复一致性。先清理 Broker 重复缓存。后续在实测长期运行内存或有明确保留策略后，单独定义“历史列表摘要常驻、详情懒加载”的契约和迁移测试。
- **Graceful shutdown（P2-2）：** 建议下一阶段单独做。需确定 SIGINT/SIGTERM 与 active Run cancel 的超时、退出码、正在写盘/HTTP keep-alive/SSE 的处理顺序；本期不只加 signal handler 伪装完成。
- **env key 校验、配置正则、拓扑顺序与死代码（P2-3 余项）：** 这些可各自成小改动，但可能影响用户现有配置或导出函数排序行为；本轮避免扩大范围。死代码可在触及文件时清理，但不以此为交付项。
- **非必要过度设计：** 不加第三方库、前端框架、通用事件总线、数据库、通用重试队列、复杂 SVG 避障、跨用户连接配额或 SSE 新协议字段；不改变 API 路径、HTTP 成功状态、SSE 事件类型/数据字段。

## 4. 回归测试与验收

### 4.1 必须保留的基线

- 不修改或删除现有 `src/test/acceptance.test.js`、`src/test/p1-regression.test.js` 中 19 个既有用例的语义；实现后首先执行 `npm test`，原 19 项全绿。
- 不将日志行尾 `\n` 写入后端 log item；现有 persisted log `text === 'persisted'` 必须继续成立。
- 保持现有 API/SSE 事件字段、路径和状态码契约；只有明确收紧的错误路径新增 403/405/404 测试。

### 4.2 新增回归用例（建议按模块分组）

1. **重试快照：** 创建失败 Run，修改或删除 pipeline，再 retry；断言 202、新 Run 的 snapshot 等于旧 snapshot、命令使用旧定义，成功节点 `reused`；复用日志 seq 后追加日志全局递增且无重复，logsTruncated 保留；非法旧节点状态返回 409。
2. **写盘合批与顺序：** 注入可计数 Store，单节点输出 1,000 行；断言日志完整且有序，写盘次数显著低于日志数（建议阈值低于 1/10），状态/终态事件广播时对应状态已可从 Store 读到，节点结束前所有日志均可恢复。
3. **日志持久化失败：** 第三次 log flush 拒绝；监听 `unhandledRejection` 或确保测试进程无未处理拒绝；assert 在跑子进程 abort/关闭，active Promise settle，Run 最终 failed，后续节点不派发，subscriber 收到一次 `run_done`。需分别覆盖并发度 1 和 >1 的已派发节点。
4. **ProcessRunner settle：** 模拟 onLog reject、spawn error 无 close、timeout 与 abort 竞态；所有 Promise 在超时界内 settle 一次，timer/listener 清理，日志错误不得变成功。
5. **前端日志/增量：** Node 无浏览器环境的单元测试可将 DOM 更新逻辑提取为原生可测函数；或增加轻量浏览器 smoke。验证换行、状态 class、相同 seq 重放只出现一次、事件不污染 node、日志事件不触发全量 render、展开态和滚动位置保留、切 Run 旧响应被 token 丢弃。
6. **SSE 截断重连：** 构造事件历史超过 2,000 并使用旧 Last-Event-ID；快照帧 ID 不大于当前 `eventSeq`，后续实时帧继续真实递增；再次重连不跳过未来事件。覆盖 subscribe/快照窗口内到达的实时事件无丢失/重复。
7. **SSE 内存/背压：** 大量不同 Run 发布后 Broker 不永久保留全量历史；背压时 heartbeat 不直接写入、不增长队列，drain 后正常事件继续；超连接上限返回 503 且 close 后计数释放。
8. **安全与路由：** 非法 Host、跨站 Origin 的写请求为 403 且 manager 未调用；本地合法 Host 与无 Origin 自动化请求仍成功；多余路径段 404；`POST /`、不支持 API method 为 405；`HEAD` 静态返回同状态/headers、空 body；超 Content-Length 快速 413。
9. **取消与创建回滚：** 全部节点已成功后 abort 不改成功 Run；自然退出 0 后紧随 cancel 保留成功；queued 并发 cancel 幂等；首次 Run 持久化失败后 Map 中不存在 Run；进程终止等待不会无限挂起。
10. **坏 JSON：** 写入畸形 JSON 后 load/init 报错包含具体文件路径，原文件不被覆盖。
11. **UI P1：** Pipeline 删除成功刷新列表；运行中 Pipeline 删除仍呈现既有 409；草稿不可触发；按钮状态在成功/失败后恢复；独立提示区不覆盖 Run 摘要；resize/展开折叠后连线跟随节点；日志面板复制/过滤/自动滚底和截断提示可用。

### 4.3 最终验收门槛

- `npm test`：原 19 项 + 新增项全部通过；Node >=20，无新增依赖。
- 对 1,000 行日志执行实测，记录写盘计数与总耗时；不得因合批丢日志或改变日志顺序。
- 至少运行一次真实 HTTP/SSE smoke：写请求 Host/Origin 安全校验、历史截断重连、终态 `run_done` 收尾均验证。
- 浏览器运行验证：控制台无未处理异常；实时日志不整页重绘，展开态不丢；窄屏/Resize DAG 连线位置正确。
- 修改必须限制在 `src/` 的必要实现/测试文件。不得变更 `DESIGN.md`、`package.json`、`examples/`；此方案文件也不要求更新其他文档。

## 5. 实现风险提醒

1. 50ms 合批与“状态变化先落盘再广播”并不矛盾，但需要先 drain 日志 flush，再落盘状态，然后才发布状态事件。不能把所有 event 简单延迟，也不能先广播再赌写盘成功。
2. SSE fallback 快照可能包含多帧同一最新 ID，这是 DESIGN 的快照语义；客户端日志去重靠 `node_log.data.seq`，不能假设 SSE frame id 对每个快照唯一。
3. `run_done` 在存储不可用时仍要尽力发给现有内存连接，但不能伪装持久化成功。错误路径保留 failed 状态和根因，通知与持久化职责分开。
4. `Host`/`Origin` 校验需允许实际绑定地址的本地访问及无 Origin CLI 请求；对任意 `*.localhost` 或任意 Host 放行会失去 DNS rebinding 防护。
5. 需要按小步提交并在每一块跑测试；前端增量 DOM 和持久化合批都是容易引入隐性回归的重点，禁止仅凭静态审查验收。
