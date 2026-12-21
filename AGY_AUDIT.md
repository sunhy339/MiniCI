# MiniCI 全栈架构与体验深度审查报告（Antigravity Audit）

> 审查基准：`DESIGN.md`、`src/` 全部前后端源码、`examples/` 及 `src/test/` 现有 19 项测试。  
> 审查原则：严守 MiniCI **「零第三方依赖、纯 Node ESM + 原生 HTML/CSS/JS、单机轻量、代码简洁克制」** 的定位，所有建议均以最小改动换取最大稳定性与体验收益，且严格兼容现有 API 契约与测试断言。

---

## 执行摘要

MiniCI 的整体分层相当清爽（`domain` / `engine` / `storage` / `api` / `public` 职责边界清晰，全项目约 1,000 行源码实现了 DAG 调度、重试、超时杀进程树、断点续跑、崩溃恢复与 SSE 推送）。但在真实使用与高压/边界场景下，前后端仍存在一批**高感知体验缺陷**和**高危性能/正确性隐患**：

- **前端（最直观的体验短板）**：日志拼接缺少换行导致多行输出糊成一团；节点 CSS 类名与样式选择器不匹配导致状态色条完全失效；每条 SSE 日志触发全量 `innerHTML` 重绘，导致展开中的日志面板瞬间折叠、日志重复叠加且主线程卡顿；节点展开或窗口缩放后 SVG 连线错位；后端已有删除接口但前端无入口。
- **后端（最隐蔽的稳定性与性能瓶颈）**：每输出 1 行日志触发 **2 次全量 JSON 序列化 + 原子写盘**，高频输出下直接引发磁盘 I/O 风暴；日志持久化失败会触发未捕获的 `Promise.all` 拒绝，导致节点 Promise 永久挂起；`retryRun` 未读取原 Run 的 `pipelineSnapshot` 违反设计契约；`SseBroker.runs` 缓存从未清理且 `RunManager.runs` 无淘汰机制，长时运行必然内存泄漏；缺少对本地命令执行器最基本的 `Host`/`Origin` 防跨站保护。

---

## 一、前端交互、渲染性能与视觉体验深度审查

### 1.1 日志拼接缺失换行符，多行输出完全不可读（P0）
- **位置**：`src/public/app.js:61`（对照 `src/engine/process-runner.js:67-69`）
- **现状问题**：
  - 后端 `process-runner.js:67-69` 通过 `pending[stream].split(/\r?\n/)` 切分输出，`log.text` 中**不包含换行符**（且 `src/test/acceptance.test.js:274` 明确断言 `logs[0].text === 'persisted'`，因此后端应保持不带 `\n`）。
  - 前端 `app.js:61` 却写成：
    ```js
    const logs = (node.logs ?? []).map((log) => `[${log.stream}] ${log.text}`).join('');
    ```
  - 所有 stdout/stderr/system 日志被无间隔首尾拼接成单行，例如 `[stdout] 检查完成[system] attempt 1 exited with code 0`，几乎无法阅读。
- **改进方案**：改为 `.join('\n')`；更进一步，用独立行元素或 `DocumentFragment` 渲染每条日志，区分 `stdout` / `stderr` / `system` 样式。

### 1.2 DAG 节点左边框状态色 CSS 选择器写错，完全未生效（P0）
- **位置**：`src/public/app.js:61` vs `src/public/styles.css:29`、`src/public/styles.css:19`
- **现状问题**：
  - `app.js:61` 渲染的节点类名为 `<article class="node ${node.status}">`（即 `.node.succeeded` / `.node.failed` / `.node.running`）。
  - `styles.css:29` 写的却是 `.node.status-succeeded`、`.node.status-failed`、`.node.status-running`、`.node.status-skipped`、`.node.status-cancelled`。
  - 选择器完全不命中！所有 DAG 节点卡片左侧 4px 状态条永远停留在默认灰色 `#6b7280`。
  - 同时 `styles.css:19` 缺少 `.status-pending` 样式，`pending` 状态徽章无背景色与对比度。
- **改进方案**：将 `app.js:61` 改为 `class="node status-${node.status}"`（或同步修正 CSS 选择器），并补充 `.status-pending { color: #cbd5e1; background: #1e293b; }` 与 `.node.status-pending` 边框色。

### 1.3 SSE 每条事件全量 `innerHTML` 重绘：展开态丢失、日志重复、主线程卡顿（P0）
- **位置**：`src/public/app.js:61-63`、`src/public/app.js:101-119`
- **现状问题（四个痛点叠加）**：
  1. **展开态丢失**：`renderRun()` 每次用 `innerHTML` 重建整个 `#dag`，未在 `state` 中记录已展开节点 ID（如 `state.openNodes = new Set()`）。用户点开运行中节点看日志，下一条日志到来后立即折叠，根本没法实时追踪日志。
  2. **历史日志重复累加**：`selectRun()`（`app.js:101-104`）先通过 `GET /api/runs/:id` 拉取含完整历史日志的 `state.run`，随后调用 `connectEvents(id)` 订阅 SSE（未携带已消费序号/未去重）。`app.js:114` 收到 `node_log` 无条件 `(node.logs ??= []).push(data)`；服务端发快照或断线重连 `replay: true` 时，同一条日志（相同 `seq`）会被重复追加多次！
  3. **高频全量 DOM 重建与强制回流**：`app.js:115` 在**每一条 `node_log` 到达时**同步调用 `renderRun(); renderRuns();`，触发：全量销毁/重建 DAG DOM → 重绑事件 → `drawDagEdges` 批量读取 `getBoundingClientRect()` 强制同步布局回流 → 重绘左侧/上方 Run 列表。日志输出稍快就会掉帧卡死，且日志滚动条每次归零。
  4. **列表状态不同步 & 对象字段污染**：`app.js:112` 仅更新了 `state.run.status`，未同步更新 `state.runs` 中对应项，导致 `renderRuns()` 白白重绘却不更新状态；`app.js:113` 直接 `Object.assign(node, data)` 将 SSE 协议字段 `runId`/`nodeId`/`timestamp`/`replay` 混入 `node`。
- **改进方案**：
  - 引入 `state.openNodes = new Set()` 与每节点已接收日志去重集合（按 `log.seq` 去重，若收到 `replay: true` 的首个 `run_status` 可重置对应视图缓冲或按 `seq` 过滤）。
  - **增量更新 DOM**：`selectRun` 时渲染一次 DAG 骨架；SSE `node_log` 仅向对应节点的 `<pre class="logs">` 追加新行（并用 `requestAnimationFrame` 合批渲染），`node_status` 仅局部更新该节点卡片的 class、状态徽章、attempt、error；仅在 `run_status` / `run_done` 时同步更新 `state.runs` 对应项的 `status` 并局部更新该行。

### 1.4 节点展开日志与窗口 Resize 后 SVG 连线错位、跨层连线穿模（P1）
- **位置**：`src/public/app.js:62-90`、`src/public/styles.css:24-27`
- **现状问题**：
  - `drawDagEdges()` 仅在 `renderRun()` 后调用一次（`app.js:63`）。点击节点切换 `.open`（`app.js:62`）使该层高度剧增（最多 +170px），但未触发 `drawDagEdges()`，下方所有连线立即错位、悬空或刺穿卡片。
  - 浏览器窗口 resize 或窄屏切换布局时，无 `ResizeObserver` / `resize` 重绘，连线同样错位。
  - 使用直线 `<line>`（`app.js:80`），当存在跨层依赖（例如 Layer 0 → Layer 2）时，直线会直接横穿中间层的节点卡片。
  - `svg.setAttribute('width', String(canvas.scrollWidth))` 在容器变窄后可能撑大 `scrollWidth` 造成无法收缩。
- **改进方案**：
  - 在 `.dag-canvas` 上绑定 `ResizeObserver`（或 `requestAnimationFrame` 防抖的 `redrawEdges`），在节点展开/折叠、字体或容器尺寸变化时自动重绘；重绘前先将 `svg` 宽高清零或用 `offsetWidth`/`offsetHeight` 避免反撑布局。
  - 将 `<line>` 升级为三次贝塞尔曲线 `<path d="M x1,y1 C x1,midY x2,midY x2,y2" fill="none">`，观感更接近专业 CI 工具（GitHub Actions / GitLab CI），且可按父节点状态着微弱语义色（成功绿/失败红/跳过灰）。

### 1.5 缺失流水线删除入口、连接态与提示反馈失真、按钮防抖与未保存保护缺失（P1）
- **位置**：`src/public/index.html:10-16`、`src/public/app.js:4,19,29,108,116,120-144`
- **现状问题**：
  1. **缺少删除入口**：后端已完整实现 `DELETE /api/pipelines/:id`（含 `409 PIPELINE_IN_USE` 保护，`src/api/router.js:152-156`），但前端无任何删除按钮。
  2. **成功提示标红**：`app.js:125` 保存成功后调用 `setError('已保存')`，显示在红色 `.error` 区域，极易误解为出错。
  3. **连接状态永不更新**：`index.html:10` 默认显示“正在连接”；初始 `loadPipelines/loadRuns` 成功后（`app.js:144`）从未更新它，页面一直显示“正在连接”；`run_done` 关闭 `EventSource` 后（`app.js:116`）仍显示“实时连接”。
  4. **运行操作错误覆盖摘要**：`app.js:135` 失败时执行 `$('run-summary').textContent = error.message`，直接抹掉当前 Run 名称与状态，且一旦有 SSE 事件就会立刻被覆盖消失。
  5. **按钮防连点与新建态漏洞**：点击“新建”（`app.js:140`）立即把未保存的草稿写入 `state.pipeline`，导致“触发运行”按钮直接可用（`app.js:29`），点击后报 `404 Pipeline not found`；“保存”、“触发运行”、“刷新”请求期间均未禁用按钮，连点会重复发请求；切换流水线不提示未保存修改。
  6. **异步切换 Run 竞态**：`selectRun`（`app.js:101-104`）未记录请求序号（token），快速先后点击 Run A 和 Run B，若 A 响应晚于 B，界面会错乱渲染 A 并连接 A 的 SSE。
- **改进方案**：
  - 编辑器标题栏增加“删除”按钮（带 `confirm()` 二次确认，禁用态判断草稿/请求中），草稿态使用 `state.isDraft = true` 禁用“触发运行”与“删除”。
  - 区分 `.notice.is-error` / `.notice.is-success` 反馈样式，并为运行详情区增加独立的 `#run-error` 提示条，不再覆写 `#run-summary`。
  - 为 `savePipeline`、`runPipeline`、`deletePipeline` 增加按钮 loading 禁用态；为 `selectRun` 引入递增 `selectRunToken` 丢弃过期响应；初始加载成功后将 `#connection` 置为“服务已就绪”，`run_done` 后置回“已就绪（运行结束）”；注册 `beforeunload` 关闭 `state.source`。

### 1.6 节点日志可读性与实用交互不足（P1 / P2）
- **位置**：`src/public/app.js:61`、`src/public/styles.css:27-30`
- **现状问题**：
  - **220px 卡片塞日志过于局促**：`styles.css:27` 固定列宽 `220px`，长命令行或报错堆栈在窄框内疯狂折行。
  - **缺自动滚底（Sticky Auto-Scroll）**：运行中节点输出新日志时无法自动跟随底部，且缺乏“复制日志”与“按关键字/仅 stderr 过滤”能力。
  - **关键元信息缺失**：未展示 `reused` 标记（续跑时无法直观区分哪些节点被复用）、节点/Run 耗时（`finishedAt - startedAt`）、退出码 `exitCode`，以及后端已提供的 `logsTruncated` 截断提示。
  - **键盘无障碍缺失**：`pipeline-item`、`run-item`、`.node` 都是 `div`/`article` 绑定 `click`，无 `tabindex` / `button` 语义。
- **改进方案**：
  - 保留点击节点高亮选中（或展开）的同时，在 `#dag` 下方增加**全宽日志检查面板**（展示当前选中节点的命令、退出码、耗时、是否复用、`logsTruncated` 警告、过滤框、一键复制按钮、自动滚底开关，并对 `stderr` 红色、`system` 灰蓝色着色）。
  - 卡片本身保持精简清爽（名称、状态徽章、耗时、尝试次数、`复用` 标签、简短错误摘要），避免节点卡片高度剧烈跳动影响整个 DAG 构图。

---

## 二、后端健壮性、性能与边界条件深度审查

### 2.1 高频日志双写 I/O 风暴：每条日志触发 2 次全量 JSON 写盘 + 无效 unlink（P0）
- **位置**：`src/engine/run-manager.js:106-107, 118-120, 126-127, 130-143, 169-177`、`src/storage/json-store.js:24-26`
- **现状问题**：
  1. **每次状态变更与每条日志落盘 2 次**：`run-manager.js:118-120` 在 `onUpdate` 中先 `await this.persist(run)`，紧接着调用 `await this.emit(...)`，而 `emit()`（`run-manager.js:141`）内部**又调用了一次 `await this.persist(run)`**！`createRun`、`startRun`、`cancelRun` 同样存在双写。
  2. **全量深拷贝 + 2 空格缩进 + 日志正文双倍存储**：`persist(run)` 每次执行 `publicRun(run)` 对所有节点的全部 `logs` 做 `structuredClone`，再额外把 `run._events.slice(-2000)`（里面包含重复的 `node_log` 文本！）一并写入同一个 JSON 文件，且用 `JSON.stringify(value, null, 2)` 格式化。
  3. **阻塞节点结束**：`process-runner.js:84` 的 `Promise.all(callbackPromises)` 会等待每一条 `onLog` 完成。在 Windows NTFS + Defender 下，若某任务 1 秒输出 1,000 行日志，会排队执行 **2,000 次**整文件 `writeFile + rename + unlink`，可将 1 秒命令拖慢至数十秒甚至阻塞整个事件循环。
  4. **热路径多余系统调用**：`json-store.js:25-26` 在 `fs.rename(tmp, target)` 成功后，`finally` 仍无条件执行 `fs.unlink(tmp)` 并依赖捕获 `ENOENT`。
- **改进方案**：
  - **立即消除双写**：统一只在 `emit()`（或专门的 `schedulePersist`）中触发持久化，删掉 `createRun` / `onUpdate` / `startRun` / `cancelRun` 中紧邻 `emit` 之前的重复 `persist()`。
  - **日志写盘微批合并（Dirty-Flag Coalescing）**：为每个 Run 维护一个持久化节流器——`node_log` 事件仅标记 `dirty = true` 并在 50–100ms 内合并为一次异步落盘；而关键状态变更（`run_status`、`node_status`、`run_done`）以及节点退出前强制立即 flush。这样既满足“状态变化先落盘再广播”与崩溃恢复语义，又能把高频日志的磁盘 I/O 降低 **95%–99%**。
  - **去掉无谓开销**：`persist` 直接构造快照序列化（`JSON.stringify` 本身同步消费对象，无需先 `structuredClone` 再 stringify）；Run 文件去掉 2 空格缩进（减少 ~35% 体积与 CPU）；`json-store.js` 用 `let renamed = false` 标志仅在未 rename 成功时清理 `.tmp`。

### 2.2 日志持久化失败导致未捕获 Promise 拒绝与节点永久挂起（P0）
- **位置**：`src/engine/process-runner.js:49, 54, 72, 75, 82, 84`、`src/engine/scheduler.js:50-71`
- **现状问题**：
  1. **UnhandledPromiseRejection + 永久挂起**：`process-runner.js:84` 写法为 `Promise.all(callbackPromises).then(() => resolve(result))`，**完全没有 `.catch()`**！一旦节点开始运行后某次 `onLog` 持久化失败（如磁盘满/权限错误），`callbackPromises` 中出现 rejected Promise → `Promise.all` reject → 既产生未捕获异常（Node 20 默认可导致进程崩溃），又使 `runAttempt` 返回的 Promise **永远不 resolve 也不 reject**，并发槽永久锁死！（这也对应 `REVIEW_REPORT.md` 提到的 P1.4 覆盖盲区。）
  2. **`callbackPromises` 数组无限累积**：长跑任务若产生数十万行日志，即便 `scheduler.js` 将 `record.logs` 截断在 10,000 条，`callbackPromises` 仍持有全部数十万个 Promise 引用直到进程退出。
  3. **异步 `spawn` 错误不触发 `close` 风险**：`process-runner.js:75` 的 `child.on('error')` 只记 log 不 settle Promise；若 `spawn` 异步报 `ENOENT` 且不触发 `close`，节点永远挂起。
  4. **持久化熔断未中断在跑节点**：`scheduler.js:62-71` 触发 `this.persistenceError` 时，没有通过内部 `AbortController` 终止已经在运行的 `active` 节点，而是死等它们跑完（可能长达数分钟），且同一轮同步 `for` 循环中，并发度 > 1 时会在首个节点 `await this.update` 失败前就把后续节点同步派发出去。
  5. **熔断失败未广播 `run_done`**：`run-manager.js:144-156` 的 `failRun()` 不向 SSE 订阅者发送 `run_done`，前端连接会永远悬挂。
- **改进方案**：
  - 在 `process-runner.js` 中用串行链 `let logChain = Promise.resolve()` 替代 `callbackPromises` 数组（彻底消除内存累积，并保证日志顺序），链上捕获错误记录 `logError` 而不泄漏未处理拒绝；`close` 后 `await logChain`，若存在 `logError` 则透传失败或结束 attempt；在 `child.on('error')` 补齐兜底 settle 逻辑。
  - `scheduler.js` 维护内部 `runController = new AbortController()`（链接外部 `signal`），一旦出现 `this.persistenceError` 立即 `runController.abort()` 终止其他在跑节点；`failRun` 中尝试向内存订阅者广播 `run_done`。

### 2.3 `retryRun` 违背设计契约：未读取 `pipelineSnapshot`，删/改流水线后行为错误（P0）
- **位置**：`src/engine/run-manager.js:101-110, 180-187`
- **现状问题**：
  1. `DESIGN.md` 第 2.3 节明确约定：“失败续跑 `POST /api/runs/:id/retry` 创建新 Run，**读取原 Run 的 pipeline 快照**”。
  2. 但 `run-manager.js:186` 调用 `this.createRun(old.pipelineId, { reuse })`，而 `createRun`（第 102 行）查的是 `this.pipelines.get(pipelineId)`（当前定义）：
     - 若原 pipeline 已被删除（设计允许删除不影响历史 Run），续跑返回 `null` → 路由误报 `404 Run not found`！
     - 若原 pipeline 已被编辑，续跑会混用新定义与旧节点复用结果，违背不可变快照契约。
  3. **状态完整性校验与元数据遗漏**：`DESIGN.md` 要求遇到非 `succeeded`/`failed`/`skipped` 状态应返回 `409`，`retryRun` 未检查；且 `createRun` 复用节点时未继承原节点的 `_logSeq` 最大值与 `logsTruncated` 标志（第 104 行硬编码 `_logSeq: 0, logsTruncated: false`），导致新日志 `seq` 与复用日志冲突、`run.logsTruncated` 失真。
- **改进方案**：
  - 让 `createRun(pipelineId, { reuse, pipelineSnapshot } = {})` 优先使用传入的 `pipelineSnapshot`；`retryRun` 校验原 Run 所有节点状态均属于 `{succeeded, failed, skipped}`（否则抛 `409 CONFLICT`），传入 `pipelineSnapshot: old.pipelineSnapshot`。
  - 初始化新 Run 时计算 `_logSeq = max(reused logs seq)`，并将 `logsTruncated` 设为 `nodes.some(n => n.logsTruncated)`。

### 2.4 内存增长无上限：`SseBroker.runs` 永久泄漏 + `RunManager.runs` 无限驻留（P1）
- **位置**：`src/api/sse.js:10, 22-31, 89-93`、`src/engine/run-manager.js:44, 58-87, 105`
- **现状问题**：
  1. **`SseBroker.runs` 死代码泄漏**：`SseBroker.publish()` 为每个活跃过的 Run 在 `this.runs` 中缓存多达 **20,000 条**事件，但 `broker.clear(runId)` 在全项目中**从未被调用**！`RunManager` 已经存了 `run._events`（2,000 条），`SseBroker` 又永久存一份 20,000 条，形成双重缓存 + 永久内存泄漏。
  2. **`RunManager.runs` 无限驻留完整日志**：所有历史 Run 的完整 `nodes[].logs`（每节点最高 2 MiB）和 `_events` 在启动时全部加载进内存且永不卸载。积累数百次 Run 后，进程常驻内存轻松破百 MB 甚至 GB，服务重启加载也越来越慢。
- **改进方案**：
  - **立即可做（零架构变动）**：`RunManager` 已经统一负责事件存储与 `eventsSince`，`SseBroker` 仅需做纯实时订阅分发（或终态 `run_done` 发送后自动延迟清理 `broker.clear(runId)`），立即消灭重复缓存和泄漏。
  - **中期优化**：`RunManager` 在内存中仅常驻所有 Run 的轻量摘要（`RunSummary`）+ 活跃 Run 的完整对象 + 最近 N 条（如 20 条）终态 Run 的 LRU 缓存；`getRun(id)` 缓存未命中时按需从 `runStore.load(id)` 读取。启动恢复时也只扫描未终态 Run 或摘要，彻底封顶内存上限。

### 2.5 SSE 快照回放伪造递增 `id` 导致断线重连丢事件 & 心跳绕过背压（P1）
- **位置**：`src/api/router.js:91-118`
- **现状问题**：
  1. **事件 ID 错位与丢事件**：当 `historyComplete` 为 `false`（例如事件超过 2,000 条被截断后客户端重连）时，`router.js:97-105` 执行：
     ```js
     let nextId = Math.max(after, snapshot.eventSeq ?? 0) + 1;
     const frame = (event, data) => ({ id: nextId++, event, data: { ...data, replay } });
     ```
     如果 `snapshot.eventSeq` 是 2,500，快照包含 100 条日志，发送完毕后客户端记录的 `Last-Event-ID` 变成了 **2,600**！而服务端后续实时事件的真实序号是 `2501, 2502...`：不仅破坏严格单调递增，一旦客户端再次重连带 `Last-Event-ID: 2600`，2501~2600 的实时事件会被永久跳过！
  2. **心跳绕过背压队列且定时器未 `.unref()`**：`router.js:118` 直接 `response.write(': ping\n\n')`，未检查 `response.destroyed`，绕过了 `SseBroker` 的背压状态机；`setInterval` 未调用 `.unref()`，可能阻碍进程退出。
  3. **连接数无限制**：未限制单 Run 或全局最大 SSE 连接数，异常客户端重连循环或打开过多标签页可能耗尽句柄。
- **改进方案**：
  - 遵循 `DESIGN.md` 第 4 节原文：“**快照事件使用当前最新序号，之后实时事件继续递增**”——快照补发帧统一使用 `id: snapshot.eventSeq`（而非 `nextId++` 越界透支未来序号），终态补发的 `run_done` 若原事件已丢失则使用 `snapshot.eventSeq`。
  - 心跳统一走 `client` 安全写入封装（处于背压中直接跳过本次心跳，不堆积队列），并给 `heartbeat.unref?.()`；增加全局/单 Run 最大 SSE 连接数保护（如单 Run 最多 50 个连接，超出返回 `503`）。

### 2.6 并发与状态机边缘竞态（取消 vs 完成、Queued 取消并发、进程终止兜底）（P1）
- **位置**：`src/engine/scheduler.js:79`、`src/engine/process-runner.js:12-28, 83`、`src/engine/run-manager.js:105-108, 161-178`
- **现状问题**：
  1. **全成功 Run 被误标 `cancelled`**：`scheduler.js:79` 写成 `if (signal?.aborted || nodes.some(node => node.status === 'cancelled')) return 'cancelled';`。如果所有节点都已经 `succeeded` 完成，在 `while` 退出瞬间收到取消请求使 `signal.aborted === true`，原本全成功的 Run 会被错误标为 `cancelled`。
  2. **自然退出 `code === 0` 与取消竞争**：`process-runner.js:83` 中 `cancelled` 判断优先级高于 `code === 0`，即便进程已正常退出（`child.exitCode === 0`）仅 `close` 事件在排队，触发 `abort()` 也会把成功节点改写成 `cancelled`。
  3. **`createRun` 写盘失败遗留内存脏数据**：`run-manager.js:105-106` 先 `this.runs.set(id, run)` 再 `await this.persist(run)`；若首次持久化失败，`queued` 僵尸 Run 永久留在内存中。
  4. **重复取消 `queued` Run 的竞态**：`cancelRun` 在 `queued` 分支中有多个 `await`，期间先将 `run.status = 'cancelled'`，若紧接着有第二次并发 `cancelRun`，未等 `run_done` 完成就抛 `409 RUN_TERMINAL`。
  5. **杀进程树无超时兜底 & 非 Windows 缺进程组清理**：`process-runner.js:12-28` 中 `await close` 与 `taskkill` 均无超时保护，且非 Windows 未启用 `detached: true` + `process.kill(-pid, 'SIGKILL')`。
- **改进方案**：
  - `scheduler.js:79` 改为仅当存在 `cancelled` 节点或尚未全部 `succeeded` 时才返回 `'cancelled'`（即 `if (nodes.every(n => n.status === 'succeeded')) return 'succeeded';` 优先判断，除非存在 `persistenceError`）。
  - `process-runner.js` 在 `abort()` 时若 `child.exitCode !== null || child.signalCode !== null` 则不再将 `cancelled` 置 `true`；为 `taskkill` 与 `waitForClose` 增加合理超时保护（如 5s），非 Windows 使用进程组终止。
  - `createRun` 在 `persist` 失败时 `this.runs.delete(id)` 回滚。

### 2.7 路由校验漏洞、静态资源边界与本地 RCE 安全防线（P1 / P2）
- **位置**：`src/api/router.js:12-13, 30-40, 56-65, 124-168`、`src/server.js:40-53`
- **现状问题**：
  1. **缺少 `Host` / `Origin` 防护（本地任意命令执行风险）**：MiniCI 是本地任意 shell 执行服务。当前未校验 `Host` 头和写请求的 `Origin` 头，用户访问恶意网页时可能遭受 **DNS Rebinding** 或跨站简单请求（如 `POST /api/pipelines/parallel-build/runs` 无自定义头，可被跨站表单/fetch 直接触发；`PUT` 配合 DNS Rebinding 可写入任意恶意命令并在本机执行）。
  2. **API 路径段数未校验**：`router.js:135-166` 未检查 `parts.length`，导致 `GET /api/pipelines/parallel-build/foo/bar` 返回 `200 Pipeline`，`GET /api/runs/<id>/anything` 返回 `200 Run`，容易掩盖前端或调用方 URL 拼写错误。
  3. **静态路由不限 HTTP Method 且默认 MIME 为 JS**：`router.js:56-65` 对 `POST /`、`DELETE /app.js` 都返回 `200` 文件内容；非 `.html`/`.css` 后缀全被标成 `text/javascript`；`METHOD_NOT_ALLOWED` 在 `router.js:13` 被错误映射为 `400` 而非 `405`。
  4. **Runs ID 未做正则校验**：`router.js:158-167` 未像 `pipelines` 那样对 `id` 执行 `ID.test(id)`。
  5. **缺少优雅关闭（Graceful Shutdown）**：`src/server.js` 未监听 `SIGINT`/`SIGTERM`，按 `Ctrl+C` 退出时不会取消运行中子进程树或关闭 SSE 连接，Windows 下可能遗留孤儿进程。
- **改进方案**：
  - 在 `router.js` 入口增加轻量本地防护（仅 10 行代码）：校验 `Host` 属于 `127.0.0.1` / `localhost`（含端口），对 `POST`/`PUT`/`DELETE` 若存在 `Origin` 头则必须匹配同源，否则返回 `403 FORBIDDEN`。
  - 严格校验 `parts.length`（例如 `parts.length === 3` 才匹配 `/api/pipelines/:id`），`runs/:id` 增加 `ID.test(id)`，静态文件仅放行 `GET`/`HEAD` 并补全常用 MIME 映射（`.ico`/`.svg`/`.json`/`.png`），将 `METHOD_NOT_ALLOWED` 映射为 `405`。
  - 在 `server.js` CLI 入口增加 `SIGINT`/`SIGTERM` 处理：取消活跃 Run、关闭所有 SSE 连接并 `server.close()`。

### 2.8 其他工程细节与契约一致性问题（P2）
- **`src/storage/json-store.js:17`**：`load(id)` 的 `JSON.parse` 失败时未附带文件路径，违背 `DESIGN.md` 第 3 节“读取文件遇到无效 JSON 时启动失败并指出文件路径”；应捕获并抛出包含 `filePath` 的错误。
- **`src/domain/pipeline.js:32, 45-49`**：`env` 未过滤空 key 或含 `=`/`\0` 的非法环境变量名；`validatePipeline()` 函数名暗示完整校验但内部未调用 `validateDag()`，存在误导，应显式调用或重命名。
- **`src/domain/dag.js:32-45`**：`topologicalSort()` 用普通 FIFO 队列，多个父节点解锁时未严格按原 `nodes` 定义顺序出队（虽然 `Scheduler` 未调用它，但导出函数与设计描述有细微偏差）。
- **`src/engine/process-runner.js:4-5` & `src/server.js:6`**：存在未使用的死常量 `MAX_LOGS`/`MAX_BYTES` 与未使用的导入 `JsonStore`。
- **`src/config.js:7-10`**：`positiveInt` 使用 `Number.parseInt` 会接受 `'3000abc'` 这样的脏字符串，且无法用 `MINICI_PORT=0` 测试随机端口；改用 `/^\d+$/` 校验更严谨。
- **`src/engine/scheduler.js:41`**：每次调度遍历用 `nodes.find(...)` 做 O(N²) 依赖查找，改为预先构造 `Map` 实现 O(1) 查找。

---

## 三、高性价比优化清单（P0 / P1 / P2 分级）

### 总览表

| 优先级 | 编号 | 模块 | 核心问题 | 改动体量 | 性价比 |
|---|---|---|---|---|---|
| **P0** | P0-1 | 前端 `app.js` / `styles.css` | 日志拼接缺换行 + 节点状态边框 CSS 类名不匹配 | ~15 行 | 极高 |
| **P0** | P0-2 | 前端 `app.js` | SSE 高频全量 `innerHTML` 重绘导致展开态丢失、日志重复累加与卡顿 | ~60 行 | 极高 |
| **P0** | P0-3 | 后端 `run-manager.js` / `json-store.js` | 每条日志双写全量 JSON 引发磁盘 I/O 风暴 | ~50 行 | 极高 |
| **P0** | P0-4 | 后端 `process-runner.js` / `scheduler.js` | 日志持久化失败引发 UnhandledRejection 与节点永久挂起 | ~35 行 | 极高 |
| **P0** | P0-5 | 后端 `run-manager.js` | `retryRun` 未用 `pipelineSnapshot`（删/改流水线后失效）及 `_logSeq` 冲突 | ~25 行 | 极高 |
| **P1** | P1-1 | 前端 `index.html` / `app.js` / `styles.css` | 补齐流水线删除入口、修正连接态/成功提示色/按钮防连点/草稿态与切 Run 竞态 | ~70 行 | 高 |
| **P1** | P1-2 | 前端 `app.js` / `styles.css` | 节点展开与 Resize 后 SVG 连线错位、升级贝塞尔连线 | ~45 行 | 高 |
| **P1** | P1-3 | 前端 `index.html` / `app.js` / `styles.css` | 独立宽屏日志检查面板（自动滚底、stream 着色、复制/过滤、耗时/`reused`/截断提示） | ~90 行 | 高 |
| **P1** | P1-4 | 后端 `sse.js` / `router.js` / `server.js` | 消除 `SseBroker.runs` 永久内存泄漏 + 修复快照回放伪造 ID 丢事件 + 心跳走背压 | ~55 行 | 高 |
| **P1** | P1-5 | 后端 `router.js` | 本地 RCE 安全防护（`Host`/`Origin` 校验）+ 路由段数/Method/405 严格校验 | ~35 行 | 高 |
| **P1** | P1-6 | 后端 `scheduler.js` / `process-runner.js` / `run-manager.js` | 修复取消与全成功竞争、杀进程树超时兜底、`createRun` 写盘失败回滚 | ~35 行 | 中高 |
| **P2** | P2-1 | 后端 `run-manager.js` | 历史终态 Run 内存 LRU 缓存（按需懒加载日志），封顶常驻内存 | ~50 行 | 中高 |
| **P2** | P2-2 | 后端 `server.js` | `SIGINT`/`SIGTERM` 优雅关闭，清理运行中子进程树与 SSE 连接 | ~25 行 | 中 |
| **P2** | P2-3 | 后端 `json-store.js` / `pipeline.js` / `dag.js` / `config.js` | 坏 JSON 报错附带文件路径、补齐 `validatePipeline` 与清理死代码 | ~30 行 | 中 |

---

### 详细落地卡片

#### [P0-1] 修复前端日志缺换行与 DAG 节点状态色条失效
- **文件与行号**：`src/public/app.js:61`、`src/public/styles.css:19, 29`
- **问题影响**：多行日志全部粘连成一行无法阅读；所有节点卡片左边框恒为灰色，无法直观分辨运行/成功/失败节点；`pending` 徽章无样式。
- **落地方案**：
  1. `app.js:61` 将 `.join('')` 改为 `.join('\n')`，节点类名改为 `class="node status-${node.status}"`。
  2. `styles.css:19,29` 补充 `.status-pending` 和 `.node.status-pending` 样式。
- **预期收益**：2 分钟改动立竿见影修复两个最刺眼的视觉与可读性 Bug。

#### [P0-2] 前端 SSE 改为增量 DOM 更新 + 保持节点展开态 + 日志按 `seq` 去重
- **文件与行号**：`src/public/app.js:31-64, 101-119`
- **问题影响**：实时运行期间点开日志立刻被折叠；历史日志在连接 SSE 或重连时重复出现；高吞吐日志下浏览器掉帧、滚动条跳回顶部。
- **落地方案**：
  1. 在 `state` 中增加 `openNodes: new Set()`、`selectedNodeId: null`、`logSeqSeen: new Map()`（`nodeId -> Set<seq>` 或 `maxSeq`）。
  2. `selectRun()` 渲染 DAG 骨架并初始化 `logSeqSeen`；`connectEvents()` 收到 `node_log` 时先检查 `seq` 去重，推入 `node.logs` 后仅把待渲染行放入局部队列，在单个 `requestAnimationFrame` 中向对应节点 `<pre>` 增量追加。
  3. `node_status` 仅局部更新对应 `[data-node="..."]` 的 class、状态文本、attempt、error；`run_status`/`run_done` 同步更新 `state.runs` 中对应项的 `status` 并局部刷新徽章，避免每条日志重绘整表。
- **预期收益**：实时看日志不再闪退/重复，千行日志场景帧率从卡顿恢复至稳定 60fps。

#### [P0-3] 消除后端双写并引入日志落盘微批合并
- **文件与行号**：`src/engine/run-manager.js:106-143, 169-177`、`src/storage/json-store.js:24-26`
- **问题影响**：每条日志执行 2 次全量 `structuredClone` + 2 空格 `JSON.stringify` + `writeFile` + `rename` + 必然失败的 `unlink`，高输出任务引发严重磁盘 I/O 风暴并阻塞节点退出。
- **落地方案**：
  1. 删除紧邻 `emit()` 之前的冗余 `persist()` 调用；`json-store.js` 用 `renamed` 标记避免正常路径执行 `unlink`；Run JSON 改为紧凑序列化（去掉 `null, 2`）。
  2. 为 `RunManager` 增加按 Run 维度的微批落盘调度器（`schedulePersist(run, { immediate })`）：`node_log` 触发 50ms 合并写盘；`run_status`/`node_status`/`run_done` 及 `scheduler` 节点收尾前强制 `immediate: true` 立即 flush，且 `persist` 内部直接从内存对象构建可序列化快照而不额外 `structuredClone`。
- **预期收益**：高频日志场景磁盘写入量与延迟下降 **95% 以上**，彻底消除 I/O 阻塞，同时完整保留状态变更必落盘与崩溃恢复语义。

#### [P0-4] 修复日志持久化异常导致的 UnhandledRejection、内存累积与熔断联动
- **文件与行号**：`src/engine/process-runner.js:49, 54, 72, 75, 82, 84`、`src/engine/scheduler.js:50-71`、`src/engine/run-manager.js:144-156`
- **问题影响**：磁盘满或写盘失败时，正在运行的节点因 `Promise.all(callbackPromises)` 未捕获拒绝而永久挂起甚至崩溃进程；长任务 `callbackPromises` 数组无限膨胀；持久化熔断不中断其他在跑节点；`failRun` 不发 `run_done` 导致前端挂死。
- **落地方案**：
  1. `process-runner.js` 用串行 `logChain = logChain.then(() => onLog(...)).catch(err => { logError ||= err; })` 替代 `callbackPromises` 数组；`child.on('error')` 增加无 `close` 兜底 settle。
  2. `scheduler.js` 内部新建 `runAbort = new AbortController()` 联动外部 `signal`，发生 `this.persistenceError` 时立即 `runAbort.abort()` 停掉并发中的其他节点。
  3. `run-manager.js:failRun` 兜底向内存 `subscribers` 推送 `run_done`，确保 SSE 客户端能够正常收尾。
- **预期收益**：补齐 P1.4 持久化故障链路的最后一块短板，消除进程崩毁与永久挂起风险。

#### [P0-5] 修复 `retryRun` 使用原快照与复用节点元数据一致性
- **文件与行号**：`src/engine/run-manager.js:101-110, 180-187`
- **问题影响**：删除或编辑原 pipeline 后，历史失败 Run 续跑报 404 或错误执行新定义；复用节点的日志序号与新日志冲突；`run.logsTruncated` 丢失。
- **落地方案**：
  1. `retryRun` 校验所有节点状态属于 `{succeeded, failed, skipped}`（否则 409），调用 `createRun(old.pipelineId, { reuse, pipelineSnapshot: old.pipelineSnapshot })`。
  2. `createRun` 优先采用 `pipelineSnapshot`，按复用节点日志计算初始 `_logSeq`，并将 `run.logsTruncated` 设为是否存在被截断的复用节点。
- **预期收益**：100% 对齐 `DESIGN.md` 不可变快照与断点续跑契约。

#### [P1-1] 补齐前端流水线删除、反馈状态修正、按钮防抖与切 Run 竞态保护
- **文件与行号**：`src/public/index.html:10-16`、`src/public/app.js:4, 19, 29, 101-108, 116, 120-144`
- **问题影响**：无法删除流水线；顶部一直显示“正在连接”；保存成功飘红报错；新建未保存即可触发 404；快速切换 Run 串台；`runAction` 报错覆盖摘要。
- **落地方案**：新增“删除”按钮（调用 `DELETE /api/pipelines/:id` + 二次确认）；引入 `state.isDraft` 控制草稿态按钮；新增独立 `#run-error` 区域与成功/错误双色反馈；给保存/运行/删除按钮加请求中禁用态；给 `selectRun` 加递增 token 防乱序；修正 `#connection` 状态流转与 `beforeunload` 清理。
- **预期收益**：补齐 CRUD 闭环，显著消除“半成品感”和误操作报错。

#### [P1-2] 修复 SVG 连线错位并升级贝塞尔曲线
- **文件与行号**：`src/public/app.js:62-90`、`src/public/styles.css:24-27`
- **问题影响**：节点展开或窗口缩放后连线悬空错位；跨层依赖直线穿透中间节点。
- **落地方案**：使用 `ResizeObserver` 监听 `.dag-canvas` 尺寸变动并 rAF 防抖重绘；节点展开/折叠时触发重绘；将 `<line>` 替换为 `<path>` 三次贝塞尔曲线，并根据父节点终态赋予不同描边颜色。
- **预期收益**：DAG 拓扑图在任何分辨率与交互状态下始终精准、清晰、不穿模。

#### [P1-3] 新增全宽节点日志检查面板与实用元信息
- **文件与行号**：`src/public/index.html:16`、`src/public/app.js:31-65`、`src/public/styles.css:27-30`
- **问题影响**：220px 宽卡片看日志极度折行；无自动滚底、无复制/搜索、无 stdout/stderr 区分、看不到 `reused` / 耗时 / 退出码 / `logsTruncated` 提示。
- **落地方案**：点击 DAG 节点将其设为当前选中节点，在 DAG 下方固定区域展示宽屏日志视图：顶部显示节点名、命令、耗时、退出码、`已复用` 标签、截断提示条、关键字过滤输入框、自动滚底 checkbox 与一键复制按钮；日志区按 `stdout`/`stderr`/`system` 着色并在用户处于底部时自动滚底。
- **预期收益**：从“勉强能看”升级为真正顺手的本地 CI 调试看板，零第三方库即可完成。

#### [P1-4] 清理 `SseBroker` 内存泄漏、修复快照回放 ID 越界与心跳背压
- **文件与行号**：`src/api/sse.js:10, 22-31, 89-93`、`src/api/router.js:91-118`、`src/server.js:20-38`
- **问题影响**：`SseBroker.runs` 无限堆积最多 20,000 帧/Run 且从未 `clear`；快照回放伪造大于 `eventSeq` 的 ID 导致重连丢事件；心跳绕过背压队列且定时器未 `.unref()`；无最大连接数限制。
- **落地方案**：
  1. 快照回放帧统一使用 `id: snapshot.eventSeq`（不推进未来序号）。
  2. `SseBroker` 改为纯分发器或在 `run_done` 后调用 `broker.clear(runId)`，并加单 Run 最大连接数上限。
  3. 心跳改由 client 的 `sendPing()` 发出（背压中自动跳过），且 `heartbeat.unref?.()`。
- **预期收益**：修复隐藏很深的 SSE 重连丢事件 Bug 与长时运行内存泄漏。

#### [P1-5] 增强 HTTP 安全防线与严格路由校验
- **文件与行号**：`src/api/router.js:12-13, 30-40, 56-65, 124-168`
- **问题影响**：本地任意 shell 执行服务暴露于 DNS Rebinding / 跨站请求风险；畸形路径（`/api/pipelines/x/extra`）误返 `200`；非 GET 请求访问静态路径仍返正文；`METHOD_NOT_ALLOWED` 返回 `400`。
- **落地方案**：增加 `Host` 白名单（`127.0.0.1` / `localhost`）与写操作 `Origin` 同源校验；校验 `parts.length` 与 `runs/:id` 正则；静态服务仅允许 `GET`/`HEAD` 并补全常见 MIME；`METHOD_NOT_ALLOWED` 映射 `405`；`body()` 对超限 `Content-Length` 快速拒绝。
- **预期收益**：用极少代码大幅提升本机执行器的安全性与 API 严谨度。

#### [P1-6] 收敛并发取消竞态与进程树清理兜底
- **文件与行号**：`src/engine/scheduler.js:41, 79`、`src/engine/process-runner.js:12-28, 61, 83`、`src/engine/run-manager.js:105-106`
- **问题影响**：全部成功瞬间的取消竞态会误判 Run 为 `cancelled`；已自然退出节点被误标 `cancelled`；`createRun` 首次写盘失败留脏记录；`taskkill` / `waitForClose` 极端情况下无限等待。
- **落地方案**：调整 `scheduler.js:79` 终态判定优先级；`abort()` 检查进程是否已退出；`terminate()` 增加超时兜底及非 Windows 进程组清理；`createRun` 写盘失败回滚 `this.runs.delete(id)`；调度依赖查找改用 `Map`。
- **预期收益**：状态机与进程生命周期在极端竞争下依然自洽可靠。

#### [P2-1] 历史终态 Run 改为摘要常驻 + 完整对象 LRU 懒加载
- **文件与行号**：`src/engine/run-manager.js:44, 58-87, 157-160`
- **问题影响**：历史 Run 增多后常驻内存与启动时间持续线性膨胀。
- **落地方案**：`this.runSummaries` 存全部摘要，`this.activeRuns` 存运行中 Run，`this.recentRuns` 做 20~50 条终态 LRU；`getRun(id)` 缓存未命中时从 `runStore.load(id)` 读取。
- **预期收益**：无论历史积累多少次构建，内存占用与列表查询始终保持常量级。

#### [P2-2] 增加 `SIGINT`/`SIGTERM` 优雅退出
- **文件与行号**：`src/server.js:54-57`
- **问题影响**：终端 `Ctrl+C` 停止服务时，正在运行的子进程树可能变孤儿进程，SSE 连接不主动释放。
- **落地方案**：在 CLI 启动入口捕获 `SIGINT`/`SIGTERM`，并行取消所有 `queued`/`running` Run，关闭 SSE 客户端与 HTTP server 后退出（加 5 秒强制退出兜底）。
- **预期收益**：开发与日常使用中不再遗留孤儿 `node`/`cmd` 后台进程。

#### [P2-3] 补齐契约细节与清理死代码
- **文件与行号**：`src/storage/json-store.js:17`、`src/domain/pipeline.js:32, 45-49`、`src/domain/dag.js:32-45`、`src/config.js:7-10`、`src/engine/process-runner.js:4-5`、`src/server.js:6`
- **问题影响**：坏 JSON 启动报错无文件路径（不符合 `DESIGN.md`）；`validatePipeline` 未调 `validateDag`；`positiveInt` 接受 `'3000abc'`；少量死代码。
- **落地方案**：`json-store.js:load` 捕获 `SyntaxError` 并附带 `target` 路径重新抛出；`validatePipeline` 补调 `validateDag`；校验 `env` key 合法性；`config.js` 用 `/^\d+$/` 校验端口与并发度；清理未使用的导入与常量。
- **预期收益**：消除代码异味，排障信息更精准。

---

## 四、建议补充的自动化回归测试用例

现有 19 项测试（`src/test/acceptance.test.js`、`src/test/p1-regression.test.js`）质量不错，但恰好漏掉了本次审出的多个高危场景，建议伴随上述修复同步补齐：
1. **删除/编辑流水线后的历史 Run 续跑测试**：验证 `POST /api/runs/:id/retry` 使用 `pipelineSnapshot` 且原 pipeline 删除后仍返回 `202` 并按旧快照执行。
2. **节点运行中日志持久化失败测试**：模拟第 3 次 `onLog` 写盘抛错，验证不产生 `UnhandledPromiseRejection`、在跑节点被中断、Run 收敛为 `failed` 且 SSE 收到 `run_done`。
3. **高频日志写入压测（例如 1,000 行日志）**：验证不发生双写风暴，单节点在合理时间内完成且 `logs` 完整有序。
4. **SSE 历史截断后重连测试**：构造超过 2,000 条事件的 Run，带旧 `Last-Event-ID` 重连后继续发实时事件，验证帧 ID 不越界且后续实时事件不丢失。
5. **安全与路由边界测试**：验证非法 `Host`/跨站 `Origin` 写请求返回 `403`，多余路径段 `/api/pipelines/:id/extra` 返回 `404`，`POST /` 返回 `405`。
