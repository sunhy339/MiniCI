# MiniCI 工程设计

## 1. 目标与边界

MiniCI 是单机、本地使用的 DAG 工作流执行器和实时看板。运行环境为 Windows、Node.js >= 20；使用纯 ESM、Node 内置模块和原生浏览器 HTML/CSS/JS，无运行时数据库、无构建步骤、无第三方依赖。服务默认只监听 `127.0.0.1:3000`，工作目录为仓库根目录。

本设计约定：pipeline 定义以 JSON 保存；每次触发创建独立 Run 快照；命令由 Windows shell 执行，工作目录固定为仓库根目录；Run 和节点状态变化以及日志均持久化。默认并发度为 2，允许通过 `MINICI_PORT` 和 `MINICI_MAX_CONCURRENCY` 覆盖端口和默认并发度。

## 2. 功能与数据约定

### 2.1 Pipeline 定义

```json
{
  "id": "parallel-build",
  "name": "并行构建示例",
  "maxConcurrency": 2,
  "nodes": [
    { "id": "lint", "name": "检查", "command": "node -e \"console.log('检查完成')\"", "dependsOn": [], "env": {}, "timeoutMs": 10000, "retries": 0 },
    { "id": "unit", "name": "单元任务", "command": "node -e \"console.log('单元任务完成')\"", "dependsOn": [], "env": {}, "timeoutMs": 10000, "retries": 0 },
    { "id": "package", "name": "打包", "command": "node -e \"console.log('打包完成')\"", "dependsOn": ["lint", "unit"], "env": {}, "timeoutMs": 10000, "retries": 0 }
  ]
}
```

第二个内置示例 `failure-timeout` / “超时与失败示例”包含三个节点：`slow` 执行 `node -e "setTimeout(()=>console.log('仍在运行'), 30000)"`，`timeoutMs: 1000`；`fail` 执行 `node -e "console.log('故意失败'); process.exit(1)"`，`dependsOn: []`；`after-fail` 执行一条打印命令并依赖 `fail`。此示例应展示超时失败、非零退出失败和下游跳过。所有节点显式提供 `env`、`timeoutMs`、`retries`。

Pipeline 顶层字段：`id` 是 `[a-zA-Z0-9_-]+` 且不可修改；`name` 非空；`maxConcurrency` 为 1–32 正整数，可省略并继承服务默认值；`nodes` 非空。节点字段：`id` 在 pipeline 内唯一且符合相同 ID 规则；`name`、`command` 非空字符串；`dependsOn` 为不重复的节点 ID 数组；`env` 是字符串到字符串的对象；`timeoutMs` 为 1–86,400,000 整数；`retries` 为 0–10 整数。缺省 `dependsOn`、`env`、`timeoutMs`、`retries` 分别为 `[]`、`{}`、300000、0。未知字段拒绝，以防前后端对含义理解不一致。

服务首次启动时仅当 pipeline 文件缺失时创建两个示例；已存在的用户定义不被覆盖。流水线编辑采用完整 JSON 替换，保存前先做 schema 和 DAG 校验。

### 2.2 DAG 校验与调度

校验按以下顺序执行：JSON/schema、节点 ID 唯一、每个依赖存在且不自依赖、环检测。环检测用 DFS 三色标记和递归栈；遇到回边时错误包含闭合路径，例如 `DAG cycle: a -> b -> c -> a`。拒绝有环图，不启动 Run。通过 Kahn 算法生成拓扑序；同一批可运行节点按原始 `nodes` 顺序稳定选择，最多同时运行 `maxConcurrency` 个。

调度器仅在全部依赖为 `succeeded` 时启动节点。任一依赖进入 `failed`、`skipped` 或 `cancelled`，仍为 `pending` 的后继节点置为 `skipped`；传播持续至所有后继均终态。失败节点自身为 `failed`。当无可运行节点且没有运行中节点时，Run 以 `failed`（至少一个失败或跳过）或 `succeeded` 完成。

### 2.3 状态机和执行语义

Run 状态：`queued | running | succeeded | failed | cancelled`。Node 状态：`pending | running | succeeded | failed | skipped | cancelled`。创建 Run 后立即为 `queued`；调度开始时变为 `running`。终态不可逆，唯一例外是通过续跑 API 创建一个新的 Run，而不是修改既有 Run。

每个 Run 保存 `pipelineId`、完整 pipeline 定义快照、`createdAt`、`startedAt`、`finishedAt`、状态、节点记录和事件序号。节点记录包括 `id`、`name`、状态、尝试次数、开始/结束时间、退出码、错误/终止原因和日志数组。日志项为 `{seq, timestamp, stream, text}`；`stream` 为 `stdout | stderr | system`。日志按 UTF-8 解码，使用 `StringDecoder('utf8')` 处理分块边界；每个收到的数据块拆成带换行文本记录，末尾不完整行在流结束时 flush。限制每节点最多保留 10,000 条或 2 MiB 日志（先达到者）；超出部分丢弃最旧记录并保留 `logsTruncated: true`。

命令使用 `child_process.spawn(command, [], {shell: true, cwd: repoRoot, env: {...process.env, ...node.env}, windowsHide: true, stdio: ['ignore','pipe','pipe']})`；Windows 下 Node 的 shell 选用 `cmd.exe`，不拼接额外参数。每次尝试独立计时；超时后先标记终止原因，再终止整个子进程树：Windows 执行 `taskkill /PID <pid> /T /F`，并调用 `child.kill()` 兜底；非 Windows 使用进程组信号。只有进程 `close` 后才释放并发槽。超时后可按 `retries` 重试；最终状态失败。退出码 0 为成功，非零或启动错误为失败。每次 attempt 写 system 日志记录重试、超时及退出结果。

Run 取消是幂等操作：将 Run 标记为取消意图，停止派发新节点；所有运行中子进程树被终止并等待 `close`；运行中节点转为 `cancelled`，待运行节点转为 `cancelled`，已终态节点保持原状态；Run 最终为 `cancelled`。取消与自然退出竞争时，以先处理的终态事件为准，已关闭成功的节点保留成功。Run 在所有子进程关闭后才发 `run_done`。

失败续跑 `POST /api/runs/:id/retry` 创建新 Run，读取原 Run 的 pipeline 快照。原 Run 中 `succeeded` 节点复制为成功并标记 `reused: true`，其日志和退出信息随记录复制；`failed` 与 `skipped` 节点重置为 `pending`；其他状态不应存在于终态 Run，若遇到则返回 409。新 Run 从依赖已成功的待运行节点开始，受原快照的并发限制。这样失败节点和因其失败而跳过的下游会续跑，成功节点不会重复执行。

## 3. 持久化与恢复

目录布局：

```text
src/
  server.js
  config.js
  api/router.js
  api/sse.js
  domain/pipeline.js
  domain/dag.js
  engine/scheduler.js
  engine/process-runner.js
  engine/run-manager.js
  storage/json-store.js
  public/index.html
  public/app.js
  public/styles.css
  examples/parallel-build.json
  examples/failure-timeout.json
  test/*.test.js
 data/
  pipelines/<id>.json
  runs/<runId>.json
```

`config.js` 读取端口、默认并发和仓库路径。`domain/pipeline.js` 执行 schema 校验与规范化；`domain/dag.js` 校验依赖、报环路径和拓扑序。`engine/process-runner.js` 只负责单节点 spawn、日志、超时、重试和杀进程树；`engine/scheduler.js` 负责依赖状态和并发派发；`engine/run-manager.js` 维护内存中的 Run、取消、续跑、事件序号及 SSE 订阅。`storage/json-store.js` 负责加载、原子写入和 crash recovery。`api/router.js` 负责静态文件和 JSON API；`api/sse.js` 负责事件重放、订阅和断开清理。前端文件为无构建静态资源。测试使用 Node 内置 `node:test` 和 `node:assert`。

所有可变数据存放在 `data/`，由存储层按 ID 分文件。更新一个文件时先在目标目录写唯一临时文件（`<name>.<pid>.<random>.tmp`），`writeFile` 完成后 rename 到目标路径；每个目标文件的写入通过单进程 Promise 队列串行化，避免同一进程内旧快照覆盖新快照。失败时清理临时文件并保留原文件。读取文件遇到无效 JSON 时启动失败并指出文件路径，不静默重置数据。

启动时创建所需目录、导入两个缺失示例、加载 pipelines 和 runs。所有加载后仍为 `running` 或 `queued` 的历史 Run 标为 `failed`，设置结束时间并增加 system 日志 `服务重启时任务仍未完成`，保存修复结果；进程重启不会尝试恢复子进程。持久化写失败时相关 API 返回 500，调度器记录错误并停止继续派发，避免返回未落盘的成功状态。

## 4. HTTP API 契约

所有 API 使用 UTF-8 JSON；对象 ID 不含路径分隔符。错误统一为 `{ "error": { "code": "...", "message": "...", "details": ... } }`，`details` 可省略。请求体超过 1 MiB 返回 413；JSON 解析失败返回 400。校验错误返回 400，资源不存在 404，资源状态冲突 409，存储或未处理内部错误 500。

### Pipelines

- `GET /api/pipelines` → `200 {"pipelines":[Pipeline,...]}`，按 `name` 字典序。
- `GET /api/pipelines/:id` → `200 Pipeline`；无此 ID `404`。
- `PUT /api/pipelines/:id` → 请求体为完整 `Pipeline`，体内 `id` 必须与路径一致；创建或完整替换，成功 `200 Pipeline`。schema/DAG 错误 `400`。运行中的 Run 使用创建时快照，不受编辑影响。
- `DELETE /api/pipelines/:id` → `204` 空响应；不存在 `404`；存在 queued/running Run 时 `409 PIPELINE_IN_USE`。删除不删除历史 Run。
- `POST /api/pipelines/:id/runs` → 请求体必须为空；成功 `202 Run`，先返回 queued 状态再异步调度；不存在 pipeline `404`。

Pipeline 响应字段与定义相同，服务补齐缺省字段并忽略存储层内部字段。

### Runs

Run JSON 结构：`{id,pipelineId,pipelineSnapshot,status,createdAt,startedAt,finishedAt,nodes,logsTruncated}`；`nodes` 是按定义顺序排列的对象数组，每项为 `{id,name,status,attempt,startedAt,finishedAt,exitCode,error,reused,logs,logsTruncated}`。可空时间/退出码/错误用 `null`；`reused` 为布尔值；日志项结构见上文。

- `GET /api/runs` → `200 {"runs":[RunSummary,...]}`，新到旧；摘要字段为 `{id,pipelineId,pipelineName,status,createdAt,startedAt,finishedAt}`。
- `GET /api/runs/:id` → `200 Run`；不存在 `404`。
- `POST /api/runs/:id/cancel` → 空请求体；首次取消返回 `202 Run`，已终态时 `409 RUN_TERMINAL`，重复取消已在进行时 `202 Run`，不存在 `404`。
- `POST /api/runs/:id/retry` → 空请求体；原 Run 必须为 `failed`，否则 `409 RUN_NOT_FAILED`；没有失败/跳过节点返回 `409 NOTHING_TO_RETRY`；成功 `202 Run`（新 Run ID），不存在 `404`。

### SSE

`GET /api/runs/:id/events`：不存在返回普通 JSON `404`。成功响应为 `200 text/event-stream; charset=utf-8`，设置 `Cache-Control: no-cache, no-transform`、`Connection: keep-alive`、`X-Accel-Buffering: no`。每个 SSE frame 的 `id` 为该 Run 单调递增的事件序号，`event` 为类型，`data` 为 JSON。

连接建立后先按以下顺序补发当前快照：`run_status`（含完整 Run 摘要）、按定义顺序逐个 `node_status`、各节点按日志序号递增发送 `node_log`；若 Run 已终态，最后发送 `run_done`。快照事件使用当前最新序号，之后实时事件继续递增。客户端可发送 `Last-Event-ID`；服务从该序号之后重放内存/持久化事件，缺少完整事件历史时仍先发送快照并带 `replay: true` 字段。事件 data：

- `run_status`: `{runId,status,timestamp}`
- `node_status`: `{runId,nodeId,status,attempt,timestamp,error,exitCode,reused}`
- `node_log`: `{runId,nodeId,seq,timestamp,stream,text}`
- `run_done`: `{runId,status,finishedAt}`

日志入队、状态变化先更新 Run 并持久化，再广播 SSE。心跳每 15 秒发送 `: ping\n\n`。响应 `close` 时移除订阅和心跳定时器；不因此取消 Run。响应写入返回背压时可暂停该客户端发送队列，不能阻塞 scheduler 或其他客户端。

## 5. Web 看板

`GET /` 返回静态 `public/index.html`。看板单页显示 pipeline 列表、JSON 编辑器、创建/保存操作、触发运行入口、最近 Run 列表和 Run 详情。保存前展示服务器校验错误原文。Run 详情按 DAG 拓扑层级展示节点：节点状态用文字和颜色同时表达；节点可点击查看日志。运行中连接对应 SSE，按事件更新状态与日志；页面断开后自动关闭 EventSource，重新打开详情时由服务端快照补齐。提供取消按钮和失败 Run 的“失败节点续跑”按钮；按钮期间禁用重复请求，并把 HTTP 错误展示在页面内。无第三方脚本、字体或 CDN；所有请求只访问同源 API。

DAG 布局按拓扑层级计算：层级为 `max(parent layer + 1)`，无依赖节点为 0；同层按定义顺序排列。使用 CSS Grid 绘制节点和依赖连线，节点数量较多时容器可横向/纵向滚动；不要求拖拽编辑。

## 6. 验收标准

1. Node 20+ 下执行 `npm test`（实现阶段提供 package script）通过；`node src/server.js` 可启动并在 `http://127.0.0.1:3000` 服务页面和 API，无安装依赖步骤。
2. 重复节点 ID、缺失依赖、自依赖均拒绝；`a -> b -> c -> a` 错误明确显示闭合环路径；合法图拓扑稳定。
3. 两个互不依赖节点可并行，任意时刻运行节点不超过 `maxConcurrency`；依赖节点等全部上游成功后才执行。
4. 非零退出、启动失败、超时均形成明确失败记录；超时调用 Windows `taskkill /T /F`，等待 close 后释放槽位；配置 retries 后实际重试次数正确。
5. 失败时所有受影响下游最终为 `skipped`；取消停止新派发、清理全部运行中子进程树、Run 最终 cancelled，取消与节点完成竞争不产生挂起 Run。
6. 失败续跑创建新 Run，成功节点标记 reused 且命令不再执行；失败和跳过节点重新执行；旧 Run 不变。
7. 中文 stdout/stderr 经实时 SSE 和历史 API 往返无乱码；SSE 新连接先得快照再得增量，关闭连接后订阅与定时器清理。
8. 并发更新同一 JSON 文件不会丢失较新的快照；异常退出遗留 tmp 文件不破坏正式数据；重启把历史 queued/running Run 标成 failed 并可读取。
9. 前端可创建/编辑 pipeline、触发、观察 DAG 状态和实时日志、取消、续跑；浏览器控制台无未捕获错误，API 错误可见，窄屏和节点较多时页面可滚动。
