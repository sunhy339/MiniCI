const state = {
  pipelines: [],
  runs: [],
  pipeline: null,
  run: null,
  source: null,
  openNodes: new Set(),
  selectedNodeId: null,
  selectRunToken: 0,
  draft: false,
  requestPending: false,
  activeTab: 'dashboard',
  logFilter: '',
};

const COMMAND_PRESETS = [
  { label: 'Node 测试', command: 'node --test' },
  { label: '构建命令', command: 'npm run build' },
  { label: '自定义脚本', command: "node -e \"console.log('开始执行')\"" },
];

function defaultNode(index) {
  return {
    id: `step-${index + 1}`,
    name: `步骤 ${index + 1}`,
    command: "node -e \"console.log('步骤完成')\"",
    dependsOn: [],
    env: {},
    timeoutMs: 300000,
    retries: 0,
  };
}

function pipelinePayload() {
  if (!state.pipeline) return null;
  return {
    ...state.pipeline,
    name: String(state.pipeline.name ?? '').trim(),
    maxConcurrency: Number(state.pipeline.maxConcurrency),
    nodes: state.pipeline.nodes.map((node) => ({
      ...node,
      name: String(node.name ?? '').trim(),
      command: String(node.command ?? ''),
      timeoutMs: Number(node.timeoutMs),
      retries: Number(node.retries),
      dependsOn: [...(node.dependsOn ?? [])],
      env: { ...(node.env ?? {}) },
    })),
  };
}

const $ = (id) => document.getElementById(id);
const STATUS_LABELS = {
  queued: '排队中',
  pending: '待执行',
  running: '运行中',
  succeeded: '成功',
  failed: '失败',
  cancelled: '已取消',
  skipped: '已跳过',
};

function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>'"]/g, (char) => ({
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    "'": '&#39;',
    '"': '&quot;',
  }[char]));
}

function status(value) {
  const label = STATUS_LABELS[value] ?? value;
  return `<span class="status status-${escapeHtml(value)}">${escapeHtml(label)}</span>`;
}

function formatDate(value) {
  return value ? new Date(value).toLocaleString('zh-CN', { hour12: false }) : '—';
}

function formatDuration(startedAt, finishedAt) {
  if (!startedAt) return '';
  const end = finishedAt ? Date.parse(finishedAt) : Date.now();
  const ms = Math.max(0, end - Date.parse(startedAt));
  return ms < 1000 ? `${ms}ms` : `${(ms / 1000).toFixed(1)}s`;
}

function setFeedback(id, message = '', kind = 'error') {
  const el = $(id);
  if (!el) return;
  el.textContent = message;
  el.className = `feedback ${message ? kind : ''}`;
}

function setConnection(text, offline = false) {
  const el = $('connection');
  if (!el) return;
  el.textContent = text;
  el.className = `conn-pill${offline ? ' offline' : ''}`;
}

function switchTab(tab) {
  state.activeTab = tab;
  $('view-dashboard').classList.toggle('hidden', tab !== 'dashboard');
  $('view-editor').classList.toggle('hidden', tab !== 'editor');
  $('tab-dashboard').classList.toggle('active', tab === 'dashboard');
  $('tab-editor').classList.toggle('active', tab === 'editor');
  $('tab-dashboard').setAttribute('aria-selected', String(tab === 'dashboard'));
  $('tab-editor').setAttribute('aria-selected', String(tab === 'editor'));
  if (tab === 'dashboard') scheduleEdges();
}

async function request(url, options = {}) {
  const response = await fetch(url, {
    headers: {
      Accept: 'application/json',
      ...(options.body ? { 'Content-Type': 'application/json' } : {}),
    },
    ...options,
  });
  if (!response.ok) {
    let message = `${response.status} ${response.statusText}`;
    try {
      message = (await response.json()).error?.message ?? message;
    } catch {}
    throw new Error(message);
  }
  return response.status === 204 ? null : response.json();
}

function renderPipelines() {
  $('pipeline-list').innerHTML = state.pipelines.length
    ? state.pipelines
        .map(
          (pipeline) =>
            `<button type="button" class="pipeline-item ${state.pipeline?.id === pipeline.id ? 'selected' : ''}" data-pipeline="${escapeHtml(pipeline.id)}"><strong>${escapeHtml(pipeline.name)}</strong><span class="muted">${pipeline.nodes.length} 个步骤 · 并发 ${pipeline.maxConcurrency ?? 2}</span></button>`,
        )
        .join('')
    : '<p class="muted-small">暂无流水线，点击「+ 新建」创建</p>';
  document.querySelectorAll('[data-pipeline]').forEach((item) => {
    item.addEventListener('click', () => selectPipeline(item.dataset.pipeline));
  });
}

function renderRuns() {
  $('run-list').innerHTML = state.runs.length
    ? state.runs
        .map(
          (run) =>
            `<button type="button" class="run-item ${state.run?.id === run.id ? 'selected' : ''}" data-run="${escapeHtml(run.id)}"><div class="run-row"><div class="run-row-top"><strong>${escapeHtml(run.pipelineName ?? run.pipelineId)}</strong>${status(run.status)}</div><span class="date">${formatDate(run.createdAt)}</span></div></button>`,
        )
        .join('')
    : '<p class="muted-small">暂无运行记录</p>';
  document.querySelectorAll('[data-run]').forEach((item) => {
    item.addEventListener('click', () => selectRun(item.dataset.run));
  });
}

function renderStepList() {
  const list = $('step-list');
  const nodes = state.pipeline?.nodes ?? [];
  if (!nodes.length) {
    list.innerHTML = '<div class="empty-state">至少添加一个步骤</div>';
    return;
  }
  list.innerHTML = nodes.map((node, index) => {
    const dependencyOptions = nodes
      .filter((candidate) => candidate.id !== node.id)
      .map((candidate) => `<label class="dependency-option"><input type="checkbox" data-action="dependency" data-index="${index}" data-dep="${escapeHtml(candidate.id)}" ${node.dependsOn?.includes(candidate.id) ? 'checked' : ''}><span>${escapeHtml(candidate.name)} <small>${escapeHtml(candidate.id)}</small></span></label>`)
      .join('');
    const presetButtons = COMMAND_PRESETS.map((preset) => `<button type="button" class="btn btn-ghost btn-sm" data-action="preset" data-index="${index}" data-command="${escapeHtml(preset.command)}">${escapeHtml(preset.label)}</button>`).join('');
    return `<article class="step-card" data-step-card="${index}">
      <div class="step-card-head"><div class="step-number">${index + 1}</div><div class="step-heading"><strong>${escapeHtml(node.name || `步骤 ${index + 1}`)}</strong><span>${escapeHtml(node.id)}</span></div><div class="step-actions"><button type="button" class="btn btn-ghost btn-sm" data-action="move-up" data-index="${index}" ${index === 0 ? 'disabled' : ''}>↑ 上移</button><button type="button" class="btn btn-ghost btn-sm" data-action="move-down" data-index="${index}" ${index === nodes.length - 1 ? 'disabled' : ''}>↓ 下移</button><button type="button" class="btn btn-danger btn-sm" data-action="remove" data-index="${index}" ${nodes.length === 1 ? 'disabled' : ''}>删除</button></div></div>
      <div class="step-fields"><label class="field"><span>步骤名称</span><input data-action="field" data-index="${index}" data-field="name" value="${escapeHtml(node.name)}" placeholder="例如：单元测试"></label><label class="field"><span>步骤 ID</span><input value="${escapeHtml(node.id)}" readonly></label></div>
      <label class="field"><span>执行命令</span><input class="command-input" data-action="field" data-index="${index}" data-field="command" value="${escapeHtml(node.command)}" placeholder="输入 shell 命令"></label>
      <div class="preset-row"><span>快捷填充</span>${presetButtons}</div>
      <div class="step-fields step-fields-narrow"><label class="field"><span>超时时间（秒）</span><input type="number" min="1" max="86400" data-action="seconds" data-index="${index}" value="${Math.max(1, Math.round((node.timeoutMs ?? 300000) / 1000))}"></label><label class="field"><span>失败重试次数</span><input type="number" min="0" max="10" data-action="field" data-field="retries" data-index="${index}" value="${node.retries ?? 0}"></label></div>
      <fieldset class="dependencies"><legend>前置依赖步骤</legend>${dependencyOptions || '<span class="muted-small">暂无其它步骤，可继续添加步骤后选择依赖</span>'}</fieldset>
    </article>`;
  }).join('');
}

function renderEditor() {
  const p = state.pipeline;
  $('editor-title').textContent = p ? p.name : '选择一条流水线';
  $('pipeline-meta').textContent = p
    ? `${p.nodes?.length ?? 0} 个步骤 · 最大并发 ${p.maxConcurrency ?? 2}${state.draft ? ' · 草稿未保存' : ''}`
    : '';
  $('pipeline-hint').textContent = p
    ? `ID: ${p.id} — 点击右侧「触发运行」立即按步骤依赖并发执行，或切到「编排配置」自定义命令。`
    : '选择左侧流水线后，点击「触发运行」即可按 DAG 依赖自动并行执行各步骤。';
  $('pipeline-name').value = p?.name ?? '';
  $('pipeline-id').value = p?.id ?? '';
  $('pipeline-id-hint').textContent = p ? (state.draft ? '新建时自动生成' : '已保存，只读') : '';
  $('max-concurrency').value = p?.maxConcurrency ?? 2;
  $('pipeline-editor').value = p ? JSON.stringify(pipelinePayload(), null, 2) : '';
  renderStepList();
  $('run-pipeline').disabled = !p || state.draft || state.requestPending;
  $('delete-pipeline').disabled = !p || state.draft || state.requestPending;
  $('save-pipeline').disabled = state.requestPending;
}

function definitionsForRun(run) {
  const map = new Map((run.pipelineSnapshot?.nodes ?? []).map((node) => [node.id, node]));
  const layers = [];
  const placed = new Set();
  const layerFor = (id) => (map.get(id).dependsOn ?? []).every((dep) => placed.has(dep));
  let remaining = [...map.keys()];
  while (remaining.length) {
    const layer = remaining.filter(layerFor);
    if (!layer.length) {
      layers.push(remaining);
      break;
    }
    layers.push(layer);
    layer.forEach((id) => placed.add(id));
    remaining = remaining.filter((id) => !placed.has(id));
  }
  return { map, layers };
}

function nodeHtml(node, def) {
  const selected = state.selectedNodeId === node.id || state.openNodes.has(node.id) ? ' open selected' : '';
  const dur = formatDuration(node.startedAt, node.finishedAt);
  const logs = (node.logs ?? [])
    .map((log) => `<div class="log-line log-${escapeHtml(log.stream)}" data-seq="${log.seq}">[${escapeHtml(log.stream)}] ${escapeHtml(log.text)}</div>`)
    .join('');
  return `<article class="node status-${escapeHtml(node.status)}${selected}" data-node="${escapeHtml(node.id)}" tabindex="0">
    <div class="node-title"><span>${escapeHtml(node.name)}</span>${status(node.status)}</div>
    <div class="node-cmd" title="${escapeHtml(def?.command ?? '')}">${escapeHtml(def?.command ?? '')}</div>
    <div class="node-meta"><span>第 ${node.attempt ?? 0} 次尝试</span>${dur ? `<span>· ${escapeHtml(dur)}</span>` : ''}${node.reused ? '<span>· 复用成功结果</span>' : ''}${node.error ? `<span>· ${escapeHtml(node.error)}</span>` : ''}</div>
    <div class="logs" data-logs="${escapeHtml(node.id)}">${logs}</div>
  </article>`;
}

function drawDagEdges(definitions) {
  const statusById = new Map((state.run?.nodes ?? []).map((n) => [n.id, n.status]));
  const svg = document.querySelector('.dag-edges');
  const canvas = document.querySelector('.dag-canvas');
  if (!svg || !canvas) return;
  const w = Math.max(canvas.scrollWidth, canvas.clientWidth);
  const h = Math.max(canvas.scrollHeight, canvas.clientHeight);
  svg.setAttribute('viewBox', `0 0 ${w} ${h}`);
  svg.setAttribute('width', String(w));
  svg.setAttribute('height', String(h));
  svg.innerHTML = `<defs>
    <marker id="arrow-default" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 1 L 10 5 L 0 9 z" fill="#64748b"/></marker>
    <marker id="arrow-succeeded" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 1 L 10 5 L 0 9 z" fill="#22c55e"/></marker>
    <marker id="arrow-failed" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 1 L 10 5 L 0 9 z" fill="#f87171"/></marker>
    <marker id="arrow-running" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 1 L 10 5 L 0 9 z" fill="#60a5fa"/></marker>
  </defs>`;
  const rect = canvas.getBoundingClientRect();
  definitions.forEach((definition) => {
    (definition.dependsOn ?? []).forEach((dep) => {
      const from = document.querySelector(`[data-node="${CSS.escape(dep)}"]`)?.getBoundingClientRect();
      const to = document.querySelector(`[data-node="${CSS.escape(definition.id)}"]`)?.getBoundingClientRect();
      if (!from || !to) return;
      const x1 = from.right - rect.left;
      const y1 = from.top + from.height / 2 - rect.top;
      const x2 = to.left - rect.left - 4;
      const y2 = to.top + to.height / 2 - rect.top;
      const dx = Math.max(28, Math.abs(x2 - x1) * 0.5);
      const depStatus = statusById?.get(dep) ?? 'default';
      const tone = ['succeeded', 'failed', 'running'].includes(depStatus) ? depStatus : 'default';
      const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
      path.setAttribute('d', `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`);
      path.setAttribute('class', `dag-edge dag-edge-${tone}`);
      path.setAttribute('marker-end', `url(#arrow-${tone})`);
      svg.append(path);
    });
  });
}

function scheduleEdges() {
  cancelAnimationFrame(scheduleEdges.frame);
  scheduleEdges.frame = requestAnimationFrame(() => {
    if (!state.run) return;
    const { map } = definitionsForRun(state.run);
    drawDagEdges([...map.values()]);
  });
}

function renderRunActions() {
  const run = state.run;
  if (!run) {
    $('run-actions').innerHTML = '';
    return;
  }
  const canCancel = run.status === 'queued' || run.status === 'running';
  $('run-actions').innerHTML = `${canCancel ? '<button id="cancel-run" class="btn btn-danger btn-sm">取消运行</button>' : ''}${run.status === 'failed' ? '<button id="retry-run" class="btn btn-primary btn-sm">↻ 失败节点续跑</button>' : ''}`;
}

function updateRunSummary() {
  const run = state.run;
  if (!run) {
    $('run-summary').textContent = '点击上方「触发运行」或左侧任意一条历史记录查看执行进度与依赖流向';
    return;
  }
  const dur = formatDuration(run.startedAt, run.finishedAt);
  $('run-summary').innerHTML = `<strong>${escapeHtml(run.pipelineSnapshot?.name ?? run.pipelineId)}</strong>${status(run.status)}<span>创建于 ${formatDate(run.createdAt)}</span>${dur ? `<span>· 耗时 ${escapeHtml(dur)}</span>` : ''}`;
  renderRunActions();
}

function renderInspector() {
  const run = state.run;
  const box = $('inspector-logs');
  if (!run || !state.selectedNodeId) {
    $('inspector-title').textContent = '步骤日志检查器';
    $('inspector-meta').textContent = '点击流程图中的任意节点卡片，在此查看完整实时 stdout / stderr 输出';
    box.innerHTML = '<div class="empty-state">尚未选中执行节点</div>';
    return;
  }
  const node = run.nodes.find((item) => item.id === state.selectedNodeId);
  const def = (run.pipelineSnapshot?.nodes ?? []).find((item) => item.id === state.selectedNodeId);
  if (!node) return;
  $('inspector-title').textContent = `日志 · ${node.name}`;
  const exitText = node.exitCode !== null && node.exitCode !== undefined ? `退出码 ${node.exitCode}` : '';
  $('inspector-meta').innerHTML = `${status(node.status)}<code>${escapeHtml(def?.command ?? '')}</code>${exitText ? `<span>· ${escapeHtml(exitText)}</span>` : ''}${node.logsTruncated ? '<span>· 日志已截断</span>' : ''}`;

  const needle = state.logFilter.trim().toLowerCase();
  const filtered = (node.logs ?? []).filter((log) => !needle || String(log.text ?? '').toLowerCase().includes(needle));
  const nearBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 32;
  box.textContent = '';
  if (!filtered.length) {
    const empty = document.createElement('div');
    empty.className = 'empty-state';
    empty.textContent = needle ? '没有匹配该关键字的日志' : '暂无日志输出';
    box.append(empty);
    return;
  }
  const frag = document.createDocumentFragment();
  for (const log of filtered) {
    const line = document.createElement('div');
    line.className = `log-line log-${log.stream}`;
    line.dataset.seq = String(log.seq);
    line.textContent = `[${log.stream}] ${log.text}`;
    frag.append(line);
  }
  box.append(frag);
  if (nearBottom) box.scrollTop = box.scrollHeight;
}

function selectNode(nodeId) {
  state.selectedNodeId = nodeId;
  state.openNodes = new Set([nodeId]);
  document.querySelectorAll('[data-node]').forEach((el) => {
    const active = el.dataset.node === nodeId;
    el.classList.toggle('selected', active);
    el.classList.toggle('open', active);
  });
  renderInspector();
}

function renderRun() {
  const run = state.run;
  updateRunSummary();
  if (!run) {
    $('dag').innerHTML = '<div class="dag-empty">还没有选中运行记录 — 点击右上角「▶ 触发运行」体验 DAG 并行编排</div>';
    renderInspector();
    return;
  }
  const { map, layers } = definitionsForRun(run);
  const nodes = new Map(run.nodes.map((node) => [node.id, node]));
  if (!state.selectedNodeId || !nodes.has(state.selectedNodeId)) {
    state.selectedNodeId = run.nodes.find((n) => n.status === 'failed')?.id ?? run.nodes[0]?.id ?? null;
    if (state.selectedNodeId) state.openNodes = new Set([state.selectedNodeId]);
  }
  $('dag').innerHTML = `<div class="dag-canvas">
    <svg class="dag-edges" aria-hidden="true"></svg>
    ${layers
      .map(
        (layer, idx) =>
          `<div class="dag-layer"><div class="stage-label">阶段 ${idx + 1}</div>${layer
            .map((id) => nodeHtml(nodes.get(id) ?? { id, name: map.get(id).name, status: 'pending', logs: [] }, map.get(id)))
            .join('')}</div>`,
      )
      .join('')}
  </div>`;
  document.querySelectorAll('[data-node]').forEach((el) => {
    el.addEventListener('click', () => selectNode(el.dataset.node));
  });
  scheduleEdges();
  renderInspector();
}

function applyNodeStatus(data) {
  if (!state.run) return;
  const node = state.run.nodes.find((item) => item.id === data.nodeId);
  const element = document.querySelector(`[data-node="${CSS.escape(data.nodeId)}"]`);
  if (!node || !element) return;
  node.status = data.status;
  node.attempt = data.attempt ?? node.attempt;
  node.error = data.error ?? node.error;
  node.exitCode = data.exitCode ?? node.exitCode;
  node.reused = Boolean(data.reused ?? node.reused);
  if (data.status === 'running' && !node.startedAt) node.startedAt = data.timestamp;
  if (['succeeded', 'failed', 'cancelled', 'skipped'].includes(data.status)) node.finishedAt = data.timestamp;
  const active = state.selectedNodeId === node.id ? ' open selected' : '';
  element.className = `node status-${escapeHtml(node.status)}${active}`;
  element.querySelector('.node-title').innerHTML = `<span>${escapeHtml(node.name)}</span>${status(node.status)}`;
  const dur = formatDuration(node.startedAt, node.finishedAt);
  element.querySelector('.node-meta').innerHTML = `<span>第 ${node.attempt ?? 0} 次尝试</span>${dur ? `<span>· ${escapeHtml(dur)}</span>` : ''}${node.reused ? '<span>· 复用成功结果</span>' : ''}${node.error ? `<span>· ${escapeHtml(node.error)}</span>` : ''}`;
  scheduleEdges();
  if (state.selectedNodeId === node.id) renderInspector();
}

function applyLog(data) {
  if (!state.run || !data.nodeId || !Number.isInteger(data.seq)) return;
  const node = state.run.nodes.find((item) => item.id === data.nodeId);
  if (!node) return;
  node.logs ??= [];
  if (node.logs.some((log) => log.seq === data.seq)) return;
  node.logs.push({ seq: data.seq, timestamp: data.timestamp, stream: data.stream, text: data.text });
  if (state.selectedNodeId === data.nodeId) renderInspector();
}

function syncRunListStatus(runId, newStatus, finishedAt) {
  const item = state.runs.find((r) => r.id === runId);
  if (item) {
    item.status = newStatus;
    if (finishedAt) item.finishedAt = finishedAt;
  }
}

function applyEvent(event) {
  if (!state.run || event.data?.runId !== state.run.id) return;
  if (event.type === 'node_log') {
    applyLog(event.data);
  } else if (event.type === 'node_status') {
    applyNodeStatus(event.data);
  } else if (event.type === 'run_status' || event.type === 'run_done') {
    state.run.status = event.data.status;
    if (event.data.finishedAt) state.run.finishedAt = event.data.finishedAt;
    syncRunListStatus(state.run.id, event.data.status, event.data.finishedAt);
    updateRunSummary();
    renderRuns();
    if (event.type === 'run_done' && state.source) {
      state.source.close();
      state.source = null;
      setConnection('运行已结束');
    }
  }
}

function subscribe(run, token) {
  state.source?.close();
  state.source = null;
  if (['succeeded', 'failed', 'cancelled'].includes(run.status)) {
    setConnection('运行已结束');
    return;
  }
  const source = new EventSource(`/api/runs/${encodeURIComponent(run.id)}/events`);
  state.source = source;
  source.onopen = () => {
    if (token === state.selectRunToken) setConnection('实时流式推送');
  };
  for (const type of ['run_status', 'node_status', 'node_log', 'run_done']) {
    source.addEventListener(type, (event) => {
      if (token !== state.selectRunToken || state.run?.id !== run.id || !state.source) return;
      try {
        applyEvent({ type, data: JSON.parse(event.data) });
      } catch (error) {
        setFeedback('run-feedback', error.message, 'error');
      }
    });
  }
  source.onerror = () => {
    if (token === state.selectRunToken && state.run?.id === run.id && state.source) {
      setConnection('连接中断', true);
    }
  };
}

async function loadPipelines() {
  state.pipelines = (await request('/api/pipelines')).pipelines;
  renderPipelines();
  if (!state.pipeline && state.pipelines[0]) {
    await selectPipeline(state.pipelines[0].id);
  } else {
    renderEditor();
  }
}

async function loadRuns() {
  state.runs = (await request('/api/runs')).runs;
  renderRuns();
  if (!state.run && state.runs[0]) {
    await selectRun(state.runs[0].id);
  }
}

async function selectPipeline(id) {
  state.pipeline = await request(`/api/pipelines/${encodeURIComponent(id)}`);
  state.draft = false;
  setFeedback('editor-error', '');
  renderPipelines();
  renderEditor();
}

async function selectRun(id) {
  const token = ++state.selectRunToken;
  state.source?.close();
  state.source = null;
  setFeedback('run-feedback', '');
  const run = await request(`/api/runs/${encodeURIComponent(id)}`);
  if (token !== state.selectRunToken) return;
  state.run = run;
  syncRunListStatus(run.id, run.status, run.finishedAt);
  state.selectedNodeId = null;
  state.openNodes = new Set();
  switchTab('dashboard');
  renderRun();
  renderRuns();
  subscribe(run, token);
}

async function savePipeline() {
  if (state.requestPending) return;
  state.requestPending = true;
  renderEditor();
  try {
    const parsed = pipelinePayload();
    if (!parsed) throw new Error('请先选择或新建一条流水线');
    $('pipeline-editor').value = JSON.stringify(parsed, null, 2);
    state.pipeline = await request(`/api/pipelines/${encodeURIComponent(parsed.id)}`, {
      method: 'PUT',
      body: JSON.stringify(parsed),
    });
    state.draft = false;
    await loadPipelines();
    setFeedback('editor-error', '配置已保存', 'success');
  } catch (error) {
    setFeedback('editor-error', error.message, 'error');
  } finally {
    state.requestPending = false;
    renderEditor();
  }
}

async function deletePipeline() {
  if (!state.pipeline || state.requestPending || !window.confirm(`确认删除流水线「${state.pipeline.name}」？`)) return;
  state.requestPending = true;
  renderEditor();
  try {
    await request(`/api/pipelines/${encodeURIComponent(state.pipeline.id)}`, { method: 'DELETE' });
    state.pipeline = null;
    await loadPipelines();
    setFeedback('editor-error', '已删除流水线', 'success');
  } catch (error) {
    setFeedback('editor-error', error.message, 'error');
  } finally {
    state.requestPending = false;
    renderEditor();
  }
}

async function runPipeline() {
  if (!state.pipeline || state.draft || state.requestPending) return;
  state.requestPending = true;
  renderEditor();
  try {
    const run = await request(`/api/pipelines/${encodeURIComponent(state.pipeline.id)}/runs`, { method: 'POST' });
    switchTab('dashboard');
    await loadRuns();
    await selectRun(run.id);
  } catch (error) {
    setFeedback('run-feedback', error.message, 'error');
  } finally {
    state.requestPending = false;
    renderEditor();
  }
}

async function runAction(action) {
  const button = $(action === 'cancel' ? 'cancel-run' : 'retry-run');
  if (button) button.disabled = true;
  try {
    const run = await request(`/api/runs/${encodeURIComponent(state.run.id)}/${action}`, { method: 'POST' });
    await loadRuns();
    await selectRun(run.id);
  } catch (error) {
    setFeedback('run-feedback', error.message, 'error');
    if (button) button.disabled = false;
  }
}

$('new-pipeline').addEventListener('click', () => {
  state.pipeline = {
    id: `pipeline-${Date.now()}`,
    name: '新建流水线',
    maxConcurrency: 2,
    nodes: [defaultNode(0)],
  };
  state.draft = true;
  renderPipelines();
  renderEditor();
  switchTab('editor');
});
$('pipeline-name').addEventListener('input', (event) => {
  if (!state.pipeline) return;
  state.pipeline.name = event.target.value;
  $('editor-title').textContent = state.pipeline.name || '未命名流水线';
  $('pipeline-editor').value = JSON.stringify(pipelinePayload(), null, 2);
});
$('max-concurrency').addEventListener('input', (event) => {
  if (!state.pipeline) return;
  state.pipeline.maxConcurrency = Number(event.target.value);
  $('pipeline-editor').value = JSON.stringify(pipelinePayload(), null, 2);
});
$('add-step').addEventListener('click', () => {
  if (!state.pipeline) return;
  state.pipeline.nodes.push(defaultNode(state.pipeline.nodes.length));
  renderEditor();
});
$('step-list').addEventListener('input', (event) => {
  const target = event.target;
  const index = Number(target.dataset.index);
  if (!Number.isInteger(index) || !state.pipeline?.nodes[index]) return;
  if (target.dataset.action === 'field') state.pipeline.nodes[index][target.dataset.field] = target.dataset.field === 'retries' ? Number(target.value) : target.value;
  if (target.dataset.action === 'seconds') state.pipeline.nodes[index].timeoutMs = Number(target.value) * 1000;
  const heading = target.closest('.step-card')?.querySelector('.step-heading strong');
  if (heading && target.dataset.field === 'name') heading.textContent = target.value || `步骤 ${index + 1}`;
  $('pipeline-editor').value = JSON.stringify(pipelinePayload(), null, 2);
});
$('step-list').addEventListener('change', (event) => {
  const target = event.target;
  const index = Number(target.dataset.index);
  if (target.dataset.action !== 'dependency' || !state.pipeline?.nodes[index]) return;
  const deps = new Set(state.pipeline.nodes[index].dependsOn ?? []);
  if (target.checked) deps.add(target.dataset.dep); else deps.delete(target.dataset.dep);
  state.pipeline.nodes[index].dependsOn = [...deps];
  $('pipeline-editor').value = JSON.stringify(pipelinePayload(), null, 2);
});
$('step-list').addEventListener('click', (event) => {
  const button = event.target.closest('[data-action]');
  if (!button || !state.pipeline) return;
  const index = Number(button.dataset.index);
  if (button.dataset.action === 'preset') state.pipeline.nodes[index].command = button.dataset.command;
  if (button.dataset.action === 'remove' && state.pipeline.nodes.length > 1) {
    const removed = state.pipeline.nodes.splice(index, 1)[0].id;
    state.pipeline.nodes.forEach((node) => { node.dependsOn = (node.dependsOn ?? []).filter((id) => id !== removed); });
  }
  if (button.dataset.action === 'move-up' && index > 0) [state.pipeline.nodes[index - 1], state.pipeline.nodes[index]] = [state.pipeline.nodes[index], state.pipeline.nodes[index - 1]];
  if (button.dataset.action === 'move-down' && index < state.pipeline.nodes.length - 1) [state.pipeline.nodes[index], state.pipeline.nodes[index + 1]] = [state.pipeline.nodes[index + 1], state.pipeline.nodes[index]];
  renderEditor();
});
$('pipeline-editor').addEventListener('input', () => {
  try {
    const parsed = JSON.parse($('pipeline-editor').value);
    if (parsed?.id && Array.isArray(parsed.nodes)) {
      state.pipeline = parsed;
      setFeedback('editor-error', '已从 JSON 同步到表单', 'success');
    }
  } catch {
    setFeedback('editor-error', 'JSON 格式暂不可解析，修正后会同步到表单', 'error');
  }
});
$('pipeline-editor').addEventListener('change', () => {
  if (state.pipeline) renderEditor();
});
$('tab-dashboard').addEventListener('click', () => switchTab('dashboard'));
$('tab-editor').addEventListener('click', () => switchTab('editor'));
$('save-pipeline').addEventListener('click', savePipeline);
$('delete-pipeline').addEventListener('click', deletePipeline);
$('run-pipeline').addEventListener('click', runPipeline);
$('refresh-runs').addEventListener('click', () => loadRuns().catch((error) => setFeedback('run-feedback', error.message, 'error')));
$('run-actions').addEventListener('click', (event) => {
  if (event.target.id === 'cancel-run') runAction('cancel');
  if (event.target.id === 'retry-run') runAction('retry');
});
$('log-filter').addEventListener('input', (event) => {
  state.logFilter = event.target.value;
  renderInspector();
});
$('copy-logs').addEventListener('click', async () => {
  const text = $('inspector-logs').innerText;
  try {
    await navigator.clipboard.writeText(text);
    setFeedback('run-feedback', '已复制当前日志', 'success');
  } catch {
    setFeedback('run-feedback', '复制失败（浏览器未授权剪贴板）', 'error');
  }
});

if (typeof ResizeObserver !== 'undefined') new ResizeObserver(scheduleEdges).observe($('dag'));
window.addEventListener('resize', scheduleEdges);
window.addEventListener('beforeunload', () => state.source?.close());

Promise.all([loadPipelines(), loadRuns()])
  .then(() => {
    setConnection('服务已就绪');
    if (!state.run) renderRun();
  })
  .catch((error) => {
    setConnection('服务不可用', true);
    setFeedback('run-feedback', error.message, 'error');
  });
