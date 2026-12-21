const state = { pipelines: [], runs: [], pipeline: null, run: null, source: null };
const $ = (id) => document.getElementById(id);

function setError(message = '') { $('editor-error').textContent = message; }
function status(value) { return `<span class="status status-${value}">${value}</span>`; }
function formatDate(value) { return value ? new Date(value).toLocaleString() : '—'; }

async function request(url, options = {}) {
  const response = await fetch(url, { headers: { 'Accept': 'application/json', ...(options.body ? { 'Content-Type': 'application/json' } : {}) }, ...options });
  if (!response.ok) {
    let message = `${response.status} ${response.statusText}`;
    try { const payload = await response.json(); message = payload.error?.message ?? message; } catch {}
    throw new Error(message);
  }
  return response.status === 204 ? null : response.json();
}

function renderPipelines() {
  $('pipeline-list').innerHTML = state.pipelines.length ? state.pipelines.map((pipeline) => `<div class="pipeline-item ${state.pipeline?.id === pipeline.id ? 'selected' : ''}" data-pipeline="${pipeline.id}"><strong>${escapeHtml(pipeline.name)}</strong><span class="muted">${pipeline.nodes.length} 个节点</span></div>`).join('') : '<p class="muted">暂无流水线</p>';
  document.querySelectorAll('[data-pipeline]').forEach((item) => item.addEventListener('click', () => selectPipeline(item.dataset.pipeline)));
}
function renderRuns() {
  $('run-list').innerHTML = state.runs.length ? state.runs.map((run) => `<div class="run-item ${state.run?.id === run.id ? 'selected' : ''}" data-run="${run.id}"><div class="run-row"><strong>${escapeHtml(run.pipelineName ?? run.pipelineId)}</strong>${status(run.status)}<span class="date muted">${formatDate(run.createdAt)}</span></div></div>`).join('') : '<p class="muted">暂无运行记录</p>';
  document.querySelectorAll('[data-run]').forEach((item) => item.addEventListener('click', () => selectRun(item.dataset.run)));
}
function renderEditor() {
  $('editor-title').textContent = state.pipeline ? `编辑 ${state.pipeline.name}` : 'Pipeline JSON';
  $('pipeline-editor').value = state.pipeline ? JSON.stringify(state.pipeline, null, 2) : '';
  $('run-pipeline').disabled = !state.pipeline;
}
function renderRun() {
  const run = state.run;
  if (!run) { $('run-summary').textContent = '选择一个运行查看详情'; $('dag').innerHTML = ''; $('run-actions').innerHTML = ''; return; }
  $('run-summary').innerHTML = `<strong>${escapeHtml(run.pipelineSnapshot?.name ?? run.pipelineId)}</strong>　${status(run.status)}　创建于 ${formatDate(run.createdAt)}`;
  const canCancel = run.status === 'queued' || run.status === 'running';
  $('run-actions').innerHTML = `${canCancel ? '<button id="cancel-run">取消</button>' : ''}${run.status === 'failed' ? '<button id="retry-run">失败节点续跑</button>' : ''}`;
  $('cancel-run')?.addEventListener('click', () => runAction('cancel'));
  $('retry-run')?.addEventListener('click', () => runAction('retry'));
  const nodes = run.nodes ?? [];
  const definitions = run.pipelineSnapshot?.nodes ?? [];
  const byId = new Map(definitions.map((node) => [node.id, node]));
  const layers = new Map();
  const visiting = new Set();
  const layerFor = (id) => {
    if (layers.has(id)) return layers.get(id);
    if (visiting.has(id)) return 0;
    visiting.add(id);
    const definition = byId.get(id);
    const layer = Math.max(0, ...(definition?.dependsOn ?? []).map((parent) => layerFor(parent) + 1));
    visiting.delete(id);
    layers.set(id, layer);
    return layer;
  };
  nodes.forEach((node) => layerFor(node.id));
  const grouped = [];
  definitions.forEach((definition) => {
    const node = nodes.find((item) => item.id === definition.id);
    if (!node) return;
    const layer = layers.get(node.id) ?? 0;
    (grouped[layer] ??= []).push(node);
  });
  $('dag').innerHTML = `<div class="dag-canvas"><svg class="dag-edges" aria-hidden="true"><defs><marker id="dag-arrow" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="currentColor"></path></marker></defs></svg>${grouped.map((items) => `<div class="dag-layer">${items.map((node) => { const logs = (node.logs ?? []).map((log) => `[${log.stream}] ${log.text}`).join(''); return `<article class="node ${node.status}" data-node="${node.id}"><div class="node-title"><span>${escapeHtml(node.name)}</span>${status(node.status)}</div><div class="muted">尝试 ${node.attempt ?? 0}${node.error ? `　${escapeHtml(node.error)}` : ''}</div><pre class="logs">${escapeHtml(logs)}</pre></article>`; }).join('')}</div>`).join('')}</div>`;
  document.querySelectorAll('[data-node]').forEach((node) => node.addEventListener('click', () => node.classList.toggle('open')));
  requestAnimationFrame(() => drawDagEdges(definitions));
}

function drawDagEdges(definitions) {
  const canvas = document.querySelector('.dag-canvas');
  const svg = document.querySelector('.dag-edges');
  if (!canvas || !svg) return;
  const canvasRect = canvas.getBoundingClientRect();
  svg.setAttribute('width', String(canvas.scrollWidth));
  svg.setAttribute('height', String(canvas.scrollHeight));
  svg.setAttribute('viewBox', `0 0 ${canvas.scrollWidth} ${canvas.scrollHeight}`);
  svg.querySelectorAll('line').forEach((line) => line.remove());
  definitions.forEach((definition) => {
    const child = canvas.querySelector(`[data-node="${definition.id}"]`);
    if (!child) return;
    const childRect = child.getBoundingClientRect();
    for (const parentId of definition.dependsOn ?? []) {
      const parent = canvas.querySelector(`[data-node="${parentId}"]`);
      if (!parent) continue;
      const parentRect = parent.getBoundingClientRect();
      const line = document.createElementNS('http://www.w3.org/2000/svg', 'line');
      line.setAttribute('x1', String(parentRect.left - canvasRect.left + parentRect.width / 2));
      line.setAttribute('y1', String(parentRect.top - canvasRect.top + parentRect.height));
      line.setAttribute('x2', String(childRect.left - canvasRect.left + childRect.width / 2));
      line.setAttribute('y2', String(childRect.top - canvasRect.top));
      line.setAttribute('marker-end', 'url(#dag-arrow)');
      line.setAttribute('class', 'dag-edge');
      svg.appendChild(line);
    }
  });
}

async function loadPipelines() {
  state.pipelines = (await request('/api/pipelines')).pipelines;
  renderPipelines();
  if (!state.pipeline && state.pipelines[0]) await selectPipeline(state.pipelines[0].id);
}
async function loadRuns() { state.runs = (await request('/api/runs')).runs; renderRuns(); }
async function selectPipeline(id) { state.pipeline = await request(`/api/pipelines/${encodeURIComponent(id)}`); renderPipelines(); renderEditor(); setError(''); }
async function selectRun(id) {
  state.source?.close();
  state.run = await request(`/api/runs/${encodeURIComponent(id)}`); renderRuns(); renderRun();
  if (['queued', 'running'].includes(state.run.status)) connectEvents(id);
}
function connectEvents(id) {
  const source = new EventSource(`/api/runs/${encodeURIComponent(id)}/events`);
  state.source = source; $('connection').textContent = '实时连接';
  source.onerror = () => { $('connection').textContent = '连接重试中'; };
  ['run_status', 'node_status', 'node_log', 'run_done'].forEach((type) => source.addEventListener(type, (event) => {
    const data = JSON.parse(event.data);
    if (type === 'run_status' || type === 'run_done') state.run.status = data.status;
    if (type === 'node_status') { const node = state.run.nodes.find((item) => item.id === data.nodeId); if (node) Object.assign(node, data); }
    if (type === 'node_log') { const node = state.run.nodes.find((item) => item.id === data.nodeId); if (node) (node.logs ??= []).push(data); }
    renderRun(); renderRuns();
    if (type === 'run_done') { source.close(); loadRuns().catch((error) => setError(error.message)); }
  }));
}
async function savePipeline() {
  try {
    const value = JSON.parse($('pipeline-editor').value);
    if (!value.id) throw new Error('Pipeline 必须包含 id');
    state.pipeline = await request(`/api/pipelines/${encodeURIComponent(value.id)}`, { method: 'PUT', body: JSON.stringify(value) });
    await loadPipelines(); setError('已保存');
  } catch (error) { setError(error.message); }
}
async function runPipeline() {
  try { const run = await request(`/api/pipelines/${encodeURIComponent(state.pipeline.id)}/runs`, { method: 'POST' }); await loadRuns(); await selectRun(run.id); } catch (error) { setError(error.message); }
}
async function runAction(action) {
  const button = action === 'cancel' ? $('cancel-run') : $('retry-run');
  if (button) button.disabled = true;
  try { const run = await request(`/api/runs/${encodeURIComponent(state.run.id)}/${action}`, { method: 'POST' }); await loadRuns(); await selectRun(run.id); }
  catch (error) { $('run-summary').textContent = error.message; if (button) button.disabled = false; }
}
function escapeHtml(value) { return String(value ?? '').replace(/[&<>'"]/g, (char) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', "'": '&#39;', '"': '&quot;' }[char])); }

$('new-pipeline').addEventListener('click', () => { state.pipeline = { id: `pipeline-${Date.now()}`, name: '新流水线', nodes: [{ id: 'step', name: '步骤', command: 'node -e "console.log(\'完成\')"', dependsOn: [], env: {}, timeoutMs: 300000, retries: 0 }] }; renderPipelines(); renderEditor(); });
$('save-pipeline').addEventListener('click', savePipeline);
$('run-pipeline').addEventListener('click', runPipeline);
$('refresh-runs').addEventListener('click', () => loadRuns().catch((error) => setError(error.message)));
Promise.all([loadPipelines(), loadRuns()]).catch((error) => { $('connection').textContent = '服务不可用'; setError(error.message); });
