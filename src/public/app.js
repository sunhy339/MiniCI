const state = {
  pipelines: [], runs: [], pipeline: null, run: null, source: null,
  openNodes: new Set(), selectedNodeId: null, selectRunToken: 0,
  draft: false, requestPending: false
};
const $ = id => document.getElementById(id);

function setError(message = '') { $('editor-error').textContent = message; }
function setRunFeedback(message = '') { $('run-feedback').textContent = message; }
function status(value) { return `<span class="status status-${escapeHtml(value)}">${escapeHtml(value)}</span>`; }
function formatDate(value) { return value ? new Date(value).toLocaleString() : '—'; }

async function request(url, options = {}) {
  const response = await fetch(url, { headers: { Accept: 'application/json', ...(options.body ? { 'Content-Type': 'application/json' } : {}) }, ...options });
  if (!response.ok) {
    let message = `${response.status} ${response.statusText}`;
    try { message = (await response.json()).error?.message ?? message; } catch {}
    throw new Error(message);
  }
  return response.status === 204 ? null : response.json();
}

function renderPipelines() {
  $('pipeline-list').innerHTML = state.pipelines.length
    ? state.pipelines.map(pipeline => `<div class="pipeline-item ${state.pipeline?.id === pipeline.id ? 'selected' : ''}" data-pipeline="${escapeHtml(pipeline.id)}"><strong>${escapeHtml(pipeline.name)}</strong><span class="muted">${pipeline.nodes.length} 个节点</span></div>`).join('')
    : '<p class="muted">暂无流水线</p>';
  document.querySelectorAll('[data-pipeline]').forEach(item => item.addEventListener('click', () => selectPipeline(item.dataset.pipeline)));
}
function renderRuns() {
  $('run-list').innerHTML = state.runs.length
    ? state.runs.map(run => `<div class="run-item ${state.run?.id === run.id ? 'selected' : ''}" data-run="${escapeHtml(run.id)}"><div class="run-row"><strong>${escapeHtml(run.pipelineName ?? run.pipelineId)}</strong>${status(run.status)}<span class="date muted">${formatDate(run.createdAt)}</span></div></div>`).join('')
    : '<p class="muted">暂无运行记录</p>';
  document.querySelectorAll('[data-run]').forEach(item => item.addEventListener('click', () => selectRun(item.dataset.run)));
}
function renderEditor() {
  $('editor-title').textContent = state.pipeline ? `编辑 ${state.pipeline.name}` : 'Pipeline JSON';
  $('pipeline-editor').value = state.pipeline ? JSON.stringify(state.pipeline, null, 2) : '';
  $('run-pipeline').disabled = !state.pipeline || state.draft || state.requestPending;
  $('delete-pipeline').disabled = !state.pipeline || state.draft || state.requestPending;
}
function nodeHtml(node) {
  const open = state.openNodes.has(node.id) ? ' open' : '';
  const logs = (node.logs ?? []).map(log => `<div class="log-line log-${escapeHtml(log.stream)}" data-seq="${log.seq}">[${escapeHtml(log.stream)}] ${escapeHtml(log.text)}</div>`).join('');
  return `<article class="node status-${escapeHtml(node.status)}${open}" data-node="${escapeHtml(node.id)}"><div class="node-title"><span>${escapeHtml(node.name)}</span>${status(node.status)}</div><div class="node-meta">attempt ${node.attempt ?? 0}${node.reused ? ' · reused' : ''}${node.error ? ` · ${escapeHtml(node.error)}` : ''}</div><div class="logs" data-logs="${escapeHtml(node.id)}">${logs}</div></article>`;
}
function definitionsForRun(run) {
  const map = new Map((run.pipelineSnapshot?.nodes ?? []).map(node => [node.id, node]));
  const layers = [], placed = new Set();
  const layerFor = (id) => (map.get(id).dependsOn ?? []).every(dep => placed.has(dep));
  let remaining = [...map.keys()];
  while (remaining.length) {
    const layer = remaining.filter(layerFor);
    if (!layer.length) { layers.push(remaining); break; }
    layers.push(layer); layer.forEach(id => placed.add(id)); remaining = remaining.filter(id => !placed.has(id));
  }
  return { map, layers };
}
function drawDagEdges(definitions) {
  const svg = document.querySelector('.dag-edges');
  const canvas = document.querySelector('.dag-canvas');
  if (!svg || !canvas) return;
  svg.setAttribute('viewBox', `0 0 ${canvas.scrollWidth} ${canvas.scrollHeight}`);
  svg.innerHTML = '';
  const rect = canvas.getBoundingClientRect();
  definitions.forEach(definition => (definition.dependsOn ?? []).forEach(dep => {
    const from = document.querySelector(`[data-node="${CSS.escape(dep)}"]`)?.getBoundingClientRect();
    const to = document.querySelector(`[data-node="${CSS.escape(definition.id)}"]`)?.getBoundingClientRect();
    if (!from || !to) return;
    const x1 = from.right - rect.left, y1 = from.top + from.height / 2 - rect.top;
    const x2 = to.left - rect.left, y2 = to.top + to.height / 2 - rect.top;
    const bend = Math.max(30, (x2 - x1) / 2);
    const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    path.setAttribute('d', `M ${x1} ${y1} C ${x1 + bend} ${y1}, ${x2 - bend} ${y2}, ${x2} ${y2}`);
    path.setAttribute('class', 'dag-edge'); svg.append(path);
  }));
}
function scheduleEdges() { cancelAnimationFrame(scheduleEdges.frame); scheduleEdges.frame = requestAnimationFrame(() => { if (state.run) drawDagEdges([...definitionsForRun(state.run).map.values()]); }); }
function renderRun() {
  const run = state.run;
  if (!run) { $('run-summary').textContent = '选择一个运行查看详情'; $('dag').innerHTML = ''; $('run-actions').innerHTML = ''; return; }
  $('run-summary').innerHTML = `<strong>${escapeHtml(run.pipelineSnapshot?.name ?? run.pipelineId)}</strong>　${status(run.status)}　创建于 ${formatDate(run.createdAt)}`;
  const canCancel = run.status === 'queued' || run.status === 'running';
  $('run-actions').innerHTML = `${canCancel ? '<button id="cancel-run">取消</button>' : ''}${run.status === 'failed' ? '<button id="retry-run">失败节点续跑</button>' : ''}`;
  const { map, layers } = definitionsForRun(run);
  const nodes = new Map(run.nodes.map(node => [node.id, node]));
  $('dag').innerHTML = `<div class="dag-canvas"><svg class="dag-edges" aria-hidden="true"></svg>${layers.map(layer => `<div class="dag-layer">${layer.map(id => nodeHtml(nodes.get(id) ?? { id, name: map.get(id).name, status: 'pending', logs: [] })).join('')}</div>`).join('')}</div>`;
  document.querySelectorAll('[data-node]').forEach(node => node.addEventListener('click', () => { const id = node.dataset.node; state.openNodes.has(id) ? state.openNodes.delete(id) : state.openNodes.add(id); node.classList.toggle('open', state.openNodes.has(id)); }));
  drawDagEdges([...map.values()]);
}
function updateRunSummary() { if (state.run) $('run-summary').innerHTML = `<strong>${escapeHtml(state.run.pipelineSnapshot?.name ?? state.run.pipelineId)}</strong>　${status(state.run.status)}　创建于 ${formatDate(state.run.createdAt)}`; }
function applyNodeStatus(data) {
  if (!state.run) return;
  const node = state.run.nodes.find(item => item.id === data.nodeId);
  const element = document.querySelector(`[data-node="${CSS.escape(data.nodeId)}"]`);
  if (!node || !element) return;
  node.status = data.status; node.attempt = data.attempt ?? node.attempt; node.error = data.error ?? node.error; node.exitCode = data.exitCode ?? node.exitCode; node.reused = Boolean(data.reused ?? node.reused);
  element.className = `node status-${escapeHtml(node.status)}${state.openNodes.has(node.id) ? ' open' : ''}`;
  element.querySelector('.node-title').innerHTML = `<span>${escapeHtml(node.name)}</span>${status(node.status)}`;
  element.querySelector('.node-meta').textContent = `attempt ${node.attempt ?? 0}${node.reused ? ' · reused' : ''}${node.error ? ` · ${node.error}` : ''}`;
}
function applyLog(data) {
  if (!state.run || !data.nodeId || !Number.isInteger(data.seq)) return;
  const node = state.run.nodes.find(item => item.id === data.nodeId);
  if (!node) return;
  node.logs ??= [];
  if (node.logs.some(log => log.seq === data.seq)) return;
  const log = { seq: data.seq, timestamp: data.timestamp, stream: data.stream, text: data.text };
  node.logs.push(log);
  const container = document.querySelector(`[data-logs="${CSS.escape(data.nodeId)}"]`);
  if (!container) return;
  const nearBottom = container.scrollHeight - container.scrollTop - container.clientHeight < 24;
  const line = document.createElement('div'); line.className = `log-line log-${data.stream}`; line.dataset.seq = String(data.seq); line.textContent = `[${data.stream}] ${data.text}`; container.append(line);
  if (nearBottom) container.scrollTop = container.scrollHeight;
}
function applyEvent(event) {
  if (!state.run || event.data?.runId !== state.run.id) return;
  if (event.type === 'node_log') applyLog(event.data);
  else if (event.type === 'node_status') applyNodeStatus(event.data);
  else if (event.type === 'run_status' || event.type === 'run_done') { state.run.status = event.data.status; updateRunSummary(); renderRuns(); if (event.type === 'run_done' && state.source) { state.source.close(); state.source = null; $('connection').textContent = '已结束'; } }
}
function subscribe(run, token) {
  state.source?.close(); state.source = new EventSource(`/api/runs/${encodeURIComponent(run.id)}/events`);
  for (const type of ['run_status', 'node_status', 'node_log', 'run_done']) state.source.addEventListener(type, event => { if (token !== state.selectRunToken || state.run?.id !== run.id || !state.source) return; try { applyEvent({ type, data: JSON.parse(event.data) }); } catch (error) { setRunFeedback(error.message); } });
  state.source.onerror = () => { if (token === state.selectRunToken && state.run?.id === run.id) $('connection').textContent = '连接中断'; };
}
async function loadPipelines() { state.pipelines = (await request('/api/pipelines')).pipelines; renderPipelines(); if (!state.pipeline && state.pipelines[0]) await selectPipeline(state.pipelines[0].id); }
async function loadRuns() { state.runs = (await request('/api/runs')).runs; renderRuns(); }
async function selectPipeline(id) { state.pipeline = await request(`/api/pipelines/${encodeURIComponent(id)}`); state.draft = false; setError(''); renderPipelines(); renderEditor(); }
async function selectRun(id) { const token = ++state.selectRunToken; state.source?.close(); state.source = null; const run = await request(`/api/runs/${encodeURIComponent(id)}`); if (token !== state.selectRunToken) return; state.run = run; state.openNodes = new Set(); renderRun(); renderRuns(); subscribe(run, token); }
async function savePipeline() { if (state.requestPending) return; state.requestPending = true; renderEditor(); try { state.pipeline = await request(`/api/pipelines/${encodeURIComponent(JSON.parse($('pipeline-editor').value).id)}`, { method: 'PUT', body: $('pipeline-editor').value }); state.draft = false; await loadPipelines(); setError('已保存'); } catch (error) { setError(error.message); } finally { state.requestPending = false; renderEditor(); } }
async function deletePipeline() { if (!state.pipeline || state.requestPending || !window.confirm(`删除 ${state.pipeline.name}？`)) return; state.requestPending = true; renderEditor(); try { await request(`/api/pipelines/${encodeURIComponent(state.pipeline.id)}`, { method: 'DELETE' }); state.pipeline = null; await loadPipelines(); setError('已删除'); } catch (error) { setError(error.message); } finally { state.requestPending = false; renderEditor(); } }
async function runPipeline() { try { const run = await request(`/api/pipelines/${encodeURIComponent(state.pipeline.id)}/runs`, { method: 'POST' }); await loadRuns(); await selectRun(run.id); } catch (error) { setRunFeedback(error.message); } }
async function runAction(action) { const button = $(action === 'cancel' ? 'cancel-run' : 'retry-run'); if (button) button.disabled = true; try { const run = await request(`/api/runs/${encodeURIComponent(state.run.id)}/${action}`, { method: 'POST' }); await loadRuns(); await selectRun(run.id); } catch (error) { setRunFeedback(error.message); if (button) button.disabled = false; } }
function escapeHtml(value) { return String(value ?? '').replace(/[&<>'"]/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', "'": '&#39;', '"': '&quot;' }[char])); }

$('new-pipeline').addEventListener('click', () => { state.pipeline = { id: `pipeline-${Date.now()}`, name: '新流水线', nodes: [{ id: 'step', name: '步骤', command: 'node -e "console.log(\'完成\')"', dependsOn: [], env: {}, timeoutMs: 300000, retries: 0 }] }; state.draft = true; renderPipelines(); renderEditor(); });
$('save-pipeline').addEventListener('click', savePipeline); $('delete-pipeline').addEventListener('click', deletePipeline); $('run-pipeline').addEventListener('click', runPipeline); $('refresh-runs').addEventListener('click', () => loadRuns().catch(error => setError(error.message))); $('run-actions').addEventListener('click', event => { if (event.target.id === 'cancel-run') runAction('cancel'); if (event.target.id === 'retry-run') runAction('retry'); });
if (typeof ResizeObserver !== 'undefined') new ResizeObserver(scheduleEdges).observe($('dag')); window.addEventListener('resize', scheduleEdges);
Promise.all([loadPipelines(), loadRuns()]).then(() => { $('connection').textContent = '已连接'; }).catch(error => { $('connection').textContent = '服务不可用'; setError(error.message); });
