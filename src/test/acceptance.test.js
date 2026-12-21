import test, { before, after, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
let dataDir;
let repoDir;
let port;
let server;
let base;

const sleep = ms => delay(ms);

async function request(urlPath, options = {}) {
  const response = await fetch(`${base}${urlPath}`, {
    ...options,
    headers: { ...(options.body ? { 'content-type': 'application/json' } : {}), ...options.headers }
  });
  const text = await response.text();
  let body = null;
  if (text) {
    try { body = JSON.parse(text); } catch { body = text; }
  }
  return { response, body, text };
}

async function waitForServer() {
  for (let i = 0; i < 100; i += 1) {
    try {
      const result = await request('/api/pipelines');
      if (result.response.ok) return;
    } catch {}
    await sleep(50);
  }
  throw new Error('MiniCI server did not start');
}

async function putPipeline(pipeline) {
  const result = await request(`/api/pipelines/${pipeline.id}`, {
    method: 'PUT', body: JSON.stringify(pipeline)
  });
  assert.equal(result.response.status, 200, result.text);
  return result.body;
}

async function createRun(id) {
  const result = await request(`/api/pipelines/${id}/runs`, { method: 'POST' });
  assert.equal(result.response.status, 202, result.text);
  assert.equal(result.body.status, 'queued');
  return result.body;
}

async function getRun(id) {
  const result = await request(`/api/runs/${id}`);
  assert.equal(result.response.status, 200, result.text);
  return result.body;
}

async function waitForRun(id, allowed = new Set(['succeeded', 'failed', 'cancelled'])) {
  for (let i = 0; i < 200; i += 1) {
    const run = await getRun(id);
    if (allowed.has(run.status)) return run;
    await sleep(25);
  }
  throw new Error(`Run ${id} did not finish`);
}

async function readSse(runId, headers = {}) {
  const response = await fetch(`${base}/api/runs/${runId}/events`, { headers });
  assert.equal(response.status, 200);
  assert.match(response.headers.get('content-type'), /text\/event-stream/);
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  const events = [];
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    const frames = buffer.split(/\r?\n\r?\n/);
    buffer = frames.pop();
    for (const frame of frames) {
      const fields = Object.fromEntries(frame.split(/\r?\n/)
        .filter(line => line.includes(':'))
        .map(line => line.split(/:(.*)/s).slice(0, 2)));
      if (fields.event && fields.data) events.push({ ...fields, data: JSON.parse(fields.data) });
      if (fields.event === 'run_done') {
        reader.cancel();
        return events;
      }
    }
  }
  return events;
}

function pipeline(id, nodes, maxConcurrency = 2) {
  return { id, name: id, maxConcurrency, nodes: nodes.map(node => ({
    env: {}, timeoutMs: 5000, retries: 0, dependsOn: [], ...node
  })) };
}

before(async () => {
  dataDir = await mkdtemp(path.join(tmpdir(), 'minici-data-'));
  repoDir = await mkdtemp(path.join(tmpdir(), 'minici-repo-'));
  port = 31000 + Math.floor(Math.random() * 1000);
  base = `http://127.0.0.1:${port}`;
  server = spawn(process.execPath, [path.join(root, 'src/server.js')], {
    cwd: repoDir,
    env: {
      ...process.env,
      MINICI_PORT: String(port),
      MINICI_DATA_DIR: dataDir,
      MINICI_REPO_ROOT: repoDir
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  await waitForServer();
});

after(async () => {
  if (server && server.exitCode === null) {
    server.kill();
    await Promise.race([once(server, 'exit'), sleep(1000)]);
  }
  await rm(dataDir, { recursive: true, force: true });
  await rm(repoDir, { recursive: true, force: true });
});

beforeEach(async () => {
  const list = await request('/api/runs');
  assert.equal(list.response.status, 200);
});

test('acceptance 1 and 9: serves API and static dashboard without dependencies', async () => {
  const page = await request('/');
  assert.equal(page.response.status, 200);
  assert.match(page.response.headers.get('content-type'), /text\/html/);
  assert.match(page.text, /pipeline|运行|Pipeline/i);
  const pipelines = await request('/api/pipelines');
  assert.equal(pipelines.response.status, 200);
  assert.ok(Array.isArray(pipelines.body.pipelines));
});

test('acceptance 1b: serves visual editor controls and round-trips a form-shaped pipeline', async () => {
  const page = await request('/');
  assert.match(page.text, /pipeline-name/);
  const script = await request('/app.js');
  assert.equal(script.response.status, 200);
  assert.match(script.text, /timeoutMs = Number\(target.value\) \* 1000/);
  assert.match(script.text, /JSON\.parse\(\$\('pipeline-editor'\)\.value\)/);
  assert.match(script.text, /data-action="dependency"/);
  for (const id of ['pipeline-editor', 'save-pipeline', 'delete-pipeline', 'run-pipeline', 'new-pipeline', 'dag', 'pipeline-list', 'run-list', 'add-step', 'step-list', 'advanced-json']) {
    assert.match(page.text, new RegExp(`id="${id}"`));
  }
  const visual = pipeline('visual-editor', [
    { id: 'test', name: '测试', command: 'node --test', timeoutMs: 12000, retries: 2 },
    { id: 'build', name: '构建', command: 'npm run build', dependsOn: ['test'], timeoutMs: 30000, retries: 1 }
  ], 3);
  const saved = await putPipeline(visual);
  assert.equal(saved.maxConcurrency, 3);
  assert.equal(saved.nodes[0].timeoutMs, 12000);
  assert.deepEqual(saved.nodes[1].dependsOn, ['test']);
  const loaded = await request('/api/pipelines/visual-editor');
  assert.equal(loaded.response.status, 200);
  assert.deepEqual(loaded.body, saved);
});

test('acceptance 2: rejects invalid DAGs and keeps valid topological order stable', async () => {
  const duplicate = pipeline('duplicate-nodes', [
    { id: 'a', name: 'a', command: 'exit 0' }, { id: 'a', name: 'a2', command: 'exit 0' }
  ]);
  const missing = pipeline('missing-dependency', [{ id: 'a', name: 'a', command: 'exit 0', dependsOn: ['x'] }]);
  const self = pipeline('self-dependency', [{ id: 'a', name: 'a', command: 'exit 0', dependsOn: ['a'] }]);
  for (const bad of [duplicate, missing, self]) {
    const result = await request(`/api/pipelines/${bad.id}`, { method: 'PUT', body: JSON.stringify(bad) });
    assert.equal(result.response.status, 400, result.text);
  }
  const cyclic = pipeline('cycle-path', [
    { id: 'a', name: 'a', command: 'exit 0', dependsOn: ['c'] },
    { id: 'b', name: 'b', command: 'exit 0', dependsOn: ['a'] },
    { id: 'c', name: 'c', command: 'exit 0', dependsOn: ['b'] }
  ]);
  const cycleResult = await request('/api/pipelines/cycle-path', {
    method: 'PUT', body: JSON.stringify(cyclic)
  });
  assert.equal(cycleResult.response.status, 400);
  assert.match(JSON.stringify(cycleResult.body), /a.*b.*c.*a|DAG cycle/i);

  const valid = pipeline('stable-topology', [
    { id: 'z', name: 'z', command: 'node -e "console.log(\'z\')"' },
    { id: 'a', name: 'a', command: 'node -e "console.log(\'a\')"' },
    { id: 'last', name: 'last', command: 'node -e "console.log(\'last\')"', dependsOn: ['z', 'a'] }
  ]);
  const saved = await putPipeline(valid);
  assert.deepEqual(saved.nodes.map(node => node.id), ['z', 'a', 'last']);
});

test('acceptance 3: respects concurrency and waits for all dependencies', async () => {
  const p = pipeline('scheduler-contract', [
    { id: 'first', name: 'first', command: 'node -e "setTimeout(()=>console.log(\'first\'),150)"' },
    { id: 'second', name: 'second', command: 'node -e "setTimeout(()=>console.log(\'second\'),150)"' },
    { id: 'join', name: 'join', command: 'node -e "console.log(\'join\')"', dependsOn: ['first', 'second'] }
  ], 2);
  await putPipeline(p);
  const run = await createRun(p.id);
  const done = await waitForRun(run.id);
  assert.equal(done.status, 'succeeded');
  const first = done.nodes.find(node => node.id === 'first');
  const second = done.nodes.find(node => node.id === 'second');
  const join = done.nodes.find(node => node.id === 'join');
  assert.equal(first.status, 'succeeded');
  assert.equal(second.status, 'succeeded');
  assert.equal(join.status, 'succeeded');
  assert.ok(Date.parse(join.startedAt) >= Math.max(Date.parse(first.finishedAt), Date.parse(second.finishedAt)));
  assert.ok(Date.parse(second.startedAt) - Date.parse(first.startedAt) < 100);
});

test('acceptance 4: records nonzero failure, timeout, startup errors, and retries', async () => {
  const p = pipeline('failure-contract', [
    { id: 'exit', name: 'exit', command: 'node -e "process.exit(7)"' },
    { id: 'timeout', name: 'timeout', command: 'node -e "setTimeout(()=>{},1000)"', timeoutMs: 40 },
    { id: 'retry', name: 'retry', command: 'node -e "process.exit(3)"', retries: 2 },
    { id: 'dependent', name: 'dependent', command: 'node -e "console.log(\'never\')"', dependsOn: ['exit'] }
  ], 4);
  await putPipeline(p);
  const done = await waitForRun((await createRun(p.id)).id);
  assert.equal(done.status, 'failed');
  const exit = done.nodes.find(node => node.id === 'exit');
  const timeout = done.nodes.find(node => node.id === 'timeout');
  const retry = done.nodes.find(node => node.id === 'retry');
  assert.equal(exit.status, 'failed');
  assert.equal(exit.exitCode, 7);
  assert.equal(timeout.status, 'failed');
  assert.match(`${timeout.error} ${timeout.logs.map(log => log.text).join(' ')}`, /timeout|超时/i);
  assert.equal(retry.status, 'failed');
  assert.equal(retry.attempt, 3);
  assert.equal(done.nodes.find(node => node.id === 'dependent').status, 'skipped');
});

test('acceptance 5: cancellation is idempotent and leaves no running nodes', async () => {
  const p = pipeline('cancel-contract', [
    { id: 'slow', name: 'slow', command: 'node -e "setTimeout(()=>{},5000)"', timeoutMs: 10000 },
    { id: 'pending', name: 'pending', command: 'node -e "console.log(\'pending\')"', dependsOn: ['slow'] }
  ], 1);
  await putPipeline(p);
  const run = await createRun(p.id);
  for (let i = 0; i < 100; i += 1) {
    if ((await getRun(run.id)).status === 'running') break;
    await sleep(10);
  }
  const cancelled = await request(`/api/runs/${run.id}/cancel`, { method: 'POST' });
  assert.equal(cancelled.response.status, 202);
  const repeated = await request(`/api/runs/${run.id}/cancel`, { method: 'POST' });
  assert.ok([202, 409].includes(repeated.response.status));
  const done = await waitForRun(run.id, new Set(['cancelled']));
  assert.equal(done.status, 'cancelled');
  assert.ok(done.nodes.every(node => ['succeeded', 'failed', 'skipped', 'cancelled'].includes(node.status)));
});

test('acceptance 6: retry creates a run, reuses successes, and leaves original immutable', async () => {
  const marker = path.join(repoDir, 'retry-marker.txt').replaceAll('\\', '/');
  const command = `node -e "const fs=require('fs');const p='${marker}';if(!fs.existsSync(p)){fs.writeFileSync(p,'x');process.exit(2)}console.log('retried')"`;
  const p = pipeline('retry-contract', [
    { id: 'success', name: 'success', command: 'node -e "console.log(\'success\')"' },
    { id: 'eventual', name: 'eventual', command, dependsOn: ['success'] },
    { id: 'downstream', name: 'downstream', command: 'node -e "console.log(\'downstream\')"', dependsOn: ['eventual'] }
  ]);
  await putPipeline(p);
  const original = await waitForRun((await createRun(p.id)).id);
  assert.equal(original.status, 'failed');
  const retryResponse = await request(`/api/runs/${original.id}/retry`, { method: 'POST' });
  assert.equal(retryResponse.response.status, 202, retryResponse.text);
  const retried = await waitForRun(retryResponse.body.id);
  assert.equal(retried.status, 'succeeded');
  assert.equal(retried.nodes.find(node => node.id === 'success').reused, true);
  assert.equal(retried.nodes.find(node => node.id === 'success').attempt, original.nodes.find(node => node.id === 'success').attempt);
  assert.equal((await getRun(original.id)).status, 'failed');
});

test('acceptance 7: preserves UTF-8 logs and sends snapshot before SSE increment', async () => {
  const p = pipeline('sse-contract', [{
    id: 'unicode', name: 'unicode', command: 'node -e "console.log(\'中文输出\');console.error(\'错误输出\')"'
  }]);
  await putPipeline(p);
  const done = await waitForRun((await createRun(p.id)).id);
  const node = done.nodes[0];
  const text = node.logs.map(log => log.text).join('');
  assert.match(text, /中文输出/);
  assert.match(text, /错误输出/);
  const events = await readSse(done.id);
  assert.equal(events[0].event, 'run_status');
  assert.equal(events.at(-1).event, 'run_done');
  assert.ok(events.some(event => event.event === 'node_status'));
  assert.ok(events.some(event => event.event === 'node_log' && /中文输出|错误输出/.test(event.data.text)));
  const ids = events.map(event => Number(event.id));
  assert.deepEqual(ids, [...ids].sort((a, b) => a - b));
});

test('acceptance 8: persists runs across restart and exposes complete JSON records', async () => {
  const p = pipeline('persistence-contract', [{
    id: 'persist', name: 'persist', command: 'node -e "console.log(\'persisted\')"'
  }]);
  await putPipeline(p);
  const original = await waitForRun((await createRun(p.id)).id);
  const file = path.join(dataDir, 'runs', `${original.id}.json`);
  const stored = JSON.parse(await readFile(file, 'utf8'));
  assert.equal(stored.id, original.id);
  assert.equal(stored.nodes[0].logs[0].text, 'persisted');
  server.kill();
  await once(server, 'exit');
  server = spawn(process.execPath, [path.join(root, 'src/server.js')], {
    cwd: repoDir,
    env: { ...process.env, MINICI_PORT: String(port), MINICI_DATA_DIR: dataDir, MINICI_REPO_ROOT: repoDir },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  await waitForServer();
  const restored = await getRun(original.id);
  assert.equal(restored.status, 'succeeded');
  assert.equal(restored.nodes[0].logs[0].text, 'persisted');
  const replay = await readSse(original.id, { 'Last-Event-ID': '1' });
  assert.ok(replay.some(event => event.data?.replay === true || Number(event.id) > 1));
});

test('P1 regression: missing run actions return structured 404', async () => {
  for (const action of ['cancel', 'retry']) {
    const result = await request(`/api/runs/missing-run-${action}/${action}`, { method: 'POST' });
    assert.equal(result.response.status, 404);
    assert.equal(result.body.error.code, 'NOT_FOUND');
  }
});

test('P1 regression: active run SSE streams incremental events and closes', async () => {
  const p = pipeline('active-sse-regression', [{ id: 'slow', name: 'slow', command: `node -e "setTimeout(()=>console.log('live'),120)"` }]);
  await putPipeline(p);
  const run = await createRun(p.id);
  const response = await fetch(`${base}/api/runs/${run.id}/events`);
  assert.equal(response.status, 200);
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let text = '';
  for (let i = 0; i < 30 && !text.includes('event:run_done'); i += 1) {
    const result = await reader.read();
    if (result.done) break;
    text += decoder.decode(result.value, { stream: true });
  }
  await reader.cancel();
   assert.match(text, /event:run_status/);
   assert.match(text, /event:node_status/);
   assert.match(text, /event:node_log/);
   assert.match(text, /event:run_done/);
});
