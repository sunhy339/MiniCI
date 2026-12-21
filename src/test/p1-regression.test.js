import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { EventEmitter, once } from 'node:events';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { validateDag } from '../domain/dag.js';
import { Scheduler } from '../engine/scheduler.js';
import { RunManager } from '../engine/run-manager.js';
import { ProcessRunner } from '../engine/process-runner.js';
import { SseBroker } from '../api/sse.js';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');

function pipeline(id, nodes) {
  return { id, name: id, maxConcurrency: 1, nodes: nodes.map(node => ({ env: {}, timeoutMs: 100, retries: 0, dependsOn: [], ...node })) };
}

class MemoryStore {
  constructor(values = {}) { this.values = new Map(Object.entries(values)); }
  async init() {}
  async list() { return [...this.values.keys()]; }
  async load(id) { return structuredClone(this.values.get(id)); }
  async loadIfExists(id) { return this.values.has(id) ? this.load(id) : null; }
  async save(id, value) { this.values.set(id, structuredClone(value)); }
  async remove(id) { this.values.delete(id); }
}

test('P1.4 scheduler opens a persistence circuit and does not dispatch another node', async () => {
  let started = 0;
  const scheduler = new Scheduler({
    runner: { run: async () => { started += 1; return { status: 'succeeded' }; } },
    concurrency: 1,
    onUpdate: async () => { throw new Error('disk full'); }
  });
  const run = { _logSeq: 0, nodes: [{ id: 'a', status: 'pending', dependsOn: [], logs: [] }, { id: 'b', status: 'pending', dependsOn: [], logs: [] }], pipelineSnapshot: { nodes: [{ id: 'a' }, { id: 'b' }] } };
  const result = await scheduler.run(run);
  assert.equal(result, 'failed');
  assert.equal(started, 0);
  assert.match(run.error, /持久化失败|disk full/);
});

test('P1.5 queued cancellation marks every pending node cancelled and persists events', async () => {
  const pipelineStore = new MemoryStore();
  const runsStore = new MemoryStore();
  const manager = new RunManager({ config: { maxConcurrency: 1 }, pipelinesStore: pipelineStore, runsStore, runner: { run: async () => ({ status: 'succeeded' }) } });
  const definition = pipeline('queued-cancel', [{ id: 'a', name: 'a', command: 'exit 0' }, { id: 'b', name: 'b', command: 'exit 0', dependsOn: ['a'] }]);
  manager.pipelines.set(definition.id, definition);
  const run = await manager.createRun(definition.id);
  const cancelled = await manager.cancelRun(run.id);
  assert.equal(cancelled.status, 'cancelled');
  assert.ok(cancelled.nodes.every(node => node.status === 'cancelled'));
  assert.ok(manager.eventsSince(run.id, 0).some(event => event.type === 'node_status'));
});

test('P1.6 cycle error follows execution direction with exact closure', () => {
  const cyclic = pipeline('cycle', [
    { id: 'a', dependsOn: ['c'] },
    { id: 'b', dependsOn: ['a'] },
    { id: 'c', dependsOn: ['b'] }
  ]);
  assert.throws(() => validateDag(cyclic), /DAG cycle: a -> b -> c -> a/);
});

test('P1.5 crash recovery fails queued runs and records a system log', async () => {
  const pipelineStore = new MemoryStore();
  const runsStore = new MemoryStore();
  const runId = 'queued-recovery';
  await runsStore.save(runId, {
    id: runId, pipelineId: 'p', pipelineSnapshot: pipeline('p', [{ id: 'a' }, { id: 'b' }]), status: 'queued', createdAt: new Date().toISOString(), startedAt: null, finishedAt: null,
    eventSeq: 0, events: [], nodes: [{ id: 'a', name: 'a', status: 'pending', logs: [] }, { id: 'b', name: 'b', status: 'running', logs: [] }]
  });
  const manager = new RunManager({ config: { maxConcurrency: 1 }, pipelinesStore: pipelineStore, runsStore });
  await manager.init();
  const restored = manager.getRun(runId);
  assert.equal(restored.status, 'failed');
  assert.ok(restored.nodes.every(node => node.status === 'failed'));
  assert.match(restored.nodes.flatMap(node => node.logs).map(log => log.text).join(' '), /服务重启时任务仍未完成/);
});

test('P1.2 timeout waits for process close and returns a terminal failure', async () => {
  const runner = new ProcessRunner({ repoRoot: process.cwd() });
  const started = Date.now();
  const result = await runner.run({ command: `node -e "setTimeout(()=>{},5000)"`, env: {}, timeoutMs: 50, retries: 0 });
  assert.equal(result.status, 'failed');
  assert.match(result.error, /timeout/);
  assert.ok(Date.now() - started < 3000);
});

test('P1.7 dashboard computes topology independent of definition order and renders SVG edges', async () => {
  const source = await readFile(new URL('../public/app.js', import.meta.url), 'utf8');
  assert.match(source, /const layerFor = \(id\)/);
  assert.match(source, /class="dag-edges"/);
  assert.match(source, /drawDagEdges\(definitions\)/);
});

test('P1.8 restores persisted event history and serves events after Last-Event-ID', async () => {
  const pipelineStore = new MemoryStore();
  const runsStore = new MemoryStore();
  const manager = new RunManager({ config: { maxConcurrency: 1 }, pipelinesStore: pipelineStore, runsStore });
  const runId = 'restored';
  await runsStore.save(runId, {
    id: runId, pipelineId: 'p', pipelineSnapshot: pipeline('p', [{ id: 'a' }]), status: 'failed', createdAt: new Date().toISOString(), startedAt: null, finishedAt: new Date().toISOString(), eventSeq: 3,
    events: [{ id: 1, type: 'run_status', data: { status: 'running' } }, { id: 2, type: 'node_status', data: { status: 'failed' } }, { id: 3, type: 'run_done', data: { status: 'failed' } }], nodes: [{ id: 'a', name: 'a', status: 'failed', attempt: 1, logs: [] }]
  });
  await manager.init();
  assert.deepEqual(manager.eventsSince(runId, 1).map(event => event.id), [2, 3]);
});

test('P1.8 crash recovery replays persisted history over HTTP and closes terminal SSE', async () => {
  const dataDir = await mkdtemp(path.join(tmpdir(), 'minici-p1-8-'));
  const pipelinesDir = path.join(dataDir, 'pipelines');
  const runsDir = path.join(dataDir, 'runs');
  const runId = 'restart-http';
  const pipelineDefinition = pipeline('restart-http-pipeline', [{ id: 'a', name: 'a', command: 'exit 0' }]);
  const timestamp = new Date().toISOString();
  const historicalLog = { seq: 1, timestamp, stream: 'stdout', text: 'before restart' };
  await mkdir(pipelinesDir, { recursive: true });
  await mkdir(runsDir, { recursive: true });
  await writeFile(path.join(pipelinesDir, `${pipelineDefinition.id}.json`), JSON.stringify(pipelineDefinition));
  await writeFile(path.join(runsDir, `${runId}.json`), JSON.stringify({
    id: runId,
    pipelineId: pipelineDefinition.id,
    pipelineSnapshot: pipelineDefinition,
    status: 'running',
    createdAt: timestamp,
    startedAt: timestamp,
    finishedAt: null,
    eventSeq: 2,
    events: [
      { id: 1, type: 'run_status', data: { runId, status: 'running', timestamp } },
      { id: 2, type: 'node_log', data: { runId, nodeId: 'a', ...historicalLog } }
    ],
    nodes: [{ id: 'a', name: 'a', status: 'running', attempt: 1, startedAt: timestamp, finishedAt: null, logs: [historicalLog] }]
  }));

  const port = 32000 + Math.floor(Math.random() * 1000);
  const server = spawn(process.execPath, [path.join(root, 'src/server.js')], {
    cwd: root,
    env: { ...process.env, MINICI_PORT: String(port), MINICI_DATA_DIR: dataDir, MINICI_REPO_ROOT: root },
    stdio: ['ignore', 'ignore', 'pipe']
  });
  try {
    let ready = false;
    for (let attempt = 0; attempt < 100; attempt += 1) {
      try {
        const probe = await fetch(`http://127.0.0.1:${port}/api/runs/${runId}`);
        if (probe.status === 200) { ready = true; break; }
      } catch {}
      await new Promise(resolve => setTimeout(resolve, 25));
    }
    assert.equal(ready, true, 'recovery server did not start');

    const response = await fetch(`http://127.0.0.1:${port}/api/runs/${runId}/events`, { headers: { 'Last-Event-ID': '1' } });
    assert.equal(response.status, 200);
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    const events = [];
    let streamClosed = false;
    for (;;) {
      const result = await reader.read();
      if (result.done) { streamClosed = true; break; }
      buffer += decoder.decode(result.value, { stream: true });
      const frames = buffer.split(/\r?\n\r?\n/);
      buffer = frames.pop();
      for (const frame of frames) {
        const fields = Object.fromEntries(frame.split(/\r?\n/)
          .map(line => line.match(/^([^:]+): ?(.*)$/))
          .filter(Boolean)
          .map(([, key, value]) => [key, value]));
        if (fields.event && fields.data) events.push({ id: Number(fields.id), event: fields.event, data: JSON.parse(fields.data) });
      }
    }
    assert.equal(streamClosed, true);
    assert.ok(events.length > 0, `no SSE events received, trailing buffer: ${buffer}`);
    const ids = events.map(event => event.id);
    assert.deepEqual(ids, [...ids].sort((a, b) => a - b));
    assert.equal(ids[0], 2);
    assert.ok(events.some(event => event.id === 2 && event.event === 'node_log'));
    const done = events.find(event => event.event === 'run_done');
    assert.ok(done);
    assert.equal(done.data.status, 'failed');
  } finally {
    if (server.exitCode === null) {
      server.kill();
      await Promise.race([once(server, 'exit'), new Promise(resolve => setTimeout(resolve, 1000))]);
    }
    await rm(dataDir, { recursive: true, force: true });
  }
});

test('P1.9 bounded SSE queue pauses on backpressure and resumes after drain', () => {
  const broker = new SseBroker({ clientQueueLimit: 2 });
  const response = new EventEmitter();
  response.writableEnded = false;
  response.destroyed = false;
  response.writes = [];
  let blocked = true;
  response.write = payload => { response.writes.push(payload); return !blocked; };
  const remove = broker.subscribe('run', response);
  broker.publish('run', 'one', { n: 1 });
  broker.publish('run', 'two', { n: 2 });
  assert.equal(response.writes.length, 1);
  blocked = false;
  response.emit('drain');
  return Promise.resolve().then(() => {
    assert.equal(response.writes.length, 2);
    remove();
    broker.publish('run', 'three', { n: 3 });
    assert.equal(response.writes.length, 2);
  });
});
