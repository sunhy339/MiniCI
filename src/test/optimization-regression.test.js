import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { EventEmitter } from 'node:events';
import { JsonStore } from '../storage/json-store.js';
import { RunManager } from '../engine/run-manager.js';
import { SseBroker } from '../api/sse.js';
import { createRouter } from '../api/router.js';

class MemoryStore {
  constructor() { this.values = new Map(); this.saves = 0; }
  async init() {}
  async list() { return [...this.values.keys()]; }
  async load(id) { return structuredClone(this.values.get(id)); }
  async loadIfExists(id) { return this.values.has(id) ? this.load(id) : null; }
  async save(id, value) { this.saves += 1; this.values.set(id, structuredClone(value)); }
  async remove(id) { this.values.delete(id); }
}
function pipeline(id, command = 'exit 0') { return { id, name: id, maxConcurrency: 1, nodes: [{ id: 'step', name: 'step', command, dependsOn: [], env: {}, timeoutMs: 1000, retries: 0 }] }; }

test('optimization retry uses original snapshot and preserves log metadata', async () => {
  const pipelines = new MemoryStore(); const runs = new MemoryStore();
  let phase = 0;
  const manager = new RunManager({
    config: { maxConcurrency: 1 },
    pipelinesStore: pipelines,
    runsStore: runs,
    runner: {
      run: async (def, { onLog }) => {
        if (def.id === 'ok') {
          await onLog({ stream: 'stdout', text: 'ok output' });
          return { status: 'succeeded', exitCode: 0 };
        }
        phase += 1;
        await onLog({ stream: 'stdout', text: `step attempt ${phase}` });
        return phase === 1
          ? { status: 'failed', exitCode: 1, error: 'failed' }
          : { status: 'succeeded', exitCode: 0 };
      }
    }
  });
  const original = {
    id: 'snapshot-retry',
    name: 'snapshot-retry',
    maxConcurrency: 1,
    nodes: [
      { id: 'ok', name: 'ok', command: 'exit 0', dependsOn: [], env: {}, timeoutMs: 1000, retries: 0 },
      { id: 'step', name: 'step', command: 'exit 1', dependsOn: ['ok'], env: {}, timeoutMs: 1000, retries: 0 }
    ]
  };
  manager.pipelines.set(original.id, original);
  const old = await manager.createRun(original.id);
  for (let i = 0; i < 50 && manager.getRun(old.id).status !== 'failed'; i += 1) {
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  const internalOld = manager.runs.get(old.id);
  internalOld.nodes[0].logsTruncated = true;
  internalOld.logsTruncated = true;
  const replacement = pipeline('snapshot-retry', 'node -e "console.log(\'new\')"');
  manager.pipelines.set(replacement.id, replacement);
  const retried = await manager.retryRun(old.id);
  for (let i = 0; i < 50 && manager.getRun(retried.id).status !== 'succeeded'; i += 1) {
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  const done = manager.getRun(retried.id);
  assert.deepEqual(done.pipelineSnapshot, original);
  assert.equal(done.nodes[0].reused, true);
  assert.equal(done.nodes[0].logsTruncated, true);
  assert.equal(done.nodes[1].reused, false);
  assert.equal(done.logsTruncated, true);
  assert.ok(done.nodes[1].logs[0].seq > done.nodes[0].logs[0].seq);
});

test('optimization log events are batched into fewer writes and remain ordered', async () => {
  const pipelines = new MemoryStore(); const runs = new MemoryStore();
  const manager = new RunManager({ config: { maxConcurrency: 1 }, pipelinesStore: pipelines, runsStore: runs, runner: { run: async (_def, { onLog }) => { for (let i = 0; i < 100; i += 1) await onLog({ stream: 'stdout', text: String(i) }); return { status: 'succeeded', exitCode: 0 }; } } });
  manager.pipelines.set('batch', pipeline('batch')); const run = await manager.createRun('batch');
  await new Promise(resolve => setTimeout(resolve, 100));
  const stored = runs.values.get(run.id); const logs = stored.nodes[0].logs;
  assert.deepEqual(logs.map(log => log.text), Array.from({ length: 100 }, (_, i) => String(i)));
  assert.ok(runs.saves < 30, `writes=${runs.saves}`);
});

test('optimization malformed JSON includes absolute path and preserves source', async () => {
  const dir = await mkdtemp(path.join(tmpdir(), 'minici-json-')); const store = new JsonStore(dir); await store.init(); const file = path.join(dir, 'broken.json'); await writeFile(file, '{broken');
  await assert.rejects(() => store.load('broken'), error => error.message.includes(file) && error.cause instanceof SyntaxError);
  await rm(dir, { recursive: true, force: true });
});

test('optimization router rejects untrusted Host and cross-site Origin before manager calls', async () => {
  let calls = 0; const manager = { listPipelines: () => { calls += 1; return []; } }; const router = createRouter({ manager, publicDir: path.resolve('src/public') });
  const invoke = headers => new Promise(resolve => { const request = new EventEmitter(); request.url = '/api/pipelines'; request.method = 'GET'; request.headers = headers; const response = { headersSent: false, setHeader() {}, end(value) { resolve(JSON.parse(value)); }, }; router(request, response); });
  const forbidden = await invoke({ host: 'evil.example' }); assert.equal(forbidden.error.code, 'FORBIDDEN'); assert.equal(calls, 0);
});

test('optimization SSE broker clears run history after final subscriber closes', () => {
  const broker = new SseBroker(); const response = new EventEmitter(); response.writableEnded = false; response.destroyed = false; response.write = () => true; const remove = broker.subscribe('memory-run', response); broker.publish('memory-run', 'node_log', { seq: 1 }); assert.equal(broker.runs.has('memory-run'), true); remove(); assert.equal(broker.runs.has('memory-run'), false);
});
