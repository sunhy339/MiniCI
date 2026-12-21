import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { JsonStore } from '../storage/json-store.js';
import { normalizePipeline } from '../domain/pipeline.js';
import { validateDag } from '../domain/dag.js';
import { ProcessRunner } from './process-runner.js';
import { Scheduler } from './scheduler.js';

const now = () => new Date().toISOString();
function publicRun(run) {
  return {
    id: run.id,
    pipelineId: run.pipelineId,
    pipelineSnapshot: structuredClone(run.pipelineSnapshot),
    status: run.status,
    createdAt: run.createdAt,
    startedAt: run.startedAt ?? null,
    finishedAt: run.finishedAt ?? null,
    nodes: run.nodes.map(node => ({
      id: node.id,
      name: node.name,
      status: node.status,
      attempt: node.attempt ?? 0,
      startedAt: node.startedAt ?? null,
      finishedAt: node.finishedAt ?? null,
      exitCode: node.exitCode ?? null,
      error: node.error ?? null,
      reused: Boolean(node.reused),
      logs: structuredClone(node.logs ?? []),
      logsTruncated: Boolean(node.logsTruncated)
    })),
     logsTruncated: Boolean(run.logsTruncated),
     ...(run.error ? { error: run.error } : {})
   };
}

export class RunManager {
  constructor({ config, pipelinesStore, runsStore, runner, store } = {}) {
    this.config = config || {};
    this.pipelineStore = pipelinesStore || store?.pipelinesStore || new JsonStore(this.config.pipelinesDir || path.join(process.cwd(), 'data/pipelines'));
    this.runStore = runsStore || store?.runsStore || new JsonStore(this.config.runsDir || path.join(process.cwd(), 'data/runs'));
    this.runner = runner || new ProcessRunner({ repoRoot: this.config.repoRoot || process.cwd() });
    this.pipelines = new Map(); this.runs = new Map(); this.subscribers = new Map();
  }
  async init() {
    await this.pipelineStore.init(); await this.runStore.init();
    const exampleDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..', 'examples');
    for (const example of ['parallel-build', 'failure-timeout']) {
      if (await this.pipelineStore.loadIfExists(example)) continue;
      const source = await fs.readFile(path.join(exampleDir, `${example}.json`), 'utf8');
      await this.pipelineStore.save(example, normalizePipeline(JSON.parse(source), { defaultMaxConcurrency: this.config.maxConcurrency || 2 }));
    }
    for (const id of await this.pipelineStore.list()) {
      const pipeline = normalizePipeline(await this.pipelineStore.load(id), { defaultMaxConcurrency: this.config.maxConcurrency || 2 });
      validateDag(pipeline);
      this.pipelines.set(id, pipeline);
    }
    for (const id of await this.runStore.list()) {
      const run = await this.runStore.load(id);
       run._logSeq = run.nodes.reduce((max, node) => Math.max(max, ...(node.logs ?? []).map(log => log.seq || 0)), 0);
       run._events = Array.isArray(run.events) ? run.events.slice(-2000) : [];
       run.eventSeq = Number.isInteger(run.eventSeq) ? run.eventSeq : (run._events.at(-1)?.id ?? 0);
      run._abort = new AbortController();
      this.runs.set(id, run);
      if (['queued', 'running'].includes(run.status)) {
        const recoveryFinishedAt = now();
        const recoveryMessage = '服务重启时任务仍未完成';
        run.status = 'failed';
        run.finishedAt = recoveryFinishedAt;
        await this.emit(run, 'run_status', { runId: run.id, status: run.status, timestamp: recoveryFinishedAt });
        for (const node of run.nodes) {
          if (['pending', 'running'].includes(node.status)) {
            node.status = 'failed';
            node.error = recoveryMessage;
            node.finishedAt = recoveryFinishedAt;
            node.logs ??= [];
            const log = { seq: ++run._logSeq, timestamp: recoveryFinishedAt, stream: 'system', text: recoveryMessage };
            node.logs.push(log);
            await this.emit(run, 'node_status', { runId: run.id, nodeId: node.id, status: node.status, attempt: node.attempt ?? 0, timestamp: recoveryFinishedAt, error: node.error, exitCode: node.exitCode ?? null, reused: Boolean(node.reused) });
            await this.emit(run, 'node_log', { runId: run.id, nodeId: node.id, ...log });
          }
        }
        await this.emit(run, 'run_done', { runId: run.id, status: 'failed', finishedAt: recoveryFinishedAt });
      }
    }
  }
  async savePipeline(input, maybePipeline) {
    const value = maybePipeline ?? input;
    const pipeline = normalizePipeline(value, { defaultMaxConcurrency: this.config.maxConcurrency || 2 });
    if (maybePipeline && input !== pipeline.id) { const error = new Error('Pipeline id must match URL'); error.code = 'INVALID_PIPELINE'; throw error; }
    validateDag(pipeline);
    await this.pipelineStore.save(pipeline.id, pipeline);
    this.pipelines.set(pipeline.id, pipeline);
    return pipeline;
  }
  getPipeline(id) { return this.pipelines.get(id) || null; }
  listPipelines() { return [...this.pipelines.values()].sort((a, b) => a.name.localeCompare(b.name)); }
  async deletePipeline(id) { if (!this.pipelines.has(id)) return false; if ([...this.runs.values()].some(run => run.pipelineId === id && ['queued', 'running'].includes(run.status))) { const e = new Error('Pipeline is in use'); e.code = 'PIPELINE_IN_USE'; throw e; } await this.pipelineStore.remove(id); this.pipelines.delete(id); return true; }
  async createRun(pipelineId, { reuse } = {}) {
    const pipeline = this.pipelines.get(pipelineId); if (!pipeline) return null;
    const id = `${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
    const nodes = pipeline.nodes.map(def => ({ id: def.id, name: def.name, dependsOn: [...def.dependsOn], status: reuse?.get(def.id)?.status === 'succeeded' ? 'succeeded' : 'pending', attempt: reuse?.get(def.id)?.attempt || 0, startedAt: reuse?.get(def.id)?.startedAt || null, finishedAt: reuse?.get(def.id)?.finishedAt || null, exitCode: reuse?.get(def.id)?.exitCode ?? null, error: reuse?.get(def.id)?.error ?? null, reused: Boolean(reuse?.get(def.id)?.status === 'succeeded'), logs: structuredClone(reuse?.get(def.id)?.logs || []), logsTruncated: Boolean(reuse?.get(def.id)?.logsTruncated) }));
    const run = { id, pipelineId, pipelineSnapshot: structuredClone(pipeline), status: 'queued', createdAt: now(), startedAt: null, finishedAt: null, nodes, logsTruncated: false, eventSeq: 0, _logSeq: 0, _events: [], _abort: new AbortController() };
    run.toJSON = () => publicRun(run);
     this.runs.set(id, run);
     await this.persist(run);
     await this.emit(run, 'run_status', { runId: run.id, status: run.status, timestamp: now() });
     setImmediate(() => { void this.startRun(run).catch(error => { void this.failRun(run, error); }); });
     return run;
  }
   async startRun(run) {
     if (run.status !== 'queued') return;
     run.status = 'running';
     run.startedAt = now();
     await this.emit(run, 'run_status', { runId: run.id, status: run.status, timestamp: now() });
     const scheduler = new Scheduler({
       runner: this.runner,
       concurrency: run.pipelineSnapshot.maxConcurrency || this.config.maxConcurrency || 2,
       onUpdate: async (kind, node, log) => {
         await this.persist(run);
         if (kind === 'log') await this.emit(run, 'node_log', { runId: run.id, nodeId: node.id, ...log });
         else await this.emit(run, 'node_status', { runId: run.id, nodeId: node.id, status: node.status, attempt: node.attempt, timestamp: now(), error: node.error, exitCode: node.exitCode, reused: node.reused });
       }
     });
     const status = await scheduler.run(run, { signal: run._abort.signal });
     run.status = status;
     run.finishedAt = now();
     await this.persist(run);
     await this.emit(run, 'run_done', { runId: run.id, status, finishedAt: run.finishedAt });
   }
   async persist(run) {
     const copy = publicRun(run);
     copy.eventSeq = run.eventSeq;
     copy.events = run._events.slice(-2000);
     await this.runStore.save(run.id, copy);
   }
   async emit(run, type, data) {
     run.eventSeq += 1;
     const event = { id: run.eventSeq, type, data };
     run._events.push(event);
     if (run._events.length > 2000) run._events.shift();
     await this.persist(run);
     for (const callback of this.subscribers.get(run.id) || []) callback(event);
   }
   async failRun(run, error) {
     run.status = 'failed';
     run.error = error.message;
     run.finishedAt = run.finishedAt || now();
     for (const node of run.nodes) {
       if (['pending', 'running'].includes(node.status)) {
         node.status = 'failed';
         node.error = error.message;
         node.finishedAt = now();
       }
     }
     try { await this.persist(run); } catch {}
   }
  getRun(id) { const run = this.runs.get(id); return run ? publicRun(run) : null; }
  listRuns() {
    return [...this.runs.values()].sort((a, b) => b.createdAt.localeCompare(a.createdAt)).map(run => ({
      id: run.id,
      pipelineId: run.pipelineId,
      pipelineName: run.pipelineSnapshot?.name ?? run.pipelineId,
      status: run.status,
      createdAt: run.createdAt,
      startedAt: run.startedAt ?? null,
      finishedAt: run.finishedAt ?? null
    }));
  }
   async cancelRun(id) {
     const run = this.runs.get(id); if (!run) return null;
     if (['succeeded', 'failed', 'cancelled'].includes(run.status)) { const e = new Error('Run is terminal'); e.code = 'RUN_TERMINAL'; throw e; }
     run._abort.abort();
     if (run.status === 'queued') {
       run.status = 'cancelled';
       run.finishedAt = now();
       for (const node of run.nodes) {
         if (node.status === 'pending') {
           node.status = 'cancelled';
           node.finishedAt = run.finishedAt;
           await this.persist(run);
           await this.emit(run, 'node_status', { runId: run.id, nodeId: node.id, status: node.status, attempt: node.attempt, timestamp: now(), error: node.error, exitCode: node.exitCode, reused: node.reused });
         }
       }
       await this.persist(run);
       await this.emit(run, 'run_status', { runId: run.id, status: run.status, timestamp: now() });
       await this.emit(run, 'run_done', { runId: run.id, status: run.status, finishedAt: run.finishedAt });
     }
     return run;
   }
  async retryRun(id) {
    const old = this.runs.get(id);
    if (!old) return null;
    if (old.status !== 'failed') { const e = new Error('Run is not failed'); e.code = 'RUN_NOT_FAILED'; throw e; }
    if (!old.nodes.some(node => ['failed', 'skipped'].includes(node.status))) { const e = new Error('Nothing to retry'); e.code = 'NOTHING_TO_RETRY'; throw e; }
    const reuse = new Map(old.nodes.map(node => [node.id, node]));
    return this.createRun(old.pipelineId, { reuse });
  }
  subscribe(id, callback) { const set = this.subscribers.get(id) || new Set(); set.add(callback); this.subscribers.set(id, set); return () => { set.delete(callback); if (!set.size) this.subscribers.delete(id); }; }
  eventsSince(id, sequence) { const run = this.runs.get(id); if (!run) return null; return run._events.filter(event => event.id > sequence); }
}
export default RunManager;
