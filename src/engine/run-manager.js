import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { JsonStore } from '../storage/json-store.js';
import { normalizePipeline } from '../domain/pipeline.js';
import { validateDag } from '../domain/dag.js';
import { ProcessRunner } from './process-runner.js';
import { Scheduler } from './scheduler.js';

const now = () => new Date().toISOString();
function publicRun(run) { const copy = structuredClone(run); delete copy._logSeq; delete copy._abort; delete copy._events; return copy; }

export class RunManager {
  constructor({ config, pipelinesStore, runsStore, runner } = {}) {
    this.config = config || {};
    this.pipelineStore = pipelinesStore || new JsonStore(this.config.pipelinesDir || path.join(process.cwd(), 'data/pipelines'));
    this.runStore = runsStore || new JsonStore(this.config.runsDir || path.join(process.cwd(), 'data/runs'));
    this.runner = runner || new ProcessRunner({ repoRoot: this.config.repoRoot || process.cwd() });
    this.pipelines = new Map(); this.runs = new Map(); this.subscribers = new Map();
  }
  async init() {
    await this.pipelineStore.init(); await this.runStore.init();
    for (const id of await this.pipelineStore.list()) this.pipelines.set(id, normalizePipeline(await this.pipelineStore.load(id), { defaultMaxConcurrency: this.config.maxConcurrency || 2 }));
    for (const id of await this.runStore.list()) { const run = await this.runStore.load(id); run._logSeq = run.eventSeq || 0; run._events = []; this.runs.set(id, run); if (['queued', 'running'].includes(run.status)) { run.status = 'failed'; run.finishedAt = now(); run._logSeq += 1; const node = run.nodes.find(item => item.status === 'running' || item.status === 'pending'); if (node) { node.status = 'failed'; node.error = '服务重启时任务仍未完成'; node.finishedAt = now(); node.logs.push({ seq: 1, timestamp: now(), stream: 'system', text: '服务重启时任务仍未完成' }); } await this.persist(run); } }
  }
  async savePipeline(input) { const pipeline = normalizePipeline(input, { defaultMaxConcurrency: this.config.maxConcurrency || 2 }); validateDag(pipeline); await this.pipelineStore.save(pipeline.id, pipeline); this.pipelines.set(pipeline.id, pipeline); return pipeline; }
  getPipeline(id) { return this.pipelines.get(id) || null; }
  listPipelines() { return [...this.pipelines.values()].sort((a, b) => a.name.localeCompare(b.name)); }
  async deletePipeline(id) { if (!this.pipelines.has(id)) return false; if ([...this.runs.values()].some(run => run.pipelineId === id && ['queued', 'running'].includes(run.status))) { const e = new Error('Pipeline is in use'); e.code = 'PIPELINE_IN_USE'; throw e; } await this.pipelineStore.remove(id); this.pipelines.delete(id); return true; }
  async createRun(pipelineId, { reuse } = {}) {
    const pipeline = this.pipelines.get(pipelineId); if (!pipeline) return null;
    const id = `${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
    const nodes = pipeline.nodes.map(def => ({ id: def.id, name: def.name, dependsOn: [...def.dependsOn], status: reuse?.get(def.id)?.status === 'succeeded' ? 'succeeded' : 'pending', attempt: reuse?.get(def.id)?.attempt || 0, startedAt: reuse?.get(def.id)?.startedAt || null, finishedAt: reuse?.get(def.id)?.finishedAt || null, exitCode: reuse?.get(def.id)?.exitCode ?? null, error: reuse?.get(def.id)?.error ?? null, reused: Boolean(reuse?.get(def.id)?.status === 'succeeded'), logs: structuredClone(reuse?.get(def.id)?.logs || []), logsTruncated: Boolean(reuse?.get(def.id)?.logsTruncated) }));
    const run = { id, pipelineId, pipelineSnapshot: structuredClone(pipeline), status: 'queued', createdAt: now(), startedAt: null, finishedAt: null, nodes, logsTruncated: false, eventSeq: 0, _logSeq: 0, _events: [], _abort: new AbortController() };
    this.runs.set(id, run); await this.persist(run); return run;
  }
  async startRun(run) { if (run.status !== 'queued') return; run.status = 'running'; run.startedAt = now(); await this.emit(run, 'run_status', { runId: run.id, status: run.status, timestamp: now() });
    const scheduler = new Scheduler({ runner: this.runner, concurrency: run.pipelineSnapshot.maxConcurrency || this.config.maxConcurrency || 2, onUpdate: async (kind, node, log) => { await this.persist(run); if (kind === 'log') await this.emit(run, 'node_log', { runId: run.id, nodeId: node.id, ...log }); else await this.emit(run, 'node_status', { runId: run.id, nodeId: node.id, status: node.status, attempt: node.attempt, timestamp: now(), error: node.error, exitCode: node.exitCode, reused: node.reused }); } });
    const status = await scheduler.run(run, { signal: run._abort.signal }); run.status = status; run.finishedAt = now(); await this.persist(run); await this.emit(run, 'run_done', { runId: run.id, status, finishedAt: run.finishedAt });
  }
  async persist(run) { const copy = publicRun(run); copy.eventSeq = run.eventSeq; await this.runStore.save(run.id, copy); }
  async emit(run, type, data) { run.eventSeq += 1; const event = { id: run.eventSeq, type, data }; run._events.push(event); if (run._events.length > 2000) run._events.shift(); await this.persist(run); for (const callback of this.subscribers.get(run.id) || []) callback(event); }
  getRun(id) { return this.runs.get(id) || null; }
  listRuns() { return [...this.runs.values()].sort((a, b) => b.createdAt.localeCompare(a.createdAt)); }
  async cancelRun(id) { const run = this.runs.get(id); if (!run) return null; if (['succeeded', 'failed', 'cancelled'].includes(run.status)) { const e = new Error('Run is terminal'); e.code = 'RUN_TERMINAL'; throw e; } run._abort.abort(); if (run.status === 'queued') { run.status = 'cancelled'; run.finishedAt = now(); await this.persist(run); } return run; }
  async retryRun(id) { const old = this.runs.get(id); if (!old) return null; if (old.status !== 'failed') { const e = new Error('Run is not failed'); e.code = 'RUN_NOT_FAILED'; throw e; } if (!old.nodes.some(node => ['failed', 'skipped'].includes(node.status))) { const e = new Error('Nothing to retry'); e.code = 'NOTHING_TO_RETRY'; throw e; } const reuse = new Map(old.nodes.map(node => [node.id, node])); const run = await this.createRun(old.pipelineId, { reuse }); if (run) { setImmediate(() => this.startRun(run).catch(() => {})); } return run;
  }
  subscribe(id, callback) { const set = this.subscribers.get(id) || new Set(); set.add(callback); this.subscribers.set(id, set); return () => { set.delete(callback); if (!set.size) this.subscribers.delete(id); }; }
  eventsSince(id, sequence) { const run = this.runs.get(id); if (!run) return null; return run._events.filter(event => event.id > sequence); }
}
export default RunManager;
