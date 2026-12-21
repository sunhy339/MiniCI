import { Buffer } from 'node:buffer';

const terminal = new Set(['succeeded', 'failed', 'skipped', 'cancelled']);
const now = () => new Date().toISOString();

export class Scheduler {
  constructor({ runner, concurrency = 2, onUpdate = async () => {} } = {}) {
    this.runner = runner;
    this.concurrency = concurrency;
    this.onUpdate = onUpdate;
  }

  async run(run, { signal } = {}) {
    const nodes = run.nodes;
    const defs = new Map(run.pipelineSnapshot.nodes.map(node => [node.id, node]));
    const active = new Set();
    while (!nodes.every(node => terminal.has(node.status))) {
      if (signal?.aborted) {
        for (const node of nodes) {
          if (node.status === 'pending') {
            node.status = 'cancelled'; node.finishedAt = now();
            await this.onUpdate('node', node);
          }
        }
      }
      for (const node of nodes) {
        if (node.status !== 'pending') continue;
        const dependencies = (node.dependsOn || []).map(id => nodes.find(item => item.id === id));
        if (dependencies.some(dep => ['failed', 'skipped', 'cancelled'].includes(dep?.status))) {
          node.status = 'skipped'; node.finishedAt = now(); node.error = 'dependency failed';
          await this.onUpdate('node', node);
          continue;
        }
        if (!signal?.aborted && active.size < this.concurrency && dependencies.every(dep => dep?.status === 'succeeded')) {
          active.add(node.id);
          this.executeNode(run, node, defs.get(node.id), signal)
            .catch(async error => { node.status = 'failed'; node.error = error.message; node.finishedAt = now(); await this.onUpdate('node', node); })
            .finally(() => active.delete(node.id));
        }
      }
      if (active.size === 0 && nodes.some(node => node.status === 'pending')) {
        for (const node of nodes) {
          if (node.status === 'pending') { node.status = signal?.aborted ? 'cancelled' : 'skipped'; node.finishedAt = now(); await this.onUpdate('node', node); }
        }
      }
      if (active.size) await new Promise(resolve => setTimeout(resolve, 10));
    }
    if (signal?.aborted || nodes.some(node => node.status === 'cancelled')) return 'cancelled';
    return nodes.every(node => node.status === 'succeeded') ? 'succeeded' : 'failed';
  }

  async executeNode(run, record, definition, signal) {
    record.status = 'running'; record.attempt = 0; record.startedAt = now();
    await this.onUpdate('node', record);
    const result = await this.runner.run(definition, {
      signal,
      onAttempt: ({ attempt }) => { record.attempt = attempt; },
      onLog: async log => {
        const item = { seq: ++run._logSeq, timestamp: now(), stream: log.stream, text: log.text };
        record.logs.push(item);
        record._logBytes = (record._logBytes || 0) + Buffer.byteLength(item.text, 'utf8');
        while (record.logs.length > 10000 || record._logBytes > 2 * 1024 * 1024) {
          const removed = record.logs.shift(); record._logBytes -= Buffer.byteLength(removed.text, 'utf8');
          record.logsTruncated = true; run.logsTruncated = true;
        }
        await this.onUpdate('log', record, item);
      }
    });
    record.status = result.status; record.finishedAt = now(); record.exitCode = result.exitCode ?? null; record.error = result.error ?? null;
    await this.onUpdate('node', record);
  }
}
export default Scheduler;
