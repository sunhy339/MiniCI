import { Buffer } from 'node:buffer';

const terminal = new Set(['succeeded', 'failed', 'skipped', 'cancelled']);
const now = () => new Date().toISOString();

export class Scheduler {
  constructor({ runner, concurrency = 2, onUpdate = async () => {} } = {}) {
    this.runner = runner;
    this.concurrency = concurrency;
    this.onUpdate = onUpdate;
    this.persistenceError = null;
  }

  async update(kind, node, log) {
    try {
      await this.onUpdate(kind, node, log);
    } catch (error) {
      this.persistenceError ||= error;
      throw error;
    }
  }

  async run(run, { signal } = {}) {
    const nodes = run.nodes;
    const defs = new Map(run.pipelineSnapshot.nodes.map(node => [node.id, node]));
    const active = new Map();
    const markPending = async status => {
      for (const node of nodes) {
        if (node.status !== 'pending') continue;
        node.status = status;
        node.finishedAt = now();
        try { await this.update('node', node); } catch { break; }
      }
    };

    while (!nodes.every(node => terminal.has(node.status))) {
      if (signal?.aborted) await markPending('cancelled');
      if (!signal?.aborted && !this.persistenceError) {
        for (const node of nodes) {
          if (node.status !== 'pending') continue;
          const dependencies = (node.dependsOn || []).map(id => nodes.find(item => item.id === id));
          if (dependencies.some(dep => ['failed', 'skipped', 'cancelled'].includes(dep?.status))) {
            node.status = 'skipped';
            node.finishedAt = now();
            node.error = 'dependency failed';
            try { await this.update('node', node); } catch { break; }
            continue;
          }
          if (active.size >= this.concurrency || !dependencies.every(dep => dep?.status === 'succeeded')) continue;
          const task = this.executeNode(run, node, defs.get(node.id), signal)
            .catch(async error => {
              if (!this.persistenceError) {
                node.status = 'failed';
                node.error = error.message;
                node.finishedAt = now();
                try { await this.update('node', node); } catch {}
              }
            })
            .then(() => { active.delete(node.id); });
          active.set(node.id, task);
        }
      }
      if (this.persistenceError) {
        run.error = `持久化失败: ${this.persistenceError.message}`;
        await Promise.all(active.values());
        for (const node of nodes) {
          if (!terminal.has(node.status)) {
            node.status = 'failed';
            node.error = run.error;
            node.finishedAt = now();
          }
        }
        break;
      }
      if (active.size) await Promise.race(active.values());
      else if (nodes.some(node => node.status === 'pending')) {
        await markPending(signal?.aborted ? 'cancelled' : 'skipped');
      }
    }
    if (active.size) await Promise.all(active.values());
    if (signal?.aborted || nodes.some(node => node.status === 'cancelled')) return 'cancelled';
    return this.persistenceError || nodes.some(node => node.status === 'failed') ? 'failed' : nodes.every(node => node.status === 'succeeded') ? 'succeeded' : 'failed';
  }

  async executeNode(run, record, definition, signal) {
    record.status = 'running';
    record.attempt = 0;
    record.startedAt = now();
    await this.update('node', record);
    const result = await this.runner.run(definition, {
      signal,
      onAttempt: ({ attempt }) => { record.attempt = attempt; },
      onLog: async log => {
        const item = { seq: ++run._logSeq, timestamp: now(), stream: log.stream, text: log.text };
        record.logs.push(item);
        record._logBytes = (record._logBytes || 0) + Buffer.byteLength(item.text, 'utf8');
        while (record.logs.length > 10000 || record._logBytes > 2 * 1024 * 1024) {
          const removed = record.logs.shift();
          record._logBytes -= Buffer.byteLength(removed.text, 'utf8');
          record.logsTruncated = true;
          run.logsTruncated = true;
        }
        await this.update('log', record, item);
      }
    });
    record.status = result.status;
    record.finishedAt = now();
    record.exitCode = result.exitCode ?? null;
    record.error = result.error ?? null;
    await this.update('node', record);
  }
}
export default Scheduler;
