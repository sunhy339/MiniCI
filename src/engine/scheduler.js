import { Buffer } from 'node:buffer';

const terminal = new Set(['succeeded', 'failed', 'skipped', 'cancelled']);
const now = () => new Date().toISOString();

export class Scheduler {
  constructor({ runner, concurrency = 2, onUpdate = async () => {} } = {}) {
    this.runner = runner;
    this.concurrency = concurrency;
    this.onUpdate = onUpdate;
    this.persistenceError = null;
    this.controller = new AbortController();
  }

  async update(kind, node, log) {
    if (this.persistenceError) throw this.persistenceError;
    try {
      await this.onUpdate(kind, node, log);
    } catch (error) {
      this.persistenceError ||= error;
      this.controller.abort();
      throw error;
    }
  }

  async run(run, { signal } = {}) {
    const nodes = run.nodes;
    const defs = new Map(run.pipelineSnapshot.nodes.map(node => [node.id, node]));
    const nodeById = new Map(nodes.map(node => [node.id, node]));
    const active = new Map();
    const abort = () => this.controller.abort();
    if (signal) {
      if (signal.aborted) this.controller.abort();
      else signal.addEventListener('abort', abort, { once: true });
    }
    const markPending = async status => {
      for (const node of nodes) {
        if (node.status !== 'pending') continue;
        node.status = status;
        node.finishedAt = now();
        try { await this.update('node', node); } catch { break; }
      }
    };

    try {
      while (!nodes.every(node => terminal.has(node.status))) {
        if (this.persistenceError) {
          this.controller.abort();
        } else if (this.controller.signal.aborted) {
          await markPending(signal?.aborted ? 'cancelled' : 'failed');
        } else {
          for (const node of nodes) {
            if (node.status !== 'pending' || active.size >= this.concurrency || this.persistenceError) continue;
            const dependencies = (node.dependsOn || []).map(id => nodeById.get(id));
            if (dependencies.some(dep => ['failed', 'skipped', 'cancelled'].includes(dep?.status))) {
              node.status = 'skipped';
              node.finishedAt = now();
              node.error = 'dependency failed';
              try { await this.update('node', node); } catch { break; }
              continue;
            }
            if (!dependencies.every(dep => dep?.status === 'succeeded')) continue;
            const task = this.executeNode(run, node, defs.get(node.id), this.controller.signal)
              .catch(async error => {
                if (!this.persistenceError) {
                  node.status = 'failed';
                  node.error = error.message;
                  node.finishedAt = now();
                  try { await this.update('node', node); } catch {}
                }
              })
              .finally(() => active.delete(node.id));
            active.set(node.id, task);
          }
        }
        if (this.persistenceError) {
          run.error = `持久化失败: ${this.persistenceError.message}`;
          this.controller.abort();
          await Promise.allSettled(active.values());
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
        else if (nodes.some(node => node.status === 'pending')) await markPending(this.controller.signal.aborted ? (signal?.aborted ? 'cancelled' : 'failed') : 'skipped');
      }
      if (active.size) await Promise.allSettled(active.values());
      if (this.persistenceError) return 'failed';
      if (nodes.every(node => node.status === 'succeeded')) return 'succeeded';
      return signal?.aborted || nodes.some(node => node.status === 'cancelled') ? 'cancelled' : 'failed';
    } finally {
      signal?.removeEventListener('abort', abort);
    }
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
