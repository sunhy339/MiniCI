import { Buffer } from 'node:buffer';

export class Scheduler {
  constructor({ runner, concurrency = 2, onUpdate = async () => {} } = {}) { this.runner = runner; this.concurrency = concurrency; this.onUpdate = onUpdate; }

  async run(run, { signal } = {}) {
    const nodes = run.nodes;
    const defs = new Map(run.pipelineSnapshot.nodes.map(node => [node.id, node]));
    let active = 0;
    let changed = true;
    while (changed || active > 0) {
      changed = false;
      if (signal?.aborted) {
        for (const node of nodes) if (node.status === 'pending') { node.status = 'cancelled'; node.finishedAt = new Date().toISOString(); await this.onUpdate('node', node); changed = true; }
      }
      for (const node of nodes) {
        if (node.status !== 'pending') continue;
        const deps = node.dependsOn || defs.get(node.id)?.dependsOn || [];
        const depNodes = deps.map(id => nodes.find(item => item.id === id));
        if (depNodes.some(dep => ['failed', 'skipped', 'cancelled'].includes(dep.status))) {
          node.status = 'skipped'; node.finishedAt = new Date().toISOString(); node.error = 'dependency failed'; await this.onUpdate('node', node); changed = true; continue;
        }
        if (depNodes.every(dep => dep.status === 'succeeded') && active < this.concurrency && !signal?.aborted) {
          active += 1; changed = true; this.executeNode(run, node, defs.get(node.id), signal).finally(() => { active -= 1; }).catch(() => {});
        }
      }
      if (active > 0) { await new Promise(resolve => setTimeout(resolve, 10)); continue; }
      if (!changed) break;
    }
    while (active > 0) await new Promise(resolve => setTimeout(resolve, 10));
    if (signal?.aborted) for (const node of nodes) if (node.status === 'pending') { node.status = 'cancelled'; node.finishedAt = new Date().toISOString(); await this.onUpdate('node', node); }
    return nodes.some(node => node.status === 'cancelled') && signal?.aborted ? 'cancelled' : nodes.every(node => node.status === 'succeeded' || node.status === 'skipped') && nodes.every(node => node.status === 'succeeded') ? 'succeeded' : 'failed';
  }

  async executeNode(run, record, definition, signal) {
    record.status = 'running'; record.attempt = 0; record.startedAt = new Date().toISOString(); await this.onUpdate('node', record);
    const result = await this.runner.run(definition, { signal, onAttempt: ({ attempt }) => { record.attempt = attempt; }, onLog: async log => { const item = { seq: ++run._logSeq, timestamp: new Date().toISOString(), stream: log.stream, text: log.text }; record.logs.push(item); record._logBytes = (record._logBytes || 0) + Buffer.byteLength(item.text, 'utf8'); while (record.logs.length > 10000 || record._logBytes > 2 * 1024 * 1024) { const removed = record.logs.shift(); record._logBytes -= Buffer.byteLength(removed.text, 'utf8'); record.logsTruncated = true; run.logsTruncated = true; } await this.onUpdate('log', record, item); } });
    record.status = result.status; record.finishedAt = new Date().toISOString(); record.exitCode = result.exitCode ?? null; record.error = result.error ?? null; await this.onUpdate('node', record);
  }
}
export default Scheduler;
