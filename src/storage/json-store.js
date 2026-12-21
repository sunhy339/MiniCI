import fs from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';

export class JsonStore {
  constructor(baseDir) { this.baseDir = path.resolve(baseDir); this.queues = new Map(); }
  async init() { await fs.mkdir(this.baseDir, { recursive: true }); }
  filePath(id) {
    if (typeof id !== 'string' || !id || id.includes('/') || id.includes('\\') || id === '.' || id === '..') throw new Error('Invalid storage id');
    return path.join(this.baseDir, `${id}.json`);
  }
  async list() {
    await this.init();
    const files = (await fs.readdir(this.baseDir)).filter(name => name.endsWith('.json'));
    return files.map(name => name.slice(0, -5));
  }
  async load(id) { const text = await fs.readFile(this.filePath(id), 'utf8'); return JSON.parse(text); }
  async loadIfExists(id) { try { return await this.load(id); } catch (error) { if (error.code === 'ENOENT') return null; throw error; } }
  async save(id, value) {
    const target = this.filePath(id);
    const previous = this.queues.get(target) || Promise.resolve();
    const operation = previous.catch(() => {}).then(async () => {
      await fs.mkdir(this.baseDir, { recursive: true });
      const tmp = `${target}.${process.pid}.${crypto.randomUUID()}.tmp`;
      try { await fs.writeFile(tmp, JSON.stringify(value, null, 2) + '\n', 'utf8'); await fs.rename(tmp, target); }
      finally { try { await fs.unlink(tmp); } catch (error) { if (error.code !== 'ENOENT') throw error; } }
    });
    this.queues.set(target, operation);
    try { await operation; } finally { if (this.queues.get(target) === operation) this.queues.delete(target); }
  }
  async remove(id) { await fs.unlink(this.filePath(id)); }
}
export default JsonStore;
