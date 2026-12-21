import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRouter } from './api/router.js';
import { SseBroker } from './api/sse.js';
import { createConfig } from './config.js';
import { JsonStore } from './storage/json-store.js';
import { RunManager } from './engine/run-manager.js';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

export async function createServer(options = {}) {
  const config = options.config ?? (typeof createConfig === 'function' ? createConfig({ repoRoot: root }) : { repoRoot: root, port: Number(process.env.MINICI_PORT) || 3000, maxConcurrency: Number(process.env.MINICI_MAX_CONCURRENCY) || 2 });
  const store = options.store ?? null;
  const manager = options.manager ?? new RunManager({
    config,
    pipelinesStore: store?.pipelinesStore,
    runsStore: store?.runsStore
  });
  if (typeof manager.init === 'function') await manager.init();
  const broker = options.broker ?? new SseBroker();
  const publish = (runId, event, data, id) => broker.publish(runId, event, data, id);
  const subscriptions = new Map();
  const subscribeManager = (runId) => {
    let entry = subscriptions.get(runId);
    if (!entry) {
      const unsubscribe = manager.subscribe?.(runId, (frame) => publish(runId, frame.type ?? frame.event, frame.data, frame.id));
      entry = { count: 0, unsubscribe };
      subscriptions.set(runId, entry);
    }
    entry.count += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      entry.count -= 1;
      if (entry.count <= 0) {
        entry.unsubscribe?.();
        subscriptions.delete(runId);
      }
    };
  };
  const handler = createRouter({ manager, broker, subscribeManager, publicDir: path.join(root, 'src', 'public') });
  const server = http.createServer((request, response) => {
    Promise.resolve(handler(request, response)).catch((error) => {
      if (!response.headersSent) {
        response.statusCode = error.status ?? 500;
        response.setHeader('Content-Type', 'application/json; charset=utf-8');
        response.end(JSON.stringify({ error: { code: error.apiError?.code ?? 'INTERNAL_ERROR', message: error.message } }));
      } else response.destroy(error);
    });
  });
  const port = Number(options.port ?? config.port ?? process.env.MINICI_PORT ?? 3000);
  const host = options.host ?? config.host ?? '127.0.0.1';
  if (options.listen !== false) await new Promise((resolve) => server.listen(port, host, resolve));
  return { server, manager, broker, config, port, host };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  createServer().then(({ port, host }) => console.log(`MiniCI listening on http://${host}:${port}`)).catch((error) => { console.error(error); process.exitCode = 1; });
}
