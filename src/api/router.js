import { promises as fs } from 'node:fs';
import path from 'node:path';
import { URL } from 'node:url';
import { parseLastEventId, writeSseFrame } from './sse.js';

const MAX_BODY = 1024 * 1024;
const ID = /^[a-zA-Z0-9_-]+$/;

function apiError(code, message, details) {
  const error = { code, message };
  if (details !== undefined) error.details = details;
  const conflictCodes = new Set(['CONFLICT', 'PIPELINE_IN_USE', 'RUN_TERMINAL', 'RUN_NOT_FAILED', 'NOTHING_TO_RETRY']);
  const status = code === 'NOT_FOUND' ? 404 : conflictCodes.has(code) ? 409 : code === 'BODY_TOO_LARGE' ? 413 : 400;
  return Object.assign(new Error(message), { status, apiError: error });
}

function sendJson(response, status, value) {
  response.statusCode = status;
  response.setHeader('Content-Type', 'application/json; charset=utf-8');
  response.end(JSON.stringify(value));
}

function sendError(response, error) {
  const status = error.status ?? 500;
  const code = error.apiError?.code ?? 'INTERNAL_ERROR';
  const message = error.apiError?.message ?? error.message ?? 'Internal server error';
  sendJson(response, status, { error: { code, message, ...(error.apiError?.details === undefined ? {} : { details: error.apiError.details }) } });
}

async function body(request) {
  const chunks = [];
  let size = 0;
  for await (const chunk of request) {
    size += chunk.length;
    if (size > MAX_BODY) throw Object.assign(new Error('Request body exceeds 1 MiB'), { status: 413, apiError: { code: 'BODY_TOO_LARGE', message: 'Request body exceeds 1 MiB' } });
    chunks.push(chunk);
  }
  if (!chunks.length) return null;
  try { return JSON.parse(Buffer.concat(chunks).toString('utf8')); }
  catch { throw apiError('INVALID_JSON', 'Request body is not valid JSON'); }
}

function method(manager, names, ...args) {
  for (const name of names) if (typeof manager?.[name] === 'function') return manager[name](...args);
  throw new Error(`Run manager does not implement ${names.join(' or ')}`);
}

function runView(run) {
  if (!run) return run;
  if (typeof run.toJSON === 'function') return run.toJSON();
  return run;
}

export function createRouter({ manager, broker, subscribeManager, publicDir = path.resolve('src/public'), staticRoot = publicDir } = {}) {
  if (!manager) throw new Error('manager is required');
  const serveStatic = async (request, response, pathname) => {
    let relative = pathname === '/' ? 'index.html' : pathname.slice(1);
    try { relative = decodeURIComponent(relative); } catch { throw apiError('NOT_FOUND', 'Resource not found'); }
    if (relative.includes('..') || path.isAbsolute(relative)) throw apiError('NOT_FOUND', 'Resource not found');
    const file = path.resolve(staticRoot, relative);
    if (!file.startsWith(path.resolve(staticRoot) + path.sep)) throw apiError('NOT_FOUND', 'Resource not found');
    let data;
    try { data = await fs.readFile(file); } catch { throw apiError('NOT_FOUND', 'Resource not found'); }
    const type = file.endsWith('.html') ? 'text/html; charset=utf-8' : file.endsWith('.css') ? 'text/css; charset=utf-8' : 'text/javascript; charset=utf-8';
    response.writeHead(200, { 'Content-Type': type, 'Cache-Control': 'no-cache' });
    response.end(data);
  };

  const handleSse = async (request, response, runId) => {
    const run = await method(manager, ['getRun', 'findRun'], runId);
    if (!run) throw apiError('NOT_FOUND', 'Run not found');
    response.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache, no-transform', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    response.flushHeaders?.();
    const after = parseLastEventId(request);
    const releaseManager = subscribeManager?.(runId);
    const removeBroker = broker?.subscribe(runId, response);
    const send = removeBroker?.send ?? (frame => { if (!response.writableEnded) writeSseFrame(response, frame); });
    let heartbeat = null;
    let cleaned = false;
    const cleanup = () => {
      if (cleaned) return;
      cleaned = true;
      if (heartbeat) clearInterval(heartbeat);
      removeBroker?.();
      releaseManager?.();
    };
    request.once('close', cleanup);
    response.once('close', cleanup);

    const persisted = typeof manager.eventsSince === 'function' ? manager.eventsSince(runId, after) : null;
    const brokerHistory = broker?.getHistory(runId, after) ?? [];
    const history = persisted?.length ? persisted.map(frame => ({ id: frame.id, event: frame.type ?? frame.event, data: frame.data })) : brokerHistory;
    const snapshot = runView(run);
    const terminal = ['succeeded', 'failed', 'cancelled'].includes(snapshot.status);
    const historyComplete = !persisted || persisted.length === 0 || persisted[0].id <= after + 1;
    let frames = history;
    if (!history.length || !historyComplete) {
      const timestamp = new Date().toISOString();
      const replay = after > 0 || Boolean(persisted?.length);
      let nextId = Math.max(after, snapshot.eventSeq ?? 0) + 1;
      const frame = (event, data) => ({ id: nextId++, event, data: { ...data, replay } });
      frames = [frame('run_status', { runId, status: snapshot.status, timestamp })];
      for (const node of snapshot.nodes ?? []) {
        frames.push(frame('node_status', { runId, nodeId: node.id, status: node.status, attempt: node.attempt ?? 0, timestamp, error: node.error ?? null, exitCode: node.exitCode ?? null, reused: Boolean(node.reused) }));
        for (const log of node.logs ?? []) frames.push(frame('node_log', { runId, nodeId: node.id, ...log }));
      }
      if (terminal) frames.push(frame('run_done', { runId, status: snapshot.status, finishedAt: snapshot.finishedAt }));
    }
    if (frames.length) frames.forEach(send);
    if (terminal) {
      if (!frames.some(frame => (frame.event ?? frame.type) === 'run_done')) {
        const lastId = frames.reduce((max, frame) => Math.max(max, Number(frame.id) || 0), after);
        send({ id: lastId + 1, event: 'run_done', data: { runId, status: snapshot.status, finishedAt: snapshot.finishedAt } });
      }
      cleanup();
      response.end();
      return;
    }

    heartbeat = setInterval(() => { if (!response.writableEnded) response.write(': ping\n\n'); }, 15000);
  };

  return async function handle(request, response) {
    const url = new URL(request.url, 'http://127.0.0.1');
    const pathname = url.pathname;
    if (!pathname.startsWith('/api/')) return serveStatic(request, response, pathname);
    const parts = pathname.split('/').filter(Boolean);
    try {
      if (parts[1] === 'pipelines') {
        const id = parts[2];
        if (!id) {
          if (request.method !== 'GET') throw apiError('METHOD_NOT_ALLOWED', 'Method not allowed');
          return sendJson(response, 200, { pipelines: await method(manager, ['listPipelines']) });
        }
        if (!ID.test(id)) throw apiError('NOT_FOUND', 'Pipeline not found');
        if (parts[3] === 'runs' && request.method === 'POST') {
          if ((await body(request)) !== null) throw apiError('INVALID_BODY', 'Request body must be empty');
          const run = await method(manager, ['createRun', 'runPipeline'], id);
          return sendJson(response, 202, runView(run));
        }
        if (request.method === 'GET') {
          const pipeline = await method(manager, ['getPipeline'], id);
          if (!pipeline) throw apiError('NOT_FOUND', 'Pipeline not found');
          return sendJson(response, 200, pipeline);
        }
        if (request.method === 'PUT') {
          const value = await body(request);
          if (!value || value.id !== id) throw apiError('INVALID_PIPELINE', 'Pipeline id must match URL');
          const result = await method(manager, ['savePipeline', 'putPipeline', 'updatePipeline'], id, value);
          return sendJson(response, 200, result);
        }
        if (request.method === 'DELETE') {
          const result = await method(manager, ['deletePipeline'], id);
          if (result === false) throw apiError('NOT_FOUND', 'Pipeline not found');
          response.writeHead(204); return response.end();
        }
      }
      if (parts[1] === 'runs') {
        const id = parts[2];
        if (!id && request.method === 'GET') return sendJson(response, 200, { runs: await method(manager, ['listRuns']) });
        if (id && parts[3] === 'events' && request.method === 'GET') return handleSse(request, response, id);
        if (id && request.method === 'GET') {
          const run = await method(manager, ['getRun', 'findRun'], id);
          if (!run) throw apiError('NOT_FOUND', 'Run not found');
          return sendJson(response, 200, runView(run));
        }
        if (id && (parts[3] === 'cancel' || parts[3] === 'retry') && request.method === 'POST') {
          if ((await body(request)) !== null) throw apiError('INVALID_BODY', 'Request body must be empty');
           const run = await method(manager, [parts[3] === 'cancel' ? 'cancelRun' : 'retryRun'], id);
           if (!run) throw apiError('NOT_FOUND', 'Run not found');
           return sendJson(response, 202, runView(run));
        }
      }
      throw apiError('NOT_FOUND', 'Resource not found');
    } catch (error) {
      if (!error.status && ['VALIDATION_ERROR', 'INVALID_PIPELINE', 'DAG_ERROR'].includes(error.code)) {
        error.status = 400;
        error.apiError = { code: error.code, message: error.message, ...(error.details === undefined ? {} : { details: error.details }) };
      } else if (!error.status && ['PIPELINE_IN_USE', 'RUN_TERMINAL', 'RUN_NOT_FAILED', 'NOTHING_TO_RETRY'].includes(error.code)) {
        error.status = 409; error.apiError = { code: error.code, message: error.message };
      }
      sendError(response, error);
    }
  };
}
