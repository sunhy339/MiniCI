import { EventEmitter } from 'node:events';

const MAX_CLIENT_QUEUE = 1000;

export class SseBroker extends EventEmitter {
  constructor(options = {}) {
    super();
    this.historyLimit = options.historyLimit ?? 0;
    this.clientQueueLimit = options.clientQueueLimit ?? MAX_CLIENT_QUEUE;
    this.runs = new Map();
    this.subscribers = new Map();
  }

  _state(runId) {
    let state = this.runs.get(runId);
    if (!state) {
      state = { nextId: 1, events: [] };
      this.runs.set(runId, state);
    }
    return state;
  }

  publish(runId, event, data, id) {
    const state = this._state(runId);
    const frameId = Number.isInteger(id) && id > 0 ? id : state.nextId;
    state.nextId = Math.max(state.nextId, frameId + 1);
    const frame = { id: frameId, event, data };
    state.events.push(frame);
    if (state.events.length > this.historyLimit) state.events.splice(0, state.events.length - this.historyLimit);
    for (const subscriber of this.subscribers.get(runId) ?? []) subscriber.send(frame);
    this.emit('event', runId, frame);
    return frame;
  }

  getHistory(runId, afterId = 0) {
    return (this.runs.get(runId)?.events ?? []).filter(frame => frame.id > afterId);
  }

  subscribe(runId, response, options = {}) {
    const set = this.subscribers.get(runId) ?? new Set();
    const client = this.createClient(response, options.paused === true);
    set.add(client);
    this.subscribers.set(runId, set);
    let removed = false;
    const remove = () => {
      if (removed) return;
      removed = true;
      client.close();
      set.delete(client);
      if (!set.size) {
        this.subscribers.delete(runId);
        if (this.historyLimit === 0) this.runs.delete(runId);
      }
    };
    response.once('close', remove);
    remove.send = client.send;
    remove.setReady = client.setReady;
    remove.waitForIdle = client.waitForIdle;
    return remove;
  }

  createClient(response, paused = false) {
    const queue = [];
    let writing = false;
    let closed = false;
    let ready = !paused;
    let idleResolve = null;
    const onDrain = () => {
      writing = false;
      pump();
    };
    const onClose = () => {
      closed = true;
      queue.length = 0;
      response.off('drain', onDrain);
    };
    const pump = () => {
      if (!ready || closed || writing || !queue.length || response.writableEnded || response.destroyed) {
        if (ready && !writing && !queue.length && idleResolve) { idleResolve(); idleResolve = null; }
        return;
      }
      const frame = queue.shift();
      writing = !writeSseFrame(response, frame);
      if (writing) response.once('drain', onDrain);
      else queueMicrotask(pump);
    };
    const send = frame => {
      if (closed || response.writableEnded || response.destroyed) return;
      if (!ready || writing || queue.length) {
        if (queue.length >= this.clientQueueLimit) queue.shift();
        queue.push(frame);
        return;
      }
      writing = !writeSseFrame(response, frame);
      if (writing) response.once('drain', onDrain);
    };
    response.once('close', onClose);
    const setReady = () => { ready = true; pump(); };
    const waitForIdle = () => new Promise(resolve => {
      if (ready && !writing && !queue.length) resolve();
      else idleResolve = resolve;
    });
    return { send, close: onClose, queue, setReady, waitForIdle };
  }

  clear(runId) {
    this.runs.delete(runId);
    for (const subscriber of this.subscribers.get(runId) ?? []) subscriber.close();
    this.subscribers.delete(runId);
  }
}

export function writeSseFrame(response, frame) {
  const payload = JSON.stringify(frame.data);
  return response.write(`id:${frame.id}\nevent:${frame.event}\ndata:${payload}\n\n`);
}

export function parseLastEventId(request) {
  const value = request.headers['last-event-id'];
  const parsed = Number.parseInt(Array.isArray(value) ? value[0] : value, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : 0;
}
