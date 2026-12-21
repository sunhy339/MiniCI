import { EventEmitter } from 'node:events';

/**
 * SSE broker for run-scoped event streams. The manager can publish events via
 * publish(runId, type, data), while HTTP clients use subscribe().
 */
export class SseBroker extends EventEmitter {
  constructor(options = {}) {
    super();
    this.historyLimit = options.historyLimit ?? 20000;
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

  publish(runId, event, data) {
    const state = this._state(runId);
    const frame = { id: state.nextId++, event, data };
    state.events.push(frame);
    if (state.events.length > this.historyLimit) state.events.splice(0, state.events.length - this.historyLimit);
    for (const subscriber of this.subscribers.get(runId) ?? []) subscriber.send(frame);
    this.emit('event', runId, frame);
    return frame;
  }

  getHistory(runId, afterId = 0) {
    return (this.runs.get(runId)?.events ?? []).filter((frame) => frame.id > afterId);
  }

  subscribe(runId, response) {
    const set = this.subscribers.get(runId) ?? new Set();
    set.add(response);
    this.subscribers.set(runId, set);
    const remove = () => {
      set.delete(response);
      if (!set.size) this.subscribers.delete(runId);
    };
    response.once('close', remove);
    return remove;
  }

  clear(runId) {
    this.runs.delete(runId);
    this.subscribers.delete(runId);
  }
}

export function writeSseFrame(response, frame) {
  const payload = JSON.stringify(frame.data);
  response.write(`id: ${frame.id}\nevent: ${frame.event}\ndata: ${payload}\n\n`);
}

export function parseLastEventId(request) {
  const value = request.headers['last-event-id'];
  const parsed = Number.parseInt(Array.isArray(value) ? value[0] : value, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : 0;
}
