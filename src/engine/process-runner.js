import { spawn } from 'node:child_process';
import { StringDecoder } from 'node:string_decoder';

const MAX_LOGS = 10000;
const MAX_BYTES = 2 * 1024 * 1024;

function terminate(child) {
  if (process.platform === 'win32' && child.pid) {
    const killer = spawn('taskkill', ['/PID', String(child.pid), '/T', '/F'], { windowsHide: true, stdio: 'ignore' });
    killer.on('error', () => {});
  }
  try { child.kill(); } catch {}
}

export class ProcessRunner {
  constructor({ repoRoot = process.cwd() } = {}) { this.repoRoot = repoRoot; }

  async run(node, { onLog = () => {}, onAttempt = () => {}, signal } = {}) {
    let last;
    for (let attempt = 1; attempt <= node.retries + 1; attempt += 1) {
      if (signal?.aborted) return { status: 'cancelled', attempt: attempt - 1, error: 'cancelled' };
      onAttempt({ attempt });
      const result = await this.runAttempt(node, attempt, { onLog, signal });
      last = result;
      if (result.status === 'succeeded' || result.status === 'cancelled') return result;
      if (attempt <= node.retries) onLog({ stream: 'system', text: `attempt ${attempt} failed, retrying (${attempt}/${node.retries})` });
    }
    return last;
  }

  runAttempt(node, attempt, { onLog, signal }) {
    return new Promise(resolve => {
      let child;
      let settled = false;
      const callbackPromises = [];
      let timedOut = false;
      let cancelled = false;
      const decoders = { stdout: new StringDecoder('utf8'), stderr: new StringDecoder('utf8') };
      const pending = { stdout: '', stderr: '' };
      const emit = (stream, text) => { if (text) callbackPromises.push(Promise.resolve(onLog({ stream, text }))); };
      const flush = stream => { const rest = decoders[stream].end(); if (rest) pending[stream] += rest; if (pending[stream]) { emit(stream, pending[stream]); pending[stream] = ''; } };
      try {
        child = spawn(node.command, [], { shell: true, cwd: this.repoRoot, env: { ...process.env, ...node.env }, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] });
      } catch (error) { resolve({ status: 'failed', attempt, exitCode: null, error: error.message }); return; }
      const abort = () => { cancelled = true; terminate(child); };
      if (signal) { if (signal.aborted) abort(); else signal.addEventListener('abort', abort, { once: true }); }
      for (const stream of ['stdout', 'stderr']) {
        child[stream].on('data', chunk => {
          pending[stream] += decoders[stream].write(chunk);
          const lines = pending[stream].split(/\r?\n/); pending[stream] = lines.pop();
          for (const line of lines) emit(stream, line);
        });
      }
      const timer = setTimeout(() => { timedOut = true; callbackPromises.push(Promise.resolve(onLog({ stream: 'system', text: `timeout after ${node.timeoutMs}ms` }))); terminate(child); }, node.timeoutMs);
      child.on('error', error => { if (settled) return; callbackPromises.push(Promise.resolve(onLog({ stream: 'system', text: `process error: ${error.message}` }))); });
      child.on('close', (code, sig) => {
        if (settled) return; settled = true; clearTimeout(timer); if (signal) signal.removeEventListener('abort', abort);
        flush('stdout'); flush('stderr');
        callbackPromises.push(Promise.resolve(onLog({ stream: 'system', text: `attempt ${attempt} exited with code ${code ?? 'unknown'}${sig ? ` (${sig})` : ''}` })));
        const result = cancelled ? { status: 'cancelled', attempt, exitCode: code, error: 'cancelled' } : timedOut ? { status: 'failed', attempt, exitCode: code, error: `timeout after ${node.timeoutMs}ms` } : code === 0 ? { status: 'succeeded', attempt, exitCode: code, error: null } : { status: 'failed', attempt, exitCode: code, error: `process exited with code ${code ?? 'unknown'}${sig ? ` (${sig})` : ''}` };
        Promise.all(callbackPromises).then(() => resolve(result));
      });
    });
  }
}
export default ProcessRunner;
