import { spawn } from 'node:child_process';
import { StringDecoder } from 'node:string_decoder';

const TERMINATE_TIMEOUT = 5000;

function waitForClose(child, timeout = TERMINATE_TIMEOUT) {
  if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise(resolve => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      child.off('close', finish);
      resolve();
    };
    const timer = setTimeout(finish, timeout);
    child.once('close', finish);
  });
}

async function terminate(child) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const close = waitForClose(child);
  if (process.platform === 'win32' && child.pid) {
    await new Promise(resolve => {
      let killer;
      let done = false;
      let killTimer;
      const finish = () => { if (!done) { done = true; clearTimeout(killTimer); resolve(); } };
      try {
        killer = spawn('taskkill', ['/PID', String(child.pid), '/T', '/F'], { windowsHide: true, stdio: 'ignore' });
        killer.once('error', finish);
        killer.once('close', finish);
        killTimer = setTimeout(finish, TERMINATE_TIMEOUT);
        killTimer.unref?.();
      } catch { finish(); }
    });
  }
  try { child.kill(); } catch {}
  await close;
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
      if (attempt <= node.retries) await onLog({ stream: 'system', text: `attempt ${attempt} failed, retrying (${attempt}/${node.retries})` });
    }
    return last;
  }

  runAttempt(node, attempt, { onLog, signal }) {
    return new Promise(resolve => {
      let child;
      let settled = false;
      let timedOut = false;
      let cancelled = false;
      let spawnError = null;
      let terminationPromise = null;
      let logError = null;
      let logChain = Promise.resolve();
      let timer;
      const decoders = { stdout: new StringDecoder('utf8'), stderr: new StringDecoder('utf8') };
      const pending = { stdout: '', stderr: '' };

      const enqueueLog = (stream, text) => {
        if (!text) return;
        logChain = logChain.then(() => Promise.resolve(onLog({ stream, text }))).catch(error => {
          logError ||= error;
        });
      };
      const flush = stream => {
        const rest = decoders[stream].end();
        if (rest) pending[stream] += rest;
        if (pending[stream]) {
          enqueueLog(stream, pending[stream]);
          pending[stream] = '';
        }
      };
      const requestTermination = () => {
        if (!child) return Promise.resolve();
        if (!terminationPromise) terminationPromise = terminate(child).catch(error => { logError ||= error; });
        return terminationPromise;
      };
      const abort = () => {
        if (!child || child.exitCode !== null || child.signalCode !== null || settled) return;
        cancelled = true;
        void requestTermination();
      };
      const finish = async (code, sig) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        signal?.removeEventListener('abort', abort);
        flush('stdout');
        flush('stderr');
        if (terminationPromise) await terminationPromise;
        else if (child && child.exitCode === null && child.signalCode === null) await requestTermination();
        enqueueLog('system', `attempt ${attempt} exited with code ${code ?? 'unknown'}${sig ? ` (${sig})` : ''}`);
        await logChain;
        const error = logError?.message || spawnError?.message || (
          cancelled ? 'cancelled' : timedOut ? `timeout after ${node.timeoutMs}ms` : code === 0 ? null : `process exited with code ${code ?? 'unknown'}${sig ? ` (${sig})` : ''}`
        );
        const status = logError ? 'failed' : cancelled ? 'cancelled' : timedOut || code !== 0 || spawnError ? 'failed' : 'succeeded';
        resolve({ status, attempt, exitCode: code ?? null, error });
      };

      try {
        child = spawn(node.command, [], { shell: true, cwd: this.repoRoot, env: { ...process.env, ...node.env }, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] });
      } catch (error) {
        spawnError = error;
        resolve({ status: 'failed', attempt, exitCode: null, error: error.message });
        return;
      }
      signal?.addEventListener('abort', abort, { once: true });
      for (const stream of ['stdout', 'stderr']) {
        child[stream].on('data', chunk => {
          pending[stream] += decoders[stream].write(chunk);
          const lines = pending[stream].split(/\r?\n/);
          pending[stream] = lines.pop();
          for (const line of lines) enqueueLog(stream, line);
        });
      }
      timer = setTimeout(() => {
        if (settled) return;
        timedOut = true;
        enqueueLog('system', `timeout after ${node.timeoutMs}ms`);
        void requestTermination();
      }, node.timeoutMs);
      child.once('error', error => {
        if (settled) return;
        spawnError ||= error;
        enqueueLog('system', `process error: ${error.message}`);
        void requestTermination();
        setTimeout(() => { if (!settled) void finish(child.exitCode, child.signalCode); }, TERMINATE_TIMEOUT);
      });
      child.once('close', (code, sig) => { void finish(code, sig); });
      if (signal?.aborted) abort();
    });
  }
}

export default ProcessRunner;
