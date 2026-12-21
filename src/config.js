import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, '..');

function positiveInt(value, fallback, min, max) {
  const n = Number.parseInt(value, 10);
  return Number.isInteger(n) && n >= min && n <= max ? n : fallback;
}

export function getConfig(overrides = {}) {
  const port = positiveInt(overrides.port ?? process.env.MINICI_PORT, 3000, 1, 65535);
  const maxConcurrency = positiveInt(overrides.maxConcurrency ?? process.env.MINICI_MAX_CONCURRENCY, 2, 1, 32);
  return {
    port,
    maxConcurrency,
    repoRoot: overrides.repoRoot ? path.resolve(overrides.repoRoot) : repoRoot,
    dataDir: overrides.dataDir ? path.resolve(overrides.dataDir) : path.join(repoRoot, 'data'),
    pipelinesDir: overrides.pipelinesDir ? path.resolve(overrides.pipelinesDir) : path.join(repoRoot, 'data', 'pipelines'),
    runsDir: overrides.runsDir ? path.resolve(overrides.runsDir) : path.join(repoRoot, 'data', 'runs')
  };
}

export const config = getConfig();
export default config;
