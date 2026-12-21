const ID_RE = /^[a-zA-Z0-9_-]+$/;
const TOP_LEVEL = new Set(['id', 'name', 'maxConcurrency', 'nodes']);
const NODE_FIELDS = new Set(['id', 'name', 'command', 'dependsOn', 'env', 'timeoutMs', 'retries']);

function fail(message, details) {
  const error = new Error(message);
  error.code = 'VALIDATION_ERROR';
  if (details !== undefined) error.details = details;
  throw error;
}
function isObject(value) { return value !== null && typeof value === 'object' && !Array.isArray(value); }

export function normalizePipeline(input, { defaultMaxConcurrency = 2 } = {}) {
  if (!isObject(input)) fail('Pipeline must be an object');
  for (const key of Object.keys(input)) if (!TOP_LEVEL.has(key)) fail(`Unknown pipeline field: ${key}`);
  if (typeof input.id !== 'string' || !ID_RE.test(input.id)) fail('Pipeline id must match [a-zA-Z0-9_-]+');
  if (typeof input.name !== 'string' || !input.name.trim()) fail('Pipeline name must be a non-empty string');
  const maxConcurrency = input.maxConcurrency === undefined ? defaultMaxConcurrency : input.maxConcurrency;
  if (!Number.isInteger(maxConcurrency) || maxConcurrency < 1 || maxConcurrency > 32) fail('maxConcurrency must be an integer from 1 to 32');
  if (!Array.isArray(input.nodes) || input.nodes.length === 0) fail('Pipeline nodes must be a non-empty array');
  const ids = new Set();
  const nodes = input.nodes.map((raw, index) => {
    if (!isObject(raw)) fail(`Node ${index} must be an object`);
    for (const key of Object.keys(raw)) if (!NODE_FIELDS.has(key)) fail(`Unknown node field: ${key}`);
    if (typeof raw.id !== 'string' || !ID_RE.test(raw.id)) fail(`Node ${index} id must match [a-zA-Z0-9_-]+`);
    if (ids.has(raw.id)) fail(`Duplicate node id: ${raw.id}`);
    ids.add(raw.id);
    if (typeof raw.name !== 'string' || !raw.name.trim()) fail(`Node ${raw.id} name must be a non-empty string`);
    if (typeof raw.command !== 'string' || !raw.command.trim()) fail(`Node ${raw.id} command must be a non-empty string`);
    const dependsOn = raw.dependsOn === undefined ? [] : raw.dependsOn;
    if (!Array.isArray(dependsOn) || dependsOn.some(id => typeof id !== 'string')) fail(`Node ${raw.id} dependsOn must be an array of strings`);
    if (new Set(dependsOn).size !== dependsOn.length) fail(`Node ${raw.id} has duplicate dependencies`);
    const env = raw.env === undefined ? {} : raw.env;
    if (!isObject(env) || Object.entries(env).some(([key, value]) => typeof key !== 'string' || typeof value !== 'string')) fail(`Node ${raw.id} env must be an object of strings`);
    const timeoutMs = raw.timeoutMs === undefined ? 300000 : raw.timeoutMs;
    if (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 86400000) fail(`Node ${raw.id} timeoutMs must be an integer from 1 to 86400000`);
    const retries = raw.retries === undefined ? 0 : raw.retries;
    if (!Number.isInteger(retries) || retries < 0 || retries > 10) fail(`Node ${raw.id} retries must be an integer from 0 to 10`);
    return { id: raw.id, name: raw.name, command: raw.command, dependsOn: [...dependsOn], env: { ...env }, timeoutMs, retries };
  });
  const normalized = { id: input.id, name: input.name, maxConcurrency, nodes };
  return normalized;
}

export function validatePipeline(input, options) {
  const pipeline = normalizePipeline(input, options);
  // Imported lazily to keep schema validation independently usable.
  return pipeline;
}
export { ID_RE };
export default normalizePipeline;
