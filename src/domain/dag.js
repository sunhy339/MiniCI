export function validateDag(pipeline) {
  const nodes = pipeline.nodes;
  const byId = new Map(nodes.map(node => [node.id, node]));
  for (const node of nodes) {
    for (const dep of node.dependsOn) {
      if (!byId.has(dep)) { const error = new Error(`Missing dependency: ${node.id} -> ${dep}`); error.code = 'VALIDATION_ERROR'; throw error; }
      if (dep === node.id) { const error = new Error(`Node ${node.id} cannot depend on itself`); error.code = 'VALIDATION_ERROR'; throw error; }
    }
  }
  const color = new Map(nodes.map(node => [node.id, 0]));
  const stack = [];
  const visit = id => {
    color.set(id, 1); stack.push(id);
    const node = byId.get(id);
    for (const dep of node.dependsOn) {
      if (color.get(dep) === 1) {
         const start = stack.indexOf(dep);
         const cycle = stack.slice(start).reverse();
         const first = cycle.reduce((best, id, index) => id < cycle[best] ? index : best, 0);
         const ordered = cycle.slice(first).concat(cycle.slice(0, first));
         ordered.push(ordered[0]);
         const error = new Error(`DAG cycle: ${ordered.join(' -> ')}`); error.code = 'VALIDATION_ERROR'; throw error;
      }
      if (color.get(dep) === 0) visit(dep);
    }
    stack.pop(); color.set(id, 2);
  };
  for (const node of nodes) if (color.get(node.id) === 0) visit(node.id);
  return true;
}

export function topologicalSort(pipeline) {
  validateDag(pipeline);
  const byId = new Map(pipeline.nodes.map(node => [node.id, node]));
  const indegree = new Map(pipeline.nodes.map(node => [node.id, node.dependsOn.length]));
  const dependents = new Map(pipeline.nodes.map(node => [node.id, []]));
  for (const node of pipeline.nodes) for (const dep of node.dependsOn) dependents.get(dep).push(node.id);
  const queue = pipeline.nodes.filter(node => indegree.get(node.id) === 0).map(node => node.id);
  const result = [];
  while (queue.length) {
    const id = queue.shift(); result.push(byId.get(id));
    for (const child of dependents.get(id)) if (indegree.set(child, indegree.get(child) - 1).get(child) === 0) queue.push(child);
  }
  return result;
}
export const validateDAG = validateDag;
export const topoSort = topologicalSort;
export default validateDag;
