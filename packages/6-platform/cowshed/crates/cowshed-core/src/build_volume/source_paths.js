// Land (16_build_volumes.md, Land 4 and 5.3): every regular file a task output of the landing checkout's resolved Nx
// graph names, so the land carries generated inputs with the tracked sources. Every target and configuration counts,
// checked or not; @smoothbricks/nx-plugin's output policy (`existingOutputFiles`) reads the declarations and stock Nx
// expands them. No task runner, executor or execution hook runs, and nothing is recorded.
// Usage: <node or bun> - <absolute Nx root>, with this program on stdin. Prints one JSON array of paths relative to that root,
// or `null` when the root's package graph does not resolve @smoothbricks/nx-plugin at all, which leaves its outputs
// without a policy. A graph or read failure, a plugin that is present but throws or misses a module of its own
// included, is stderr and a nonzero exit, never an empty answer.
const answer = process.stdout.write.bind(process.stdout);
process.stdout.write = process.stderr.write.bind(process.stderr);
// Bun's console writes to the descriptor, not through process.stdout.write: route it to stderr as well, so under
// either runtime nothing but the answer reaches stdout.
console.log = console.info = console.debug = console.error;
const fs = require('node:fs');
const path = require('node:path');
const { createRequire } = require('node:module');
const { pathToFileURL } = require('node:url');
const root = process.argv[2];
const cachedGraphMinMs = process.argv[3] !== undefined ? Number(process.argv[3]) : Number.NaN;
if (!root || !path.isAbsolute(root)) {
  throw new Error(`declared output enumeration requires an absolute Nx root, got ${JSON.stringify(root)}`);
}
const workspaceDataDir = path.join(root, '.nx', 'workspace-data');
process.env.NX_WORKSPACE_ROOT_PATH = root;
process.env.NX_WORKSPACE_DATA_DIRECTORY = workspaceDataDir;
process.env.NX_CACHE_DIRECTORY = path.join(root, '.nx', 'cache');
const requireNx = createRequire(path.join(root, 'package.json'));
const { createProjectGraphAsync } = requireNx('nx/src/project-graph/project-graph');

// Reuse `.nx/workspace-data/project-graph.json` when the caller proves the workspace's git state has not
// advanced since the gate wrote it (mtime and computedAt >= cachedGraphMinMs, valid nodes, zero errors).
// Any missing, stale, errored, or unreadable cache falls back to createProjectGraphAsync.
function tryReadCachedProjectGraph() {
  if (!Number.isFinite(cachedGraphMinMs) || cachedGraphMinMs <= 0) {
    return null;
  }
  const graphPath = path.join(workspaceDataDir, 'project-graph.json');
  try {
    const stat = fs.statSync(graphPath);
    if (!stat.isFile() || stat.mtimeMs < cachedGraphMinMs) {
      return null;
    }
    const parsed = JSON.parse(fs.readFileSync(graphPath, 'utf8'));
    if (
      !parsed ||
      typeof parsed !== 'object' ||
      !parsed.nodes ||
      typeof parsed.nodes !== 'object' ||
      Array.isArray(parsed.nodes)
    ) {
      return null;
    }
    if (Array.isArray(parsed.errors) && parsed.errors.length > 0) {
      return null;
    }
    if (typeof parsed.computedAt === 'number' && parsed.computedAt < cachedGraphMinMs) {
      return null;
    }
    return parsed;
  } catch {
    return null;
  }
}

async function main() {
  // The landing tree is the one its gate checked: the land moved only the target since. Reuse the
  // gate's fresh project-graph.json when available so sandboxed enumeration avoids cold-building the
  // graph when no reachable daemon is running; otherwise query the checkout's daemon or build in-process.
  const graph =
    tryReadCachedProjectGraph() ?? (await createProjectGraphAsync({ exitOnError: false, resetDaemonClient: false }));
  // Absent is the package itself not resolving from the root, nothing else: once its manifest resolves, every failure
  // of the plugin's own is the enumeration's failure.
  try {
    requireNx.resolve('@smoothbricks/nx-plugin/package.json');
  } catch (error) {
    if (error.code === 'MODULE_NOT_FOUND' && String(error.message).includes("'@smoothbricks/nx-plugin/package.json'")) {
      return null;
    }
    throw error;
  }
  const policy = requireNx.resolve('@smoothbricks/nx-plugin/build-state-output-policy');
  const { existingOutputFiles } = await import(pathToFileURL(policy).href);
  return existingOutputFiles(graph, root, requireNx('nx/src/native').expandOutputs);
}
main().then(
  (paths) => answer(`${JSON.stringify(paths)}\n`),
  (error) => {
    console.error(error);
    process.exitCode = 1;
  },
);
