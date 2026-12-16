import { afterEach, beforeEach, describe, expect, it } from 'bun:test';
import { createHash } from 'node:crypto';
import { chmodSync, lstatSync, writeFileSync } from 'node:fs';
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  realpath,
  rename,
  rm,
  stat,
  symlink,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import type { ProjectGraph } from 'nx/src/config/project-graph';
import type { Task } from 'nx/src/config/task-graph';
import { expandOutputs } from 'nx/src/native';
import typia from 'typia';
import { pastTick } from './__tests__/past-tick.js';
import { runInRepositoryNx } from './__tests__/repository-nx.js';
import { cargoRuntimeInput, cargoToolchainPathsInput } from './cargo-toolchain-policy.js';
import {
  boundedReceiptRuntimes,
  captureProducerSource,
  captureProducerSources,
  dirtyProviderPaths,
  type OrphanedOutputTask,
  producerOutputPaths,
  type ProducerSourceObservation,
  producerSourceUnchanged,
  producerSourceVerdict,
  type ProducerSourceWitness,
  type ProviderInputProof,
  providerReceipt,
  type RecordedOrphanedOutput,
  removeOrphanedOutputs,
} from './ensure-built-receipt.js';
import { censusStart, nodeStamp, type NodeWitness, recordedStamp } from './ensure-built-witness.js';
import {
  createWorkspaceNxRequire,
  type EnsureBuiltProducerReceipt,
  type EnsureBuiltProducerTool,
  type EnsureBuiltProducerToolNode,
  type EnsureBuiltReceipt,
  probeBuilt,
  providerInputProof,
} from './ensure-built.js';
import {
  movedToolNodes,
  PRODUCER_RECORDS,
  producerEnvironmentIdentity,
  readProducerReceipt,
} from './producer-receipts.js';
import { runtimeInput, scriptcVersionInput } from './runtime-input.js';

let root = '';
let source: ProducerSourceWitness;
let producer: Omit<EnsureBuiltProducerReceipt, 'outputSha256'>;
const task = {
  id: 'app:build',
  target: { project: 'app', target: 'build' },
  overrides: {},
  outputs: ['output'],
  cache: true,
  hash: 'current-key',
} satisfies Task;
const inputs = { files: ['source.txt'], runtime: [], environment: [], depOutputs: [], external: [] };
const proof: ProviderInputProof = {
  kind: 'exact-file-inputs',
  files: ['source.txt'],
  inputs: { [task.id]: inputs },
  runtimeSource: { kind: 'bounded' },
};
function git(...args: string[]): void {
  const result = Bun.spawnSync(['git', '-C', root, ...args], { stderr: 'pipe' });
  expect(result.exitCode, result.stderr.toString()).toBe(0);
}

beforeEach(async () => {
  root = await realpath(await mkdtemp(join(tmpdir(), 'ensure-built-receipt-')));
  git('init', '--quiet');
  await writeFile(join(root, '.gitignore'), 'output/\n');
  await writeFile(join(root, 'source.txt'), 'source');
  git('add', '.');
  git('-c', 'user.name=Receipt fixture', '-c', 'user.email=receipt@example.invalid', 'commit', '-qm', 'fixture');
  await mkdir(join(root, 'output/empty'), { recursive: true });
  await writeFile(join(root, 'output/file'), 'public bytes');
  await symlink('file', join(root, 'output/link'));
  await chmod(join(root, 'output/file'), 0o644);
  await chmod(join(root, 'output/empty'), 0o755);
  const captured = captureProducerSource(root, producerOutputPaths(root, [task], expandOutputs));
  if (!captured.ok) throw new Error(captured.detail);
  source = captured.value;
  producer = {
    version: 2,
    target: task.id,
    argv: ['nx', 'run', task.id],
    trackedTreeClean: true,
    environmentIdentity: 'unit-fixture-nx-hash-identity',
    tools: [],
    wallTimeMs: 0,
    inputs: [
      {
        taskId: task.id,
        overrides: task.overrides,
        declared: [],
        expanded: inputs,
        hashDetails: { command: 'unit-fixture', nodes: {} },
        files: source.files.filter(({ path }) => inputs.files.includes(path)),
      },
    ],
  };
});
afterEach(async () => {
  await rm(root, { recursive: true, force: true });
});

describe('provider receipt', () => {
  it('does not borrow the caller Git directory/index/object namespace for provider provenance', () => {
    const saved = process.env.GIT_DIR;
    process.env.GIT_DIR = join(root, 'not-the-provider-git-directory');
    try {
      expect(providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer).disposition).toBe('hit');
    } finally {
      if (saved === undefined) delete process.env.GIT_DIR;
      else process.env.GIT_DIR = saved;
    }
  });
  it("reads provider provenance without the operator's global git configuration", async () => {
    // The cowshed sandbox denies the operator's global git configuration to a workspace's Nx daemon, which runs these
    // hooks under a host client's HOME; git then dies "unable to access". A self-referencing link fails git the same
    // way (ELOOP), where an unreadable file would only warn (EACCES).
    const home = join(root, 'operator-home');
    await mkdir(home);
    await symlink('.gitconfig', join(home, '.gitconfig'));
    const names = ['HOME', 'XDG_CONFIG_HOME', 'GIT_CONFIG_GLOBAL', 'GIT_CONFIG_NOSYSTEM'] as const;
    const saved = names.map((name) => [name, process.env[name]] as const);
    for (const name of names) delete process.env[name];
    process.env.HOME = home;
    try {
      const captured = captureProducerSource(root, producerOutputPaths(root, [task], expandOutputs));
      expect(captured.ok ? 'captured' : captured.detail).toBe('captured');
      expect(producerSourceUnchanged(root, source)).toEqual({ ok: true, value: true });
    } finally {
      for (const [name, value] of saved) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });
  it('names current hashes, HEAD/tree, independent file digests, link text and empty directory modes', async () => {
    const result = providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer);
    expect(result.disposition).toBe('hit');
    if (result.disposition !== 'hit') throw new Error(result.reason.detail);
    expect(result.receipt.head).toMatch(/^[a-f0-9]{40,64}$/);
    expect(result.receipt.headTree).toMatch(/^[a-f0-9]{40,64}$/);
    expect(result.receipt.workspaceRoot).toBe(root);
    expect(result.receipt.runtimeEnvironmentProvenance).toBe('nx-task-hash-only');
    expect(result.receipt.tasks[0].id).toBe(task.id);
    expect(result.receipt.tasks[0].hash).toBe(task.hash);
    expect(result.receipt.tasks[0].outputs).toContainEqual({
      path: 'output/file',
      type: 'file',
      mode: 0o644,
      sha256: createHash('sha256').update('public bytes').digest('hex'),
    });
    expect(result.receipt.tasks[0].outputs).toContainEqual({
      path: 'output/link',
      type: 'symlink',
      mode: (await lstat(join(root, 'output/link'))).mode & 0o7777,
      linkText: 'file',
    });
    expect(result.receipt.tasks[0].outputs.find(({ path }) => path === 'output/empty')).toMatchObject({
      type: 'directory',
      mode: 0o755,
      entries: [],
    });
  });

  it('ignores unrelated untracked files while retaining tracked-tree production provenance', async () => {
    await writeFile(join(root, 'unrelated.ts'), 'unrelated');
    expect(providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer).disposition).toBe('hit');
    expect(
      providerReceipt(
        root,
        task.id,
        [task],
        { ...proof, kind: 'conservative-provider-source' },
        expandOutputs,
        source,
        producer,
      ).disposition,
    ).toBe('hit');
  });

  it('refuses modified, deleted, newly matched and index-only dirty FILE inputs', async () => {
    await writeFile(join(root, 'source.txt'), 'changed');
    expect(providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer).disposition).toBe('failed');
    git('add', 'source.txt');
    await writeFile(join(root, 'source.txt'), 'source');
    expect(providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer).disposition).toBe('failed');
    git('restore', '--staged', 'source.txt');
    await writeFile(join(root, 'new-source.txt'), 'new');
    expect(
      providerReceipt(
        root,
        task.id,
        [task],
        { ...proof, files: [...proof.files, 'new-source.txt'] },
        expandOutputs,
        source,
        producer,
      ).disposition,
    ).toBe('failed');
    await rm(join(root, 'source.txt'));
    expect(
      providerReceipt(root, task.id, [task], { ...proof, files: [] }, expandOutputs, source, producer).disposition,
    ).toBe('failed');
  });

  it('recomputes output byte/directory identities after every public mutation', async () => {
    const first = providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer);
    if (first.disposition !== 'hit') throw new Error(first.reason.detail);
    await writeFile(join(root, 'output/file'), 'PUBLIC BYTES');
    await chmod(join(root, 'output/empty'), 0o700);
    const next = providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer);
    if (next.disposition !== 'hit') throw new Error(next.reason.detail);
    expect(next.receipt.tasks[0].outputs).not.toEqual(first.receipt.tasks[0].outputs);
    expect(next.receipt.tasks[0].outputs.find(({ path }) => path === 'output/empty')).toMatchObject({ mode: 0o700 });
  });

  it('accepts a new HEAD at the same committed tree without rewriting the producer basis', () => {
    const original = providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer);
    if (original.disposition !== 'hit') throw new Error(original.reason.detail);
    git(
      '-c',
      'user.name=Receipt fixture',
      '-c',
      'user.email=receipt@example.invalid',
      'commit',
      '--allow-empty',
      '-qm',
      'same tree',
    );
    expect(producerSourceUnchanged(root, source)).toEqual({ ok: true, value: true });
    const next = providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer);
    if (next.disposition !== 'hit') throw new Error(next.reason.detail);
    expect(next.receipt.head).toBe(original.receipt.head);
    expect(next.receipt.headTree).toBe(original.receipt.headTree);
    expect(next.receipt.producer.outputSha256).toBe(original.receipt.producer.outputSha256);
  });
  it('revokes a producer pre-source witness for a write/revert even when final bytes match HEAD', async () => {
    await writeFile(join(root, 'source.txt'), 'edited');
    await writeFile(join(root, 'source.txt'), 'source');
    expect(producerSourceUnchanged(root, source).ok).toBe(false);
    expect(providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer).disposition).toBe('failed');
  });
  it('refuses unreadable public bytes, missing outputs and opaque runtime closure', async () => {
    await chmod(join(root, 'output/file'), 0);
    try {
      expect(providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer).disposition).toBe('failed');
    } finally {
      await chmod(join(root, 'output/file'), 0o600);
    }
    await rm(join(root, 'output'), { recursive: true });
    expect(providerReceipt(root, task.id, [task], proof, expandOutputs, source, producer).disposition).toBe('failed');
    expect(
      providerReceipt(
        root,
        task.id,
        [task],
        { ...proof, runtimeSource: { kind: 'opaque', detail: 'unnameable command input closure' } },
        expandOutputs,
        source,
        producer,
      ),
    ).toMatchObject({
      disposition: 'failed',
      reason: { kind: 'provider-proof', detail: 'unnameable command input closure' },
    });
  });

  it('strictly checks a declared output beneath a directory named .cache (including hidden files and byte mutations)', async () => {
    const cacheDir = join(root, '.cache/product-out');
    await mkdir(cacheDir, { recursive: true });
    await writeFile(join(cacheDir, 'artifact.json'), '{"v":1}');
    const cacheTask: Task = { ...task, outputs: ['.cache/product-out'] };
    const first = providerReceipt(root, cacheTask.id, [cacheTask], proof, expandOutputs, source, producer);
    expect(first.disposition).toBe('hit');
    if (first.disposition !== 'hit') throw new Error(first.reason.detail);
    await writeFile(join(cacheDir, '.extra'), 'hidden');
    const withHidden = providerReceipt(root, cacheTask.id, [cacheTask], proof, expandOutputs, source, producer);
    expect(withHidden.disposition).toBe('hit');
    if (withHidden.disposition !== 'hit') throw new Error(withHidden.reason.detail);
    expect(withHidden.receipt.producer.outputSha256).not.toBe(first.receipt.producer.outputSha256);
    await rm(join(cacheDir, '.extra'));
    await writeFile(join(cacheDir, 'artifact.json'), '{"v":2}');
    const mutated = providerReceipt(root, cacheTask.id, [cacheTask], proof, expandOutputs, source, producer);
    expect(mutated.disposition).toBe('hit');
    if (mutated.disposition !== 'hit') throw new Error(mutated.reason.detail);
    expect(mutated.receipt.producer.outputSha256).not.toBe(first.receipt.producer.outputSha256);
  });

  it('binds a tracked symlink by its link text', async () => {
    await symlink('source.txt', join(root, 'tracked-link'));
    git('add', 'tracked-link');
    git('-c', 'user.name=Receipt fixture', '-c', 'user.email=receipt@example.invalid', 'commit', '-qm', 'link');
    const captured = captureProducerSource(root, []);
    if (!captured.ok) throw new Error(captured.detail);
    expect(captured.value.files.find(({ path }) => path === 'tracked-link')).toMatchObject({
      gitBlob: createHash('sha1').update('blob 10\0source.txt').digest('hex'),
      sha256: createHash('sha256').update('source.txt').digest('hex'),
    });
  });
});

describe('a tracked public output', () => {
  // The root cargo-test-build reads the corpus cowshed:wire-fixtures regenerates: one tracked file that is a task's
  // output and a later task's FILE input, which a receipt can bind only to HEAD's own bytes.
  const produced = { ...task, outputs: ['output', 'generated.txt'] } satisfies Task;
  const reads = () => ({ ...proof, files: [...proof.files, 'generated.txt'] });
  async function commitGenerated(): Promise<void> {
    await writeFile(join(root, 'generated.txt'), 'generated');
    git('add', 'generated.txt');
    git('-c', 'user.name=Receipt fixture', '-c', 'user.email=receipt@example.invalid', 'commit', '-qm', 'generated');
  }
  function capture(): ProducerSourceWitness {
    const captured = captureProducerSource(root, producerOutputPaths(root, [produced], expandOutputs));
    if (!captured.ok) throw new Error(captured.detail);
    return captured.value;
  }

  it("stays source while it holds HEAD's bytes, held to them and not to its stamp through the run", async () => {
    await commitGenerated();
    const captured = capture();
    expect(captured.files.map(({ path }) => path)).toContain('generated.txt');
    expect(providerReceipt(root, produced.id, [produced], reads(), expandOutputs, captured, producer).disposition).toBe(
      'hit',
    );
    // A cache restore or a regeneration that writes the same bytes moves its stamp and changes nothing.
    await writeFile(join(root, 'generated.txt'), 'generated');
    await utimes(join(root, 'generated.txt'), 1, 1);
    expect(producerSourceUnchanged(root, captured)).toEqual({ ok: true, value: true });
    await writeFile(join(root, 'generated.txt'), 'regenerated');
    expect(producerSourceUnchanged(root, captured)).toMatchObject({
      ok: false,
      detail: expect.stringContaining('generated.txt'),
    });
    await rm(join(root, 'generated.txt'));
    expect(producerSourceUnchanged(root, captured)).toMatchObject({
      ok: false,
      detail: expect.stringContaining('generated.txt'),
    });
    await mkdir(join(root, 'generated.txt'));
    expect(producerSourceUnchanged(root, captured)).toMatchObject({
      ok: false,
      detail: expect.stringContaining('generated.txt'),
    });
  });

  it('binds none that differs from HEAD when the run starts', async () => {
    await commitGenerated();
    await writeFile(join(root, 'generated.txt'), 'edited');
    const edited = capture();
    expect(edited.files.map(({ path }) => path)).not.toContain('generated.txt');
    expect(providerReceipt(root, produced.id, [produced], reads(), expandOutputs, edited, producer).disposition).toBe(
      'failed',
    );
  });
});

describe('shared producer source capture', () => {
  it("shares file identities but never another target's output exemption", async () => {
    await writeFile(join(root, 'generated.txt'), 'generated');
    git('add', 'generated.txt');
    git('-c', 'user.name=Receipt fixture', '-c', 'user.email=receipt@example.invalid', 'commit', '-qm', 'generated');
    const captured = captureProducerSources(
      root,
      new Map([
        ['emitter', ['generated.txt']],
        ['reader', []],
      ]),
    );
    if (!captured.ok) throw new Error(captured.detail);
    const emitter = captured.value.get('emitter');
    const reader = captured.value.get('reader');
    expect(emitter?.files).toBe(reader?.files);
    expect(emitter?.files.map(({ path }) => path)).toContain('generated.txt');
    expect(emitter?.nodes.some(({ path }) => path === join(root, 'generated.txt'))).toBe(false);
    expect(reader?.nodes.some(({ path }) => path === join(root, 'generated.txt'))).toBe(true);
    await writeFile(join(root, 'generated.txt'), 'other bytes');
    expect(
      captureProducerSources(
        root,
        new Map([
          ['emitter', ['generated.txt']],
          ['reader', []],
        ]),
      ).ok,
    ).toBe(false);
    const outputOnly = captureProducerSources(
      root,
      new Map([
        ['first', ['generated.txt']],
        ['second', ['generated.txt']],
      ]),
    );
    if (!outputOnly.ok) throw new Error(outputOnly.detail);
    expect(outputOnly.value.get('first')?.files.map(({ path }) => path)).not.toContain('generated.txt');
  });
  it('never exempts graph configuration, even when every producer declares it as output', async () => {
    await writeFile(join(root, 'package.json'), '{}');
    git('add', 'package.json');
    git('-c', 'user.name=Receipt fixture', '-c', 'user.email=receipt@example.invalid', 'commit', '-qm', 'manifest');
    await writeFile(join(root, 'package.json'), '{"changed":true}');
    expect(
      captureProducerSources(
        root,
        new Map([
          ['first', ['package.json']],
          ['second', ['package.json']],
        ]),
      ).ok,
    ).toBe(false);
  });
});

describe('receipt runtime provenance', () => {
  it('admits only the existing generated pinned toolchain-version recipe, never a command containing the same words', () => {
    const recipe = cargoRuntimeInput('packages/app', 'rustc -vV && cargo -V').runtime;
    const planned = { [task.id]: { ...inputs, runtime: [recipe] } };
    expect(boundedReceiptRuntimes(planned, ['packages/app'], ['devenv.lock'], true)).toEqual({ kind: 'bounded' });
    expect(boundedReceiptRuntimes(planned, ['packages/app'], [], true).kind).toBe('opaque');
    expect(boundedReceiptRuntimes(planned, ['packages/app'], ['devenv.lock'], false).kind).toBe('opaque');
    expect(
      boundedReceiptRuntimes(
        { [task.id]: { ...inputs, runtime: [`${recipe}; cat /unproved/external`] } },
        ['packages/app'],
        ['devenv.lock'],
        true,
      ).kind,
    ).toBe('opaque');
    expect(
      boundedReceiptRuntimes(
        { [task.id]: { ...inputs, runtime: ['sh arbitrary-source-reader.sh'] } },
        ['packages/app'],
        ['devenv.lock'],
        true,
      ).kind,
    ).toBe('opaque');
  });

  it("admits the generator's declared-programs recipe beside the version recipe, and no other spelling of it", () => {
    const versions = cargoRuntimeInput('packages/app', 'rustc -vV && cargo -V').runtime;
    const programs = cargoToolchainPathsInput().runtime;
    expect(
      boundedReceiptRuntimes(
        { [task.id]: { ...inputs, runtime: [versions, programs] } },
        ['packages/app'],
        ['devenv.lock'],
        true,
      ),
    ).toEqual({ kind: 'bounded' });
    const spelled = `${programs} --elsewhere`;
    expect(
      boundedReceiptRuntimes(
        { [task.id]: { ...inputs, runtime: [versions, spelled] } },
        ['packages/app'],
        ['devenv.lock'],
        true,
      ),
    ).toEqual({ kind: 'opaque', detail: `Unbounded runtime source closure: ${spelled}` });
  });

  it("admits the generator's scriptc version recipe beside a declared toolchain lock pin, and no other spelling", () => {
    const version = scriptcVersionInput().runtime;
    expect(
      boundedReceiptRuntimes(
        { [task.id]: { ...inputs, runtime: [version] } },
        ['packages/app'],
        ['tooling/direnv/devenv.lock'],
        true,
      ),
    ).toEqual({ kind: 'bounded' });
    expect(
      boundedReceiptRuntimes({ [task.id]: { ...inputs, runtime: [version] } }, ['packages/app'], [], true).kind,
    ).toBe('opaque');
    const spelled = `${version} --extra`;
    expect(
      boundedReceiptRuntimes(
        { [task.id]: { ...inputs, runtime: [spelled] } },
        ['packages/app'],
        ['tooling/direnv/devenv.lock'],
        true,
      ),
    ).toEqual({ kind: 'opaque', detail: `Unbounded runtime source closure: ${spelled}` });
  });

  it("refuses a declaration's own spelling of the toolchain versions: only the generator's recipe is one", () => {
    // The spelling cowshed's declared targets carried: the versions through the wrapper, with no directory to run in.
    const spelled = runtimeInput('rustc -vV').runtime;
    expect(
      boundedReceiptRuntimes(
        { [task.id]: { ...inputs, runtime: [spelled] } },
        ['packages/app', '.'],
        ['devenv.lock'],
        true,
      ),
    ).toEqual({ kind: 'opaque', detail: `Unbounded runtime source closure: ${spelled}` });
  });

  it('preserves whitespace, both sides of renames, deletion and index-only status paths', () => {
    expect(
      dirtyProviderPaths(' M source with spaces.ts\0R  new.ts\0old.ts\0D  deleted.ts\0?? new-source.ts\0'),
    ).toEqual(['source with spaces.ts', 'new.ts', 'old.ts', 'deleted.ts', 'new-source.ts']);
  });
});

describe('the producer receipts of this repository', () => {
  // A refusal is one stderr line beside a build that finished, so a declaration that makes a target's graph unprovable
  // breaks that target's receipts unseen. The repository's own declarations are judged here, on its own graph, by the
  // function the hooks call.
  it('prove a bounded runtime source and bind only regular files: every input their task graphs plan is one a receipt can sign', async () => {
    const proofs = await repositoryReceiptProofs();
    expect(proofs.map(({ target }) => target)).not.toEqual([]);
    expect(proofs.filter(({ runtimeSource }) => runtimeSource.kind === 'opaque')).toEqual([]);
    // A receipt binds a symlink by its link text, never the bytes Nx hashed through it: a task that plans one cannot be signed.
    expect(
      proofs.filter(({ linked }) => linked.length !== 0).map(({ target, linked }) => ({ target, linked })),
    ).toEqual([]);
  });
});

/** What the producer hooks conclude about one receipt target of this repository, and the runtime inputs behind it. */
interface RepositoryReceiptProof {
  readonly target: string;
  readonly runtimeSource: ProviderInputProof['runtimeSource'];
  /** The runtime inputs each task of the target's graph plans, for the tasks that plan any. */
  readonly runtimes: Readonly<Record<string, readonly string[]>>;
  /** The FILE inputs the target's tasks plan that are not regular files, or are gone. */
  readonly linked: readonly string[];
}

const parseReceiptProofs = typia.json.createAssertParse<readonly RepositoryReceiptProof[]>();
const RECEIPT_PROOFS_SCRIPT = `const { lstatSync } = await import('node:fs');
const { createWorkspaceNxRequire, parseTargetSelector, providerInputProof } = await import(${JSON.stringify(
  fileURLToPath(new URL('./ensure-built.ts', import.meta.url)),
)});
const root = process.cwd();
const load = createWorkspaceNxRequire(root);
const nxJson = load('nx/src/config/nx-json').readNxJson(root);
const projectGraph = await load('nx/src/project-graph/project-graph').createProjectGraphAsync({ exitOnError: false });
const { createTaskGraph } = load('nx/src/tasks-runner/create-task-graph');
const targets = (nxJson.plugins ?? []).flatMap((entry) =>
  typeof entry === 'object' && entry.plugin === '@smoothbricks/nx-plugin' ? (entry.options?.producerReceipts?.targets ?? []) : [],
);
const proofs = targets.map((target) => {
  const selector = parseTargetSelector(target);
  const taskGraph = createTaskGraph(projectGraph, {}, [selector.project], [selector.target], selector.configuration, {}, false);
  const { files, inputs, runtimeSource } = providerInputProof(root, nxJson, projectGraph, taskGraph, load);
  const runtimes = Object.fromEntries(
    Object.entries(inputs).filter(([, input]) => input.runtime.length > 0).map(([task, input]) => [task, input.runtime]),
  );
  const linked = files.filter((path) => lstatSync(path, { throwIfNoEntry: false })?.isFile() !== true);
  return { target, runtimeSource, runtimes, linked };
});
process.stdout.write(JSON.stringify(proofs));`;

/** `providerInputProof` over each target nx.json declares for producer receipts, as the hooks call it. */
async function repositoryReceiptProofs(): Promise<readonly RepositoryReceiptProof[]> {
  return parseReceiptProofs(await runInRepositoryNx(RECEIPT_PROOFS_SCRIPT));
}

describe('a producer layout change', () => {
  it('removes only recorded former outputs matching prior leaf identity, while protecting ownership transfers, untracked local files, modified/replaced same-name leaves, and missing tracked evidence', async () => {
    const tool = 'packages/tool';
    const step = (
      id: string,
      outputs: string[],
      recordedOutputs: readonly RecordedOrphanedOutput[],
      projectRoot = tool,
    ): OrphanedOutputTask => ({
      id,
      target: { project: id.split(':')[0] ?? id, target: id.split(':')[1] ?? id },
      outputs,
      projectRoot,
      recordedOutputs,
    });
    const fileRecord = (path: string, content: string): RecordedOrphanedOutput => ({
      path,
      type: 'file',
      mode: Number(lstatSync(join(root, path)).mode & 0o7777),
      sha256: createHash('sha256').update(content).digest('hex'),
    });
    const files = [
      `${tool}/dist/bin/smoo-tool`,
      `${tool}/dist/bin/untracked-local.txt`,
      `${tool}/dist/bin/replaced-local.txt`,
      `${tool}/dist/bin/missing-identity.txt`,
      `${tool}/dist/bin/darwin-arm64/smoo-tool`,
      `${tool}/dist/ts/index.js`,
      `${tool}/dist/transferred/handover.bin`,
      'packages/other/dist/kept.js',
      'shared/out/kept.txt',
    ];
    for (const file of files) {
      await mkdir(join(root, file, '..'), { recursive: true });
      await writeFile(join(root, file), file);
    }
    const replacedBySymlink = `${tool}/dist/bin/replaced-by-symlink.txt`;
    await symlink(join(root, `${tool}/dist/ts/index.js`), join(root, replacedBySymlink));
    const previous: readonly OrphanedOutputTask[] = [
      // The old layout: one executable straight in dist/bin, plus outputs replaced locally or transferred to another target.
      step(
        'tool:scriptc-native',
        [`${tool}/dist/bin`, `${tool}/dist/transferred`],
        [
          { path: `${tool}/dist/bin`, type: 'directory' },
          fileRecord(`${tool}/dist/bin/smoo-tool`, `${tool}/dist/bin/smoo-tool`),
          // Replaced at the exact same path by different local file bytes -> must NOT unlink!
          fileRecord(`${tool}/dist/bin/replaced-local.txt`, 'old-product-bytes'),
          // Replaced at the exact same path by a symlink -> must NOT unlink!
          {
            path: replacedBySymlink,
            type: 'file',
            mode: 0o644,
            sha256: createHash('sha256').update('old-product-bytes').digest('hex'),
          },
          // Legacy receipt lacking leaf mode/sha256 -> must NOT unlink!
          { path: `${tool}/dist/bin/missing-identity.txt`, type: 'file' },
          fileRecord(`${tool}/dist/transferred/handover.bin`, `${tool}/dist/transferred/handover.bin`),
        ],
      ),
      step('tool:tsc-js', [`${tool}/dist/ts`], [fileRecord(`${tool}/dist/ts/index.js`, `${tool}/dist/ts/index.js`)]),
      // Left this producer's graph, but its target still exists: not this producer's to clean.
      step(
        'other:build',
        ['packages/other/dist'],
        [fileRecord('packages/other/dist/kept.js', 'packages/other/dist/kept.js')],
        'packages/other',
      ),
      // Outside its project root.
      step('tool:shared', ['shared/out'], [fileRecord('shared/out/kept.txt', 'shared/out/kept.txt')]),
    ];
    // Protected current outputs across ALL workspace targets (including an outside-closure target adopting `transferred`).
    const protectedOutputs = [
      `${tool}/dist/bin/darwin-arm64`,
      `${tool}/dist/ts`,
      `${tool}/dist/transferred/handover.bin`,
    ];
    const currentTaskIds = new Set(['tool:scriptc-arm64-macos', 'tool:tsc-js']);
    const present = async (file: string) =>
      lstat(join(root, file)).then(
        () => true,
        () => false,
      );

    // Missing tracked-source evidence (`tracked === null`) MUST fail closed and delete nothing.
    expect(
      removeOrphanedOutputs(
        root,
        previous,
        protectedOutputs,
        currentTaskIds,
        expandOutputs,
        (task) => task.id !== 'tool:scriptc-native',
        null,
      ),
    ).toEqual([]);
    expect(await present(`${tool}/dist/bin/smoo-tool`)).toBe(true);

    // With valid tracked-source evidence, deletes ONLY `${tool}/dist/bin/smoo-tool` whose current leaf matches the
    // recorded product identity, preserving transfers, untracked files, replaced-same-name files/symlinks, and
    // leaves lacking recorded identity.
    const removed = removeOrphanedOutputs(
      root,
      previous,
      protectedOutputs,
      currentTaskIds,
      expandOutputs,
      (task) => task.id !== 'tool:scriptc-native',
      new Set(),
    );

    expect(removed).toEqual([`${tool}/dist/bin/smoo-tool`]);
    expect(await present(`${tool}/dist/bin/smoo-tool`)).toBe(false);
    for (const file of [...files.slice(1), replacedBySymlink]) expect(await present(file), file).toBe(true);
  });
});

describe('producerSourceVerdict', () => {
  it('judges tracked source stability purely from the captured basis and observed source state', () => {
    const baseTree = 'tree-before';
    const baseOutputs = ['output/file', 'package.json'];
    const clean: ProducerSourceObservation = {
      headTree: baseTree,
      dirtyPaths: [],
      movedNode: null,
      rewrittenOutputs: [],
    };
    const cases: readonly {
      readonly name: string;
      readonly observed: ProducerSourceObservation;
      readonly ok: boolean;
      readonly detailContains?: string;
    }[] = [
      {
        name: 'matching tree with no dirty paths, moved nodes or rewritten outputs passes (empty commit keeps hit)',
        observed: clean,
        ok: true,
      },
      {
        name: 'dirty non-configuration output is exempt',
        observed: { ...clean, dirtyPaths: ['output/file'] },
        ok: true,
      },
      {
        name: 'different HEAD tree refuses naming both trees',
        observed: { ...clean, headTree: 'tree-after' },
        ok: false,
        detailContains: "HEAD's tree is tree-after, not tree-before",
      },
      {
        name: 'dirty tracked source refuses naming the dirty path',
        observed: { ...clean, dirtyPaths: ['source.txt'] },
        ok: false,
        detailContains: 'source.txt differ from HEAD',
      },
      {
        name: 'dirty graph configuration refuses even when listed as a task output',
        observed: { ...clean, dirtyPaths: ['package.json'] },
        ok: false,
        detailContains: 'package.json differ from HEAD',
      },
      {
        name: 'moved source node (write/revert) refuses naming the node',
        observed: { ...clean, movedNode: '/provider/source.txt' },
        ok: false,
        detailContains: '/provider/source.txt',
      },
      {
        name: 'rewritten tracked public output refuses naming the output',
        observed: { ...clean, rewrittenOutputs: ['generated.txt'] },
        ok: false,
        detailContains: 'tracked public output generated.txt no longer holds HEAD',
      },
    ];
    for (const entry of cases) {
      const verdict = producerSourceVerdict(baseTree, baseOutputs, entry.observed);
      expect(verdict.ok, entry.name).toBe(entry.ok);
      if (!verdict.ok && entry.detailContains !== undefined) {
        expect(verdict.detail, entry.name).toContain(entry.detailContains);
      }
    }
  });
});

describe('published producer receipt validation', () => {
  const repoRoot = dirname(dirname(dirname(dirname(dirname(fileURLToPath(import.meta.url))))));
  const sha = (value: unknown) => createHash('sha256').update(JSON.stringify(value)).digest('hex');

  it('validates hit, daemonless hit, env/empty-commit reuse, tampered output, uncached source and tool moves in process', async () => {
    const toolDir = await realpath(await mkdtemp(join(tmpdir(), 'ensure-built-receipt-tool-')));
    const toolPath = join(toolDir, 'fixture-tool');
    const originalToolBytes = '#!/bin/sh\nexit 0\n';
    const savedEnv = {
      NX_DAEMON: process.env.NX_DAEMON,
      PRODUCER_CONSUMER_DIFFERENCE: process.env.PRODUCER_CONSUMER_DIFFERENCE,
    };
    try {
      await symlink(join(repoRoot, 'node_modules'), join(root, 'node_modules'), 'dir');
      await writeFile(join(root, '.gitignore'), 'output/\nnode_modules/\n');
      await writeFile(join(root, 'nx.json'), '{}');
      await writeFile(join(root, 'package.json'), JSON.stringify({ name: 'receipt-fixture' }));
      await writeFile(
        join(root, 'project.json'),
        JSON.stringify({
          name: 'app',
          targets: {
            build: {
              executor: 'nx:run-commands',
              cache: true,
              inputs: ['{projectRoot}/source.txt'],
              outputs: ['{projectRoot}/output'],
              options: { command: 'true' },
            },
          },
        }),
      );
      git('add', '.gitignore', 'nx.json', 'package.json', 'project.json');
      git('-c', 'user.name=Receipt fixture', '-c', 'user.email=receipt@example.invalid', 'commit', '-qm', 'workspace');

      await writeFile(toolPath, originalToolBytes);
      await chmod(toolPath, 0o755);
      await pastTick();
      const toolStats = lstatSync(toolPath, { bigint: true });
      const toolMode = Number(toolStats.mode & 0o7777n);
      const toolSha = createHash('sha256').update(originalToolBytes).digest('hex');
      const toolNode: Extract<EnsureBuiltProducerToolNode, { readonly type: 'file' }> = {
        path: toolPath,
        type: 'file',
        mode: toolMode,
        sha256: toolSha,
        stamp: recordedStamp(toolStats, censusStart()),
        roles: ['resolution'],
      };
      const makeTool = (
        node: Extract<EnsureBuiltProducerToolNode, { readonly type: 'file' }>,
      ): EnsureBuiltProducerTool => ({
        kind: 'executable',
        name: 'fixture-tool',
        from: root,
        path: toolPath,
        physicalPath: toolPath,
        missing: [],
        resolutions: [],
        nodes: [node],
        sha256: sha([{ path: node.path, type: 'file', mode: node.mode, sha256: node.sha256 }]),
      });

      const projectGraph: ProjectGraph = {
        nodes: {
          app: {
            name: 'app',
            type: 'app',
            data: {
              root: '.',
              targets: {
                build: {
                  executor: 'nx:run-commands',
                  cache: true,
                  inputs: ['{projectRoot}/source.txt'],
                  outputs: ['{projectRoot}/output'],
                  options: { command: 'true' },
                },
              },
            },
          },
        },
        dependencies: { app: [] },
      };
      const load = createWorkspaceNxRequire(root);
      const taskGraph = load('nx/src/tasks-runner/create-task-graph').createTaskGraph(
        projectGraph,
        {},
        ['app'],
        ['build'],
        undefined,
        {},
        false,
      );
      const plannedTask = taskGraph.tasks['app:build'];
      if (plannedTask === undefined) throw new Error('expected app:build in synthetic task graph');
      const completedTask: Task = {
        ...plannedTask,
        hash: 'actual-hash',
        hashDetails: { command: 'true', nodes: {} },
      };
      const completedGraph = { ...taskGraph, tasks: { 'app:build': completedTask } };
      const inputProof = providerInputProof(root, {}, projectGraph, completedGraph, load);
      const captured = captureProducerSource(root, producerOutputPaths(root, [completedTask], expandOutputs));
      if (!captured.ok) throw new Error(captured.detail);
      const expanded = inputProof.inputs['app:build'];
      if (expanded === undefined || completedTask.hashDetails === undefined) {
        throw new Error('expected expanded inputs and hashDetails for app:build');
      }
      const byPath = new Map(captured.value.files.map((file) => [file.path, file]));
      const receiptInputs: EnsureBuiltProducerReceipt['inputs'] = [
        {
          taskId: 'app:build',
          overrides: completedTask.overrides,
          declared: ['{projectRoot}/source.txt'],
          expanded,
          hashDetails: completedTask.hashDetails,
          files: expanded.files.map((path) => {
            const file = byPath.get(path);
            if (file === undefined) throw new Error(`missing HEAD-bound file ${path}`);
            return file;
          }),
        },
      ];
      const published = providerReceipt(root, 'app:build', [completedTask], inputProof, expandOutputs, captured.value, {
        version: 2,
        target: 'app:build',
        argv: ['nx', 'run', 'app:build'],
        trackedTreeClean: true,
        environmentIdentity: producerEnvironmentIdentity(receiptInputs),
        inputs: receiptInputs,
        tools: [makeTool(toolNode)],
        wallTimeMs: 1,
      });
      if (published.disposition !== 'hit') throw new Error(published.reason.detail);
      const recordsDir = join(root, PRODUCER_RECORDS);
      await mkdir(recordsDir, { recursive: true });
      await writeFile(join(recordsDir, '.gitignore'), '*\n');
      const receiptPath = join(recordsDir, `producer-receipt-${sha('app:build')}.json`);
      const writePublished = async (receipt: EnsureBuiltReceipt) => {
        await writeFile(
          receiptPath,
          JSON.stringify({
            version: 2,
            disposition: 'published',
            receipt,
            projectGraph,
            taskGraph: completedGraph,
            nxJson: {},
          }),
        );
      };
      await writePublished(published.receipt);

      const outputPath = join(root, 'output/file');
      const sourcePath = join(root, 'source.txt');

      // Baseline hit leaves the output stat untouched and validates cleanly.
      const statBefore = await stat(outputPath, { bigint: true });
      const baseline = readProducerReceipt(root, 'app:build');
      const statAfter = await stat(outputPath, { bigint: true });
      expect(baseline).toEqual({ ok: true, value: published.receipt });
      expect({
        ino: statAfter.ino,
        mtimeNs: statAfter.mtimeNs,
        ctimeNs: statAfter.ctimeNs,
      }).toEqual({
        ino: statBefore.ino,
        mtimeNs: statBefore.mtimeNs,
        ctimeNs: statBefore.ctimeNs,
      });

      // A proven unmoved tool node reuses its recorded hash without opening or re-hashing the file:
      // a sentinel hash passes only when the validator trusts the matching stamp instead of reading bytes.
      const sentinelReceipt: EnsureBuiltReceipt = {
        ...published.receipt,
        producer: {
          ...published.receipt.producer,
          tools: [makeTool({ ...toolNode, sha256: '0'.repeat(64) })],
        },
      };
      await writePublished(sentinelReceipt);
      expect(readProducerReceipt(root, 'app:build')).toEqual({ ok: true, value: sentinelReceipt });
      await writePublished(published.receipt);

      // Table of consumer-side receipt validation verdicts that previously ran through real Nx daemons.
      const verdicts: readonly {
        readonly name: string;
        readonly run: () => Promise<void>;
      }[] = [
        {
          name: 'daemonless probeBuilt hits directly from a valid published receipt',
          run: async () => {
            process.env.NX_DAEMON = 'false';
            const result = await probeBuilt({ target: 'app:build', cwd: root });
            expect(result).toEqual({ disposition: 'hit', receipt: published.receipt });
          },
        },
        {
          name: 'consumer environment differences keep the exact same receipt hit without hashing or inspecting modules',
          run: async () => {
            process.env.PRODUCER_CONSUMER_DIFFERENCE = 'consumer-only';
            expect(readProducerReceipt(root, 'app:build')).toEqual({ ok: true, value: published.receipt });
          },
        },
        {
          name: 'an empty commit advancing HEAD at the same committed tree keeps the exact same receipt hit',
          run: async () => {
            git(
              '-c',
              'user.name=Receipt fixture',
              '-c',
              'user.email=receipt@example.invalid',
              'commit',
              '--allow-empty',
              '-qm',
              'same tree',
            );
            expect(readProducerReceipt(root, 'app:build')).toEqual({ ok: true, value: published.receipt });
          },
        },
        {
          name: 'a tampered public output refuses without overwriting the output',
          run: async () => {
            await writeFile(outputPath, 'tampered');
            try {
              expect(readProducerReceipt(root, 'app:build')).toEqual({
                ok: false,
                detail: 'Public product bytes differ from actual producer receipt',
              });
              expect(await readFile(outputPath, 'utf8')).toBe('tampered');
            } finally {
              await writeFile(outputPath, 'public bytes');
            }
          },
        },
        {
          name: 'an uncached tracked source modification refuses without touching outputs',
          run: async () => {
            await writeFile(sourcePath, 'new uncached source');
            try {
              expect(readProducerReceipt(root, 'app:build')).toEqual({
                ok: false,
                detail: 'Tracked source bytes differ from HEAD: source.txt',
              });
              expect(await readFile(outputPath, 'utf8')).toBe('public bytes');
            } finally {
              await writeFile(sourcePath, 'source');
            }
          },
        },
        {
          name: 'unchanged same-tick capture and settled same-mode chmod keep the hit, while actual ctime moves (in-place rewrite/restore, move-aside/restore) and byte rewrites refuse',
          run: async () => {
            const past = new Date(Date.now() - 1000);
            await utimes(toolPath, past, past);
            const before = lstatSync(toolPath, { bigint: true });
            // Unchanged same-tick `:unproven` stamp (all 6 fields including ctimeNs identical) passes after re-reading bytes.
            const unprovenSameTick: NodeWitness[] = [{ path: toolPath, stamp: `${nodeStamp(before)}:unproven` }];
            expect(movedToolNodes(unprovenSameTick, published.receipt.producer.tools)).toBeNull();
            // Any actual ctime move during execution/validation (including in-place rewrite+restore of bytes & mtime,
            // move-aside/restore, or mid-run chmod) refuses because ctimeNs moved.
            const observed: NodeWitness[] = [
              { path: toolPath, stamp: nodeStamp(Object.assign(before, { ctimeNs: before.mtimeNs })) },
            ];
            chmodSync(toolPath, toolMode);
            expect(movedToolNodes(observed, published.receipt.producer.tools)).toBe(toolPath);
            // A settled same-mode chmod before validation re-reads bytes/mode and keeps the receipt hit.
            await pastTick();
            expect(readProducerReceipt(root, 'app:build')).toEqual({ ok: true, value: published.receipt });
            // Original-inode move-aside + middle-generation + restore advances ctime -> REFUSES!
            const aside = `${toolPath}.aside`;
            await rename(toolPath, aside);
            await writeFile(toolPath, '#!/bin/sh\nexit 9\n');
            await rename(aside, toolPath);
            expect(movedToolNodes(observed, published.receipt.producer.tools)).toBe(toolPath);
            // A byte rewrite during validation refuses and names the tool node.
            const native = load('nx/src/native');
            const originalExpand = native.expandOutputs;
            native.expandOutputs = (...args: Parameters<typeof originalExpand>) => {
              writeFileSync(toolPath, '#!/bin/sh\nexit 1\n');
              return originalExpand(...args);
            };
            try {
              const duringValidation = readProducerReceipt(root, 'app:build');
              expect(duringValidation.ok).toBe(false);
              if (!duringValidation.ok) {
                expect(duringValidation.detail).toContain(
                  'Producer tool namespace changed during independent product validation:',
                );
                expect(duringValidation.detail).toContain(toolPath);
                expect(duringValidation.detail).toContain('[resolution]');
                expect(duringValidation.detail).toContain('sha256=');
              }
            } finally {
              native.expandOutputs = originalExpand;
              await writeFile(toolPath, originalToolBytes);
              await chmod(toolPath, toolMode);
            }
          },
        },
        {
          name: 'a tool file rewritten in place before validation starts refuses with a structured delta naming the node',
          run: async () => {
            await writeFile(toolPath, '#!/bin/sh\nexit 2\n');
            try {
              const rewritten = readProducerReceipt(root, 'app:build');
              expect(rewritten.ok).toBe(false);
              if (!rewritten.ok) {
                expect(rewritten.detail).toContain('Producer tool/module bytes changed: fixture-tool');
                expect(rewritten.detail).toContain(toolPath);
                expect(rewritten.detail).toContain('[resolution]');
                expect(rewritten.detail).toContain('sha256=');
              }
            } finally {
              await writeFile(toolPath, originalToolBytes);
              await chmod(toolPath, toolMode);
            }
          },
        },
      ];

      for (const entry of verdicts) {
        await entry.run();
      }
    } finally {
      if (savedEnv.NX_DAEMON === undefined) delete process.env.NX_DAEMON;
      else process.env.NX_DAEMON = savedEnv.NX_DAEMON;
      if (savedEnv.PRODUCER_CONSUMER_DIFFERENCE === undefined) delete process.env.PRODUCER_CONSUMER_DIFFERENCE;
      else process.env.PRODUCER_CONSUMER_DIFFERENCE = savedEnv.PRODUCER_CONSUMER_DIFFERENCE;
      await rm(toolDir, { recursive: true, force: true });
    }
  });
});
