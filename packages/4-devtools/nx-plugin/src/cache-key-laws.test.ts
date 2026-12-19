import { afterAll, describe, expect, it } from 'bun:test';
import type { ProjectGraph } from 'nx/src/config/project-graph';
import type { TargetConfiguration } from 'nx/src/devkit-exports.js';
import {
  BOUNDED_EXEC,
  CARGO_ZIGBUILD,
  executor,
  judge,
  judgedRunners,
  keyedBy,
  list,
  model,
  retireCacheKeyLawsFixtures,
  type Runner,
  type RuntimeRead,
  TYPESCRIPT_EMIT,
} from './__tests__/cache-key-laws.js';

afterAll(retireCacheKeyLawsFixtures);

describe('the cache keys of the Rust runners of this repository, judged by specs/cowshed/laws/cache_key.bend', () => {
  it('judges runners whose keys name producers: the check is not vacuous', async () => {
    const judged = await judgedRunners();
    expect(judged.length).toBeGreaterThan(40);
    // The runners whose tests run Node on the built package read a producer's output, so the judge has one to look for.
    const readers = judged.filter(({ runner }) => runner.crate === 'cowshed-core' || runner.crate === 'cowshed-cli');
    expect(readers.length).toBeGreaterThan(0);
    expect(readers.every(({ evidence, selectors }) => selectors.length > 0 && Object.keys(evidence).length > 0)).toBe(
      true,
    );
  });

  it('(a) keys no TypeScript build output a Rust runner does not read', async () => {
    const keyed = (await judgedRunners()).flatMap((entry) =>
      entry.keyedTs.map((p) => `${entry.runner.id} keys ${p} (${keyedBy(entry, p)}) and its run does not read it`),
    );
    expect(keyed).toEqual([]);
  });

  it("(a') keys no output of another language a Rust runner does not read", async () => {
    const keyed = (await judgedRunners()).flatMap((entry) =>
      entry.keyedOther.map((p) => `${entry.runner.id} keys ${p} (${keyedBy(entry, p)}) and its run does not read it`),
    );
    expect(keyed).toEqual([]);
  });

  it('(b) keys every output the tests of a crate read: some shard of the crate runs the test that reads it', async () => {
    const judged = await judgedRunners();
    const crates = [...new Set(judged.flatMap(({ runner }) => (runner.crate === null ? [] : [runner.crate])))];
    const missing = crates.flatMap((crate) => {
      const shards = judged.filter(({ runner }) => runner.crate === crate);
      const unkeyed = shards[0]?.unkeyed.filter((p) => shards.every((shard) => shard.unkeyed.includes(p))) ?? [];
      return unkeyed.map(
        (p) =>
          `${crate}: a test reads ${p} (${shards[0]?.evidence[p]}) and none of its ${shards.length} runners keys it`,
      );
    });
    expect(missing).toEqual([]);
  });
});

describe('the judge, on a graph that plants each violation', () => {
  const typescriptOutput = { dependentTasksOutputFiles: '**/dist/ts/**/*.js', transitive: true };
  const addon = { dependentTasksOutputFiles: '**/*.node', transitive: true };
  const owner = (inputs: TargetConfiguration['inputs']): ProjectGraph => ({
    nodes: {
      owner: {
        name: 'owner',
        type: 'lib',
        data: {
          root: 'owner',
          targets: {
            'tsc-js': {
              executor: TYPESCRIPT_EMIT,
              options: { tsConfig: 'tsconfig.lib.json' },
              outputs: ['{projectRoot}/dist/ts'],
            },
            'napi-native': {
              executor: 'nx:run-commands',
              options: { command: 'napi build --platform --no-js --dts owner.darwin-arm64.d.ts' },
              outputs: ['{projectRoot}/.cache/native-dev/'],
            },
            'cargo-test-owner': {
              executor: BOUNDED_EXEC,
              options: { command: 'cargo --frozen nextest run' },
              dependsOn: ['napi-native', 'tsc-js'],
              inputs,
            },
          },
        },
      },
    },
    dependencies: { owner: [] },
  });
  const runner: Runner = { project: 'owner', target: 'cargo-test-owner', id: 'owner:cargo-test-owner', crate: 'owner' };
  const readsAddon: RuntimeRead = {
    crates: ['owner'],
    producer: { project: 'owner', target: 'napi-native' },
    glob: '**/*.node',
    evidence: 'a test of the fixture loads the addon',
  };

  it('names the TypeScript output a Rust runner keys without reading it', () => {
    const judged = judge(owner([addon, typescriptOutput]), runner, {}, [readsAddon]);
    expect([judged.keyedTs, judged.keyedOther, judged.unkeyed]).toEqual([['owner:tsc-js'], [], []]);
  });

  it('is silent when the runner keys only the addon it reads', () => {
    const judged = judge(owner([addon]), runner, {}, [readsAddon]);
    expect([judged.keyedTs, judged.keyedOther, judged.unkeyed]).toEqual([[], [], []]);
  });

  it('names an addon the runner keys without reading it, as another language', () => {
    const judged = judge(owner([addon]), runner, {}, []);
    expect([judged.keyedTs, judged.keyedOther, judged.unkeyed]).toEqual([[], ['owner:napi-native'], []]);
  });

  it('names an addon the runner reads and its key leaves out', () => {
    const judged = judge(owner([typescriptOutput]), runner, {}, [readsAddon]);
    expect(judged.unkeyed).toEqual(['owner:napi-native']);
  });

  it('finds the addon a cargo-zigbuild producer writes, as the Linux host builds it', () => {
    const linux = owner([addon]);
    const targets = linux.nodes.owner?.data.targets ?? {};
    targets['napi-x64-linux'] = {
      executor: CARGO_ZIGBUILD,
      options: { output: '{projectRoot}/.cache/native-dev/owner.linux-x64-gnu.node' },
      outputs: ['{options.output}/../'],
    };
    targets['napi-native'] = { executor: 'nx:noop', outputs: [], dependsOn: ['napi-x64-linux'] };
    const judged = judge(linux, runner, {}, [readsAddon]);
    expect([judged.keyedTs, judged.keyedOther, judged.unkeyed]).toEqual([[], [], []]);
  });
});

describe('the cache-key model, on its enumerated corpus and its seeded draws', () => {
  const draws = <A>(seed: bigint, count: number, draw: (rng: model.Rng) => A): A[] => {
    const rng = new model.Rng(seed);
    return Array.from({ length: count }, () => draw(rng));
  };
  const failures = <A extends unknown[]>(
    name: string,
    rows: readonly A[],
    law: (...args: A) => [boolean, string],
  ): string[] =>
    rows.flatMap((row, index) => {
      const [holds, shown] = law(...row);
      return holds ? [] : [`${name} ${index}: ${shown}`];
    });
  const length = model.PROP_LEN_KEY_COMPLETE;
  const graph = (rng: model.Rng): [model.List<model.Tgt>] => [model.gen_ListTgt(rng, length)];
  const inputs = (rng: model.Rng): [model.List<model.Item>, model.List<model.Row>, model.List<model.Row>] => [
    model.gen_ListItem(rng, length),
    model.gen_ListRow(rng, length),
    model.gen_ListRow(rng, length),
  ];
  const checkouts = (
    rng: model.Rng,
  ): [model.List<model.Tgt>, model.Tgt, model.List<model.Row>, model.List<model.Row>] => [
    model.gen_ListTgt(rng, length),
    model.gen_Tgt(rng, length),
    model.gen_ListRow(rng, length),
    model.gen_ListRow(rng, length),
  ];

  it('holds the three laws on every graph the inference builds', () => {
    expect([
      ...failures(
        'rust_key_has_no_ts_output',
        [
          ...model.corpus_rust_key_has_no_ts_output(),
          ...draws(model.SEED_RUST_KEY_HAS_NO_TS_OUTPUT, model.PROPS_RUST_KEY_HAS_NO_TS_OUTPUT, graph),
        ],
        model.law_rust_key_has_no_ts_output,
      ),
      ...failures(
        'key_has_only_reads',
        [
          ...model.corpus_key_has_only_reads(),
          ...draws(model.SEED_KEY_HAS_ONLY_READS, model.PROPS_KEY_HAS_ONLY_READS, graph),
        ],
        model.law_key_has_only_reads,
      ),
      ...failures(
        'key_complete',
        [...model.corpus_key_complete(), ...draws(model.SEED_KEY_COMPLETE, model.PROPS_KEY_COMPLETE, graph)],
        model.law_key_complete,
      ),
    ]).toEqual([]);
  });

  it('holds the key a function of its input bytes, and moving with them', () => {
    expect([
      ...failures('key_is_pure', draws(model.SEED_KEY_IS_PURE, model.PROPS_KEY_IS_PURE, inputs), model.law_key_is_pure),
      ...failures(
        'key_moves_with_input',
        draws(model.SEED_KEY_MOVES_WITH_INPUT, model.PROPS_KEY_MOVES_WITH_INPUT, inputs),
        model.law_key_moves_with_input,
      ),
      ...failures(
        'unchanged_tree_runs_nothing',
        draws(model.SEED_UNCHANGED_TREE_RUNS_NOTHING, model.PROPS_UNCHANGED_TREE_RUNS_NOTHING, checkouts),
        model.law_unchanged_tree_runs_nothing,
      ),
      ...failures(
        'changed_input_changes_key',
        draws(model.SEED_CHANGED_INPUT_CHANGES_KEY, model.PROPS_CHANGED_INPUT_CHANGES_KEY, checkouts),
        model.law_changed_input_changes_key,
      ),
      ...failures('key_can_differ', model.corpus_key_can_differ(), model.law_key_can_differ),
    ]).toEqual([]);
  });

  it('holds the plugin observer refuted on its three-target graph, and the definedness companions', () => {
    expect([
      ...failures('observer_key_refuted', model.corpus_observer_key_refuted(), model.law_observer_key_refuted),
      ...failures(
        'observer_key_sound_when_read',
        model.corpus_observer_key_sound_when_read(),
        model.law_observer_key_sound_when_read,
      ),
      ...failures(
        'inferred_runner_keys_what_it_reads',
        model.corpus_inferred_runner_keys_what_it_reads(),
        model.law_inferred_runner_keys_what_it_reads,
      ),
      ...failures('key_complete_can_fail', model.corpus_key_complete_can_fail(), model.law_key_complete_can_fail),
    ]).toEqual([]);
  });

  it('stops neutral executor paths without hiding a new keyed path to the same module', () => {
    const len = executor.PROP_LEN_CUT_DOES_NOT_HIDE_OTHER_PATHS;
    expect([
      ...failures(
        'neutral_stops_path',
        draws<Parameters<typeof executor.law_neutral_stops_path>>(
          executor.SEED_NEUTRAL_STOPS_PATH,
          executor.PROPS_NEUTRAL_STOPS_PATH,
          (rng) => [executor.gen_ListBool(rng, len), executor.gen_ListBool(rng, len)],
        ),
        executor.law_neutral_stops_path,
      ),
      ...failures(
        'cut_does_not_hide_other_paths',
        draws<Parameters<typeof executor.law_cut_does_not_hide_other_paths>>(
          executor.SEED_CUT_DOES_NOT_HIDE_OTHER_PATHS,
          executor.PROPS_CUT_DOES_NOT_HIDE_OTHER_PATHS,
          (rng) => [
            executor.gen_ListBool(rng, len),
            executor.gen_ListBool(rng, len),
            executor.gen_ListListBool(rng, len),
          ],
        ),
        executor.law_cut_does_not_hide_other_paths,
      ),
    ]).toEqual([]);

    const stopped = list([true, false]);
    const open = list([false, false]);
    expect(executor.closure_keys(list([stopped]))).toBe(false);
    expect(executor.closure_keys(list([stopped, open]))).toBe(true);
    expect(executor.closure_keys(list([open, stopped]))).toBe(true);
  });
});
