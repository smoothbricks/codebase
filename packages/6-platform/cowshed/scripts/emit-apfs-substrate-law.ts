import { spawnSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { checkBendFile } from '@smoothbricks/bend-emit';

// The APFS substrate's three pure decision models (01a_apfs.md, 02_workspaces.md "Re-adoption:
// space reclamation" & "Missing main image", 16_build_volumes.md "Substrate" & "Targets and
// seeds") bind three kernels: unmount/detach grace escalation, re-adoption recovery/publication
// convergence, and build-volume adoption/resize capacity policy.
const modelName = 'specs/cowshed/laws/apfs_substrate.bend';
const model = new URL(`../../../${modelName}`, import.meta.url);
const kernels = [
  {
    path: new URL('../crates/cowshed-apfs/src/detach_policy/laws/model.rs', import.meta.url),
    functions: ['decide_dissent', 'grace_expired', 'forces', 'sleeps'],
    laws: ['detach_policy_check'],
  },
  {
    path: new URL('../crates/cowshed-core/src/storage/recovery/re_adopt_plan/laws/model.rs', import.meta.url),
    functions: [
      're_adopt_entry',
      'missing_main_build_plan',
      'retained_build_publication_plan',
      'empty_build_slot_plan',
      'build_swap_plan',
    ],
    laws: ['re_adopt_check'],
  },
  {
    path: new URL('../crates/cowshed-core/src/runtime/build_volumes/capacity_policy/laws/model.rs', import.meta.url),
    functions: ['adoption_capacity_plan', 'adopted_capacity', 'resize_plan'],
    laws: ['capacity_policy_check'],
  },
];
const cap = 400;
const properties = 2000;
const propertyLength = 24;
const book = await checkBendFile(fileURLToPath(model));
const stale: string[] = [];
for (const { path, functions, laws } of kernels) {
  const emission = book.emit({
    target: {
      kind: 'rust-module',
      modelName,
      flags: [
        '--fns',
        functions.join(','),
        '--laws',
        laws.join(','),
        '--cap',
        String(cap),
        '--props',
        String(properties),
        '--prop-len',
        String(propertyLength),
        '--rust-module',
        '--model-name',
        modelName,
      ],
    },
    functions,
    laws,
    cap,
    properties,
    propertyLength,
  });
  if (emission.kind !== 'module') throw new Error('apfs-substrate law: expected a Rust module');
  const formatted = spawnSync('rustfmt', ['--edition', '2024'], {
    input: emission.source,
    encoding: 'utf8',
    timeout: 30_000,
  });
  if (formatted.error || formatted.status !== 0) {
    throw new Error(`apfs-substrate law: rustfmt failed (exit ${formatted.status}): ${formatted.stderr}`, {
      cause: formatted.error,
    });
  }
  const targetPath = fileURLToPath(path);
  if (process.argv.includes('--check')) {
    if (readFileSync(targetPath, 'utf8') !== formatted.stdout) stale.push(targetPath);
  } else {
    mkdirSync(dirname(targetPath), { recursive: true });
    writeFileSync(targetPath, formatted.stdout);
  }
}
if (stale.length > 0) {
  throw new Error(
    `apfs-substrate law: ${stale.join(', ')} differ; run bun run --filter @smoothbricks/cowshed emit-apfs-substrate-law`,
  );
}
