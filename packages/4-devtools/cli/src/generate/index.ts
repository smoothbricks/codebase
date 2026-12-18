import typia from 'typia';
import { run } from '../lib/run.js';

const plugin = '@smoothbricks/nx-plugin';

// Variant registry — drives both CLI subcommands and dispatch.
//
// Each entry maps a `smoo g <variant>` subcommand to an Nx generator in
// @smoothbricks/nx-plugin. cli.ts iterates this record to register
// commander subcommands, so adding a variant here wires it end-to-end.
//
// Generator implementations:
//   create-package  packages/nx-plugin/src/generators/create-package/generator.ts
//   make-public     packages/nx-plugin/src/generators/make-public/generator.ts
//
// To add a new variant:
//   1. Add/extend a generator in packages/nx-plugin/src/generators/
//   2. Register it in packages/nx-plugin/generators.json
//   3. Add a variants entry below

export interface GenerateFlags {
  readonly dryRun: boolean;
  readonly public: boolean;
  readonly wasm: boolean;
}

type VariantOptionFlag = '--public' | '--wasm';

export interface GenerateVariant {
  /** Nx generator name inside @smoothbricks/nx-plugin (e.g. 'create-package'). */
  generator: string;
  /** One-line description shown in `smoo g --help`. */
  description: string;
  /** Build the generator-specific args from the positional <name>. */
  args: (name: string) => string[];
  /** Extra CLI flags beyond the universal --dry-run. */
  options?: readonly VariantOption[];
}

interface VariantOption {
  /** Commander flag syntax (e.g. '--public'). */
  flag: VariantOptionFlag;
  /** Help text for this flag. */
  description: string;
}

const isGenerateFlags = typia.createIs<GenerateFlags>();

export function assertGenerateFlags(flags: GenerateFlags): GenerateFlags {
  if (!isGenerateFlags(flags)) {
    throw new Error('Invalid generator options.');
  }
  return flags;
}

function isFlagEnabled(flags: GenerateFlags, flag: VariantOptionFlag): boolean {
  switch (flag) {
    case '--public':
      return flags.public;
    case '--wasm':
      return flags.wasm;
  }
}

export const variants: Record<string, GenerateVariant> = {
  'ts-lib': {
    generator: 'create-package',
    description: 'Create a TypeScript library package',
    args: (name) => ['--name', name, '--variant', 'ts-lib'],
    options: [{ flag: '--public', description: 'configure for npm publication' }],
  },
  'rust-crate': {
    generator: 'create-package',
    description: 'Create a Rust workspace package',
    args: (name) => ['--name', name, '--variant', 'rust-crate'],
    options: [{ flag: '--wasm', description: 'add wasm-bindgen web and Node.js output families' }],
  },
  'make-public': {
    generator: 'make-public',
    description: 'Promote a private package to npm publication',
    args: (name) => ['--project', name],
  },
};

export function buildGenerateArgs(variantName: string, name: string, flags: GenerateFlags): string[] {
  const variant = variants[variantName];
  if (!variant) {
    const known = Object.keys(variants).join(', ');
    throw new Error(`Unknown generator variant "${variantName}". Available: ${known}`);
  }

  const args = ['g', `${plugin}:${variant.generator}`, ...variant.args(name)];
  for (const opt of variant.options ?? []) {
    if (isFlagEnabled(flags, opt.flag)) {
      args.push(opt.flag);
    }
  }
  if (flags.dryRun) {
    args.push('--dry-run');
  }
  return args;
}

// ---------------------------------------------------------------------------
// Dispatch
// ---------------------------------------------------------------------------

export async function generate(root: string, variantName: string, name: string, flags: GenerateFlags): Promise<void> {
  const validated = assertGenerateFlags(flags);
  const args = buildGenerateArgs(variantName, name, validated);

  await run('nx', args, root);

  // Sync TypeScript project references so the new package is immediately
  // visible in the build graph without a manual `nx sync` step.
  if (!validated.dryRun) {
    await run('nx', ['sync'], root);
  }
}
