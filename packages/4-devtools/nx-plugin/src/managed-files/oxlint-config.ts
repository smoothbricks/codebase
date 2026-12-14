import { parse as parseToml } from 'smol-toml';
import typia from 'typia';
import { specifierPackage } from '../bun-lock-scope.js';

/** Every built-in Oxlint rule category that overlaps with ESLint / `bun lint` when left enabled. */
export const OXLINT_BUILT_IN_CATEGORIES = [
  'correctness',
  'suspicious',
  'pedantic',
  'perf',
  'style',
  'restriction',
  'nursery',
] as const;

export type OxlintBuiltInCategory = (typeof OXLINT_BUILT_IN_CATEGORIES)[number];

/** Managed JS plugins loaded by the React workspace `.oxlintrc.json` template. */
export const REACT_OXLINT_JS_PLUGINS = [
  'oxlint-plugin-react-doctor',
  'eslint-plugin-react-you-might-not-need-an-effect',
] as const;

/** Object form of a `jsPlugins` entry in `.oxlintrc.json`. */
export interface OxlintJsPluginObject {
  readonly name?: string;
  readonly specifier: string;
}

/** One entry in `.oxlintrc.json`'s `jsPlugins` array. */
export type OxlintJsPluginEntry = string | OxlintJsPluginObject;

/** Built-in category severity overrides in `.oxlintrc.json`. */
export interface OxlintCategoriesConfig {
  readonly correctness?: string;
  readonly suspicious?: string;
  readonly pedantic?: string;
  readonly perf?: string;
  readonly style?: string;
  readonly restriction?: string;
  readonly nursery?: string;
}

/** Closed schema slice of `.oxlintrc.json` inspected by Nx cache keying and monorepo validation. */
export interface OxlintConfigDocument {
  readonly categories?: OxlintCategoriesConfig;
  readonly jsPlugins?: readonly OxlintJsPluginEntry[];
}

export const isOxlintConfigDocument = typia.createIs<OxlintConfigDocument>();

interface BunfigLintHost {
  readonly lint: {
    readonly enabled?: boolean;
  };
}

const hasBunfigLintObject = typia.createIs<BunfigLintHost>();

const BARE_SPECIFIER_PATTERN = /^[@\w]/u;
const RELATIVE_SPECIFIER_PATTERN = /^\.\.?(?:\/|$)/u;

/** Returns the bare npm package name for `specifier`, or `null` for relative/URL/non-bare specifiers. */
export function bareNpmPackageName(specifier: string): string | null {
  if (RELATIVE_SPECIFIER_PATTERN.test(specifier)) {
    return null;
  }
  if (!BARE_SPECIFIER_PATTERN.test(specifier) || specifier.includes(':')) {
    return null;
  }
  return specifierPackage(specifier);
}

/** Classified `jsPlugins` specifiers extracted from an `.oxlintrc.json` document. */
export interface ExtractedOxlintJsPlugins {
  /** Deduplicated, sorted npm package names (bare specifiers stripped to package/scope). */
  readonly barePackages: string[];
  /** Deduplicated, sorted relative module specifiers as written in the config. */
  readonly relativePaths: string[];
}

/**
 * Extracts npm package names and relative module paths from `.oxlintrc.json`'s `jsPlugins`.
 * Accepts both string entries and `{ name, specifier }` objects.
 */
export function extractOxlintJsonJsPlugins(parsed: unknown): ExtractedOxlintJsPlugins {
  if (!isOxlintConfigDocument(parsed) || parsed.jsPlugins === undefined) {
    return { barePackages: [], relativePaths: [] };
  }
  const barePackages = new Set<string>();
  const relativePaths = new Set<string>();
  for (const entry of parsed.jsPlugins) {
    const specifier = typeof entry === 'string' ? entry : entry.specifier;
    if (RELATIVE_SPECIFIER_PATTERN.test(specifier)) {
      relativePaths.add(specifier);
    } else {
      const packageName = bareNpmPackageName(specifier);
      if (packageName !== null) {
        barePackages.add(packageName);
      }
    }
  }
  return {
    barePackages: [...barePackages].sort(),
    relativePaths: [...relativePaths].sort(),
  };
}

/**
 * Returns the built-in Oxlint categories that are NOT explicitly `"off"` in `parsed`.
 * Empty when every category in {@link OXLINT_BUILT_IN_CATEGORIES} is set to `"off"`.
 */
export function nonOffOxlintCategories(parsed: unknown): OxlintBuiltInCategory[] {
  if (!isOxlintConfigDocument(parsed) || parsed.categories === undefined) {
    return [...OXLINT_BUILT_IN_CATEGORIES];
  }
  const categories = parsed.categories;
  return OXLINT_BUILT_IN_CATEGORIES.filter((category) => categories[category] !== 'off');
}

/**
 * True when `bunfig.toml` text declares an active `[lint]` table (i.e. present and not `enabled = false`).
 * Safe in both Node (Nx plugin daemon) and Bun.
 */
export function hasBunfigLintSection(tomlText: string | null): boolean {
  if (tomlText === null || tomlText.trim() === '') {
    return false;
  }
  try {
    const parsed: unknown = parseToml(tomlText);
    return hasBunfigLintObject(parsed) && parsed.lint.enabled !== false;
  } catch {
    return false;
  }
}

/**
 * Curated React anti-slop rules shared across React workspaces:
 * - `eslint-plugin-react-you-might-not-need-an-effect` (all 9 effect anti-patterns)
 * - `oxlint-plugin-react-doctor` (high-signal global state, effect, render, and architecture rules)
 */
const REACT_ANTI_SLOP_RULES: Readonly<Record<string, 'error' | 'warn'>> = {
  'react-you-might-not-need-an-effect/no-derived-state': 'error',
  'react-you-might-not-need-an-effect/no-chain-state-updates': 'error',
  'react-you-might-not-need-an-effect/no-event-handler': 'error',
  'react-you-might-not-need-an-effect/no-adjust-state-on-prop-change': 'error',
  'react-you-might-not-need-an-effect/no-reset-all-state-on-prop-change': 'error',
  'react-you-might-not-need-an-effect/no-pass-live-state-to-parent': 'error',
  'react-you-might-not-need-an-effect/no-pass-data-to-parent': 'error',
  'react-you-might-not-need-an-effect/no-external-store-subscription': 'error',
  'react-you-might-not-need-an-effect/no-initialize-state': 'error',
  'react-doctor/effect-needs-cleanup': 'error',
  'react-doctor/effect-listener-cleanup-mismatch': 'error',
  'react-doctor/effect-listener-cleanup-reference-mismatch': 'error',
  'react-doctor/effect-observer-needs-disconnect': 'error',
  'react-doctor/effect-remove-listener-inline-handler': 'error',
  'react-doctor/no-effect-with-fresh-deps': 'error',
  'react-doctor/no-effect-event-in-deps': 'error',
  'react-doctor/no-mutable-in-deps': 'error',
  'react-doctor/no-set-state-in-render': 'error',
  'react-doctor/no-set-state-after-await-in-effect': 'warn',
  'react-doctor/no-derived-state-effect': 'error',
  'react-doctor/no-effect-chain': 'warn',
  'react-doctor/no-effect-event-handler': 'warn',
  'react-doctor/no-fetch-in-effect': 'warn',
  'react-doctor/no-self-updating-effect': 'error',
  'react-doctor/no-impure-state-updater': 'error',
  'react-doctor/no-mutating-reducer-state': 'error',
  'react-doctor/no-direct-state-mutation': 'error',
  'react-doctor/no-nested-component-definition': 'error',
  'react-doctor/no-create-context-in-render': 'error',
  'react-doctor/no-create-store-in-render': 'error',
  'react-doctor/no-ref-current-in-render': 'error',
  'react-doctor/no-random-key': 'error',
  'react-doctor/no-array-index-as-key': 'warn',
  'react-doctor/no-giant-component': 'warn',
  'react-doctor/no-render-in-render': 'warn',
  'react-doctor/rerender-dependencies': 'error',
  'react-doctor/no-eval': 'error',
};

export interface RenderOxlintConfigOptions {
  /** True when `eslint.config.*` or `bunfig.toml` `[lint]` is active alongside Oxlint. */
  readonly hasEslintConfig: boolean;
}

/**
 * Renders the managed root `.oxlintrc.json` for React workspaces.
 * When ESLint / `bun lint` is also active, all 7 built-in Oxlint categories are explicitly `"off"`
 * so Oxlint runs only the curated JS plugin rules with zero overlap.
 */
export function renderOxlintConfigJson(options: RenderOxlintConfigOptions): string {
  const categories = options.hasEslintConfig
    ? Object.fromEntries(OXLINT_BUILT_IN_CATEGORIES.map((category) => [category, 'off']))
    : undefined;
  const config = {
    $schema: './node_modules/oxlint/configuration_schema.json',
    ...(categories !== undefined ? { categories } : {}),
    jsPlugins: [...REACT_OXLINT_JS_PLUGINS],
    rules: REACT_ANTI_SLOP_RULES,
  };
  return `${JSON.stringify(config, null, 2)}\n`;
}
