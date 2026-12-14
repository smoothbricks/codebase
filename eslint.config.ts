import type { Linter } from 'eslint';
import tseslint from 'typescript-eslint';
import { deadlinePlugin } from './tooling/checks/no-unbounded-wait.ts';

// Native bun lint (`SMOO_LINT_BUN`) owns all JS/TS lint rules here — both non-type-aware correctness/style rules
// (replacing Biome) and type-checked assertion rules (rule 9, AGENTS.md "Types"). Custom rules that walk a TypeScript
// program live in eslint.typed.config.ts, which ESLint runs.

/**
 * The sources the deadline rules read (eslint.typed.config.ts): every package source but the bound's own module and
 * test code.
 */
const packageSources = [
  'packages/*/*/src/**/*.ts',
  'packages/*/*/src/**/*.tsx',
  'packages/2-storage/lmao/crates/lmao-core/schema/*.ts',
];
export const UNBOUNDED_WAIT_SOURCES = {
  files: packageSources,
  ignores: [
    // The primitive's own module is the bound.
    'packages/2-storage/lmao/src/lib/errors/Deadline.ts',
    // WHY unbounded: test code and the fixtures only tests load wait under the bound the test runner puts on a test
    // that stops finishing (specs/cowshed/08_testing.md).
    'packages/*/*/src/**/*.test.ts',
    'packages/*/*/src/**/*.test.tsx',
    'packages/*/*/src/**/__tests__/**',
    'packages/*/*/src/**/testing/**',
    'packages/4-devtools/nx-plugin/src/testing.ts',
    'packages/4-devtools/nx-plugin/src/executors/bounded-exec/ram-temp-fixtures.ts',
  ],
};

/** Non-type-aware correctness and style rules (all native in bun lint). */
const jsBaselineRules: Linter.RulesRecord = {
  'no-debugger': 'error',
  'no-duplicate-case': 'error',
  'no-empty': ['error', { allowEmptyCatch: false }],
  'no-unreachable': 'error',
  'no-unsafe-finally': 'error',
  'no-eval': 'error',
  'no-proto': 'error',
  'no-control-regex': 'error',
  'no-template-curly-in-string': 'error',
  'prefer-const': 'error',
  'no-var': 'error',
  eqeqeq: ['error', 'always', { null: 'ignore' }],
  'prefer-template': 'error',
  'no-param-reassign': 'error',
  'no-else-return': 'error',
  'one-var': ['error', 'never'],
  'no-unused-vars': ['error', { argsIgnorePattern: '^_', varsIgnorePattern: '^_', caughtErrorsIgnorePattern: '^_' }],
  'no-restricted-globals': [
    'error',
    { name: 'isNaN', message: 'Use Number.isNaN instead.' },
    { name: 'isFinite', message: 'Use Number.isFinite instead.' },
    { name: 'parseInt', message: 'Use Number.parseInt instead.' },
    { name: 'parseFloat', message: 'Use Number.parseFloat instead.' },
  ],
};

/** TypeScript-specific non-type-aware rules (all native in bun lint). */
const tsBaselineRules: Linter.RulesRecord = {
  ...jsBaselineRules,
  'no-unused-vars': 'off',
  '@typescript-eslint/no-explicit-any': 'error',
  '@typescript-eslint/prefer-as-const': 'error',
  '@typescript-eslint/default-param-last': 'error',
  '@typescript-eslint/prefer-enum-initializers': 'error',
  '@typescript-eslint/no-inferrable-types': 'error',
  '@typescript-eslint/no-non-null-assertion': 'error',
  '@typescript-eslint/no-empty-object-type': ['error', { allowInterfaces: 'always' }],
  '@typescript-eslint/no-unsafe-function-type': 'error',
  '@typescript-eslint/no-wrapper-object-types': 'error',
  '@typescript-eslint/no-unused-vars': [
    'error',
    { argsIgnorePattern: '^_', varsIgnorePattern: '^_', caughtErrorsIgnorePattern: '^_' },
  ],
};

const typeAssertionRules: Linter.RulesRecord = {
  // Catches `as any`, `as unknown as T`, and other unsafe type assertions
  '@typescript-eslint/no-unsafe-type-assertion': 'error',
  // Enforces consistent assertion style and bans object literal assertions
  '@typescript-eslint/consistent-type-assertions': [
    'error',
    {
      assertionStyle: 'as',
      objectLiteralTypeAssertions: 'never',
    },
  ],
};

export default tseslint.config(
  {
    ignores: [
      '**/dist/**',
      '**/dist-*/**',
      '**/node_modules/**',
      '**/*.disabled.ts',
      'packages/3-compiler/bend-emit/vendor/**',
      'tooling/npm-prune-versions.ts',
    ],
  },
  // Non-type-aware baseline rules for JS modules across packages and tooling.
  {
    files: [
      'packages/*/*/src/**/*.{js,cjs,mjs,jsx}',
      'packages/6-platform/cowshed/crates/cowshed-core/src/build_volume/*.js',
      'packages/4-devtools/nx-plugin/runtime/**/*.js',
      'tooling/**/*.{js,cjs,mjs}',
    ],
    rules: jsBaselineRules,
  },
  {
    files: packageSources,
    plugins: {
      '@typescript-eslint': tseslint.plugin,
    },
    languageOptions: {
      parser: tseslint.parser,
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
    rules: {
      ...tsBaselineRules,
      ...typeAssertionRules,
    },
  },
  // tooling/ (land, shell entry, checks) is typed by tooling/tsconfig.test.json, the one program that holds all of its
  // modules. The `lint` target of the tooling project lints that program's tracked files, so a module the program does
  // not include is linted by nobody: keep its include as wide as the directory. The program excludes the git-ignored
  // local draft `npm-prune-versions.ts`, so `typecheck-tests` types what the lint target lints and every checkout of one
  // tree gets the same answer.
  {
    files: ['tooling/**/*.ts', 'tooling/**/*.mts'],
    plugins: {
      '@typescript-eslint': tseslint.plugin,
    },
    languageOptions: {
      parser: tseslint.parser,
      parserOptions: {
        projectService: false,
        project: ['./tooling/tsconfig.test.json'],
        tsconfigRootDir: import.meta.dirname,
      },
    },
    rules: {
      ...tsBaselineRules,
      ...typeAssertionRules,
    },
  },
  // The deadline rules run in ESLint (eslint.typed.config.ts), and these sources carry their
  // `eslint-disable-next-line deadline/no-unbounded-wait` directives. bun lint refuses a directive naming a rule of an
  // unregistered plugin, so the plugin is registered here with no rule on. A directive whose rule this pass does not run
  // suppresses nothing in it and would be reported unused, and that report is per file, never per rule, so it is off
  // for these sources in both passes: `deadline/unbounded-wait-why` is what judges those directives.
  {
    ...UNBOUNDED_WAIT_SOURCES,
    plugins: { deadline: deadlinePlugin },
    linterOptions: { reportUnusedDisableDirectives: 'off' },
  },
  {
    files: ['packages/*/*/src/**/*.test.ts', 'packages/*/*/src/**/*.test.tsx', 'packages/*/*/src/**/__tests__/**/*.ts'],
    languageOptions: {
      parserOptions: {
        projectService: false,
        project: ['./packages/*/*/tsconfig.test.json'],
        tsconfigRootDir: import.meta.dirname,
      },
    },
  },
);
