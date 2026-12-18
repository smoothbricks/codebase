/// <reference types="bun" />
// Planted fixtures for the native TypeScript Compiler API typed-AST linter (packages/4-devtools/cli/src/lint/typed-ast-linter.ts).
// Proves every core and anti-slop rule fires red on planted bad source and passes on its clean twin (60-second substitution test).
//
// (kept as fixtures, not *.test.ts: the name must stay invisible to bun test globs, since no package tsconfig owns
// this directory.)
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import {
  lintFilesWithTypedAst,
  type TypedLintRuleId,
} from '../../packages/4-devtools/cli/src/lint/typed-ast-linter.ts';

interface RuleFixture {
  readonly name: string;
  readonly filename: string;
  readonly bad: string;
  readonly expectedRule: TypedLintRuleId;
  readonly clean: string;
}

const workspace = dirname(dirname(import.meta.dir));
const root = mkdtempSync(join(tmpdir(), 'smoo-typed-lint-fixtures-'));
let failures = 0;

const ruleFixtures: readonly RuleFixture[] = [
  {
    name: 'NO-UNSAFE-TYPE-ASSERTION (unknown -> string)',
    filename: 'src/unsafe-assert.ts',
    bad: 'const x: unknown = 1; export const y = x as string;\n',
    expectedRule: 'NO-UNSAFE-TYPE-ASSERTION',
    clean: 'export const y = 1 as number;\n',
  },
  {
    name: 'CONSISTENT-TYPE-ASSERTIONS (angle-bracket)',
    filename: 'src/angle-assert.ts',
    bad: 'export const y = <number>1;\n',
    expectedRule: 'CONSISTENT-TYPE-ASSERTIONS',
    clean: 'export const y = 1 as number;\n',
  },
  {
    name: 'CONSISTENT-TYPE-ASSERTIONS (object-literal)',
    filename: 'src/obj-assert.ts',
    bad: 'export const o = { a: 1 } as { a: number };\n',
    expectedRule: 'CONSISTENT-TYPE-ASSERTIONS',
    clean: 'export const o: { a: number } = { a: 1 };\n',
  },
  {
    name: 'NO-EXPLICIT-ANY',
    filename: 'src/explicit-any.ts',
    bad: 'export const value: any = 1;\n',
    expectedRule: 'NO-EXPLICIT-ANY',
    clean: 'export const value: number = 1;\n',
  },
  {
    name: 'NO-NON-NULL-ASSERTION',
    filename: 'src/non-null.ts',
    bad: 'export function first(xs: string[]): string { return xs[0]!; }\n',
    expectedRule: 'NO-NON-NULL-ASSERTION',
    clean: 'export function first(xs: string[]): string { return xs[0] ?? ""; }\n',
  },
  {
    name: 'NO-ANY-OR-UNKNOWN-BAG (Record<string, unknown>)',
    filename: 'src/open-bag-record.ts',
    bad: 'export type Bag = Record<string, unknown>;\n',
    expectedRule: 'NO-ANY-OR-UNKNOWN-BAG',
    clean: 'export interface ClosedBag { readonly id: string; }\n',
  },
  {
    name: 'NO-ANY-OR-UNKNOWN-BAG (open index signature)',
    filename: 'src/open-bag-index.ts',
    bad: 'export interface OpenMap { [k: string]: unknown; }\n',
    expectedRule: 'NO-ANY-OR-UNKNOWN-BAG',
    clean: 'export interface ClosedMap { readonly name: string; }\n',
  },
  {
    name: 'NO-ANY-OR-UNKNOWN-BAG (Map<string, unknown>)',
    filename: 'src/open-bag-map.ts',
    bad: 'export const bag: Map<string, unknown> = new Map();\n',
    expectedRule: 'NO-ANY-OR-UNKNOWN-BAG',
    clean: 'export const bag: Map<string, number> = new Map();\n',
  },
  {
    name: 'NO-HANDROLLED-TYPEGUARD (x is T predicate)',
    filename: 'src/handrolled-predicate.ts',
    bad: 'export function checkUser(x: unknown): x is { name: string } { return typeof x === "string"; }\n',
    expectedRule: 'NO-HANDROLLED-TYPEGUARD',
    clean: 'export function checkName(x: string): boolean { return x.length > 0; }\n',
  },
  {
    name: 'NO-HANDROLLED-TYPEGUARD (isRecord helper)',
    filename: 'src/handrolled-isrecord.ts',
    bad: 'export function isRecord(x: unknown): boolean { return Boolean(x); }\n',
    expectedRule: 'NO-HANDROLLED-TYPEGUARD',
    clean: 'export function isNonEmpty(x: string): boolean { return x.length > 0; }\n',
  },
  {
    name: 'NO-HANDROLLED-TYPEGUARD (typeof object && !== null probe)',
    filename: 'src/handrolled-probe.ts',
    bad: 'export function probe(x: unknown): boolean { return typeof x === "object" && x !== null; }\n',
    expectedRule: 'NO-HANDROLLED-TYPEGUARD',
    clean: 'export function probe(x: string | null): boolean { return x !== null; }\n',
  },
  {
    name: 'NO-TYPIA-ON-OPEN-BAG (typia.is<Record<string, unknown>>)',
    filename: 'src/typia-open-bag.ts',
    bad: 'import typia from "typia";\nexport const check = typia.createIs<Record<string, unknown>>();\n',
    expectedRule: 'NO-TYPIA-ON-OPEN-BAG',
    clean:
      'import typia from "typia";\nexport interface Payload { readonly ok: boolean; }\nexport const check = typia.createIs<Payload>();\n',
  },
  {
    name: 'NO-TYPIA-ON-OPEN-BAG (nested unknown property)',
    filename: 'src/typia-nested-unknown.ts',
    bad: 'import typia from "typia";\ninterface Envelope { readonly data: unknown; }\nexport const check = typia.createValidate<Envelope>();\n',
    expectedRule: 'NO-TYPIA-ON-OPEN-BAG',
    clean:
      'import typia from "typia";\ninterface Envelope { readonly data: string; }\nexport const check = typia.createValidate<Envelope>();\n',
  },
  {
    name: 'NO-TIMER-TEST-WAITS (setTimeout in *.test.ts)',
    filename: 'src/sample.test.ts',
    bad: 'export async function wait(): Promise<void> { await new Promise((r) => setTimeout(r, 10)); }\n',
    expectedRule: 'NO-TIMER-TEST-WAITS',
    clean: 'export async function wait(ready: Promise<void>): Promise<void> { await ready; }\n',
  },
  {
    name: 'NO-TIMER-TEST-WAITS (wall-clock perf bound in *.test.ts)',
    filename: 'src/perf.test.ts',
    bad: 'declare function expect(v: number): { toBeLessThan(n: number): void };\nexport function bench(elapsed: number): void { expect(elapsed).toBeLessThan(50); }\n',
    expectedRule: 'NO-TIMER-TEST-WAITS',
    clean:
      'declare function expect(v: number): { toBeLessThan(n: number): void };\nexport function bench(ops: number): void { expect(ops).toBeLessThan(50); }\n',
  },
  {
    name: 'HTS-UNBRANDED-BOUNDARY (bare port: number)',
    filename: 'src/unbranded-port.ts',
    bad: 'export function listen(port: number): number { return port; }\n',
    expectedRule: 'HTS-UNBRANDED-BOUNDARY',
    clean:
      'type NetworkPort = number & { readonly __brand: "NetworkPort" };\nexport function listen(port: NetworkPort): NetworkPort { return port; }\n',
  },
  {
    name: 'NO-RESTRICTED-GLOBALS (isNaN)',
    filename: 'src/restricted-global.ts',
    bad: 'export function check(x: number): boolean { return isNaN(x); }\n',
    expectedRule: 'NO-RESTRICTED-GLOBALS',
    clean: 'export function check(x: number): boolean { return Number.isNaN(x); }\n',
  },
  {
    name: 'NO-FLOATING-PROMISE',
    filename: 'src/floating-promise.ts',
    bad: 'async function work(): Promise<void> {}\nexport function start(): void { work(); }\n',
    expectedRule: 'NO-FLOATING-PROMISE',
    clean: 'async function work(): Promise<void> {}\nexport async function start(): Promise<void> { await work(); }\n',
  },
  {
    name: 'QUAD-LINEAR-IN-LOOP',
    filename: 'src/quad-linear-in-loop.ts',
    bad: 'export function countHits(haystack: readonly string[], needles: readonly string[]): number { let n = 0; for (const x of needles) { if (haystack.includes(x)) n++; } return n; }\n',
    expectedRule: 'QUAD-LINEAR-IN-LOOP',
    clean:
      'export function countHits(haystack: readonly string[], needles: readonly string[]): number { const index = new Set(haystack); let n = 0; for (const x of needles) { if (index.has(x)) n++; } return n; }\n',
  },
];

try {
  writeFileSync(
    join(root, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        strict: true,
        noEmit: true,
        target: 'ES2022',
        module: 'Preserve',
        moduleResolution: 'Bundler',
        skipLibCheck: true,
        typeRoots: [join(workspace, 'node_modules/@types')],
        paths: {
          typia: [join(workspace, 'node_modules/typia/lib/index.d.ts')],
        },
      },
      include: ['src/**/*.ts'],
    }),
  );

  for (const fixture of ruleFixtures) {
    const abs = join(root, fixture.filename);
    mkdirSync(dirname(abs), { recursive: true });

    writeFileSync(abs, fixture.bad);
    const badFindings = lintFilesWithTypedAst(root, [fixture.filename], {
      antiSlop: 'all',
      checkUnboundedWaits: false,
      checkUnbrandedBoundaries: true,
    });
    if (!badFindings.some((f) => f.rule === fixture.expectedRule)) {
      failures += 1;
      console.error(
        `FAIL ${fixture.name} (bad)\n  expected rule: ${fixture.expectedRule}\n  actual: ${JSON.stringify(badFindings)}`,
      );
    }

    writeFileSync(abs, fixture.clean);
    const cleanFindings = lintFilesWithTypedAst(root, [fixture.filename], {
      antiSlop: 'all',
      checkUnboundedWaits: false,
      checkUnbrandedBoundaries: true,
    });
    if (cleanFindings.length > 0) {
      failures += 1;
      console.error(`FAIL ${fixture.name} (clean)\n  expected: []\n  actual: ${JSON.stringify(cleanFindings)}`);
    }
  }
} finally {
  rmSync(root, { recursive: true, force: true });
}

if (failures > 0) {
  console.error(`lint-rules fixtures: ${failures} failed`);
  process.exit(1);
}
console.log(
  `lint-rules fixtures: all ${ruleFixtures.length} typed-AST rules fired on bad source and passed clean twins`,
);
