import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { formatTypedLintFindings, lintFilesWithTypedAst, resolveChangedBaseRef } from './typed-ast-linter.js';

function gitSync(cwd: string, args: string[]): string {
  const res = spawnSync('git', args, { cwd, encoding: 'utf8', timeout: 10_000 });
  if (res.status !== 0) {
    throw new Error(`git ${args.join(' ')} failed: ${res.stderr}`);
  }
  return res.stdout.trim();
}

describe('native TypeScript Compiler API typed-AST linter', () => {
  it('catches anti-slop rules, unsafe assertions, and timer waits in tests while passing clean code', () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-typed-ast-linter-'));
    try {
      mkdirSync(join(root, 'src'), { recursive: true });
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
          },
          include: ['src/**/*.ts'],
        }),
      );
      writeFileSync(
        join(root, 'src/bad.ts'),
        [
          'export type OpenBag = Record<string, unknown>;',
          'export function isRecord(x: unknown): x is OpenBag { return typeof x === "object" && x !== null; }',
          'export function unsafe(x: unknown): string { return x as string; }',
          'export function listen(port: number): number { return port; }',
        ].join('\n'),
      );
      writeFileSync(
        join(root, 'src/bad.test.ts'),
        'export async function slow(): Promise<void> { await new Promise((r) => setTimeout(r, 5)); }\n',
      );
      writeFileSync(
        join(root, 'src/clean.ts'),
        [
          'export interface ClosedPayload { readonly id: string; readonly count: number; }',
          'export function doubleCount(payload: ClosedPayload): number { return payload.count * 2; }',
        ].join('\n'),
      );

      const bad = lintFilesWithTypedAst(root, ['src/bad.ts', 'src/bad.test.ts'], {
        antiSlop: 'all',
        checkUnboundedWaits: false,
      });
      const rules = new Set(bad.map((f) => f.rule));
      expect(rules.has('NO-ANY-OR-UNKNOWN-BAG')).toBe(true);
      expect(rules.has('NO-HANDROLLED-TYPEGUARD')).toBe(true);
      expect(rules.has('NO-UNSAFE-TYPE-ASSERTION')).toBe(true);
      expect(rules.has('HTS-UNBRANDED-BOUNDARY')).toBe(true);
      expect(rules.has('NO-TIMER-TEST-WAITS')).toBe(true);
      expect(formatTypedLintFindings(bad)).toContain('[NO-ANY-OR-UNKNOWN-BAG]');

      const clean = lintFilesWithTypedAst(root, ['src/clean.ts'], {
        antiSlop: 'all',
        checkUnboundedWaits: false,
      });
      expect(clean).toEqual([]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it('emits at most one NO-HANDROLLED-TYPEGUARD finding on chained && typeof-object-not-null probes', () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-typed-ast-chained-'));
    try {
      mkdirSync(join(root, 'src'), { recursive: true });
      writeFileSync(
        join(root, 'tsconfig.json'),
        JSON.stringify({
          compilerOptions: { strict: true, noEmit: true, target: 'ES2022', skipLibCheck: true },
          include: ['src/**/*.ts'],
        }),
      );
      writeFileSync(
        join(root, 'src/chained.ts'),
        [
          'export function probe(x: unknown, flag: boolean): boolean {',
          "  return flag && typeof x === 'object' && x !== null && 'a' in x && 'b' in x;",
          '}',
        ].join('\n'),
      );
      const findings = lintFilesWithTypedAst(root, ['src/chained.ts'], {
        antiSlop: 'all',
        checkUnboundedWaits: false,
      });
      const typeguardFindings = findings.filter((f) => f.rule === 'NO-HANDROLLED-TYPEGUARD');
      expect(typeguardFindings).toHaveLength(1);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it('enforces NO-TYPIA-ON-OPEN-BAG, NO-TIMER-TEST-WAITS, and NO-FLOATING-PROMISE hermetically even in antiSlop=off', () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-typed-ast-hermetic-'));
    try {
      mkdirSync(join(root, 'src'), { recursive: true });
      writeFileSync(
        join(root, 'tsconfig.json'),
        JSON.stringify({
          compilerOptions: { strict: true, noEmit: true, target: 'ES2022', skipLibCheck: true },
          include: ['src/**/*.ts'],
        }),
      );
      writeFileSync(
        join(root, 'src/hermetic.ts'),
        [
          'declare const typia: { createIs<T>(): (input: unknown) => input is T };',
          'export const isBag = typia.createIs<Record<string, unknown>>();',
          'async function asyncWork(): Promise<void> {}',
          'export function trigger(): void { asyncWork(); }',
        ].join('\n'),
      );
      writeFileSync(
        join(root, 'src/hermetic.test.ts'),
        'export function sleeper(): void { setTimeout(() => {}, 10); }\n',
      );
      const findings = lintFilesWithTypedAst(root, ['src/hermetic.ts', 'src/hermetic.test.ts'], {
        antiSlop: 'off',
        checkUnboundedWaits: false,
      });
      const rules = new Set(findings.map((f) => f.rule));
      expect(rules.has('NO-TYPIA-ON-OPEN-BAG')).toBe(true);
      expect(rules.has('NO-FLOATING-PROMISE')).toBe(true);
      expect(rules.has('NO-TIMER-TEST-WAITS')).toBe(true);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it('falls back to HEAD~1 on main and uses merge-base on feature branches for antiSlop=changed', () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-typed-ast-gitbase-'));
    try {
      gitSync(root, ['init', '-b', 'main']);
      gitSync(root, ['config', 'user.name', 'Test User']);
      gitSync(root, ['config', 'user.email', 'test@example.com']);
      mkdirSync(join(root, 'src'), { recursive: true });
      writeFileSync(
        join(root, 'tsconfig.json'),
        JSON.stringify({
          compilerOptions: { strict: true, noEmit: true, target: 'ES2022', skipLibCheck: true },
          include: ['src/**/*.ts'],
        }),
      );
      writeFileSync(join(root, 'src/base.ts'), 'export const initial = 1;\n');
      gitSync(root, ['add', '.']);
      gitSync(root, ['commit', '-m', 'initial']);
      const firstSha = gitSync(root, ['rev-parse', 'HEAD']);

      // Second commit on main introduces an open bag + unbranded boundary:
      // resolveChangedBaseRef on main must fall back to HEAD~1 (firstSha), never HEAD.
      writeFileSync(
        join(root, 'src/main-tip.ts'),
        [
          'export type LeakedBag = Record<string, unknown>;',
          'export function serve(port: number): number { return port; }',
        ].join('\n'),
      );
      gitSync(root, ['add', '.']);
      gitSync(root, ['commit', '-m', 'add main-tip']);
      const mainTipSha = gitSync(root, ['rev-parse', 'HEAD']);

      expect(resolveChangedBaseRef(root)).toBe(firstSha);
      const onMainFindings = lintFilesWithTypedAst(root, ['src/main-tip.ts'], {
        antiSlop: 'changed',
        checkUnboundedWaits: false,
      });
      const onMainRules = new Set(onMainFindings.map((f) => f.rule));
      expect(onMainRules.has('NO-ANY-OR-UNKNOWN-BAG')).toBe(true);
      expect(onMainRules.has('HTS-UNBRANDED-BOUNDARY')).toBe(true);

      // On a feature branch ahead of main, resolveChangedBaseRef returns merge-base (mainTipSha).
      gitSync(root, ['checkout', '-b', 'feature']);
      writeFileSync(join(root, 'src/feature.ts'), 'export type BranchBag = Record<string, unknown>;\n');
      gitSync(root, ['add', '.']);
      gitSync(root, ['commit', '-m', 'feature commit']);

      expect(resolveChangedBaseRef(root)).toBe(mainTipSha);
      const onBranchFindings = lintFilesWithTypedAst(root, ['src/feature.ts'], {
        antiSlop: 'changed',
        checkUnboundedWaits: false,
      });
      expect(onBranchFindings.some((f) => f.rule === 'NO-ANY-OR-UNKNOWN-BAG')).toBe(true);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it('catches inferred NO-TYPIA-ON-OPEN-BAG, hollow brands & *File roles, unread Promise bindings, and join-tainted loop scans', () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-typed-ast-evasion-parity-'));
    try {
      mkdirSync(join(root, 'src'), { recursive: true });
      writeFileSync(
        join(root, 'tsconfig.json'),
        JSON.stringify({
          compilerOptions: { strict: true, noEmit: true, target: 'ES2022', skipLibCheck: true },
          include: ['src/**/*.ts'],
        }),
      );
      writeFileSync(
        join(root, 'src/evasions.ts'),
        [
          'export interface ClosedPayload { readonly id: string; readonly count: number; }',
          'declare const typia: {',
          '  is<T>(input: unknown): input is T;',
          '  json: { createIsParse<T>(): (raw: string) => T | null };',
          '};',
          'declare function jsonStsTypiaIsParse<T>(raw: string, fn: (u: unknown) => u is T): T | null;',
          'declare const isOpenGuard: (u: unknown) => u is Record<string, unknown>;',
          'declare const isClosedGuard: (u: unknown) => u is ClosedPayload;',
          'export function parseOpen(raw: string, bag: { readonly extra: Record<string, unknown> }) {',
          '  const bad1 = jsonStsTypiaIsParse(raw, isOpenGuard);',
          '  const bad2 = typia.is(bag);',
          '  const ok1 = jsonStsTypiaIsParse(raw, isClosedGuard);',
          '  return { bad1, bad2, ok1 };',
          '}',
          'type HollowEmpty = string & {};',
          'type HollowStr = string & { readonly __brand: string };',
          'type HollowNum = number & { readonly __brand: number };',
          'declare const tagSym: unique symbol;',
          "type RealPath = string & { readonly __brand: 'PosixAbsPath' };",
          "type RealRel = string & { readonly [tagSym]: 'RelPath' };",
          'export function stageFiles(',
          '  sourceFile: HollowEmpty,',
          '  targetFile: HollowStr,',
          '  port: HollowNum,',
          '  walFile: string,',
          '  tmpFile: string,',
          '  absFile: RealPath,',
          '  relFile: RealRel,',
          '): void {',
          '  void [sourceFile, targetFile, port, walFile, tmpFile, absFile, relFile];',
          '}',
          'async function bgFlush(): Promise<void> {}',
          'export async function runBg(): Promise<void> {',
          '  const dropped = bgFlush();',
          '  const used = bgFlush();',
          '  await used;',
          '  const shorthand = bgFlush();',
          '  void { shorthand };',
          '}',
          'const SMALL_ALLOW = ["a", "b"] as const;',
          'export function scanInLoop(entries: readonly string[], rows: readonly ClosedPayload[], bytes: Uint8Array, probes: readonly string[], header: string): number {',
          "  const flat = entries.join(',');",
          '  let total = 0;',
          '  for (const probe of probes) {',
          '    if (entries.includes(probe)) total++;',
          '    if (rows.find((r) => r.id === probe) !== undefined) total++;',
          '    if (bytes.includes(10)) total++;',
          '    if (flat.includes(probe)) total++;',
          "    if (entries.join('|').indexOf(probe) >= 0) total++;",
          '    if (SMALL_ALLOW.includes("a")) total++;',
          '    if (header.includes(probe)) total++;',
          "    const posix = header.split('\\\\').join('/');",
          "    if (posix.indexOf('.') >= 0) total++;",
          '  }',
          '  return total;',
          '}',
        ].join('\n'),
      );

      const findings = lintFilesWithTypedAst(root, ['src/evasions.ts'], {
        antiSlop: 'all',
        checkUnboundedWaits: false,
        checkUnbrandedBoundaries: true,
      });

      const typiaHits = findings.filter((f) => f.rule === 'NO-TYPIA-ON-OPEN-BAG');
      expect(typiaHits).toHaveLength(2);
      expect(typiaHits[0]?.message).toContain('typia.json.createIsParse<ClosedType>()');

      const boundaryHits = findings.filter((f) => f.rule === 'HTS-UNBRANDED-BOUNDARY');
      expect(boundaryHits).toHaveLength(5);

      const floatingHits = findings.filter((f) => f.rule === 'NO-FLOATING-PROMISE');
      expect(floatingHits).toHaveLength(1);
      expect(floatingHits[0]?.message.includes('void')).toBe(false);

      const quadHits = findings.filter((f) => f.rule === 'QUAD-LINEAR-IN-LOOP');
      expect(quadHits).toHaveLength(5);

      for (const f of quadHits) {
        expect(f.message.includes('Set/Map')).toBe(false);
        expect(f.message).toContain('O(1) lookup structure');
      }

      for (const f of findings) {
        expect(f.message.includes('invariant[')).toBe(false);
        expect(f.message.includes('jsonStsCreateIsParse')).toBe(false);
      }
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
