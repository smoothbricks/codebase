import { describe, expect, it } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { formatTypedLintFindings, lintFilesWithTypedAst } from './typed-ast-linter.js';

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
        checkUnbrandedBoundaries: true,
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
        checkUnbrandedBoundaries: true,
      });
      expect(clean).toEqual([]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
