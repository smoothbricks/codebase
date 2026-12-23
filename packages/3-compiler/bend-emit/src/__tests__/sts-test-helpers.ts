import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as ts from 'typescript';

export function withTempDir<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-arena-'));
  const scTypesDir = join(dir, 'node_modules', '@scriptc', 'types');
  mkdirSync(scTypesDir, { recursive: true });
  writeFileSync(
    join(scTypesDir, 'package.json'),
    JSON.stringify({ name: '@scriptc/types', version: '0.0.0', types: 'index.d.ts' }),
    'utf8',
  );
  writeFileSync(
    join(scTypesDir, 'index.d.ts'),
    'export type Int32 = number;\nexport type NoThrow<T> = T;\nexport type Immutable<T> = T;\nexport type Acyclic<T extends object = object> = T;\n',
    'utf8',
  );
  return fn(dir).finally(() => rmSync(dir, { recursive: true, force: true }));
}

export function findTool(name: string): string | null {
  const res = spawnSync('sh', ['-c', `command -v ${name}`], { encoding: 'utf8' });
  const p = (res.stdout ?? '').trim();
  return res.status === 0 && p.length > 0 ? p : null;
}

export function hasStringProp(obj: object, key: string): string {
  const val: unknown = Reflect.get(obj, key);
  if (typeof val !== 'string') throw new Error(`expected string property ${key}`);
  return val;
}

export function hasStringArrayProp(obj: object, key: string): string[] {
  const val: unknown = Reflect.get(obj, key);
  if (!Array.isArray(val)) {
    throw new Error(`expected string[] property ${key}`);
  }
  const result: string[] = [];
  for (const item of val) {
    if (typeof item !== 'string') {
      throw new Error(`expected string[] property ${key}`);
    }
    result.push(item);
  }
  return result;
}

export function getExportFn(mod: unknown, name: string): (...args: unknown[]) => unknown {
  if (typeof mod !== 'object' || mod === null) throw new Error('expected module object');
  const fn: unknown = Reflect.get(mod, name);
  if (typeof fn !== 'function') throw new Error(`missing exported function ${name}`);
  return (...args: unknown[]): unknown => Reflect.apply(fn, undefined, args);
}

export interface ParsedManifestSummary {
  readonly modelName: string;
  readonly claimMode: string;
  readonly closureDigest: string;
  readonly target: {
    readonly kind: string;
    readonly arena?: boolean;
    readonly thinLto?: boolean;
  };
  readonly roots: readonly { readonly name: string; readonly coveredByLaws: readonly string[] }[];
  readonly laws: readonly { readonly name: string; readonly proven: boolean }[];
  readonly negativeChecks: readonly {
    readonly kind: string;
    readonly name: string;
    readonly rejectedDef: string;
    readonly digest: string;
    readonly passed: boolean;
  }[];
}

export function asObject(v: unknown, label: string): object {
  if (typeof v !== 'object' || v === null) throw new Error(`expected object for ${label}`);
  return v;
}

export function parseManifestJson(raw: string): ParsedManifestSummary {
  const parsed = asObject(JSON.parse(raw), 'manifest');
  const targetObj = asObject(Reflect.get(parsed, 'target'), 'manifest.target');
  const rawRoots: unknown = Reflect.get(parsed, 'roots');
  const rawLaws: unknown = Reflect.get(parsed, 'laws');
  const rawNeg: unknown = Reflect.get(parsed, 'negativeChecks');
  if (!Array.isArray(rawRoots) || !Array.isArray(rawLaws) || !Array.isArray(rawNeg)) {
    throw new Error('manifest JSON missing required arrays');
  }
  const arenaVal: unknown = Reflect.get(targetObj, 'arena');
  const thinLtoVal: unknown = Reflect.get(targetObj, 'thinLto');
  return {
    modelName: hasStringProp(parsed, 'modelName'),
    claimMode: hasStringProp(parsed, 'claimMode'),
    closureDigest: hasStringProp(parsed, 'closureDigest'),
    target: {
      kind: hasStringProp(targetObj, 'kind'),
      ...(typeof arenaVal === 'boolean' ? { arena: arenaVal } : {}),
      ...(typeof thinLtoVal === 'boolean' ? { thinLto: thinLtoVal } : {}),
    },
    roots: rawRoots.map((r) => {
      const ro = asObject(r, 'root');
      return { name: hasStringProp(ro, 'name'), coveredByLaws: hasStringArrayProp(ro, 'coveredByLaws') };
    }),
    laws: rawLaws.map((l) => {
      const lo = asObject(l, 'law');
      const proven: unknown = Reflect.get(lo, 'proven');
      if (typeof proven !== 'boolean') throw new Error('expected boolean law.proven');
      return { name: hasStringProp(lo, 'name'), proven };
    }),
    negativeChecks: rawNeg.map((c) => {
      const co = asObject(c, 'negativeCheck');
      const passed: unknown = Reflect.get(co, 'passed');
      if (typeof passed !== 'boolean') throw new Error('expected boolean negativeCheck.passed');
      return {
        kind: hasStringProp(co, 'kind'),
        name: hasStringProp(co, 'name'),
        rejectedDef: hasStringProp(co, 'rejectedDef'),
        digest: hasStringProp(co, 'digest'),
        passed,
      };
    }),
  };
}

export function strictTypeErrors(file: string): string[] {
  const program = ts.createProgram([file], {
    strict: true,
    noUnusedLocals: true,
    noEmit: true,
    target: ts.ScriptTarget.ES2022,
    module: ts.ModuleKind.ESNext,
    moduleResolution: ts.ModuleResolutionKind.Bundler,
    lib: ['lib.es2022.d.ts'],
    types: [],
  });
  return ts
    .getPreEmitDiagnostics(program)
    .map((d) => `${d.start ?? 0}: ${ts.flattenDiagnosticMessageText(d.messageText, '\n')}`);
}
