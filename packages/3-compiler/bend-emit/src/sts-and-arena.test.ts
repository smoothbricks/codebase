import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import ts from 'typescript';
import { run } from './cli.js';
import { checkBendFile, compileCToBitcode, verifyNegativeCounterexample } from './emit.js';

function withTempDir<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-arena-'));
  const scTypesDir = join(dir, 'node_modules', '@scriptc', 'types');
  mkdirSync(scTypesDir, { recursive: true });
  writeFileSync(
    join(scTypesDir, 'package.json'),
    JSON.stringify({ name: '@scriptc/types', version: '0.0.0', types: 'index.d.ts' }),
    'utf8',
  );
  writeFileSync(join(scTypesDir, 'index.d.ts'), 'export type Int32 = number;\nexport type NoThrow<T> = T;\n', 'utf8');
  return fn(dir).finally(() => rmSync(dir, { recursive: true, force: true }));
}

function findTool(name: string): string | null {
  const res = spawnSync('sh', ['-c', `command -v ${name}`], { encoding: 'utf8' });
  const p = (res.stdout ?? '').trim();
  return res.status === 0 && p.length > 0 ? p : null;
}

function hasStringProp(obj: object, key: string): string {
  const val: unknown = Reflect.get(obj, key);
  if (typeof val !== 'string') throw new Error(`expected string property ${key}`);
  return val;
}

function hasStringArrayProp(obj: object, key: string): string[] {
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

function getExportFn(mod: unknown, name: string): (...args: unknown[]) => unknown {
  if (typeof mod !== 'object' || mod === null) throw new Error('expected module object');
  const fn: unknown = Reflect.get(mod, name);
  if (typeof fn !== 'function') throw new Error(`missing exported function ${name}`);
  return (...args: unknown[]): unknown => Reflect.apply(fn, undefined, args);
}

interface ParsedManifestSummary {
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

function asObject(v: unknown, label: string): object {
  if (typeof v !== 'object' || v === null) throw new Error(`expected object for ${label}`);
  return v;
}

function parseManifestJson(raw: string): ParsedManifestSummary {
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

function strictTypeErrors(file: string): string[] {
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

const INTERVAL_BOOK = `import Base

type Range is Data:
  Top{}
  Iv{lo: U32, hi: U32}

def is_pow2_mask(+m: U32) -> Bool:
  Bool.and(U32.is_ne(m, 0), U32.is_zero(U32.and(U32.add(m, 1), m)))

def can_elide_mask(r: Range, +mask: U32) -> Bool:
  match r:
    case Top{}:
      False{}
    case Iv{lo, hi}:
      Bool.and(U32.is_le(hi, mask), is_pow2_mask(mask))

def bit_width_pick(is_z: Bool, v: U32) -> Nat:
  match is_z:
    case True{}:
      0n
    case False{}:
      Nat.add(1n, U32.log2(v))

def bit_width_u32(+v: U32) -> Nat:
  bit_width_pick(U32.is_zero(v), v)

def clamp_even(+x: U32, lo: U32, hi: U32) -> Bool:
  U32.is_even(U32.clamp(x, lo, hi))

def unused_helper(n: Nat) -> Nat:
  Nat.add(n, 42n)

law top_never_elides:
  for +mask: U32
  {can_elide_mask(Top{}, mask) == False{} : Bool}

def top_never_elides(mask):
  {==}

law zero_width_is_zero:
  {bit_width_u32(0) == 0n : Nat}

def zero_width_is_zero():
  {==}

law clamp_even_at_zero:
  {clamp_even(0, 0, 10) == True{} : Bool}

def clamp_even_at_zero():
  {==}
`;

test('sts-module + --proven-kernel emits zero-bloat static STS with closure provenance and compiles with scriptc --tier static-only', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'interval.bend');
    const stsPath = join(dir, 'interval.sts.ts');
    const manifestPath = join(dir, 'interval.manifest.json');
    writeFileSync(bendPath, INTERVAL_BOOK, 'utf8');

    await run([
      bendPath,
      '--fns',
      'can_elide_mask,bit_width_u32,clamp_even',
      '--laws',
      'top_never_elides,zero_width_is_zero,clamp_even_at_zero',
      '--proven-kernel',
      '--sts-module',
      stsPath,
      '--manifest',
      manifestPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    // Zero test harness bloat and zero slop types: no Rng, no gen_*, no show_*, no BigInt, no any/Record<string, unknown>.
    expect(src).not.toContain('class Rng');
    expect(src).not.toContain('gen_');
    expect(src).not.toContain('show_');
    expect(src).not.toContain('BigInt');
    expect(src).not.toContain('export type List');
    expect(src).not.toContain('unused_helper');
    expect(src).not.toContain('as const');
    expect(src).not.toContain('Record<string, unknown>');
    expect(src).not.toMatch(/:\s*any\b/);
    expect(src).not.toContain('as any');
    // Only selected root functions are exported; internal helpers stay private.
    expect(src).toContain('export function can_elide_mask(');
    expect(src).toContain('export function bit_width_u32(');
    expect(src).toContain('export function clamp_even(');
    expect(src).toContain('function is_pow2_mask(');
    expect(src).not.toContain('export function is_pow2_mask(');
    // Provenance header & constants exported directly in the STS module.
    expect(src).toContain('// Closure digest (blake3):');
    expect(src).toContain('// Negative counterexample checks:');
    expect(src).toContain('export const BEND_CLOSURE_DIGEST: string =');
    expect(src).toContain('export const BEND_PROVEN_LAWS: readonly string[] =');
    expect(src).toContain('export const BEND_NEGATIVE_CHECKS: readonly string[] =');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    const manifest = parseManifestJson(readFileSync(manifestPath, 'utf8'));
    expect(manifest.claimMode).toBe('proven-kernel');
    expect(manifest.target.kind).toBe('sts-module');
    expect(manifest.laws).toHaveLength(3);
    expect(manifest.laws.every((l) => l.proven === true)).toBe(true);
    expect(manifest.negativeChecks).toHaveLength(3);
    expect(manifest.negativeChecks.every((c) => c.kind === 'falsified-law' && c.passed === true)).toBe(true);
    expect(manifest.roots.map((r) => r.name).sort()).toEqual(['bit_width_u32', 'can_elide_mask', 'clamp_even']);
    expect(manifest.roots.every((r) => r.coveredByLaws.length > 0)).toBe(true);

    // Execute directly in Bun and verify U32.log2 / is_zero / is_even / clamp semantics.
    const mod: unknown = await import(stsPath);
    expect(typeof mod).toBe('object');
    expect(mod).not.toBeNull();
    if (typeof mod !== 'object' || mod === null) return;
    expect(hasStringProp(mod, 'BEND_CLOSURE_DIGEST')).toBe(manifest.closureDigest);
    expect(hasStringArrayProp(mod, 'BEND_PROVEN_LAWS')).toEqual([
      'top_never_elides',
      'zero_width_is_zero',
      'clamp_even_at_zero',
    ]);
    expect(hasStringArrayProp(mod, 'BEND_NEGATIVE_CHECKS')).toEqual([
      'falsified-law:top_never_elides',
      'falsified-law:zero_width_is_zero',
      'falsified-law:clamp_even_at_zero',
    ]);
    const canElideMask = getExportFn(mod, 'can_elide_mask');
    const bitWidthU32 = getExportFn(mod, 'bit_width_u32');
    const clampEven = getExportFn(mod, 'clamp_even');
    expect(canElideMask({ $: 'Top' }, 1)).toBe(false);
    expect(canElideMask({ $: 'Iv', lo: 0, hi: 1 }, 1)).toBe(true);
    expect(canElideMask({ $: 'Iv', lo: 0, hi: 2 }, 1)).toBe(false);
    expect(canElideMask({ $: 'Iv', lo: 0, hi: 7 }, 6)).toBe(false);
    expect(bitWidthU32(0)).toBe(0);
    expect(bitWidthU32(1)).toBe(1);
    expect(bitWidthU32(255)).toBe(8);
    expect(bitWidthU32(0x80000000)).toBe(32);
    expect(clampEven(0, 4, 10)).toBe(true);
    expect(clampEven(7, 4, 10)).toBe(false);
    expect(clampEven(99, 4, 10)).toBe(true);

    // Content-addressed skip-unchanged: backdate mtime deterministically (no sleep) and verify re-emit preserves it.
    const backdated = new Date(1_700_000_000_000);
    utimesSync(stsPath, backdated, backdated);
    const mtimeBefore = statSync(stsPath).mtimeMs;
    await run([
      bendPath,
      '--fns',
      'can_elide_mask,bit_width_u32,clamp_even',
      '--laws',
      'top_never_elides,zero_width_is_zero,clamp_even_at_zero',
      '--proven-kernel',
      '--sts-module',
      stsPath,
    ]);
    expect(statSync(stsPath).mtimeMs).toBe(mtimeBefore);

    // Verify zero-warning static-only compilation with scriptc when available on PATH.
    // Emit LLVM IR directly from scriptc (--emit=llvm works inside read-only /tmp sandboxes where
    // the out-of-process codegen helper's /tmp capture is unavailable) and compile to .o with clang.
    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'interval.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
      expect(existsSync(llPath)).toBe(true);
      const llSrc = readFileSync(llPath, 'utf8');
      expect(llSrc).toContain('can_elide_mask');
      expect(llSrc).toContain('bit_width_u32');
      expect(llSrc).toContain('clamp_even');
      const clang = findTool('clang');
      if (clang !== null) {
        const objPath = join(dir, 'interval.o');
        const cc = spawnSync(
          clang,
          ['-Wno-unused-command-line-argument', '-Wno-override-module', '-O2', '-c', llPath, '-o', objPath],
          {
            encoding: 'utf8',
          },
        );
        expect(cc.status).toBe(0);
        expect(existsSync(objPath)).toBe(true);
      }
    }
  });
});

test('--proven-kernel refuses uncovered roots and unproven laws', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'uncovered.bend');
    writeFileSync(bendPath, INTERVAL_BOOK, 'utf8');
    await expect(
      run([
        bendPath,
        '--fns',
        'can_elide_mask,unused_helper',
        '--laws',
        'top_never_elides',
        '--proven-kernel',
        '--sts-module',
        join(dir, 'out.ts'),
      ]),
    ).rejects.toThrow(
      /--proven-kernel refuses selected root function\(s\) not covered by any proven law: unused_helper/,
    );

    await expect(
      run([bendPath, '--fns', 'can_elide_mask', '--proven-kernel', '--sts-module', join(dir, 'out2.ts')]),
    ).rejects.toThrow(/--proven-kernel requires at least one proven law/);
  });
});

test('--c-arena emits freestanding lock-free C11 + ThinLTO .bc for List<T> and recursive ADTs', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'env_tree.bend');
    writeFileSync(
      bendPath,
      `import Base

type Binding is Data:
  Bind{key: U32, hi: U32}

type Tree is Data:
  Leaf{v: U32}
  Branch{l: Tree, r: Tree}

def lookup_pick(eq: Bool, hi: U32, fallback: U32) -> U32:
  match eq:
    case True{}:
      hi
    case False{}:
      fallback

def lookup_hi(env: List<Binding>, +key: U32) -> U32:
  match env:
    case Nil{}:
      4294967295
    case Con{b, rest}:
      match b:
        case Bind{k, hi}:
          lookup_pick(U32.is_eq(k, key), hi, lookup_hi(rest, key))

def kill_pick(eq: Bool, k: U32, hi: U32, tail: List<Binding>) -> List<Binding>:
  match eq:
    case True{}:
      tail
    case False{}:
      Con{Bind{k, hi}, tail}

def kill_key(env: List<Binding>, +key: U32) -> List<Binding>:
  match env:
    case Nil{}:
      Nil{}
    case Con{b, rest}:
      match b:
        case Bind{+k, hi}:
          kill_pick(U32.is_eq(k, key), k, hi, kill_key(rest, key))

def tree_sum(t: Tree) -> U32:
  match t:
    case Leaf{v}:
      v
    case Branch{l, r}:
      U32.add(tree_sum(l), tree_sum(r))

def build_sample(x: U32, y: U32) -> Tree:
  Branch{Leaf{x}, Branch{Leaf{y}, Leaf{7}}}

law kill_empty_is_empty:
  for +k: U32
  {lookup_hi(kill_key(Nil{}, k), k) == 4294967295 : U32}

def kill_empty_is_empty(k):
  {==}

law sample_sum_zero:
  {tree_sum(build_sample(10, 20)) == 37 : U32}

def sample_sum_zero():
  {==}
`,
      'utf8',
    );

    const book = await checkBendFile(bendPath);
    // Without --c-arena, List/recursive ADTs are still explicitly refused.
    expect(() =>
      book.emit({
        target: { kind: 'c-module', modelName: 'env_tree.bend', flags: [], prefix: 'et' },
        functions: ['lookup_hi', 'kill_key', 'tree_sum', 'build_sample'],
      }),
    ).toThrow(/bend-emit refuses: C11 target does not support/);

    const cPath = join(dir, 'env_tree.c');
    const hPath = join(dir, 'env_tree.h');
    const bcPath = join(dir, 'env_tree.bc');
    const manifestPath = join(dir, 'env_tree.manifest.json');
    await run([
      bendPath,
      '--fns',
      'lookup_hi,kill_key,tree_sum,build_sample',
      '--laws',
      'kill_empty_is_empty,sample_sum_zero',
      '--proven-kernel',
      '--c-prefix',
      'et',
      '--c-arena',
      '--c-module',
      cPath,
      '--c-header',
      hPath,
      '--bc',
      bcPath,
      '--thin-lto',
      '--manifest',
      manifestPath,
    ]);

    const cSrc = readFileSync(cPath, 'utf8');
    const hSrc = readFileSync(hPath, 'utf8');
    expect(cSrc).toContain('et_Arena');
    expect(cSrc).toContain('et_arena_init');
    expect(cSrc).not.toContain('malloc');
    expect(cSrc).not.toContain('free(');
    expect(hSrc).toContain('et_lookup_hi(et_Arena *bend_arena');
    expect(hSrc).toContain('et_kill_key(et_Arena *bend_arena');
    expect(hSrc).toContain('et_tree_sum(et_Arena *bend_arena');
    expect(existsSync(bcPath)).toBe(true);

    const manifest = parseManifestJson(readFileSync(manifestPath, 'utf8'));
    expect(manifest.claimMode).toBe('proven-kernel');
    expect(manifest.target.arena).toBe(true);
    expect(manifest.target.thinLto).toBe(true);

    // Compile and run a freestanding C11 test driver with strict warnings (-Wall -Wextra -Werror).
    const clang = findTool('clang');
    if (clang !== null) {
      const driverC = join(dir, 'driver.c');
      const exePath = join(dir, 'driver');
      writeFileSync(
        driverC,
        `#include <assert.h>
#include <stdint.h>
#include "env_tree.h"

int main(void) {
  uint8_t slab[4096];
  et_Arena a = et_arena_init(slab, sizeof(slab));
  et_ListBinding *env = NULL;
  env = et_cons_ListBinding(&a, ((et_Binding){ .key = 1u, .hi = 15u }), env);
  env = et_cons_ListBinding(&a, ((et_Binding){ .key = 2u, .hi = 31u }), env);
  assert(!a.oom);
  assert(et_lookup_hi(&a, env, 1u) == 15u);
  assert(et_lookup_hi(&a, env, 2u) == 31u);
  et_ListBinding *after_kill = et_kill_key(&a, env, 1u);
  assert(!a.oom);
  assert(et_lookup_hi(&a, after_kill, 1u) == 4294967295u);
  assert(et_lookup_hi(&a, after_kill, 2u) == 31u);

  et_Tree *t = et_build_sample(&a, 100u, 200u);
  assert(!a.oom);
  assert(et_tree_sum(&a, t) == 307u);

  // Tiny arena triggers graceful OOM flag instead of UB or abort.
  uint8_t tiny[8];
  et_Arena small = et_arena_init(tiny, sizeof(tiny));
  et_Tree *t2 = et_build_sample(&small, 1u, 2u);
  assert(small.oom);
  assert(et_tree_sum(&small, t2) == 0u);
  return 0;
}
`,
        'utf8',
      );
      const cc = spawnSync(clang, ['-std=c11', '-O2', '-Wall', '-Wextra', '-Werror', driverC, cPath, '-o', exePath], {
        encoding: 'utf8',
      });
      expect(cc.stderr).toBe('');
      expect(cc.status).toBe(0);
      const runRes = spawnSync(exePath, [], { encoding: 'utf8' });
      expect(runRes.status).toBe(0);
    }
  });
});

test('sts-module 48-bit Nat bitwise helpers match BigInt reference with zero BigInt usage', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'natbits.bend');
    const stsPath = join(dir, 'natbits.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

def odd(n: Nat) -> Bool:
  match n:
    case 0n:
      False{}
    case 1n+p:
      Bool.not(odd(p))

def half(n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+0n:
      0n
    case 1n+1n+p:
      1n+half(p)

def bit_of(b: Bool) -> Nat:
  match b:
    case False{}:
      0n
    case True{}:
      1n

def bit_and_go(+k: Nat, +a: Nat, +b: Nat) -> Nat:
  match k:
    case 0n:
      0n
    case 1n+kp:
      Nat.add(bit_of(Bool.and(odd(a), odd(b))), Nat.mul(2n, bit_and_go(kp, half(a), half(b))))

def bit_and(+a: Nat, +b: Nat) -> Nat:
  bit_and_go(a, a, b)

def bit_or_go(+k: Nat, +a: Nat, +b: Nat) -> Nat:
  match k:
    case 0n:
      0n
    case 1n+kp:
      Nat.add(bit_of(Bool.or(odd(a), odd(b))), Nat.mul(2n, bit_or_go(kp, half(a), half(b))))

def bit_or(+a: Nat, +b: Nat) -> Nat:
  bit_or_go(Nat.add(a, b), a, b)

def bit_xor_go(+k: Nat, +a: Nat, +b: Nat) -> Nat:
  match k:
    case 0n:
      0n
    case 1n+kp:
      Nat.add(bit_of(Bool.xor(odd(a), odd(b))), Nat.mul(2n, bit_xor_go(kp, half(a), half(b))))

def bit_xor(+a: Nat, +b: Nat) -> Nat:
  bit_xor_go(Nat.add(a, b), a, b)

def mix(+a: Nat, +b: Nat) -> Nat:
  bit_xor(bit_or(a, b), bit_and(a, b))
`,
      'utf8',
    );
    await run([bendPath, '--fns', 'mix', '--code-only', '--sts-module', stsPath]);
    const src = readFileSync(stsPath, 'utf8');
    expect(src).not.toContain('BigInt');
    const mod: unknown = await import(stsPath);
    const mix = getExportFn(mod, 'mix');
    const pairs: readonly [bigint, bigint][] = [
      [0n, 0n],
      [0x123456789abcn, 0x0fedcba98765n],
      [(1n << 47n) + 12345n, (1n << 46n) + 67890n],
      [(1n << 48n) - 1n, 0xaaaaaaaaaaaan],
    ];
    for (const [a, b] of pairs) {
      expect(mix(Number(a), Number(b))).toBe(Number((a | b) ^ (a & b)));
    }
  });
});

test('compileCToBitcode with U32.log2 succeeds', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'log2.bend');
    writeFileSync(bendPath, INTERVAL_BOOK, 'utf8');
    const book = await checkBendFile(bendPath);
    const em = book.emit({
      target: { kind: 'c-module', modelName: 'log2.bend', flags: [], prefix: 'lg' },
      functions: ['bit_width_u32'],
      laws: ['zero_width_is_zero'],
      claimMode: 'proven-kernel',
    });
    expect(em.kind).toBe('c-module');
    if (em.kind !== 'c-module') return;
    expect(em.source).toContain('bend_u32_log2');
    const bcPath = join(dir, 'log2.bc');
    compileCToBitcode({ source: em.source, outPath: bcPath, thinLto: true });
    expect(existsSync(bcPath)).toBe(true);
  });
});

test('--proven-kernel + --ts-module emits clean pure-TS production kernel with provenance header and zero slop', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'interval.bend');
    const tsPath = join(dir, 'interval.kernel.ts');
    const manifestPath = join(dir, 'interval.manifest.json');
    writeFileSync(bendPath, INTERVAL_BOOK, 'utf8');

    await run([
      bendPath,
      '--fns',
      'can_elide_mask,bit_width_u32',
      '--laws',
      'top_never_elides,zero_width_is_zero',
      '--proven-kernel',
      '--ts-module',
      tsPath,
      '--manifest',
      manifestPath,
    ]);

    const src = readFileSync(tsPath, 'utf8');
    expect(src).toContain('// GENERATED by bend-emit (ts-module)');
    expect(src).toContain('export const BEND_MODEL_NAME: string =');
    expect(src).toContain('export const BEND_CLOSURE_DIGEST: string =');
    expect(src).toContain('export const BEND_PROVEN_LAWS: readonly string[] =');
    expect(src).toContain('export const BEND_NEGATIVE_CHECKS: readonly string[] =');
    expect(src).toContain('export function can_elide_mask(');
    expect(src).toContain('export function bit_width_u32(');
    expect(src).not.toContain('export function is_pow2_mask(');
    expect(src).not.toContain('class Rng');
    expect(src).not.toContain('gen_');
    expect(src).not.toContain('show_');
    expect(src).not.toContain('BigInt');
    expect(src).not.toContain('as const');
    expect(src).not.toContain('Record<string, unknown>');
    expect(src).not.toMatch(/:\s*any\b/);
    expect(strictTypeErrors(tsPath)).toEqual([]);

    const manifest = parseManifestJson(readFileSync(manifestPath, 'utf8'));
    expect(manifest.claimMode).toBe('proven-kernel');
    expect(manifest.target.kind).toBe('ts-module');
    expect(manifest.negativeChecks.map((c) => `${c.kind}:${c.rejectedDef}`)).toEqual([
      'falsified-law:top_never_elides',
      'falsified-law:zero_width_is_zero',
    ]);
  });
});

test('--proven-kernel mandatory negative counterexample verification rejects vacuous Empty-absurd laws', async () => {
  await withTempDir(async (dir) => {
    const vacPath = join(dir, 'vacuous_proven.bend');
    writeFileSync(
      vacPath,
      `import Base

def id_nat(+n: Nat) -> Nat:
  n

law vacuous_empty_law:
  for h: Empty
  {id_nat(0n) == 0n : Nat}

def vacuous_empty_law(h):
  match h:
`,
      'utf8',
    );
    await expect(
      run([
        vacPath,
        '--fns',
        'id_nat',
        '--laws',
        'vacuous_empty_law',
        '--proven-kernel',
        '--sts-module',
        join(dir, 'vac.sts.ts'),
      ]),
    ).rejects.toThrow(/negative counterexample check failed for law vacuous_empty_law/);
  });
});

test('negative counterexample theorem verification (--counterexample & verifyNegativeCounterexample) accepts genuine falsification and fails closed on every invalid class', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'interval.bend');
    writeFileSync(modelPath, INTERVAL_BOOK, 'utf8');

    // 1. Valid negative counterexample: well-typed falsified property cleanly rejected by Bend2 def_check.
    const validCePath = join(dir, 'interval_counterexample.bend');
    writeFileSync(
      validCePath,
      `import Base
import ./interval.bend as M

law false_top_elides:
  {M.can_elide_mask(M.Top{}, 1) == True{} : Bool}

def false_top_elides():
  {==}
`,
      'utf8',
    );
    const ceRes = await verifyNegativeCounterexample(validCePath);
    expect(ceRes.rejectedDef).toBe('false_top_elides');
    expect(ceRes.digest).toMatch(/^[0-9a-f]{64}$/);
    expect(ceRes.diagnostic).toContain('Error:');

    // Wired end-to-end through CLI --counterexample + --proven-kernel + --sts-module + --manifest.
    const stsPath = join(dir, 'interval.sts.ts');
    const manifestPath = join(dir, 'interval.manifest.json');
    await run([
      modelPath,
      '--fns',
      'can_elide_mask',
      '--laws',
      'top_never_elides',
      '--proven-kernel',
      '--counterexample',
      validCePath,
      '--sts-module',
      stsPath,
      '--manifest',
      manifestPath,
    ]);
    const src = readFileSync(stsPath, 'utf8');
    expect(src).toContain('counterexample-book:false_top_elides');
    expect(src).not.toContain(dir);
    const manifest = parseManifestJson(readFileSync(manifestPath, 'utf8'));
    expect(manifest.negativeChecks).toEqual([
      {
        kind: 'falsified-law',
        name: 'top_never_elides',
        rejectedDef: 'top_never_elides',
        digest: expect.stringMatching(/^[0-9a-f]{64}$/),
        passed: true,
      },
      {
        kind: 'counterexample-book',
        name: 'interval_counterexample.bend',
        rejectedDef: 'false_top_elides',
        digest: ceRes.digest,
        passed: true,
      },
    ]);

    // 2. True property in counterexample file MUST fail closed (unexpectedly passed Bend2).
    const trueCePath = join(dir, 'true_claim.bend');
    writeFileSync(
      trueCePath,
      `import Base
import ./interval.bend as M

law actually_true:
  {M.can_elide_mask(M.Top{}, 1) == False{} : Bool}

def actually_true():
  {==}
`,
      'utf8',
    );
    await expect(verifyNegativeCounterexample(trueCePath)).rejects.toThrow(/unexpectedly passed Bend2 verification/);
    await expect(
      run([
        modelPath,
        '--fns',
        'can_elide_mask',
        '--laws',
        'top_never_elides',
        '--proven-kernel',
        '--counterexample',
        trueCePath,
        '--sts-module',
        join(dir, 'should_not_exist.ts'),
      ]),
    ).rejects.toThrow(/unexpectedly passed Bend2 verification/);
    expect(existsSync(join(dir, 'should_not_exist.ts'))).toBe(false);

    // 3. ?TODO hole in counterexample file MUST fail closed.
    const holeCePath = join(dir, 'hole_claim.bend');
    writeFileSync(
      holeCePath,
      `import Base
import ./interval.bend as M

law hole_falsified:
  {M.can_elide_mask(M.Top{}, 1) == True{} : Bool}

def hole_falsified():
  ?TODO
`,
      'utf8',
    );
    await expect(verifyNegativeCounterexample(holeCePath)).rejects.toThrow(/unexpectedly passed Bend2 verification/);

    // 4. Unfilled law with no def proof attempt MUST fail closed.
    const unfilledCePath = join(dir, 'unfilled_claim.bend');
    writeFileSync(
      unfilledCePath,
      `import Base
import ./interval.bend as M

law unfilled_falsified:
  {M.can_elide_mask(M.Top{}, 1) == True{} : Bool}
`,
      'utf8',
    );
    await expect(verifyNegativeCounterexample(unfilledCePath)).rejects.toThrow(/declares no proof attempt/);

    // 5. Ill-typed theorem statement (typo / undefined symbol) MUST fail closed before proof check.
    const illTypedCePath = join(dir, 'ill_typed_claim.bend');
    writeFileSync(
      illTypedCePath,
      `import Base
import ./interval.bend as M

law typo_claim:
  {M.no_such_function(M.Top{}, 1) == True{} : Bool}

def typo_claim():
  {==}
`,
      'utf8',
    );
    await expect(verifyNegativeCounterexample(illTypedCePath)).rejects.toThrow(/ill-typed declaration typo_claim/);

    // 6. Syntax error or missing file MUST fail closed (never treated as a counterexample rejection).
    const syntaxCePath = join(dir, 'syntax_err.bend');
    writeFileSync(syntaxCePath, 'import Base\ndef broken(:\n', 'utf8');
    await expect(verifyNegativeCounterexample(syntaxCePath)).rejects.toThrow(/failed to parse\/load/);
    await expect(verifyNegativeCounterexample(join(dir, 'missing.bend'))).rejects.toThrow(/could not be read/);

    // 7. Broken non-proof helper def in counterexample file MUST fail closed.
    const badHelperCePath = join(dir, 'bad_helper.bend');
    writeFileSync(
      badHelperCePath,
      `import Base

def broken_helper(+n: Nat) -> Bool:
  n

law falsified_after_helper:
  {0n == 1n : Nat}

def falsified_after_helper():
  {==}
`,
      'utf8',
    );
    await expect(verifyNegativeCounterexample(badHelperCePath)).rejects.toThrow(
      /failed in non-proof helper broken_helper/,
    );
  });
});

test('CLI --bendrt-lib accepts --c-prefix without requiring an outdir or --c-header', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'interval.bend');
    writeFileSync(modelPath, INTERVAL_BOOK, 'utf8');
    const prevBendDir = process.env.BEND2_DIR;
    delete process.env.BEND2_DIR;
    try {
      await expect(
        run([modelPath, '--bendrt-lib', join(dir, 'rt.c'), '--c-prefix', 'iv', '--fns', 'bit_width_u32']),
      ).rejects.toThrow(/--bendrt-lib requires --bend-main/);
    } finally {
      if (prevBendDir !== undefined) process.env.BEND2_DIR = prevBendDir;
    }
  });
});

test('bend-emit lowers structural Peano add/min/max + tail-rec plus, emits --nat-repr u32 NoThrow UInt32, and unboxes nullary enums', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'fast_kernel.bend');
    const stsPath = join(dir, 'fast_kernel.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

type Phase is Data:
  Init{}
  Running{}
  Finished{}

def peano_add(+a: Nat, b: Nat) -> Nat:
  match a:
    case 0n:
      b
    case 1n+p:
      1n+peano_add(p, b)

def tail_plus(+a: Nat, +b: Nat) -> Nat:
  match a:
    case 0n:
      b
    case 1n+p:
      tail_plus(p, 1n+b)

def peano_min(+a: Nat, +b: Nat) -> Nat:
  match a b:
    case 0n _:
      0n
    case 1n+_ 0n:
      0n
    case 1n+p 1n+q:
      1n+peano_min(p, q)

def peano_max(+a: Nat, +b: Nat) -> Nat:
  match a b:
    case 0n b0:
      b0
    case 1n+p 0n:
      1n+p
    case 1n+p 1n+q:
      1n+peano_max(p, q)

def floor_cost(+n: Nat, +r: Nat) -> Nat:
  peano_add(7n, peano_min(tail_plus(11n, n), peano_max(n, r)))

def step_phase(+p: Phase) -> Phase:
  match p:
    case Init{}:
      Running{}
    case Running{}:
      Finished{}
    case Finished{}:
      Finished{}

def div_const(+x: U32) -> U32:
  U32.div(x, 8)

def div_const_nz(+x: U32) -> U32:
  U32.div(x, 7)
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'floor_cost,step_phase,div_const,div_const_nz',
      '--code-only',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    // Structural add/plus/min/max lowered directly to closed-form unboxed UInt32 expressions (zero recursion, zero nat_* wrappers).
    expect(src).toContain('((7 + (__v0 < __v1 ? __v0 : __v1)) >>> 0)');
    expect(src).not.toContain('nat_add(');
    expect(src).not.toContain('nat_min(');
    expect(src).not.toContain('nat_max(');
    expect(src).not.toContain('peano_add(');
    expect(src).not.toContain('peano_min(');
    expect(src).not.toContain('peano_max(');
    // --nat-repr u32 emits @checkfree + NoThrow<CheckFree<UInt32>> with zero 2^48 throw checks.
    expect(src).toContain('/** @checkfree */\nexport function floor_cost(n_');
    expect(src).toContain('): NoThrow<CheckFree<UInt32>>');
    expect(src).not.toContain('Nat past 2^48');
    // Nullary enum Phase is unboxed to integer tags 0 | 1 | 2.
    expect(src).toContain('export type Phase = (0 | 1 | 2) & Int32 & BoundedInt<0, 2>;');
    expect(src).toContain('switch (p_');
    expect(src).toContain('case 0:');
    expect(src).not.toContain('{ $: "Init" }');
    // Power-of-two U32.div(x, 8) strength-reduces to >>> 3; non-power-of-two NonZero divisor lowers to u32_div_nz.
    expect(src).toContain('>>> 3');
    expect(src).toContain('u32_div_nz(');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    const mod: unknown = await import(stsPath);
    const floorCost = getExportFn(mod, 'floor_cost');
    const stepPhase = getExportFn(mod, 'step_phase');
    const divConst = getExportFn(mod, 'div_const');
    const divConstNz = getExportFn(mod, 'div_const_nz');
    expect(floorCost(5, 20)).toBe(23);
    expect(floorCost(100, 10)).toBe(107);
    expect(stepPhase(0)).toBe(1);
    expect(stepPhase(1)).toBe(2);
    expect(stepPhase(2)).toBe(2);
    expect(divConst(64)).toBe(8);
    expect(divConstNz(63)).toBe(9);
  });
});

test('default --sts-module preserves tagged nullary ADTs, omits colliding Aspect, and prefers sibling @scriptc/types shim', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-local-shim-'));
  try {
    const localTypes = join(dir, '@scriptc', 'types');
    mkdirSync(localTypes, { recursive: true });
    writeFileSync(join(localTypes, 'index.d.ts'), 'export type Int32 = number;\nexport type NoThrow<T> = T;\n', 'utf8');
    const bendPath = join(dir, 'enum_compat.bend');
    const stsPath = join(dir, 'enum_compat.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'type Route is Data:',
        '  Local{}',
        '  Remote{}',
        '',
        'def pick(+use_remote: Bool) -> Route:',
        '  match use_remote:',
        '    case True{}:',
        '      Remote{}',
        '    case False{}:',
        '      Local{}',
        '',
      ].join('\n'),
      'utf8',
    );
    await run([bendPath, '--fns', 'pick', '--code-only', '--sts-module', stsPath]);
    const src = readFileSync(stsPath, 'utf8');
    expect(src).toContain('import type { Int32, NoThrow } from "./@scriptc/types/index.d.ts";');
    expect(src).not.toContain('export type Aspect<');
    expect(src).toContain('{ readonly $: "Local" } | { readonly $: "Remote" }');
    expect(strictTypeErrors(stsPath)).toEqual([]);
    const mod: unknown = await import(stsPath);
    const pick = getExportFn(mod, 'pick');
    expect(pick(true)).toEqual({ $: 'Remote' });
    expect(pick(false)).toEqual({ $: 'Local' });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('imports canonical @smoothbricks/aspects brands when resolvable so cross-module HasAspect checks succeed', async () => {
  await withTempDir(async (work) => {
    const repoRoot = join(import.meta.dir, '..', '..', '..', '..');
    const scopeDir = join(work, 'node_modules', '@smoothbricks');
    mkdirSync(scopeDir, { recursive: true });
    symlinkSync(join(repoRoot, 'packages', '1-base', 'aspects'), join(scopeDir, 'aspects'), 'dir');
    const bendPath = join(work, 'enum.bend');
    const stsPath = join(work, 'enum.ts');
    const consumerPath = join(work, 'consumer.ts');
    writeFileSync(
      bendPath,
      `import Base

type Phase is Data:
  Init{}
  Running{}
  Finished{}

def step_phase(p: Phase) -> Phase:
  match p:
    case Init{}:
      Running{}
    case Running{}:
      Finished{}
    case Finished{}:
      Finished{}
`,
    );
    await run([
      bendPath,
      '--model',
      'phase_aspects_test',
      '--fns',
      'step_phase',
      '--code-only',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsPath,
    ]);
    const emitted = readFileSync(stsPath, 'utf8');
    expect(emitted).toContain('from "@smoothbricks/aspects"');
    expect(emitted).not.toContain('declare const ASPECT_BRAND: unique symbol;');

    writeFileSync(
      consumerPath,
      `import type { BoundedInt, HasAspect } from '@smoothbricks/aspects';
import type { Phase } from './enum.ts';

export const phaseHasBoundedInt: HasAspect<Phase, BoundedInt<0, 2>> = true;
`,
    );
    expect(strictTypeErrors(consumerPath)).toEqual([]);
  });
});

test('sts-module inlines short-circuit Bool/pick conditionals, hoists multi-use UInt32 coercions, and masks power-of-2 U32.mod', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'pack_sync.bend');
    const stsPath = join(dir, 'pack_sync.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def pick_u32(+c: Bool, +t: U32, +f: U32) -> U32:',
        '  match c:',
        '    case True{}:',
        '      t',
        '    case False{}:',
        '      f',
        '',
        'def decide_sync(+status: U32, +committed_offset: U32, +file_size: U32) -> U32:',
        '  pick_u32(',
        '    Bool.and(U32.is_eq(committed_offset, file_size), U32.is_eq(status, 1)),',
        '    0,',
        '    pick_u32(',
        '      Bool.and(',
        '        U32.is_ge(committed_offset, 48),',
        '        Bool.and(',
        '          U32.is_eq(U32.mod(committed_offset, 8), 0),',
        '          Bool.and(U32.is_lt(committed_offset, file_size), Bool.not(U32.is_eq(status, 3)))',
        '        )',
        '      ),',
        '      1,',
        '      2',
        '    )',
        '  )',
        '',
      ].join('\n'),
      'utf8',
    );

    await run([bendPath, '--fns', 'decide_sync', '--code-only', '--sts-module', stsPath]);
    const src = readFileSync(stsPath, 'utf8');
    expect(src).not.toContain('function Bool_and(');
    expect(src).not.toContain('function Bool_not(');
    expect(src).not.toContain('function pick_u32(');
    expect(src).not.toContain('function u32_mod_nz(');
    expect(src).toContain('&&');
    expect(src).toContain('& 7');
    expect(src).toContain('const __u_committed_offset');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    const mod: unknown = await import(stsPath);
    const decideSync = getExportFn(mod, 'decide_sync');
    expect(decideSync(1, 8192, 8192)).toBe(0);
    expect(decideSync(2, 4096, 8192)).toBe(1);
    expect(decideSync(2, 4099, 8192)).toBe(2);
    expect(decideSync(3, 4096, 8192)).toBe(2);
  });
});

test('proven-kernel + sts-module folds structural Peano Nat helpers to O(1) Safe-Nat with differential parity across 0..64 and 2^32 / 2^48 boundaries', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'peano_safe_nat.bend');
    const stsPath = join(dir, 'peano_safe_nat.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def peano_add(+a: Nat, +b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+p:',
        '      1n+peano_add(p, b)',
        '',
        'def peano_sub(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case 0n _:',
        '      0n',
        '    case 1n+p 0n:',
        '      1n+p',
        '    case 1n+p 1n+q:',
        '      peano_sub(p, q)',
        '',
        'def sub_bfirst(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case a0 0n:',
        '      a0',
        '    case 0n 1n+_:',
        '      0n',
        '    case 1n+p 1n+q:',
        '      sub_bfirst(p, q)',
        '',
        'def peano_min(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case 0n _:',
        '      0n',
        '    case 1n+_ 0n:',
        '      0n',
        '    case 1n+p 1n+q:',
        '      (1n + peano_min(p, q) : Nat)',
        '',
        'def peano_max(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case 0n b0:',
        '      b0',
        '    case 1n+p 0n:',
        '      1n+p',
        '    case 1n+p 1n+q:',
        '      1n+peano_max(p, q)',
        '',
        'def peano_eq(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n 0n:',
        '      True{}',
        '    case 0n 1n+_:',
        '      False{}',
        '    case 1n+_ 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      peano_eq(p, q)',
        '',
        'def peano_le(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n _:',
        '      True{}',
        '    case 1n+_ 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      peano_le(p, q)',
        '',
        'def peano_lt(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case _ 0n:',
        '      False{}',
        '    case 0n 1n+_:',
        '      True{}',
        '    case 1n+p 1n+q:',
        '      peano_lt(p, q)',
        '',
        'def peano_half(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      0n',
        '    case 2n+r:',
        '      1n+peano_half(r)',
        '',
        'def inc_if(+b: Bool, n: Nat) -> Nat:',
        '  match b:',
        '    case True{}:',
        '      1n+n',
        '    case False{}:',
        '      n',
        '',
        'def mul_const_4(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      4n+mul_const_4(p)',
        '',
        'law safe_nat_smoke:',
        '  {Bool.and(',
        '    peano_eq(peano_add(peano_sub(5n, 2n), peano_min(3n, peano_max(1n, 4n))), 6n),',
        '    Bool.and(',
        '      peano_le(peano_half(7n), inc_if(True{}, 2n)),',
        '      peano_lt(sub_bfirst(5n, 3n), mul_const_4(2n))',
        '    )',
        '  ) == True{} : Bool}',
        '',
        'def safe_nat_smoke():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'peano_add,peano_sub,sub_bfirst,peano_min,peano_max,peano_eq,peano_le,peano_lt,peano_half,inc_if,mul_const_4',
      '--laws',
      'safe_nat_smoke',
      '--proven-kernel',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);
    expect(src).not.toContain('tail: for');
    expect(src).toContain('const MAX_SAFE_NAT: number = 281474976710655;');
    expect(src).toContain('Math.floor(');
    expect(src).toContain('/** @checkfree */\nexport function peano_sub(');
    expect(src).toContain('/** @checkfree */\nexport function peano_min(');
    expect(src).toContain('/** @checkfree */\nexport function peano_max(');
    expect(src).toContain('/** @checkfree */\nexport function peano_half(');
    expect(src).toContain('/** @checkfree */\nexport function peano_eq(');
    expect(src).toContain('/** @checkfree */\nexport function peano_le(');
    expect(src).toContain('/** @checkfree */\nexport function peano_lt(');

    const mod: unknown = await import(stsPath);
    const fnAdd = getExportFn(mod, 'peano_add');
    const fnSub = getExportFn(mod, 'peano_sub');
    const fnSubB = getExportFn(mod, 'sub_bfirst');
    const fnMin = getExportFn(mod, 'peano_min');
    const fnMax = getExportFn(mod, 'peano_max');
    const fnEq = getExportFn(mod, 'peano_eq');
    const fnLe = getExportFn(mod, 'peano_le');
    const fnLt = getExportFn(mod, 'peano_lt');
    const fnHalf = getExportFn(mod, 'peano_half');
    const fnIncIf = getExportFn(mod, 'inc_if');
    const fnMul4 = getExportFn(mod, 'mul_const_4');

    const refAdd = (a: number, b: number): number => (a === 0 ? b : 1 + refAdd(a - 1, b));
    const refSub = (a: number, b: number): number => (a === 0 ? 0 : b === 0 ? a : refSub(a - 1, b - 1));
    const refMin = (a: number, b: number): number => (a === 0 || b === 0 ? 0 : 1 + refMin(a - 1, b - 1));
    const refMax = (a: number, b: number): number => (a === 0 ? b : b === 0 ? a : 1 + refMax(a - 1, b - 1));
    const refEq = (a: number, b: number): boolean => (a === 0 ? b === 0 : b === 0 ? false : refEq(a - 1, b - 1));
    const refLe = (a: number, b: number): boolean => (a === 0 ? true : b === 0 ? false : refLe(a - 1, b - 1));
    const refLt = (a: number, b: number): boolean => (b === 0 ? false : a === 0 ? true : refLt(a - 1, b - 1));
    const refHalf = (n: number): number => (n <= 1 ? 0 : 1 + refHalf(n - 2));
    const refIncIf = (b: boolean, n: number): number => (b ? 1 + n : n);
    const refMul4 = (n: number): number => (n === 0 ? 0 : 4 + refMul4(n - 1));

    for (let n = 0; n <= 64; n++) {
      expect(fnHalf(n)).toBe(refHalf(n));
      expect(fnMul4(n)).toBe(refMul4(n));
      expect(fnIncIf(false, n)).toBe(refIncIf(false, n));
      expect(fnIncIf(true, n)).toBe(refIncIf(true, n));
      for (let m = 0; m <= 64; m++) {
        expect(fnAdd(n, m)).toBe(refAdd(n, m));
        expect(fnSub(n, m)).toBe(refSub(n, m));
        expect(fnSubB(n, m)).toBe(refSub(n, m));
        expect(fnMin(n, m)).toBe(refMin(n, m));
        expect(fnMax(n, m)).toBe(refMax(n, m));
        expect(fnEq(n, m)).toBe(refEq(n, m));
        expect(fnLe(n, m)).toBe(refLe(n, m));
        expect(fnLt(n, m)).toBe(refLt(n, m));
      }
    }

    expect(fnAdd(10_000_000, 10_000_000)).toBe(20_000_000);
    expect(fnAdd(0xffffffff, 1)).toBe(0x100000000);
    expect(fnAdd(0xffffffff, 0xffffffff)).toBe(0x1fffffffe);
    expect(fnSub(1_000_000, 999_999)).toBe(1);
    expect(fnSub(0x100000000, 1)).toBe(0xffffffff);
    expect(fnMin(0x100000000, 0xffffffff)).toBe(0xffffffff);
    expect(fnMax(0x100000000, 0xffffffff)).toBe(0x100000000);
    expect(fnHalf(1_000_000)).toBe(500_000);
    expect(fnHalf(0x100000001)).toBe(0x80000000);
    expect(fnMul4(0x40000000)).toBe(0x100000000);

    const maxSafeNat = 281474976710655;
    expect(fnAdd(maxSafeNat - 1, 1)).toBe(maxSafeNat);
    expect(fnAdd(maxSafeNat, 0)).toBe(maxSafeNat);
    expect(() => fnAdd(maxSafeNat, 1)).toThrow('Nat past 2^48');
    expect(fnIncIf(false, maxSafeNat)).toBe(maxSafeNat);
    expect(() => fnIncIf(true, maxSafeNat)).toThrow('Nat past 2^48');
    expect(fnMul4(70368744177663)).toBe(281474976710652);
    expect(() => fnMul4(70368744177664)).toThrow('Nat past 2^48');
    expect(fnHalf(maxSafeNat)).toBe(140737488355327);
    expect(fnSub(maxSafeNat, maxSafeNat - 1)).toBe(1);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'peano_safe_nat.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
    }
  });
});

test('proven-kernel + sts-module folds U32 & --nat-repr u32 Peano arithmetic and linear combinations (4*r, min(2*n, 4*r)) to branchless NoThrow<CheckFree<UInt32>> in scriptc --tier static-only', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'peano_u32_kernel.bend');
    const stsF64Path = join(dir, 'peano_u32_f64.sts.ts');
    const stsU32Path = join(dir, 'peano_u32_repr.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def add_nat(+a: Nat, +b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+p:',
        '      1n+add_nat(p, b)',
        '',
        'def sub_nat(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case 0n _:',
        '      0n',
        '    case 1n+p 0n:',
        '      1n+p',
        '    case 1n+p 1n+q:',
        '      sub_nat(p, q)',
        '',
        'def min_nat(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case 0n _:',
        '      0n',
        '    case 1n+_ 0n:',
        '      0n',
        '    case 1n+p 1n+q:',
        '      (1n + min_nat(p, q) : Nat)',
        '',
        'def half_nat(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      0n',
        '    case 2n+r:',
        '      1n+half_nat(r)',
        '',
        'def inc_if(+b: Bool, n: Nat) -> Nat:',
        '  match b:',
        '    case True{}:',
        '      1n+n',
        '    case False{}:',
        '      n',
        '',
        'def double_nat(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      2n+double_nat(p)',
        '',
        'def four_linear(+r: Nat) -> Nat:',
        '  add_nat(r, add_nat(r, add_nat(r, r)))',
        '',
        'def four_u32(+r: U32) -> U32:',
        '  U32.from_nat(four_linear(U32.to_nat(r)))',
        '',
        'def clamp_u32(+n: U32, +r: U32) -> U32:',
        '  U32.from_nat(min_nat(double_nat(U32.to_nat(n)), four_linear(U32.to_nat(r))))',
        '',
        'def step_u32(+flag: Bool, +a: U32, +b: U32) -> U32:',
        '  U32.from_nat(inc_if(flag, add_nat(half_nat(U32.to_nat(a)), sub_nat(U32.to_nat(a), U32.to_nat(b)))))',
        '',
        'def clamp_nat_u32(+n: Nat, +r: Nat) -> Nat:',
        '  min_nat(double_nat(n), four_linear(r))',
        '',
        'law u32_kernel_smoke:',
        '  {Bool.and(',
        '    U32.is_eq(four_u32(7), 28),',
        '    Bool.and(',
        '      U32.is_eq(clamp_u32(5, 3), 10),',
        '      Bool.and(U32.is_eq(step_u32(True{}, 10, 4), 12), Nat.is_eq(clamp_nat_u32(5n, 3n), 10n))',
        '    )',
        '  ) == True{} : Bool}',
        '',
        'def u32_kernel_smoke():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'four_u32,clamp_u32,step_u32',
      '--laws',
      'u32_kernel_smoke',
      '--proven-kernel',
      '--sts-module',
      stsF64Path,
    ]);
    await run([
      bendPath,
      '--fns',
      'four_linear,clamp_nat_u32,add_nat,sub_nat,min_nat,half_nat,inc_if',
      '--laws',
      'u32_kernel_smoke',
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsU32Path,
    ]);

    const srcF64 = readFileSync(stsF64Path, 'utf8');
    const srcU32 = readFileSync(stsU32Path, 'utf8');
    expect(strictTypeErrors(stsF64Path)).toEqual([]);
    expect(strictTypeErrors(stsU32Path)).toEqual([]);

    expect(srcF64).not.toContain('Nat past 2^48');
    expect(srcF64).not.toContain('MAX_SAFE_NAT');
    expect(srcF64).toContain('/** @checkfree */\nexport function four_u32(');
    expect(srcF64).toContain('/** @checkfree */\nexport function clamp_u32(');
    expect(srcF64).toContain('/** @checkfree */\nexport function step_u32(');
    expect(srcF64).toContain('): NoThrow<CheckFree<UInt32>>');
    expect(srcF64).toContain('<< 2');

    expect(srcU32).not.toContain('Nat past 2^48');
    expect(srcU32).toContain('<< 2');
    expect(srcU32).toContain('<< 1');
    expect(srcU32).toContain('>>> 1');
    expect(srcU32).toContain('): NoThrow<CheckFree<UInt32>>');

    const modF64: unknown = await import(stsF64Path);
    const fourU32 = getExportFn(modF64, 'four_u32');
    const clampU32 = getExportFn(modF64, 'clamp_u32');
    const stepU32 = getExportFn(modF64, 'step_u32');

    expect(fourU32(1_000_000)).toBe(4_000_000);
    expect(fourU32(0x40000001)).toBe(4);
    expect(clampU32(1_500_000_000, 1_100_000_000)).toBe(3_000_000_000);
    expect(stepU32(true, 1_000_000, 250_000)).toBe(1_250_001);

    const modU32: unknown = await import(stsU32Path);
    const u32Add = getExportFn(modU32, 'add_nat');
    const u32Sub = getExportFn(modU32, 'sub_nat');
    const u32Min = getExportFn(modU32, 'min_nat');
    const u32Half = getExportFn(modU32, 'half_nat');
    const u32IncIf = getExportFn(modU32, 'inc_if');
    const u32Clamp = getExportFn(modU32, 'clamp_nat_u32');
    expect(u32Add(0xffffffff, 1)).toBe(0);
    expect(u32Sub(10, 25)).toBe(0);
    expect(u32Sub(1_000_000, 1)).toBe(999_999);
    expect(u32Min(0xffffffff, 42)).toBe(42);
    expect(u32Half(0xffffffff)).toBe(0x7fffffff);
    expect(u32IncIf(true, 99)).toBe(100);
    expect(u32Clamp(500_000, 300_000)).toBe(1_000_000);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      for (const [stsFile, tag] of [
        [stsF64Path, 'f64'],
        [stsU32Path, 'u32'],
      ] as const) {
        const llPath = join(dir, 'kernel_' + tag + '.ll');
        const sc = spawnSync(
          scriptc,
          ['build', stsFile, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
          { encoding: 'utf8' },
        );
        expect(sc.status).toBe(0);
        expect(sc.stderr).not.toContain('SC6101');
        expect(sc.stderr).not.toContain('SC6001');
        const llSrc = readFileSync(llPath, 'utf8');
        expect(llSrc).toContain('shl i32');
      }
    }
  });
});

test('fail-closed soundness: non-matching recursive Peano mutants never mis-fold to closed-form add/sub/max/half/inc_if', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'peano_mutants.bend');
    const stsPath = join(dir, 'peano_mutants.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def add(+a: Nat, b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      1n',
        '    case 1n+p:',
        '      1n+add(p, b)',
        '',
        'def step_plus_two(+a: Nat, b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+p:',
        '      2n+step_plus_two(p, b)',
        '',
        'def mutant_sub(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case 0n _:',
        '      0n',
        '    case 1n+p 0n:',
        '      p',
        '    case 1n+p 1n+q:',
        '      mutant_sub(p, q)',
        '',
        'def mutant_max(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case 0n b0:',
        '      b0',
        '    case 1n+p 0n:',
        '      p',
        '    case 1n+p 1n+q:',
        '      1n+mutant_max(p, q)',
        '',
        'def ceil_half(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      1n',
        '    case 2n+r:',
        '      1n+ceil_half(r)',
        '',
        'def inc2_if(+b: Bool, n: Nat) -> Nat:',
        '  match b:',
        '    case True{}:',
        '      2n+n',
        '    case False{}:',
        '      n',
        '',
      ].join('\n'),
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'add,step_plus_two,mutant_sub,mutant_max,ceil_half,inc2_if',
      '--code-only',
      '--sts-module',
      stsPath,
    ]);

    expect(strictTypeErrors(stsPath)).toEqual([]);
    const mod: unknown = await import(stsPath);
    const mutAdd = getExportFn(mod, 'add');
    const mutStep2 = getExportFn(mod, 'step_plus_two');
    const mutSub = getExportFn(mod, 'mutant_sub');
    const mutMax = getExportFn(mod, 'mutant_max');
    const mutCeilHalf = getExportFn(mod, 'ceil_half');
    const mutInc2If = getExportFn(mod, 'inc2_if');

    for (let a = 0; a <= 16; a++) {
      expect(mutCeilHalf(a)).toBe(Math.ceil(a / 2));
      expect(mutInc2If(true, a)).toBe(a + 2);
      expect(mutInc2If(false, a)).toBe(a);
      for (let b = 0; b <= 16; b++) {
        expect(mutAdd(a, b)).toBe(a + 1);
        expect(mutStep2(a, b)).toBe(2 * a + b);
        expect(mutSub(a, b)).toBe(a > b ? a - b - 1 : 0);
        expect(mutMax(a, b)).toBe(a > b ? a - 1 : b);
      }
    }
  });
});

test('generalized repo Peano idioms fold to O(1) closed form and --proven-kernel --ts-module stays zero-dependency', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'repo_idioms.bend');
    const tsPath = join(dir, 'repo_idioms.ts');
    const stsPath = join(dir, 'repo_idioms.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def add(+a: Nat, +b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+p:',
        '      1n+add(p, b)',
        '',
        'def le_b(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n _:',
        '      True{}',
        '    case 1n+_ 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      le_b(p, q)',
        '',
        'def if_nat(+c: Bool, t: Nat, f: Nat) -> Nat:',
        '  match c:',
        '    case True{}:',
        '      t',
        '    case False{}:',
        '      f',
        '',
        'def min_mux(+a: Nat, +b: Nat) -> Nat:',
        '  if_nat(le_b(a, b), a, b)',
        '',
        'def pred(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      p',
        '',
        'def pos_nat(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      1n',
        '    case 1n+p:',
        '      add(p, 1n)',
        '',
        'def is_zero(+n: Nat) -> Bool:',
        '  match n:',
        '    case 0n:',
        '      True{}',
        '    case 1n+_:',
        '      False{}',
        '',
        'def gr(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case _ 0n:',
        '      0n',
        '    case 0n 1n+q:',
        '      1n+q',
        '    case 1n+p 1n+q:',
        '      gr(p, q)',
        '',
        'def monus(+b: Nat, +a: Nat) -> Nat:',
        '  match b:',
        '    case 0n:',
        '      a',
        '    case 1n+q:',
        '      pred(monus(q, a))',
        '',
        'def lt_tt(+p: Nat, +q: Nat, tie: Bool) -> Bool:',
        '  match p q:',
        '    case 0n 0n:',
        '      tie',
        '    case 0n 1n+_:',
        '      True{}',
        '    case 1n+_ 0n:',
        '      False{}',
        '    case 1n+p2 1n+q2:',
        '      lt_tt(p2, q2, tie)',
        '',
        'law gr_zero:',
        '  {add(min_mux(pos_nat(0n), pred(2n)), add(gr(4n, 4n), monus(2n, if_nat(Bool.and(is_zero(0n), lt_tt(1n, 2n, False{})), 2n, 0n)))) == 1n : Nat}',
        '',
        'def gr_zero():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    const fns = 'min_mux,pred,pos_nat,is_zero,gr,monus,lt_tt';
    await run([bendPath, '--fns', fns, '--laws', 'gr_zero', '--proven-kernel', '--ts-module', tsPath]);
    await run([
      bendPath,
      '--fns',
      fns,
      '--laws',
      'gr_zero',
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsPath,
    ]);

    const tsSrc = readFileSync(tsPath, 'utf8');
    expect(tsSrc).not.toContain('@scriptc/types');
    expect(tsSrc).not.toContain('for (;;)');
    expect(tsSrc).not.toContain('+ 1');
    expect(strictTypeErrors(tsPath)).toEqual([]);

    const stsSrc = readFileSync(stsPath, 'utf8');
    expect(stsSrc).toContain('@scriptc/types');
    expect(stsSrc).not.toContain('for (;;)');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    const mod: unknown = await import(tsPath);
    const minMux = getExportFn(mod, 'min_mux');
    const predFn = getExportFn(mod, 'pred');
    const posNat = getExportFn(mod, 'pos_nat');
    const isZero = getExportFn(mod, 'is_zero');
    const grFn = getExportFn(mod, 'gr');
    const monusFn = getExportFn(mod, 'monus');
    const ltTt = getExportFn(mod, 'lt_tt');

    for (let a = 0; a <= 24; a++) {
      expect(predFn(a)).toBe(a > 0 ? a - 1 : 0);
      expect(posNat(a)).toBe(a > 0 ? a : 1);
      expect(isZero(a)).toBe(a === 0);
      for (let b = 0; b <= 24; b++) {
        expect(minMux(a, b)).toBe(Math.min(a, b));
        expect(grFn(a, b)).toBe(b > a ? b - a : 0);
        expect(monusFn(a, b)).toBe(b > a ? b - a : 0);
        expect(ltTt(a, b, false)).toBe(a < b);
        expect(ltTt(a, b, true)).toBe(a <= b);
      }
    }
    expect(grFn(250_000, 1_000_000)).toBe(750_000);
    expect(monusFn(250_000, 1_000_000)).toBe(750_000);
    expect(ltTt(1_000_000, 1_000_000, true)).toBe(true);
    expect(ltTt(1_000_000, 1_000_000, false)).toBe(false);
  });
});

test('contiguous equality-dispatch chains collapse to single unsigned range checks while gapped chains fail closed', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'range_chain.bend');
    const stsPath = join(dir, 'range_chain.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def pick_u32(+c: Bool, t: U32, f: U32) -> U32:',
        '  match c:',
        '    case True{}:',
        '      t',
        '    case False{}:',
        '      f',
        '',
        'def valid_src_u32(+k: U32) -> U32:',
        '  pick_u32(U32.is_eq(k, 1), 1, pick_u32(U32.is_eq(k, 2), 1, pick_u32(U32.is_eq(k, 3), 1, pick_u32(U32.is_eq(k, 4), 1, pick_u32(U32.is_eq(k, 5), 1, pick_u32(U32.is_eq(k, 6), 1, 0))))))',
        '',
        'def admit_term_u32(+k: U32) -> U32:',
        '  pick_u32(U32.is_eq(k, 1), 1, pick_u32(U32.is_eq(k, 2), 2, pick_u32(U32.is_eq(k, 3), 3, pick_u32(U32.is_eq(k, 4), 4, pick_u32(U32.is_eq(k, 5), 5, 0)))))',
        '',
        'def gapped_u32(+k: U32) -> U32:',
        '  pick_u32(U32.is_eq(k, 1), 1, pick_u32(U32.is_eq(k, 2), 1, pick_u32(U32.is_eq(k, 4), 1, 0)))',
        '',
      ].join('\n'),
      'utf8',
    );

    await run([bendPath, '--fns', 'valid_src_u32,admit_term_u32,gapped_u32', '--code-only', '--sts-module', stsPath]);
    const stsSrc = readFileSync(stsPath, 'utf8');
    expect(stsSrc).toContain('<= 5)');
    expect(stsSrc).toContain('<= 4)');
    expect(stsSrc).not.toContain('=== 6');
    expect(stsSrc).toContain('=== 4');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    const mod: unknown = await import(stsPath);
    const validSrc = getExportFn(mod, 'valid_src_u32');
    const admitTerm = getExportFn(mod, 'admit_term_u32');
    const gapped = getExportFn(mod, 'gapped_u32');

    for (const k of [0, 1, 2, 3, 4, 5, 6, 7, 255, 0xffffffff]) {
      expect(validSrc(k)).toBe(k >= 1 && k <= 6 ? 1 : 0);
      expect(admitTerm(k)).toBe(k >= 1 && k <= 5 ? k : 0);
      expect(gapped(k)).toBe(k === 1 || k === 2 || k === 4 ? 1 : 0);
    }

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'range_chain.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
    }
  });
});

test('10^6x collapse: Gauss/quadratic/tail-accumulator Peano recurrences, lazy bool-mux short-circuiting, and additive tail-mod-add loops', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'super_collapse.bend');
    const safePath = join(dir, 'super_collapse.safe.sts.ts');
    const u32Path = join(dir, 'super_collapse.u32.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def add(+a: Nat, b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+p:',
        '      1n+add(p, b)',
        '',
        'def pred(n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      p',
        '',
        'def sum_to(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      add(1n+p, sum_to(p))',
        '',
        'def choose2(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      add(p, choose2(p))',
        '',
        'def sq_odd(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      add(1n+add(p, p), sq_odd(p))',
        '',
        'def add_acc(a: Nat, acc: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      acc',
        '    case 1n+p:',
        '      add_acc(p, 1n+acc)',
        '',
        'def sub_acc(a: Nat, acc: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      acc',
        '    case 1n+p:',
        '      sub_acc(p, pred(acc))',
        '',
        'def sum_acc(+n: Nat, acc: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      acc',
        '    case 1n+p:',
        '      sum_acc(p, add(acc, 1n+p))',
        '',
        'def mul_acc(a: Nat, +step: Nat, acc: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      acc',
        '    case 1n+p:',
        '      mul_acc(p, step, add(acc, step))',
        '',
        'def eq_b(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n 0n:',
        '      True{}',
        '    case 0n 1n+_:',
        '      False{}',
        '    case 1n+_ 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      eq_b(p, q)',
        '',
        'def le_b(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n _:',
        '      True{}',
        '    case 1n+_ 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      le_b(p, q)',
        '',
        'def half(n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      0n',
        '    case 2n+r:',
        '      1n+half(r)',
        '',
        'def find_match(hit: Bool, rest_idx: Nat) -> Nat:',
        '  match hit:',
        '    case True{}:',
        '      0n',
        '    case False{}:',
        '      1n+rest_idx',
        '',
        'def find_idx(+target: Nat, +xs: +List<Nat>) -> Nat:',
        '  match xs:',
        '    case []:',
        '      0n',
        '    case h <> t:',
        '      find_match(eq_b(target, h), find_idx(target, t))',
        '',
        'def bsearch_pick(go_left: Bool, l_res: Nat, r_res: Nat) -> Nat:',
        '  match go_left:',
        '    case True{}:',
        '      l_res',
        '    case False{}:',
        '      r_res',
        '',
        'def bsearch_steps(+depth: Nat, +target: Nat, +lo: Nat, +span: Nat) -> Nat:',
        '  match depth:',
        '    case 0n:',
        '      lo',
        '    case 1n+d:',
        '      bsearch_pick(le_b(target, add(lo, half(span))), bsearch_steps(d, target, lo, half(span)), bsearch_steps(d, target, add(lo, half(span)), half(span)))',
        '',
      ].join('\n'),
      'utf8',
    );

    const scalarFns = 'sum_to,choose2,sq_odd,add_acc,sub_acc,sum_acc,mul_acc';
    await run([bendPath, '--fns', `${scalarFns},find_idx,bsearch_steps`, '--code-only', '--sts-module', safePath]);
    await run([bendPath, '--fns', scalarFns, '--code-only', '--nat-repr', 'u32', '--sts-module', u32Path]);

    const safeSrc = readFileSync(safePath, 'utf8');
    const u32Src = readFileSync(u32Path, 'utf8');
    expect(u32Src).not.toContain('for (;;)');
    expect(u32Src).toContain('NoThrow<CheckFree<UInt32>>');
    expect(safeSrc).toContain('let __acc__: number = 0;');
    expect(strictTypeErrors(safePath)).toEqual([]);
    expect(strictTypeErrors(u32Path)).toEqual([]);

    const safeMod: unknown = await import(safePath);
    const u32Mod: unknown = await import(u32Path);

    const sumTo = getExportFn(safeMod, 'sum_to');
    const choose2 = getExportFn(safeMod, 'choose2');
    const sqOdd = getExportFn(safeMod, 'sq_odd');
    const addAcc = getExportFn(safeMod, 'add_acc');
    const subAcc = getExportFn(safeMod, 'sub_acc');
    const sumAcc = getExportFn(safeMod, 'sum_acc');
    const mulAcc = getExportFn(safeMod, 'mul_acc');
    const findIdx = getExportFn(safeMod, 'find_idx');
    const bsearch = getExportFn(safeMod, 'bsearch_steps');

    expect(sumTo(1_000_000)).toBe(500_000_500_000);
    expect(choose2(1_000_000)).toBe(499_999_500_000);
    expect(sqOdd(1_000_000)).toBe(1_000_000_000_000);
    expect(addAcc(1_000_000, 2_000_000)).toBe(3_000_000);
    expect(subAcc(250_000, 1_000_000)).toBe(750_000);
    expect(sumAcc(1_000_000, 42)).toBe(500_000_500_042);
    expect(mulAcc(1_000_000, 7, 13)).toBe(7_000_013);

    // Exact 2^48 - 1 Safe-Nat overflow boundary on choose2
    expect(choose2(23_726_566)).toBe(281_474_955_212_895);
    expect(() => choose2(23_726_567)).toThrow('Nat past 2^48');

    // UInt32 modular 2^32 parity including 0xffffffff
    const sumToU32 = getExportFn(u32Mod, 'sum_to');
    const choose2U32 = getExportFn(u32Mod, 'choose2');
    expect(sumToU32(1_000_000)).toBe(Number(500_000_500_000n & 0xffffffffn));
    expect(choose2U32(0xffffffff)).toBe(0x80000001);
    expect(sumToU32(0xffffffff)).toBe(0x80000000);

    // Depth-24 binary search (2^24 = 16,777,216 virtual branches -> 24 tail-loop steps!)
    expect(bsearch(24, 12_345_678, 0, 16_777_216)).toBe(12_345_677);

    // Stack-safe 50,000-element list: instant O(1) return on head match AND zero-stack full scan!
    let bigList: { $: 'Nil' } | { $: 'Con'; head: number; tail: unknown } = { $: 'Nil' };
    for (let i = 49_999; i >= 0; i--) {
      bigList = { $: 'Con', head: i, tail: bigList };
    }
    expect(findIdx(0, bigList)).toBe(0);
    expect(findIdx(49_999, bigList)).toBe(49_999);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'super_collapse.u32.ll');
      const sc = spawnSync(
        scriptc,
        ['build', u32Path, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
    }
  });
});

test('prelude runtime helpers never collide with user defs named nat_min, nat_sub, or nat_add', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'prelude_collision.bend');
    const rsPath = join(dir, 'prelude_collision.rs');
    const tsModPath = join(dir, 'prelude_collision.mbt.ts');
    const stsModPath = join(dir, 'prelude_collision.kernel.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def le_n(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n _:',
        '      True{}',
        '    case 1n+_ 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      le_n(p, q)',
        '',
        'def nat_min_if(a: Nat, b: Nat, c: Bool) -> Nat:',
        '  match c:',
        '    case True{}:',
        '      a',
        '    case False{}:',
        '      b',
        '',
        'def nat_min(+a: Nat, +b: Nat) -> Nat:',
        '  nat_min_if(a, b, le_n(a, b))',
        '',
        'def nat_add(+a: Nat, +b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+p:',
        '      1n+nat_add(p, b)',
        '',
        'def nat_sub(+a: Nat, +b: Nat) -> Nat:',
        '  match a b:',
        '    case 0n _:',
        '      0n',
        '    case 1n+p 0n:',
        '      1n+p',
        '    case 1n+p 1n+q:',
        '      nat_sub(p, q)',
        '',
        'law min_self:',
        '  {nat_min(nat_add(1n, 1n), nat_sub(4n, 1n)) == 2n : Nat}',
        '',
        'def min_self():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    const loaded = await checkBendFile(bendPath);
    const allEm = loaded.emit({
      target: { kind: 'all', stem: 'prelude_collision' },
      functions: ['nat_min', 'nat_add', 'nat_sub'],
      laws: ['min_self'],
    });
    if (allEm.kind !== 'all') throw new Error('expected all emission');
    expect(allEm.goose).toContain('fn __bend_nat_min(');
    expect(allEm.goose).toContain('fn nat_min(');

    await run([bendPath, '--rust-module', rsPath, '--fns', 'nat_min,nat_add,nat_sub', '--laws', 'min_self']);
    const rs = readFileSync(rsPath, 'utf8');
    expect(rs).toContain('fn __bend_nat_min(');
    expect(rs).toContain('fn __bend_nat_add(');
    expect(rs).toContain('fn __bend_nat_sub(');
    expect(rs).toContain('pub fn nat_min(');
    expect(rs).toContain('pub fn nat_add(');
    expect(rs).toContain('pub fn nat_sub(');

    await run([bendPath, '--ts-module', tsModPath, '--fns', 'nat_min,nat_add,nat_sub', '--laws', 'min_self']);
    const tsSrc = readFileSync(tsModPath, 'utf8');
    expect(tsSrc).toContain('function __bend_nat_min(');
    expect(tsSrc).toContain('export function nat_min(');

    await run([
      bendPath,
      '--proven-kernel',
      '--ts-module',
      stsModPath,
      '--fns',
      'nat_min,nat_add,nat_sub',
      '--laws',
      'min_self',
    ]);
    const mbtMod: unknown = await import(tsModPath);
    const kerMod: unknown = await import(stsModPath);
    if (typeof mbtMod !== 'object' || mbtMod === null) throw new Error('bad mbtMod');
    if (typeof kerMod !== 'object' || kerMod === null) throw new Error('bad kerMod');
    expect(getExportFn(mbtMod, 'nat_min')(900_000, 300_000)).toBe(300_000);
    expect(getExportFn(mbtMod, 'nat_add')(900_000, 300_000)).toBe(1_200_000);
    expect(getExportFn(mbtMod, 'nat_sub')(900_000, 300_000)).toBe(600_000);
    expect(getExportFn(kerMod, 'nat_min')(900_000, 300_000)).toBe(300_000);
    expect(getExportFn(kerMod, 'nat_add')(900_000, 300_000)).toBe(1_200_000);
    expect(getExportFn(kerMod, 'nat_sub')(900_000, 300_000)).toBe(600_000);
  });
});

test('exponential, periodic, and stride-sum Peano recurrences fold to O(1) closed forms with scriptc static-only CheckFree UInt32 and fail-closed mutant guards', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'exp_periodic.bend');
    const safePath = join(dir, 'exp_periodic.safe.ts');
    const u32Path = join(dir, 'exp_periodic.u32.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def add_n(+a: Nat, +b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+p:',
        '      1n+add_n(p, b)',
        '',
        'def mul_n(+a: Nat, +b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      add_n(b, mul_n(p, b))',
        '',
        'def half_n(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      0n',
        '    case 2n+r:',
        '      1n+half_n(r)',
        '',
        'def pow2(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      1n',
        '    case 1n+p:',
        '      add_n(pow2(p), pow2(p))',
        '',
        'def shl_dyn(+n: Nat, +x: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      x',
        '    case 1n+p:',
        '      shl_dyn(p, add_n(x, x))',
        '',
        'def shr_dyn(+n: Nat, +x: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      x',
        '    case 1n+p:',
        '      shr_dyn(p, half_n(x))',
        '',
        'def pow_n(+b: Nat, +n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      1n',
        '    case 1n+p:',
        '      mul_n(b, pow_n(b, p))',
        '',
        'def pow_acc(+n: Nat, +acc: Nat, +b: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      acc',
        '    case 1n+p:',
        '      pow_acc(p, mul_n(acc, b), b)',
        '',
        'def mod4(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      1n',
        '    case 2n:',
        '      2n',
        '    case 3n:',
        '      3n',
        '    case 4n+r:',
        '      mod4(r)',
        '',
        'def mod3(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      1n',
        '    case 2n:',
        '      2n',
        '    case 3n+r:',
        '      mod3(r)',
        '',
        'def is_even(+n: Nat) -> Bool:',
        '  match n:',
        '    case 0n:',
        '      True{}',
        '    case 1n:',
        '      False{}',
        '    case 2n+r:',
        '      is_even(r)',
        '',
        'def div3(+n: Nat) -> Bool:',
        '  match n:',
        '    case 0n:',
        '      True{}',
        '    case 1n:',
        '      False{}',
        '    case 2n:',
        '      False{}',
        '    case 3n+r:',
        '      div3(r)',
        '',
        'def stride_sum(+fuel: Nat, +cur: Nat, +step: Nat, +acc: Nat) -> Nat:',
        '  match fuel:',
        '    case 0n:',
        '      acc',
        '    case 1n+p:',
        '      stride_sum(p, add_n(cur, step), step, add_n(acc, cur))',
        '',
        'def pow2_mutant(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      1n',
        '    case 1n+p:',
        '      1n+add_n(pow2_mutant(p), pow2_mutant(p))',
        '',
        'def mod4_mutant(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      1n',
        '    case 2n:',
        '      3n',
        '    case 3n:',
        '      3n',
        '    case 4n+r:',
        '      mod4_mutant(r)',
        '',
        'law exp_periodic_sanity:',
        '  {add_n(pow2(3n), add_n(shl_dyn(2n, 3n), add_n(shr_dyn(1n, 6n), add_n(pow_n(3n, 2n), add_n(pow_acc(2n, 5n, 2n), add_n(mod4(7n), add_n(mod3(5n), add_n(stride_sum(4n, 1n, 2n, 0n), add_n(pow2_mutant(2n), mod4_mutant(2n)))))))))) == 83n : Nat}',
        '',
        'def exp_periodic_sanity():',
        '  {==}',
        '',
        'law periodic_even_sanity:',
        '  {is_even(4n) == True{} : Bool}',
        '',
        'def periodic_even_sanity():',
        '  {==}',
        '',
        'law periodic_div3_sanity:',
        '  {div3(6n) == True{} : Bool}',
        '',
        'def periodic_div3_sanity():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    const fns = 'pow2,shl_dyn,shr_dyn,pow_n,pow_acc,mod4,mod3,is_even,div3,stride_sum,pow2_mutant,mod4_mutant';
    const laws = 'exp_periodic_sanity,periodic_even_sanity,periodic_div3_sanity';
    await run([bendPath, '--proven-kernel', '--sts-module', safePath, '--fns', fns, '--laws', laws]);
    await run([
      bendPath,
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      u32Path,
      '--fns',
      fns,
      '--laws',
      laws,
    ]);

    const safeSrc = readFileSync(safePath, 'utf8');
    const u32Src = readFileSync(u32Path, 'utf8');

    for (const fnName of [
      'pow2',
      'shl_dyn',
      'shr_dyn',
      'pow_n',
      'pow_acc',
      'mod4',
      'mod3',
      'is_even',
      'div3',
      'stride_sum',
    ]) {
      const safeBody = safeSrc.split(`export function ${fnName}(`)[1]?.split('\n}\n')[0] ?? '';
      expect(safeBody).not.toContain(`${fnName}(`);
      const u32Body = u32Src.split(`export function ${fnName}(`)[1]?.split('\n}\n')[0] ?? '';
      expect(u32Body).not.toContain(`${fnName}(`);
      expect(u32Src).toContain(`export function ${fnName}(`);
    }
    expect(u32Src).not.toContain('RangeError');

    const safeMod: unknown = await import(safePath);
    const u32Mod: unknown = await import(u32Path);

    for (let n = 0; n <= 16; n++) {
      expect(getExportFn(safeMod, 'pow2')(n)).toBe(2 ** n);
      expect(getExportFn(u32Mod, 'pow2')(n)).toBe((2 ** n) >>> 0);
      expect(getExportFn(safeMod, 'shl_dyn')(n, 5)).toBe(5 * 2 ** n);
      expect(getExportFn(u32Mod, 'shl_dyn')(n, 5)).toBe((5 * 2 ** n) >>> 0);
      expect(getExportFn(safeMod, 'shr_dyn')(n, 65_535)).toBe(Math.floor(65_535 / 2 ** n));
      expect(getExportFn(u32Mod, 'shr_dyn')(n, 65_535)).toBe(65_535 >>> n);
      expect(getExportFn(safeMod, 'pow_n')(3, n)).toBe(3 ** n);
      expect(getExportFn(u32Mod, 'pow_n')(3, n)).toBe((3 ** n) >>> 0);
      expect(getExportFn(safeMod, 'pow_acc')(n, 7, 2)).toBe(7 * 2 ** n);
      expect(getExportFn(u32Mod, 'pow_acc')(n, 7, 2)).toBe((7 * 2 ** n) >>> 0);
      expect(getExportFn(safeMod, 'mod4')(n)).toBe(n % 4);
      expect(getExportFn(u32Mod, 'mod4')(n)).toBe(n & 3);
      expect(getExportFn(safeMod, 'mod3')(n)).toBe(n % 3);
      expect(getExportFn(u32Mod, 'mod3')(n)).toBe(n % 3);
      expect(getExportFn(safeMod, 'is_even')(n)).toBe(n % 2 === 0);
      expect(getExportFn(u32Mod, 'is_even')(n)).toBe(n % 2 === 0);
      expect(getExportFn(safeMod, 'div3')(n)).toBe(n % 3 === 0);
      expect(getExportFn(u32Mod, 'div3')(n)).toBe(n % 3 === 0);
      expect(getExportFn(safeMod, 'stride_sum')(n, 3, 5, 11)).toBe(11 + n * 3 + (5 * n * (n - 1)) / 2);
      expect(getExportFn(u32Mod, 'stride_sum')(n, 3, 5, 11)).toBe((11 + n * 3 + (5 * n * (n - 1)) / 2) >>> 0);
    }

    expect(getExportFn(safeMod, 'pow2')(30)).toBe(1_073_741_824);
    expect(getExportFn(safeMod, 'pow2')(47)).toBe(2 ** 47);
    expect(() => getExportFn(safeMod, 'pow2')(48)).toThrow(/Nat past 2\^48/);
    expect(getExportFn(safeMod, 'pow_n')(1, 1_000_000)).toBe(1);
    expect(getExportFn(safeMod, 'pow_n')(0, 1_000_000)).toBe(0);
    expect(() => getExportFn(safeMod, 'pow_n')(3, 31)).toThrow(/Nat past 2\^48/);
    expect(getExportFn(safeMod, 'shr_dyn')(1_000_000, 1_000_000)).toBe(0);
    expect(getExportFn(safeMod, 'mod4')(1_000_003)).toBe(3);
    expect(getExportFn(safeMod, 'mod3')(1_000_001)).toBe(2);
    expect(getExportFn(safeMod, 'is_even')(1_000_000)).toBe(true);
    expect(getExportFn(safeMod, 'div3')(999_999)).toBe(true);
    expect(getExportFn(safeMod, 'stride_sum')(100_000, 2, 3, 10)).toBe(10 + 100_000 * 2 + (3 * 100_000 * 99_999) / 2);

    expect(getExportFn(u32Mod, 'pow2')(31)).toBe(0x8000_0000);
    expect(getExportFn(u32Mod, 'pow2')(32)).toBe(0);
    expect(getExportFn(u32Mod, 'shr_dyn')(32, 0xffff_ffff)).toBe(0);
    expect(getExportFn(u32Mod, 'pow_n')(3, 1_000_000)).toBe(Number((3n ** 1_000_000n) & 0xffff_ffffn));

    for (let n = 0; n <= 8; n++) {
      expect(getExportFn(safeMod, 'pow2_mutant')(n)).toBe(2 ** (n + 1) - 1);
    }
    expect(getExportFn(safeMod, 'mod4_mutant')(2)).toBe(3);
    expect(getExportFn(safeMod, 'mod4_mutant')(6)).toBe(3);

    const loaded = await checkBendFile(bendPath);
    const allEm = loaded.emit({
      target: { kind: 'all', stem: 'exp_periodic' },
      functions: ['pow2', 'pow_n', 'mod4', 'stride_sum'],
      laws: ['exp_periodic_sanity'],
    });
    if (allEm.kind !== 'all') throw new Error('expected all emission');
    expect(allEm.rust).toContain('nat_pow(');
    expect(allEm.goose).toContain('nat_pow(');

    const cEm = loaded.emit({
      target: { kind: 'c-module', modelName: 'exp_periodic.bend', flags: [], prefix: 'exp_p' },
      functions: ['pow2', 'pow_n', 'mod4', 'stride_sum'],
      laws: ['exp_periodic_sanity'],
    });
    if (cEm.kind !== 'c-module') throw new Error('expected c-module emission');
    expect(cEm.source).toContain('bend_nat_pow(');

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'exp_periodic.u32.ll');
      const sc = spawnSync(
        scriptc,
        ['build', u32Path, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
    }
  });
});

test('k-Bool decision-tree lazy-mux inlining, universal list_append lowering, and destination-passing TRMC eliminate O(N) eager traversals and stack frames', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'bitmosaic_lanes.bend');
    const stsPath = join(dir, 'bitmosaic_lanes.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def eq_n(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n 0n:',
        '      True{}',
        '    case 0n 1n+_:',
        '      False{}',
        '    case 1n+_ 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      eq_n(p, q)',
        '',
        'def lt_n(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case _ 0n:',
        '      False{}',
        '    case 0n 1n+_:',
        '      True{}',
        '    case 1n+p 1n+q:',
        '      lt_n(p, q)',
        '',
        'def contains_step(+eq: Bool, +past: Bool, +rest: Bool) -> Bool:',
        '  match eq:',
        '    case True{}:',
        '      True{}',
        '    case False{}:',
        '      match past:',
        '        case True{}:',
        '          False{}',
        '        case False{}:',
        '          rest',
        '',
        'def contains_asc(+xs: +List<Nat>, +target: Nat) -> Bool:',
        '  match xs:',
        '    case []:',
        '      False{}',
        '    case +h<>+t:',
        '      contains_step(eq_n(h, target), lt_n(target, h), contains_asc(t, target))',
        '',
        'def insert_at(+v: Nat, +h: Nat, +t: +List<Nat>, +lt: Bool, +eq: Bool, rec: +List<Nat>) -> +List<Nat>:',
        '  match lt:',
        '    case True{}:',
        '      v<>h<>t',
        '    case False{}:',
        '      match eq:',
        '        case True{}:',
        '          h<>t',
        '        case False{}:',
        '          h<>rec',
        '',
        'def insert_sorted(+xs: +List<Nat>, +v: Nat) -> +List<Nat>:',
        '  match xs:',
        '    case []:',
        '      [v]',
        '    case +h<>+t:',
        '      insert_at(v, h, t, lt_n(v, h), eq_n(v, h), insert_sorted(t, v))',
        '',
        'def remove_at(+h: Nat, +eq: Bool, rec: +List<Nat>) -> +List<Nat>:',
        '  match eq:',
        '    case True{}:',
        '      rec',
        '    case False{}:',
        '      h<>rec',
        '',
        'def remove_all(+xs: +List<Nat>, +v: Nat) -> +List<Nat>:',
        '  match xs:',
        '    case []:',
        '      []',
        '    case +h<>+t:',
        '      remove_at(h, eq_n(h, v), remove_all(t, v))',
        '',
        'def app(+a: +List<Nat>, +b: +List<Nat>) -> +List<Nat>:',
        '  match a:',
        '    case []:',
        '      b',
        '    case +h<>+t:',
        '      h<>app(t, b)',
        '',
        'law lanes_sanity:',
        '  {contains_asc(remove_all(insert_sorted(app([1n], [3n]), 2n), 9n), 2n) == True{} : Bool}',
        '',
        'def lanes_sanity():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    await run([
      bendPath,
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsPath,
      '--fns',
      'contains_asc,insert_sorted,remove_all,app',
      '--laws',
      'lanes_sanity',
    ]);

    const stsSrc = readFileSync(stsPath, 'utf8');
    const containsBody = stsSrc.split('export function contains_asc(')[1]?.split('\n}\n')[0] ?? '';
    expect(containsBody).toContain('tail: for (;;)');
    expect(containsBody).not.toContain('contains_asc(');
    expect(containsBody).not.toContain('contains_step(');

    const insertBody = stsSrc.split('export function insert_sorted(')[1]?.split('\n}\n')[0] ?? '';
    expect(insertBody).toContain('__trmc_head');
    expect(insertBody).not.toContain('insert_sorted(');
    const removeBody = stsSrc.split('export function remove_all(')[1]?.split('\n}\n')[0] ?? '';
    expect(removeBody).toContain('__trmc_head');
    expect(removeBody).not.toContain('remove_all(');

    const appBody = stsSrc.split('export function app(')[1]?.split('\n}\n')[0] ?? '';
    expect(appBody).toContain('return list_append_');
    expect(stsSrc).not.toContain('const heads:');

    const mod: unknown = await import(stsPath);
    const containsAsc = getExportFn(mod, 'contains_asc');
    const insertSorted = getExportFn(mod, 'insert_sorted');
    const removeAll = getExportFn(mod, 'remove_all');
    const appFn = getExportFn(mod, 'app');

    interface NatCons {
      readonly $: 'Con';
      readonly head: number;
      readonly tail: NatList;
    }
    type NatList = { readonly $: 'Nil' } | NatCons;
    let bigAsc: NatList = { $: 'Nil' };
    for (let i = 50_000; i >= 1; i--) {
      bigAsc = { $: 'Con', head: i * 2, tail: bigAsc };
    }

    expect(containsAsc(bigAsc, 2)).toBe(true);
    expect(containsAsc(bigAsc, 1)).toBe(false);
    expect(containsAsc(bigAsc, 100_000)).toBe(true);
    expect(containsAsc(bigAsc, 100_001)).toBe(false);

    const headInserted = insertSorted(bigAsc, 1);
    if (typeof headInserted !== 'object' || headInserted === null || Reflect.get(headInserted, '$') !== 'Con') {
      throw new Error('expected Cons');
    }
    expect(Reflect.get(headInserted, 'head')).toBe(1);
    const nextNode: unknown = Reflect.get(headInserted, 'tail');
    if (typeof nextNode !== 'object' || nextNode === null) throw new Error('expected next Con');
    expect(Reflect.get(nextNode, 'head')).toBe(2);
    if (bigAsc.$ !== 'Con') throw new Error('expected bigAsc Con');
    expect(Reflect.get(nextNode, 'tail')).toBe(bigAsc.tail);

    const tailInserted = insertSorted(bigAsc, 100_002);
    expect(containsAsc(tailInserted, 100_002)).toBe(true);

    const afterRemove = removeAll(tailInserted, 100_002);
    expect(containsAsc(afterRemove, 100_002)).toBe(false);
    expect(containsAsc(afterRemove, 100_000)).toBe(true);

    expect(appFn({ $: 'Nil' }, bigAsc)).toBe(bigAsc);
    const smallPrefix: NatList = { $: 'Con', head: 0, tail: { $: 'Nil' } };
    const appended = appFn(smallPrefix, bigAsc);
    if (typeof appended !== 'object' || appended === null || Reflect.get(appended, '$') !== 'Con') {
      throw new Error('expected Cons');
    }
    expect(Reflect.get(appended, 'head')).toBe(0);
    expect(Reflect.get(appended, 'tail')).toBe(bigAsc);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'bitmosaic_lanes.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
    }
  });
});

test('folds k-step Peano ceil/floor quotients, affine mod, and fuel-halving bit_len/log2 while failing closed on mutants', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'kstep_and_log.bend');
    const stsU32Path = join(dir, 'kstep_and_log_u32.sts.ts');
    const stsF64Path = join(dir, 'kstep_and_log_f64.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def half(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      0n',
        '    case 2n+r:',
        '      1n+half(r)',
        '',
        'def ceil_div_4(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      1n',
        '    case 2n:',
        '      1n',
        '    case 3n:',
        '      1n',
        '    case 4n+r:',
        '      1n+ceil_div_4(r)',
        '',
        'def ceil_div_5(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      1n',
        '    case 2n:',
        '      1n',
        '    case 3n:',
        '      1n',
        '    case 4n:',
        '      1n',
        '    case 5n+r:',
        '      1n+ceil_div_5(r)',
        '',
        'def affine_mod_4(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      3n',
        '    case 1n:',
        '      5n',
        '    case 2n:',
        '      7n',
        '    case 3n:',
        '      9n',
        '    case 4n+r:',
        '      affine_mod_4(r)',
        '',
        'def inv_mod_4(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      3n',
        '    case 1n:',
        '      2n',
        '    case 2n:',
        '      1n',
        '    case 3n:',
        '      0n',
        '    case 4n+r:',
        '      inv_mod_4(r)',
        '',
        'def msb_go(+fuel: Nat, +n: Nat) -> Nat:',
        '  match fuel:',
        '    case 0n:',
        '      0n',
        '    case 1n+f:',
        '      match n:',
        '        case 0n:',
        '          0n',
        '        case 1n+p:',
        '          1n+msb_go(f, half(1n+p))',
        '',
        'def msb_width(+n: Nat) -> Nat:',
        '  msb_go(n, n)',
        '',
        'def lg_go(+fuel: Nat, +n: Nat) -> Nat:',
        '  match fuel:',
        '    case 0n:',
        '      0n',
        '    case 1n+f:',
        '      match n:',
        '        case 0n:',
        '          0n',
        '        case 1n:',
        '          0n',
        '        case 2n+p:',
        '          1n+lg_go(f, 1n+half(p))',
        '',
        'def floor_lg(+n: Nat) -> Nat:',
        '  lg_go(n, n)',
        '',
        'def mutant_capped_width(+n: Nat) -> Nat:',
        '  msb_go(5n, n)',
        '',
        'def mutant_zigzag_4(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n:',
        '      1n',
        '    case 2n:',
        '      0n',
        '    case 3n:',
        '      1n',
        '    case 4n+r:',
        '      1n+mutant_zigzag_4(r)',
        '',
        'law kstep_sanity:',
        '  {(ceil_div_4(5n), ceil_div_5(6n), affine_mod_4(6n), inv_mod_4(5n), msb_width(8n), floor_lg(8n), mutant_capped_width(64n), mutant_zigzag_4(6n)) == (2n, 2n, 7n, 2n, 4n, 3n, 5n, 1n) : Nat & Nat & Nat & Nat & Nat & Nat & Nat & Nat}',
        '',
        'def kstep_sanity():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    const fnsArg =
      'ceil_div_4,ceil_div_5,affine_mod_4,inv_mod_4,msb_width,floor_lg,mutant_capped_width,mutant_zigzag_4';
    await run([
      bendPath,
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsU32Path,
      '--fns',
      fnsArg,
      '--laws',
      'kstep_sanity',
    ]);
    await run([bendPath, '--proven-kernel', '--sts-module', stsF64Path, '--fns', fnsArg, '--laws', 'kstep_sanity']);

    const u32Src = readFileSync(stsU32Path, 'utf8');
    const msbBody = u32Src.split('export function msb_width(')[1]?.split('\n}\n')[0] ?? '';
    expect(msbBody).toContain('Math.clz32');
    expect(msbBody).not.toContain('msb_go');
    const lgBody = u32Src.split('export function floor_lg(')[1]?.split('\n}\n')[0] ?? '';
    expect(lgBody).toContain('Math.clz32');
    expect(lgBody).not.toContain('lg_go');
    const ceil4Body = u32Src.split('export function ceil_div_4(')[1]?.split('\n}\n')[0] ?? '';
    expect(ceil4Body).toContain('>>> 2');
    expect(ceil4Body).not.toContain('ceil_div_4(');

    const u32Mod: unknown = await import(stsU32Path);
    const f64Mod: unknown = await import(stsF64Path);
    const ceil4U32 = getExportFn(u32Mod, 'ceil_div_4');
    const ceil5U32 = getExportFn(u32Mod, 'ceil_div_5');
    const affMod4U32 = getExportFn(u32Mod, 'affine_mod_4');
    const invMod4U32 = getExportFn(u32Mod, 'inv_mod_4');
    const msbU32 = getExportFn(u32Mod, 'msb_width');
    const lgU32 = getExportFn(u32Mod, 'floor_lg');
    const mutCapped = getExportFn(u32Mod, 'mutant_capped_width');
    const mutZigzag = getExportFn(u32Mod, 'mutant_zigzag_4');
    const msbF64 = getExportFn(f64Mod, 'msb_width');
    const lgF64 = getExportFn(f64Mod, 'floor_lg');
    const ceil4F64 = getExportFn(f64Mod, 'ceil_div_4');

    for (let n = 0; n <= 96; n++) {
      const wantCeil4 = Math.ceil(n / 4);
      const wantCeil5 = Math.ceil(n / 5);
      const wantAff = 3 + 2 * (n % 4);
      const wantInv = 3 - (n % 4);
      const wantMsb = n === 0 ? 0 : Math.floor(Math.log2(n)) + 1;
      const wantLg = n <= 1 ? 0 : Math.floor(Math.log2(n));
      expect(ceil4U32(n)).toBe(wantCeil4);
      expect(ceil4F64(n)).toBe(wantCeil4);
      expect(ceil5U32(n)).toBe(wantCeil5);
      expect(affMod4U32(n)).toBe(wantAff);
      expect(invMod4U32(n)).toBe(wantInv);
      expect(msbU32(n)).toBe(wantMsb);
      expect(msbF64(n)).toBe(wantMsb);
      expect(lgU32(n)).toBe(wantLg);
      expect(lgF64(n)).toBe(wantLg);
    }

    expect(msbU32(1_000_000_000)).toBe(30);
    expect(lgU32(1_000_000_000)).toBe(29);
    expect(msbF64(2 ** 47 - 1)).toBe(47);
    expect(msbF64(2 ** 47)).toBe(48);
    expect(lgF64(2 ** 47)).toBe(47);
    expect(ceil4U32(1_000_001)).toBe(250_001);

    expect(mutCapped(64)).toBe(5);
    expect(mutCapped(4)).toBe(3);
    expect(mutZigzag(0)).toBe(0);
    expect(mutZigzag(1)).toBe(1);
    expect(mutZigzag(2)).toBe(0);
    expect(mutZigzag(6)).toBe(1);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const pureStsPath = join(dir, 'kstep_pure.sts.ts');
      await run([
        bendPath,
        '--proven-kernel',
        '--nat-repr',
        'u32',
        '--sts-module',
        pureStsPath,
        '--fns',
        'ceil_div_4,ceil_div_5,affine_mod_4,inv_mod_4,msb_width,floor_lg',
        '--laws',
        'kstep_sanity',
      ]);
      const llPath = join(dir, 'kstep_pure.ll');
      const sc = spawnSync(
        scriptc,
        ['build', pureStsPath, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
    }
  });
});

test('promotes ADT-wrapped additive tail recurrences (rank_if_present) and Record-Field TRMC (rel_cons) to O(1)-stack loops', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'adt_and_record_trmc.bend');
    const stsPath = join(dir, 'adt_and_record_trmc.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'type RankHit is Data:',
        '  Miss{}',
        '  Hit{rank: Nat}',
        '',
        'type RelOut is Data:',
        '  RelOut{found: Bool, left_free: Nat, items: +List<Nat>}',
        '',
        'def eq_n(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n 0n:',
        '      True{}',
        '    case 0n 1n+q:',
        '      False{}',
        '    case 1n+p 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      eq_n(p, q)',
        '',
        'def lt_n(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n 0n:',
        '      False{}',
        '    case 0n 1n+q:',
        '      True{}',
        '    case 1n+p 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      lt_n(p, q)',
        '',
        'def bump_hit(+m: RankHit) -> RankHit:',
        '  match m:',
        '    case Miss{}:',
        '      Miss{}',
        '    case Hit{r}:',
        '      Hit{1n+r}',
        '',
        'def rip_step(+e: Bool, +l: Bool, rest: RankHit) -> RankHit:',
        '  match e:',
        '    case True{}:',
        '      Hit{0n}',
        '    case False{}:',
        '      match l:',
        '        case True{}:',
        '          bump_hit(rest)',
        '        case False{}:',
        '          Miss{}',
        '',
        'def rank_if_present(+xs: +List<Nat>, +v: Nat) -> RankHit:',
        '  match xs:',
        '    case []:',
        '      Miss{}',
        '    case +x<>+t:',
        '      rip_step(eq_n(x, v), lt_n(x, v), rank_if_present(t, v))',
        '',
        'def bad_bump(+m: RankHit) -> RankHit:',
        '  match m:',
        '    case Miss{}:',
        '      Hit{0n}',
        '    case Hit{r}:',
        '      Hit{1n+r}',
        '',
        'def bad_rank(+xs: +List<Nat>) -> RankHit:',
        '  match xs:',
        '    case []:',
        '      Miss{}',
        '    case +x<>+t:',
        '      bad_bump(bad_rank(t))',
        '',
        'def rel_cons(+h: Nat, +r: RelOut) -> RelOut:',
        '  match r:',
        '    case RelOut{found, left_free, items}:',
        '      RelOut{found, left_free, h<>items}',
        '',
        'def rel_step(+hit: Bool, +skip: Bool, +h: Nat, +free: Nat, +t: +List<Nat>, keep_rest: RelOut, skip_rest: RelOut) -> RelOut:',
        '  match hit:',
        '    case True{}:',
        '      RelOut{True{}, 1n+free, t}',
        '    case False{}:',
        '      match skip:',
        '        case True{}:',
        '          skip_rest',
        '        case False{}:',
        '          rel_cons(h, keep_rest)',
        '',
        'def release_and_compact(+target: Nat, +drop_val: Nat, +free: Nat, +xs: +List<Nat>) -> RelOut:',
        '  match xs:',
        '    case []:',
        '      RelOut{False{}, free, []}',
        '    case +h<>+t:',
        '      rel_step(',
        '        eq_n(h, target),',
        '        eq_n(h, drop_val),',
        '        h,',
        '        free,',
        '        t,',
        '        release_and_compact(target, drop_val, free, t),',
        '        release_and_compact(target, drop_val, free, t))',
        '',
        'law trmc_adt_sanity:',
        '  {(rank_if_present([2n, 4n, 6n], 6n), rank_if_present([2n, 4n, 6n], 5n), bad_rank([9n]), release_and_compact(6n, 4n, 10n, [2n, 4n, 6n, 8n])) == (Hit{2n}, Miss{}, Hit{0n}, RelOut{True{}, 11n, [2n, 8n]}) : RankHit & RankHit & RankHit & RelOut}',
        '',
        'def trmc_adt_sanity():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    await run([
      bendPath,
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsPath,
      '--fns',
      'rank_if_present,bad_rank,release_and_compact',
      '--laws',
      'trmc_adt_sanity',
    ]);

    const stsSrc = readFileSync(stsPath, 'utf8');
    const ripBody = stsSrc.split('export function rank_if_present(')[1]?.split('\n}\n')[0] ?? '';
    expect(ripBody).toContain('let __acc__');
    expect(ripBody).toContain('tail: for (;;)');
    expect(ripBody).not.toContain('bump_hit(');
    expect(ripBody).not.toContain('rank_if_present(');
    expect(stsSrc).not.toContain('function bump_hit(');

    const relBody = stsSrc.split('export function release_and_compact(')[1]?.split('\n}\n')[0] ?? '';
    expect(relBody).toContain('__trmc_head');
    expect(relBody).toContain('__trmc_last');
    expect(relBody).toContain('tail: for (;;)');
    expect(relBody).not.toContain('rel_cons(');
    expect(relBody).not.toContain('release_and_compact(');
    expect(stsSrc).not.toContain('function rel_cons(');

    const badBody = stsSrc.split('export function bad_rank(')[1]?.split('\n}\n')[0] ?? '';
    expect(badBody).not.toContain('let __acc__');

    const mod: unknown = await import(stsPath);
    const rankIfPresent = getExportFn(mod, 'rank_if_present');
    const badRank = getExportFn(mod, 'bad_rank');
    const relCompact = getExportFn(mod, 'release_and_compact');

    expect(badRank({ $: 'Nil' })).toEqual({ $: 'Miss' });
    expect(badRank({ $: 'Con', head: 1, tail: { $: 'Nil' } })).toEqual({ $: 'Hit', rank: 0 });
    expect(badRank({ $: 'Con', head: 1, tail: { $: 'Con', head: 2, tail: { $: 'Nil' } } })).toEqual({
      $: 'Hit',
      rank: 1,
    });

    type NatList = { readonly $: 'Nil' } | { readonly $: 'Con'; readonly head: number; readonly tail: NatList };
    let big: NatList = { $: 'Nil' };
    for (let i = 100_000; i >= 1; i--) {
      big = { $: 'Con', head: i * 2, tail: big };
    }
    expect(rankIfPresent(big, 200_000)).toEqual({ $: 'Hit', rank: 99_999 });
    expect(rankIfPresent(big, 199_999)).toEqual({ $: 'Miss' });
    expect(rankIfPresent(big, 200_002)).toEqual({ $: 'Miss' });

    const relOut = asObject(relCompact(200_000, 4, 7, big), 'RelOut');
    expect(Reflect.get(relOut, 'found')).toBe(true);
    expect(Reflect.get(relOut, 'left_free')).toBe(8);
    let keptCount = 0;
    const firstTwo: number[] = [];
    let curNode = asObject(Reflect.get(relOut, 'items'), 'RelOut.items');
    while (Reflect.get(curNode, '$') === 'Con') {
      if (firstTwo.length < 2) firstTwo.push(Number(Reflect.get(curNode, 'head')));
      keptCount += 1;
      curNode = asObject(Reflect.get(curNode, 'tail'), 'RelOut.items.tail');
    }
    expect(firstTwo).toEqual([2, 6]);
    expect(keptCount).toBe(99_998);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const pureStsPath = join(dir, 'adt_record_trmc_pure.sts.ts');
      await run([
        bendPath,
        '--proven-kernel',
        '--nat-repr',
        'u32',
        '--sts-module',
        pureStsPath,
        '--fns',
        'rank_if_present,release_and_compact',
        '--laws',
        'trmc_adt_sanity',
      ]);
      const llPath = join(dir, 'adt_record_trmc_pure.ll');
      const sc = spawnSync(
        scriptc,
        ['build', pureStsPath, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
    }
  });
});

test('folds affine-exponential (ones_mask / geom), degree-3 (sum_sq / tetra), and lazy Nat-coalescing (first) across u32, Safe-Nat, and scriptc', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave4_poly_geom.bend');
    const stsU32Path = join(dir, 'wave4_poly_geom_u32.sts.ts');
    const stsSafePath = join(dir, 'wave4_poly_geom_safe.sts.ts');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'def add(+a: Nat, +b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+p:',
        '      1n+add(p, b)',
        '',
        'def mul(+a: Nat, +b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      add(b, mul(p, b))',
        '',
        'def tri(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      add(p, tri(p))',
        '',
        '# Tree-recursive O(2^n) ones_mask(n) = 2^n - 1 -> O(1) shift-mask',
        'def ones_mask(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      1n+add(ones_mask(p), ones_mask(p))',
        '',
        '# Affine base-3 recurrence: f(0) = 2, f(1+p) = 5 + 3*f(p) = 2*3^n + 5*geom(3, n)',
        'def affine_pow3(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      2n',
        '    case 1n+p:',
        '      add(5n, mul(3n, affine_pow3(p)))',
        '',
        '# Degree-3 sum of squares: sum_{i=0}^{n-1} i^2 = (n-1)n(2n-1)/6',
        'def sum_sq(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      add(mul(p, p), sum_sq(p))',
        '',
        '# Degree-3 tetrahedral sum: sum_{i=0}^{n-1} tri(1+i) = (n-1)n(n+1)/6',
        'def tetra(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      0n',
        '    case 1n+p:',
        '      add(tri(1n+p), tetra(p))',
        '',
        '# Negative mutant: mixed p + 2*self(p) is NOT pure affine-exponential -> must stay unfolded',
        'def mutant_mixed_exp(+n: Nat) -> Nat:',
        '  match n:',
        '    case 0n:',
        '      1n',
        '    case 1n+p:',
        '      add(p, add(mutant_mixed_exp(p), mutant_mixed_exp(p)))',
        '',
        '# Lazy Nat Zero/Succ coalescing (as in subtype_routes.bend)',
        'def first(+a: Nat, b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+x:',
        '      1n+x',
        '',
        'def eq_nat(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n 0n:',
        '      True{}',
        '    case 0n 1n+q:',
        '      False{}',
        '    case 1n+p 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      eq_nat(p, q)',
        '',
        'def pick_nat(+b: Bool, x: Nat, y: Nat) -> Nat:',
        '  match b:',
        '    case True{}:',
        '      x',
        '    case False{}:',
        '      y',
        '',
        'def find_match(+xs: +List<Nat>, +target: Nat) -> Nat:',
        '  match xs:',
        '    case Nil{}:',
        '      0n',
        '    case Con{h, t}:',
        '      first(pick_nat(eq_nat(h, target), 1n+h, 0n), find_match(t, target))',
        '',
        'law wave4_poly_geom_sanity:',
        '  {(ones_mask(4n), affine_pow3(2n), sum_sq(5n), tetra(5n), mutant_mixed_exp(3n), find_match([3n, 7n, 9n], 7n)) == (15n, 38n, 30n, 20n, 12n, 8n) : Nat & Nat & Nat & Nat & Nat & Nat}',
        '',
        'def wave4_poly_geom_sanity():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    await run([
      bendPath,
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsU32Path,
      '--fns',
      'ones_mask,affine_pow3,sum_sq,tetra,mutant_mixed_exp,find_match',
      '--laws',
      'wave4_poly_geom_sanity',
    ]);
    await run([
      bendPath,
      '--proven-kernel',
      '--sts-module',
      stsSafePath,
      '--fns',
      'ones_mask,affine_pow3,sum_sq,tetra,mutant_mixed_exp',
      '--laws',
      'wave4_poly_geom_sanity',
    ]);

    const u32Src = readFileSync(stsU32Path, 'utf8');
    const onesBody = u32Src.split('export function ones_mask(')[1]?.split('\n}\n')[0] ?? '';
    expect(onesBody).not.toContain('ones_mask(');
    expect(onesBody).toContain('4294967295');

    const sumSqBody = u32Src.split('export function sum_sq(')[1]?.split('\n}\n')[0] ?? '';
    expect(sumSqBody).toContain('nat_sum_sq(');
    expect(sumSqBody).not.toMatch(/\bsum_sq\(/);

    const tetraBody = u32Src.split('export function tetra(')[1]?.split('\n}\n')[0] ?? '';
    expect(tetraBody).toContain('nat_tetra(');
    expect(tetraBody).not.toMatch(/\btetra\(/);

    const mutBody = u32Src.split('export function mutant_mixed_exp(')[1]?.split('\n}\n')[0] ?? '';
    expect(mutBody).toContain('mutant_mixed_exp(');

    const findBody = u32Src.split('export function find_match(')[1]?.split('\n}\n')[0] ?? '';
    expect(findBody).toContain('tail: for (;;)');
    expect(findBody).not.toContain('first(');
    expect(findBody).not.toContain('find_match(');

    const u32Mod: unknown = await import(stsU32Path);
    const onesU32 = getExportFn(u32Mod, 'ones_mask');
    const aff3U32 = getExportFn(u32Mod, 'affine_pow3');
    const sumSqU32 = getExportFn(u32Mod, 'sum_sq');
    const tetraU32 = getExportFn(u32Mod, 'tetra');
    const mutU32 = getExportFn(u32Mod, 'mutant_mixed_exp');
    const findMatch = getExportFn(u32Mod, 'find_match');

    for (let n = 0; n <= 31; n++) {
      expect(onesU32(n)).toBe(n === 0 ? 0 : (2 ** n - 1) >>> 0);
    }
    expect(onesU32(32)).toBe(0xffffffff);
    expect(onesU32(1_000_000_000)).toBe(0xffffffff);

    let refAff = 2n;
    for (let n = 0; n <= 40; n++) {
      expect(aff3U32(n)).toBe(Number(refAff & 0xffffffffn));
      refAff = 5n + 3n * refAff;
    }

    for (const n of [0, 1, 2, 3, 17, 64, 1_000, 1_000_000, 0xffffffff]) {
      const bn = BigInt(n);
      const wantSq = n <= 1 ? 0 : Number((((bn - 1n) * bn * (2n * bn - 1n)) / 6n) & 0xffffffffn);
      const wantTet = n <= 1 ? 0 : Number((((bn - 1n) * bn * (bn + 1n)) / 6n) & 0xffffffffn);
      expect(sumSqU32(n)).toBe(wantSq);
      expect(tetraU32(n)).toBe(wantTet);
    }
    expect(mutU32(0)).toBe(1);
    expect(mutU32(4)).toBe(27);

    type NatList = { readonly $: 'Nil' } | { readonly $: 'Con'; readonly head: number; readonly tail: NatList };
    let bigList: NatList = { $: 'Nil' };
    for (let i = 100_000; i >= 1; i--) {
      bigList = { $: 'Con', head: i, tail: bigList };
    }
    expect(findMatch(bigList, 1)).toBe(2);
    expect(findMatch(bigList, 100_000)).toBe(100_001);
    expect(findMatch(bigList, 999_999)).toBe(0);

    const safeMod: unknown = await import(stsSafePath);
    const onesSafe = getExportFn(safeMod, 'ones_mask');
    const sumSqSafe = getExportFn(safeMod, 'sum_sq');
    const tetraSafe = getExportFn(safeMod, 'tetra');

    expect(onesSafe(0)).toBe(0);
    expect(onesSafe(48)).toBe(281474976710655);
    expect(() => onesSafe(49)).toThrow('Nat past 2^48');

    expect(sumSqSafe(94519)).toBe(281468116961859);
    expect(() => sumSqSafe(94520)).toThrow('Nat past 2^48');

    expect(tetraSafe(119086)).toBe(281469196481495);
    expect(() => tetraSafe(119087)).toThrow('Nat past 2^48');

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const pureStsPath = join(dir, 'wave4_poly_geom_pure.sts.ts');
      await run([
        bendPath,
        '--proven-kernel',
        '--nat-repr',
        'u32',
        '--sts-module',
        pureStsPath,
        '--fns',
        'ones_mask,affine_pow3,sum_sq,tetra,find_match',
        '--laws',
        'wave4_poly_geom_sanity',
      ]);
      const llPath = join(dir, 'wave4_poly_geom_pure.ll');
      const sc = spawnSync(
        scriptc,
        ['build', pureStsPath, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
    }
  });
});

test('compiles TRMA (append & diff-list prefix builders), multi-field Record-TRMC, and Option-TRMC to zero-recursion loops at N=100,000', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave4_trma_product.bend');
    const stsPath = join(dir, 'wave4_trma_product.sts.ts');
    const rsPath = join(dir, 'wave4_trma_product.rs');
    writeFileSync(
      bendPath,
      [
        'import Base',
        '',
        'type Group is Data:',
        '  Group{items: +List<Nat>}',
        '',
        'type Found is Data:',
        '  Nothing{}',
        '  Named{path: +List<Nat>}',
        '',
        'type Ev is Data:',
        '  Ev{keep: +List<Nat>, evicted_count: Nat, evicted: +List<Nat>}',
        '',
        'def add(+a: Nat, +b: Nat) -> Nat:',
        '  match a:',
        '    case 0n:',
        '      b',
        '    case 1n+p:',
        '      1n+add(p, b)',
        '',
        'def le(+a: Nat, +b: Nat) -> Bool:',
        '  match a b:',
        '    case 0n _:',
        '      True{}',
        '    case 1n+p 0n:',
        '      False{}',
        '    case 1n+p 1n+q:',
        '      le(p, q)',
        '',
        'def cat(+xs: +List<Nat>, +ys: +List<Nat>) -> +List<Nat>:',
        '  match xs:',
        '    case Nil{}:',
        '      ys',
        '    case Con{h, t}:',
        '      Con{h, cat(t, ys)}',
        '',
        'def flatten_cat(+gs: +List<Group>) -> +List<Nat>:',
        '  match gs:',
        '    case Nil{}:',
        '      Nil{}',
        '    case Con{g, tail}:',
        '      match g:',
        '        case Group{items}:',
        '          cat(items, flatten_cat(tail))',
        '',
        'def keep_if(+cond: Bool, +h: Nat, +rest: +List<Nat>) -> +List<Nat>:',
        '  match cond:',
        '    case True{}:',
        '      Con{h, rest}',
        '    case False{}:',
        '      rest',
        '',
        'def keep_ge_into(+xs: +List<Nat>, +bound: Nat, +rest: +List<Nat>) -> +List<Nat>:',
        '  match xs:',
        '    case Nil{}:',
        '      rest',
        '    case Con{h, t}:',
        '      keep_if(le(bound, h), h, keep_ge_into(t, bound, rest))',
        '',
        'def blockers_like(+gs: +List<Group>, +bound: Nat) -> +List<Nat>:',
        '  match gs:',
        '    case Nil{}:',
        '      Nil{}',
        '    case Con{g, tail}:',
        '      match g:',
        '        case Group{items}:',
        '          keep_ge_into(items, bound, blockers_like(tail, bound))',
        '',
        'def pre_found(+h: Nat, +f: Found) -> Found:',
        '  match f:',
        '    case Nothing{}:',
        '      Nothing{}',
        '    case Named{p}:',
        '      Named{Con{h, p}}',
        '',
        'def prefix_until_zero(+xs: +List<Nat>) -> Found:',
        '  match xs:',
        '    case Nil{}:',
        '      Nothing{}',
        '    case Con{h, t}:',
        '      match h:',
        '        case 0n:',
        '          Named{Nil{}}',
        '        case 1n+p:',
        '          pre_found(1n+p, prefix_until_zero(t))',
        '',
        'def ev_keep(+e: Ev) -> +List<Nat>:',
        '  match e:',
        '    case Ev{k, c, x}:',
        '      k',
        '',
        'def ev_count(+e: Ev) -> Nat:',
        '  match e:',
        '    case Ev{k, c, x}:',
        '      c',
        '',
        'def ev_fx(+e: Ev) -> +List<Nat>:',
        '  match e:',
        '    case Ev{k, c, x}:',
        '      x',
        '',
        'def evict_if(+h: Nat, +r: Ev, +cond: Bool) -> Ev:',
        '  match cond:',
        '    case True{}:',
        '      Ev{ev_keep(r), add(ev_count(r), 1n), Con{h, ev_fx(r)}}',
        '    case False{}:',
        '      Ev{Con{h, ev_keep(r)}, ev_count(r), ev_fx(r)}',
        '',
        'def partition_evict(+xs: +List<Nat>, +bound: Nat) -> Ev:',
        '  match xs:',
        '    case Nil{}:',
        '      Ev{Nil{}, 0n, Nil{}}',
        '    case Con{h, t}:',
        '      evict_if(h, partition_evict(t, bound), le(bound, h))',
        '',
        'law wave4_trma_sanity:',
        '  {(flatten_cat([Group{[1n, 2n]}, Group{[3n]}]), blockers_like([Group{[1n, 5n]}, Group{[6n, 2n]}], 4n), prefix_until_zero([3n, 4n, 0n, 9n]), prefix_until_zero([3n, 4n]), partition_evict([1n, 5n, 2n, 6n], 4n)) == ([1n, 2n, 3n], [5n, 6n], Named{[3n, 4n]}, Nothing{}, Ev{[1n, 2n], 2n, [5n, 6n]}) : +List<Nat> & +List<Nat> & Found & Found & Ev}',
        '',
        'def wave4_trma_sanity():',
        '  {==}',
        '',
      ].join('\n'),
      'utf8',
    );

    await run([
      bendPath,
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsPath,
      '--fns',
      'flatten_cat,blockers_like,prefix_until_zero,partition_evict',
      '--laws',
      'wave4_trma_sanity',
    ]);
    await run([
      bendPath,
      '--rust-module',
      rsPath,
      '--fns',
      'flatten_cat,blockers_like,prefix_until_zero,partition_evict',
      '--laws',
      'wave4_trma_sanity',
    ]);

    const stsSrc = readFileSync(stsPath, 'utf8');
    const rsSrc = readFileSync(rsPath, 'utf8');
    for (const fnName of ['flatten_cat', 'blockers_like', 'prefix_until_zero', 'partition_evict']) {
      const stsFn = stsSrc.split(`export function ${fnName}(`)[1]?.split('\n}\n')[0] ?? '';
      expect(stsFn).toContain('tail: for (;;)');
      expect(stsFn).not.toContain(`${fnName}(`);

      const rsFn = rsSrc.split(`pub fn ${fnName}(`)[1]?.split('\n}\n')[0] ?? '';
      expect(rsFn).toContain('loop {');
      expect(rsFn).not.toContain(`${fnName}(`);
    }

    const mod: unknown = await import(stsPath);
    const flattenCat = getExportFn(mod, 'flatten_cat');
    const blockersLike = getExportFn(mod, 'blockers_like');
    const prefixUntilZero = getExportFn(mod, 'prefix_until_zero');
    const partitionEvict = getExportFn(mod, 'partition_evict');

    type NatList = { readonly $: 'Nil' } | { readonly $: 'Con'; readonly head: number; readonly tail: NatList };
    type GroupVal = { readonly $: 'Group'; readonly items: NatList };
    type GroupList = { readonly $: 'Nil' } | { readonly $: 'Con'; readonly head: GroupVal; readonly tail: GroupList };

    const sharedItems: NatList = { $: 'Con', head: 10, tail: { $: 'Con', head: 2, tail: { $: 'Nil' } } };
    let groups: GroupList = { $: 'Nil' };
    for (let i = 0; i < 50_000; i++) {
      groups = { $: 'Con', head: { $: 'Group', items: sharedItems }, tail: groups };
    }
    const flatOut = asObject(flattenCat(groups), 'flattenCat');
    // Verify sharedItems was NOT mutated by TRMA tail-linking!
    const sharedTail = asObject(Reflect.get(asObject(Reflect.get(sharedItems, 'tail'), 't1'), 'tail'), 't2');
    expect(Reflect.get(sharedTail, '$')).toBe('Nil');

    let flatLen = 0;
    let cur: object = flatOut;
    while (Reflect.get(cur, '$') === 'Con') {
      flatLen += 1;
      cur = asObject(Reflect.get(cur, 'tail'), 'tail');
    }
    expect(flatLen).toBe(100_000);

    let blkOut: object = asObject(blockersLike(groups, 5), 'blockersLike');
    let blkLen = 0;
    while (Reflect.get(blkOut, '$') === 'Con') {
      expect(Reflect.get(blkOut, 'head')).toBe(10);
      blkLen += 1;
      blkOut = asObject(Reflect.get(blkOut, 'tail'), 'tail');
    }
    expect(blkLen).toBe(50_000);

    let nzList: NatList = { $: 'Nil' };
    let zList: NatList = { $: 'Con', head: 0, tail: { $: 'Con', head: 99, tail: { $: 'Nil' } } };
    for (let i = 100_000; i >= 1; i--) {
      nzList = { $: 'Con', head: i, tail: nzList };
      zList = { $: 'Con', head: i, tail: zList };
    }
    expect(prefixUntilZero(nzList)).toEqual({ $: 'Nothing' });
    const foundSome = asObject(prefixUntilZero(zList), 'Named');
    expect(Reflect.get(foundSome, '$')).toBe('Named');
    let pCur: object = asObject(Reflect.get(foundSome, 'path'), 'path');
    expect(Reflect.get(pCur, 'head')).toBe(1);
    let pLen = 0;
    while (Reflect.get(pCur, '$') === 'Con') {
      pLen += 1;
      pCur = asObject(Reflect.get(pCur, 'tail'), 'tail');
    }
    expect(pLen).toBe(100_000);

    const evOut = asObject(partitionEvict(nzList, 50_001), 'Ev');
    expect(Reflect.get(evOut, 'evicted_count')).toBe(50_000);
    let keepCur: object = asObject(Reflect.get(evOut, 'keep'), 'keep');
    expect(Reflect.get(keepCur, 'head')).toBe(1);
    let keepLen = 0;
    while (Reflect.get(keepCur, '$') === 'Con') {
      keepLen += 1;
      keepCur = asObject(Reflect.get(keepCur, 'tail'), 'tail');
    }
    expect(keepLen).toBe(50_000);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave4_trma_product.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
    }
  });
});

test('Wave 5: folds Peano prefix-XOR and shifted range-XOR to O(1) NoThrow<CheckFree<UInt32>> across backends and rejects mutants', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave5_prefix_xor.bend');
    const stsU32Path = join(dir, 'wave5_prefix_xor_u32.ts');
    const stsF64Path = join(dir, 'wave5_prefix_xor_f64.ts');
    const rsPath = join(dir, 'wave5_prefix_xor.rs');
    const cPath = join(dir, 'wave5_prefix_xor.c');
    writeFileSync(
      bendPath,
      `import Base

def odd(n: Nat) -> Bool:
  match n:
    case 0n:
      False{}
    case 1n+p:
      Bool.not(odd(p))

def half(n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+0n:
      0n
    case 1n+1n+p:
      1n+half(p)

def bit_of(b: Bool) -> Nat:
  match b:
    case False{}:
      0n
    case True{}:
      1n

def bit_xor_go(+k: Nat, +a: Nat, +b: Nat) -> Nat:
  match k:
    case 0n:
      0n
    case 1n+kp:
      Nat.add(bit_of(Bool.xor(odd(a), odd(b))), Nat.mul(2n, bit_xor_go(kp, half(a), half(b))))

def bit_xor(+a: Nat, +b: Nat) -> Nat:
  bit_xor_go(Nat.add(a, b), a, b)

def xor_below(+n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+p:
      bit_xor(p, xor_below(p))

def xor_upto(+n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+p:
      bit_xor(1n+p, xor_upto(p))

def xor_range(+count: Nat, +start: Nat) -> Nat:
  match count:
    case 0n:
      0n
    case 1n+p:
      bit_xor(Nat.add(start, p), xor_range(p, start))

def xor_const(n: Nat) -> Nat:
  match n:
    case 0n:
      7n
    case 1n+p:
      bit_xor(13n, xor_const(p))

def mutant_scaled_xor(+n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+p:
      bit_xor(Nat.mul(2n, p), mutant_scaled_xor(p))

law wave5_xor_sanity:
  {(xor_below(4n), xor_upto(3n), xor_range(4n, 0n), xor_const(1n), mutant_scaled_xor(3n)) == (0n, 0n, 0n, 10n, 6n) : Nat & Nat & Nat & Nat & Nat}

def wave5_xor_sanity():
  {==}
`,
      'utf8',
    );

    const fns = 'xor_below,xor_upto,xor_range,xor_const,mutant_scaled_xor';
    await run([
      bendPath,
      '--sts-module',
      stsU32Path,
      '--nat-repr',
      'u32',
      '--proven-kernel',
      '--fns',
      fns,
      '--laws',
      'wave5_xor_sanity',
    ]);
    await run([bendPath, '--sts-module', stsF64Path, '--proven-kernel', '--fns', fns, '--laws', 'wave5_xor_sanity']);
    await run([bendPath, '--rust-module', rsPath, '--proven-kernel', '--fns', fns, '--laws', 'wave5_xor_sanity']);
    await run([bendPath, '--c-module', cPath, '--proven-kernel', '--fns', fns, '--laws', 'wave5_xor_sanity']);

    const stsU32Src = readFileSync(stsU32Path, 'utf8');
    const rsSrc = readFileSync(rsPath, 'utf8');
    const cSrc = readFileSync(cPath, 'utf8');

    for (const fnName of ['xor_below', 'xor_upto', 'xor_range', 'xor_const']) {
      const fnBody = stsU32Src.split(`export function ${fnName}(`)[1]?.split('\n}\n')[0] ?? '';
      expect(fnBody).toContain('NoThrow<CheckFree<UInt32>>');
      expect(fnBody).not.toContain('tail: for (;;)');
      expect(fnBody).not.toContain(`${fnName}(`);
    }
    // Mutant scaled XOR (2*p) must NOT mis-fold to prefix_xor(n), and instead promotes cleanly to an O(1)-stack XOR loop!
    const mutBody = stsU32Src.split('export function mutant_scaled_xor(')[1]?.split('\n}\n')[0] ?? '';
    expect(mutBody).not.toContain('nat_prefix_xor');
    expect(mutBody).toContain('tail: for (;;)');

    expect(rsSrc).toContain('nat_prefix_xor');
    expect(cSrc).toContain('bend_nat_prefix_xor');

    const modU32: unknown = await import(stsU32Path);
    const modF64: unknown = await import(stsF64Path);
    const xorBelowU32 = getExportFn(modU32, 'xor_below');
    const xorUptoU32 = getExportFn(modU32, 'xor_upto');
    const xorRangeU32 = getExportFn(modU32, 'xor_range');
    const xorConstU32 = getExportFn(modU32, 'xor_const');
    const mutXorU32 = getExportFn(modU32, 'mutant_scaled_xor');
    const xorBelowF64 = getExportFn(modF64, 'xor_below');

    let running = 0;
    let runningMut = 0;
    for (let n = 0; n <= 72; n++) {
      expect(xorBelowU32(n)).toBe(running >>> 0);
      expect(xorBelowF64(n)).toBe(running);
      expect(mutXorU32(n)).toBe(runningMut >>> 0);
      expect(xorConstU32(n)).toBe((n & 1) === 0 ? 7 : 7 ^ 13);
      running ^= n;
      expect(xorUptoU32(n)).toBe(running >>> 0);
      runningMut ^= 2 * n;
    }

    for (let start = 0; start <= 19; start++) {
      let rAcc = 0;
      for (let count = 0; count <= 25; count++) {
        expect(xorRangeU32(count, start)).toBe(rAcc >>> 0);
        rAcc ^= start + count;
      }
    }

    // O(1) evaluation at n = 1,000,000,000 (10^9 mod 4 === 0 -> 0; 10^9 + 1 mod 4 === 1 -> 10^9)
    expect(xorBelowU32(1_000_000_000)).toBe(0);
    expect(xorBelowU32(1_000_000_001)).toBe(1_000_000_000);
    // Above 2^32 in Safe-Nat f64 mode: 2^40 + 1 = 1099511627777 (mod 4 === 1 -> 1099511627776)
    expect(xorBelowF64(1_099_511_627_777)).toBe(1_099_511_627_776);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave5_prefix_xor.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsU32Path, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
    }
  });
});

test('Wave 5: promotes associative/absorbent monoid right-folds with O(1) early-exit and lowers filtered Right-Fold loops without mis-reordering non-associative folds', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave5_monoid_rf.bend');
    const stsPath = join(dir, 'wave5_monoid_rf.ts');
    const rsPath = join(dir, 'wave5_monoid_rf.rs');
    writeFileSync(
      bendPath,
      `import Base

type Pick is Data:
  PNone{}
  PSome{val: Nat}

def mul_if(keep: Bool, x: U32, rest: U32) -> U32:
  match keep:
    case True{}:
      U32.mul(x, rest)
    case False{}:
      rest

def prod_kept(xs: List<U32>, +skip: U32) -> U32:
  match xs:
    case Nil{}:
      1
    case Con{+h, t}:
      mul_if(U32.is_ne(h, skip), h, prod_kept(t, skip))

def min_u32(xs: List<U32>) -> U32:
  match xs:
    case Nil{}:
      4294967295
    case Con{h, t}:
      U32.min(h, min_u32(t))

def max_u32(xs: List<U32>) -> U32:
  match xs:
    case Nil{}:
      0
    case Con{h, t}:
      U32.max(h, max_u32(t))

def band_u32(xs: List<U32>) -> U32:
  match xs:
    case Nil{}:
      4294967295
    case Con{h, t}:
      U32.and(h, band_u32(t))

def bor_u32(xs: List<U32>) -> U32:
  match xs:
    case Nil{}:
      0
    case Con{h, t}:
      U32.or(h, bor_u32(t))

def pick_lt(+x: Nat, +y: Nat, b: Bool) -> Pick:
  match b:
    case True{}:
      PSome{x}
    case False{}:
      PSome{y}

def pick_y(+x: Nat, r: Pick) -> Pick:
  match r:
    case PNone{}:
      PSome{x}
    case PSome{+y}:
      pick_lt(x, y, Nat.is_lt(x, y))

def pick_x(+x: Nat, ok: Bool, r: Pick) -> Pick:
  match ok:
    case True{}:
      pick_y(x, r)
    case False{}:
      r

def pick_min_above(xs: List<Nat>, +floor: Nat) -> Pick:
  match xs:
    case Nil{}:
      PNone{}
    case Con{+h, t}:
      pick_x(h, Nat.is_le(floor, h), pick_min_above(t, floor))

def non_assoc_sub_fold(xs: List<Nat>) -> Nat:
  match xs:
    case Nil{}:
      0n
    case Con{h, t}:
      Nat.sub(h, non_assoc_sub_fold(t))

law wave5_monoid_sanity:
  {(prod_kept([3, 99, 5], 99), min_u32([7, 2, 9]), max_u32([7, 9, 2]), band_u32([7, 3]), bor_u32([4, 1]), pick_min_above([2n, 8n, 5n], 4n), non_assoc_sub_fold([10n, 3n, 1n])) == (15, 2, 9, 3, 5, PSome{5n}, 8n) : U32 & U32 & U32 & U32 & U32 & Pick & Nat}

def wave5_monoid_sanity():
  {==}
`,
      'utf8',
    );

    const fns = 'prod_kept,min_u32,max_u32,band_u32,bor_u32,pick_min_above,non_assoc_sub_fold';
    await run([bendPath, '--sts-module', stsPath, '--proven-kernel', '--fns', fns, '--laws', 'wave5_monoid_sanity']);
    await run([bendPath, '--rust-module', rsPath, '--proven-kernel', '--fns', fns, '--laws', 'wave5_monoid_sanity']);

    const stsSrc = readFileSync(stsPath, 'utf8');
    const rsSrc = readFileSync(rsPath, 'utf8');
    for (const fnName of [
      'prod_kept',
      'min_u32',
      'max_u32',
      'band_u32',
      'bor_u32',
      'pick_min_above',
      'non_assoc_sub_fold',
    ]) {
      const stsFn = stsSrc.split(`export function ${fnName}(`)[1]?.split('\n}\n')[0] ?? '';
      expect(stsFn).toContain('tail: for (;;)');
      expect(stsFn).not.toContain(`${fnName}(`);

      const rsFn = rsSrc.split(`pub fn ${fnName}(`)[1]?.split('\n}\n')[0] ?? '';
      expect(rsFn).toContain('loop {');
      expect(rsFn).not.toContain(`${fnName}(`);
    }

    const mod: unknown = await import(stsPath);
    const prodKept = getExportFn(mod, 'prod_kept');
    const minU32 = getExportFn(mod, 'min_u32');
    const maxU32 = getExportFn(mod, 'max_u32');
    const bandU32 = getExportFn(mod, 'band_u32');
    const borU32 = getExportFn(mod, 'bor_u32');
    const pickMinAbove = getExportFn(mod, 'pick_min_above');
    const nonAssocSubFold = getExportFn(mod, 'non_assoc_sub_fold');

    type NumList = { readonly $: 'Nil' } | { readonly $: 'Con'; readonly head: number; readonly tail: NumList };
    const toList = (arr: readonly number[]): NumList => {
      let l: NumList = { $: 'Nil' };
      for (let i = arr.length - 1; i >= 0; i--) {
        l = { $: 'Con', head: arr[i] ?? 0, tail: l };
      }
      return l;
    };

    expect(prodKept(toList([3, 99, 5, 7]), 99)).toBe(105);
    // 100,000-element list with absorbent 0 at index 1 (and absorbent 0xffffffff for max/bor) -> zero stack overflow + instant O(1) short-circuit
    let bigTail: NumList = { $: 'Nil' };
    for (let i = 100_000; i >= 1; i--) {
      bigTail = { $: 'Con', head: (i % 97) + 2, tail: bigTail };
    }
    const zeroHeadList: NumList = { $: 'Con', head: 7, tail: { $: 'Con', head: 0, tail: bigTail } };
    const maxHeadList: NumList = { $: 'Con', head: 7, tail: { $: 'Con', head: 0xffff_ffff, tail: bigTail } };
    expect(prodKept(zeroHeadList, 999)).toBe(0);
    expect(minU32(zeroHeadList)).toBe(0);
    expect(bandU32(zeroHeadList)).toBe(0);
    expect(maxU32(maxHeadList)).toBe(0xffff_ffff);
    expect(borU32(maxHeadList)).toBe(0xffff_ffff);

    // Filtered Right-Fold on 100,000 elements where only a handful >= 98 pass the filter
    expect(pickMinAbove(bigTail, 98)).toEqual({ $: 'PSome', val: 98 });
    expect(pickMinAbove(bigTail, 500)).toEqual({ $: 'PNone' });

    // Non-associative subtraction fold MUST preserve exact right-to-left evaluation: 10 - (3 - (1 - 0)) = 8 (NOT ((10 - 3) - 1) = 6)
    expect(nonAssocSubFold(toList([10, 3, 1]))).toBe(8);
  });
});

test('Wave 6: folds fuel-bounded Euclidean div/mod wrappers to O(1) NoThrow<CheckFree<...>>, fails closed on constant-fuel/zero-div mutants, and strength-reduces power-of-two mul/div/mod', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave6_divmod.bend');
    const stsSafePath = join(dir, 'wave6_divmod_safe.sts.ts');
    const stsU32Path = join(dir, 'wave6_divmod_u32.sts.ts');
    const rsPath = join(dir, 'wave6_divmod.rs');

    writeFileSync(
      bendPath,
      `import Base

def mux_nat(done: Bool, a: Nat, b: Nat) -> Nat:
  match done:
    case True{}:
      a
    case False{}:
      b

def rem_go(fuel: Nat, +r: Nat, +d: Nat) -> Nat:
  match fuel:
    case 0n:
      r
    case 1n+fp:
      match d:
        case 0n:
          r
        case 1n+dp:
          mux_nat(Nat.is_lt(r, Nat.add(1n, dp)), r, rem_go(fp, Nat.sub(r, Nat.add(1n, dp)), Nat.add(1n, dp)))

def euclid_rem(+a: Nat, b: Nat) -> Nat:
  rem_go(Nat.add(1n, a), a, b)

def quot_go(fuel: Nat, +r: Nat, +d: Nat, +acc: Nat) -> Nat:
  match fuel:
    case 0n:
      acc
    case 1n+fp:
      mux_nat(Nat.is_lt(r, d), acc, quot_go(fp, Nat.sub(r, d), d, Nat.add(1n, acc)))

def euclid_quot(+a: Nat, b: Nat) -> Nat:
  match b:
    case 0n:
      0n
    case 1n+bp:
      quot_go(Nat.add(1n, a), a, Nat.add(1n, bp), 0n)

def quot3_go(fuel: Nat, +r: Nat, +dp: Nat) -> Nat:
  match fuel:
    case 0n:
      0n
    case 1n+fp:
      mux_nat(Nat.is_lt(r, Nat.add(1n, dp)), 0n, Nat.add(1n, quot3_go(fp, Nat.sub(r, Nat.add(1n, dp)), dp)))

def euclid_quot_pred(+a: Nat, b: Nat) -> Nat:
  match b:
    case 0n:
      0n
    case 1n+bp:
      quot3_go(a, a, bp)

def mutant_fixed_fuel_rem(a: Nat, b: Nat) -> Nat:
  rem_go(4n, a, b)

def mutant_bad_zero_quot(+a: Nat, b: Nat) -> Nat:
  match b:
    case 0n:
      1n
    case 1n+bp:
      quot_go(Nat.add(1n, a), a, Nat.add(1n, bp), 0n)

def alg_nat_pow2(+x: Nat) -> Nat:
  Nat.add(Nat.div(x, 8n), Nat.add(Nat.mod(x, 16n), Nat.sub(x, x)))

def alg_u32_pow2(+u: U32) -> U32:
  U32.add(U32.mul(u, 8), U32.add(U32.div(u, 32), U32.add(U32.mod(u, 64), U32.xor(u, u))))

law wave6_divmod_sanity:
  {(euclid_rem(17n, 5n), euclid_quot(17n, 5n), euclid_quot_pred(17n, 5n), mutant_fixed_fuel_rem(10n, 1n), mutant_bad_zero_quot(5n, 0n), alg_nat_pow2(25n), alg_u32_pow2(100)) == (2n, 3n, 3n, 6n, 1n, 12n, 839) : Nat & Nat & Nat & Nat & Nat & Nat & U32}

def wave6_divmod_sanity():
  {==}
`,
      'utf8',
    );

    const fns =
      'euclid_rem,euclid_quot,euclid_quot_pred,mutant_fixed_fuel_rem,mutant_bad_zero_quot,alg_nat_pow2,alg_u32_pow2';
    const goodFns = 'euclid_rem,euclid_quot,euclid_quot_pred,alg_nat_pow2,alg_u32_pow2';
    await run([
      bendPath,
      '--sts-module',
      stsSafePath,
      '--proven-kernel',
      '--fns',
      fns,
      '--laws',
      'wave6_divmod_sanity',
    ]);
    await run([
      bendPath,
      '--sts-module',
      stsU32Path,
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--fns',
      goodFns,
      '--laws',
      'wave6_divmod_sanity',
    ]);
    await run([
      bendPath,
      '--rust-module',
      rsPath,
      '--proven-kernel',
      '--fns',
      goodFns,
      '--laws',
      'wave6_divmod_sanity',
    ]);

    const stsSafeSrc = readFileSync(stsSafePath, 'utf8');
    expect(stsSafeSrc).toContain('& 15');
    const stsU32Src = readFileSync(stsU32Path, 'utf8');
    const rsSrc = readFileSync(rsPath, 'utf8');

    expect(stsU32Src).not.toContain('rem_go');
    expect(stsU32Src).not.toContain('quot_go');
    expect(stsU32Src).not.toContain('quot3_go');
    expect(rsSrc).not.toContain('rem_go');
    expect(rsSrc).not.toContain('quot_go');
    expect(rsSrc).not.toContain('quot3_go');

    const rsAlgU32 = rsSrc.split('pub fn alg_u32_pow2(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsAlgU32).not.toContain('u32_div');
    expect(rsAlgU32).not.toContain('u32_mod');
    expect(rsAlgU32).not.toContain('u32_mul');
    expect(rsAlgU32).not.toContain('u32_bit_xor');
    const rsAlgNat = rsSrc.split('pub fn alg_nat_pow2(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsAlgNat).not.toContain('nat_div');
    expect(rsAlgNat).not.toContain('nat_mod');
    expect(rsAlgNat).not.toContain('nat_sub');

    const safeMod: unknown = await import(stsSafePath);
    const euclidRem = getExportFn(safeMod, 'euclid_rem');
    const euclidQuot = getExportFn(safeMod, 'euclid_quot');
    const euclidQuotPred = getExportFn(safeMod, 'euclid_quot_pred');
    const mutantFixedFuelRem = getExportFn(safeMod, 'mutant_fixed_fuel_rem');
    const mutantBadZeroQuot = getExportFn(safeMod, 'mutant_bad_zero_quot');
    const algNatPow2 = getExportFn(safeMod, 'alg_nat_pow2');
    const algU32Pow2 = getExportFn(safeMod, 'alg_u32_pow2');

    for (let a = 0; a <= 24; a++) {
      for (let b = 0; b <= 24; b++) {
        const wantRem = b === 0 ? a : a % b;
        const wantQuot = b === 0 ? 0 : Math.floor(a / b);
        expect(euclidRem(a, b)).toBe(wantRem);
        expect(euclidQuot(a, b)).toBe(wantQuot);
        expect(euclidQuotPred(a, b)).toBe(wantQuot);
      }
    }

    expect(euclidRem(1_000_000_007, 97)).toBe(1_000_000_007 % 97);
    expect(euclidQuot(1_000_000_007, 97)).toBe(Math.floor(1_000_000_007 / 97));
    expect(euclidQuotPred(1_000_000_007, 97)).toBe(Math.floor(1_000_000_007 / 97));
    const big46 = 70_368_744_177_663;
    expect(euclidRem(big46, 1024)).toBe(1023);
    expect(euclidQuot(big46, 1024)).toBe(Math.floor(big46 / 1024));
    expect(algNatPow2(big46)).toBe(Math.floor(big46 / 8) + (big46 % 16));
    expect(algU32Pow2(0x1234_5678)).toBe(
      (((Math.imul(0x1234_5678, 8) >>> 0) + (0x1234_5678 >>> 5)) >>> 0) + (0x1234_5678 & 63),
    );

    expect(mutantFixedFuelRem(100, 1)).toBe(96);
    expect(mutantBadZeroQuot(10, 0)).toBe(1);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      for (const [stsFile, tag] of [
        [stsSafePath, 'safe'],
        [stsU32Path, 'u32'],
      ] as const) {
        const llPath = join(dir, `wave6_${tag}.ll`);
        const sc = spawnSync(
          scriptc,
          ['build', stsFile, '--tier', 'static-only', '--keep-exports', '--emit=llvm', '-o', llPath],
          { encoding: 'utf8' },
        );
        expect(sc.status).toBe(0);
      }
    }
  });
});

test('Wave 6: eliminates invariant loop parameter temps/reassignments across targets and elides redundant Rust match-scrutinee/single-use clones', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave6_loop_clones.bend');
    const stsPath = join(dir, 'wave6_loop_clones.sts.ts');
    const tsPath = join(dir, 'wave6_loop_clones.ts');
    const rsPath = join(dir, 'wave6_loop_clones.rs');
    const cPath = join(dir, 'wave6_loop_clones.c');
    const hPath = join(dir, 'wave6_loop_clones.h');

    writeFileSync(
      bendPath,
      `import Base

type Entry is Data:
  MkEntry{key: U32, payload: U32}

def mux_entry(hit: Bool, a: Entry, b: Entry) -> Entry:
  match hit:
    case True{}:
      a
    case False{}:
      b

def find_or_fallback(xs: List<Entry>, +want: U32, +fallback: Entry, +unused_tag: Entry) -> Entry:
  match xs:
    case Nil{}:
      fallback
    case Con{h, t}:
      match h:
        case MkEntry{+k, p}:
          mux_entry(U32.is_eq(k, want), MkEntry{k, p}, find_or_fallback(t, want, fallback, unused_tag))

def prepend_if(hit: Bool, h: Entry, rest: List<Entry>) -> List<Entry>:
  match hit:
    case True{}:
      Con{h, rest}
    case False{}:
      rest

def keep_matching(xs: List<Entry>, +want: U32) -> List<Entry>:
  match xs:
    case Nil{}:
      []
    case Con{+h, t}:
      match h:
        case MkEntry{k, _}:
          prepend_if(U32.is_eq(k, want), h, keep_matching(t, want))

def wrap_once(e: Entry) -> List<Entry>:
  [e]

law wave6_loop_sanity:
  {(find_or_fallback([MkEntry{1, 10}, MkEntry{2, 20}], 2, MkEntry{0, 99}, MkEntry{0, 0}), keep_matching([MkEntry{1, 10}, MkEntry{2, 20}], 2), wrap_once(MkEntry{1, 10})) == (MkEntry{2, 20}, [MkEntry{2, 20}], [MkEntry{1, 10}]) : Entry & List<Entry> & List<Entry>}

def wave6_loop_sanity():
  {==}
`,
      'utf8',
    );

    const fns = 'find_or_fallback,keep_matching,wrap_once';
    await run([bendPath, '--sts-module', stsPath, '--proven-kernel', '--fns', fns, '--laws', 'wave6_loop_sanity']);
    await run([bendPath, '--ts-module', tsPath, '--fns', fns, '--laws', 'wave6_loop_sanity']);
    await run([bendPath, '--rust-module', rsPath, '--proven-kernel', '--fns', fns, '--laws', 'wave6_loop_sanity']);
    await run([
      bendPath,
      '--c-module',
      cPath,
      '--c-header',
      hPath,
      '--c-arena',
      '--fns',
      fns,
      '--laws',
      'wave6_loop_sanity',
    ]);

    const stsSrc = readFileSync(stsPath, 'utf8');
    const tsSrc = readFileSync(tsPath, 'utf8');
    const rsSrc = readFileSync(rsPath, 'utf8');
    const cSrc = readFileSync(cPath, 'utf8');

    const stsFind = stsSrc.split('export function find_or_fallback(')[1]?.split('\n}\n')[0] ?? '';
    expect(stsFind).toContain('__t0');
    expect(stsFind).not.toContain('__t1');
    expect(stsFind).not.toContain('__t2');
    expect(stsFind).not.toContain('__t3');

    const tsKeep = tsSrc.split('export function keep_matching(')[1]?.split('\n}\n')[0] ?? '';
    expect(tsKeep).toContain('__t0');
    expect(tsKeep).not.toContain('__t1');

    const cFind = cSrc.split('find_or_fallback(').pop() ?? '';
    expect(cFind).toContain('tco_0');
    expect(cFind).not.toContain('tco_1');
    expect(cFind).not.toContain('tco_2');
    expect(cFind).not.toContain('tco_3');
    expect(cFind).toContain('(void)unused_tag_');

    expect(rsSrc).toMatch(
      /pub fn find_or_fallback\(mut xs_\d+: Rc<List<Entry>>, want_\d+: u32, fallback_\d+: Entry, unused_tag_\d+: Entry\)/,
    );
    expect(rsSrc).toMatch(/pub fn keep_matching\(mut xs_\d+: Rc<List<Entry>>, want_\d+: u32\)/);
    expect(rsSrc).not.toContain('.clone() {');
    const rsFind = rsSrc.split('pub fn find_or_fallback(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsFind).not.toContain('__t1');
    expect(rsFind).not.toContain('__t2');
    expect(rsFind).not.toContain('__t3');
    const rsWrap = rsSrc.split('pub fn wrap_once(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsWrap).not.toContain('.clone()');

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rlibPath = join(dir, 'libwave6.rlib');
      const rc = spawnSync(rustc, ['--edition', '2024', '--crate-type', 'lib', rsPath, '-o', rlibPath], {
        encoding: 'utf8',
      });
      expect(rc.status).toBe(0);
    }
  });
});
