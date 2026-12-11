import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from './cli.js';
import { checkBendFile, compileCToBitcode } from './emit.js';

function withTempDir<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-arena-'));
  return fn(dir).finally(() => rmSync(dir, { recursive: true, force: true }));
}

function findTool(name: string): string | null {
  const res = spawnSync('sh', ['-c', `command -v ${name}`], { encoding: 'utf8' });
  const p = (res.stdout ?? '').trim();
  return res.status === 0 && p.length > 0 ? p : null;
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null;
}

function parseJsonRecord(raw: string): Record<string, unknown> {
  const parsed: unknown = JSON.parse(raw);
  if (!isRecord(parsed)) throw new Error('expected JSON object');
  return parsed;
}

function getExportFn(mod: unknown, name: string): (...args: unknown[]) => unknown {
  if (!isRecord(mod)) throw new Error('expected module object');
  const fn = mod[name];
  if (typeof fn !== 'function') throw new Error(`missing exported function ${name}`);
  return (...args: unknown[]): unknown => Reflect.apply(fn, undefined, args);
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
    // Zero test harness bloat: no Rng, no gen_*, no show_*, no BigInt, no unused List/NIL, no unused_helper.
    expect(src).not.toContain('class Rng');
    expect(src).not.toContain('gen_');
    expect(src).not.toContain('show_');
    expect(src).not.toContain('BigInt');
    expect(src).not.toContain('export type List');
    expect(src).not.toContain('unused_helper');
    expect(src).not.toContain('as const');
    // Only selected root functions are exported; internal helpers stay private.
    expect(src).toContain('export function can_elide_mask(');
    expect(src).toContain('export function bit_width_u32(');
    expect(src).toContain('export function clamp_even(');
    expect(src).toContain('function is_pow2_mask(');
    expect(src).not.toContain('export function is_pow2_mask(');
    // Provenance constants exported directly in the STS module.
    expect(src).toContain('export const BEND_CLOSURE_DIGEST: string =');
    expect(src).toContain('export const BEND_PROVEN_LAWS: readonly string[] =');

    const manifest = parseJsonRecord(readFileSync(manifestPath, 'utf8'));
    expect(manifest.claimMode).toBe('proven-kernel');
    const targetObj = manifest.target;
    expect(isRecord(targetObj) ? targetObj.kind : null).toBe('sts-module');
    const lawList = Array.isArray(manifest.laws) ? manifest.laws : [];
    expect(lawList).toHaveLength(3);
    expect(lawList.every((l) => isRecord(l) && l.proven === true)).toBe(true);
    const rootList = Array.isArray(manifest.roots) ? manifest.roots : [];
    expect(rootList.map((r) => (isRecord(r) && typeof r.name === 'string' ? r.name : '')).sort()).toEqual([
      'bit_width_u32',
      'can_elide_mask',
      'clamp_even',
    ]);
    expect(rootList.every((r) => isRecord(r) && Array.isArray(r.coveredByLaws) && r.coveredByLaws.length > 0)).toBe(
      true,
    );

    // Execute directly in Bun and verify U32.log2 / is_zero / is_even / clamp semantics.
    const mod: unknown = await import(stsPath);
    expect(isRecord(mod)).toBe(true);
    if (!isRecord(mod)) return;
    expect(mod.BEND_CLOSURE_DIGEST).toBe(manifest.closureDigest);
    expect(mod.BEND_PROVEN_LAWS).toEqual(['top_never_elides', 'zero_width_is_zero', 'clamp_even_at_zero']);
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

    // Content-addressed skip-unchanged: re-emitting preserves mtime.
    const mtimeBefore = statSync(stsPath).mtimeMs;
    await Bun.sleep(20);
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
    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const objPath = join(dir, 'interval.o');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--keep-exports', '--emit=obj', '-o', objPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      expect(sc.stderr).not.toContain('SC6101');
      expect(sc.stderr).not.toContain('SC6001');
      expect(existsSync(objPath)).toBe(true);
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

    const manifest = parseJsonRecord(readFileSync(manifestPath, 'utf8'));
    expect(manifest.claimMode).toBe('proven-kernel');
    const targetObj = manifest.target;
    expect(isRecord(targetObj) ? targetObj.arena : null).toBe(true);
    expect(isRecord(targetObj) ? targetObj.thinLto : null).toBe(true);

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
