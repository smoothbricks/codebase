// Regression tests for Wave 36 projected Record-TRMC scalar loops, cold-branch &Adt borrows, Rc::unwrap_or_clone, law CSE, and --c-arena pointer-to-pointer TRMC.
import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { checkBendFile } from '../emit.js';
import { findTool, withTempDir } from './sts-test-helpers.js';

test('Wave 36: projected Record-TRMC specialization, cold-branch &Adt borrows, Rc::unwrap_or_clone, law call CSE, and --c-arena pointer-to-pointer TRMC', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave36.bend');
    writeFileSync(
      bendPath,
      `import Base

type WalkPair is Data:
  P{+acc: Nat, out: +List<Nat>}

type Boxed is Data:
  B{xs: +List<Nat>, ys: +List<Nat>}

def pf(p: WalkPair) -> Nat:
  match p:
    case P{a, _}:
      a

def p_cons(+h: Nat, p: WalkPair) -> WalkPair:
  match p:
    case P{a, out}:
      P{a, h<>out}

def walk_pair(xs: +List<Nat>, +free: Nat) -> WalkPair:
  match xs:
    case []:
      P{free, []}
    case +h<>+t:
      p_cons(1n+h, walk_pair(t, Nat.sub(free, h)))

def only_free(xs: +List<Nat>, +free: Nat) -> Nat:
  pf(walk_pair(xs, free))

def box_head_len(b: Boxed) -> Nat:
  match b:
    case B{xs, _}:
      match xs:
        case []:
          0n
        case _<>_:
          1n

def cold_keep(b: Boxed, +skip: Bool, +free: Nat) -> WalkPair:
  match b:
    case B{xs, _}:
      match skip:
        case True{}:
          P{free, xs}
        case False{}:
          P{only_free(xs, free), []}

def use_cold(bs: +List<Boxed>, +free: Nat) -> Nat:
  match bs:
    case []:
      free
    case +h<>+t:
      Nat.add(Nat.add(pf(cold_keep(h, False{}, free)), box_head_len(h)), use_cold(t, free))

def tail_only(xs: +List<Nat>) -> +List<Nat>:
  match xs:
    case []:
      []
    case _<>t:
      t

def map_inc(xs: +List<Nat>) -> +List<Nat>:
  match xs:
    case []:
      []
    case +h<>+t:
      (1n+h)<>map_inc(t)

law cse_dup:
  for xs: +List<Nat>
  {P{pf(walk_pair(xs, 10n)), []} == P{pf(walk_pair(xs, 10n)), []} : WalkPair}

def cse_dup(xs):
  {==}
`,
      'utf8',
    );
    const book = await checkBendFile(bendPath);
    const rsMod = book.emit({
      target: { kind: 'rust-module', modelName: 'wave36.bend', flags: ['--rust-module'] },
      functions: ['only_free', 'use_cold', 'tail_only', 'map_inc', 'walk_pair'],
      laws: ['cse_dup'],
    });
    if (rsMod.kind !== 'module') throw new Error('expected module');
    expect(rsMod.source).toContain('walk_pair__proj_0');
    expect(rsMod.source).toContain('fn __ro_cold_keep');
    expect(rsMod.source).toContain('Rc::unwrap_or_clone');
    expect(rsMod.source).toContain('let __law_cse_0');

    const cMod = book.emit({
      target: {
        kind: 'c-module',
        modelName: 'wave36.bend',
        flags: ['--c-module', '--c-arena'],
        prefix: 'w36',
        arena: true,
      },
      functions: ['only_free', 'map_inc'],
      laws: [],
      claimMode: 'code-only',
    });
    if (cMod.kind !== 'c-module') throw new Error('expected c-module');
    expect(cMod.source).toContain('bend_trmc_tail = &bend_trmc_node->tail;');
    expect(cMod.source).toContain('bend_fn_walk_pair__proj_0');

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave36.rs');
      writeFileSync(
        rsFile,
        `${rsMod.source}
fn main() {
  let xs = Rc::new(List::Con(3u64, Rc::new(List::Con(4u64, Rc::new(List::Nil)))));
  assert_eq!(only_free(xs.clone(), 10u64), 3u64);
  assert!(tail_only(xs.clone()) == Rc::new(List::Con(4u64, Rc::new(List::Nil))));
  assert!(law_cse_dup(xs.clone()).0);
  let bs = Rc::new(List::Con(Boxed::B(xs, Rc::new(List::Nil)), Rc::new(List::Nil)));
  assert_eq!(use_cold(bs, 10u64), 14u64);
}
`,
        'utf8',
      );
      const binFile = join(dir, 'wave36_bin');
      const rc = spawnSync(rustc, ['--edition', '2024', '-D', 'warnings', rsFile, '-o', binFile], {
        encoding: 'utf8',
      });
      if (rc.status !== 0) throw new Error(`rustc -D warnings failed:\n${rc.stderr}`);
      const rr = spawnSync(binFile, [], { encoding: 'utf8' });
      expect(rr.status).toBe(0);
    }

    const clang = findTool('clang');
    if (clang !== null) {
      const hFile = join(dir, 'wave36.h');
      const cFile = join(dir, 'wave36.c');
      const dFile = join(dir, 'driver36.c');
      const cBin = join(dir, 'wave36_c_bin');
      writeFileSync(hFile, cMod.header, 'utf8');
      writeFileSync(cFile, cMod.source, 'utf8');
      writeFileSync(
        dFile,
        `#include <assert.h>
#include <stdint.h>
#include "wave36.h"
int main(void) {
  uint8_t buf[4096];
  w36_Arena a = w36_arena_init(buf, sizeof(buf));
  w36_ListNat *xs = w36_cons_ListNat(&a, 3u, w36_cons_ListNat(&a, 4u, NULL));
  assert(w36_only_free(&a, xs, 10u) == 3u);
  w36_ListNat *ys = w36_map_inc(&a, xs);
  assert(ys != NULL && ys->head == 4u && ys->tail != NULL && ys->tail->head == 5u && ys->tail->tail == NULL);
  return 0;
}
`,
        'utf8',
      );
      const cc = spawnSync(clang, ['-std=c11', '-O2', '-Wall', '-Wextra', '-Werror', dFile, cFile, '-o', cBin], {
        encoding: 'utf8',
      });
      if (cc.status !== 0) throw new Error(`clang -Werror failed:\n${cc.stderr}`);
      const cr = spawnSync(cBin, [], { encoding: 'utf8' });
      expect(cr.status).toBe(0);
    }
  });
});

test('Wave 37: DAG-indexed zero-clone Rust & TS corpus tables preserve bit-for-bit enumerated rows', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave37_corpus.bend');
    writeFileSync(
      bendPath,
      `import Base

type Step is Data:
  SIdle{}
  SPush{+v: Nat}

def count_steps(xs: +List<Step>) -> Nat:
  match xs:
    case []:
      0n
    case _<>t:
      1n+count_steps(t)

law count_self:
  for xs: +List<Step>
  for ys: +List<Step>
  {Nat.add(count_steps(xs), count_steps(ys)) == Nat.add(count_steps(xs), count_steps(ys)) : Nat}

def count_self(xs, ys):
  {==}
`,
      'utf8',
    );
    const book = await checkBendFile(bendPath);
    const rsMod = book.emit({
      target: { kind: 'rust-module', modelName: 'wave37_corpus.bend', flags: ['--rust-module'] },
      functions: ['count_steps'],
      laws: ['count_self'],
      cap: 80,
    });
    const tsMod = book.emit({
      target: { kind: 'ts-module', modelName: 'wave37_corpus.bend', flags: ['--ts-module'] },
      functions: ['count_steps'],
      laws: ['count_self'],
      cap: 80,
    });
    if (rsMod.kind !== 'module' || tsMod.kind !== 'module') throw new Error('expected modules');
    expect(rsMod.source).toContain('ROWS.chunks_exact(2)');
    expect(rsMod.source).toContain('fn __cval_ListStep');
    expect((rsMod.source.match(/\.clone\(\)/g) ?? []).length).toBe(0);
    expect(tsMod.source).toContain('__CP_ListStep');

    const tsFile = join(dir, 'wave37_mod.ts');
    writeFileSync(tsFile, tsMod.source, 'utf8');
    const loaded = await import(tsFile);
    expect(loaded.corpus_count_self().length).toBe(80);
    expect(loaded.check_count_self_definedness().passed).toBe(true);

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave37.rs');
      writeFileSync(
        rsFile,
        `${rsMod.source}
fn main() {
  assert_eq!(corpus_count_self().len(), 80);
  assert!(check_count_self_definedness().passed());
}
`,
        'utf8',
      );
      const binFile = join(dir, 'wave37_bin');
      const rc = spawnSync(rustc, ['--edition', '2024', '-D', 'warnings', rsFile, '-o', binFile], {
        encoding: 'utf8',
      });
      if (rc.status !== 0) throw new Error(`rustc -D warnings failed:\n${rc.stderr}`);
      expect(spawnSync(binFile, [], { encoding: 'utf8' }).status).toBe(0);
    }
  });
});

test('Wave 40: path-sensitive guard bound narrowing promotes Safe-Nat arithmetic & 32-bit bitwise ops to NoThrow<CheckFree<number>>', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave40.bend');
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

def tri(+n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+p:
      Nat.add(p, tri(p))

def bit_len_go(+fuel: Nat, +n: Nat) -> Nat:
  match fuel:
    case 0n:
      0n
    case 1n+f:
      match n:
        case 0n:
          0n
        case 1n+_:
          Nat.add(1n, bit_len_go(f, half(n)))

def bit_len(+n: Nat) -> Nat:
  bit_len_go(n, n)

def pick_y(ok_y: Bool, +x: Nat, +y: Nat) -> Nat:
  match ok_y:
    case True{}:
      mix = bit_xor(bit_or(Nat.mul(x, 16n), y), 255n)
      Nat.add(Nat.mul(x, y), Nat.add(tri(x), bit_len(mix)))
    case False{}:
      0n

def pick_x(ok_x: Bool, +x: Nat, +y: Nat) -> Nat:
  match ok_x:
    case True{}:
      pick_y(Nat.is_le(y, 4095n), x, y)
    case False{}:
      0n

def guarded_hash(+x: Nat, +y: Nat) -> Nat:
  pick_x(Nat.is_lt(x, 4096n), x, y)

law guarded_hash_smoke:
  {guarded_hash(10n, 5n) == 102n : Nat}

def guarded_hash_smoke():
  {==}
`,
    );
    const book = await checkBendFile(bendPath);
    const stsMod = book.emit({
      target: {
        kind: 'sts-module',
        natRepr: 'f64',
        modelName: 'wave40.bend',
        flags: ['--sts-module', '--proven-kernel'],
      },
      functions: ['guarded_hash'],
      laws: ['guarded_hash_smoke'],
      claimMode: 'proven-kernel',
    });
    if (stsMod.kind !== 'module') throw new Error('expected module');
    expect(stsMod.source).toMatch(/export function guarded_hash\([^)]*\): NoThrow<CheckFree<number>>/);
    expect(stsMod.source).not.toContain('nat_mul(');
    expect(stsMod.source).not.toContain('nat_add(');
    expect(stsMod.source).not.toContain('nat_bit_or(');
    expect(stsMod.source).not.toContain('nat_bit_xor(');
    expect(stsMod.source).not.toContain('nat_tri(');
    expect(stsMod.source).not.toContain('nat_bit_len(');

    const tsMod = book.emit({
      target: {
        kind: 'ts-module',
        natRepr: 'f64',
        modelName: 'wave40.bend',
        flags: ['--ts-module', '--proven-kernel'],
      },
      functions: ['guarded_hash'],
      laws: ['guarded_hash_smoke'],
      claimMode: 'proven-kernel',
    });
    if (tsMod.kind !== 'module') throw new Error('expected module');
    const tsOut = join(dir, 'wave40_mod.ts');
    writeFileSync(tsOut, tsMod.source);
    const mod: { readonly guarded_hash: (x: number, y: number) => number } = await import(tsOut);
    expect(mod.guarded_hash(10, 5)).toBe(102);
    expect(mod.guarded_hash(4095, 4095)).toBe(4095 * 4095 + (4095 * 4094) / 2 + 16);
    expect(mod.guarded_hash(4096, 5)).toBe(0);
    expect(mod.guarded_hash(10, 4096)).toBe(0);
  });
});

test('Wave 45: path-sensitive relational/interval folding, closed-form CSE, and U32 power-of-2 div shift across backends', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave45.bend');
    writeFileSync(
      bendPath,
      `import Base

def tri(+n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+p:
      Nat.add(p, tri(p))

def min_nat(+a: Nat, +b: Nat) -> Nat:
  match a b:
    case 0n _:
      0n
    case 1n+_ 0n:
      0n
    case 1n+pa 1n+pb:
      Nat.add(1n, min_nat(pa, pb))

def max_nat(+a: Nat, +b: Nat) -> Nat:
  match a b:
    case 0n b:
      b
    case a 0n:
      a
    case 1n+pa 1n+pb:
      Nat.add(1n, max_nat(pa, pb))

def inner_check(dup_lt: Bool, impossible_gt: Bool, +x: Nat, +y: Nat) -> Nat:
  match dup_lt:
    case True{}:
      match impossible_gt:
        case True{}:
          999999n
        case False{}:
          Nat.add(
            Nat.add(min_nat(x, y), max_nat(x, y)),
            Nat.add(Nat.sub(x, y), Nat.add(tri(y), tri(y)))
          )
    case False{}:
      777777n

def rel_ordered(le_xy: Bool, +x: Nat, +y: Nat) -> Nat:
  match le_xy:
    case True{}:
      inner_check(Nat.is_lt(x, 128n), Nat.is_gt(x, 256n), x, y)
    case False{}:
      0n

def guard_y(ok_y: Bool, +x: Nat, +y: Nat, +u: U32) -> Nat:
  match ok_y:
    case True{}:
      Nat.add(rel_ordered(Nat.is_le(x, y), x, y), U32.to_nat(U32.div(u, 8)))
    case False{}:
      0n

def guard_x(ok_x: Bool, +x: Nat, +y: Nat, +u: U32) -> Nat:
  match ok_x:
    case True{}:
      guard_y(Nat.is_lt(y, 1024n), x, y, u)
    case False{}:
      0n

def guarded_rel_cse(+x: Nat, +y: Nat, +u: U32) -> Nat:
  guard_x(Nat.is_lt(x, 64n), x, y, u)

law guarded_rel_cse_smoke:
  {guarded_rel_cse(10n, 20n, 40) == 415n : Nat}

def guarded_rel_cse_smoke():
  {==}
`,
    );

    const book = await checkBendFile(bendPath);
    const stsMod = book.emit({
      target: {
        kind: 'sts-module',
        natRepr: 'f64',
        modelName: 'wave45.bend',
        flags: ['--sts-module', '--proven-kernel'],
      },
      functions: ['guarded_rel_cse'],
      laws: ['guarded_rel_cse_smoke'],
      claimMode: 'proven-kernel',
    });
    if (stsMod.kind !== 'module') throw new Error('expected sts module');
    expect(stsMod.source).toMatch(/export function guarded_rel_cse\([^)]*\): NoThrow<CheckFree<number>>/);
    expect(stsMod.source).not.toContain('999999');
    expect(stsMod.source).not.toContain('777777');
    expect(stsMod.source).not.toContain('u32_div');
    expect(stsMod.source).toContain('>>> 3');
    expect((stsMod.source.match(/y_\d+ - 1/g) ?? []).length).toBe(1);

    const rustMod = book.emit({
      target: {
        kind: 'rust-module',
        natRepr: 'f64',
        modelName: 'wave45.bend',
        flags: ['--rust-module'],
      },
      functions: ['guarded_rel_cse'],
      claimMode: 'code-only',
    });
    if (rustMod.kind !== 'module') throw new Error('expected rust module');
    expect(rustMod.source).toContain('pub fn guarded_rel_cse');
    const fnBody = rustMod.source.slice(rustMod.source.indexOf('pub fn guarded_rel_cse'));
    expect(fnBody).not.toContain('999999');
    expect(fnBody).not.toContain('777777');

    const tsMod = book.emit({
      target: {
        kind: 'ts-module',
        natRepr: 'f64',
        modelName: 'wave45.bend',
        flags: ['--ts-module', '--proven-kernel'],
      },
      functions: ['guarded_rel_cse'],
      laws: ['guarded_rel_cse_smoke'],
      claimMode: 'proven-kernel',
    });
    if (tsMod.kind !== 'module') throw new Error('expected ts module');
    const tsOut = join(dir, 'wave45_mod.ts');
    writeFileSync(tsOut, tsMod.source);
    const mod: { readonly guarded_rel_cse: (x: number, y: number, u: number) => number } = await import(tsOut);
    expect(mod.guarded_rel_cse(10, 20, 40)).toBe(415);
    expect(mod.guarded_rel_cse(25, 20, 40)).toBe(5);
    expect(mod.guarded_rel_cse(70, 20, 40)).toBe(0);
    expect(mod.guarded_rel_cse(64, 100, 40)).toBe(0);
  });
});

test('Wave 54: O(1) Peano 3-way trichotomy, common 1-ctor arm hoisting, alpha-eq guard fusion, and zero-String PartialEq Rust laws', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'wave54.bend');
    writeFileSync(
      modelPath,
      `import Base

type Ord is Data:
  KLt{}
  KEq{}
  KGt{}

type Op is Data:
  OInc{}
  OReset{}
  OAdd{+k: Nat}

type St is Data:
  St{+a: Nat, +b: Nat}

def tri_cmp(a: Nat, b: Nat) -> Ord:
  match a b:
    case 0n 0n:
      KEq{}
    case 0n 1n+_:
      KLt{}
    case 1n+_ 0n:
      KGt{}
    case 1n+p 1n+q:
      tri_cmp(p, q)

def bad_cmp(a: Nat, b: Nat) -> Ord:
  match a b:
    case 0n 0n:
      KEq{}
    case 0n 1n+_:
      KLt{}
    case 1n+_ 0n:
      KGt{}
    case 1n++p 1n+_:
      bad_cmp(p, p)

def step_st(op: Op, +st: St) -> St:
  match op:
    case OInc{}:
      match st:
        case St{a, b}:
          St{1n+a, b}
    case OReset{}:
      match st:
        case St{_, b}:
          St{0n, b}
    case OAdd{_}:
      match st:
        case St{a, b}:
          St{a, 1n+b}

law tri_refl:
  for a: Nat
  {tri_cmp(a, a) == KEq{} : Ord}

def tri_refl(a):
  match a:
    case 0n:
      {==}
    case 1n+p:
      tri_refl(p)
`,
    );
    const book = await checkBendFile(modelPath);
    const rsMod = book.emit({
      target: { kind: 'rust-module', modelName: 'wave54.bend', flags: ['--rust-module'] },
      functions: ['tri_cmp', 'bad_cmp', 'step_st'],
      laws: ['tri_refl'],
    });
    const tsMod = book.emit({
      target: { kind: 'ts-module', modelName: 'wave54.bend', flags: ['--ts-module'] },
      functions: ['tri_cmp', 'bad_cmp', 'step_st'],
      claimMode: 'code-only',
    });
    if (rsMod.kind !== 'module' || tsMod.kind !== 'module') throw new Error('expected modules');

    // 1. tri_cmp folded to O(1) non-recursive comparison; bad_cmp mutant stays a loop!
    const rsTri = rsMod.source.split('pub fn tri_cmp(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsTri).not.toContain('loop');
    expect(rsTri).toContain('Ord::KEq');
    const rsBad = rsMod.source.split('pub fn bad_cmp(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsBad).toContain('loop');

    // 2. step_st hoisted 1-ctor St::St destructuring once above match op!
    const rsStep = rsMod.source.split('pub fn step_st(')[1]?.split('\n}\n')[0] ?? '';
    expect((rsStep.match(/let St::St\(/g) ?? []).length).toBe(1);

    // 3. O(1) execution at 5_000_000 on TS & Rust + PartialEq __eval_tri_refl
    expect(rsMod.source).toContain('fn __eval_tri_refl');
    const tsFile = join(dir, 'wave54.ts');
    writeFileSync(tsFile, tsMod.source);
    const loaded = await import(tsFile);
    expect(loaded.tri_cmp(5_000_000, 4_999_999)).toEqual({ $: 'KGt' });
    expect(loaded.tri_cmp(4_999_999, 5_000_000)).toEqual({ $: 'KLt' });
    expect(loaded.tri_cmp(5_000_000, 5_000_000)).toEqual({ $: 'KEq' });

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave54.rs');
      writeFileSync(
        rsFile,
        `${rsMod.source}\nfn main() { assert!(check_tri_refl_definedness().passed()); assert!(tri_cmp(5_000_000, 4_999_999) == Ord::KGt); }\n`,
      );
      const binFile = join(dir, 'wave54_bin');
      const rc = spawnSync(rustc, ['--edition', '2024', '-D', 'warnings', rsFile, '-o', binFile], {
        encoding: 'utf8',
      });
      if (rc.status !== 0) throw new Error(`rustc failed:\n${rc.stderr}`);
      expect(spawnSync(binFile).status).toBe(0);
    }
  });
});
