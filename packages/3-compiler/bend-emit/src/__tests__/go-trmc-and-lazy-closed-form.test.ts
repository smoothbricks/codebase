// Wave 46 tests: Go branchless **List[T] TRMC, Record-TRMC, Option-TRMC, slice-stack Right-Fold, inline U32/power-of-2 ops, DAG-indexed Go law corpora, and lazy closed-form muxing.
import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { checkBendFile } from '../emit.js';
import { findTool, withTempDir } from './sts-test-helpers.js';

test('Wave 46: Go **List[T] TRMC, Record-TRMC, Option-TRMC, Right-Fold, inline U32 power-of-2 ops, DAG corpora, and lazy closed-form muxing', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave46.bend');
    writeFileSync(
      bendPath,
      `import Base

type AccPair is Data:
  AccPair{items: +List<U32>, +total: U32}

type MaybeList is Data:
  NoneList{}
  SomeList{xs: +List<U32>}

def sum_sq_rec(+n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+p:
      Nat.add(Nat.mul(p, p), sum_sq_rec(p))

def pick_nat(cond: Bool, +a: Nat, +b: Nat) -> Nat:
  match cond:
    case True{}:
      a
    case False{}:
      b

def lazy_closed_mux(cond: Bool, +n: Nat) -> Nat:
  pick_nat(cond, sum_sq_rec(n), 42n)

def build_u32_list(+n: Nat, +seed: U32) -> +List<U32>:
  match n:
    case 0n:
      []
    case 1n+p:
      U32.add(U32.div(seed, 8), U32.mod(seed, 16)) <> build_u32_list(p, U32.add(seed, 3))

def acc_pair_step(+seed: U32, r: AccPair) -> AccPair:
  match r:
    case AccPair{xs, tot}:
      AccPair{seed <> xs, U32.add(tot, U32.div(seed, 4))}

def build_acc_pair(+n: Nat, +seed: U32) -> AccPair:
  match n:
    case 0n:
      AccPair{[], 0}
    case 1n+p:
      acc_pair_step(seed, build_acc_pair(p, U32.add(seed, 1)))

def maybe_cons(+h: U32, r: MaybeList) -> MaybeList:
  match r:
    case NoneList{}:
      NoneList{}
    case SomeList{rest}:
      SomeList{h <> rest}

def pick_maybe(ok: Bool, on_t: MaybeList, on_f: MaybeList) -> MaybeList:
  match ok:
    case True{}:
      on_t
    case False{}:
      on_f

def filter_below(xs: +List<U32>, +lim: U32) -> MaybeList:
  match xs:
    case []:
      SomeList{[]}
    case +h <> t:
      pick_maybe(U32.is_lt(h, lim), maybe_cons(h, filter_below(t, lim)), NoneList{})

def mix_step(+h: U32, +acc: U32) -> U32:
  U32.xor(U32.mul(acc, 33), h)

def hash_right(xs: +List<U32>) -> U32:
  match xs:
    case []:
      5381
    case +h <> t:
      mix_step(h, hash_right(t))

law list_corpus_law:
  for +xs: +List<Bool>
  for +ys: +List<Bool>
  {xs == xs : +List<Bool>}

def list_corpus_law(xs, ys):
  {==}
`,
    );

    const book = await checkBendFile(bendPath);

    // 1. Lazy Bool mux pushes closed-form sum_sq_rec(n) into True arm so cond=False never overflows at n=1_000_000!
    const tsEm = book.emit({
      target: { kind: 'ts-module', natRepr: 'f64', modelName: 'wave46.bend', flags: ['--ts-module'] },
      functions: ['lazy_closed_mux', 'build_u32_list', 'build_acc_pair', 'filter_below', 'hash_right'],
      claimMode: 'code-only',
    });
    if (tsEm.kind !== 'module') throw new Error('expected ts module');
    const tsModPath = join(dir, 'wave46_mod.ts');
    writeFileSync(tsModPath, tsEm.source);
    const tsMod: {
      readonly lazy_closed_mux: (c: boolean, n: number) => number;
    } = await import(tsModPath);
    expect(tsMod.lazy_closed_mux(false, 1_000_000)).toBe(42);
    expect(tsMod.lazy_closed_mux(true, 4)).toBe(14);
    expect(tsEm.source).toContain('new Uint32Array(256)');
    const tsFullMod = await import(tsModPath);
    const bigList = tsFullMod.build_u32_list(50_000, 17);
    expect(tsFullMod.hash_right(bigList) >>> 0).toBeGreaterThan(0);

    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'wave46.bend', flags: ['--rust-module'] },
      functions: ['hash_right'],
      claimMode: 'code-only',
    });
    if (rsEm.kind !== 'module') throw new Error('expected rust module');
    expect(rsEm.source).toContain('__rf_acc');

    // 2. Go module emits branchless **List[uint32] TRMC, Record-TRMC, Option-TRMC, slice Right-Fold, inline >>/& U32 ops, and DAG corpus pools.
    const goEm = book.emit({
      target: { kind: 'go-module', modelName: 'wave46.bend', flags: ['--go-module'] },
      functions: ['lazy_closed_mux', 'build_u32_list', 'build_acc_pair', 'filter_below', 'hash_right'],
      laws: ['list_corpus_law'],
      cap: 64,
    });
    if (goEm.kind !== 'module') throw new Error('expected go module');
    expect(goEm.source).toContain('__trmcEnd := &__trmcHead');
    expect(goEm.source).toContain('__trmcEnd_0 := &__trmcHead_0');
    expect(goEm.source).toContain('var __rfStack []__rfFrame');
    expect(goEm.source).toContain('>> 3');
    expect(goEm.source).toContain('& uint32(15)');
    expect(goEm.source).not.toContain('u32Div(');
    expect(goEm.source).not.toContain('u32Mod(');
    expect(goEm.source).toContain('var cp_ListBool = make(');

    const goBin = findTool('go');
    if (goBin !== null) {
      writeFileSync(join(dir, 'go.mod'), 'module bendtest\n\ngo 1.22\n');
      writeFileSync(join(dir, 'model.go'), goEm.source);
      writeFileSync(
        join(dir, 'model_test.go'),
        `package bendmodel

import "testing"

func TestWave46LoopsAndDagCorpus(t *testing.T) {
	if got := Fn_lazy_closed_mux(false, 1000000); got != 42 {
		t.Fatalf("lazy_closed_mux false: got %d", got)
	}
	xs := Fn_build_u32_list(50000, 17)
	count := 0
	for c := xs; c != nil; c = c.Tail {
		count++
	}
	if count != 50000 {
		t.Fatalf("TRMC list count: got %d", count)
	}
	pair := Fn_build_acc_pair(50000, 8).(Ctor_AccPair)
	if pair.F0 == nil || pair.F1 == 0 {
		t.Fatalf("Record-TRMC unexpected empty result")
	}
	filtered := Fn_filter_below(xs, 1000000000)
	if _, ok := filtered.(Ctor_SomeList); !ok {
		t.Fatalf("Option-TRMC expected SomeList")
	}
	if h := Fn_hash_right(xs); h == 0 {
		t.Fatalf("Right-Fold hash unexpected zero")
	}
	stats := Check_list_corpus_law_definedness()
	if !stats.Passed() || stats.Total < 64 {
		t.Fatalf("DAG corpus law stats failed: %+v", stats)
	}
}
`,
      );
      const res = spawnSync(goBin, ['test', '-v', '.'], { cwd: dir, encoding: 'utf8' });
      expect({ status: res.status, stderr: res.stderr }).toEqual({ status: 0, stderr: '' });
    }
  });
});
