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

test('Wave 55: unboxed 32-bit SplitMix64 TS Rng, zero-String structural-eq TS/Go laws, Go 1-ctor projection, and Go ADT Right-Fold typing', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave55.bend');
    writeFileSync(
      bendPath,
      `import Base

type Ord is Data:
  KLt{}
  KEq{}
  KGt{}

type Pick is Data:
  PNone{}
  PSome{+val: Nat}

type BoxedState is Data:
  BoxedState{items: +List<Nat>, tag: Ord}

def is_lt(o: Ord) -> Bool:
  match o:
    case KLt{}:
      True{}
    case KEq{}:
      False{}
    case KGt{}:
      False{}

def cmp_nat(+a: Nat, +b: Nat) -> Ord:
  match a:
    case 0n:
      match b:
        case 0n:
          KEq{}
        case 1n+bp:
          KLt{}
    case 1n+ap:
      match b:
        case 0n:
          KGt{}
        case 1n+bp:
          cmp_nat(ap, bp)

def pick_if_lt(lt: Bool, +x: Nat, +y: Nat) -> Pick:
  match lt:
    case True{}:
      PSome{x}
    case False{}:
      PSome{y}

def choose_min_step(+x: Nat, cur: Pick) -> Pick:
  match cur:
    case PNone{}:
      PSome{x}
    case PSome{+y}:
      pick_if_lt(is_lt(cmp_nat(x, y)), x, y)

def pick_min(xs: +List<Nat>) -> Pick:
  match xs:
    case []:
      PNone{}
    case +x<>rest:
      choose_min_step(x, pick_min(rest))

def pick_if_lt_nat(b: Bool, +x: Nat, +y: Nat) -> Nat:
  match b:
    case True{}:
      x
    case False{}:
      y

def pick_lt_tag(o: Ord) -> Nat:
  pick_if_lt_nat(is_lt(o), 7n, 9n)

def mirror_state(s: BoxedState) -> BoxedState:
  match s:
    case BoxedState{items, tag}:
      BoxedState{items, tag}

law mirror_state_id:
  for s: BoxedState
  {s == mirror_state(s) : BoxedState}

def mirror_state_id(s):
  match s:
    case BoxedState{items, tag}:
      {==}

law pick_min_id:
  for +xs: +List<Nat>
  {pick_min(xs) == pick_min(xs) : Pick}

def pick_min_id(xs):
  {==}
`,
    );

    const book = await checkBendFile(bendPath);
    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'wave55', flags: [] },
      functions: ['is_lt', 'pick_lt_tag', 'cmp_nat', 'pick_min', 'mirror_state'],
      laws: ['mirror_state_id', 'pick_min_id'],
      cap: 32,
      properties: 128,
    });
    const goEm = book.emit({
      target: { kind: 'go-module', modelName: 'wave55', flags: [] },
      functions: ['is_lt', 'pick_lt_tag', 'cmp_nat', 'pick_min', 'mirror_state'],
      laws: ['mirror_state_id', 'pick_min_id'],
      cap: 32,
      properties: 128,
    });
    expect(tsEm.kind).toBe('module');
    expect(goEm.kind).toBe('module');
    if (tsEm.kind !== 'module' || goEm.kind !== 'module') return;

    // TS uses unboxed Math.imul SplitMix64, __eq_<Ty>, and zero-String __eval_<law>.
    expect(tsEm.source).toContain('Math.imul(');
    expect(tsEm.source).toContain('function __eq_BoxedState(');
    expect(tsEm.source).toContain('function __eval_mirror_state_id(');
    expect(tsEm.source).not.toMatch(/function __eval_mirror_state_id[\s\S]*?show_BoxedState/);

    // Go parenthesizes nullary ctor literals in comparisons, types Right-Fold __res as interface, and uses evalLaw_*.
    expect(goEm.source).toContain('(Ctor_KLt{})');
    expect(goEm.source).toContain('var __acc__ Type_Pick = Ctor_PNone{}');
    expect(goEm.source).toContain('func evalLaw_mirror_state_id(');
    expect(goEm.source).toContain('func eqType_BoxedState(');

    const tsPath = join(dir, 'wave55_mod.ts');
    writeFileSync(tsPath, tsEm.source);
    const tsLoaded: {
      readonly Rng: new (seed: bigint) => { next(): bigint };
      readonly check_mirror_state_id_definedness: () => {
        readonly total: number;
        readonly tested: number;
        readonly vacuous: number;
        readonly failed: number;
        readonly passed: boolean;
      };
      readonly check_pick_min_id_definedness: () => {
        readonly total: number;
        readonly tested: number;
        readonly vacuous: number;
        readonly failed: number;
        readonly passed: boolean;
      };
    } = await import(tsPath);

    // Verify 32-bit Math.imul SplitMix64 matches reference 64-bit BigInt SplitMix64 bit-for-bit.
    const m64 = (1n << 64n) - 1n;
    let refState = 1000003n;
    const fastRng = new tsLoaded.Rng(1000003n);
    for (let i = 0; i < 64; i++) {
      refState = (refState + 0x9e3779b97f4a7c15n) & m64;
      let z = refState;
      z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & m64;
      z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & m64;
      const expected = z ^ (z >> 31n);
      expect(fastRng.next()).toBe(expected);
    }

    const tsS1 = tsLoaded.check_mirror_state_id_definedness();
    const tsS2 = tsLoaded.check_pick_min_id_definedness();
    expect(tsS1.passed).toBe(true);
    expect(tsS2.passed).toBe(true);

    const goBin = findTool('go');
    if (goBin !== null) {
      writeFileSync(join(dir, 'go.mod'), 'module bendwave55\n\ngo 1.22\n');
      writeFileSync(join(dir, 'model.go'), goEm.source);
      writeFileSync(
        join(dir, 'model_test.go'),
        `package bendmodel

import "testing"

func TestWave55Parity(t *testing.T) {
	s1 := Check_mirror_state_id_definedness()
	s2 := Check_pick_min_id_definedness()
	if !s1.Passed() || s1.Tested != ${tsS1.tested} || s1.Total != ${tsS1.total} {
		t.Fatalf("mirror_state_id mismatch: %+v", s1)
	}
	if !s2.Passed() || s2.Tested != ${tsS2.tested} || s2.Total != ${tsS2.total} {
		t.Fatalf("pick_min_id mismatch: %+v", s2)
	}
}
`,
      );
      const res = spawnSync(goBin, ['test', '-v', '.'], { cwd: dir, encoding: 'utf8' });
      expect({ status: res.status, stderr: res.stderr }).toEqual({ status: 0, stderr: '' });
    }
  });
});

test('Wave 63: loop-invariant Right-Fold scalar elision and transitive 6-law short-circuit booleans across Rust, TS, Go, and STS', async () => {
  await withTempDir(async (dir) => {
    const file = join(dir, 'wave63.bend');
    writeFileSync(
      file,
      `import Base

type Item is Data:
  Item{+id: Nat, +weight: Nat}

type Pick is Data:
  PNone{}
  PSome{+it: Item}

def bnot(a: Bool) -> Bool:
  match a:
    case True{}:
      False{}
    case False{}:
      True{}

def bor(a: Bool, b: Bool) -> Bool:
  match a:
    case True{}:
      True{}
    case False{}:
      b

def implies_b(a: Bool, b: Bool) -> Bool:
  bor(bnot(a), b)

def lte_nat(+a: Nat, +b: Nat) -> Bool:
  match a:
    case 0n:
      True{}
    case 1n+ap:
      match b:
        case 0n:
          False{}
        case 1n+bp:
          lte_nat(ap, bp)

def item_w(it: Item) -> Nat:
  match it:
    case Item{id, w}:
      w

def choose_pick(lt: Bool, +x: Item, +prev: Item) -> Pick:
  match lt:
    case True{}:
      PSome{x}
    case False{}:
      PSome{prev}

def step_item(+scale: Nat, +bias: Nat, +x: Item, acc: Pick) -> Pick:
  match acc:
    case PNone{}:
      PSome{x}
    case PSome{+prev}:
      choose_pick(lte_nat(Nat.add(Nat.mul(item_w(x), scale), bias), Nat.add(Nat.mul(item_w(prev), scale), bias)), x, prev)

def step_item_if(+scale: Nat, +bias: Nat, +h: Item, ok: Bool, rest: Pick) -> Pick:
  match ok:
    case True{}:
      step_item(scale, bias, h, rest)
    case False{}:
      rest

def fold_items(xs: +List<Item>, +req: Bool, +allow: Bool, +scale: Nat, +bias: Nat) -> Pick:
  match xs:
    case []:
      PNone{}
    case +h<>t:
      step_item_if(scale, bias, h, implies_b(req, allow), fold_items(t, req, allow, scale, bias))

law fold_self_law:
  for +xs: +List<Item>
  for +req: Bool
  for +allow: Bool
  for +scale: Nat
  for +bias: Nat
  {fold_items(xs, req, allow, scale, bias) == fold_items(xs, req, allow, scale, bias) : Pick}

def fold_self_law(xs, req, allow, scale, bias):
  {==}
`,
    );

    const book = await checkBendFile(file);
    const common = {
      functions: ['fold_items'],
      laws: ['fold_self_law'],
      cap: 48,
      properties: 80,
    };
    const rsEm = book.emit({ ...common, target: { kind: 'rust-module', modelName: 'wave63', flags: [] } });
    const tsEm = book.emit({ ...common, target: { kind: 'ts-module', modelName: 'wave63', flags: [] } });
    const goEm = book.emit({ ...common, target: { kind: 'go-module', modelName: 'wave63', flags: [] } });
    const stsEm = book.emit({ ...common, target: { kind: 'sts-module', modelName: 'wave63', flags: [] } });
    if (rsEm.kind !== 'module' || tsEm.kind !== 'module' || goEm.kind !== 'module' || stsEm.kind !== 'module') {
      throw new Error('expected module outputs');
    }

    // Invariant `scale` and `bias` are elided from Right-Fold frames in all 4 backends:
    expect(rsEm.source).toContain('Vec<Item> = Vec::new()');
    expect(rsEm.source).not.toContain('Vec<(u64, u64, Item)>');
    expect(tsEm.source).toContain(
      'type __Rf_fold_items = { readonly a0: Item; readonly prev: __Rf_fold_items | null }',
    );
    expect(goEm.source).toContain('type __rfFrame struct { a0 Type_Item }');
    expect(stsEm.source).toContain(
      'type __Rf_fold_items = Acyclic<{ readonly a0: Item; readonly prev: __Rf_fold_items | null }>',
    );

    // Transitive `implies_b(req, allow)` expands inline inside `fold_items` to short-circuit `(!req) || allow`:
    expect(rsEm.source).not.toContain('if implies_b(');
    expect(tsEm.source).not.toContain('if (implies_b(');
    expect(goEm.source).not.toContain('if Fn_implies_b(');

    const tsPath = join(dir, 'wave63_mod.ts');
    writeFileSync(tsPath, tsEm.source);
    const tsLoaded: {
      readonly check_fold_self_law_definedness: () => {
        readonly passed: boolean;
        readonly total: number;
        readonly tested: number;
      };
    } = await import(tsPath);
    const st = tsLoaded.check_fold_self_law_definedness();
    expect(st.passed).toBe(true);
    expect(st.tested).toBeGreaterThan(80);
  });
});

test('Wave 68: Option-Tournament O(1)-stack Left-Fold, lazy Ord then/cmp fusion, nested monoid chains, and multi-field ADT bumps', async () => {
  await withTempDir(async (dir) => {
    const file = join(dir, 'wave68.bend');
    writeFileSync(
      file,
      `import Base

type Ord is Data:
  KLt{}
  KEq{}
  KGt{}

type Job is Data:
  Job{id: Nat, prio: Nat, urgent: Bool, seq: Nat}

type PickJob is Data:
  JNone{}
  JSome{j: Job}

type TaggedCount is Data:
  TMiss{}
  THit{tag: U32, count: U32}

def cmp_n(a: Nat, b: Nat) -> Ord:
  match a b:
    case 0n 0n:
      KEq{}
    case 0n 1n+q:
      KLt{}
    case 1n+p 0n:
      KGt{}
    case 1n+p 1n+q:
      cmp_n(p, q)

def cmp_urg(a: Bool, b: Bool) -> Ord:
  match a b:
    case True{} True{}:
      KEq{}
    case True{} False{}:
      KLt{}
    case False{} True{}:
      KGt{}
    case False{} False{}:
      KEq{}

def then_ord(o: Ord, p: Ord) -> Ord:
  match o:
    case KEq{}:
      p
    case KLt{}:
      KLt{}
    case KGt{}:
      KGt{}

def is_ord_lt(o: Ord) -> Bool:
  match o:
    case KLt{}:
      True{}
    case KEq{}:
      False{}
    case KGt{}:
      False{}

def job_lt(a: Job, b: Job) -> Bool:
  match a b:
    case Job{ia, pa, ua, sa} Job{ib, pb, ub, sb}:
      is_ord_lt(then_ord(cmp_urg(ua, ub), then_ord(cmp_n(pa, pb), cmp_n(sa, sb))))

def pick_lt(x: Job, y: Job, b: Bool) -> PickJob:
  match b:
    case True{}:
      JSome{x}
    case False{}:
      JSome{y}

def step_best(+x: Job, r: PickJob) -> PickJob:
  match r:
    case JNone{}:
      JSome{x}
    case JSome{+y}:
      pick_lt(x, y, job_lt(x, y))

def best_job(xs: +List<Job>) -> PickJob:
  match xs:
    case []:
      JNone{}
    case +h<>t:
      step_best(h, best_job(t))

def job_prio(x: Job) -> Nat:
  match x:
    case Job{ix, px, ux, sx}:
      px

def step_non_assoc(+x: Job, r: PickJob) -> PickJob:
  match r:
    case JNone{}:
      JSome{x}
    case JSome{y}:
      pick_lt(x, y, is_ord_lt(cmp_n(job_prio(x), 3n)))

def bad_fold(xs: +List<Job>) -> PickJob:
  match xs:
    case []:
      JNone{}
    case +h<>t:
      step_non_assoc(h, bad_fold(t))

def nested_add_u32(xs: +List<U32>) -> U32:
  match xs:
    case []:
      0
    case h<>t:
      U32.add(h, U32.inc(U32.add(2, nested_add_u32(t))))

def nested_xor_u32(xs: +List<U32>) -> U32:
  match xs:
    case []:
      0
    case h<>t:
      U32.xor(h, U32.xor(7, nested_xor_u32(t)))

def bump_tagged(r: TaggedCount) -> TaggedCount:
  match r:
    case TMiss{}:
      TMiss{}
    case THit{tag, count}:
      THit{tag, U32.inc(count)}

def count_tagged.step(z: Bool, r: TaggedCount) -> TaggedCount:
  match z:
    case True{}:
      TMiss{}
    case False{}:
      bump_tagged(r)

def count_tagged(xs: +List<U32>, +target: U32) -> TaggedCount:
  match xs:
    case []:
      THit{target, 0}
    case h<>t:
      count_tagged.step(U32.is_eq(h, 0), count_tagged(t, target))

law best_self_law:
  for +xs: +List<Job>
  {best_job(xs) == best_job(xs) : PickJob}

def best_self_law(xs):
  {==}
`,
    );

    const book = await checkBendFile(file);
    const common = {
      functions: ['best_job', 'bad_fold', 'nested_add_u32', 'nested_xor_u32', 'count_tagged'],
      laws: ['best_self_law'],
      cap: 40,
      properties: 64,
    };
    const rsEm = book.emit({ ...common, target: { kind: 'rust-module', modelName: 'wave68', flags: [] } });
    const tsEm = book.emit({ ...common, target: { kind: 'ts-module', modelName: 'wave68', flags: [] } });
    const goEm = book.emit({ ...common, target: { kind: 'go-module', modelName: 'wave68', flags: [] } });
    const stsEm = book.emit({ ...common, target: { kind: 'sts-module', modelName: 'wave68', flags: [] } });
    if (rsEm.kind !== 'module' || tsEm.kind !== 'module' || goEm.kind !== 'module' || stsEm.kind !== 'module') {
      throw new Error('expected module outputs');
    }

    expect(rsEm.source).toContain('let mut __acc__: PickJob = PickJob::JNone;');
    expect(rsEm.source).not.toContain('pub fn then_ord(');
    expect(tsEm.source).not.toContain('__Rf_best_job');
    expect(goEm.source).toContain('var __acc__ Type_PickJob = Ctor_JNone{}');
    expect(goEm.source).toContain('var __res Type_PickJob = Ctor_JNone{}');
    expect(stsEm.source).not.toContain('__Rf_best_job');

    const badFoldStart = rsEm.source.indexOf('pub fn bad_fold(');
    expect(badFoldStart).toBeGreaterThan(0);
    const badFoldRs = rsEm.source.slice(badFoldStart, rsEm.source.indexOf('\npub fn law_best_self_law'));
    expect(badFoldRs).toContain('__rf_acc');
    expect(badFoldRs).not.toContain('let mut __acc__: PickJob');

    const tsPath = join(dir, 'wave68_mod.ts');
    writeFileSync(tsPath, tsEm.source);
    type JobVal = {
      readonly $: 'Job';
      readonly id: number;
      readonly prio: number;
      readonly urgent: boolean;
      readonly seq: number;
    };
    type PickJobVal = { readonly $: 'JNone' } | { readonly $: 'JSome'; readonly j: JobVal };
    type TaggedVal = { readonly $: 'TMiss' } | { readonly $: 'THit'; readonly tag: number; readonly count: number };
    type ModList<T> = { readonly $: 'Nil' } | { readonly $: 'Con'; readonly head: T; readonly tail: ModList<T> };
    const mod: {
      readonly best_job: (xs: ModList<JobVal>) => PickJobVal;
      readonly nested_add_u32: (xs: ModList<number>) => number;
      readonly nested_xor_u32: (xs: ModList<number>) => number;
      readonly count_tagged: (xs: ModList<number>, target: number) => TaggedVal;
      readonly check_best_self_law_definedness: () => { readonly passed: boolean; readonly tested: number };
    } = await import(tsPath);

    const jobs: ModList<JobVal> = {
      $: 'Con',
      head: { $: 'Job', id: 100, prio: 5, urgent: true, seq: 1 },
      tail: {
        $: 'Con',
        head: { $: 'Job', id: 200, prio: 5, urgent: true, seq: 1 },
        tail: {
          $: 'Con',
          head: { $: 'Job', id: 300, prio: 9, urgent: false, seq: 0 },
          tail: { $: 'Nil' },
        },
      },
    };
    expect(mod.best_job(jobs)).toEqual({
      $: 'JSome',
      j: { $: 'Job', id: 200, prio: 5, urgent: true, seq: 1 },
    });

    const u32List: ModList<number> = {
      $: 'Con',
      head: 10,
      tail: { $: 'Con', head: 20, tail: { $: 'Nil' } },
    };
    expect(mod.nested_add_u32(u32List)).toBe(36);
    expect(mod.nested_xor_u32(u32List)).toBe(30);
    expect(mod.count_tagged(u32List, 42)).toEqual({ $: 'THit', tag: 42, count: 2 });

    const st = mod.check_best_self_law_definedness();
    expect(st.passed).toBe(true);
  });
});

test('Wave 70: in-place unique-Rc Spine-CoW List-TRMC (__cow_snoc / Rc::get_mut) and branch-scoped last-use move narrowing preserve persistent sharing', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave70_cow.bend');
    writeFileSync(
      bendPath,
      `import Base

type Flag is Data:
  Keep{}
  Drop{}

type BoxSt is Data:
  BoxSt{items: +List<Flag>}

def has_drop(xs: +List<Flag>) -> Bool:
  match xs:
    case []:
      False{}
    case h<>t:
      match h:
        case Drop{}:
          True{}
        case Keep{}:
          has_drop(t)

def snoc_flag(xs: +List<Flag>, +y: Flag) -> +List<Flag>:
  match xs:
    case []:
      [y]
    case h<>t:
      h<>snoc_flag(t, y)

def drop_all(xs: +List<Flag>) -> +List<Flag>:
  match xs:
    case []:
      []
    case h<>t:
      match h:
        case Drop{}:
          drop_all(t)
        case Keep{}:
          Keep{}<>drop_all(t)

def drop_first(xs: +List<Flag>) -> +List<Flag>:
  match xs:
    case []:
      []
    case h<>t:
      match h:
        case Drop{}:
          t
        case Keep{}:
          Keep{}<>drop_first(t)

def admit_drop.step(found: Bool, items: +List<Flag>) -> BoxSt:
  match found:
    case True{}:
      BoxSt{items}
    case False{}:
      BoxSt{snoc_flag(items, Drop{})}

def admit_drop(st: BoxSt) -> BoxSt:
  match st:
    case BoxSt{+items}:
      admit_drop.step(has_drop(items), items)

law cow_self_law:
  for +xs: +List<Flag>
  {snoc_flag(xs, Keep{}) == snoc_flag(xs, Keep{}) : +List<Flag>}

def cow_self_law(xs):
  {==}
`,
    );
    const book = await checkBendFile(bendPath);
    const rsEm = book.emit({
      functions: ['has_drop', 'snoc_flag', 'drop_all', 'drop_first', 'admit_drop'],
      laws: ['cow_self_law'],
      cap: 16,
      properties: 32,
      target: { kind: 'rust-module', modelName: 'wave70_cow', flags: [] },
    });
    if (rsEm.kind !== 'module') throw new Error('expected rust module');
    const rsSrc = rsEm.source;
    expect(rsSrc).toContain('fn __cow_snoc<T: Copy>');
    expect(rsSrc).toContain('Rc::get_mut(__cur)');
    expect(rsSrc).toContain('BoxSt::BoxSt(snoc_flag(');
    const admitIdx = rsSrc.indexOf('pub fn admit_drop(');
    const admitFn = rsSrc.slice(admitIdx, rsSrc.indexOf('\n}\n', admitIdx));
    expect(admitFn).not.toContain('__ro_snoc_flag(&*');

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const modPath = join(dir, 'wave70_mod.rs');
      const drvPath = join(dir, 'wave70_drv.rs');
      const binPath = join(dir, 'wave70_bin');
      writeFileSync(modPath, rsSrc);
      writeFileSync(
        drvPath,
        `use std::rc::Rc;
#[path = "wave70_mod.rs"]
mod m;
use m::*;

fn to_vec(mut xs: &List<Flag>) -> Vec<u8> {
  let mut out = Vec::new();
  while let List::Con(h, t) = xs {
    out.push(match h { Flag::Keep => 1, Flag::Drop => 0 });
    xs = &**t;
  }
  out
}

fn main() {
  let mut l = Rc::new(List::Nil);
  l = snoc_flag(l, Flag::Keep);
  l = snoc_flag(l, Flag::Drop);
  l = snoc_flag(l, Flag::Drop);
  l = snoc_flag(l, Flag::Keep);
  assert_eq!(to_vec(&*l), vec![1, 0, 0, 1]);

  let shared = Rc::clone(&l);
  let appended = snoc_flag(Rc::clone(&l), Flag::Keep);
  let dropped_one = drop_first(Rc::clone(&l));
  let dropped_all = drop_all(l);
  assert_eq!(to_vec(&*shared), vec![1, 0, 0, 1]);
  assert_eq!(to_vec(&*appended), vec![1, 0, 0, 1, 1]);
  assert_eq!(to_vec(&*dropped_one), vec![1, 0, 1]);
  assert_eq!(to_vec(&*dropped_all), vec![1, 1]);

  let u1 = drop_first(appended);
  assert_eq!(to_vec(&*u1), vec![1, 0, 1, 1]);
  let u2 = drop_all(u1);
  assert_eq!(to_vec(&*u2), vec![1, 1, 1]);
  let BoxSt::BoxSt(u3) = admit_drop(BoxSt::BoxSt(u2));
  assert_eq!(to_vec(&*u3), vec![1, 1, 1, 0]);
}
`,
      );
      const rc = spawnSync(rustc, ['--edition', '2024', '-O', drvPath, '-o', binPath], { encoding: 'utf8' });
      expect(rc.stderr).toBe('');
      expect(rc.status).toBe(0);
      const run = spawnSync(binPath, [], { encoding: 'utf8' });
      expect(run.status).toBe(0);
    }
  });
});
