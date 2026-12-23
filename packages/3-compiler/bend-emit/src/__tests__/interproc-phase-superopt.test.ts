import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { checkBendFile } from '../emit.js';
import { findTool, getExportFn, withTempDir } from './sts-test-helpers.js';

test('Wave 16: let-init call CSE, nested record-chain & Bool-guard splicing, nullary-eq/tag-pred borrowing, and Record-TRMC across Ctor-ANF', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'wave16_superopt.bend');
    writeFileSync(
      modelPath,
      `import Base

type Mode is Data:
  MRead{}
  MWrite{}
  MAdmin{}

type Sub is Data:
  Sub{+flag: Bool, +weight: Nat}

type Item is Data:
  Item{+id: Nat, +mode: Mode, +sub: Sub, payload: +List<Nat>}

type PairOut is Data:
  PairOut{+freed: Nat, items: +List<Nat>}

type StepAcc is Data:
  StepAcc{+total: Nat, out: +List<Nat>}

def nat_add_p(+a: Nat, +b: Nat) -> Nat:
  match a:
    case 0n:
      b
    case 1n+p:
      1n+nat_add_p(p, b)

def mode_same(+a: Mode, +b: Mode) -> Bool:
  match a:
    case MRead{}:
      match b:
        case MRead{}:
          True{}
        case MWrite{}:
          False{}
        case MAdmin{}:
          False{}
    case MWrite{}:
      match b:
        case MRead{}:
          False{}
        case MWrite{}:
          True{}
        case MAdmin{}:
          False{}
    case MAdmin{}:
      match b:
        case MRead{}:
          False{}
        case MWrite{}:
          False{}
        case MAdmin{}:
          True{}

def is_admin(+m: Mode) -> Bool:
  match m:
    case MRead{}:
      False{}
    case MWrite{}:
      False{}
    case MAdmin{}:
      True{}

def item_flag(+it: Item) -> Bool:
  match it:
    case Item{+id, +mode, sub, +payload}:
      match sub:
        case Sub{flag, +weight}:
          flag

def item_is_admin(+it: Item) -> Bool:
  match it:
    case Item{+id, mode, +sub, +payload}:
      is_admin(mode)

def item_id(+it: Item) -> Nat:
  match it:
    case Item{id, +mode, +sub, +payload}:
      id

def classify_rank(fl: Bool, adm: Bool, +id: Nat) -> Nat:
  match fl:
    case True{}:
      id
    case False{}:
      match adm:
        case True{}:
          nat_add_p(id, 10n)
        case False{}:
          nat_add_p(id, 20n)

def item_rank(+it: Item) -> Nat:
  classify_rank(item_flag(it), item_is_admin(it), item_id(it))

def bool_or(a: Bool, +b: Bool) -> Bool:
  match a:
    case True{}:
      True{}
    case False{}:
      b

def has_matching_mode(+target: Mode, +xs: +List<Item>) -> Bool:
  match xs:
    case []:
      False{}
    case h <> t:
      match h:
        case Item{+id, mode, +sub, +payload}:
          bool_or(mode_same(target, mode), has_matching_mode(target, t))

def pair_freed(+p: PairOut) -> Nat:
  match p:
    case PairOut{freed, +items}:
      freed

def pair_items(+p: PairOut) -> +List<Nat>:
  match p:
    case PairOut{+freed, items}:
      items

def step_total(+s: StepAcc) -> Nat:
  match s:
    case StepAcc{total, +out}:
      total

def step_out(+s: StepAcc) -> +List<Nat>:
  match s:
    case StepAcc{+total, out}:
      out

def split_one(+x: Nat) -> PairOut:
  PairOut{1n+x, [x]}

def wrap_step(+x: Nat) -> PairOut:
  PairOut{pair_freed(split_one(x)), pair_items(split_one(x))}

def accum_trmc(+xs: +List<Nat>) -> StepAcc:
  match xs:
    case []:
      StepAcc{0n, []}
    case +h <> t:
      StepAcc{nat_add_p(pair_freed(wrap_step(h)), step_total(accum_trmc(t))), pair_freed(wrap_step(h)) <> step_out(accum_trmc(t))}

law rank_flag_true:
  {item_rank(Item{7n, MRead{}, Sub{True{}, 3n}, []}) == 7n : Nat}

def rank_flag_true():
  {==}

law mode_match_found:
  {has_matching_mode(MWrite{}, [Item{1n, MRead{}, Sub{False{}, 0n}, []}, Item{2n, MWrite{}, Sub{True{}, 0n}, []}]) == True{} : Bool}

def mode_match_found():
  {==}

law accum_trmc_two:
  {step_total(accum_trmc([3n, 4n])) == 9n : Nat}

def accum_trmc_two():
  {==}
`,
    );

    const book = await checkBendFile(modelPath);
    const fns = ['item_rank', 'has_matching_mode', 'accum_trmc'];
    const laws = ['rank_flag_true', 'mode_match_found', 'accum_trmc_two'];
    const stsEm = book.emit({
      target: {
        kind: 'sts-module',
        natRepr: 'u32',
        modelName: 'wave16_superopt.bend',
        flags: ['--sts-module', '--proven-kernel', '--nat-repr', 'u32'],
      },
      functions: fns,
      laws,
      claimMode: 'proven-kernel',
    });
    const rsEm = book.emit({
      target: {
        kind: 'rust-module',
        modelName: 'wave16_superopt.bend',
        flags: ['--rust-module', '--proven-kernel'],
      },
      functions: fns,
      laws,
      claimMode: 'proven-kernel',
    });
    if (stsEm.kind !== 'module' || rsEm.kind !== 'module') throw new Error('expected module');

    // 1. Single-use continuation classify_rank + nested record chain item_flag + Bool-guard item_is_admin all inline & fuse!
    const rsRank = rsEm.source.split('pub fn item_rank(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsRank).not.toContain('classify_rank');
    expect(rsRank).not.toContain('item_flag');
    expect(rsRank).not.toContain('item_is_admin');
    expect(rsRank).not.toContain('item_id');
    expect(rsRank).not.toContain('.clone()');
    expect(stsEm.source).not.toContain('classify_rank');

    // 2. Nullary-ADT equality borrows &Mode with zero .clone() on target or mode, and tail t__ is &Rc<List<Item>> (no eager clone on match True)!
    const rsHasMode = rsEm.source.split('pub fn has_matching_mode(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsHasMode).not.toContain('mode_same');
    expect(rsHasMode).not.toMatch(/target_\d+\.clone\(\)/);
    expect(rsHasMode).toContain('&List<Item> = &**t__;');
    expect(rsHasMode).not.toContain('.clone()');

    // 3. Constructor-ANF + 2-pass share+hoist promotes accum_trmc to an iterative Record-TRMC loop with zero self-recursion and deduplicates split_one!
    const rsAccum = rsEm.source.split('pub fn accum_trmc(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsAccum).toContain('loop {');
    expect(rsAccum).not.toContain('accum_trmc(');
    expect((rsAccum.match(/split_one\(/g) ?? []).length).toBeLessThanOrEqual(1);

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave16.rs');
      writeFileSync(rsFile, rsEm.source);
      const rc = spawnSync(
        rustc,
        ['--edition', '2024', '--crate-type', 'lib', rsFile, '-o', join(dir, 'libwave16.rlib')],
        { encoding: 'utf8' },
      );
      expect(rc.status).toBe(0);
    }
  });
});

test('2-pass shareCalls + hoistSingleCtorRecordMatches never shadows outer __rp_ bindings and emits zero unused_braces in Rust', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'prom_lanes_shadow.bend');
    writeFileSync(
      modelPath,
      `import Base

type Mode is Data:
  MFast{}
  MSlow{}

type Lane is Data:
  Lane{front: +List<Nat>, staged: +List<Nat>}

type SplitRes is Data:
  Split{taken: +List<Nat>, kept: +List<Nat>}

type PromRes is Data:
  Prom{out_lanes: +List<Lane>, +rem_budget: Nat}

def mode_eq(+a: Mode, +b: Mode) -> Bool:
  match a:
    case MFast{}:
      match b:
        case MFast{}:
          True{}
        case MSlow{}:
          False{}
    case MSlow{}:
      match b:
        case MFast{}:
          False{}
        case MSlow{}:
          True{}

def lane_front(l: Lane) -> +List<Nat>:
  match l:
    case Lane{front, staged}:
      front

def lane_staged(l: Lane) -> +List<Nat>:
  match l:
    case Lane{front, staged}:
      staged

def sp_taken(s: SplitRes) -> +List<Nat>:
  match s:
    case Split{taken, kept}:
      taken

def sp_kept(s: SplitRes) -> +List<Nat>:
  match s:
    case Split{taken, kept}:
      kept

def split_budget(xs: +List<Nat>, +b: Nat) -> SplitRes:
  match xs:
    case []:
      Split{[], []}
    case h<>t:
      match b:
        case 0n:
          Split{[], h<>t}
        case 1n+bp:
          Split{[h], t}

def prepend_all(xs: +List<Nat>, dst: +List<Nat>) -> +List<Nat>:
  match xs:
    case []:
      dst
    case h<>t:
      h<>prepend_all(t, dst)

def prom_lanes(ls: +List<Lane>, +b: Nat) -> +List<Lane>:
  match ls:
    case []:
      []
    case Con{+head, +tail}:
      Lane{prepend_all(sp_taken(split_budget(lane_staged(head), b)), lane_front(head)), sp_kept(split_budget(lane_staged(head), b))}<>prom_lanes(tail, b)

def second_nat(xs: +List<Nat>) -> Nat:
  match xs:
    case []:
      0n
    case x0<>xs1:
      match xs1:
        case []:
          0n
        case x1<>xs2:
          x1

def first_lane_second_front(ls: +List<Lane>) -> Nat:
  match ls:
    case []:
      0n
    case l0<>rest_ls:
      second_nat(lane_front(l0))

def preserve_front_after_eq(+ok: Bool) -> Nat:
  match ok:
    case False{}:
      0n
    case True{}:
      first_lane_second_front(prom_lanes([Lane{[6n], [1n]}], 1n))

def preserve_front_check(+m: Mode) -> Nat:
  preserve_front_after_eq(mode_eq(m, MFast{}))

law preserve_front_law:
  {preserve_front_check(MFast{}) == 6n : Nat}

def preserve_front_law():
  {==}
`,
    );

    const book = await checkBendFile(modelPath);
    const fns = [
      'mode_eq',
      'lane_front',
      'lane_staged',
      'sp_taken',
      'sp_kept',
      'split_budget',
      'prepend_all',
      'prom_lanes',
      'second_nat',
      'first_lane_second_front',
      'preserve_front_after_eq',
      'preserve_front_check',
    ];
    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'prom_lanes_shadow.bend', flags: ['--ts-module', '--proven-kernel'] },
      functions: fns,
      laws: ['preserve_front_law'],
      claimMode: 'proven-kernel',
    });
    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'prom_lanes_shadow.bend', flags: ['--rust-module', '--proven-kernel'] },
      functions: fns,
      laws: ['preserve_front_law'],
      claimMode: 'proven-kernel',
    });
    if (tsEm.kind !== 'module' || rsEm.kind !== 'module') throw new Error('expected module');

    const tsFile = join(dir, 'prom_lanes_shadow.ts');
    writeFileSync(tsFile, tsEm.source);
    const loaded: unknown = await import(tsFile);
    const checkFn = getExportFn(loaded, 'preserve_front_check');
    expect(checkFn({ $: 'MFast' })).toBe(6);
    expect(rsEm.source).not.toContain('{ &');

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'prom_lanes_shadow.rs');
      writeFileSync(rsFile, rsEm.source);
      const rc = spawnSync(
        rustc,
        ['-D', 'warnings', '--edition', '2024', '--crate-type', 'lib', rsFile, '-o', join(dir, 'libprom.rlib')],
        { encoding: 'utf8' },
      );
      if (rc.status !== 0) throw new Error(rc.stderr);
      expect(rc.status).toBe(0);
    }
  });
});

test('Wave 19: derives Copy on nested scalar ADTs, emits zero-clone __ro_ list slice workers, shares dominator calls across lets, and collapses majority switch arms across backends', async () => {
  const src = `import Base

type Tag is Data:
  TagNone{}
  TagCpu{}
  TagMem{}
  TagAlone{}
  TagLock{}

type PairScalar is Data:
  MkPair{+tag: Tag, +weight: Nat}

type BoxList is Data:
  MkBox{items: +List<PairScalar>, +extra: Nat}

def nat_add_p(+a: Nat, +b: Nat) -> Nat:
  match a:
    case 0n:
      b
    case 1n+p:
      1n+nat_add_p(p, b)

def first_tag(+prev: Tag, +next: Tag) -> Tag:
  match prev:
    case TagNone{}:
      next
    case TagCpu{}:
      TagCpu{}
    case TagMem{}:
      TagMem{}
    case TagAlone{}:
      TagAlone{}
    case TagLock{}:
      TagLock{}

def sum_weights(xs: +List<PairScalar>) -> Nat:
  match xs:
    case []:
      0n
    case p<>rest:
      match p:
        case MkPair{t, w}:
          nat_add_p(w, sum_weights(rest))

def count_items(xs: +List<PairScalar>) -> Nat:
  match xs:
    case []:
      0n
    case _<>rest:
      1n+count_items(rest)

def pair_tag(+p: PairScalar) -> Tag:
  match p:
    case MkPair{pt, pw}:
      pt

def pair_weight(+p: PairScalar) -> Nat:
  match p:
    case MkPair{pt, pw}:
      pw

def choose_metric(+t1: Tag, +base: Nat, +cnt: Nat, +repeat_base: Nat, +w2: Nat) -> Nat:
  match t1:
    case TagNone{}:
      nat_add_p(base, cnt)
    case TagCpu{}:
      nat_add_p(repeat_base, w2)
    case TagMem{}:
      nat_add_p(repeat_base, w2)
    case TagAlone{}:
      nat_add_p(repeat_base, w2)
    case TagLock{}:
      nat_add_p(repeat_base, w2)

def combine_metrics(+xs: +List<PairScalar>, +p: PairScalar, +fallback_tag: Tag) -> Nat:
  base = sum_weights(xs)
  cnt = count_items(xs)
  t1 = first_tag(pair_tag(p), fallback_tag)
  w2 = pair_weight(p)
  repeat_base = sum_weights(xs)
  choose_metric(t1, base, cnt, repeat_base, w2)

def box_items(b: BoxList) -> +List<PairScalar>:
  match b:
    case MkBox{items, extra}:
      items

def box_extra(b: BoxList) -> Nat:
  match b:
    case MkBox{items, extra}:
      extra

def combine_box_and_sum(b: BoxList, +s: Nat) -> Nat:
  nat_add_p(box_extra(b), s)

def eval_box_root_borrow(+b: BoxList) -> Nat:
  combine_box_and_sum(b, sum_weights(box_items(b)))

law metrics_empty:
  {combine_metrics([], MkPair{TagNone{}, 7n}, TagCpu{}) == 7n : Nat}

def metrics_empty():
  {==}

law box_empty:
  {eval_box_root_borrow(MkBox{[], 3n}) == 3n : Nat}

def box_empty():
  {==}
`;

  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave19_superopt.bend');
    writeFileSync(bendPath, src);
    const book = await checkBendFile(bendPath);
    const fns = [
      'nat_add_p',
      'first_tag',
      'sum_weights',
      'count_items',
      'pair_tag',
      'pair_weight',
      'choose_metric',
      'combine_metrics',
      'box_items',
      'box_extra',
      'combine_box_and_sum',
      'eval_box_root_borrow',
    ];
    const laws = ['metrics_empty', 'box_empty'];

    const stsEm = book.emit({
      target: {
        kind: 'sts-module',
        natRepr: 'u32',
        modelName: 'wave19_superopt.bend',
        flags: ['--sts-module', '--proven-kernel', '--nat-repr', 'u32'],
      },
      claimMode: 'proven-kernel',
      functions: fns,
      laws,
    });
    const rsEm = book.emit({
      target: {
        kind: 'rust-module',
        modelName: 'wave19_superopt.bend',
        flags: ['--rust-module'],
      },
      claimMode: 'claimed',
      functions: fns,
      laws,
    });
    const goEm = book.emit({
      target: {
        kind: 'go-module',
        modelName: 'wave19_superopt.bend',
        flags: ['--go-module', '--proven-kernel'],
      },
      claimMode: 'proven-kernel',
      functions: fns,
      laws,
    });
    const cEm = book.emit({
      target: {
        kind: 'c-module',
        modelName: 'wave19_superopt.bend',
        flags: ['--c-module', '--c-arena', '--proven-kernel'],
        prefix: 'w19',
        arena: true,
      },
      claimMode: 'proven-kernel',
      functions: fns,
      laws,
    });
    if (stsEm.kind !== 'module' || rsEm.kind !== 'module' || goEm.kind !== 'module' || cEm.kind !== 'c-module') {
      throw new Error('unexpected emission kind');
    }

    // 1. Both Tag and nested PairScalar derive Copy, and combine_metrics + workers have ZERO .clone() calls!
    expect(rsEm.source).toContain('#[derive(Copy, Clone, PartialEq)]\npub enum Tag');
    expect(rsEm.source).toContain('#[derive(Copy, Clone, PartialEq)]\npub enum PairScalar');
    expect(rsEm.source).toContain('fn __ro_sum_weights<');
    expect(rsEm.source).toContain('fn __ro_count_items<');
    const rsCombine = rsEm.source.split('pub fn combine_metrics(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsCombine).not.toContain('.clone()');

    // 2. Dominator shareCalls deduplicates sum_weights(xs) across let bindings (called at most once in combine_metrics)!
    const stsCombine = stsEm.source.split('export function combine_metrics(')[1]?.split('\n}\n')[0] ?? '';
    expect((stsCombine.match(/sum_weights\(/g) ?? []).length).toBe(1);

    // 3. Majority-arm collapse collapses 4 duplicate TagCpu..TagLock arms into default / _ across STS, Rust, Go, and C11!
    const stsFirst = stsEm.source.split('export function first_tag(')[1]?.split('\n}\n')[0] ?? '';
    expect((stsFirst.match(/case /g) ?? []).length).toBe(1);
    expect(stsFirst).toContain('default:');
    const rsFirst = rsEm.source.split('pub fn first_tag(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsFirst).toContain('_ =>');
    const goFirst = goEm.source.split('func Fn_first_tag(')[1]?.split('\n}\n')[0] ?? '';
    expect((goFirst.match(/case /g) ?? []).length).toBe(1);
    const cFirst = cEm.source.split('w19_first_tag(')[2]?.split('\n}\n')[0] ?? '';
    expect((cFirst.match(/case /g) ?? []).length).toBe(1);

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave19.rs');
      writeFileSync(
        rsFile,
        `${rsEm.source}
fn main() {
  let stats = check_metrics_empty_definedness();
  assert!(stats.passed());
  let xs = Rc::new(List::Con(PairScalar::MkPair(Tag::TagMem, 10), Rc::new(List::Con(PairScalar::MkPair(Tag::TagLock, 5), Rc::new(List::Nil)))));
  assert_eq!(combine_metrics(xs.clone(), PairScalar::MkPair(Tag::TagNone, 7), Tag::TagCpu), 22);
  assert_eq!(combine_metrics(xs.clone(), PairScalar::MkPair(Tag::TagNone, 7), Tag::TagNone), 17);
  assert_eq!(eval_box_root_borrow(BoxList::MkBox(xs, 3)), 18);
}
`,
      );
      const binFile = join(dir, 'wave19_bin');
      const rc = spawnSync(rustc, ['--edition', '2024', '-D', 'warnings', rsFile, '-o', binFile], {
        encoding: 'utf8',
      });
      if (rc.status !== 0) throw new Error(`rustc -D warnings failed:\n${rc.stderr}`);
      const run = spawnSync(binFile, [], { encoding: 'utf8' });
      expect(run.status).toBe(0);
    }
  });
});

test('Wave 25: generalizes &Adt zero-clone borrows, borrow-before-move TCO/call hoisting, Copy-element TRMC append, and law move elision', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'wave25_superopt.bend');
    writeFileSync(
      modelPath,
      `import Base

type Chunk is Data:
  Chunk{items: +List<Nat>}

type Hold is Data:
  Hold{grants: +List<Nat>, +limit: Nat}

type State is Data:
  State{queue: +List<Nat>, +hold: Hold, +now: Nat}

def nat_add_p(+a: Nat, +b: Nat) -> Nat:
  match a:
    case 0n:
      b
    case 1n+p:
      1n+nat_add_p(p, b)

def list_len(xs: +List<Nat>) -> Nat:
  match xs:
    case []:
      0n
    case _<>t:
      1n+list_len(t)

def list_cat(a: +List<Nat>, b: +List<Nat>) -> +List<Nat>:
  match a:
    case []:
      b
    case h<>t:
      h<>list_cat(t, b)

def flatten_lists(xss: +List<Chunk>) -> +List<Nat>:
  match xss:
    case []:
      []
    case h<>t:
      match h:
        case Chunk{items}:
          list_cat(items, flatten_lists(t))

def nat_le(+a: Nat, +b: Nat) -> Bool:
  match a:
    case 0n:
      True{}
    case 1n+pa:
      match b:
        case 0n:
          False{}
        case 1n+pb:
          nat_le(pa, pb)

def hold_fits(+x: Nat, +h: Hold) -> Bool:
  match h:
    case Hold{grants, limit}:
      nat_le(nat_add_p(list_len(grants), x), limit)

def bool_to_one(+ok: Bool) -> Nat:
  match ok:
    case True{}:
      1n
    case False{}:
      0n

def count_fitting(xs: +List<Nat>, +h: Hold) -> Nat:
  match xs:
    case []:
      0n
    case x<>t:
      nat_add_p(bool_to_one(hold_fits(x, h)), count_fitting(t, h))

def finish_state(+n: Nat, +s: State, +fit_cnt: Nat) -> Nat:
  match s:
    case State{queue, hold, now}:
      match hold:
        case Hold{grants, limit}:
          nat_add_p(nat_add_p(n, fit_cnt), nat_add_p(list_len(queue), nat_add_p(list_len(grants), nat_add_p(limit, now))))

def step_loop(+fuel: Nat, +s: State, +acc: Nat) -> Nat:
  match fuel:
    case 0n:
      finish_state(0n, s, acc)
    case 1n+pf:
      match s:
        case State{queue, hold, now}:
          next_s : State = State{queue, hold, 1n+now}
          step_loop(pf, next_s, nat_add_p(acc, count_fitting(queue, hold)))

def eval_state(+s: State) -> Nat:
  match s:
    case State{queue, hold, now}:
      finish_state(list_len(queue), State{queue, hold, now}, count_fitting(queue, hold))

law zero_fuel_law:
  for +s: State
  {nat_le(0n, eval_state(s)) == True{} : Bool}

def zero_fuel_law(s):
  {==}

law step_zero_law:
  for +s: State
  {nat_le(0n, step_loop(0n, s, 0n)) == True{} : Bool}

def step_zero_law(s):
  {==}

law flat_nil_law:
  {list_len(flatten_lists([])) == 0n : Nat}

def flat_nil_law():
  {==}
`,
    );

    const book = await checkBendFile(modelPath);
    const rsStateOnly = book.emit({
      target: { kind: 'rust-module', modelName: 'wave25_superopt.bend', flags: ['--rust-module'] },
      claimMode: 'claimed',
      functions: ['hold_fits', 'count_fitting', 'finish_state', 'step_loop', 'eval_state'],
      laws: ['zero_fuel_law', 'step_zero_law'],
    });
    if (rsStateOnly.kind !== 'module') throw new Error('expected Rust module');
    // Dead list_append helper is elided and the ENTIRE emitted Rust module has ZERO .clone() calls!
    expect(rsStateOnly.source).not.toContain('fn list_append<');
    expect(rsStateOnly.source).not.toContain('.clone()');
    expect(rsStateOnly.source).toContain('fn __ro_eval_state<');
    expect(rsStateOnly.source).toContain("&'a State");
    expect(rsStateOnly.source).toContain('fn __ro_count_fitting<');
    expect(rsStateOnly.source).toContain("&'a Hold");

    const rsFull = book.emit({
      target: { kind: 'rust-module', modelName: 'wave25_superopt.bend', flags: ['--rust-module'] },
      claimMode: 'claimed',
      functions: ['flatten_lists', 'hold_fits', 'count_fitting', 'finish_state', 'step_loop', 'eval_state'],
      laws: ['zero_fuel_law', 'step_zero_law', 'flat_nil_law'],
    });
    if (rsFull.kind !== 'module') throw new Error('expected Rust module');
    expect(rsFull.source).toContain('__trmc_acc.push(*__h)');
    for (const fnName of [
      '__ro_eval_state',
      '__ro_count_fitting',
      'step_loop',
      'eval_state',
      '__ro_flatten_lists',
      'law_zero_fuel_law',
    ]) {
      const fnBody = rsFull.source.split(`fn ${fnName}`)[1]?.split('\n}\n')[0] ?? '';
      expect(fnBody.length).toBeGreaterThan(0);
      expect(fnBody).not.toContain('.clone()');
    }

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave25.rs');
      writeFileSync(
        rsFile,
        `${rsFull.source}
fn main() {
  assert!(check_zero_fuel_law_definedness().passed());
  assert!(check_step_zero_law_definedness().passed());
  assert!(check_flat_nil_law_definedness().passed());
  let g = Rc::new(List::Con(1, Rc::new(List::Nil)));
  let q = Rc::new(List::Con(2, Rc::new(List::Con(5, Rc::new(List::Nil)))));
  let s = State::State(q.clone(), Hold::Hold(g, 4), 10);
  assert_eq!(eval_state(s.clone()), 20);
  assert_eq!(step_loop(3, s, 0), 23);
  let chunks = Rc::new(List::Con(Chunk::Chunk(q), Rc::new(List::Nil)));
  assert_eq!(list_len(flatten_lists(chunks)), 2);
}
`,
      );
      const binFile = join(dir, 'wave25_bin');
      const rc = spawnSync(rustc, ['--edition', '2024', '-D', 'warnings', rsFile, '-o', binFile], {
        encoding: 'utf8',
      });
      if (rc.status !== 0) throw new Error(`rustc -D warnings failed:\n${rc.stderr}`);
      const run = spawnSync(binFile, [], { encoding: 'utf8' });
      expect(run.status).toBe(0);
    }
  });
});

test('Wave 27: guard-first demand sinking, post-Record-TRMC pure dead-let pruning, Copy list_append, ctor borrow-before-move hoisting, un-eta move-match, and borrow-aware law ordering', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'wave27_superopt.bend');
    writeFileSync(
      modelPath,
      `import Base

type Plan is Data:
  Refused{}
  Runs{names: +List<Nat>}

type Boxed is Data:
  Boxed{items: +List<Nat>, +tag: Nat}

type Ledger is Data:
  Ledger{+cap: Nat, items: +List<Nat>, +extra: Nat}

def and_b(+a: Bool, +b: Bool) -> Bool:
  match a:
    case True{}:
      b
    case False{}:
      False{}

def nat_eq(+a: Nat, +b: Nat) -> Bool:
  match a:
    case 0n:
      match b:
        case 0n:
          True{}
        case 1n+_:
          False{}
    case 1n+ap:
      match b:
        case 0n:
          False{}
        case 1n+bp:
          nat_eq(ap, bp)

def list_nonempty(xs: +List<Nat>) -> Bool:
  match xs:
    case []:
      False{}
    case +_<>+_:
      True{}

def list_len(xs: +List<Nat>) -> Nat:
  match xs:
    case []:
      0n
    case _<>t:
      1n+list_len(t)

def list_cat(a: +List<Nat>, b: +List<Nat>) -> +List<Nat>:
  match a:
    case []:
      b
    case h<>t:
      h<>list_cat(t, b)

def box_ok(+b: Boxed) -> Bool:
  match b:
    case Boxed{_, tag}:
      nat_eq(tag, 1n)

def box_expand(+b: Boxed) -> +List<Nat>:
  match b:
    case Boxed{items, _}:
      list_cat(items, [0n])

def guard_plan(+ok: Bool, ns: +List<Nat>) -> Plan:
  match ok:
    case True{}:
      Runs{ns}
    case False{}:
      Refused{}

def plan_box(+b: Boxed) -> Plan:
  guard_plan(and_b(list_nonempty(box_expand(b)), box_ok(b)), box_expand(b))

def update_ledger(+l: Ledger, +x: Nat) -> Ledger:
  match l:
    case Ledger{cap, items, extra}:
      match x:
        case 0n:
          Ledger{cap, items, extra}
        case 1n+_:
          Ledger{cap, x<>items, list_len(items)}

def consume_box(+b: Boxed) -> +List<Nat>:
  match b:
    case Boxed{items, _}:
      items

law plan_refused_law:
  {plan_box(Boxed{[], 0n}) == Refused{} : Plan}

def plan_refused_law():
  {==}

law ledger_noop_law:
  for +l: Ledger
  {update_ledger(l, 0n) == l : Ledger}

def ledger_noop_law(l):
  match l:
    case Ledger{_, _, _}:
      {==}

def box_item_count(+b: Boxed) -> Nat:
  match b:
    case Boxed{items, _}:
      list_len(items)

law borrow_vs_move_law:
  for +b: Boxed
  {list_len(consume_box(b)) == box_item_count(b) : Nat}

def borrow_vs_move_law(b):
  match b:
    case Boxed{_, _}:
      {==}
`,
    );

    const book = await checkBendFile(modelPath);
    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'wave27_superopt.bend', flags: ['--rust-module'] },
      claimMode: 'claimed',
      functions: ['plan_box', 'update_ledger', 'consume_box'],
      laws: ['plan_refused_law', 'ledger_noop_law', 'borrow_vs_move_law'],
    });
    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'wave27_superopt.bend', flags: ['--ts-module'] },
      claimMode: 'code-only',
      functions: ['plan_box', 'update_ledger'],
    });
    if (rsEm.kind !== 'module' || tsEm.kind !== 'module') throw new Error('expected module emission');

    // 1. Copy-element list_append<T: Copy> uses *h with ZERO .clone() calls in the ENTIRE Rust module!
    expect(rsEm.source).toContain('fn list_append<T: Copy>');
    expect(rsEm.source).not.toContain('.clone()');

    // 2. Guard-first demand sinking evaluates box_ok BEFORE box_expand in both TS and Rust!
    const tsPlan = tsEm.source.split('export function plan_box(')[1]?.split('\n}\n')[0] ?? '';
    expect(tsPlan.indexOf('=== 1')).toBeGreaterThan(-1);
    expect(tsPlan.indexOf('list_append')).toBeGreaterThan(tsPlan.indexOf('=== 1'));

    // 3. Constructor borrow-before-move hoisting + un-eta move-match destructures update_ledger with 0 clones!
    const rsLedger = rsEm.source.split('pub fn update_ledger(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsLedger).toMatch(/let Ledger::Ledger\(.*\) = l_|match l_/);
    expect(rsLedger).not.toContain('= &l_');
    expect(rsLedger).not.toContain('match &l_');
    expect(rsLedger).not.toContain('.clone()');

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave27.rs');
      writeFileSync(
        rsFile,
        `${rsEm.source}
fn main() {
  assert!(check_plan_refused_law_definedness().passed());
  assert!(check_ledger_noop_law_definedness().passed());
  assert!(check_borrow_vs_move_law_definedness().passed());
  let xs = Rc::new(List::Con(7, Rc::new(List::Nil)));
  let bad = plan_box(Boxed::Boxed(xs.clone(), 0));
  assert!(bad == Plan::Refused);
  let good = plan_box(Boxed::Boxed(xs.clone(), 1));
  assert!(matches!(good, Plan::Runs(_)));
  let l0 = Ledger::Ledger(8, xs, 0);
  let l1 = update_ledger(l0, 9);
  assert!(matches!(l1, Ledger::Ledger(8, _, 1)));
}
`,
      );
      const binFile = join(dir, 'wave27_bin');
      const rc = spawnSync(rustc, ['--edition', '2024', '-D', 'warnings', rsFile, '-o', binFile], {
        encoding: 'utf8',
      });
      if (rc.status !== 0) throw new Error(`rustc -D warnings failed:\n${rc.stderr}`);
      const run = spawnSync(binFile, [], { encoding: 'utf8' });
      expect(run.status).toBe(0);
    }
  });
});

test('Wave 29: cons heap-allocation CSE, paired list projector fusion with &List::Nil, STS/TS zero-field ADT singletons, and Rust &Rc<List<T>> TCO loop cursor', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave29.bend');
    writeFileSync(
      bendPath,
      `import Base

type Tag is Data:
  TNone{}
  TSome{+val: Nat}

def head_or_none(ts: +List<Tag>) -> Tag:
  match ts:
    case []:
      TNone{}
    case +h<>+_:
      h

def tail_or_nil(ts: +List<Tag>) -> +List<Tag>:
  match ts:
    case []:
      []
    case +_<>t:
      t

def tag_val(+t: Tag) -> Nat:
  match t:
    case TNone{}:
      0n
    case TSome{val}:
      val

def zip_sum(xs: +List<Nat>, +ts: +List<Tag>) -> +List<Nat>:
  match xs:
    case []:
      []
    case +x<>xt:
      (tag_val(head_or_none(ts)) + x : Nat)<>zip_sum(xt, tail_or_nil(ts))

def not_b(+b: Bool) -> Bool:
  match b:
    case True{}:
      False{}
    case False{}:
      True{}

def has_at_least_two(xs: +List<Nat>) -> Bool:
  match xs:
    case []:
      False{}
    case +_<>t1:
      match t1:
        case []:
          False{}
        case _<>_:
          True{}

def push_while_short(+n: Nat, +acc: +List<Nat>, +ok: Bool) -> +List<Nat>:
  match n:
    case 0n:
      acc
    case 1n+p:
      match ok:
        case False{}:
          acc
        case True{}:
          push_while_short(p, p<>acc, not_b(has_at_least_two(p<>acc)))

def nat_gt(+a: Nat, +b: Nat) -> Bool:
  match a:
    case 0n:
      False{}
    case 1n+ap:
      match b:
        case 0n:
          True{}
        case 1n+bp:
          nat_gt(ap, bp)

def insert_asc_if(+gt: Bool, +y: Nat, +h: Nat, xs: +List<Nat>, rec: +List<Nat>) -> +List<Nat>:
  match gt:
    case True{}:
      y<>xs
    case False{}:
      h<>rec

def insert_asc(xs: +List<Nat>, +y: Nat) -> +List<Nat>:
  match xs:
    case []:
      [y]
    case +h<>+t:
      insert_asc_if(nat_gt(h, y), y, h, h<>t, insert_asc(t, y))

def default_tags() -> +List<Tag>:
  [TNone{}, TNone{}]

law zip_empty_tags_law:
  for +x: Nat
  {zip_sum([x], default_tags()) == [x] : +List<Nat>}

def zip_empty_tags_law(x):
  {==}

law insert_asc_head_law:
  for +x: Nat
  {insert_asc([], x) == [x] : +List<Nat>}

def insert_asc_head_law(x):
  {==}

law push_zero_law:
  for +acc: +List<Nat>
  {push_while_short(0n, acc, True{}) == acc : +List<Nat>}

def push_zero_law(acc):
  {==}
`,
    );

    const book = await checkBendFile(bendPath);
    const fns = ['zip_sum', 'push_while_short', 'insert_asc', 'default_tags'] as const;
    const laws = ['zip_empty_tags_law', 'insert_asc_head_law', 'push_zero_law'] as const;
    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'wave29.bend', flags: ['--ts-module'] },
      functions: fns,
      claimMode: 'code-only',
    });
    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'wave29.bend', flags: ['--rust-module'] },
      functions: fns,
      laws,
      claimMode: 'claimed',
    });
    if (tsEm.kind !== 'module' || rsEm.kind !== 'module') throw new Error('expected module emissions');

    // 1. TS module hoists 0-field TNone{} and closed constant [TNone{}, TNone{}] to module singletons
    expect(tsEm.source).toContain('const __C_Tag_TNone: Tag = { $: "TNone" };');
    expect(tsEm.source).toContain('const __L');
    const tsDefaultTags = tsEm.source.split('export function default_tags(')[1]?.split('\n}\n')[0] ?? '';
    expect(tsDefaultTags).not.toContain('{ $: "Con"');

    // 2. Paired list projectors fuse in zip_sum, lowering ts to &'a List<Tag> with &List::Nil step
    expect(rsEm.source).toContain("fn __ro_zip_sum<'a>(");
    const rsZip = rsEm.source.split('fn __ro_zip_sum<')[1]?.split('\npub fn zip_sum(')[0] ?? '';
    expect(rsZip).toContain("&'a List<Tag>");
    expect(rsZip).toContain('&List::Nil');
    expect(rsZip).not.toContain('.clone()');

    // 3. Canonical cons CSE shares (p <> acc) in push_while_short with 0 .clone()
    const rsPush = rsEm.source.split('pub fn push_while_short(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsPush).not.toContain('.clone()');

    // 4. Read-Until-Exit &Rc<List<u64>> TCO cursor in insert_asc has 0 .clone() on the continue branch
    const rsIns = rsEm.source.split('pub fn insert_asc(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsIns).toContain('&Rc<List<u64>> = &');
    expect(rsIns).not.toMatch(/tail_\d+\.clone\(\)/);

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave29.rs');
      writeFileSync(
        rsFile,
        `${rsEm.source}
fn main() {
  assert!(check_zip_empty_tags_law_definedness().passed());
  assert!(check_insert_asc_head_law_definedness().passed());
  assert!(check_push_zero_law_definedness().passed());
  let mut s = Rc::new(List::Nil);
  s = insert_asc(s, 30);
  s = insert_asc(s, 10);
  s = insert_asc(s, 20);
  s = insert_asc(s, 40);
  let tags = default_tags();
  let z = zip_sum(s, tags);
  assert!(matches!(&*z, List::Con(10, _)));
  let p = push_while_short(5, Rc::new(List::Nil), true);
  assert!(matches!(&*p, List::Con(_, _)));
}
`,
      );
      const binFile = join(dir, 'wave29_bin');
      const rc = spawnSync(rustc, ['--edition', '2024', '-D', 'warnings', rsFile, '-o', binFile], {
        encoding: 'utf8',
      });
      if (rc.status !== 0) throw new Error(`rustc -D warnings failed:\n${rc.stderr}`);
      const run = spawnSync(binFile, [], { encoding: 'utf8' });
      expect(run.status).toBe(0);
    }
  });
});

test('Wave 32: topological parallel-move TCO scheduling, minimum cycle-breaker swap temp, stack &List::Con borrow, and Copy-only un-eta guard', async () => {
  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave32.bend');
    writeFileSync(
      bendPath,
      `import Base

type Rec is Data:
  Rec{+key: Nat, +flag: Bool, +payload: +List<Nat>}

def nat_eq(+a: Nat, +b: Nat) -> Bool:
  match a:
    case 0n:
      match b:
        case 0n:
          True{}
        case 1n+_:
          False{}
    case 1n+ap:
      match b:
        case 0n:
          False{}
        case 1n+bp:
          nat_eq(ap, bp)

def bump_rec(+steps: Nat, r: Rec) -> Rec:
  match steps:
    case 0n:
      r
    case 1n+sp:
      match r:
        case Rec{k, fl, pl}:
          bump_rec(sp, Rec{1n+k, fl, pl})

def edit_rec_if(+hit: Bool, +steps: Nat, +h: Rec, t: +List<Rec>, rec: +List<Rec>) -> +List<Rec>:
  match hit:
    case True{}:
      bump_rec(steps, h)<>t
    case False{}:
      h<>rec

def edit_rec(+target: Nat, +steps: Nat, xs: +List<Rec>) -> +List<Rec>:
  match xs:
    case []:
      []
    case +h<>+t:
      match h:
        case Rec{+k, fl, pl}:
          edit_rec_if(nat_eq(target, k), steps, Rec{k, fl, pl}, t, edit_rec(target, steps, t))

def len_list(xs: +List<Nat>) -> Nat:
  match xs:
    case []:
      0n
    case _<>t:
      1n+len_list(t)

def probe_cons_borrow(+x: Nat, xs: +List<Nat>) -> Nat:
  len_list(x<>xs)

def swap_countdown(+fuel: Nat, +a: U32, +b: U32) -> U32:
  match fuel:
    case 0n:
      a
    case 1n+p:
      swap_countdown(p, b, a)

law swap_zero:
  for +a: U32
  for +b: U32
  {swap_countdown(0n, a, b) == a : U32}

def swap_zero(a, b):
  {==}

law edit_nil:
  for +target: Nat
  {edit_rec(target, 2n, []) == [] : +List<Rec>}

def edit_nil(target):
  {==}

law probe_nil:
  for +x: Nat
  {probe_cons_borrow(x, []) == 1n : Nat}

def probe_nil(x):
  {==}
`,
    );

    const book = await checkBendFile(bendPath);
    const fns = ['edit_rec', 'probe_cons_borrow', 'swap_countdown'];
    const laws = ['swap_zero', 'edit_nil', 'probe_nil'];

    const stsEm = book.emit({
      target: { kind: 'sts-module', modelName: 'wave32.bend', flags: ['--sts-module'] },
      functions: fns,
      claimMode: 'code-only',
    });
    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'wave32.bend', flags: ['--ts-module'] },
      functions: fns,
      claimMode: 'code-only',
    });
    const cEm = book.emit({
      target: { kind: 'c-module', modelName: 'wave32.bend', flags: ['--c-module'], prefix: 'w32' },
      functions: ['swap_countdown'],
      claimMode: 'code-only',
    });
    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'wave32.bend', flags: ['--rust-module'] },
      functions: fns,
      laws,
      claimMode: 'claimed',
    });
    if (stsEm.kind !== 'module' || tsEm.kind !== 'module' || cEm.kind !== 'c-module' || rsEm.kind !== 'module') {
      throw new Error('expected module emissions');
    }

    // 1. Acyclic TRMC update in edit_rec emits 0 __t temporaries in TS, STS, and Rust
    const stsEdit = stsEm.source.split('export function edit_rec(')[1]?.split('\n}\n')[0] ?? '';
    const tsEdit = tsEm.source.split('export function edit_rec(')[1]?.split('\n}\n')[0] ?? '';
    const rsEdit = rsEm.source.split('fn __ro_edit_rec<')[1]?.split('\npub fn edit_rec(')[0] ?? '';
    expect(stsEdit).not.toContain('__t0');
    expect(stsEdit).not.toContain('__t1');
    expect(tsEdit).not.toContain('__t0');
    expect(tsEdit).not.toContain('__t1');
    expect(rsEdit).not.toContain('__t0');
    expect(rsEdit).not.toContain('__t1');

    // 2. Copy-only un-eta guard preserves `match &h` in edit_rec instead of unpacking unused payload field
    expect(rsEdit).toMatch(/(?:match |= )&head_\d+/);
    expect(rsEdit).toMatch(/Rec::Rec\(f0__, _f1__, _f2__\)/);
    expect(rsEdit).not.toContain('f2__.clone()');

    // 3. Cyclic 2-var swap (a, b) := (b, a) uses minimum 1 temp (__t1 / tco_1) and 0 __t2 / tco_2
    const stsSwap = stsEm.source.split('export function swap_countdown(')[1]?.split('\n}\n')[0] ?? '';
    const tsSwap = tsEm.source.split('export function swap_countdown(')[1]?.split('\n}\n')[0] ?? '';
    const cSwap = cEm.source.split('w32_swap_countdown(').pop() ?? '';
    const rsSwap = rsEm.source.split('pub fn swap_countdown(')[1]?.split('\n}\n')[0] ?? '';
    expect(stsSwap).not.toContain('__t0');
    expect(stsSwap).toContain('__t1');
    expect(stsSwap).not.toContain('__t2');
    expect(tsSwap).not.toContain('__t0');
    expect(tsSwap).toContain('__t1');
    expect(tsSwap).not.toContain('__t2');
    expect(cSwap).not.toContain('tco_0');
    expect(cSwap).toContain('tco_1');
    expect(cSwap).not.toContain('tco_2');
    expect(rsSwap).not.toContain('__t0');

    // 4. Borrowed 'list' call on constructed cons emits stack &List::Con(...) with 0 Rc::new
    const rsProbe = rsEm.source.split('pub fn probe_cons_borrow(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsProbe).toContain('&List::Con(');
    expect(rsProbe).not.toContain('Rc::new(List::Con');

    const tsFile = join(dir, 'wave32_mod.ts');
    writeFileSync(tsFile, tsEm.source);
    const tsMod = await import(tsFile);
    expect(tsMod.swap_countdown(3, 11, 77)).toBe(77);
    expect(tsMod.swap_countdown(4, 11, 77)).toBe(11);

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave32.rs');
      writeFileSync(
        rsFile,
        `${rsEm.source}
fn main() {
  assert!(check_swap_zero_definedness().passed());
  assert!(check_edit_nil_definedness().passed());
  assert!(check_probe_nil_definedness().passed());
  assert_eq!(swap_countdown(3, 11, 77), 77);
  assert_eq!(swap_countdown(4, 11, 77), 11);
  assert_eq!(probe_cons_borrow(5, Rc::new(List::Con(7, Rc::new(List::Nil)))), 2);
}
`,
      );
      const binFile = join(dir, 'wave32_bin');
      const rc = spawnSync(rustc, ['--edition', '2024', '-D', 'warnings', rsFile, '-o', binFile], {
        encoding: 'utf8',
      });
      if (rc.status !== 0) throw new Error(`rustc -D warnings failed:\n${rc.stderr}`);
      const run = spawnSync(binFile, [], { encoding: 'utf8' });
      expect(run.status).toBe(0);
    }
  });
});
