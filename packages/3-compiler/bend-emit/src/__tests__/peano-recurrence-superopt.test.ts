import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { run } from '../cli.js';
import { checkBendFile } from '../emit.js';
import { asObject, findTool, getExportFn, strictTypeErrors, withTempDir } from './sts-test-helpers.js';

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
    expect(relBody).toContain('__trmc_buf');
    expect(relBody).not.toContain('.tail =');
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
