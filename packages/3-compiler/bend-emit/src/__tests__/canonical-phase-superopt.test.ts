import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { run } from '../cli.js';
import { checkBendFile } from '../emit.js';
import { asObject, findTool, getExportFn, withTempDir } from './sts-test-helpers.js';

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

test('Wave 8: generalized canonical super-optimizer folds [x]++ys cons prefixes, constructor eta-reduces records, folds redundant nested matches, and prunes dead post-lowering helpers across targets', async () => {
  const src = `import Base

type Grant is Data:
  Grant{id: Nat, tokens: Nat, locks: +List<Nat>}

type Step is Data:
  Skip{}
  Take{grant: Grant}

type Out is Data:
  Out{grants: +List<Grant>, free: Nat}

def my_app(a: List<Nat>, b: List<Nat>) -> List<Nat>:
  match a:
    case []:
      b
    case h <> t:
      h <> my_app(t, b)

def prepend_two(x: Nat, y: Nat, rest: List<Nat>) -> List<Nat>:
  my_app([x, y], rest)

def rebuild_grant(g: Grant) -> Grant:
  match g:
    case Grant{id, tokens, locks}:
      Grant{id, tokens, locks}

def when_true(flag: Bool, x: Nat) -> Nat:
  match flag:
    case False{}:
      999n
    case True{}:
      x

def step_grant_id(s: Step) -> Nat:
  match s:
    case Skip{}:
      999n
    case Take{g}:
      match g:
        case Grant{id, tokens, locks}:
          id

def nested_step_id(s: Step, +flag: Bool) -> Nat:
  match s:
    case Skip{}:
      0n
    case Take{grant}:
      match flag:
        case False{}:
          0n
        case True{}:
          when_true(flag, step_grant_id(Take{grant}))

def u32_cancel(+x: U32, +y: U32) -> U32:
  U32.xor(U32.sub(U32.add(x, y), y), U32.xor(y, y))

def prepend_grant(g: Grant, out: Out) -> Out:
  match out:
    case Out{gs, f2}:
      Out{g <> gs, f2}

def collect_grants(xs: List<Step>, free: Nat) -> Out:
  match xs:
    case []:
      Out{[], free}
    case s <> rest:
      match s:
        case Skip{}:
          collect_grants(rest, free)
        case Take{g}:
          match g:
            case Grant{id, tokens, locks}:
              prepend_grant(Grant{id, tokens, locks}, collect_grants(rest, free))

law prepend_two_nil:
  {prepend_two(1n, 2n, []) == [1n, 2n] : List<Nat>}

def prepend_two_nil():
  {==}

law rebuild_id:
  for g: Grant
  {rebuild_grant(g) == g : Grant}

def rebuild_id(g):
  match g:
    case Grant{id, tokens, locks}:
      {==}

law nested_skip_zero:
  {nested_step_id(Skip{}, True{}) == 0n : Nat}

def nested_skip_zero():
  {==}

law u32_cancel_zero:
  {u32_cancel(7, 0) == 7 : U32}

def u32_cancel_zero():
  {==}

law collect_empty:
  {collect_grants([], 4n) == Out{[], 4n} : Out}

def collect_empty():
  {==}
`;

  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave8_canonical.bend');
    writeFileSync(bendPath, src);
    const book = await checkBendFile(bendPath);
    const fns = ['prepend_two', 'rebuild_grant', 'nested_step_id', 'u32_cancel', 'collect_grants'];
    const laws = ['prepend_two_nil', 'rebuild_id', 'nested_skip_zero', 'u32_cancel_zero', 'collect_empty'];

    const stsEm = book.emit({
      target: {
        kind: 'sts-module',
        modelName: 'wave8_canonical.bend',
        flags: ['--sts-module', '--proven-kernel'],
        natRepr: 'u32',
      },
      functions: fns,
      laws,
      claimMode: 'proven-kernel',
    });
    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'wave8_canonical.bend', flags: ['--rust-module', '--proven-kernel'] },
      functions: fns,
      laws,
      claimMode: 'proven-kernel',
    });
    if (stsEm.kind !== 'module' || rsEm.kind !== 'module') throw new Error('expected module emission');

    // G1 & G7: [x, y] ++ rest collapses to Con(x, Con(y, rest)) with ZERO list_append helper or my_app left!
    expect(stsEm.source).not.toContain('my_app');
    expect(stsEm.source).not.toContain('list_append');
    expect(rsEm.source).not.toContain('pub fn my_app(');

    // G4: rebuild_grant eta-reduces Grant{id, tokens, locks} -> g with zero allocation or field destructuring!
    const stsRebuild = stsEm.source.split('export function rebuild_grant(')[1]?.split('\n}\n')[0] ?? '';
    expect(stsRebuild).not.toContain('$: "Grant"');
    const rsRebuild = rsEm.source.split('pub fn rebuild_grant(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsRebuild).not.toContain('Grant::Grant(');
    expect(rsRebuild).not.toContain('.clone()');

    // G4: nested_step_id folds inner redundant match on s (eliminating dead 999 branch)!
    expect(stsEm.source).not.toContain('999');
    expect(rsEm.source).not.toContain('999');

    // G2: u32_cancel((x + y) - y ^ (y ^ y)) simplifies directly to x >>> 0!
    const stsCancel = stsEm.source.split('export function u32_cancel(')[1]?.split('\n}\n')[0] ?? '';
    expect(stsCancel).not.toContain('^');
    expect(stsCancel).not.toContain('-');

    // G5 & G4: collect_grants uses Record-TRMC with direct 1-alloc base return (__trmc_head_0) and eta-reduced Grant g!
    const stsCollect = stsEm.source.split('export function collect_grants(')[1]?.split('\n}\n')[0] ?? '';
    expect(stsCollect).toContain('grants: __trmc_head_0');
    expect(stsCollect).not.toContain('const __res:');
    expect(stsCollect).not.toContain('$: "Grant"');

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave8.rs');
      writeFileSync(rsFile, rsEm.source);
      const rc = spawnSync(
        rustc,
        ['--edition', '2024', '--crate-type', 'lib', rsFile, '-o', join(dir, 'libwave8.rlib')],
        {
          encoding: 'utf8',
        },
      );
      expect(rc.status).toBe(0);
    }
  });
});

test('Wave 9: generalized list Con eta-reduction, Bool.not cmp inversion, interprocedural tail-helper inlining, and Rust owned-ADT move destructuring', async () => {
  const src = `import Base

type PairLists is Data:
  PairLists{left: +List<Nat>, right: +List<Nat>}

def bnot(b: Bool) -> Bool:
  match b:
    case True{}:
      False{}
    case False{}:
      True{}

def eq_n(+a: Nat, +b: Nat) -> Bool:
  match a b:
    case 0n 0n:
      True{}
    case 0n 1n+q:
      False{}
    case 1n+p 0n:
      False{}
    case 1n+p 1n+q:
      eq_n(p, q)

def le_n(+a: Nat, +b: Nat) -> Bool:
  match a b:
    case 0n b:
      True{}
    case 1n+p 0n:
      False{}
    case 1n+p 1n+q:
      le_n(p, q)

def add_n(+a: Nat, +b: Nat) -> Nat:
  match a:
    case 0n:
      b
    case 1n+p:
      1n+add_n(p, b)

def ins_pick(gt: Bool, +x: Nat, +h: Nat, +t: +List<Nat>, rec: +List<Nat>) -> +List<Nat>:
  match gt:
    case True{}:
      x <> (h <> t)
    case False{}:
      h <> rec

def insert_sorted(+x: Nat, +xs: +List<Nat>) -> +List<Nat>:
  match xs:
    case Nil{}:
      [x]
    case Con{+h, +t}:
      ins_pick(bnot(le_n(h, x)), x, h, t, insert_sorted(x, t))

def merge_into(src_list: +List<Nat>, acc: +List<Nat>) -> +List<Nat>:
  match src_list:
    case []:
      acc
    case h <> t:
      merge_into(t, insert_sorted(h, acc))

def pair_merge(p: PairLists) -> +List<Nat>:
  match p:
    case PairLists{l, r}:
      merge_into(l, r)

def scale_pos(+p1: Nat, +m1: Nat) -> Nat:
  add_n(add_n(p1, 1n), add_n(m1, 1n))

def scale_nonzero(+p: Nat, +m: Nat) -> Nat:
  match p:
    case 0n:
      0n
    case 1n+pp:
      match m:
        case 0n:
          p
        case 1n+mm:
          scale_pos(pp, mm)

law insert_empty:
  {insert_sorted(3n, []) == [3n] : +List<Nat>}

def insert_empty():
  {==}

law pair_empty:
  {pair_merge(PairLists{[], [1n]}) == [1n] : +List<Nat>}

def pair_empty():
  {==}

law scale_two:
  {scale_nonzero(2n, 3n) == 5n : Nat}

def scale_two():
  {==}
`;

  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave9_superopt.bend');
    writeFileSync(bendPath, src);
    const book = await checkBendFile(bendPath);
    const fns = ['insert_sorted', 'pair_merge', 'scale_nonzero'];
    const laws = ['insert_empty', 'pair_empty', 'scale_two'];

    const stsEm = book.emit({
      target: {
        kind: 'sts-module',
        modelName: 'wave9_superopt.bend',
        flags: ['--sts-module', '--proven-kernel'],
        natRepr: 'u32',
      },
      functions: fns,
      laws,
      claimMode: 'proven-kernel',
    });
    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'wave9_superopt.bend', flags: ['--rust-module', '--proven-kernel'] },
      functions: fns,
      laws,
      claimMode: 'proven-kernel',
    });
    if (stsEm.kind !== 'module' || rsEm.kind !== 'module') throw new Error('expected module emission');

    // P1 & P2 & P3: insert_sorted inverts bnot(h <= x) to h > x, fuses single-use __mc_0, and eta-reduces (h <> t) -> xs!
    expect(stsEm.source).not.toContain('bnot');
    expect(stsEm.source).not.toContain('__mc_0');
    const stsInsert = stsEm.source.split('export function insert_sorted(')[1]?.split('\n}\n')[0] ?? '';
    expect(stsInsert).toContain('tail: xs_');

    // P4: scale_pos is tail-inlined into scale_nonzero and (pp + 1) / (mm + 1) cancel directly to p + m with zero - 1!
    expect(stsEm.source).not.toContain('scale_pos');
    const stsScale = stsEm.source.split('export function scale_nonzero(')[1]?.split('\n}\n')[0] ?? '';
    expect(stsScale).not.toContain('- 1');

    // P5: pair_merge destructures PairLists by value (`match p_`) with ZERO .clone(), and merge_into moves acc with ZERO .clone()!
    const rsPair = rsEm.source.split('pub fn pair_merge(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsPair).not.toContain('.clone()');
    const rsMerge = rsEm.source.split('pub fn merge_into(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsMerge).not.toMatch(/acc_\d+\.clone\(\)/);
    expect(rsEm.source).toMatch(/return acc_\d+;/);

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave9.rs');
      writeFileSync(rsFile, rsEm.source);
      const rc = spawnSync(
        rustc,
        ['--edition', '2024', '--crate-type', 'lib', rsFile, '-o', join(dir, 'libwave9.rlib')],
        { encoding: 'utf8' },
      );
      expect(rc.status).toBe(0);
    }
  });
});

test('Wave 12: expression-position record projection hoisting & fusion across backends, zero-clone Rust ref chains, last-use moves, and C11/Go Bool let-if fusion', async () => {
  const src = `import Base

type Box3 is Data:
  MkBox3{a: +List<Nat>, b: +List<Nat>, +tag: Nat}

type LaneWrap is Data:
  MkLane{xs: +List<Nat>, +weight: Nat}

def box_a(+x: Box3) -> +List<Nat>:
  match x:
    case MkBox3{a, +b, +tag}:
      a

def box_b(+x: Box3) -> +List<Nat>:
  match x:
    case MkBox3{+a, b, +tag}:
      b

def box_tag(+x: Box3) -> Nat:
  match x:
    case MkBox3{+a, +b, tag}:
      tag

def nat_add_p(+a: Nat, +b: Nat) -> Nat:
  match a:
    case 0n:
      b
    case 1n+p:
      1n+nat_add_p(p, b)

def nat_lt_p(+a: Nat, +b: Nat) -> Bool:
  match a b:
    case 0n 0n:
      False{}
    case 0n 1n+bp:
      True{}
    case 1n+ap 0n:
      False{}
    case 1n+ap 1n+bp:
      nat_lt_p(ap, bp)

def list_len_n(+xs: +List<Nat>) -> Nat:
  match xs:
    case []:
      0n
    case +_h <> t:
      1n+list_len_n(t)

def swap_and_bump(+x: Box3) -> Box3:
  MkBox3{box_b(x), box_a(x), 1n+box_tag(x)}

def sum_nonempty_weights(+lanes: +List<LaneWrap>) -> Nat:
  match lanes:
    case []:
      0n
    case h <> t:
      match h:
        case MkLane{xs, w}:
          match xs:
            case []:
              sum_nonempty_weights(t)
            case +_x <> +_xt:
              nat_add_p(w, sum_nonempty_weights(t))

def list_head_n(+xs: +List<Nat>) -> Nat:
  match xs:
    case []:
      0n
    case h <> +_t:
      h

def double_len(+xs: +List<Nat>) -> Nat:
  nat_add_p(list_len_n(xs), list_head_n(xs))

def pick_nat(c: Bool, +a: Nat, +b: Nat) -> Nat:
  match c:
    case True{}:
      a
    case False{}:
      b

def clamp_low(+x: Nat, +floor: Nat) -> Nat:
  pick_nat(nat_lt_p(x, floor), nat_add_p(x, 10n), 20n)

law swap_empty:
  {box_tag(swap_and_bump(MkBox3{[], [], 4n})) == 5n : Nat}

def swap_empty():
  {==}

law weights_empty:
  {sum_nonempty_weights([]) == 0n : Nat}

def weights_empty():
  {==}

law double_empty:
  {double_len([]) == 0n : Nat}

def double_empty():
  {==}

law clamp_check:
  {clamp_low(2n, 5n) == 12n : Nat}

def clamp_check():
  {==}
`;

  await withTempDir(async (dir) => {
    const bendPath = join(dir, 'wave12_superopt.bend');
    writeFileSync(bendPath, src);
    const book = await checkBendFile(bendPath);
    const fns = ['swap_and_bump', 'sum_nonempty_weights', 'double_len', 'clamp_low'];
    const laws = ['swap_empty', 'weights_empty', 'double_empty', 'clamp_check'];

    const stsEm = book.emit({
      target: {
        kind: 'sts-module',
        modelName: 'wave12_superopt.bend',
        flags: ['--sts-module', '--proven-kernel'],
        natRepr: 'u32',
      },
      functions: fns,
      laws,
      claimMode: 'proven-kernel',
    });
    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'wave12_superopt.bend', flags: ['--rust-module', '--proven-kernel'] },
      functions: fns,
      laws,
      claimMode: 'proven-kernel',
    });
    const goEm = book.emit({
      target: { kind: 'go-module', modelName: 'wave12_superopt.bend', flags: ['--go-module', '--proven-kernel'] },
      functions: ['clamp_low'],
      laws: ['clamp_check'],
      claimMode: 'proven-kernel',
    });
    const cEm = book.emit({
      target: {
        kind: 'c-module',
        modelName: 'wave12_superopt.bend',
        prefix: 'w12',
        flags: ['--c-module', '--proven-kernel'],
      },
      functions: ['clamp_low'],
      laws: ['clamp_check'],
      claimMode: 'proven-kernel',
    });
    if (stsEm.kind !== 'module' || rsEm.kind !== 'module' || goEm.kind !== 'module' || cEm.kind !== 'c-module') {
      throw new Error('expected module emissions');
    }

    // 1. Expression-position single-constructor projections box_a/box_b/box_tag fuse into ONE destructuring match & prune dead getters!
    expect(stsEm.source).not.toContain('box_a');
    expect(stsEm.source).not.toContain('box_b');
    expect(stsEm.source).not.toContain('box_tag');
    const rsSwap = rsEm.source.split('pub fn swap_and_bump(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsSwap).not.toContain('box_a');
    expect(rsSwap).not.toContain('box_b');
    expect(rsSwap).not.toContain('box_tag');
    expect(rsSwap).not.toContain('.clone()');

    // 2. Read-only nested List<LaneWrap> -> &LaneWrap -> &Rc<List<u64>> inspection borrows h__ and f0__ without cloning LaneWrap or xs!
    const rsWeights = rsEm.source.split('pub fn sum_nonempty_weights(')[1]?.split('\n}\n')[0] ?? '';
    expect(rsWeights).not.toContain('h__.clone()');
    expect(rsWeights).not.toContain('f0__.clone()');

    // 3. Left-to-right final-use move consumption: 2-use parameter xs clones once on first arg and MOVES on second arg!
    const rsDouble = rsEm.source.split('pub fn double_len(')[1]?.split('\n}\n')[0] ?? '';
    expect((rsDouble.match(/\.clone\(\)/g) ?? []).length).toBe(1);

    // 4. Single-use Bool let-if fusion in C11 and Go: direct if (x < floor) without intermediate bool local or double parens!
    const cClamp = cEm.source.split('w12_clamp_low(')[2]?.split('\n}\n')[0] ?? '';
    expect(cClamp).not.toContain('bool ');
    expect(cClamp).toMatch(/if \(x_\d+ < floor_\d+\)/);
    const goClamp = goEm.source.split('func Fn_clamp_low(')[1]?.split('\n}\n')[0] ?? '';
    expect(goClamp).not.toContain('switch ');
    expect(goClamp).toMatch(/if x_\d+ < floor_\d+ \{/);

    const rustc = findTool('rustc');
    if (rustc !== null) {
      const rsFile = join(dir, 'wave12.rs');
      writeFileSync(rsFile, rsEm.source);
      const rc = spawnSync(
        rustc,
        ['--edition', '2024', '--crate-type', 'lib', rsFile, '-o', join(dir, 'libwave12.rlib')],
        { encoding: 'utf8' },
      );
      expect(rc.status).toBe(0);
    }
  });
});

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
    expect(rsHasMode).toContain('&Rc<List<Item>> = t__;');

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
