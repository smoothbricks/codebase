import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as Bend from '../vendor/bend2/bend.js';
import { blake3Hex } from './blake3.js';
import { run as runCli } from './cli.js';
import { checkBendFile } from './emit.js';

function withTempDir<T>(fn: (dir: string) => Promise<T> | T): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-integrity-u32-'));
  return Promise.resolve(fn(dir)).finally(() => rmSync(dir, { recursive: true, force: true }));
}

function sh(cmd: string, args: string[], cwd: string) {
  const r = spawnSync(cmd, args, { cwd, encoding: 'utf8', maxBuffer: 1 << 26 });
  return { code: r.status ?? -1, out: r.stdout ?? '', err: r.error?.message ?? r.stderr ?? '' };
}

function evalBendU32(book: Bend.Book, term: Bend.HTerm): number {
  const cur = Bend.term_wnf(book, term);
  if (cur.$ === 'Lit' && cur.k === 'U32') return cur.v >>> 0;
  if (cur.$ !== 'Ctr' || cur.k !== 'U32' || cur.x[0] === undefined) {
    throw new Error(`expected U32 value, got ${cur.$}`);
  }
  let n = 0;
  let i = 0;
  let w = Bend.term_wnf(book, cur.x[0]);
  while (w.$ === 'Ctr' && w.k === 'WCon' && w.x[0] !== undefined && w.x[1] !== undefined) {
    const b = Bend.term_wnf(book, w.x[0]);
    if (b.$ !== 'Ctr' || (b.k !== 'True' && b.k !== 'False')) {
      throw new Error(`expected Bool bit, got ${b.$}`);
    }
    if (b.k === 'True') n += 2 ** i;
    i += 1;
    w = Bend.term_wnf(book, w.x[1]);
  }
  if (i !== 32 || w.$ !== 'Ctr' || w.k !== 'WNil') {
    throw new Error(`expected 32-bit Word, got ${i} bits`);
  }
  return n >>> 0;
}

function evalBendNat(book: Bend.Book, term: Bend.HTerm, limit = 100000): number {
  let acc = 0;
  let cur = Bend.term_wnf(book, term);
  while (acc < limit) {
    if (cur.$ === 'Lit' && cur.k === 'Nat') return acc + cur.v;
    if (cur.$ === 'Ctr' && cur.k === 'Zero') return acc;
    if (cur.$ === 'Ctr' && cur.k === 'Succ' && cur.x[0] !== undefined) {
      acc += 1;
      cur = Bend.term_wnf(book, cur.x[0]);
      continue;
    }
    throw new Error(`expected Nat value, got ${cur.$}`);
  }
  throw new Error('Nat evaluation limit exceeded');
}

function evalBendBool(book: Bend.Book, term: Bend.HTerm): boolean {
  const cur = Bend.term_wnf(book, term);
  if (cur.$ === 'Ctr' && cur.k === 'True') return true;
  if (cur.$ === 'Ctr' && cur.k === 'False') return false;
  throw new Error(`expected Bool value, got ${cur.$}`);
}

function parseJsonObject(raw: string): object {
  const parsed: unknown = JSON.parse(raw);
  if (typeof parsed !== 'object' || parsed === null) throw new Error('expected JSON object');
  return parsed;
}

function getExportFn(mod: unknown, name: string): (...args: unknown[]) => unknown {
  if (typeof mod !== 'object' || mod === null) throw new Error('imported module is not an object');
  const fn: unknown = Reflect.get(mod, name);
  if (typeof fn !== 'function') throw new Error(`missing function export ${name}`);
  return (...args: unknown[]): unknown => Reflect.apply(fn, undefined, args);
}

function callNum(mod: unknown, name: string, ...args: unknown[]): number {
  const res = getExportFn(mod, name)(...args);
  if (typeof res !== 'number') throw new Error(`expected number from ${name}, got ${typeof res}`);
  return res;
}

function callBool(mod: unknown, name: string, ...args: unknown[]): boolean {
  const res = getExportFn(mod, name)(...args);
  if (typeof res !== 'boolean') throw new Error(`expected boolean from ${name}, got ${typeof res}`);
  return res;
}

function callDefinednessPassed(mod: unknown, name: string): boolean {
  const res = getExportFn(mod, name)();
  if (typeof res !== 'object' || res === null) {
    throw new Error(`expected LawStats from ${name}`);
  }
  const passed: unknown = Reflect.get(res, 'passed');
  if (typeof passed !== 'boolean') {
    throw new Error(`expected LawStats.passed boolean from ${name}`);
  }
  return passed;
}

// ---------------------------------------------------------------------------
// Deliverable 1: Closure Body Digest & Always-On Integrity Metadata
// ---------------------------------------------------------------------------

test('D1: mutating a transitive callee body changes closureDigest while proposition digest stays identical; alpha-renaming keeps closureDigest identical', async () => {
  await withTempDir(async (dir) => {
    const bookBase = join(dir, 'base.bend');
    const bookMutated = join(dir, 'mutated.bend');
    const bookAlpha = join(dir, 'alpha.bend');

    writeFileSync(
      bookBase,
      `import Base

def leaf(+x: Nat) -> Nat:
  match x:
    case 0n:
      1n
    case 1n+p:
      Nat.add(p, 2n)

def mid(+x: Nat) -> Nat:
  leaf(x)

def top(+x: Nat) -> Nat:
  mid(x)

law top_matches_mid:
  for +x: Nat
  {top(x) == mid(x) : Nat}

def top_matches_mid(x):
  {==}
`,
    );

    // Same function names, types, and proposition type — ONLY transitive callee `leaf` body mutated.
    writeFileSync(
      bookMutated,
      `import Base

def leaf(+x: Nat) -> Nat:
  match x:
    case 0n:
      9n
    case 1n+p:
      Nat.add(p, 7n)

def mid(+x: Nat) -> Nat:
  leaf(x)

def top(+x: Nat) -> Nat:
  mid(x)

law top_matches_mid:
  for +x: Nat
  {top(x) == mid(x) : Nat}

def top_matches_mid(x):
  {==}
`,
    );

    // Alpha-renamed local variables throughout leaf, mid, top, match binder, and law.
    writeFileSync(
      bookAlpha,
      `import Base

def leaf(+val_renamed: Nat) -> Nat:
  match val_renamed:
    case 0n:
      1n
    case 1n+pred_renamed:
      Nat.add(pred_renamed, 2n)

def mid(+m_arg: Nat) -> Nat:
  leaf(m_arg)

def top(+t_arg: Nat) -> Nat:
  mid(t_arg)

law top_matches_mid:
  for +law_arg: Nat
  {top(law_arg) == mid(law_arg) : Nat}

def top_matches_mid(law_arg):
  {==}
`,
    );

    const emitOne = async (path: string) => {
      const book = await checkBendFile(path);
      return book.emit({
        target: { kind: 'ts-module', modelName: 'closure.bend', flags: [] },
        functions: ['top'],
        laws: ['top_matches_mid'],
        claimMode: 'claimed',
        properties: 4,
      });
    };

    const baseEm = await emitOne(bookBase);
    const mutEm = await emitOne(bookMutated);
    const alphaEm = await emitOne(bookAlpha);

    const baseLaw = baseEm.manifest.laws[0];
    const mutLaw = mutEm.manifest.laws[0];
    const alphaLaw = alphaEm.manifest.laws[0];
    expect(baseLaw).toBeDefined();
    expect(mutLaw).toBeDefined();
    expect(alphaLaw).toBeDefined();
    if (!baseLaw || !mutLaw || !alphaLaw) throw new Error('missing law');

    // Proposition type digest is identical across all three (same law statement).
    expect(baseLaw.digest).toMatch(/^[0-9a-f]{64}$/);
    expect(mutLaw.digest).toBe(baseLaw.digest);
    expect(alphaLaw.digest).toBe(baseLaw.digest);

    // Mutating transitive callee `leaf` MUST change closureDigest everywhere!
    expect(baseLaw.closureDigest).toMatch(/^[0-9a-f]{64}$/);
    expect(mutLaw.closureDigest).not.toBe(baseLaw.closureDigest);
    expect(mutEm.manifest.closureDigest).not.toBe(baseEm.manifest.closureDigest);
    expect(mutEm.manifest.roots[0]?.closureDigest).not.toBe(baseEm.manifest.roots[0]?.closureDigest);

    // Alpha-renaming local variables MUST keep closureDigest IDENTICAL!
    expect(alphaLaw.closureDigest).toBe(baseLaw.closureDigest);
    expect(alphaEm.manifest.closureDigest).toBe(baseEm.manifest.closureDigest);
    expect(alphaEm.manifest.roots[0]?.closureDigest).toBe(baseEm.manifest.roots[0]?.closureDigest);
  });
});

test('D1: ADT constructor order, field layout, and mutual recursion SCCs affect closureDigest deterministically', async () => {
  await withTempDir(async (dir) => {
    const adt1 = join(dir, 'adt1.bend');
    const adtOrder = join(dir, 'adt_order.bend');
    const adtField = join(dir, 'adt_field.bend');
    const scc1 = join(dir, 'scc1.bend');
    const sccAlpha = join(dir, 'scc_alpha.bend');
    const sccMut = join(dir, 'scc_mut.bend');

    writeFileSync(
      adt1,
      `import Base
type Mode is Data:
  A{x: Nat}
  B{y: Bool}
def tag_val(+m: Mode) -> Nat:
  match m:
    case A{x}:
      x
    case B{y}:
      0n
`,
    );
    writeFileSync(
      adtOrder,
      `import Base
type Mode is Data:
  B{y: Bool}
  A{x: Nat}
def tag_val(+m: Mode) -> Nat:
  match m:
    case A{x}:
      x
    case B{y}:
      0n
`,
    );
    writeFileSync(
      adtField,
      `import Base
type Mode is Data:
  A{renamed_field: Nat}
  B{y: Bool}
def tag_val(+m: Mode) -> Nat:
  match m:
    case A{renamed_field}:
      renamed_field
    case B{y}:
      0n
`,
    );

    const emitAdt = async (p: string) =>
      (await checkBendFile(p)).emit({
        target: { kind: 'ts-module', modelName: 'adt.bend', flags: [] },
        functions: ['tag_val'],
        claimMode: 'code-only',
      });
    const e1 = await emitAdt(adt1);
    const eOrder = await emitAdt(adtOrder);
    const eField = await emitAdt(adtField);
    expect(eOrder.manifest.closureDigest).not.toBe(e1.manifest.closureDigest);
    expect(eField.manifest.closureDigest).not.toBe(e1.manifest.closureDigest);
    expect(eOrder.manifest.closureDigest).not.toBe(eField.manifest.closureDigest);

    // Self-recursive SCC
    writeFileSync(
      scc1,
      `import Base
def is_even(+n: Nat) -> Bool:
  match n:
    case 0n:
      True{}
    case 1n:
      False{}
    case 2n+p:
      is_even(p)
`,
    );
    writeFileSync(
      sccAlpha,
      `import Base
def is_even(+arg_renamed: Nat) -> Bool:
  match arg_renamed:
    case 0n:
      True{}
    case 1n:
      False{}
    case 2n+rest_renamed:
      is_even(rest_renamed)
`,
    );
    writeFileSync(
      sccMut,
      `import Base
def is_even(+n: Nat) -> Bool:
  match n:
    case 0n:
      True{}
    case 1n:
      True{}
    case 2n+p:
      is_even(p)
`,
    );
    const emitScc = async (p: string) =>
      (await checkBendFile(p)).emit({
        target: { kind: 'ts-module', modelName: 'scc.bend', flags: [] },
        functions: ['is_even'],
        claimMode: 'code-only',
      });
    const es1 = await emitScc(scc1);
    const esAlpha = await emitScc(sccAlpha);
    const esMut = await emitScc(sccMut);
    expect(esAlpha.manifest.closureDigest).toBe(es1.manifest.closureDigest);
    expect(esMut.manifest.closureDigest).not.toBe(es1.manifest.closureDigest);
  });
});

test('D1/D2: CLI binds target options, artifact digests (including .bc), claimMode, and coveredRoots', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'claim_check.bend');
    writeFileSync(
      modelPath,
      `import Base

def covered_fn(+x: Nat) -> Nat:
  Nat.add(x, 0n)

def uncovered_fn(+x: Nat) -> Nat:
  Nat.add(x, 1n)

law covered_is_id:
  for +x: Nat
  {covered_fn(x) == Nat.add(x, 0n) : Nat}

def covered_is_id(x):
  {==}

law open_law:
  for +x: Nat
  {uncovered_fn(x) == Nat.add(x, 1n) : Nat}
`,
    );

    const cPath = join(dir, 'k.c');
    const hPath = join(dir, 'k.h');
    const bcPath = join(dir, 'k.bc');
    const manifestPath = join(dir, 'k.manifest.json');

    // 1. Valid --require-laws covering all selected roots succeeds and binds .c, .h, .bc digests.
    await runCli([
      modelPath,
      '--fns',
      'covered_fn',
      '--laws',
      'covered_is_id',
      '--require-laws',
      '--c-prefix',
      'kchk',
      '--c-module',
      cPath,
      '--c-header',
      hPath,
      '--bc',
      bcPath,
      '--manifest',
      manifestPath,
    ]);
    expect(existsSync(cPath)).toBe(true);
    expect(existsSync(hPath)).toBe(true);
    expect(existsSync(bcPath)).toBe(true);
    expect(existsSync(manifestPath)).toBe(true);

    const manifest = parseJsonObject(readFileSync(manifestPath, 'utf8'));
    expect(manifest).toMatchObject({
      claimMode: 'claimed',
      target: { kind: 'c-module', prefix: 'kchk', optLevel: '2' },
      roots: [
        {
          name: 'covered_fn',
          closureDigest: expect.stringMatching(/^[0-9a-f]{64}$/),
          coveredByLaws: ['covered_is_id'],
        },
      ],
      laws: [{ name: 'covered_is_id', coveredRoots: ['covered_fn'] }],
      artifacts: [
        { kind: 'c-source', file: 'k.c', digest: blake3Hex(readFileSync(cPath)) },
        { kind: 'c-header', file: 'k.h', digest: blake3Hex(readFileSync(hPath)) },
        { kind: 'bitcode', file: 'k.bc', digest: blake3Hex(readFileSync(bcPath)) },
      ],
    });

    // 2. --code-only succeeds with 0 laws and records claimMode: 'code-only'.
    const codeOnlyManifestPath = join(dir, 'code_only.manifest.json');
    await runCli([
      modelPath,
      '--fns',
      'covered_fn',
      '--code-only',
      '--ts-module',
      join(dir, 'code_only.ts'),
      '--manifest',
      codeOnlyManifestPath,
    ]);
    expect(parseJsonObject(readFileSync(codeOnlyManifestPath, 'utf8'))).toMatchObject({
      claimMode: 'code-only',
      laws: [],
    });

    // 3. Backwards-compatible 0-law emission (no flag) succeeds, NEVER claims 'claimed'.
    const legacyManifestPath = join(dir, 'legacy.manifest.json');
    await runCli([
      modelPath,
      '--fns',
      'covered_fn',
      '--ts-module',
      join(dir, 'legacy.ts'),
      '--manifest',
      legacyManifestPath,
    ]);
    expect(parseJsonObject(readFileSync(legacyManifestPath, 'utf8'))).toMatchObject({
      claimMode: 'code-only',
    });

    // 4. --require-laws refuses empty laws, open laws, uncovered roots, and --code-only conflict.
    await expect(
      runCli([modelPath, '--fns', 'covered_fn', '--require-laws', '--ts-module', join(dir, 'bad1.ts')]),
    ).rejects.toThrow(/--require-laws requires at least one proven law/);

    await expect(
      runCli([
        modelPath,
        '--fns',
        'uncovered_fn',
        '--laws',
        'open_law',
        '--require-laws',
        '--ts-module',
        join(dir, 'bad2.ts'),
      ]),
    ).rejects.toThrow(/unproven law.*open_law/);

    await expect(
      runCli([
        modelPath,
        '--fns',
        'covered_fn,uncovered_fn',
        '--laws',
        'covered_is_id',
        '--require-laws',
        '--ts-module',
        join(dir, 'bad3.ts'),
      ]),
    ).rejects.toThrow(/not covered by any proven law.*uncovered_fn/);

    await expect(
      runCli([
        modelPath,
        '--fns',
        'covered_fn',
        '--laws',
        'covered_is_id',
        '--require-laws',
        '--code-only',
        '--ts-module',
        join(dir, 'bad4.ts'),
      ]),
    ).rejects.toThrow(/cannot combine --require-laws and --code-only/);

    await expect(
      runCli([
        modelPath,
        '--fns',
        'covered_fn',
        '--laws',
        'covered_is_id',
        '--code-only',
        '--ts-module',
        join(dir, 'bad5.ts'),
      ]),
    ).rejects.toThrow(/--code-only cannot be combined with --laws/);

    await expect(
      runCli([modelPath, '--fns', 'covered_fn', '--laws', '', '--ts-module', join(dir, 'bad6.ts')]),
    ).rejects.toThrow(/--laws requires a value/);
  });
});

// ---------------------------------------------------------------------------
// Deliverable 3: Nat.double O(1) Lowering
// ---------------------------------------------------------------------------

test('D3: Nat.double lowers to O(1) nat_double evaluating operand once and computes Nat.double(2^30) on TS & C without recursion', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'nat_double.bend');
    writeFileSync(
      modelPath,
      `import Base

def dbl(+n: Nat) -> Nat:
  Nat.double(n)

def dbl_plus_one(+n: Nat) -> Nat:
  Nat.double(Nat.add(n, 1n))

law dbl_zero:
  {dbl(0n) == 0n : Nat}

def dbl_zero():
  {==}

law dbl_plus_one_zero:
  {dbl_plus_one(0n) == 2n : Nat}

def dbl_plus_one_zero():
  {==}
`,
    );

    const book = await checkBendFile(modelPath);
    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'nat_double.bend', flags: [] },
      functions: ['dbl', 'dbl_plus_one'],
      laws: ['dbl_zero', 'dbl_plus_one_zero'],
      claimMode: 'claimed',
      properties: 4,
    });
    if (tsEm.kind !== 'module') throw new Error('expected ts module');
    // Must use O(1) nat_double, not recursive Nat_double!
    expect(tsEm.source).toContain('function nat_double(a: number): number { return nat_add(a, a); }');
    expect(tsEm.source).toContain('nat_double(nat_add(');
    expect(tsEm.source).not.toContain('Nat_double');

    const tsPath = join(dir, 'nat_double.ts');
    writeFileSync(tsPath, tsEm.source);
    const tsMod: unknown = await import(tsPath);
    const big = 1_073_741_824; // 2^30
    expect(callNum(tsMod, 'dbl', 0)).toBe(0);
    expect(callNum(tsMod, 'dbl', big)).toBe(2_147_483_648);
    expect(callNum(tsMod, 'dbl_plus_one', big)).toBe(2_147_483_650);
    // Preserve Nat representability contract (< 2^48)
    expect(() => callNum(tsMod, 'dbl', 2 ** 47)).toThrow('Nat past 2^48');

    // C11 verification
    const cEm = book.emit({
      target: { kind: 'c-module', modelName: 'nat_double.bend', flags: [], prefix: 'dblc' },
      functions: ['dbl', 'dbl_plus_one'],
      laws: ['dbl_zero', 'dbl_plus_one_zero'],
      claimMode: 'claimed',
    });
    if (cEm.kind !== 'c-module') throw new Error('expected c-module');
    expect(cEm.source).toContain('static inline uint64_t bend_nat_double(uint64_t a)');
    expect(cEm.source).not.toContain('Nat_double');

    writeFileSync(join(dir, 'nat_double.h'), cEm.header);
    writeFileSync(join(dir, 'nat_double.c'), cEm.source);
    writeFileSync(
      join(dir, 'driver.c'),
      `#include <stdio.h>
#include "nat_double.h"
int main(void) {
  uint64_t big = UINT64_C(1073741824);
  printf("%llu %llu %llu\\n",
    (unsigned long long)dblc_dbl(UINT64_C(0)),
    (unsigned long long)dblc_dbl(big),
    (unsigned long long)dblc_dbl_plus_one(big));
  return 0;
}
`,
    );
    const cc = sh(
      'clang',
      ['-std=c11', '-O2', '-Wall', '-Wextra', '-Wpedantic', '-Werror', 'nat_double.c', 'driver.c', '-o', 'driver'],
      dir,
    );
    expect({ code: cc.code, err: cc.err }).toEqual({ code: 0, err: '' });
    const run = sh('./driver', [], dir);
    expect({ code: run.code, out: run.out.trim(), err: run.err }).toEqual({
      code: 0,
      out: '0 2147483648 2147483650',
      err: '',
    });
  });
});

// ---------------------------------------------------------------------------
// Deliverable 4: First-Class Typed U32 Words/Literals/Ops (Differential across Bend2, TS, C11+UBSan, Rust, Go)
// ---------------------------------------------------------------------------

test('D4: first-class U32 literals, arithmetic, bitwise, shifts, comparisons, conversions, and ADTs match Bend2 across TS, C11, Rust, and Go', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'u32_ops.bend');
    writeFileSync(
      modelPath,
      `import Base

type WordPair is Data:
  WP{lo: U32, hi: U32}

def u_add(+a: U32, +b: U32) -> U32:
  U32.add(a, b)

def u_sub(+a: U32, +b: U32) -> U32:
  U32.sub(a, b)

def u_mul(+a: U32, +b: U32) -> U32:
  U32.mul(a, b)

def u_div(+a: U32, +b: U32) -> U32:
  U32.div(a, b)

def u_mod(+a: U32, +b: U32) -> U32:
  U32.mod(a, b)

def u_and(+a: U32, +b: U32) -> U32:
  U32.and(a, b)

def u_or(+a: U32, +b: U32) -> U32:
  U32.or(a, b)

def u_xor(+a: U32, +b: U32) -> U32:
  U32.xor(a, b)

def u_min(+a: U32, +b: U32) -> U32:
  U32.min(a, b)

def u_max(+a: U32, +b: U32) -> U32:
  U32.max(a, b)

def u_inc(+a: U32) -> U32:
  U32.inc(a)

def u_not(+a: U32) -> U32:
  U32.not(a)

def u_shl1(+a: U32) -> U32:
  U32.shl(a)

def u_shr1(+a: U32) -> U32:
  U32.shr(a)

def u_shln(+a: U32, +n: Nat) -> U32:
  U32.shln(a, n)

def u_shrn(+a: U32, +n: Nat) -> U32:
  U32.shrn(a, n)

def u_lt(+a: U32, +b: U32) -> Bool:
  U32.is_lt(a, b)

def u_le(+a: U32, +b: U32) -> Bool:
  U32.is_le(a, b)

def u_eq(+a: U32, +b: U32) -> Bool:
  U32.is_eq(a, b)

def u_to_nat(+a: U32) -> Nat:
  U32.to_nat(a)

def u_from_nat(+n: Nat) -> U32:
  U32.from_nat(n)

def u_pop(+a: U32) -> Nat:
  U32.popcount(a)

def u_ctz(+a: U32) -> Nat:
  U32.ctz(a)

def u_high_lit() -> U32:
  4294967295

def u_pair_xor(+p: WordPair) -> U32:
  match p:
    case WP{lo, hi}:
      U32.xor(lo, hi)

law u_add_comm:
  for +a: U32
  for +b: U32
  {u_add(a, b) == u_add(b, a) : U32}

def u_add_comm(a, b):
  U32.add_comm(a, b)

law u_shln_32_zero:
  {u_shln(4294967295, 32n) == 0 : U32}

def u_shln_32_zero():
  {==}

law u_shrn_32_zero:
  {u_shrn(4294967295, 32n) == 0 : U32}

def u_shrn_32_zero():
  {==}
`,
    );

    const allFns = [
      'u_add',
      'u_sub',
      'u_mul',
      'u_div',
      'u_mod',
      'u_and',
      'u_or',
      'u_xor',
      'u_min',
      'u_max',
      'u_inc',
      'u_not',
      'u_shl1',
      'u_shr1',
      'u_shln',
      'u_shrn',
      'u_lt',
      'u_le',
      'u_eq',
      'u_to_nat',
      'u_from_nat',
      'u_pop',
      'u_ctz',
      'u_high_lit',
      'u_pair_xor',
    ];
    const laws = ['u_add_comm', 'u_shln_32_zero', 'u_shrn_32_zero'];

    // Load directly into Bend2 kernel for differential oracle evaluation.
    const bendBook = Bend.book_nil();
    await Bend.book_load(bendBook, modelPath, '', new Map());
    Bend.book_valid(bendBook, 0);

    const book = await checkBendFile(modelPath);

    // Unsupported target (all / Goose) must refuse rather than silently lower U32 as Nat.
    expect(() =>
      book.emit({
        target: { kind: 'all', stem: 'u32_ops' },
        functions: ['u_add'],
        laws: ['u_add_comm'],
      }),
    ).toThrow(/Goose target does not support U32/);

    // Emit TS, C11, Rust, Go modules.
    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'u32_ops.bend', flags: [] },
      functions: allFns,
      laws,
      properties: 32,
    });
    const cEm = book.emit({
      target: { kind: 'c-module', modelName: 'u32_ops.bend', flags: [], prefix: 'u32m' },
      functions: allFns,
      laws,
    });
    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'u32_ops.bend', flags: [] },
      functions: allFns,
      laws,
      properties: 32,
    });
    const goEm = book.emit({
      target: { kind: 'go-module', modelName: 'u32_ops.bend', flags: [] },
      functions: allFns,
      laws,
      properties: 32,
    });
    if (tsEm.kind !== 'module' || cEm.kind !== 'c-module' || rsEm.kind !== 'module' || goEm.kind !== 'module') {
      throw new Error('unexpected emission kinds');
    }

    // 1. TypeScript differential check against Bend2 kernel on all required boundary values.
    const tsPath = join(dir, 'u32_ops.ts');
    writeFileSync(tsPath, tsEm.source);
    const tsMod: unknown = await import(tsPath);
    expect(callDefinednessPassed(tsMod, 'check_u_add_comm_definedness')).toBe(true);
    expect(callDefinednessPassed(tsMod, 'check_u_shln_32_zero_definedness')).toBe(true);
    expect(callDefinednessPassed(tsMod, 'check_u_shrn_32_zero_definedness')).toBe(true);
    expect(callNum(tsMod, 'u_high_lit')).toBe(0xffffffff);
    expect(callNum(tsMod, 'u_pair_xor', { $: 'WP', lo: 0x80000000, hi: 0xffffffff })).toBe(0x7fffffff);

    const words = [0, 1, 31, 32, 33, 0x7fffffff, 0x80000000, 0xffffffff] as const;
    const shifts = [0, 1, 31, 32, 33] as const;

    const binFnNames = [
      'u_add',
      'u_sub',
      'u_mul',
      'u_div',
      'u_mod',
      'u_and',
      'u_or',
      'u_xor',
      'u_min',
      'u_max',
    ] as const;
    for (const fnName of binFnNames) {
      for (const a of words) {
        for (const b of words) {
          const expected = evalBendU32(
            bendBook,
            Bend.App(Bend.App(Bend.Ref(fnName), Bend.Lit('U32', a)), Bend.Lit('U32', b)),
          );
          expect(callNum(tsMod, fnName, a, b)).toBe(expected);
        }
      }
    }
    for (const fnName of ['u_inc', 'u_not', 'u_shl1', 'u_shr1'] as const) {
      for (const a of words) {
        const expected = evalBendU32(bendBook, Bend.App(Bend.Ref(fnName), Bend.Lit('U32', a)));
        expect(callNum(tsMod, fnName, a)).toBe(expected);
      }
    }
    for (const fnName of ['u_shln', 'u_shrn'] as const) {
      for (const a of words) {
        for (const n of shifts) {
          const expected = evalBendU32(
            bendBook,
            Bend.App(Bend.App(Bend.Ref(fnName), Bend.Lit('U32', a)), Bend.Lit('Nat', n)),
          );
          expect(callNum(tsMod, fnName, a, n)).toBe(expected);
        }
      }
    }
    for (const fnName of ['u_lt', 'u_le', 'u_eq'] as const) {
      for (const a of words) {
        for (const b of words) {
          const expected = evalBendBool(
            bendBook,
            Bend.App(Bend.App(Bend.Ref(fnName), Bend.Lit('U32', a)), Bend.Lit('U32', b)),
          );
          expect(callBool(tsMod, fnName, a, b)).toBe(expected);
        }
      }
    }
    for (const fnName of ['u_pop', 'u_ctz'] as const) {
      for (const a of words) {
        const expected = evalBendNat(bendBook, Bend.App(Bend.Ref(fnName), Bend.Lit('U32', a)));
        expect(callNum(tsMod, fnName, a)).toBe(expected);
      }
    }
    for (const small of [0, 1, 31, 32, 33]) {
      expect(callNum(tsMod, 'u_to_nat', small)).toBe(
        evalBendNat(bendBook, Bend.App(Bend.Ref('u_to_nat'), Bend.Lit('U32', small))),
      );
      expect(callNum(tsMod, 'u_from_nat', small)).toBe(
        evalBendU32(bendBook, Bend.App(Bend.Ref('u_from_nat'), Bend.Lit('Nat', small))),
      );
    }
    expect(callNum(tsMod, 'u_to_nat', 0xffffffff)).toBe(0xffffffff);
    expect(callNum(tsMod, 'u_from_nat', 0x1_0000_0000)).toBe(0);
    expect(callNum(tsMod, 'u_from_nat', 0x1_0000_0005)).toBe(5);

    // 2. C11 parity with strict warnings + UBSan (proves zero overshift UB and zero signed overflow).
    writeFileSync(join(dir, 'u32_ops.h'), cEm.header);
    writeFileSync(join(dir, 'u32_ops.c'), cEm.source);
    const cLines: string[] = [
      '#include <stdio.h>',
      '#include <stdlib.h>',
      '#include "u32_ops.h"',
      'static void check_u32(const char *op, uint32_t got, uint32_t want) {',
      '  if (got != want) { fprintf(stderr, "%s: got %u want %u\\n", op, got, want); exit(1); }',
      '}',
      'static void check_u64(const char *op, uint64_t got, uint64_t want) {',
      '  if (got != want) { fprintf(stderr, "%s: got %llu want %llu\\n", op, (unsigned long long)got, (unsigned long long)want); exit(1); }',
      '}',
      'int main(void) {',
      '  check_u32("high_lit", u32m_u_high_lit(), UINT32_C(4294967295));',
      '  check_u32("pair_xor", u32m_u_pair_xor((u32m_WordPair){ .lo = UINT32_C(2147483648), .hi = UINT32_C(4294967295) }), UINT32_C(2147483647));',
      '  check_u64("to_nat_max", u32m_u_to_nat(UINT32_C(4294967295)), UINT64_C(4294967295));',
      '  check_u32("from_nat_wrap0", u32m_u_from_nat(UINT64_C(4294967296)), UINT32_C(0));',
      '  check_u32("from_nat_wrap5", u32m_u_from_nat(UINT64_C(4294967301)), UINT32_C(5));',
    ];
    for (const a of words) {
      for (const b of words) {
        for (const fnName of binFnNames) {
          const want = callNum(tsMod, fnName, a, b);
          cLines.push(`  check_u32("${fnName}", u32m_${fnName}(UINT32_C(${a}), UINT32_C(${b})), UINT32_C(${want}));`);
        }
        for (const fnName of ['u_lt', 'u_le', 'u_eq'] as const) {
          const want = callBool(tsMod, fnName, a, b) ? 1 : 0;
          cLines.push(`  check_u32("${fnName}", u32m_${fnName}(UINT32_C(${a}), UINT32_C(${b})) ? 1u : 0u, ${want}u);`);
        }
      }
      for (const fnName of ['u_inc', 'u_not', 'u_shl1', 'u_shr1'] as const) {
        const want = callNum(tsMod, fnName, a);
        cLines.push(`  check_u32("${fnName}", u32m_${fnName}(UINT32_C(${a})), UINT32_C(${want}));`);
      }
      for (const n of shifts) {
        for (const fnName of ['u_shln', 'u_shrn'] as const) {
          const want = callNum(tsMod, fnName, a, n);
          cLines.push(`  check_u32("${fnName}", u32m_${fnName}(UINT32_C(${a}), UINT64_C(${n})), UINT32_C(${want}));`);
        }
      }
      for (const fnName of ['u_pop', 'u_ctz'] as const) {
        const want = callNum(tsMod, fnName, a);
        cLines.push(`  check_u64("${fnName}", u32m_${fnName}(UINT32_C(${a})), UINT64_C(${want}));`);
      }
    }
    cLines.push('  puts("C_OK");', '  return 0;', '}');
    writeFileSync(join(dir, 'c_driver.c'), cLines.join('\n'));
    const cBuild = sh(
      'clang',
      [
        '-std=c11',
        '-O2',
        '-Wall',
        '-Wextra',
        '-Wpedantic',
        '-Werror',
        '-fsanitize=undefined',
        '-fno-sanitize-recover=all',
        'u32_ops.c',
        'c_driver.c',
        '-o',
        'c_driver',
      ],
      dir,
    );
    expect({ code: cBuild.code, err: cBuild.err }).toEqual({ code: 0, err: '' });
    const cRun = sh('./c_driver', [], dir);
    expect({ code: cRun.code, out: cRun.out.trim(), err: cRun.err }).toEqual({ code: 0, out: 'C_OK', err: '' });

    // 3. Rust debug-mode parity (debug builds panic on non-wrapping overflow/overshift!).
    writeFileSync(join(dir, 'u32_model.rs'), rsEm.source);
    writeFileSync(
      join(dir, 'rs_driver.rs'),
      `mod u32_model;
fn main() {
  assert!(u32_model::check_u_add_comm_definedness().passed());
  assert!(u32_model::check_u_shln_32_zero_definedness().passed());
  assert!(u32_model::check_u_shrn_32_zero_definedness().passed());
  assert_eq!(u32_model::u_add(u32::MAX, 1), 0);
  assert_eq!(u32_model::u_sub(0, 1), u32::MAX);
  assert_eq!(u32_model::u_mul(u32::MAX, u32::MAX), 1);
  assert_eq!(u32_model::u_div(7, 0), 0);
  assert_eq!(u32_model::u_mod(7, 0), 7);
  assert_eq!(u32_model::u_shln(u32::MAX, 32), 0);
  assert_eq!(u32_model::u_shln(u32::MAX, 33), 0);
  assert_eq!(u32_model::u_shrn(u32::MAX, 32), 0);
  assert_eq!(u32_model::u_shrn(u32::MAX, 33), 0);
  assert!(u32_model::u_lt(0x7fff_ffff, 0x8000_0000));
  assert_eq!(u32_model::u_ctz(0), 32);
  assert_eq!(u32_model::u_pop(u32::MAX), 32);
  assert_eq!(u32_model::u_from_nat(0x1_0000_0005), 5);
  println!("RS_OK");
}
`,
    );
    const rsBuild = sh('rustc', ['--edition', '2021', 'rs_driver.rs', '-o', 'rs_driver'], dir);
    expect({ code: rsBuild.code, err: rsBuild.err }).toEqual({ code: 0, err: '' });
    const rsRun = sh('./rs_driver', [], dir);
    expect({ code: rsRun.code, out: rsRun.out.trim(), err: rsRun.err }).toEqual({ code: 0, out: 'RS_OK', err: '' });

    // 4. Go parity.
    writeFileSync(join(dir, 'model.go'), goEm.source);
    writeFileSync(
      join(dir, 'model_test.go'),
      `package bendmodel

import "testing"

func TestU32Semantics(t *testing.T) {
	if !Check_u_add_comm_definedness().Passed() { t.Fatal("u_add_comm failed") }
	if !Check_u_shln_32_zero_definedness().Passed() { t.Fatal("u_shln_32_zero failed") }
	if !Check_u_shrn_32_zero_definedness().Passed() { t.Fatal("u_shrn_32_zero failed") }
	if Fn_u_add(0xffffffff, 1) != 0 { t.Fatal("add wrap") }
	if Fn_u_sub(0, 1) != 0xffffffff { t.Fatal("sub wrap") }
	if Fn_u_mul(0xffffffff, 0xffffffff) != 1 { t.Fatal("mul wrap") }
	if Fn_u_div(7, 0) != 0 || Fn_u_mod(7, 0) != 7 { t.Fatal("div/mod zero") }
	if Fn_u_shln(0xffffffff, 32) != 0 || Fn_u_shln(0xffffffff, 33) != 0 { t.Fatal("shln >= 32") }
	if Fn_u_shrn(0xffffffff, 32) != 0 || Fn_u_shrn(0xffffffff, 33) != 0 { t.Fatal("shrn >= 32") }
	if !Fn_u_lt(0x7fffffff, 0x80000000) { t.Fatal("unsigned lt") }
	if Fn_u_ctz(0) != 32 || Fn_u_pop(0xffffffff) != 32 { t.Fatal("ctz/pop") }
	if Fn_u_from_nat(0x100000005) != 5 { t.Fatal("from_nat wrap") }
}
`,
    );
    const goRun = sh('go', ['test', 'model.go', 'model_test.go'], dir);
    expect({ code: goRun.code, out: goRun.out, err: goRun.err }).toEqual({
      code: 0,
      out: expect.stringContaining('ok'),
      err: '',
    });
  });
});
