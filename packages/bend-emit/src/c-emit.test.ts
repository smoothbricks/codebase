import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { checkBendFile, compileCToBitcode } from './emit.js';

function withTempDir<T>(fn: (dir: string) => Promise<T> | T): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-c-test-'));
  return Promise.resolve(fn(dir)).finally(() => rmSync(dir, { recursive: true, force: true }));
}

function sh(cmd: string, args: string[], cwd: string, env?: NodeJS.ProcessEnv) {
  const r = spawnSync(cmd, args, {
    cwd,
    encoding: 'utf8',
    maxBuffer: 1 << 26,
    ...(env !== undefined ? { env } : {}),
  });
  return { code: r.status ?? -1, out: r.stdout ?? '', err: r.error?.message ?? r.stderr ?? '' };
}

const CLI = join(import.meta.dir, '../bin/bend-emit.ts');

const FORBIDDEN_SYMBOLS = [
  'main',
  'sigaction',
  'sigaltstack',
  'malloc',
  'calloc',
  'realloc',
  'free',
  'abort',
  'exit',
  '_exit',
  'pthread_mutex_lock',
  'pthread_mutex_unlock',
  'printf',
  'fprintf',
  'puts',
  '__assert_fail',
] as const;

/** Normalize a symbol name from `nm` (strip leading `_` on Mach-O). */
function normSym(sym: string): string {
  return sym.startsWith('_') ? sym.slice(1) : sym;
}

/**
 * Inspect symbol hygiene (`{ definedGlobal, undefinedSyms, allSyms }`) for `.bc` bitcode (via
 * LLVM IR disassembly) and `.o` objects (via `nm`).
 */
function inspectSymbols(filePath: string, cwd: string) {
  if (filePath.endsWith('.bc')) {
    // Disassemble bitcode directly to textual LLVM IR: GNU nm cannot read .bc, and lowering .bc to
    // an unoptimized .o injects target-specific libc calls (e.g. memset on Linux x86_64) for llvm.*
    // intrinsics that are not undefined symbols in the bitcode itself.
    const ir = sh(
      'clang',
      ['-Wno-unused-command-line-argument', '-x', 'ir', '-S', '-emit-llvm', filePath, '-o', '-'],
      cwd,
    );
    expect({ code: ir.code, err: ir.err }).toEqual({ code: 0, err: '' });
    const definedGlobal: string[] = [];
    const undefinedSyms: string[] = [];
    const allSyms: string[] = [];
    for (const rawLine of ir.out.split('\n')) {
      const line = rawLine.trim();
      const defMatch = /^define\s+(.+?)\s+@"?([^"(\s]+)"?\s*\(/.exec(line);
      if (defMatch !== null) {
        const prefix = defMatch[1] ?? '';
        const name = defMatch[2] ?? '';
        allSyms.push(name);
        if (!/\b(internal|private)\b/.test(prefix)) {
          definedGlobal.push(name);
        }
        continue;
      }
      const declMatch = /^declare\s+.+?\s+@"?([^"(\s]+)"?\s*\(/.exec(line);
      if (declMatch !== null) {
        const name = declMatch[1] ?? '';
        if (name.startsWith('llvm.')) continue;
        allSyms.push(name);
        undefinedSyms.push(name);
      }
    }
    return { definedGlobal: definedGlobal.sort(), undefinedSyms: undefinedSyms.sort(), allSyms };
  }
  const r = sh('nm', [filePath], cwd);
  expect({ code: r.code, err: r.err }).toEqual({ code: 0, err: '' });
  const definedGlobal: string[] = [];
  const undefinedSyms: string[] = [];
  const allSyms: string[] = [];
  for (const rawLine of r.out.split('\n')) {
    const line = rawLine.trim();
    if (line === '') continue;
    const parts = line.split(/\s+/);
    const kind = parts.length === 2 ? parts[0] : parts[1];
    const name = parts.length === 2 ? parts[1] : parts[2];
    if (kind === undefined || name === undefined) continue;
    const norm = normSym(name);
    allSyms.push(norm);
    if (kind === 'T') definedGlobal.push(norm);
    if (kind === 'U') undefinedSyms.push(norm);
  }
  return { definedGlobal: definedGlobal.sort(), undefinedSyms: undefinedSyms.sort(), allSyms };
}

test('C11 and LLVM bitcode match TypeScript bit-for-bit across Nat arithmetic, comparisons, Bool, and bitwise ops', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'arith_bits.bend');
    writeFileSync(
      modelPath,
      `import Base

def sub_s(+a: Nat, +b: Nat) -> Nat:
  match a b:
    case 0n _:
      0n
    case 1n+ap 0n:
      1n+ap
    case 1n+ap 1n+bp:
      sub_s(ap, bp)

def mul_s(+a: Nat, +b: Nat) -> Nat:
  match a:
    case 0n:
      0n
    case 1n+p:
      Nat.add(b, mul_s(p, b))

def odd(+n: Nat) -> Bool:
  match n:
    case 0n:
      False{}
    case 1n:
      True{}
    case 2n+p:
      odd(p)

def half(+n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n:
      0n
    case 2n+p:
      1n+half(p)

def bit_of(+b: Bool) -> Nat:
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

def shl(+a: Nat, +b: Nat) -> Nat:
  match b:
    case 0n:
      a
    case 1n+bp:
      Nat.mul(2n, shl(a, bp))

def shr(+a: Nat, +b: Nat) -> Nat:
  match b:
    case 0n:
      a
    case 1n+bp:
      half(shr(a, bp))

def popcount_go(+k: Nat, +a: Nat) -> Nat:
  match k:
    case 0n:
      0n
    case 1n+kp:
      Nat.add(bit_of(odd(a)), popcount_go(kp, half(a)))

def popcount(+a: Nat) -> Nat:
  popcount_go(a, a)

def ctz_step(+b: Bool, +rest: Nat) -> Nat:
  match b:
    case True{}:
      0n
    case False{}:
      1n+rest

def ctz_go(+k: Nat, +a: Nat) -> Nat:
  match k:
    case 0n:
      0n
    case 1n+kp:
      ctz_step(odd(a), ctz_go(kp, half(a)))

def ctz(+a: Nat) -> Nat:
  ctz_go(a, a)

def my_le(+a: Nat, +b: Nat) -> Bool:
  match a:
    case 0n:
      True{}
    case 1n+ap:
      match b:
        case 0n:
          False{}
        case 1n+bp:
          my_le(ap, bp)

def arith_mix(+a: Nat, +b: Nat) -> Nat:
  Nat.add(Nat.add(sub_s(a, b), mul_s(Nat.mod(a, 17n), Nat.div(b, 3n))), Nat.add(Nat.div(a, b), Nat.mod(a, b)))

def bit_mix(+a: Nat, +b: Nat) -> Nat:
  Nat.add(
    Nat.add(bit_and(a, b), bit_or(a, b)),
    Nat.add(bit_xor(a, b), Nat.add(shl(Nat.mod(a, 1024n), Nat.mod(b, 20n)), Nat.add(shr(a, Nat.mod(b, 50n)), Nat.add(popcount(a), ctz(b)))))
  )

def cmp_mix(+a: Nat, +b: Nat, +flag: Bool) -> Bool:
  Bool.xor(flag, Bool.or(Bool.and(my_le(a, b), Nat.is_ne(a, b)), Bool.and(Nat.is_gt(a, b), Nat.is_ge(a, 10n))))
`,
    );

    const book = await checkBendFile(modelPath);
    const fns = ['arith_mix', 'bit_mix', 'cmp_mix', 'popcount', 'ctz', 'bit_and', 'bit_or', 'bit_xor', 'shl', 'shr'];

    const cEm = book.emit({
      target: { kind: 'c-module', modelName: 'arith_bits.bend', flags: ['--fns', fns.join(',')], prefix: 'ab' },
      functions: fns,
    });
    if (cEm.kind !== 'c-module') throw new Error('expected c-module');

    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'arith_bits.bend', flags: [] },
      functions: fns,
    });
    if (tsEm.kind !== 'module') throw new Error('expected ts-module');

    // Pure C11 freestanding includes only.
    expect(cEm.source).toContain('#include <stdint.h>');
    expect(cEm.source).toContain('#include <stdbool.h>');
    expect(cEm.source).toContain('#include <stddef.h>');
    expect(cEm.source).not.toContain('<stdio.h>');
    expect(cEm.source).not.toContain('<stdlib.h>');
    expect(cEm.source).not.toContain('pthread');
    expect(cEm.source).not.toContain('abort(');
    expect(cEm.source).not.toContain('malloc(');

    // Dead unlowered helpers (e.g. bit_and_go, popcount_go) are pruned after Nat lowering.
    expect(cEm.source).not.toContain('bit_and_go');
    expect(cEm.source).not.toContain('popcount_go');

    const cPath = join(dir, 'arith_bits.c');
    const hPath = join(dir, 'arith_bits.h');
    const bcPath = join(dir, 'arith_bits.bc');
    const objPath = join(dir, 'arith_bits.o');
    const tsPath = join(dir, 'arith_bits.ts');
    writeFileSync(cPath, cEm.source);
    writeFileSync(hPath, cEm.header);
    writeFileSync(tsPath, tsEm.source);
    compileCToBitcode({ source: cEm.source, outPath: bcPath });

    // Strict C11 compilation with -Wall -Wextra -Wpedantic -Werror produces zero warnings.
    const strictC = sh(
      'clang',
      ['-std=c11', '-O2', '-Wall', '-Wextra', '-Wpedantic', '-Werror', '-c', cPath, '-o', objPath],
      dir,
    );
    expect({ code: strictC.code, err: strictC.err }).toEqual({ code: 0, err: '' });

    // Verify symbol hygiene on both .bc and .o.
    for (const artifact of [bcPath, objPath]) {
      const syms = inspectSymbols(artifact, dir);
      expect(syms.definedGlobal).toEqual(fns.map((f) => `ab_${f}`).sort());
      expect(syms.undefinedSyms).toEqual([]);
      for (const bad of FORBIDDEN_SYMBOLS) {
        expect(syms.allSyms).not.toContain(bad);
      }
    }

    // Write parity harness in C (using generated header) and TS.
    const pairs: readonly [number, number][] = [
      [0, 0],
      [0, 1],
      [1, 0],
      [1, 1],
      [7, 3],
      [19, 0],
      [255, 64],
      [1024, 15],
      [65535, 31],
      [1234567, 891011],
      [1099511627775, 42], // 2^40 - 1
      [17592186044416, 48], // 2^44
    ];

    const cHarness = join(dir, 'harness.c');
    writeFileSync(
      cHarness,
      `#include <inttypes.h>
#include <stdio.h>
#include "arith_bits.h"

int main(void) {
  const uint64_t xs[] = { ${pairs.map(([a]) => `UINT64_C(${a})`).join(', ')} };
  const uint64_t ys[] = { ${pairs.map(([, b]) => `UINT64_C(${b})`).join(', ')} };
  const size_t n = sizeof(xs) / sizeof(xs[0]);
  for (size_t i = 0; i < n; i++) {
    uint64_t a = xs[i];
    uint64_t b = ys[i];
    printf("%" PRIu64 " %" PRIu64 " %d %d %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 "\\n",
      ab_arith_mix(a, b),
      ab_bit_mix(a, b),
      ab_cmp_mix(a, b, false) ? 1 : 0,
      ab_cmp_mix(a, b, true) ? 1 : 0,
      ab_popcount(a),
      ab_ctz(b),
      ab_bit_and(a, b),
      ab_bit_or(a, b),
      ab_bit_xor(a, b),
      ab_shl(a % 1024, b % 20),
      ab_shr(a, b % 52));
  }
  return 0;
}
`,
    );

    const tsHarness = join(dir, 'harness.ts');
    writeFileSync(
      tsHarness,
      `import { arith_mix, bit_mix, cmp_mix, popcount, ctz, bit_and, bit_or, bit_xor, shl, shr } from './arith_bits.ts';
const pairs: [number, number][] = ${JSON.stringify(pairs)};
for (const [a, b] of pairs) {
  console.log([
    arith_mix(a, b),
    bit_mix(a, b),
    cmp_mix(a, b, false) ? 1 : 0,
    cmp_mix(a, b, true) ? 1 : 0,
    popcount(a),
    ctz(b),
    bit_and(a, b),
    bit_or(a, b),
    bit_xor(a, b),
    shl(a % 1024, b % 20),
    shr(a, b % 52),
  ].join(' '));
}
`,
    );

    // Link harness against .o (from .c) AND against .bc (from LLVM bitcode).
    const linkObj = sh('clang', ['-std=c11', '-O2', cHarness, objPath, '-o', join(dir, 'run_obj')], dir);
    expect({ code: linkObj.code, err: linkObj.err }).toEqual({ code: 0, err: '' });
    const linkBc = sh('clang', ['-std=c11', '-O2', cHarness, bcPath, '-o', join(dir, 'run_bc')], dir);
    expect({ code: linkBc.code, err: linkBc.err }).toEqual({ code: 0, err: '' });

    const outTs = sh('bun', [tsHarness], dir);
    const outObj = sh(join(dir, 'run_obj'), [], dir);
    const outBc = sh(join(dir, 'run_bc'), [], dir);
    expect({ ts: outTs.code, obj: outObj.code, bc: outBc.code }).toEqual({ ts: 0, obj: 0, bc: 0 });
    expect(outObj.out).toBe(outTs.out);
    expect(outBc.out).toBe(outTs.out);
  });
});

test('C11 and LLVM bitcode support finite ADTs, enums, product structs, Sigma tuples, nested ADTs, keyword fields, and 0-arg fns', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'adts.bend');
    writeFileSync(
      modelPath,
      `import Base

type Span is Data:
  MkSpan{lo: Nat, hi: Nat}

type Tier is Data:
  Low{}
  Mid{}
  High{}

type RouteDecision is Data:
  Drop{}
  Forward{lane: Nat, mask: Nat}
  Escalate{span: Span, tier: Tier}

type KeywordRecord is Data:
  MkKeywordRecord{default: Nat, class: Bool, int: Nat}

def default_tier() -> Tier:
  Mid{}

def keep_first(a: Nat, +ignored: Bool) -> Nat:
  a

def score_keyword(r: KeywordRecord) -> Nat:
  match r:
    case MkKeywordRecord{default, class, int}:
      match class:
        case True{}:
          Nat.add(default, int)
        case False{}:
          Nat.sub(default, int)

def swap_pair(p: Pair(Nat, Bool)) -> Pair(Bool, Nat):
  match p:
    case Tuple{fst, snd}:
      Tuple{snd, Nat.add(fst, 1n)}

def tier_weight(t: Tier) -> Nat:
  match t:
    case Low{}:
      1n
    case Mid{}:
      4n
    case High{}:
      16n

def pick_route(in_order: Bool, small_span: Bool, +lo: Nat, +hi: Nat, +t: Tier) -> RouteDecision:
  match in_order:
    case False{}:
      Drop{}
    case True{}:
      match small_span:
        case True{}:
          Forward{lo, Nat.add(hi, tier_weight(t))}
        case False{}:
          Escalate{MkSpan{lo, hi}, t}

def classify_span(w: Span, +t: Tier, active: Bool) -> RouteDecision:
  match w:
    case MkSpan{+lo, +hi}:
      match active:
        case False{}:
          Drop{}
        case True{}:
          pick_route(Nat.is_le(lo, hi), Nat.is_lt(Nat.sub(hi, lo), 8n), lo, hi, t)

def eval_decision(d: RouteDecision) -> Maybe<Nat>:
  match d:
    case Drop{}:
      None{}
    case Forward{lane, mask}:
      Some{Nat.add(lane, mask)}
    case Escalate{span, tier}:
      match span:
        case MkSpan{lo, hi}:
          Some{Nat.mul(Nat.sub(hi, lo), tier_weight(tier))}
`,
    );

    const book = await checkBendFile(modelPath);
    const fns = ['eval_decision', 'default_tier', 'keep_first', 'score_keyword', 'swap_pair', 'classify_span'];
    const cEm = book.emit({
      target: { kind: 'c-module', modelName: 'adts.bend', flags: [], prefix: 'rt' },
      functions: fns,
    });
    if (cEm.kind !== 'c-module') throw new Error('expected c-module');

    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'adts.bend', flags: [] },
      functions: fns,
    });
    if (tsEm.kind !== 'module') throw new Error('expected ts-module');

    // Verify 0-arg C11 prototype uses `(void)` and internal helper `tier_weight` is `static`.
    expect(cEm.header).toContain('rt_Tier rt_default_tier(void);');
    expect(cEm.source).toContain('static uint64_t bend_fn_tier_weight(rt_Tier');
    expect(cEm.header).not.toContain('tier_weight');

    // Topological order: Span and Tier must appear BEFORE RouteDecision!
    expect(cEm.header.indexOf('} rt_Span;')).toBeLessThan(cEm.header.indexOf('} rt_RouteDecision;'));
    expect(cEm.header.indexOf('} rt_Tier;')).toBeLessThan(cEm.header.indexOf('} rt_RouteDecision;'));

    const cPath = join(dir, 'adts.c');
    const hPath = join(dir, 'adts.h');
    const bcPath = join(dir, 'adts.bc');
    const objPath = join(dir, 'adts.o');
    const tsPath = join(dir, 'adts.ts');
    writeFileSync(cPath, cEm.source);
    writeFileSync(hPath, cEm.header);
    writeFileSync(tsPath, tsEm.source);
    compileCToBitcode({ source: cEm.source, outPath: bcPath });

    const strictC = sh(
      'clang',
      ['-std=c11', '-O2', '-Wall', '-Wextra', '-Wpedantic', '-Werror', '-c', cPath, '-o', objPath],
      dir,
    );
    expect({ code: strictC.code, err: strictC.err }).toEqual({ code: 0, err: '' });

    // Header must also parse cleanly as C++17 (extern "C" guard + C++ keyword sanitization).
    const cxxCheck = join(dir, 'check_hdr.cpp');
    writeFileSync(cxxCheck, '#include "adts.h"\nint dummy(void) { return (int)rt_default_tier(); }\n');
    const strictCxx = sh(
      'clang++',
      ['-std=c++17', '-Wall', '-Wextra', '-Werror', '-Wno-unused-command-line-argument', '-fsyntax-only', cxxCheck],
      dir,
    );
    expect({ code: strictCxx.code, err: strictCxx.err }).toEqual({ code: 0, err: '' });

    // Symbol hygiene: internal `tier_weight` must NOT be exported.
    const bcSyms = inspectSymbols(bcPath, dir);
    expect(bcSyms.definedGlobal).toEqual(fns.map((f) => `rt_${f}`).sort());
    expect(bcSyms.undefinedSyms).toEqual([]);

    const cHarness = join(dir, 'harness.c');
    writeFileSync(
      cHarness,
      `#include <inttypes.h>
#include <stdio.h>
#include "adts.h"

static void print_maybe(rt_Maybe_Nat m) {
  if (m.tag == rt_Maybe_Nat_None) {
    printf("None");
  } else {
    printf("Some(%" PRIu64 ")", m.payload.Some.value);
  }
}

int main(void) {
  printf("default_tier=%d\\n", (int)rt_default_tier());
  printf("keep_first=%" PRIu64 "\\n", rt_keep_first(UINT64_C(77), true));
  rt_KeywordRecord kr1 = { .v_default = UINT64_C(10), .v_class = true, .v_int = UINT64_C(3) };
  rt_KeywordRecord kr2 = { .v_default = UINT64_C(10), .v_class = false, .v_int = UINT64_C(3) };
  printf("kw=%" PRIu64 ",%" PRIu64 "\\n", rt_score_keyword(kr1), rt_score_keyword(kr2));

  rt_Sigma_Nat_Bool p = { .fst = UINT64_C(41), .snd = true };
  rt_Sigma_Bool_Nat sp = rt_swap_pair(p);
  printf("swap=%d,%" PRIu64 "\\n", sp.fst ? 1 : 0, sp.snd);

  const uint64_t los[] = { 0, 5, 10, 2 };
  const uint64_t his[] = { 3, 5, 4, 20 };
  const rt_Tier tiers[] = { rt_Tier_Low, rt_Tier_Mid, rt_Tier_High };
  for (size_t i = 0; i < 4; i++) {
    for (size_t ti = 0; ti < 3; ti++) {
      for (int act = 0; act < 2; act++) {
        rt_Span w = { .lo = los[i], .hi = his[i] };
        rt_RouteDecision d = rt_classify_span(w, tiers[ti], act != 0);
        rt_Maybe_Nat m = rt_eval_decision(d);
        printf("c=%zu,%zu,%d tag=%d ", i, ti, act, (int)d.tag);
        print_maybe(m);
        printf("\\n");
      }
    }
  }
  return 0;
}
`,
    );

    const tsHarness = join(dir, 'harness.ts');
    writeFileSync(
      tsHarness,
      `import { default_tier, keep_first, score_keyword, swap_pair, classify_span, eval_decision } from './adts.ts';
const tierOrd = (t: { readonly $: string }) => t.$ === 'Low' ? 0 : t.$ === 'Mid' ? 1 : 2;
const decTag = (d: { readonly $: string }) => d.$ === 'Drop' ? 0 : d.$ === 'Forward' ? 1 : 2;
const fmtMaybe = (m: { readonly $: 'None' } | { readonly $: 'Some'; readonly value: number }) => m.$ === 'None' ? 'None' : \`Some(\${m.value})\`;

console.log(\`default_tier=\${tierOrd(default_tier())}\`);
console.log(\`keep_first=\${keep_first(77, true)}\`);
console.log(\`kw=\${score_keyword({ $: 'MkKeywordRecord', default: 10, class: true, int: 3 })},\${score_keyword({ $: 'MkKeywordRecord', default: 10, class: false, int: 3 })}\`);
const sp = swap_pair({ $: 'Tuple', fst: 41, snd: true });
console.log(\`swap=\${sp.fst ? 1 : 0},\${sp.snd}\`);

const los = [0, 5, 10, 2];
const his = [3, 5, 4, 20];
const tiers = [{ $: 'Low' }, { $: 'Mid' }, { $: 'High' }] as const;
for (let i = 0; i < 4; i++) {
  for (let ti = 0; ti < 3; ti++) {
    for (let act = 0; act < 2; act++) {
      const d = classify_span({ $: 'MkSpan', lo: los[i]!, hi: his[i]! }, tiers[ti]!, act !== 0);
      const m = eval_decision(d);
      console.log(\`c=\${i},\${ti},\${act} tag=\${decTag(d)} \${fmtMaybe(m)}\`);
    }
  }
}
`,
    );

    const linkBc = sh('clang', ['-std=c11', '-O2', cHarness, bcPath, '-o', join(dir, 'run_bc')], dir);
    expect({ code: linkBc.code, err: linkBc.err }).toEqual({ code: 0, err: '' });
    const outTs = sh('bun', [tsHarness], dir);
    const outBc = sh(join(dir, 'run_bc'), [], dir);
    expect({ ts: outTs.code, bc: outBc.code }).toEqual({ ts: 0, bc: 0 });
    expect(outBc.out).toBe(outTs.out);
  });
});

test('self-tail-recursive functions lower to iterative for (;;) loops and survive 250,000+ iterations without stack overflow', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'tco.bend');
    writeFileSync(
      modelPath,
      `import Base

def sum_down(+n: Nat, +acc: Nat) -> Nat:
  match n:
    case 0n:
      acc
    case 1n+p:
      sum_down(p, Nat.add(acc, 1n+p))

def gcd_iter(+fuel: Nat, +a: Nat, +b: Nat) -> Nat:
  match fuel:
    case 0n:
      a
    case 1n+fp:
      match b:
        case 0n:
          a
        case 1n+bp:
          gcd_iter(fp, 1n+bp, Nat.mod(a, 1n+bp))
`,
    );

    const book = await checkBendFile(modelPath);
    const fns = ['sum_down', 'gcd_iter'];
    const cEm = book.emit({
      target: { kind: 'c-module', modelName: 'tco.bend', flags: [], prefix: 'tco' },
      functions: fns,
    });
    if (cEm.kind !== 'c-module') throw new Error('expected c-module');

    // Must emit iterative `for (;;)` loops with `continue;` and zero recursive self-calls.
    expect(cEm.source).toContain('for (;;)');
    expect(cEm.source).toContain('continue;');
    expect(cEm.source.match(/tco_sum_down\(/g)?.length).toBe(2); // prototype + definition only
    expect(cEm.source.match(/tco_gcd_iter\(/g)?.length).toBe(2);

    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'tco.bend', flags: [] },
      functions: fns,
    });
    if (tsEm.kind !== 'module') throw new Error('expected ts-module');

    const hPath = join(dir, 'tco.h');
    const bcPath = join(dir, 'tco.bc');
    const tsPath = join(dir, 'tco.ts');
    writeFileSync(hPath, cEm.header);
    writeFileSync(tsPath, tsEm.source);
    compileCToBitcode({ source: cEm.source, outPath: bcPath });

    const cHarness = join(dir, 'harness.c');
    writeFileSync(
      cHarness,
      `#include <inttypes.h>
#include <stdio.h>
#include "tco.h"

int main(void) {
  printf("%" PRIu64 "\\n", tco_sum_down(UINT64_C(250000), UINT64_C(0)));
  printf("%" PRIu64 "\\n", tco_gcd_iter(UINT64_C(100), UINT64_C(1071), UINT64_C(462)));
  printf("%" PRIu64 "\\n", tco_gcd_iter(UINT64_C(100), UINT64_C(999983), UINT64_C(314159)));
  return 0;
}
`,
    );
    const tsHarness = join(dir, 'harness.ts');
    writeFileSync(
      tsHarness,
      `import { sum_down, gcd_iter } from './tco.ts';
console.log(String(sum_down(250000, 0)));
console.log(String(gcd_iter(100, 1071, 462)));
console.log(String(gcd_iter(100, 999983, 314159)));
`,
    );

    // Compile at -O0 on the harness AND test the .bc directly to ensure loop (not TCO pass) prevents overflow.
    const linkBc = sh('clang', ['-std=c11', '-O0', '-Wno-#warnings', cHarness, bcPath, '-o', join(dir, 'run_bc')], dir);
    expect({ code: linkBc.code, err: linkBc.err }).toEqual({ code: 0, err: '' });
    const outTs = sh('bun', [tsHarness], dir);
    const outBc = sh(join(dir, 'run_bc'), [], dir);
    expect({ ts: outTs.code, bc: outBc.code }).toEqual({ ts: 0, bc: 0 });
    expect(outBc.out).toBe('31250125000\n21\n1\n');
    expect(outBc.out).toBe(outTs.out);
  });
});

test('decision-law book with bounds, classifier, bitmask lane allocator, and List law emits clean C11/.bc + proven manifest via CLI', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'scheduler_laws.bend');
    writeFileSync(
      modelPath,
      `import Base

type LaneKind is Data:
  Fast{}
  Bulk{}
  Admin{}

type Plan is Data:
  Deny{code: Nat}
  Admit{lane: Nat, budget: Nat, next_mask: Nat}

def odd(+n: Nat) -> Bool:
  match n:
    case 0n:
      False{}
    case 1n:
      True{}
    case 2n+p:
      odd(p)

def half(+n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n:
      0n
    case 2n+p:
      1n+half(p)

def bit_of(+b: Bool) -> Nat:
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

def shl(+a: Nat, +b: Nat) -> Nat:
  match b:
    case 0n:
      a
    case 1n+bp:
      Nat.mul(2n, shl(a, bp))

def popcount_go(+k: Nat, +a: Nat) -> Nat:
  match k:
    case 0n:
      0n
    case 1n+kp:
      Nat.add(bit_of(odd(a)), popcount_go(kp, half(a)))

def popcount(+a: Nat) -> Nat:
  popcount_go(a, a)

def ctz_step(+b: Bool, +rest: Nat) -> Nat:
  match b:
    case True{}:
      0n
    case False{}:
      1n+rest

def ctz_go(+k: Nat, +a: Nat) -> Nat:
  match k:
    case 0n:
      0n
    case 1n+kp:
      ctz_step(odd(a), ctz_go(kp, half(a)))

def ctz(+a: Nat) -> Nat:
  match a:
    case 0n:
      64n
    case 1n+ap:
      ctz_go(1n+ap, 1n+ap)

def pick_u64(cond: Bool, +t: Nat, +f: Nat) -> Nat:
  match cond:
    case True{}:
      t
    case False{}:
      f

def clamp_budget(+req: Nat, +cap: Nat) -> Nat:
  pick_u64(Nat.is_le(req, cap), req, cap)

def kind_cap(k: LaneKind) -> Nat:
  match k:
    case Fast{}:
      64n
    case Bulk{}:
      256n
    case Admin{}:
      1024n

def plan_admit_nonempty(+req: Nat, +free_mask: Nat, +k: LaneKind) -> Plan:
  match req:
    case 0n:
      Deny{2n}
    case 1n+rp:
      Admit{
        ctz(free_mask),
        clamp_budget(1n+rp, kind_cap(k)),
        bit_and(free_mask, Nat.sub(free_mask, 1n))
      }

def plan_admit(+free_mask: Nat, +req: Nat, +k: LaneKind) -> Plan:
  match free_mask:
    case 0n:
      Deny{1n}
    case 1n+mp:
      plan_admit_nonempty(req, 1n+mp, k)

def active_lanes(mask: Nat) -> Nat:
  popcount(mask)

def mark_busy(mask: Nat, lane: Nat) -> Nat:
  bit_or(mask, shl(1n, lane))

# Law over a pure scalar kernel function.
law zero_mask_denies:
  for +req: Nat
  for +k: LaneKind
  {plan_admit(0n, req, k) == Deny{1n} : Plan}

def zero_mask_denies(req, k):
  {==}

# Law over a List<Nat>: proves laws can mention Lists for manifest provenance
# without blocking pure C11 emission of scalar/ADT runtime kernels.
law list_append_nil_left:
  for +xs: +List<Nat>
  {List.append(&2, Nat, [], xs) == xs : +List<Nat>}

def list_append_nil_left(xs):
  {==}
`,
    );

    const outDir = join(dir, 'out');
    const cPath = join(outDir, 'sched.c');
    const hPath = join(outDir, 'sched.h');
    const bcPath = join(outDir, 'sched.bc');
    const manifestPath = join(outDir, 'sched.manifest.json');

    const cliRes = sh(
      'bun',
      [
        CLI,
        modelPath,
        '--c-module',
        cPath,
        '--c-header',
        hPath,
        '--bc',
        bcPath,
        '--c-prefix',
        'sched',
        '--fns',
        'plan_admit,active_lanes,mark_busy',
        '--laws',
        'zero_mask_denies,list_append_nil_left',
        '--no-corpus',
        'all',
        '--manifest',
        manifestPath,
      ],
      dir,
    );
    expect({ code: cliRes.code, err: cliRes.err }).toEqual({ code: 0, err: '' });
    expect(existsSync(cPath)).toBe(true);
    expect(existsSync(hPath)).toBe(true);
    expect(existsSync(bcPath)).toBe(true);
    expect(existsSync(manifestPath)).toBe(true);

    // Manifest has both proven laws with 64-char BLAKE3 hex digests.
    const manifest: unknown = JSON.parse(readFileSync(manifestPath, 'utf8'));
    expect(manifest).toMatchObject({
      modelName: 'scheduler_laws.bend',
      hashAlgorithm: 'blake3',
      laws: [
        { name: 'zero_mask_denies', proven: true },
        { name: 'list_append_nil_left', proven: true },
      ],
    });

    // Strict C11 warning check and symbol hygiene check.
    const objPath = join(outDir, 'sched.o');
    const strictC = sh(
      'clang',
      ['-std=c11', '-O2', '-Wall', '-Wextra', '-Wpedantic', '-Werror', '-c', cPath, '-o', objPath],
      dir,
    );
    expect({ code: strictC.code, err: strictC.err }).toEqual({ code: 0, err: '' });
    const syms = inspectSymbols(bcPath, dir);
    expect(syms.definedGlobal).toEqual(['sched_active_lanes', 'sched_mark_busy', 'sched_plan_admit']);
    expect(syms.undefinedSyms).toEqual([]);
    for (const bad of FORBIDDEN_SYMBOLS) {
      expect(syms.allSyms).not.toContain(bad);
    }

    // Differential parity against TS module.
    const book = await checkBendFile(modelPath);
    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'scheduler_laws.bend', flags: [] },
      functions: ['plan_admit', 'active_lanes', 'mark_busy'],
    });
    if (tsEm.kind !== 'module') throw new Error('expected ts-module');
    writeFileSync(join(outDir, 'sched.ts'), tsEm.source);

    const cHarness = join(outDir, 'harness.c');
    writeFileSync(
      cHarness,
      `#include <inttypes.h>
#include <stdio.h>
#include "sched.h"

int main(void) {
  const uint64_t masks[] = { 0, 1, 6, 0x108, 0xff00 };
  const uint64_t reqs[] = { 0, 32, 128, 2048 };
  const sched_LaneKind kinds[] = { sched_LaneKind_Fast, sched_LaneKind_Bulk, sched_LaneKind_Admin };
  for (size_t mi = 0; mi < 5; mi++) {
    for (size_t ri = 0; ri < 4; ri++) {
      for (size_t ki = 0; ki < 3; ki++) {
        sched_Plan p = sched_plan_admit(masks[mi], reqs[ri], kinds[ki]);
        if (p.tag == sched_Plan_Deny) {
          printf("Deny(%" PRIu64 ")\\n", p.payload.Deny.code);
        } else {
          printf("Admit(%" PRIu64 ",%" PRIu64 ",%" PRIu64 ") busy=%" PRIu64 " cnt=%" PRIu64 "\\n",
            p.payload.Admit.lane,
            p.payload.Admit.budget,
            p.payload.Admit.next_mask,
            sched_mark_busy(p.payload.Admit.next_mask, p.payload.Admit.lane),
            sched_active_lanes(masks[mi]));
        }
      }
    }
  }
  return 0;
}
`,
    );

    const tsHarness = join(outDir, 'harness.ts');
    writeFileSync(
      tsHarness,
      `import { plan_admit, active_lanes, mark_busy } from './sched.ts';
const masks = [0, 1, 6, 0x108, 0xff00];
const reqs = [0, 32, 128, 2048];
const kinds = [{ $: 'Fast' }, { $: 'Bulk' }, { $: 'Admin' }] as const;
for (const m of masks) {
  for (const r of reqs) {
    for (const k of kinds) {
      const p = plan_admit(m, r, k);
      if (p.$ === 'Deny') {
        console.log(\`Deny(\${p.code})\`);
      } else {
        console.log(\`Admit(\${p.lane},\${p.budget},\${p.next_mask}) busy=\${mark_busy(p.next_mask, p.lane)} cnt=\${active_lanes(m)}\`);
      }
    }
  }
}
`,
    );

    const linkBc = sh('clang', ['-std=c11', '-O2', cHarness, bcPath, '-o', join(outDir, 'run_bc')], outDir);
    expect({ code: linkBc.code, err: linkBc.err }).toEqual({ code: 0, err: '' });
    const outTs = sh('bun', [tsHarness], outDir);
    const outBc = sh(join(outDir, 'run_bc'), [], outDir);
    expect({ ts: outTs.code, bc: outBc.code }).toEqual({ ts: 0, bc: 0 });
    expect(outBc.out).toBe(outTs.out);
  });
});

test('two separate .bc modules from colliding books link into one binary with zero duplicate symbols', async () => {
  await withTempDir(async (dir) => {
    const bookA = join(dir, 'alpha-policy.bend');
    const bookB = join(dir, 'beta-policy.bend');
    writeFileSync(
      bookA,
      `import Base

type Decision is Data:
  Allow{weight: Nat}
  Deny{}

def score_helper(x: Nat) -> Nat:
  Nat.add(x, 10n)

def pick_a(deny: Bool, +x: Nat) -> Decision:
  match deny:
    case True{}:
      Deny{}
    case False{}:
      Allow{score_helper(x)}

def decide(+x: Nat) -> Decision:
  pick_a(Nat.is_lt(x, 5n), x)
`,
    );
    writeFileSync(
      bookB,
      `import Base

type Decision is Data:
  Allow{weight: Nat}
  Deny{}

def score_helper(x: Nat) -> Nat:
  Nat.mul(x, 3n)

def decide(x: Nat) -> Decision:
  match x:
    case 0n:
      Deny{}
    case 1n+xp:
      Allow{score_helper(1n+xp)}
`,
    );

    // Emit bookA with default prefix derived from filename (`alpha_policy`) and bookB with explicit `--c-prefix beta`.
    const rA = sh(
      'bun',
      [CLI, bookA, '--c-header', join(dir, 'alpha.h'), '--bc', join(dir, 'alpha.bc'), '--fns', 'decide'],
      dir,
    );
    const rB = sh(
      'bun',
      [
        CLI,
        bookB,
        '--c-header',
        join(dir, 'beta.h'),
        '--bc',
        join(dir, 'beta.bc'),
        '--c-prefix',
        'beta',
        '--fns',
        'decide',
      ],
      dir,
    );
    expect({ a: rA.code, b: rB.code, aErr: rA.err, bErr: rB.err }).toEqual({ a: 0, b: 0, aErr: '', bErr: '' });

    const driver = join(dir, 'combined.c');
    writeFileSync(
      driver,
      `#include <inttypes.h>
#include <stdio.h>
#include "alpha.h"
#include "beta.h"

int main(void) {
  alpha_policy_Decision a1 = alpha_policy_decide(UINT64_C(3));
  alpha_policy_Decision a2 = alpha_policy_decide(UINT64_C(7));
  beta_Decision b1 = beta_decide(UINT64_C(0));
  beta_Decision b2 = beta_decide(UINT64_C(7));
  printf("a1=%d a2=%d:%" PRIu64 " b1=%d b2=%d:%" PRIu64 "\\n",
    a1.tag == alpha_policy_Decision_Deny ? 0 : 1,
    a2.tag == alpha_policy_Decision_Allow ? 1 : 0,
    a2.payload.Allow.weight,
    b1.tag == beta_Decision_Deny ? 0 : 1,
    b2.tag == beta_Decision_Allow ? 1 : 0,
    b2.payload.Allow.weight);
  return 0;
}
`,
    );

    const link = sh(
      'clang',
      [
        '-std=c11',
        '-O2',
        '-Wall',
        '-Wextra',
        '-Werror',
        driver,
        join(dir, 'alpha.bc'),
        join(dir, 'beta.bc'),
        '-o',
        join(dir, 'combined'),
      ],
      dir,
    );
    expect({ code: link.code, err: link.err }).toEqual({ code: 0, err: '' });
    const run = sh(join(dir, 'combined'), [], dir);
    expect({ code: run.code, out: run.out }).toEqual({ code: 0, out: 'a1=0 a2=1:17 b1=0 b2=1:21\n' });
  });
});

test('C11 backend refuses List<T>, recursive ADTs, empty --fns, and invalid flags cleanly', async () => {
  await withTempDir(async (dir) => {
    const listModel = join(dir, 'list_model.bend');
    writeFileSync(
      listModel,
      `import Base

def list_len(+xs: +List<Nat>) -> Nat:
  match xs:
    case []:
      0n
    case h <> t:
      1n+list_len(t)

def scalar_ok(x: Nat) -> Nat:
  Nat.add(x, 1n)
`,
    );
    const listBook = await checkBendFile(listModel);
    expect(() =>
      listBook.emit({
        target: { kind: 'c-module', modelName: 'list_model.bend', flags: [] },
        functions: ['list_len'],
      }),
    ).toThrow(/bend-emit refuses: C11 target does not support heap-allocated List<Nat>/);

    expect(() =>
      listBook.emit({
        target: { kind: 'c-module', modelName: 'list_model.bend', flags: [] },
        functions: [],
      }),
    ).toThrow(/bend-emit refuses: C11 target requires at least one exported function/);

    expect(() =>
      listBook.emit({
        target: { kind: 'c-module', modelName: 'list_model.bend', flags: [], prefix: '123bad' },
        functions: ['scalar_ok'],
      }),
    ).toThrow(/bend-emit refuses: invalid C symbol prefix/);

    expect(() =>
      listBook.emit({
        target: { kind: 'c-module', modelName: 'list_model.bend', flags: [], prefix: '__reserved' },
        functions: ['scalar_ok'],
      }),
    ).toThrow(/bend-emit refuses: invalid C symbol prefix/);

    // Self-recursive and mutually recursive ADTs must be refused cleanly.
    const recModel = join(dir, 'rec_model.bend');
    writeFileSync(
      recModel,
      `import Base

type Tree is Data:
  Leaf{v: Nat}
  Node{l: Tree, r: Tree}

def tree_sum(t: Tree) -> Nat:
  match t:
    case Leaf{v}:
      v
    case Node{l, r}:
      Nat.add(tree_sum(l), tree_sum(r))

type EvenT is Data:
  EZero{}
  ESucc{o: OddT}

type OddT is Data:
  OSucc{e: EvenT}

def even_depth(e: EvenT) -> Nat:
  match e:
    case EZero{}:
      0n
    case ESucc{o}:
      match o:
        case OSucc{e2}:
          Nat.add(2n, even_depth(e2))
`,
    );
    const recBook = await checkBendFile(recModel);
    expect(() =>
      recBook.emit({
        target: { kind: 'c-module', modelName: 'rec_model.bend', flags: [] },
        functions: ['tree_sum'],
      }),
    ).toThrow(/bend-emit refuses: C11 target does not support recursive ADT Tree/);

    expect(() =>
      recBook.emit({
        target: { kind: 'c-module', modelName: 'rec_model.bend', flags: [] },
        functions: ['even_depth'],
      }),
    ).toThrow(/bend-emit refuses: C11 target does not support recursive ADT/);

    // CLI flag validation errors.
    const outDir = join(dir, 'out');
    mkdirSync(outDir, { recursive: true });
    const badCombo = sh(
      'bun',
      [
        CLI,
        listModel,
        outDir,
        '--c-module',
        join(outDir, 'a.c'),
        '--rust-module',
        join(outDir, 'a.rs'),
        '--fns',
        'scalar_ok',
      ],
      dir,
    );
    expect(badCombo.code).not.toBe(0);
    expect(badCombo.err).toContain('cannot combine multiple module output targets');

    const badTarget = sh(
      'bun',
      [CLI, listModel, '--c-module', join(outDir, 'a.c'), '--target', 'x86_64-unknown-linux-gnu', '--fns', 'scalar_ok'],
      dir,
    );
    expect(badTarget.code).not.toBe(0);
    expect(badTarget.err).toContain('require --bc');

    // Cross-target and --thin-lto bitcode compilation via CLI.
    const thinBc = join(outDir, 'thin.bc');
    const x86Bc = join(outDir, 'x86.bc');
    const rThin = sh('bun', [CLI, listModel, '--bc', thinBc, '--thin-lto', '--fns', 'scalar_ok'], dir);
    expect({ code: rThin.code, err: rThin.err }).toEqual({ code: 0, err: '' });
    expect(existsSync(thinBc)).toBe(true);

    const rX86 = sh(
      'bun',
      [CLI, listModel, '--bc', x86Bc, '--target', 'x86_64-unknown-linux-gnu', '--fns', 'scalar_ok'],
      dir,
    );
    expect({ code: rX86.code, err: rX86.err }).toEqual({ code: 0, err: '' });
    expect(existsSync(x86Bc)).toBe(true);
    const fileRes = sh('file', [x86Bc], dir);
    expect(fileRes.out).toContain('LLVM');
  });
});

test('C11 handles direct recursion, shared-call let bindings, deterministic emission, LLVM IR hygiene, and Rust+TS parity', async () => {
  await withTempDir(async (dir) => {
    const modelPath = join(dir, 'rec_share.bend');
    writeFileSync(
      modelPath,
      `import Base

def tri_rec(+n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+p:
      Nat.add(1n+p, tri_rec(p))

def mix_step(+n: Nat) -> Nat:
  Nat.add(Nat.mul(n, 3n), 1n)

def double_shared(+n: Nat) -> Nat:
  Nat.add(mix_step(n), mix_step(n))
`,
    );

    const book = await checkBendFile(modelPath);
    const opts = {
      target: {
        kind: 'c-module',
        modelName: 'rec_share.bend',
        flags: ['--fns', 'tri_rec,double_shared'],
        prefix: 'rs',
      },
      functions: ['tri_rec', 'double_shared'],
    } as const;
    const c1 = book.emit(opts);
    const c2 = book.emit(opts);
    expect(c2).toEqual(c1);
    if (c1.kind !== 'c-module') throw new Error('expected c-module');

    // `shareCalls` should emit a local let binding `c0__` so `mix_step` is called once.
    expect(c1.source).toContain('uint64_t c0__ = bend_fn_mix_step(');
    // `mix_step` is an internal helper with static linkage and absent from the header.
    expect(c1.source).toContain('static uint64_t bend_fn_mix_step(uint64_t');
    expect(c1.header).not.toContain('mix_step');

    const cPath = join(dir, 'rs.c');
    const hPath = join(dir, 'rs.h');
    const bcPath = join(dir, 'rs.bc');
    writeFileSync(cPath, c1.source);
    writeFileSync(hPath, c1.header);
    compileCToBitcode({ source: c1.source, outPath: bcPath });

    // Inspect LLVM IR text directly from the .bc file via clang.
    const irRes = sh(
      'clang',
      ['-Wno-unused-command-line-argument', '-x', 'ir', '-S', '-emit-llvm', bcPath, '-o', '-'],
      dir,
    );
    expect({ code: irRes.code, err: irRes.err }).toEqual({ code: 0, err: '' });
    expect(irRes.out).toContain('@rs_tri_rec(');
    expect(irRes.out).toContain('@rs_double_shared(');
    for (const bad of FORBIDDEN_SYMBOLS) {
      expect(irRes.out).not.toContain(`@${bad}(`);
    }

    // Compare C11 .bc against both Rust and TypeScript modules.
    const rsEm = book.emit({
      target: { kind: 'rust-module', modelName: 'rec_share.bend', flags: [] },
      functions: ['tri_rec', 'double_shared'],
    });
    const tsEm = book.emit({
      target: { kind: 'ts-module', modelName: 'rec_share.bend', flags: [] },
      functions: ['tri_rec', 'double_shared'],
    });
    if (rsEm.kind !== 'module' || tsEm.kind !== 'module') throw new Error('expected module');
    writeFileSync(join(dir, 'rs_mod.rs'), rsEm.source);
    writeFileSync(join(dir, 'ts_mod.ts'), tsEm.source);

    writeFileSync(
      join(dir, 'driver.rs'),
      `mod rs_mod;
fn main() {
  for n in [0u64, 1, 2, 7, 14, 25] {
    println!("{} {} {}", n, rs_mod::tri_rec(n), rs_mod::double_shared(n));
  }
}
`,
    );
    writeFileSync(
      join(dir, 'driver.ts'),
      `import { tri_rec, double_shared } from './ts_mod.ts';
for (const n of [0, 1, 2, 7, 14, 25]) {
  console.log(\`\${n} \${tri_rec(n)} \${double_shared(n)}\`);
}
`,
    );
    writeFileSync(
      join(dir, 'driver.c'),
      `#include <inttypes.h>
#include <stdio.h>
#include "rs.h"
int main(void) {
  const uint64_t ns[] = { 0, 1, 2, 7, 14, 25 };
  for (size_t i = 0; i < 6; i++) {
    uint64_t n = ns[i];
    printf("%" PRIu64 " %" PRIu64 " %" PRIu64 "\\n", n, rs_tri_rec(n), rs_double_shared(n));
  }
  return 0;
}
`,
    );

    const buildRs = sh(
      'rustc',
      ['--error-format=json', '--edition', '2021', join(dir, 'driver.rs'), '-o', join(dir, 'run_rs')],
      dir,
    );
    expect(buildRs.code).toBe(0);
    const buildC = sh(
      'clang',
      [
        '-std=c11',
        '-O2',
        '-Wall',
        '-Wextra',
        '-Wpedantic',
        '-Werror',
        join(dir, 'driver.c'),
        bcPath,
        '-o',
        join(dir, 'run_c'),
      ],
      dir,
    );
    expect({ code: buildC.code, err: buildC.err }).toEqual({ code: 0, err: '' });

    const outRs = sh(join(dir, 'run_rs'), [], dir);
    const outTs = sh('bun', [join(dir, 'driver.ts')], dir);
    const outC = sh(join(dir, 'run_c'), [], dir);
    expect({ rs: outRs.code, ts: outTs.code, c: outC.code }).toEqual({ rs: 0, ts: 0, c: 0 });
    expect(outC.out).toBe(outRs.out);
    expect(outC.out).toBe(outTs.out);
  });
});
