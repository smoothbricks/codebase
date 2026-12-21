// Pure, reentrant, freestanding C11 and linkable LLVM bitcode backend for bend-emit.
//
// Emits value-level C11 (<stdbool.h>, <stddef.h>, <stdint.h> only) with:
// - zero global mutable state, zero allocator calls, zero locks, zero libc abort/exit/main
// - static linkage for all internal helpers and nat_* primitives
// - prefixed public types, enum tags and exported functions so multiple books link cleanly
// - iterative `for (;;)` loops for self-tail-recursive definitions
// - explicit refusals for heap-allocated List<T> and recursive ADTs

import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';

export type CAdtTy = { k: 'adt'; name: string; args: CTy[] };
export type CTy = { k: 'nat' } | { k: 'u32' } | { k: 'bool' } | { k: 'list'; el: CTy } | CAdtTy;
export type CRel = '==' | '!=' | '<=' | '<' | '>=' | '>';
export type CNatBinOp =
  | 'add'
  | 'sub'
  | 'mul'
  | 'div'
  | 'mod'
  | 'min'
  | 'max'
  | 'bit_and'
  | 'bit_or'
  | 'bit_xor'
  | 'shl'
  | 'shr'
  | 'pow'
  | 'geom';
export type CNatUnOp =
  'double' | 'tri' | 'sum_sq' | 'tetra' | 'prefix_xor' | 'popcount' | 'ctz_z0' | 'ctz_z64' | 'bit_len' | 'log2';
export type CU32BinOp = 'add' | 'sub' | 'mul' | 'div' | 'mod' | 'bit_and' | 'bit_or' | 'bit_xor' | 'min' | 'max';
export type CU32UnOp = 'inc' | 'not' | 'shl1' | 'shr1';
export type CU32ShiftOp = 'shl' | 'shr';
export type CU32ToNatOp = 'to_nat' | 'popcount' | 'ctz' | 'log2';
export type CU32Op = CU32BinOp | CU32UnOp | CU32ShiftOp | CU32ToNatOp | 'from_nat';

export type CExpr =
  | { k: 'var'; n: string; ty: CTy }
  | { k: 'nat'; v: number }
  | { k: 'u32'; v: number }
  | { k: 'bool'; v: boolean }
  | { k: 'natbin'; op: CNatBinOp; a: CExpr; b: CExpr }
  | { k: 'natun'; op: CNatUnOp; a: CExpr }
  | { k: 'u32bin'; op: CU32BinOp; a: CExpr; b: CExpr }
  | { k: 'u32un'; op: CU32UnOp; a: CExpr }
  | { k: 'u32shift'; op: CU32ShiftOp; a: CExpr; b: CExpr }
  | { k: 'u32tonat'; op: CU32ToNatOp; a: CExpr }
  | { k: 'u32fromnat'; a: CExpr }
  | { k: 'booltonat'; a: CExpr }
  | { k: 'cmp'; op: CRel; ty: 'nat' | 'u32'; a: CExpr; b: CExpr }
  | { k: 'append'; el: CTy; a: CExpr; b: CExpr }
  | { k: 'nil'; el: CTy }
  | { k: 'cons'; el: CTy; h: CExpr; t: CExpr }
  | { k: 'ctor'; ty: CAdtTy; ctor: string; args: CExpr[] }
  | { k: 'call'; f: string; args: CExpr[] };

export type CArm = { ctor: string; binds: { n: string; ty: CTy }[]; body: CStmt };
export type CStmt =
  | { k: 'ret'; e: CExpr }
  | { k: 'let'; n: string; ty: CTy; e: CExpr; body: CStmt }
  | { k: 'unreachable' }
  | { k: 'match'; scrut: string; ty: CTy; arms: CArm[]; dflt: CStmt | null };

export type CParam = { name: string; rawName: string; ty: CTy };

export type CFn = {
  name: string;
  params: CParam[];
  ret: CTy;
  body: CStmt;
  recursive: boolean;
  tailRecursive: boolean;
  additiveAcc?: CParam & { init?: number };
};

export type CCtorField = { name: string; ty: CTy };
export type CCtorInfo = { adt: CAdtTy; name: string; fields: CCtorField[] };

export interface CProgramInput {
  readonly prefix: string;
  readonly modelName: string;
  readonly emittedBy: string;
  readonly arena?: boolean;
  readonly closureDigest?: string;
  readonly provenLaws?: readonly string[];
  readonly fns: readonly CFn[];
  readonly exportedNames: ReadonlySet<string>;
  readonly adts: readonly CAdtTy[];
  readonly adtCtors: (adt: CAdtTy) => readonly CCtorInfo[];
  readonly recursiveAdts: ReadonlySet<string>;
  readonly lists: readonly CTy[];
  readonly natOps: ReadonlySet<CNatBinOp | CNatUnOp>;
  readonly u32Ops: ReadonlySet<CU32Op>;
  readonly id: (k: string) => string;
  readonly tyName: (t: CTy) => string;
  readonly showRawTy: (t: CTy) => string;
  readonly refuse: (what: string) => never;
}

export interface CEmission {
  readonly source: string;
  readonly header: string;
  readonly prefix: string;
  readonly exportedFunctions: readonly string[];
}

export interface CompileBitcodeOptions {
  readonly source: string;
  readonly outPath: string;
  readonly clang?: string;
  readonly target?: string;
  readonly optLevel?: '0' | '1' | '2' | '3' | 's' | 'z';
  readonly thinLto?: boolean;
  readonly timeoutMs?: number;
}

const C_RESERVED = new Set([
  // ISO C11 keywords and standard macros
  'auto',
  'break',
  'case',
  'char',
  'const',
  'continue',
  'default',
  'do',
  'double',
  'else',
  'enum',
  'extern',
  'float',
  'for',
  'goto',
  'if',
  'inline',
  'int',
  'long',
  'register',
  'restrict',
  'return',
  'short',
  'signed',
  'sizeof',
  'static',
  'struct',
  'switch',
  'typedef',
  'union',
  'unsigned',
  'void',
  'volatile',
  'while',
  '_Alignas',
  '_Alignof',
  '_Atomic',
  '_Bool',
  '_Complex',
  '_Generic',
  '_Imaginary',
  '_Noreturn',
  '_Static_assert',
  '_Thread_local',
  'bool',
  'true',
  'false',
  'NULL',
  // C++ keywords (header carries `extern "C"` guard)
  'alignas',
  'alignof',
  'and',
  'and_eq',
  'asm',
  'bitand',
  'bitor',
  'catch',
  'class',
  'compl',
  'concept',
  'consteval',
  'constexpr',
  'constinit',
  'const_cast',
  'co_await',
  'co_return',
  'co_yield',
  'decltype',
  'delete',
  'dynamic_cast',
  'explicit',
  'export',
  'friend',
  'mutable',
  'namespace',
  'new',
  'noexcept',
  'not',
  'not_eq',
  'nullptr',
  'operator',
  'or',
  'or_eq',
  'private',
  'protected',
  'public',
  'reinterpret_cast',
  'requires',
  'static_assert',
  'static_cast',
  'template',
  'this',
  'thread_local',
  'throw',
  'try',
  'typeid',
  'typename',
  'using',
  'virtual',
  'wchar_t',
  'xor',
  'xor_eq',
]);

function isCReservedIdentifier(s: string): boolean {
  return s === '' || /^[0-9]/.test(s) || s.startsWith('__') || /^_[A-Z]/.test(s) || C_RESERVED.has(s);
}

/** Resolve and validate the C symbol prefix from an explicit flag or the model name. */
export function resolveCPrefix(
  explicit: string | undefined,
  modelName: string,
  refuse: (what: string) => never,
): string {
  if (explicit !== undefined && explicit !== '') {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(explicit)) {
      refuse(`invalid C symbol prefix ${JSON.stringify(explicit)} (must match [A-Za-z_][A-Za-z0-9_]*)`);
    }
    if (explicit.startsWith('__') || /^_[A-Z]/.test(explicit)) {
      refuse(`invalid C symbol prefix ${JSON.stringify(explicit)} (leading __ or _[A-Z] is reserved in C11)`);
    }
    if (C_RESERVED.has(explicit)) {
      refuse(`invalid C symbol prefix ${JSON.stringify(explicit)} (reserved C/C++ keyword)`);
    }
    return explicit;
  }
  const stem = modelName.replace(/\.bend$/i, '');
  let derived = stem
    .replace(/[^A-Za-z0-9_]/g, '_')
    .replace(/^_+/, '')
    .replace(/_+$/, '');
  if (derived === '' || isCReservedIdentifier(derived)) {
    derived = derived === '' ? 'bend' : `bend_${derived}`;
  }
  return derived;
}

function cSafeIdent(raw: string, fallback: string): string {
  const cleaned = raw.replace(/[^A-Za-z0-9_]/g, '_');
  if (cleaned === '' || cleaned === '_') return fallback;
  if (isCReservedIdentifier(cleaned)) return `v_${cleaned}`;
  return cleaned;
}

function cVar(raw: string): string {
  return cSafeIdent(raw, 'v_0');
}

function cFieldNames(fields: readonly CCtorField[]): string[] {
  const used = new Set<string>();
  return fields.map((f, i) => {
    let candidate = cSafeIdent(f.name, `f${i}`);
    if (used.has(candidate)) {
      candidate = `${candidate}_${i}`;
      let suffix = i;
      while (used.has(candidate)) {
        suffix += 1;
        candidate = `f${suffix}`;
      }
    }
    used.add(candidate);
    return candidate;
  });
}

type AdtLayoutKind = 'empty' | 'enum' | 'product' | 'tagged';

interface AdtLayout {
  readonly adt: CAdtTy;
  readonly key: string;
  readonly cType: string;
  readonly tagType: string | null;
  readonly kind: AdtLayoutKind;
  readonly ctors: readonly {
    readonly name: string;
    readonly constName: string;
    readonly memberName: string;
    readonly fields: readonly { readonly cName: string; readonly ty: CTy }[];
  }[];
}

function topoSortAdts(
  adts: readonly CAdtTy[],
  adtCtors: (adt: CAdtTy) => readonly CCtorInfo[],
  tyName: (t: CTy) => string,
  recursiveAdts: ReadonlySet<string>,
  refuse: (what: string) => never,
): CAdtTy[] {
  const byKey = new Map<string, CAdtTy>();
  for (const a of adts) byKey.set(tyName(a), a);

  const state = new Map<string, 'visiting' | 'done'>();
  const out: CAdtTy[] = [];

  const visit = (a: CAdtTy): void => {
    const k = tyName(a);
    const st = state.get(k);
    if (st === 'done') return;
    if (st === 'visiting') {
      refuse(`C11 target does not support recursive ADT ${k} (requires heap allocation)`);
    }
    state.set(k, 'visiting');
    for (const c of adtCtors(a)) {
      for (const f of c.fields) {
        if (f.ty.k === 'adt') {
          const depKey = tyName(f.ty);
          // Recursive ADTs are stored by pointer in arena mode, so they do not create a value-size dependency cycle.
          if (recursiveAdts.has(depKey)) continue;
          const dep = byKey.get(depKey);
          if (dep !== undefined) visit(dep);
        }
      }
    }
    state.set(k, 'done');
    out.push(a);
  };

  for (const a of adts) visit(a);
  return out;
}

function exprChildren(e: CExpr): CExpr[] {
  switch (e.k) {
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
    case 'append':
      return [e.a, e.b];
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return [e.a];
    case 'cons':
      return [e.h, e.t];
    case 'ctor':
    case 'call':
      return e.args;
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return [];
  }
}

function collectUsedVars(
  s: CStmt,
  used: Set<string>,
  tco: { readonly name: string; readonly params: readonly CParam[] } | null = null,
): void {
  const walkExpr = (e: CExpr): void => {
    if (e.k === 'var') used.add(e.n);
    else for (const child of exprChildren(e)) walkExpr(child);
  };
  switch (s.k) {
    case 'ret':
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        s.e.args.forEach((a, i) => {
          const p = tco.params[i];
          if (p === undefined || !(a.k === 'var' && a.n === p.name)) walkExpr(a);
        });
      } else {
        walkExpr(s.e);
      }
      break;
    case 'unreachable':
      break;
    case 'let':
      walkExpr(s.e);
      collectUsedVars(s.body, used, tco);
      break;
    case 'match':
      used.add(s.scrut);
      for (const a of s.arms) collectUsedVars(a.body, used, tco);
      if (s.dflt !== null) collectUsedVars(s.dflt, used, tco);
      break;
  }
}

function cNatHelpers(ops: ReadonlySet<CNatBinOp | CNatUnOp>): string {
  const parts: string[] = [];
  if (ops.has('add')) {
    parts.push('static inline uint64_t bend_nat_add(uint64_t a, uint64_t b) {\n  return a + b;\n}');
  }
  if (ops.has('double')) {
    parts.push('static inline uint64_t bend_nat_double(uint64_t a) {\n  return a + a;\n}');
  }
  if (ops.has('tri')) {
    parts.push(
      'static inline uint64_t bend_nat_tri(uint64_t a) {\n  return a <= UINT64_C(1) ? UINT64_C(0) : ((a & UINT64_C(1)) == UINT64_C(0) ? (a >> 1) * (a - UINT64_C(1)) : a * ((a - UINT64_C(1)) >> 1));\n}',
    );
  }
  if (ops.has('sum_sq')) {
    parts.push(
      'static inline uint64_t bend_nat_sum_sq(uint64_t a) {\n  if (a <= UINT64_C(1)) return UINT64_C(0);\n  uint64_t p = (a & UINT64_C(1)) == UINT64_C(0) ? (a >> 1) * (a - UINT64_C(1)) : a * ((a - UINT64_C(1)) >> 1);\n  uint64_t q = (a << 1) - UINT64_C(1);\n  return (p % UINT64_C(3)) == UINT64_C(0) ? (p / UINT64_C(3)) * q : p * (q / UINT64_C(3));\n}',
    );
  }
  if (ops.has('tetra')) {
    parts.push(
      'static inline uint64_t bend_nat_tetra(uint64_t a) {\n  if (a <= UINT64_C(1)) return UINT64_C(0);\n  uint64_t p = (a & UINT64_C(1)) == UINT64_C(0) ? (a >> 1) * (a - UINT64_C(1)) : a * ((a - UINT64_C(1)) >> 1);\n  uint64_t q = a + UINT64_C(1);\n  return (p % UINT64_C(3)) == UINT64_C(0) ? (p / UINT64_C(3)) * q : p * (q / UINT64_C(3));\n}',
    );
  }
  if (ops.has('prefix_xor')) {
    parts.push(
      'static inline uint64_t bend_nat_prefix_xor(uint64_t a) {\n  switch (a & UINT64_C(3)) {\n    case UINT64_C(0): return UINT64_C(0);\n    case UINT64_C(1): return a - UINT64_C(1);\n    case UINT64_C(2): return UINT64_C(1);\n    default: return a;\n  }\n}',
    );
  }
  if (ops.has('sub')) {
    parts.push(
      'static inline uint64_t bend_nat_sub(uint64_t a, uint64_t b) {\n  return a > b ? a - b : UINT64_C(0);\n}',
    );
  }
  if (ops.has('mul')) {
    parts.push('static inline uint64_t bend_nat_mul(uint64_t a, uint64_t b) {\n  return a * b;\n}');
  }
  if (ops.has('div')) {
    parts.push(
      'static inline uint64_t bend_nat_div(uint64_t a, uint64_t b) {\n  return b == UINT64_C(0) ? UINT64_C(0) : (a / b);\n}',
    );
  }
  if (ops.has('mod')) {
    parts.push(
      'static inline uint64_t bend_nat_mod(uint64_t a, uint64_t b) {\n  return b == UINT64_C(0) ? a : (a % b);\n}',
    );
  }
  if (ops.has('min')) {
    parts.push('static inline uint64_t bend_nat_min(uint64_t a, uint64_t b) {\n  return a < b ? a : b;\n}');
  }
  if (ops.has('max')) {
    parts.push('static inline uint64_t bend_nat_max(uint64_t a, uint64_t b) {\n  return a < b ? b : a;\n}');
  }
  if (ops.has('bit_and')) {
    parts.push('static inline uint64_t bend_nat_bit_and(uint64_t a, uint64_t b) {\n  return a & b;\n}');
  }
  if (ops.has('bit_or')) {
    parts.push('static inline uint64_t bend_nat_bit_or(uint64_t a, uint64_t b) {\n  return a | b;\n}');
  }
  if (ops.has('bit_xor')) {
    parts.push('static inline uint64_t bend_nat_bit_xor(uint64_t a, uint64_t b) {\n  return a ^ b;\n}');
  }
  if (ops.has('shl')) {
    parts.push(
      'static inline uint64_t bend_nat_shl(uint64_t a, uint64_t b) {\n  if (a == UINT64_C(0) || b >= UINT64_C(64)) {\n    return UINT64_C(0);\n  }\n  return a << b;\n}',
    );
  }
  if (ops.has('shr')) {
    parts.push(
      'static inline uint64_t bend_nat_shr(uint64_t a, uint64_t b) {\n  return b >= UINT64_C(48) ? UINT64_C(0) : (a >> b);\n}',
    );
  }
  if (ops.has('pow')) {
    parts.push(
      'static inline uint64_t bend_nat_pow(uint64_t a, uint64_t b) {\n  if (b == UINT64_C(0) || a == UINT64_C(1)) return UINT64_C(1);\n  if (a == UINT64_C(0)) return UINT64_C(0);\n  uint64_t res = UINT64_C(1), base = a, exp = b;\n  while (exp > UINT64_C(0)) {\n    if ((exp & UINT64_C(1)) != UINT64_C(0)) res *= base;\n    exp >>= 1;\n    if (exp > UINT64_C(0)) base *= base;\n  }\n  return res;\n}',
    );
  }
  if (ops.has('geom')) {
    parts.push(
      'static inline uint64_t bend_nat_geom(uint64_t a, uint64_t b) {\n  if (b == UINT64_C(0)) return UINT64_C(0);\n  if (a == UINT64_C(0)) return UINT64_C(1);\n  if (a == UINT64_C(1)) return b;\n  uint64_t acc = UINT64_C(0), bsum = UINT64_C(1), bpow = a, exp = b;\n  for (;;) {\n    if ((exp & UINT64_C(1)) != UINT64_C(0)) acc = acc * bpow + bsum;\n    exp >>= 1;\n    if (exp == UINT64_C(0)) return acc;\n    bsum *= (UINT64_C(1) + bpow);\n    bpow *= bpow;\n  }\n}',
    );
  }
  if (ops.has('popcount')) {
    parts.push(`static inline uint64_t bend_nat_popcount(uint64_t a) {
#if defined(__has_builtin)
#if __has_builtin(__builtin_popcountll)
  return (uint64_t)__builtin_popcountll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x != UINT64_C(0)) {
    x &= x - UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x != UINT64_C(0)) {
    x &= x - UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('ctz_z0')) {
    parts.push(`static inline uint64_t bend_nat_ctz_z0(uint64_t a) {
  if (a == UINT64_C(0)) {
    return UINT64_C(0);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_ctzll)
  return (uint64_t)__builtin_ctzll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT64_C(1)) == UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT64_C(1)) == UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('ctz_z64')) {
    parts.push(`static inline uint64_t bend_nat_ctz_z64(uint64_t a) {
  if (a == UINT64_C(0)) {
    return UINT64_C(64);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_ctzll)
  return (uint64_t)__builtin_ctzll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT64_C(1)) == UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT64_C(1)) == UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('bit_len')) {
    parts.push(`static inline uint64_t bend_nat_bit_len(uint64_t a) {
  if (a == UINT64_C(0)) {
    return UINT64_C(0);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_clzll)
  return UINT64_C(64) - (uint64_t)__builtin_clzll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('log2')) {
    parts.push(`static inline uint64_t bend_nat_log2(uint64_t a) {
  if (a <= UINT64_C(1)) {
    return UINT64_C(0);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_clzll)
  return UINT64_C(63) - (uint64_t)__builtin_clzll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT64_C(1)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT64_C(1)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  return parts.length > 0 ? `${parts.join('\n\n')}\n\n` : '';
}

function cU32Helpers(ops: ReadonlySet<CU32Op>): string {
  const parts: string[] = [];
  if (ops.has('add')) {
    parts.push('static inline uint32_t bend_u32_add(uint32_t a, uint32_t b) {\n  return (uint32_t)(a + b);\n}');
  }
  if (ops.has('sub')) {
    parts.push('static inline uint32_t bend_u32_sub(uint32_t a, uint32_t b) {\n  return (uint32_t)(a - b);\n}');
  }
  if (ops.has('mul')) {
    parts.push('static inline uint32_t bend_u32_mul(uint32_t a, uint32_t b) {\n  return (uint32_t)(a * b);\n}');
  }
  if (ops.has('div')) {
    parts.push(
      'static inline uint32_t bend_u32_div(uint32_t a, uint32_t b) {\n  return b == UINT32_C(0) ? UINT32_C(0) : (uint32_t)(a / b);\n}',
    );
  }
  if (ops.has('mod')) {
    parts.push(
      'static inline uint32_t bend_u32_mod(uint32_t a, uint32_t b) {\n  return b == UINT32_C(0) ? a : (uint32_t)(a % b);\n}',
    );
  }
  if (ops.has('bit_and')) {
    parts.push('static inline uint32_t bend_u32_bit_and(uint32_t a, uint32_t b) {\n  return (uint32_t)(a & b);\n}');
  }
  if (ops.has('bit_or')) {
    parts.push('static inline uint32_t bend_u32_bit_or(uint32_t a, uint32_t b) {\n  return (uint32_t)(a | b);\n}');
  }
  if (ops.has('bit_xor')) {
    parts.push('static inline uint32_t bend_u32_bit_xor(uint32_t a, uint32_t b) {\n  return (uint32_t)(a ^ b);\n}');
  }
  if (ops.has('min')) {
    parts.push('static inline uint32_t bend_u32_min(uint32_t a, uint32_t b) {\n  return a < b ? a : b;\n}');
  }
  if (ops.has('max')) {
    parts.push('static inline uint32_t bend_u32_max(uint32_t a, uint32_t b) {\n  return a < b ? b : a;\n}');
  }
  if (ops.has('inc')) {
    parts.push('static inline uint32_t bend_u32_inc(uint32_t a) {\n  return (uint32_t)(a + UINT32_C(1));\n}');
  }
  if (ops.has('not')) {
    parts.push('static inline uint32_t bend_u32_not(uint32_t a) {\n  return (uint32_t)(~a);\n}');
  }
  if (ops.has('shl1')) {
    parts.push('static inline uint32_t bend_u32_shl1(uint32_t a) {\n  return (uint32_t)(a << 1u);\n}');
  }
  if (ops.has('shr1')) {
    parts.push('static inline uint32_t bend_u32_shr1(uint32_t a) {\n  return (uint32_t)(a >> 1u);\n}');
  }
  if (ops.has('shl')) {
    parts.push(
      'static inline uint32_t bend_u32_shl(uint32_t a, uint64_t n) {\n  return n >= UINT64_C(32) ? UINT32_C(0) : (uint32_t)(a << (unsigned)n);\n}',
    );
  }
  if (ops.has('shr')) {
    parts.push(
      'static inline uint32_t bend_u32_shr(uint32_t a, uint64_t n) {\n  return n >= UINT64_C(32) ? UINT32_C(0) : (uint32_t)(a >> (unsigned)n);\n}',
    );
  }
  if (ops.has('to_nat')) {
    parts.push('static inline uint64_t bend_u32_to_nat(uint32_t a) {\n  return (uint64_t)a;\n}');
  }
  if (ops.has('from_nat')) {
    parts.push('static inline uint32_t bend_u32_from_nat(uint64_t n) {\n  return (uint32_t)n;\n}');
  }
  if (ops.has('popcount')) {
    parts.push(`static inline uint64_t bend_u32_popcount(uint32_t a) {
#if defined(__has_builtin)
#if __has_builtin(__builtin_popcount)
  return (uint64_t)__builtin_popcount((unsigned int)a);
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while (x != UINT32_C(0)) {
    x &= (uint32_t)(x - UINT32_C(1));
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while (x != UINT32_C(0)) {
    x &= (uint32_t)(x - UINT32_C(1));
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('ctz')) {
    parts.push(`static inline uint64_t bend_u32_ctz(uint32_t a) {
  if (a == UINT32_C(0)) {
    return UINT64_C(32);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_ctz)
  return (uint64_t)__builtin_ctz((unsigned int)a);
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT32_C(1)) == UINT32_C(0)) {
    x >>= 1u;
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT32_C(1)) == UINT32_C(0)) {
    x >>= 1u;
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('log2')) {
    parts.push(`static inline uint64_t bend_u32_log2(uint32_t a) {
  if (a == UINT32_C(0)) {
    return UINT64_C(0);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_clz)
  return (uint64_t)(31 - __builtin_clz((unsigned int)a));
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT32_C(1)) {
    x >>= 1u;
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT32_C(1)) {
    x >>= 1u;
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  return parts.length > 0 ? `${parts.join('\n\n')}\n\n` : '';
}

function sanitizeCComment(text: string): string {
  return text.replace(/\*\//g, '* /').trimEnd();
}

/** Emit a pure, reentrant, lock-free C11 translation unit and matching header. */
export function emitC11(input: CProgramInput): CEmission {
  const {
    prefix,
    modelName,
    emittedBy,
    arena = false,
    closureDigest,
    provenLaws,
    fns,
    exportedNames,
    adts,
    adtCtors,
    recursiveAdts,
    lists,
    natOps,
    u32Ops,
    id,
    tyName,
    showRawTy,
    refuse,
  } = input;

  if (exportedNames.size === 0 || fns.length === 0) {
    refuse('C11 target requires at least one exported function (--fns)');
  }
  const hasHeapTypes = lists.length > 0 || recursiveAdts.size > 0;
  if (!arena) {
    if (lists.length > 0) {
      const first = lists[0];
      refuse(
        `C11 target does not support heap-allocated ${first !== undefined ? showRawTy(first) : 'List'} (pure value-level C11 has no allocator; pass --c-arena for freestanding bump-arena allocation)`,
      );
    }
    if (recursiveAdts.size > 0) {
      const names = [...recursiveAdts].sort().join(', ');
      refuse(
        `C11 target does not support recursive ADT ${names} (pure value-level C11 has no allocator; pass --c-arena for freestanding bump-arena allocation)`,
      );
    }
  }
  const useArena = arena && hasHeapTypes;
  const arenaType = `${prefix}_Arena`;

  const sortedAdts = topoSortAdts(adts, adtCtors, tyName, useArena ? recursiveAdts : new Set<string>(), refuse);

  // Track C ordinary-namespace identifiers to prevent silent collisions.
  const globalIds = new Map<string, string>();
  const claimGlobal = (cName: string, desc: string): void => {
    const prev = globalIds.get(cName);
    if (prev !== undefined && prev !== desc) {
      refuse(`emitted C11 identifier collision: ${prev} and ${desc} both map to ${cName}`);
    }
    globalIds.set(cName, desc);
  };

  for (const op of natOps) {
    claimGlobal(`bend_nat_${op}`, `internal Nat helper ${op}`);
  }
  for (const op of u32Ops) {
    claimGlobal(`bend_u32_${op}`, `internal U32 helper ${op}`);
  }

  const layoutMap = new Map<string, AdtLayout>();
  const layouts: AdtLayout[] = [];
  for (const adt of sortedAdts) {
    const key = tyName(adt);
    const cType = `${prefix}_${key}`;
    claimGlobal(cType, `type ${showRawTy(adt)}`);
    const rawCtors = adtCtors(adt);
    const hasFields = rawCtors.some((c) => c.fields.length > 0);
    const kind: AdtLayoutKind =
      rawCtors.length === 0 ? 'empty' : !hasFields ? 'enum' : rawCtors.length === 1 ? 'product' : 'tagged';
    const tagType = kind === 'tagged' ? `${cType}_Tag` : null;
    if (tagType !== null) {
      claimGlobal(tagType, `tag enum of ${showRawTy(adt)}`);
    }
    const usedMembers = new Set<string>();
    const ctors = rawCtors.map((c, idx) => {
      const constName = `${cType}_${id(c.name)}`;
      if (kind === 'enum' || kind === 'tagged') {
        claimGlobal(constName, `constructor ${c.name} of ${showRawTy(adt)}`);
      }
      let memberName = cSafeIdent(id(c.name), `ctor_${idx}`);
      if (usedMembers.has(memberName)) {
        memberName = `${memberName}_${idx}`;
      }
      usedMembers.add(memberName);
      const fNames = cFieldNames(c.fields);
      const fields = c.fields.map((f, fi) => ({ cName: fNames[fi] ?? `f${fi}`, ty: f.ty }));
      return { name: c.name, constName, memberName, fields };
    });
    const layout: AdtLayout = { adt, key, cType, tagType, kind, ctors };
    layoutMap.set(key, layout);
    layouts.push(layout);
  }

  const listStructName = (t: CTy): string => `${prefix}_${tyName(t)}`;
  const isRecAdt = (t: CTy): boolean => t.k === 'adt' && useArena && recursiveAdts.has(tyName(t));
  const listTypes: { readonly ty: Extract<CTy, { k: 'list' }>; readonly key: string; readonly structName: string }[] =
    [];
  if (useArena) {
    claimGlobal(arenaType, 'freestanding bump arena type');
    claimGlobal(`${prefix}_arena_init`, 'freestanding bump arena init');
    claimGlobal(`${prefix}_arena_alloc`, 'freestanding bump arena allocator');
    for (const l of lists) {
      if (l.k !== 'list') continue;
      const key = tyName(l);
      const structName = listStructName(l);
      claimGlobal(structName, `list node ${showRawTy(l)}`);
      claimGlobal(`${prefix}_cons_${key}`, `list cons helper ${showRawTy(l)}`);
      claimGlobal(`${prefix}_append_${key}`, `list append helper ${showRawTy(l)}`);
      listTypes.push({ ty: l, key, structName });
    }
    for (const layout of layouts) {
      if (!recursiveAdts.has(layout.key)) continue;
      for (const c of layout.ctors) {
        claimGlobal(`${layout.cType}_mk_${id(c.name)}`, `recursive ADT constructor ${layout.key}.${c.name}`);
      }
    }
  }

  const cTy = (t: CTy): string => {
    switch (t.k) {
      case 'nat':
        return 'uint64_t';
      case 'u32':
        return 'uint32_t';
      case 'bool':
        return 'bool';
      case 'list':
        if (!useArena) return refuse(`C11 target does not support heap-allocated ${showRawTy(t)}`);
        return `${listStructName(t)} *`;
      case 'adt': {
        const layout = layoutMap.get(tyName(t));
        if (layout === undefined) return refuse(`C11 target missing ADT layout for ${showRawTy(t)}`);
        return recursiveAdts.has(layout.key) && useArena ? `${layout.cType} *` : layout.cType;
      }
    }
  };

  const cCountVarExpr = (e: CExpr, target: string): number => {
    if (e.k === 'var') return e.n === target ? 1 : 0;
    switch (e.k) {
      case 'nat':
      case 'u32':
      case 'bool':
      case 'nil':
        return 0;
      case 'natun':
      case 'u32un':
      case 'u32tonat':
      case 'u32fromnat':
      case 'booltonat':
        return cCountVarExpr(e.a, target);
      case 'natbin':
      case 'u32bin':
      case 'u32shift':
      case 'cmp':
      case 'append':
        return cCountVarExpr(e.a, target) + cCountVarExpr(e.b, target);
      case 'cons':
        return cCountVarExpr(e.h, target) + cCountVarExpr(e.t, target);
      case 'ctor':
      case 'call':
        return e.args.reduce((s, a) => s + cCountVarExpr(a, target), 0);
    }
  };
  const cSubstExpr = (e: CExpr, subst: ReadonlyMap<string, CExpr>): CExpr => {
    if (e.k === 'var') return subst.get(e.n) ?? e;
    switch (e.k) {
      case 'nat':
      case 'u32':
      case 'bool':
      case 'nil':
        return e;
      case 'natun':
      case 'u32un':
      case 'u32tonat':
      case 'u32fromnat':
      case 'booltonat':
        return { ...e, a: cSubstExpr(e.a, subst) };
      case 'natbin':
      case 'u32bin':
      case 'u32shift':
      case 'cmp':
      case 'append':
        return { ...e, a: cSubstExpr(e.a, subst), b: cSubstExpr(e.b, subst) };
      case 'cons':
        return { ...e, h: cSubstExpr(e.h, subst), t: cSubstExpr(e.t, subst) };
      case 'ctor':
        return { ...e, args: e.args.map((a) => cSubstExpr(a, subst)) };
      case 'call':
        return { ...e, args: e.args.map((a) => cSubstExpr(a, subst)) };
    }
  };

  type CCondRule = {
    readonly params: readonly CParam[];
    readonly scrutIdx: number;
    readonly tExpr: CExpr;
    readonly fExpr: CExpr;
  };
  type CTagRule = { readonly layout: AdtLayout; readonly constName: string; readonly invert: boolean };
  type CEqRule = { readonly invert: boolean };
  const cCondRules = new Map<string, CCondRule>();
  const cTagRules = new Map<string, CTagRule>();
  const cEqRules = new Map<string, CEqRule>();

  for (const f of fns) {
    if (f.recursive) continue;
    const fBody = f.body;
    if (fBody.k === 'match' && fBody.ty.k === 'bool') {
      const bArms = new Map(fBody.arms.map((a) => [a.ctor, a]));
      if (fBody.dflt !== null || (bArms.has('True') && bArms.has('False'))) {
        const scrutN = fBody.scrut;
        const sIdx = f.params.findIndex((p) => p.ty.k === 'bool' && p.name === scrutN);
        const tArm = bArms.get('True')?.body ?? fBody.dflt;
        const fArm = bArms.get('False')?.body ?? fBody.dflt;
        if (sIdx >= 0 && tArm?.k === 'ret' && fArm?.k === 'ret') {
          if (cCountVarExpr(tArm.e, scrutN) === 0 && cCountVarExpr(fArm.e, scrutN) === 0) {
            const exactOne = f.params.every(
              (p, idx) => idx === sIdx || cCountVarExpr(tArm.e, p.name) + cCountVarExpr(fArm.e, p.name) === 1,
            );
            if (exactOne) {
              cCondRules.set(f.name, { params: f.params, scrutIdx: sIdx, tExpr: tArm.e, fExpr: fArm.e });
            }
          }
        }
      }
    }
    const p0 = f.params[0];
    if (f.params.length === 1 && p0?.ty.k === 'adt' && f.ret.k === 'bool' && !isRecAdt(p0.ty)) {
      const layout = layoutMap.get(tyName(p0.ty));
      if (
        layout !== undefined &&
        (layout.kind === 'enum' || layout.kind === 'tagged') &&
        layout.ctors.length >= 2 &&
        f.body.k === 'match' &&
        f.body.scrut === p0.name
      ) {
        const dVal =
          f.body.dflt === null
            ? null
            : f.body.dflt.k === 'ret' && f.body.dflt.e.k === 'bool'
              ? f.body.dflt.e.v
              : undefined;
        if (dVal !== undefined) {
          const armByCtor = new Map(f.body.arms.map((a) => [a.ctor, a]));
          const tConsts: string[] = [];
          const fConsts: string[] = [];
          let ok = true;
          for (const lc of layout.ctors) {
            const arm = armByCtor.get(lc.name);
            let v: boolean | null = null;
            if (arm !== undefined) {
              if (arm.body.k !== 'ret' || arm.body.e.k !== 'bool') {
                ok = false;
                break;
              }
              v = arm.body.e.v;
            } else if (dVal !== null) v = dVal;
            else {
              ok = false;
              break;
            }
            if (v) tConsts.push(lc.constName);
            else fConsts.push(lc.constName);
          }
          if (ok && tConsts.length === 1 && tConsts[0] !== undefined) {
            cTagRules.set(f.name, { layout, constName: tConsts[0], invert: false });
          } else if (ok && fConsts.length === 1 && fConsts[0] !== undefined) {
            cTagRules.set(f.name, { layout, constName: fConsts[0], invert: true });
          }
        }
      }
    }
    const p1 = f.params[1];
    if (
      f.params.length === 2 &&
      p0?.ty.k === 'adt' &&
      p1?.ty.k === 'adt' &&
      f.ret.k === 'bool' &&
      tyName(p0.ty) === tyName(p1.ty)
    ) {
      const layout = layoutMap.get(tyName(p0.ty));
      if (
        layout?.kind === 'enum' &&
        layout.ctors.length >= 2 &&
        f.body.k === 'match' &&
        f.body.dflt === null &&
        f.body.arms.length === layout.ctors.length &&
        (f.body.scrut === p0.name || f.body.scrut === p1.name)
      ) {
        const innerParam = f.body.scrut === p0.name ? p1.name : p0.name;
        let mode: 'eq' | 'neq' | null = null;
        let ok = true;
        const outerArms = new Map(f.body.arms.map((a) => [a.ctor, a]));
        for (const lc of layout.ctors) {
          const arm = outerArms.get(lc.name);
          if (arm === undefined || arm.body.k !== 'match' || arm.body.scrut !== innerParam || arm.body.dflt !== null) {
            ok = false;
            break;
          }
          const innerArms = new Map(arm.body.arms.map((a) => [a.ctor, a]));
          for (const ic of layout.ctors) {
            const ia = innerArms.get(ic.name);
            if (ia?.body.k !== 'ret' || ia.body.e.k !== 'bool') {
              ok = false;
              break;
            }
            const cand: 'eq' | 'neq' = ia.body.e.v === (ic.name === lc.name) ? 'eq' : 'neq';
            if (mode === null) mode = cand;
            else if (mode !== cand) {
              ok = false;
              break;
            }
          }
          if (!ok) break;
        }
        if (ok && mode !== null) cEqRules.set(f.name, { invert: mode === 'neq' });
      }
    }
  }

  const expandCCond = (e: CExpr): { readonly cond: CExpr; readonly tExpr: CExpr; readonly fExpr: CExpr } | null => {
    if (e.k !== 'call') return null;
    const rule = cCondRules.get(e.f);
    if (rule === undefined || rule.params.length !== e.args.length) return null;
    const cond = e.args[rule.scrutIdx];
    if (cond === undefined) return null;
    const subst = new Map<string, CExpr>();
    rule.params.forEach((p, idx) => {
      const a = e.args[idx];
      if (a !== undefined) subst.set(p.name, a);
    });
    return { cond, tExpr: cSubstExpr(rule.tExpr, subst), fExpr: cSubstExpr(rule.fExpr, subst) };
  };

  const fnByNameC = new Map(fns.map((f) => [f.name, f]));
  const liveCFnSet = new Set<string>();
  const cQueue: string[] = [];
  for (const expN of exportedNames) {
    if (fnByNameC.has(expN) && !liveCFnSet.has(expN)) {
      liveCFnSet.add(expN);
      cQueue.push(expN);
    }
  }
  const markCExprCalls = (e: CExpr): void => {
    const exp = expandCCond(e);
    if (exp !== null) {
      markCExprCalls(exp.cond);
      markCExprCalls(exp.tExpr);
      markCExprCalls(exp.fExpr);
      return;
    }
    if (e.k === 'call') {
      if (!cTagRules.has(e.f) && !cEqRules.has(e.f) && fnByNameC.has(e.f) && !liveCFnSet.has(e.f)) {
        liveCFnSet.add(e.f);
        cQueue.push(e.f);
      }
      for (const a of e.args) markCExprCalls(a);
      return;
    }
    switch (e.k) {
      case 'nat':
      case 'u32':
      case 'bool':
      case 'nil':
      case 'var':
        return;
      case 'natun':
      case 'u32un':
      case 'u32tonat':
      case 'u32fromnat':
      case 'booltonat':
        markCExprCalls(e.a);
        return;
      case 'natbin':
      case 'u32bin':
      case 'u32shift':
      case 'cmp':
      case 'append':
        markCExprCalls(e.a);
        markCExprCalls(e.b);
        return;
      case 'cons':
        markCExprCalls(e.h);
        markCExprCalls(e.t);
        return;
      case 'ctor':
        for (const a of e.args) markCExprCalls(a);
        return;
    }
  };
  const markCStmtCalls = (s: CStmt): void => {
    if (s.k === 'ret') markCExprCalls(s.e);
    else if (s.k === 'let') {
      markCExprCalls(s.e);
      markCStmtCalls(s.body);
    } else if (s.k === 'match') {
      for (const a of s.arms) markCStmtCalls(a.body);
      if (s.dflt !== null) markCStmtCalls(s.dflt);
    }
  };
  while (cQueue.length > 0) {
    const fnN = cQueue.pop();
    const fnObj = fnN !== undefined ? fnByNameC.get(fnN) : undefined;
    if (fnObj !== undefined) markCStmtCalls(fnObj.body);
  }
  const activeCFns = fns.filter((f) => liveCFnSet.has(f.name));

  const fnCName = new Map<string, string>();
  const exportedFunctions: string[] = [];
  for (const f of activeCFns) {
    const isExported = exportedNames.has(f.name);
    const name = isExported ? `${prefix}_${id(f.name)}` : `bend_fn_${id(f.name)}`;
    claimGlobal(name, `${isExported ? 'exported' : 'internal'} function ${f.name}`);
    fnCName.set(f.name, name);
    if (isExported) exportedFunctions.push(name);
  }

  // Emit type declarations (shared identically between header and .c file).
  let typeDecls = '';
  if (useArena) {
    typeDecls += `#ifndef BEND_MAYBE_UNUSED
#if defined(__clang__) || defined(__GNUC__)
#define BEND_MAYBE_UNUSED __attribute__((unused))
#else
#define BEND_MAYBE_UNUSED
#endif
#endif

typedef struct {
  uint8_t *buf;
  size_t cap;
  size_t pos;
  bool oom;
} ${arenaType};

static inline BEND_MAYBE_UNUSED ${arenaType} ${prefix}_arena_init(uint8_t *buf, size_t cap) {
  return ((${arenaType}){ .buf = buf, .cap = cap, .pos = 0, .oom = false });
}

static inline BEND_MAYBE_UNUSED void *${prefix}_arena_alloc(${arenaType} *a, size_t size, size_t align) {
  if (a == NULL || a->oom) return NULL;
  size_t mask = align > 1 ? (align - 1) : 0;
  size_t off = (a->pos + mask) & ~mask;
  if (off < a->pos || off > a->cap || size > (a->cap - off)) {
    a->oom = true;
    return NULL;
  }
  a->pos = off + size;
  return (void *)(a->buf + off);
}

`;
    for (const l of listTypes) {
      typeDecls += `typedef struct ${l.structName}_s ${l.structName};\n`;
    }
    for (const layout of layouts) {
      if (recursiveAdts.has(layout.key)) {
        typeDecls += `typedef struct ${layout.cType}_s ${layout.cType};\n`;
      }
    }
    if (listTypes.length > 0 || recursiveAdts.size > 0) typeDecls += '\n';
  }
  for (const layout of layouts) {
    const rec = useArena && recursiveAdts.has(layout.key);
    switch (layout.kind) {
      case 'empty':
        typeDecls += `typedef uint8_t ${layout.cType};\n\n`;
        break;
      case 'enum':
        typeDecls += `typedef enum {\n${layout.ctors.map((c, i) => `  ${c.constName} = ${i}`).join(',\n')}\n} ${layout.cType};\n\n`;
        break;
      case 'product': {
        const ctor = layout.ctors[0];
        if (ctor === undefined) continue;
        if (rec) {
          typeDecls += `struct ${layout.cType}_s {\n${ctor.fields.map((f) => `  ${cTy(f.ty)} ${f.cName};`).join('\n')}\n};\n\n`;
        } else {
          typeDecls += `typedef struct {\n${ctor.fields.map((f) => `  ${cTy(f.ty)} ${f.cName};`).join('\n')}\n} ${layout.cType};\n\n`;
        }
        break;
      }
      case 'tagged': {
        const payloadCtors = layout.ctors.filter((c) => c.fields.length > 0);
        typeDecls += `typedef enum {\n${layout.ctors.map((c, i) => `  ${c.constName} = ${i}`).join(',\n')}\n} ${layout.tagType};\n\n`;
        const body = `  ${layout.tagType} tag;\n  union {\n${payloadCtors
          .map(
            (c) =>
              `    struct {\n${c.fields.map((f) => `      ${cTy(f.ty)} ${f.cName};`).join('\n')}\n    } ${c.memberName};`,
          )
          .join('\n')}\n  } payload;`;
        if (rec) {
          typeDecls += `struct ${layout.cType}_s {\n${body}\n};\n\n`;
        } else {
          typeDecls += `typedef struct {\n${body}\n} ${layout.cType};\n\n`;
        }
        break;
      }
    }
  }
  if (useArena) {
    for (const l of listTypes) {
      const elC = cTy(l.ty.el);
      typeDecls += `struct ${l.structName}_s {\n  ${elC} head;\n  ${l.structName} *tail;\n};\n\n`;
      typeDecls += `static inline BEND_MAYBE_UNUSED ${l.structName} *${prefix}_cons_${l.key}(${arenaType} *a, ${elC} head, ${l.structName} *tail) {
  ${l.structName} *node = (${l.structName} *)${prefix}_arena_alloc(a, sizeof(${l.structName}), _Alignof(${l.structName}));
  if (node == NULL) return NULL;
  node->head = head;
  node->tail = tail;
  return node;
}

static inline BEND_MAYBE_UNUSED ${l.structName} *${prefix}_append_${l.key}(${arenaType} *a, ${l.structName} *xs, ${l.structName} *ys) {
  ${l.structName} *head = NULL;
  ${l.structName} **end = &head;
  for (; xs != NULL; xs = xs->tail) {
    ${l.structName} *node = (${l.structName} *)${prefix}_arena_alloc(a, sizeof(${l.structName}), _Alignof(${l.structName}));
    if (node == NULL) return NULL;
    node->head = xs->head;
    node->tail = NULL;
    *end = node;
    end = &node->tail;
  }
  *end = ys;
  return head;
}

`;
    }
    for (const layout of layouts) {
      if (!recursiveAdts.has(layout.key)) continue;
      for (const c of layout.ctors) {
        const mkName = `${layout.cType}_mk_${id(c.name)}`;
        const params = [`${arenaType} *a`, ...c.fields.map((f) => `${cTy(f.ty)} ${f.cName}`)].join(', ');
        let initLines = '';
        if (layout.kind === 'product') {
          initLines = c.fields.map((f) => `  node->${f.cName} = ${f.cName};`).join('\n');
        } else {
          const fieldLines = c.fields.map((f) => `  node->payload.${c.memberName}.${f.cName} = ${f.cName};`).join('\n');
          initLines = `  node->tag = ${c.constName};${fieldLines.length > 0 ? `\n${fieldLines}` : ''}`;
        }
        typeDecls += `static inline BEND_MAYBE_UNUSED ${layout.cType} *${mkName}(${params}) {
  ${layout.cType} *node = (${layout.cType} *)${prefix}_arena_alloc(a, sizeof(${layout.cType}), _Alignof(${layout.cType}));
  if (node == NULL) return NULL;
${initLines}
  return node;
}

`;
      }
    }
  }
  const formatParams = (params: readonly CParam[]): string => {
    const parts = [
      ...(useArena ? [`${arenaType} *bend_arena`] : []),
      ...params.map((p) => `${cTy(p.ty)} ${cVar(p.name)}`),
    ];
    return parts.length === 0 ? 'void' : parts.join(', ');
  };

  let usesUnreachable = false;

  const cExpr = (e: CExpr): string => {
    switch (e.k) {
      case 'var':
        return cVar(e.n);
      case 'nat':
        return `UINT64_C(${e.v})`;
      case 'u32':
        return `UINT32_C(${e.v})`;
      case 'bool':
        return e.v ? 'true' : 'false';
      case 'natbin':
        return `bend_nat_${e.op}(${cExpr(e.a)}, ${cExpr(e.b)})`;
      case 'natun':
        return `bend_nat_${e.op}(${cExpr(e.a)})`;
      case 'u32bin':
        return `bend_u32_${e.op}(${cExpr(e.a)}, ${cExpr(e.b)})`;
      case 'u32un':
        return `bend_u32_${e.op}(${cExpr(e.a)})`;
      case 'u32shift':
        return `bend_u32_${e.op}(${cExpr(e.a)}, ${cExpr(e.b)})`;
      case 'u32tonat':
        return `bend_u32_${e.op}(${cExpr(e.a)})`;
      case 'u32fromnat':
        return `bend_u32_from_nat(${cExpr(e.a)})`;
      case 'booltonat':
        return `(${cExpr(e.a)} ? UINT64_C(1) : UINT64_C(0))`;
      case 'cmp':
        return `(${cExpr(e.a)} ${e.op} ${cExpr(e.b)})`;
      case 'nil':
        if (!useArena) return refuse('C11 target does not support List operation nil');
        return 'NULL';
      case 'cons': {
        if (!useArena) return refuse('C11 target does not support List operation cons');
        const listKey = tyName({ k: 'list', el: e.el });
        return `${prefix}_cons_${listKey}(bend_arena, ${cExpr(e.h)}, ${cExpr(e.t)})`;
      }
      case 'append': {
        if (!useArena) return refuse('C11 target does not support List operation append');
        const listKey = tyName({ k: 'list', el: e.el });
        return `${prefix}_append_${listKey}(bend_arena, ${cExpr(e.a)}, ${cExpr(e.b)})`;
      }
      case 'ctor': {
        const layout = layoutMap.get(tyName(e.ty));
        if (layout === undefined) return refuse(`C11 target missing ADT layout for ${showRawTy(e.ty)}`);
        const c = layout.ctors.find((x) => x.name === e.ctor);
        if (c === undefined) return refuse(`unknown constructor ${e.ctor} of ${showRawTy(e.ty)}`);
        if (isRecAdt(e.ty)) {
          const mkName = `${layout.cType}_mk_${id(c.name)}`;
          const callArgs = ['bend_arena', ...c.fields.map((_f, i) => cExpr(e.args[i] ?? refuse('missing field')))];
          return `${mkName}(${callArgs.join(', ')})`;
        }
        if (layout.kind === 'enum') {
          return c.constName;
        }
        if (layout.kind === 'product') {
          const inits = c.fields
            .map((f, i) => `.${f.cName} = ${cExpr(e.args[i] ?? refuse('missing field'))}`)
            .join(', ');
          return `((${layout.cType}){ ${inits} })`;
        }
        if (layout.kind === 'tagged') {
          if (c.fields.length === 0) {
            return `((${layout.cType}){ .tag = ${c.constName} })`;
          }
          const inits = c.fields
            .map((f, i) => `.${f.cName} = ${cExpr(e.args[i] ?? refuse('missing field'))}`)
            .join(', ');
          return `((${layout.cType}){ .tag = ${c.constName}, .payload = { .${c.memberName} = { ${inits} } } })`;
        }
        return refuse(`cannot construct uninhabited type ${showRawTy(e.ty)}`);
      }
      case 'call': {
        const eqRule = cEqRules.get(e.f);
        if (eqRule !== undefined && e.args.length === 2 && e.args[0] !== undefined && e.args[1] !== undefined) {
          const op = eqRule.invert ? '!=' : '==';
          return `(${cExpr(e.args[0])} ${op} ${cExpr(e.args[1])})`;
        }
        const tpRule = cTagRules.get(e.f);
        if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
          const op = tpRule.invert ? '!=' : '==';
          const aCode = cExpr(e.args[0]);
          return tpRule.layout.kind === 'enum'
            ? `(${aCode} ${op} ${tpRule.constName})`
            : `((${aCode}).tag ${op} ${tpRule.constName})`;
        }
        const exp = expandCCond(e);
        if (exp !== null) {
          const cCode = cExpr(exp.cond);
          if (exp.tExpr.k === 'bool' && exp.fExpr.k === 'bool') {
            if (!exp.tExpr.v && exp.fExpr.v) return `(!${cCode})`;
            if (exp.tExpr.v && !exp.fExpr.v) return cCode;
            return exp.tExpr.v ? 'true' : 'false';
          }
          if (exp.fExpr.k === 'bool' && !exp.fExpr.v) {
            return `(${cCode} && ${cExpr(exp.tExpr)})`;
          }
          if (exp.tExpr.k === 'bool' && exp.tExpr.v) {
            return `(${cCode} || ${cExpr(exp.fExpr)})`;
          }
          return `(${cCode} ? ${cExpr(exp.tExpr)} : ${cExpr(exp.fExpr)})`;
        }
        const targetName = fnCName.get(e.f);
        if (targetName === undefined) return refuse(`C11 target missing function ${e.f}`);
        const callArgs = [...(useArena ? ['bend_arena'] : []), ...e.args.map(cExpr)];
        return `${targetName}(${callArgs.join(', ')})`;
      }
    }
  };

  type CTcoCtx = { name: string; params: readonly CParam[] };

  const emitUnreachable = (ind: string): string => {
    usesUnreachable = true;
    return `${ind}BEND_UNREACHABLE();\n`;
  };

  const cStmt = (s: CStmt, retTy: CTy, used: ReadonlySet<string>, ind: string, tco: CTcoCtx | null): string => {
    switch (s.k) {
      case 'ret':
        if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
          let temps = '';
          let assigns = '';
          s.e.args.forEach((a, i) => {
            const p = tco.params[i];
            if (p === undefined) {
              refuse('tail call arity');
              return;
            }
            if (a.k === 'var' && a.n === p.name) return;
            temps += `${ind}  ${cTy(p.ty)} tco_${i} = ${cExpr(a)};\n`;
            assigns += `${ind}  ${cVar(p.name)} = tco_${i};\n`;
          });
          return `${ind}{\n${temps}${assigns}${ind}  continue;\n${ind}}\n`;
        }
        return `${ind}return ${cExpr(s.e)};\n`;
      case 'let': {
        if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
          const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
          const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
          const armReadsTarget = (st: CStmt): boolean => {
            const tmp = new Set<string>();
            collectUsedVars(st, tmp, tco);
            return tmp.has(s.n);
          };
          if (tArm !== null && fArm !== null && !armReadsTarget(tArm) && !armReadsTarget(fArm)) {
            let cond = cExpr(s.e);
            if (cond.startsWith('(') && cond.endsWith(')')) {
              let depth = 0;
              let wrapsAll = true;
              for (let ci = 0; ci < cond.length; ci++) {
                const ch = cond[ci];
                if (ch === '(') depth++;
                else if (ch === ')') depth--;
                if (depth === 0 && ci < cond.length - 1) {
                  wrapsAll = false;
                  break;
                }
              }
              if (wrapsAll) cond = cond.slice(1, -1);
            }
            return `${ind}if (${cond}) {\n${cStmt(tArm, retTy, used, `${ind}  `, tco)}${ind}} else {\n${cStmt(fArm, retTy, used, `${ind}  `, tco)}${ind}}\n`;
          }
        }
        return `${ind}${cTy(s.ty)} ${cVar(s.n)} = ${cExpr(s.e)};\n${cStmt(s.body, retTy, used, ind, tco)}`;
      }
      case 'unreachable':
        return emitUnreachable(ind);
      case 'match': {
        const scrut = cVar(s.scrut);
        const arm = (ctorName: string): CArm | undefined => s.arms.find((a) => a.ctor === ctorName);
        const emitBranch = (a: CArm | undefined, ind2: string): string =>
          a !== undefined
            ? cStmt(a.body, retTy, used, ind2, tco)
            : s.dflt !== null
              ? cStmt(s.dflt, retTy, used, ind2, tco)
              : emitUnreachable(ind2);

        if (s.ty.k === 'nat') {
          const z = arm('Zero');
          const p = arm('Succ');
          const pb = p?.binds[0];
          const predBind =
            pb !== undefined && used.has(pb.n) ? `${ind}  uint64_t ${cVar(pb.n)} = ${scrut} - UINT64_C(1);\n` : '';
          return `${ind}if (${scrut} == UINT64_C(0)) {\n${emitBranch(z, `${ind}  `)}${ind}} else {\n${predBind}${emitBranch(p, `${ind}  `)}${ind}}\n`;
        }
        if (s.ty.k === 'bool') {
          return `${ind}if (${scrut}) {\n${emitBranch(arm('True'), `${ind}  `)}${ind}} else {\n${emitBranch(arm('False'), `${ind}  `)}${ind}}\n`;
        }
        if (s.ty.k === 'u32') {
          return refuse('C11 target does not support pattern matching directly on U32');
        }
        if (s.ty.k === 'list') {
          if (!useArena) return refuse(`C11 target does not support matching on ${showRawTy(s.ty)}`);
          const nilArm = arm('Nil');
          const conArm = arm('Con');
          let conBinds = '';
          const hb = conArm?.binds[0];
          const tb = conArm?.binds[1];
          if (hb !== undefined && used.has(hb.n)) {
            conBinds += `${ind}  ${cTy(hb.ty)} ${cVar(hb.n)} = ${scrut}->head;\n`;
          }
          if (tb !== undefined && used.has(tb.n)) {
            conBinds += `${ind}  ${cTy(tb.ty)} ${cVar(tb.n)} = ${scrut}->tail;\n`;
          }
          return `${ind}if (${scrut} == NULL) {\n${emitBranch(nilArm, `${ind}  `)}${ind}} else {\n${conBinds}${emitBranch(conArm, `${ind}  `)}${ind}}\n`;
        }
        const layout = layoutMap.get(tyName(s.ty));
        if (layout === undefined) return refuse(`C11 target missing ADT layout for ${showRawTy(s.ty)}`);
        const recPtr = isRecAdt(s.ty);
        const nullGuard = recPtr
          ? `${ind}if (${scrut} == NULL) { static const ${cTy(retTy)} bend_oom_zero; return bend_oom_zero; }\n`
          : '';
        const memberOp = recPtr ? '->' : '.';
        if (layout.kind === 'empty') {
          return s.dflt !== null ? cStmt(s.dflt, retTy, used, ind, tco) : emitUnreachable(ind);
        }
        if (layout.kind === 'product') {
          const c = layout.ctors[0];
          if (c === undefined) return emitUnreachable(ind);
          const a = arm(c.name);
          if (a === undefined) {
            return s.dflt !== null ? cStmt(s.dflt, retTy, used, ind, tco) : emitUnreachable(ind);
          }
          let out = `${nullGuard}${ind}{\n`;
          a.binds.forEach((b, i) => {
            if (!used.has(b.n)) return;
            const f = c.fields[i];
            if (f === undefined) refuse(`missing field ${i} of ${c.name}`);
            out += `${ind}  ${cTy(b.ty)} ${cVar(b.n)} = ${scrut}${memberOp}${f.cName};\n`;
          });
          out += `${cStmt(a.body, retTy, used, `${ind}  `, tco)}${ind}}\n`;
          return out;
        }
        const switchExpr = layout.kind === 'enum' ? scrut : `${scrut}${memberOp}tag`;
        const ctorByName = new Map(layout.ctors.map((x) => [x.name, x]));
        let out = `${nullGuard}${ind}switch (${switchExpr}) {\n`;
        for (const a of s.arms) {
          const c = ctorByName.get(a.ctor);
          if (c === undefined) return refuse(`unknown constructor ${a.ctor} of ${showRawTy(s.ty)}`);
          out += `${ind}  case ${c.constName}: {\n`;
          a.binds.forEach((b, i) => {
            if (!used.has(b.n)) return;
            const f = c.fields[i];
            if (f === undefined) refuse(`missing field ${i} of ${c.name}`);
            out += `${ind}    ${cTy(b.ty)} ${cVar(b.n)} = ${scrut}${memberOp}payload.${c.memberName}.${f.cName};\n`;
          });
          out += `${cStmt(a.body, retTy, used, `${ind}    `, tco)}${ind}  }\n`;
        }
        const dfltBody =
          s.dflt !== null ? cStmt(s.dflt, retTy, used, `${ind}    `, tco) : emitUnreachable(`${ind}    `);
        out += `${ind}  default: {\n${dfltBody}${ind}  }\n${ind}}\n`;
        return out;
      }
    }
  };

  // Build function definitions first so we know whether BEND_UNREACHABLE() is needed.
  const exportedProtos: string[] = [];
  const staticProtos: string[] = [];
  const fnDefs: string[] = [];

  for (const f of activeCFns) {
    const cName = fnCName.get(f.name);
    if (cName === undefined) return refuse(`C11 target missing function ${f.name}`);
    const isExported = exportedNames.has(f.name);
    const sigLine = `${cTy(f.ret)} ${cName}(${formatParams(f.params)})`;
    if (isExported) {
      exportedProtos.push(`${sigLine};`);
    } else {
      staticProtos.push(`static ${sigLine};`);
    }

    const tcoParams = f.tailRecursive && f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
    const used = new Set<string>();
    collectUsedVars(f.body, used, f.tailRecursive ? { name: f.name, params: tcoParams } : null);
    const unusedSilencers = [
      ...(useArena ? ['  (void)bend_arena;\n'] : []),
      ...f.params.filter((p) => !used.has(p.name)).map((p) => `  (void)${cVar(p.name)};\n`),
    ].join('');

    const linkage = isExported ? '' : 'static ';
    if (f.tailRecursive) {
      const accInit =
        f.additiveAcc !== undefined
          ? `  ${cTy(f.additiveAcc.ty)} ${cVar(f.additiveAcc.name)} = ${f.additiveAcc.ty.k === 'u32' ? `UINT32_C(${(f.additiveAcc.init ?? 0) >>> 0})` : `UINT64_C(${f.additiveAcc.init ?? 0})`};\n`
          : '';
      const tco: CTcoCtx = { name: f.name, params: tcoParams };
      fnDefs.push(
        `${linkage}${sigLine} {\n${unusedSilencers}${accInit}  for (;;) {\n${cStmt(f.body, f.ret, used, '    ', tco)}  }\n}`,
      );
    } else {
      fnDefs.push(`${linkage}${sigLine} {\n${unusedSilencers}${cStmt(f.body, f.ret, used, '  ', null)}}`);
    }
  }

  const digestLine = closureDigest ? `/* Closure-BLAKE3: ${sanitizeCComment(closureDigest)} */\n` : '';
  const lawsLine =
    provenLaws !== undefined && provenLaws.length > 0
      ? `/* Proven-Laws: ${sanitizeCComment(provenLaws.join(', '))} */\n`
      : '';
  const provenance = `/* GENERATED by bend-emit from a checked Bend book. Do not edit. */\n/* Model: ${sanitizeCComment(modelName)}, checked by bend2 before emission. */\n${digestLine}${lawsLine}/* ${sanitizeCComment(emittedBy)} */\n`;

  const header = `${provenance}#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

${typeDecls}${exportedProtos.join('\n')}

#ifdef __cplusplus
}
#endif
`;

  const unreachableMacro = usesUnreachable
    ? `#if defined(__clang__) || defined(__GNUC__)
#define BEND_UNREACHABLE() __builtin_unreachable()
#else
#define BEND_UNREACHABLE() do { for (;;) {} } while (0)
#endif

`
    : '';

  const natHelpersBlock = cNatHelpers(natOps);
  const u32HelpersBlock = cU32Helpers(u32Ops);
  const allProtos = [...exportedProtos, ...staticProtos];
  const protosBlock = allProtos.length > 0 ? `${allProtos.join('\n')}\n\n` : '';

  const source = `${provenance}
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

${unreachableMacro}${typeDecls}${natHelpersBlock}${u32HelpersBlock}${protosBlock}${fnDefs.join('\n\n')}
`;

  return { source, header, prefix, exportedFunctions };
}

/** Compile emitted pure C11 source to linkable LLVM bitcode (.bc) via clang. */
export function compileCToBitcode(options: CompileBitcodeOptions): void {
  const clangBin = options.clang && options.clang !== '' ? options.clang : process.env.CC || 'clang';
  const optLevel = options.optLevel ?? '2';
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-bc-'));
  try {
    const srcName = 'module.c';
    const resolvedOut = resolve(options.outPath);
    writeFileSync(join(dir, srcName), options.source, 'utf8');
    mkdirSync(dirname(resolvedOut), { recursive: true });
    const args: string[] = ['-std=c11', `-O${optLevel}`, '-emit-llvm', '-c'];
    if (options.thinLto) {
      args.push('-flto=thin');
    }
    if (options.target !== undefined && options.target !== '') {
      args.push(`--target=${options.target}`);
    }
    args.push(srcName, '-o', resolvedOut);
    const res = spawnSync(clangBin, args, {
      cwd: dir,
      encoding: 'utf8',
      maxBuffer: 1 << 24,
      timeout: options.timeoutMs ?? 60_000,
    });
    if (res.error !== undefined) {
      throw new Error(
        `bend-emit refuses: failed to invoke clang (${clangBin}) for bitcode output ${options.outPath}: ${res.error.message}`,
      );
    }
    if (res.status !== 0) {
      const detail = (res.stderr || res.stdout || '').trim();
      throw new Error(
        `bend-emit refuses: clang (${clangBin}) failed with exit ${String(res.status)} compiling bitcode ${options.outPath}${options.target ? ` for target ${options.target}` : ''}${detail ? `:\n${detail}` : ''}`,
      );
    }
    if (!existsSync(options.outPath)) {
      throw new Error(`bend-emit refuses: clang (${clangBin}) exited 0 without producing ${options.outPath}`);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
