// C11 backend IR types, reserved-identifier sanitization, topological ADT layout, and liveness scan.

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
  trmc?: boolean;
  additiveAcc?: CParam & { init?: number; initExpr?: CExpr };
};

export interface CTcoCtx {
  readonly name: string;
  readonly params: readonly CParam[];
  readonly trmcListKey?: string;
  readonly trmcStructName?: string;
}

export type CCtorField = { name: string; ty: CTy };
export type CCtorInfo = { adt: CAdtTy; name: string; fields: CCtorField[] };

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
  'bend_arena',
  'bend_trmc_head',
  'bend_trmc_tail',
  'bend_trmc_node',
  'bend_trmc_seg',
  'bend_trmc_base',
]);

export function isCReservedIdentifier(s: string): boolean {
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

export function cSafeIdent(raw: string, fallback: string): string {
  const cleaned = raw.replace(/[^A-Za-z0-9_]/g, '_');
  if (cleaned === '' || cleaned === '_') return fallback;
  if (isCReservedIdentifier(cleaned)) return `v_${cleaned}`;
  return cleaned;
}

export function cVar(raw: string): string {
  return cSafeIdent(raw, 'v_0');
}

export function cFieldNames(fields: readonly CCtorField[]): string[] {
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

export type AdtLayoutKind = 'empty' | 'enum' | 'product' | 'tagged';

export interface AdtLayout {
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

export function topoSortAdts(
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

export function exprChildren(e: CExpr): CExpr[] {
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

export function collectUsedVars(s: CStmt, used: Set<string>, tco: CTcoCtx | null = null): void {
  const walkExpr = (e: CExpr): void => {
    if (e.k === 'var') used.add(e.n);
    else for (const child of exprChildren(e)) walkExpr(child);
  };
  const walkSelfArgs = (args: readonly CExpr[], params: readonly CParam[]): void => {
    args.forEach((a, i) => {
      const p = params[i];
      if (p === undefined || !(a.k === 'var' && a.n === p.name)) walkExpr(a);
    });
  };
  switch (s.k) {
    case 'ret':
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        walkSelfArgs(s.e.args, tco.params);
      } else if (
        tco !== null &&
        tco.trmcListKey !== undefined &&
        s.e.k === 'cons' &&
        s.e.t.k === 'call' &&
        s.e.t.f === tco.name
      ) {
        walkExpr(s.e.h);
        walkSelfArgs(s.e.t.args, tco.params);
      } else if (
        tco !== null &&
        tco.trmcListKey !== undefined &&
        s.e.k === 'append' &&
        s.e.b.k === 'call' &&
        s.e.b.f === tco.name
      ) {
        walkExpr(s.e.a);
        walkSelfArgs(s.e.b.args, tco.params);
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
