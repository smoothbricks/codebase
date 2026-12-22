// Canonical Bend IR types, shared compiler session state, and pure AST queries/rewrites.
import * as Bend from '../../vendor/bend2/bend.js';
import type { CU32Op } from '../c-emit.js';

export type H = Bend.HTerm;

export const BEND_REVISION = '38103b3d46425026eff2d16bef93684967bee992';

// ---- types -----------------------------------------------------------------

export type AdtTy = { k: 'adt'; name: string; args: Ty[] };
export type Ty = { k: 'nat' } | { k: 'u32' } | { k: 'bool' } | { k: 'list'; el: Ty } | AdtTy;

export const NAT: Ty = { k: 'nat' };
export const U32: Ty = { k: 'u32' };
export const BOOL: Ty = { k: 'bool' };

export function id(k: string): string {
  const out = k.replace(/[^A-Za-z0-9_]/g, '_');
  if (/^[0-9]/.test(out)) {
    refuse(`emitted identifier for ${k} (${out}) starts with a digit`);
  }
  return out;
}

export function sameTy(a: Ty, b: Ty): boolean {
  if (a.k !== b.k) return false;
  if (a.k === 'list' && b.k === 'list') return sameTy(a.el, b.el);
  if (a.k === 'adt' && b.k === 'adt') {
    return (
      a.name === b.name &&
      a.args.length === b.args.length &&
      a.args.every((x, i) => {
        const y = b.args[i];
        return y !== undefined && sameTy(x, y);
      })
    );
  }
  return true;
}

export function showRawTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'Nat';
    case 'u32':
      return 'U32';
    case 'bool':
      return 'Bool';
    case 'list':
      return `List<${showRawTy(t.el)}>`;
    case 'adt':
      return t.args.length === 0 ? t.name : `${t.name}<${t.args.map(showRawTy).join(', ')}>`;
  }
}

export function tyName(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'Nat';
    case 'u32':
      return 'U32';
    case 'bool':
      return 'Bool';
    case 'list':
      return `List${tyName(t.el)}`;
    case 'adt':
      return t.args.length === 0 ? id(t.name) : `${id(t.name)}_${t.args.map(tyName).join('_')}`;
  }
}

export class Refused extends Error {}

export function refuse(what: string): never {
  throw new Refused(`bend-emit refuses: ${what}`);
}

export type Param = { name: string; rawName: string; ty: Ty; v: H };
export type Hyp = { a: H; b: H; ty: Ty };
export type Sig = { params: Param[]; erased: number[]; hyps: Hyp[]; ret: Ty | null; claim: Hyp | null };

export type CtorField = { name: string; ty: Ty };
export type CtorInfo = { adt: AdtTy; name: string; fields: CtorField[] };

export type Rel = '==' | '!=' | '<=' | '<' | '>=' | '>';
export type NatBinOp =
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
export type NatUnOp =
  'double' | 'tri' | 'sum_sq' | 'tetra' | 'prefix_xor' | 'popcount' | 'ctz_z0' | 'ctz_z64' | 'bit_len' | 'log2';
export type U32BinOp = 'add' | 'sub' | 'mul' | 'div' | 'mod' | 'bit_and' | 'bit_or' | 'bit_xor' | 'min' | 'max';
export type U32UnOp = 'inc' | 'not' | 'shl1' | 'shr1';
export type U32ShiftOp = 'shl' | 'shr';
export type U32ToNatOp = 'to_nat' | 'popcount' | 'ctz' | 'log2';
export type U32Op = CU32Op;

export type Expr =
  | { k: 'var'; n: string; ty: Ty }
  | { k: 'nat'; v: number }
  | { k: 'u32'; v: number }
  | { k: 'bool'; v: boolean }
  | { k: 'natbin'; op: NatBinOp; a: Expr; b: Expr }
  | { k: 'natun'; op: NatUnOp; a: Expr }
  | { k: 'u32bin'; op: U32BinOp; a: Expr; b: Expr }
  | { k: 'u32un'; op: U32UnOp; a: Expr }
  | { k: 'u32shift'; op: U32ShiftOp; a: Expr; b: Expr }
  | { k: 'u32tonat'; op: U32ToNatOp; a: Expr }
  | { k: 'u32fromnat'; a: Expr }
  | { k: 'booltonat'; a: Expr }
  | { k: 'cmp'; op: Rel; ty: 'nat' | 'u32'; a: Expr; b: Expr }
  | { k: 'append'; el: Ty; a: Expr; b: Expr }
  | { k: 'nil'; el: Ty }
  | { k: 'cons'; el: Ty; h: Expr; t: Expr }
  | { k: 'ctor'; ty: AdtTy; ctor: string; args: Expr[] }
  | { k: 'call'; f: string; args: Expr[] };

export type Arm = { ctor: string; binds: { n: string; ty: Ty }[]; body: Stmt };
export type Stmt =
  | { k: 'ret'; e: Expr }
  | { k: 'let'; n: string; ty: Ty; e: Expr; body: Stmt }
  | { k: 'unreachable' }
  | { k: 'match'; scrut: string; ty: Ty; arms: Arm[]; dflt: Stmt | null };

export type RecordFieldStepOp =
  | { readonly k: 'id' }
  | { readonly k: 'cons'; readonly elem: Expr }
  | { readonly k: 'add'; readonly delta: Expr; readonly scalarKind: 'nat' | 'u32' };

export type RecordTrmcWrapperDef = {
  readonly recIdx: number;
  readonly params: readonly Param[];
  readonly updates: readonly RecordFieldStepOp[];
};

export type RecordTrmcListField = { readonly idx: number; readonly name: string; readonly elTy: Ty };
export type RecordTrmcAddField = {
  readonly idx: number;
  readonly name: string;
  readonly ty: Ty;
  readonly scalarKind: 'nat' | 'u32';
};

export type RecordTrmcSpec = {
  readonly adt: AdtTy;
  readonly ctor: string;
  readonly fields: readonly { readonly name: string; readonly ty: Ty }[];
  readonly listFields: readonly RecordTrmcListField[];
  readonly addFields: readonly RecordTrmcAddField[];
  readonly projMap: ReadonlyMap<string, number>;
  readonly wrappers: ReadonlyMap<string, RecordTrmcWrapperDef>;
};

export type RightFoldCapturedArg = { readonly argIdx: number; readonly ty: Ty };
export type RightFoldSpec =
  | {
      readonly k: 'call';
      readonly stepFn: string;
      readonly totalArity: number;
      readonly recIdx: number;
      readonly captured: readonly RightFoldCapturedArg[];
    }
  | {
      readonly k: 'bin';
      readonly binKind: 'natbin';
      readonly op: NatBinOp;
      readonly recIdx: 0 | 1;
      readonly captured: readonly [RightFoldCapturedArg];
    }
  | {
      readonly k: 'bin';
      readonly binKind: 'u32bin';
      readonly op: U32BinOp;
      readonly recIdx: 0 | 1;
      readonly captured: readonly [RightFoldCapturedArg];
    };

export type OptionTrmcSpec = {
  readonly adt: AdtTy;
  readonly noneCtor: string;
  readonly someCtor: string;
  readonly someFieldName: string;
  readonly elTy: Ty;
  readonly wrappers: ReadonlyMap<string, { readonly elemIdx: number; readonly recIdx: number }>;
};

export type Fn = {
  name: string;
  params: Param[];
  ret: Ty;
  body: Stmt;
  recursive: boolean;
  tailRecursive: boolean;
  trmc?: boolean;
  recordTrmc?: RecordTrmcSpec;
  optionTrmc?: OptionTrmcSpec;
  rightFold?: RightFoldSpec;
  additiveAcc?: { name: string; rawName: string; ty: Ty; init?: number };
  gooseBody?: Stmt;
};

export type Law = {
  name: string;
  params: Param[];
  hyps: { a: Expr; b: Expr; ty: Ty }[];
  a: Expr;
  b: Expr;
  ty: Ty;
  proven: boolean;
  canonKey: string;
};

export type SpecEntry = { origKey: string; erasedArgs: Map<number, H>; tyArgs: Ty[]; sig: Sig };

export const compilerState = {
  emptyBook: Bend.book_nil(),
  book: Bend.book_nil(),
  fresh: 0,
  listLen: 3,
  adtDepth: 2,
  recursiveAdts: new Set<string>(),
  userFnIds: new Set<string>(),
  sigs: new Map<string, Sig>(),
  specialized: new Map<string, SpecEntry>(),
  usedBaseNat: new Set<string>(),
  usedBaseU32: new Set<string>(),
  used: new Set<string>(),
};

export function resetCompilerState(): void {
  compilerState.book = compilerState.emptyBook;
  compilerState.fresh = 0;
  compilerState.listLen = 3;
  compilerState.adtDepth = 2;
  compilerState.recursiveAdts = new Set();
  compilerState.userFnIds = new Set();
  compilerState.sigs.clear();
  compilerState.specialized.clear();
  compilerState.usedBaseNat.clear();
  compilerState.usedBaseU32.clear();
  compilerState.used.clear();
}

export const MAX_SAFE_NAT = 281474976710655; // 2^48 - 1

export function evalConstNatExpr(e: Expr | undefined): number | null {
  if (e === undefined) return null;
  if (e.k === 'nat') return e.v;
  if (e.k === 'natbin' && e.op === 'add') {
    const la = evalConstNatExpr(e.a);
    const lb = evalConstNatExpr(e.b);
    if (la !== null && lb !== null && la + lb <= MAX_SAFE_NAT) return la + lb;
  }
  return null;
}

export function extractPlusConst(e: Expr): { readonly base: Expr; readonly offset: number } | null {
  if (e.k === 'natbin' && e.op === 'add') {
    const ca = evalConstNatExpr(e.a);
    if (ca !== null) {
      const inner = extractPlusConst(e.b);
      if (inner !== null && inner.offset + ca <= MAX_SAFE_NAT) {
        return { base: inner.base, offset: inner.offset + ca };
      }
      return null;
    }
    const cb = evalConstNatExpr(e.b);
    if (cb !== null) {
      const inner = extractPlusConst(e.a);
      if (inner !== null && inner.offset + cb <= MAX_SAFE_NAT) {
        return { base: inner.base, offset: inner.offset + cb };
      }
      return null;
    }
  }
  return { base: e, offset: 0 };
}

export function exprEqualsVarPlusConst(e: Expr | undefined, varName: string, offset: number): boolean {
  if (e === undefined) return false;
  const pc = extractPlusConst(e);
  return pc !== null && pc.offset === offset && pc.base.k === 'var' && pc.base.n === varName;
}

export function isExhaustiveNatMatch(s: Stmt | undefined): boolean {
  if (s?.k !== 'match' || s.ty.k !== 'nat') return false;
  if (s.dflt === null) return true;
  let hasZ = false;
  let hasS = false;
  for (const a of s.arms) {
    if (a.ctor === 'Zero') hasZ = true;
    else if (a.ctor === 'Succ') hasS = true;
  }
  return hasZ && hasS;
}

export function isExhaustiveBoolMatch(s: Stmt | undefined): boolean {
  if (s?.k !== 'match' || s.ty.k !== 'bool') return false;
  if (s.dflt === null) return true;
  let hasT = false;
  let hasF = false;
  for (const a of s.arms) {
    if (a.ctor === 'True') hasT = true;
    else if (a.ctor === 'False') hasF = true;
  }
  return hasT && hasF;
}

export function stmtConstNat(s: Stmt | undefined): number | null {
  if (s === undefined) return null;
  if (s.k === 'ret') return evalConstNatExpr(s.e);
  if (s.k === 'match' && isExhaustiveNatMatch(s)) {
    const z = stmtConstNat(s.arms.find((x) => x.ctor === 'Zero')?.body);
    const sc = stmtConstNat(s.arms.find((x) => x.ctor === 'Succ')?.body);
    if (z !== null && sc !== null && z === sc) return z;
  }
  return null;
}

export function stmtConstBool(s: Stmt | undefined): boolean | null {
  if (s === undefined) return null;
  if (s.k === 'ret' && s.e.k === 'bool') return s.e.v;
  if (s.k === 'match' && isExhaustiveNatMatch(s)) {
    const z = stmtConstBool(s.arms.find((x) => x.ctor === 'Zero')?.body);
    const sc = stmtConstBool(s.arms.find((x) => x.ctor === 'Succ')?.body);
    if (z !== null && sc !== null && z === sc) return z;
  }
  return null;
}

export function stmtReturnsVarPlusConst(s: Stmt | undefined, varName: string, offset: number): boolean {
  return s?.k === 'ret' && exprEqualsVarPlusConst(s.e, varName, offset);
}

export function stmtReturnsSuccOfPredOrOrig(s: Stmt | undefined, predName: string, origName: string): boolean {
  return stmtReturnsVarPlusConst(s, predName, 1) || stmtReturnsVarPlusConst(s, origName, 0);
}

export function stmtIsIdentityOf(s: Stmt | undefined, varName: string): boolean {
  if (s === undefined) return false;
  if (stmtReturnsVarPlusConst(s, varName, 0)) return true;
  if (s.k === 'match' && s.scrut === varName && isExhaustiveNatMatch(s)) {
    const zArm = s.arms.find((x) => x.ctor === 'Zero')?.body;
    const sArm = s.arms.find((x) => x.ctor === 'Succ');
    const q = sArm?.binds[0];
    if (stmtConstNat(zArm) === 0 && sArm !== undefined && q !== undefined) {
      return stmtReturnsSuccOfPredOrOrig(sArm.body, q.n, varName);
    }
  }
  return false;
}

// The relation `f` is exactly, as a structural recursion on two Nats (in either parameter match order):
//   `==`: f(0, 0) = True;  f(0, 1+q) = False; f(1+p, 0) = False; f(1+p, 1+q) = f(p, q).
//   `!=`: f(0, 0) = False; f(0, 1+q) = True;  f(1+p, 0) = True;  f(1+p, 1+q) = f(p, q).
//   `<=`: f(0, b) = True;                     f(1+p, 0) = False; f(1+p, 1+q) = f(p, q).
//   `<`:  f(0, 0) = False; f(0, 1+q) = True;  f(1+p, 0) = False; f(1+p, 1+q) = f(p, q).
//   `>=`: f(0, 0) = True;  f(0, 1+q) = False; f(1+p, 0) = True;  f(1+p, 1+q) = f(p, q).
//   `>`:  f(0, b) = False;                    f(1+p, 0) = True;  f(1+p, 1+q) = f(p, q).
export function* pairs(seed: bigint, n: number, below: bigint): Generator<[number, number]> {
  const M = (1n << 64n) - 1n;
  let s = seed;
  const next = (): bigint => {
    s = (s + 0x9e3779b97f4a7c15n) & M;
    let z = s;
    z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & M;
    z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & M;
    return z ^ (z >> 31n);
  };
  for (let i = 0; i < n; i++) {
    const x = Number(next() % below);
    yield [x, i % 3 === 0 ? x : i % 3 === 1 ? x + 1 : Number(next() % below)];
  }
}

export function exprReadsVar(e: Expr, target: string): boolean {
  if (e.k === 'var') return e.n === target;
  return children(e).some((c) => exprReadsVar(c, target));
}

export function stmtReadsVar(s: Stmt | undefined, target: string): boolean {
  if (s === undefined) return false;
  switch (s.k) {
    case 'ret':
      return exprReadsVar(s.e, target);
    case 'let':
      return exprReadsVar(s.e, target) || (s.n !== target && stmtReadsVar(s.body, target));
    case 'unreachable':
      return false;
    case 'match': {
      if (s.scrut === target) return true;
      for (const a of s.arms) {
        let shadowed = false;
        for (const b of a.binds) {
          if (b.n === target) {
            shadowed = true;
            break;
          }
        }
        if (!shadowed && stmtReadsVar(a.body, target)) return true;
      }
      return s.dflt !== null && stmtReadsVar(s.dflt, target);
    }
  }
}

export function children(e: Expr): Expr[] {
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

export function withChildren(e: Expr, f: (x: Expr) => Expr): Expr {
  switch (e.k) {
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
    case 'append':
      return { ...e, a: f(e.a), b: f(e.b) };
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return { ...e, a: f(e.a) };
    case 'cons':
      return { ...e, h: f(e.h), t: f(e.t) };
    case 'ctor':
    case 'call':
      return { ...e, args: e.args.map(f) };
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return e;
  }
}

export function exprCalls(e: Expr, target: string): boolean {
  if (e.k === 'call' && e.f === target) return true;
  return children(e).some((c) => exprCalls(c, target));
}

export function isSelfTailRecursive(f: Fn): boolean {
  if (!f.recursive || f.params[0] === undefined) return false;
  let sawTail = false;
  const check = (s: Stmt): boolean => {
    switch (s.k) {
      case 'ret':
        if (s.e.k === 'call' && s.e.f === f.name) {
          if (s.e.args.some((a) => exprCalls(a, f.name))) return false;
          sawTail = true;
          return true;
        }
        return !exprCalls(s.e, f.name);
      case 'let':
        return !exprCalls(s.e, f.name) && check(s.body);
      case 'unreachable':
        return true;
      case 'match':
        return s.arms.every((a) => check(a.body)) && (s.dflt === null || check(s.dflt));
    }
  };
  return check(f.body) && sawTail;
}

export function substExpr(e: Expr, subst: ReadonlyMap<string, Expr>): Expr {
  switch (e.k) {
    case 'var':
      return subst.get(e.n) ?? e;
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return e;
    case 'natbin':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'natun':
      return { ...e, a: substExpr(e.a, subst) };
    case 'u32bin':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'u32un':
      return { ...e, a: substExpr(e.a, subst) };
    case 'u32shift':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'u32tonat':
      return { ...e, a: substExpr(e.a, subst) };
    case 'u32fromnat':
      return { ...e, a: substExpr(e.a, subst) };
    case 'booltonat':
      return { ...e, a: substExpr(e.a, subst) };
    case 'cmp':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'append':
      return { ...e, a: substExpr(e.a, subst), b: substExpr(e.b, subst) };
    case 'cons':
      return { ...e, h: substExpr(e.h, subst), t: substExpr(e.t, subst) };
    case 'ctor':
      return { ...e, args: e.args.map((a) => substExpr(a, subst)) };
    case 'call':
      return { ...e, args: e.args.map((a) => substExpr(a, subst)) };
  }
}

export function isTotalPureExpr(e: Expr): boolean {
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return true;
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
    case 'cmp':
    case 'ctor':
    case 'cons':
    case 'append':
      return children(e).every(isTotalPureExpr);
    case 'natbin':
      return (
        (e.op === 'sub' ||
          e.op === 'div' ||
          e.op === 'mod' ||
          e.op === 'min' ||
          e.op === 'max' ||
          e.op === 'bit_and' ||
          e.op === 'bit_or' ||
          e.op === 'bit_xor' ||
          e.op === 'shr') &&
        isTotalPureExpr(e.a) &&
        isTotalPureExpr(e.b)
      );
    case 'natun':
      return (
        (e.op === 'prefix_xor' ||
          e.op === 'popcount' ||
          e.op === 'ctz_z0' ||
          e.op === 'ctz_z64' ||
          e.op === 'bit_len' ||
          e.op === 'log2') &&
        isTotalPureExpr(e.a)
      );
    default:
      return false;
  }
}

function stmtIsTotalPureWithFns(st: Stmt, fns: ReadonlyMap<string, Fn>, seen: ReadonlySet<string>): boolean {
  switch (st.k) {
    case 'unreachable':
      return false;
    case 'ret':
      return isTotalPureExprWithFns(st.e, fns, seen);
    case 'let':
      return isTotalPureExprWithFns(st.e, fns, seen) && stmtIsTotalPureWithFns(st.body, fns, seen);
    case 'match':
      return (
        st.arms.every((a) => stmtIsTotalPureWithFns(a.body, fns, seen)) &&
        (st.dflt === null || stmtIsTotalPureWithFns(st.dflt, fns, seen))
      );
  }
}

export function isTotalPureExprWithFns(
  e: Expr,
  fns: ReadonlyMap<string, Fn> | undefined,
  seen: ReadonlySet<string> = new Set(),
): boolean {
  if (isTotalPureExpr(e)) return true;
  if (fns === undefined) return false;
  switch (e.k) {
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
    case 'cmp':
    case 'ctor':
    case 'cons':
    case 'append':
      return children(e).every((c) => isTotalPureExprWithFns(c, fns, seen));
    case 'natbin':
      return (
        (e.op === 'sub' ||
          e.op === 'div' ||
          e.op === 'mod' ||
          e.op === 'min' ||
          e.op === 'max' ||
          e.op === 'bit_and' ||
          e.op === 'bit_or' ||
          e.op === 'bit_xor' ||
          e.op === 'shr') &&
        isTotalPureExprWithFns(e.a, fns, seen) &&
        isTotalPureExprWithFns(e.b, fns, seen)
      );
    case 'natun':
      return (
        (e.op === 'prefix_xor' ||
          e.op === 'popcount' ||
          e.op === 'ctz_z0' ||
          e.op === 'ctz_z64' ||
          e.op === 'bit_len' ||
          e.op === 'log2') &&
        isTotalPureExprWithFns(e.a, fns, seen)
      );
    case 'call': {
      if (seen.size >= 8 || !e.args.every((a) => isTotalPureExprWithFns(a, fns, seen))) return false;
      if (seen.has(e.f)) return true;
      const callee = fns.get(e.f);
      if (callee === undefined) return false;
      if (callee.recursive) {
        const hasStructuralParam = callee.params.some((p) => p.ty.k === 'list' || p.ty.k === 'nat' || p.ty.k === 'adt');
        if (!hasStructuralParam || callee.body.k !== 'match') return false;
      }
      const nextSeen = new Set(seen);
      nextSeen.add(e.f);
      return stmtIsTotalPureWithFns(callee.body, fns, nextSeen);
    }
    default:
      return false;
  }
}

export function exprStructEq(a: Expr, b: Expr): boolean {
  if (a.k !== b.k) return false;
  switch (a.k) {
    case 'var':
      return b.k === 'var' && a.n === b.n;
    case 'nat':
      return b.k === 'nat' && a.v === b.v;
    case 'u32':
      return b.k === 'u32' && a.v >>> 0 === b.v >>> 0;
    case 'bool':
      return b.k === 'bool' && a.v === b.v;
    case 'nil':
      return true;
    case 'natbin':
      return b.k === 'natbin' && a.op === b.op && exprStructEq(a.a, b.a) && exprStructEq(a.b, b.b);
    case 'natun':
      return b.k === 'natun' && a.op === b.op && exprStructEq(a.a, b.a);
    case 'u32bin':
      return b.k === 'u32bin' && a.op === b.op && exprStructEq(a.a, b.a) && exprStructEq(a.b, b.b);
    case 'u32un':
      return b.k === 'u32un' && a.op === b.op && exprStructEq(a.a, b.a);
    case 'u32shift':
      return b.k === 'u32shift' && a.op === b.op && exprStructEq(a.a, b.a) && exprStructEq(a.b, b.b);
    case 'u32tonat':
      return b.k === 'u32tonat' && a.op === b.op && exprStructEq(a.a, b.a);
    case 'u32fromnat':
    case 'booltonat':
      return (b.k === 'u32fromnat' || b.k === 'booltonat') && exprStructEq(a.a, b.a);
    case 'cmp':
      return b.k === 'cmp' && a.op === b.op && a.ty === b.ty && exprStructEq(a.a, b.a) && exprStructEq(a.b, b.b);
    default:
      return false;
  }
}

export function natPowerOfTwoLog(v: number): number | null {
  if (!Number.isSafeInteger(v) || v < 1 || v > MAX_SAFE_NAT) return null;
  const k = Math.round(Math.log2(v));
  return k >= 0 && k < 48 && 2 ** k === v ? k : null;
}

export function countVarReadsInStmt(s: Stmt | undefined, target: string): number {
  if (s === undefined) return 0;
  switch (s.k) {
    case 'ret':
      return countRawVarUsesExpr(s.e, target);
    case 'let':
      return countRawVarUsesExpr(s.e, target) + (s.n === target ? 0 : countVarReadsInStmt(s.body, target));
    case 'unreachable':
      return 0;
    case 'match': {
      let total = s.scrut === target ? 1 : 0;
      for (const a of s.arms) {
        if (!a.binds.some((b) => b.n === target)) total += countVarReadsInStmt(a.body, target);
      }
      if (s.dflt !== null) total += countVarReadsInStmt(s.dflt, target);
      return total;
    }
  }
}

export function stmtNodeCount(s: Stmt | undefined): number {
  if (s === undefined) return 0;
  switch (s.k) {
    case 'ret':
    case 'unreachable':
      return 1;
    case 'let':
      return 1 + stmtNodeCount(s.body);
    case 'match':
      return 1 + s.arms.reduce((acc, a) => acc + stmtNodeCount(a.body), 0) + stmtNodeCount(s.dflt ?? undefined);
  }
}

export function substAndAlphaStmt(s: Stmt, subst: ReadonlyMap<string, Expr>, uid: { n: number }): Stmt {
  switch (s.k) {
    case 'ret':
      return { k: 'ret', e: substExpr(s.e, subst) };
    case 'unreachable':
      return s;
    case 'let': {
      const e = substExpr(s.e, subst);
      const fresh = `${s.n}_m${uid.n++}`;
      const next = new Map(subst);
      next.set(s.n, { k: 'var', n: fresh, ty: s.ty });
      return { k: 'let', n: fresh, ty: s.ty, e, body: substAndAlphaStmt(s.body, next, uid) };
    }
    case 'match': {
      const scrutSub = subst.get(s.scrut);
      let scrutName = s.scrut;
      let wrapLet: { n: string; ty: Ty; e: Expr } | null = null;
      if (scrutSub !== undefined) {
        if (scrutSub.k === 'var') scrutName = scrutSub.n;
        else {
          scrutName = `__ms_${uid.n++}`;
          wrapLet = { n: scrutName, ty: s.ty, e: scrutSub };
        }
      }
      const arms = s.arms.map((a) => {
        const next = new Map(subst);
        const binds = a.binds.map((b) => {
          const fresh = `${b.n}_m${uid.n++}`;
          next.set(b.n, { k: 'var', n: fresh, ty: b.ty });
          return { n: fresh, ty: b.ty };
        });
        return { ...a, binds, body: substAndAlphaStmt(a.body, next, uid) };
      });
      const dflt = s.dflt !== null ? substAndAlphaStmt(s.dflt, subst, uid) : null;
      const mStmt: Stmt = { k: 'match', scrut: scrutName, ty: s.ty, arms, dflt };
      return wrapLet !== null ? { k: 'let', n: wrapLet.n, ty: wrapLet.ty, e: wrapLet.e, body: mStmt } : mStmt;
    }
  }
}

export function powerOfTwoShiftU32(v0: number): number | null {
  const v = v0 >>> 0;
  if (v === 0) return null;
  const shift = 31 - Math.clz32(v);
  return (1 << shift) >>> 0 === v ? shift : null;
}

export function countRawVarUsesExpr(root: Expr, target: string): number {
  let total = 0;
  const stack: Expr[] = [root];
  while (stack.length > 0) {
    const cur = stack.pop();
    if (cur === undefined) continue;
    if (cur.k === 'var') {
      if (cur.n === target) total += 1;
      continue;
    }
    for (const ch of children(cur)) stack.push(ch);
  }
  return total;
}

export function tsRel(op: Rel): string {
  if (op === '==') return '===';
  if (op === '!=') return '!==';
  return op;
}

export function calls(s: Stmt): string[] {
  const ex = (e: Expr): string[] => [...(e.k === 'call' ? [e.f] : []), ...children(e).flatMap(ex)];
  switch (s.k) {
    case 'ret':
      return ex(s.e);
    case 'let':
      return [...ex(s.e), ...calls(s.body)];
    case 'unreachable':
      return [];
    case 'match':
      return [...s.arms.flatMap((a) => calls(a.body)), ...(s.dflt ? calls(s.dflt) : [])];
  }
}

export function exprDirectCalls(e: Expr): string[] {
  return [...(e.k === 'call' ? [e.f] : []), ...children(e).flatMap(exprDirectCalls)];
}

export function lawReachedFns(law: Law, fns: ReadonlyMap<string, Fn>): string[] {
  const reached = new Set<string>();
  const todo = [
    ...law.hyps.flatMap((h) => [...exprDirectCalls(h.a), ...exprDirectCalls(h.b)]),
    ...exprDirectCalls(law.a),
    ...exprDirectCalls(law.b),
  ];
  while (todo.length > 0) {
    const k = todo.pop();
    if (k === undefined || reached.has(k)) continue;
    const f = fns.get(k);
    if (f === undefined) continue;
    reached.add(k);
    for (const c of calls(f.body)) if (!reached.has(c)) todo.push(c);
  }
  return [...reached].sort();
}

export function rtId(base: string): string {
  if (!compilerState.userFnIds.has(base)) return base;
  let cand = `__bend_${base}`;
  while (compilerState.userFnIds.has(cand)) cand = `_${cand}`;
  return cand;
}

export function tyHasRecAdt(t: Ty): boolean {
  switch (t.k) {
    case 'nat':
    case 'u32':
    case 'bool':
      return false;
    case 'list':
      return tyHasRecAdt(t.el);
    case 'adt':
      return compilerState.recursiveAdts.has(tyName(t)) || t.args.some(tyHasRecAdt);
  }
}

export type Val =
  | { ctor: string; ty: AdtTy; args: Val[] }
  | { nat: number }
  | { u32: number }
  | { bool: boolean }
  | { list: Val[]; el: Ty };

// the same canonical text every target's show_* prints, for counterexample args
export function showVal(v: Val): string {
  if ('nat' in v) return String(v.nat);
  if ('u32' in v) return String(v.u32 >>> 0);
  if ('bool' in v) return String(v.bool);
  if ('list' in v) return `[${v.list.map(showVal).join(',')}]`;
  return v.args.length === 0 ? v.ctor : `${v.ctor}(${v.args.map(showVal).join(',')})`;
}

export function valExpr(v: Val): Expr {
  if ('nat' in v) return { k: 'nat', v: v.nat };
  if ('u32' in v) return { k: 'u32', v: v.u32 >>> 0 };
  if ('bool' in v) return { k: 'bool', v: v.bool };
  if ('list' in v) {
    let e: Expr = { k: 'nil', el: v.el };
    for (const x of [...v.list].reverse()) e = { k: 'cons', el: v.el, h: valExpr(x), t: e };
    return e;
  }
  return { k: 'ctor', ty: v.ty, ctor: v.ctor, args: v.args.map(valExpr) };
}

// ---- targets -------------------------------------------------------------------

export type CompiledMachine = {
  name: string;
  init: Fn;
  step: Fn;
  handled: Fn | null;
  stateTy: Ty;
  inputTy: Ty;
  inputs: Val[];
};

export type Program = {
  fns: Fn[];
  laws: Law[];
  machines: CompiledMachine[];
  adts: AdtTy[];
  lists: Ty[];
  cases: Map<string, Val[][]>;
  props: number;
  propLen: number;
  natOps: Set<NatBinOp | NatUnOp>;
  u32Ops: Set<U32Op>;
  hasU32: boolean;
};

// Seeded generators, the same splitmix64 stream in every target, so the
// property run is a second differential: equal seeds give equal inputs.
export const MIX = { inc: '0x9E3779B97F4A7C15', m1: '0xBF58476D1CE4E5B9', m2: '0x94D049BB133111EB' };

export function genTys(p: Program): Ty[] {
  return [NAT, ...(p.hasU32 ? [U32] : []), BOOL, ...p.lists, ...p.adts];
}

export function seedOf(lawIndex: number): string {
  return String(1000003 * (lawIndex + 1));
}

export function collectU32Ops(p: Pick<Program, 'fns' | 'laws'>): Set<U32Op> {
  const ops = new Set<U32Op>();
  const walkExpr = (e: Expr): void => {
    if (e.k === 'u32bin') ops.add(e.op);
    else if (e.k === 'u32un') ops.add(e.op);
    else if (e.k === 'u32shift') ops.add(e.op);
    else if (e.k === 'u32tonat') ops.add(e.op);
    else if (e.k === 'u32fromnat') ops.add('from_nat');
    for (const c of children(e)) walkExpr(c);
  };
  const walkStmt = (s: Stmt): void => {
    switch (s.k) {
      case 'ret':
        walkExpr(s.e);
        break;
      case 'let':
        walkExpr(s.e);
        walkStmt(s.body);
        break;
      case 'unreachable':
        break;
      case 'match':
        for (const a of s.arms) walkStmt(a.body);
        if (s.dflt !== null) walkStmt(s.dflt);
        break;
    }
  };
  for (const f of p.fns) walkStmt(f.body);
  for (const l of p.laws) {
    for (const h of l.hyps) {
      walkExpr(h.a);
      walkExpr(h.b);
    }
    walkExpr(l.a);
    walkExpr(l.b);
  }
  return ops;
}

export function collectNatOps(p: Pick<Program, 'fns' | 'laws'>): Set<NatBinOp | NatUnOp> {
  const ops = new Set<NatBinOp | NatUnOp>();
  const walkExpr = (e: Expr): void => {
    if (e.k === 'natbin') ops.add(e.op);
    else if (e.k === 'natun') ops.add(e.op);
    for (const c of children(e)) walkExpr(c);
  };
  const walkStmt = (s: Stmt): void => {
    switch (s.k) {
      case 'ret':
        walkExpr(s.e);
        break;
      case 'let':
        walkExpr(s.e);
        walkStmt(s.body);
        break;
      case 'unreachable':
        break;
      case 'match':
        for (const a of s.arms) walkStmt(a.body);
        if (s.dflt !== null) walkStmt(s.dflt);
        break;
    }
  };
  for (const f of p.fns) walkStmt(f.body);
  for (const l of p.laws) {
    for (const h of l.hyps) {
      walkExpr(h.a);
      walkExpr(h.b);
    }
    walkExpr(l.a);
    walkExpr(l.b);
  }
  return ops;
}

// ---------- Rust

export type TcoCtx = {
  name: string;
  params: readonly { name: string; rawName: string; ty: Ty }[];
  trmcElTy?: string;
  recordTrmc?: RecordTrmcSpec;
  optionTrmc?: OptionTrmcSpec;
  rightFold?: RightFoldSpec;
  recordRetTy?: string;
};

export function exprNodeCount(e: Expr): number {
  let total = 1;
  for (const ch of children(e)) total += exprNodeCount(ch);
  return total;
}

export function exprStructEqGeneral(a: Expr, b: Expr): boolean {
  if (exprStructEq(a, b)) return true;
  if (a.k !== b.k) return false;
  if (a.k === 'cons' && b.k === 'cons') {
    return sameTy(a.el, b.el) && exprStructEqGeneral(a.h, b.h) && exprStructEqGeneral(a.t, b.t);
  }
  if (a.k === 'append' && b.k === 'append') {
    return sameTy(a.el, b.el) && exprStructEqGeneral(a.a, b.a) && exprStructEqGeneral(a.b, b.b);
  }
  if (a.k === 'ctor' && b.k === 'ctor') {
    if (a.ctor !== b.ctor || !sameTy(a.ty, b.ty) || a.args.length !== b.args.length) return false;
    for (let i = 0; i < a.args.length; i++) {
      const ai = a.args[i];
      const bi = b.args[i];
      if (ai === undefined || bi === undefined || !exprStructEqGeneral(ai, bi)) return false;
    }
    return true;
  }
  if (a.k === 'call' && b.k === 'call') {
    if (a.f !== b.f || a.args.length !== b.args.length) return false;
    for (let i = 0; i < a.args.length; i++) {
      const ai = a.args[i];
      const bi = b.args[i];
      if (ai === undefined || bi === undefined || !exprStructEqGeneral(ai, bi)) return false;
    }
    return true;
  }
  return false;
}

export function stmtStructEq(a: Stmt, b: Stmt): boolean {
  if (a.k !== b.k) return false;
  switch (a.k) {
    case 'unreachable':
      return true;
    case 'ret':
      return b.k === 'ret' && exprStructEqGeneral(a.e, b.e);
    case 'let':
      return (
        b.k === 'let' &&
        a.n === b.n &&
        sameTy(a.ty, b.ty) &&
        exprStructEqGeneral(a.e, b.e) &&
        stmtStructEq(a.body, b.body)
      );
    case 'match':
      return (
        b.k === 'match' &&
        a.scrut === b.scrut &&
        sameTy(a.ty, b.ty) &&
        a.arms.length === b.arms.length &&
        a.arms.every((arm, idx) => {
          const other = b.arms[idx];
          return (
            other !== undefined &&
            arm.ctor === other.ctor &&
            arm.binds.length === other.binds.length &&
            arm.binds.every((bd, bi) => other.binds[bi]?.n === bd.n) &&
            stmtStructEq(arm.body, other.body)
          );
        }) &&
        ((a.dflt === null && b.dflt === null) || (a.dflt !== null && b.dflt !== null && stmtStructEq(a.dflt, b.dflt)))
      );
  }
}

const TEMP_PREFIX_UID_RE = /^__(?:rp|sp|ca|bc|it|m[alctfnzsp])_(\d+)(?:_|$)/;
const TEMP_SUFFIX_UID_RE = /_m(\d+)$/;

export function nextTempUidForFn(f: Fn): number {
  let max = -1;
  const checkName = (name: string): void => {
    const mp = TEMP_PREFIX_UID_RE.exec(name);
    if (mp?.[1] !== undefined) {
      const idx = Number.parseInt(mp[1], 10);
      if (idx > max) max = idx;
    }
    const ms = TEMP_SUFFIX_UID_RE.exec(name);
    if (ms?.[1] !== undefined) {
      const idx = Number.parseInt(ms[1], 10);
      if (idx > max) max = idx;
    }
  };
  for (const param of f.params) checkName(param.name);
  const walkExpr = (e: Expr): void => {
    if (e.k === 'var') checkName(e.n);
    for (const c of children(e)) walkExpr(c);
  };
  const walkStmt = (st: Stmt): void => {
    switch (st.k) {
      case 'unreachable':
        return;
      case 'ret':
        walkExpr(st.e);
        return;
      case 'let':
        checkName(st.n);
        walkExpr(st.e);
        walkStmt(st.body);
        return;
      case 'match':
        checkName(st.scrut);
        for (const a of st.arms) {
          for (const b of a.binds) checkName(b.n);
          walkStmt(a.body);
        }
        if (st.dflt !== null) walkStmt(st.dflt);
        return;
    }
  };
  walkStmt(f.body);
  return max + 1;
}

export interface AdtMatchCollapsePlan<TCtor extends { readonly name: string }> {
  readonly explicitCtors: readonly TCtor[];
  readonly majorityStmt: Stmt;
  readonly majorityCount: number;
}

export function analyzeAdtMatchCollapse<TCtor extends { readonly name: string }>(
  s: Stmt & { readonly k: 'match' },
  ctors: readonly TCtor[],
): AdtMatchCollapsePlan<TCtor> | null {
  if (ctors.length < 3) return null;
  const armByName = new Map(s.arms.map((a) => [a.ctor, a]));
  const groups: { stmt: Stmt; ctors: TCtor[] }[] = [];
  for (const c of ctors) {
    const a = armByName.get(c.name);
    const eff = a !== undefined ? a.body : s.dflt;
    if (eff === null || eff.k === 'unreachable') continue;
    if (a !== undefined && a.binds.some((b) => stmtReadsVar(a.body, b.n))) continue;
    let placed = false;
    for (const g of groups) {
      if (stmtStructEq(g.stmt, eff)) {
        g.ctors.push(c);
        placed = true;
        break;
      }
    }
    if (!placed) {
      groups.push({ stmt: eff, ctors: [c] });
    }
  }
  let best: { stmt: Stmt; ctors: TCtor[] } | undefined;
  for (const g of groups) {
    if (g.ctors.length >= 2 && (best === undefined || g.ctors.length > best.ctors.length)) {
      best = g;
    }
  }
  if (best === undefined) return null;
  const majNames = new Set(best.ctors.map((c) => c.name));
  const explicitCtors = ctors.filter((c) => !majNames.has(c.name));
  return {
    explicitCtors,
    majorityStmt: best.stmt,
    majorityCount: best.ctors.length,
  };
}
