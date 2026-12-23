import type { CheckFree, Immutable, NoThrow, Steady } from '@smoothbricks/aspects';
// Canonical Bend IR types, shared compiler session state, and pure AST queries/rewrites.
import * as Bend from '../../../vendor/bend2/bend.js';
import type { CU32Op } from '../../c-emit.js';

export type H = Bend.HTerm;

export const BEND_REVISION = '38103b3d46425026eff2d16bef93684967bee992';

// ---- types -----------------------------------------------------------------

export type AdtTy = { k: 'adt'; name: string; args: Ty[] };
export type Ty = { k: 'nat' } | { k: 'u32' } | { k: 'bool' } | { k: 'list'; el: Ty } | AdtTy;

export const NAT: Immutable<{ readonly k: 'nat' }> = { k: 'nat' };
export const U32: Immutable<{ readonly k: 'u32' }> = { k: 'u32' };
export const BOOL: Immutable<{ readonly k: 'bool' }> = { k: 'bool' };

export function id(k: string): string {
  const out = k.replace(/[^A-Za-z0-9_]/g, '_');
  if (/^[0-9]/.test(out)) {
    refuse(`emitted identifier for ${k} (${out}) starts with a digit`);
  }
  return out;
}

/** @checkfree */
export function sameTy(a: Ty, b: Ty): NoThrow<CheckFree<Steady<boolean>>> {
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

/** @checkfree */
export function showRawTy(t: Ty): NoThrow<CheckFree<string>> {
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
export type RightFoldInvariantArg = { readonly argIdx: number; readonly paramIdx: number; readonly paramName: string };
export type RightFoldSpec =
  | {
      readonly k: 'call';
      readonly stepFn: string;
      readonly totalArity: number;
      readonly recIdx: number;
      readonly captured: readonly RightFoldCapturedArg[];
      readonly invariantArgs?: readonly RightFoldInvariantArg[];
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
  additiveAcc?: { name: string; rawName: string; ty: Ty; init?: number; initExpr?: Expr };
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
