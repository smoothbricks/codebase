// Rust backend type mapping, Copy-derivation fixed-point, active rules, and TCO context descriptors.
import { adtCtors } from '../../phases/frontend.js';
import type { AdtTagPredRule, CondInlineRule, NullaryAdtEqRule } from '../../phases/interproc-superopt.js';
import {
  type AdtTy,
  compilerState,
  type Fn,
  id,
  type NatBinOp,
  rtId,
  type TcoCtx,
  type Ty,
  tyName,
} from '../../phases/ir.js';
import type { RsCowListSpec } from './cow-list-trmc.js';

export function rsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'u64';
    case 'u32':
      return 'u32';
    case 'bool':
      return 'bool';
    case 'list':
      return `Rc<List<${rsTy(t.el)}>>`;
    case 'adt': {
      const an = tyName(t);
      return compilerState.recursiveAdts.has(an) ? `Rc<${an}>` : an;
    }
  }
}

export function rsNatBin(op: NatBinOp, a: string, b: string): string {
  return `${rtId(`nat_${op}`)}(${a}, ${b})`;
}

export type RsParamRoKind = 'list' | 'adt';

export interface RsInlineRules {
  readonly conds: ReadonlyMap<string, CondInlineRule>;
  readonly tagPreds: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>;
  readonly copyAdts: ReadonlySet<string>;
  readonly roParams: ReadonlyMap<string, ReadonlySet<number>>;
  readonly roParamKinds: ReadonlyMap<string, ReadonlyMap<number, RsParamRoKind>>;
  readonly coldCloneRoParams?: ReadonlyMap<string, ReadonlySet<number>>;
  readonly cowListSpecs?: ReadonlyMap<string, RsCowListSpec>;
  readonly roWorkerFns: ReadonlySet<string>;
}

export let activeRsRules: RsInlineRules = {
  conds: new Map(),
  tagPreds: new Map(),
  nullaryEqs: new Map(),
  copyAdts: new Set(),
  roParams: new Map(),
  roParamKinds: new Map(),
  roWorkerFns: new Set(),
};

export function setActiveRsRules(rules: RsInlineRules): void {
  activeRsRules = rules;
}

export function isCopyTyWith(t: Ty, copyAdts: ReadonlySet<string>): boolean {
  if (t.k === 'nat' || t.k === 'u32' || t.k === 'bool') return true;
  if (t.k === 'list') return false;
  return copyAdts.has(tyName(t));
}

export function computeCopyAdts(adts: readonly AdtTy[]): Set<string> {
  const copySet = new Set<string>();
  for (const a of adts) {
    const an = tyName(a);
    if (!compilerState.recursiveAdts.has(an)) copySet.add(an);
  }
  let changed = true;
  while (changed) {
    changed = false;
    for (const a of adts) {
      const an = tyName(a);
      if (!copySet.has(an)) continue;
      const allFieldsCopy = adtCtors(a).every((c) => c.fields.every((fl) => isCopyTyWith(fl.ty, copySet)));
      if (!allFieldsCopy) {
        copySet.delete(an);
        changed = true;
      }
    }
  }
  return copySet;
}

export function rsIsCopyTy(t: Ty): boolean {
  return isCopyTyWith(t, activeRsRules.copyAdts);
}

export interface RsScope {
  readonly ownedVars: ReadonlySet<string>;
  readonly loopCarryParams: ReadonlySet<string>;
  readonly mutatedParams: ReadonlySet<string>;
  readonly refVars: ReadonlySet<string>;
  readonly refRoots: ReadonlyMap<string, string>;
  readonly sliceVars: ReadonlySet<string>;
  readonly extRoots: ReadonlySet<string>;
  readonly selfRoSlots: ReadonlySet<number>;
  readonly selfRefCursorSlots?: ReadonlySet<number>;
  readonly allowLoopCarryMove?: ReadonlySet<string> | 'all';
  readonly sliceLifetime: string;
}

export const EMPTY_RS_SCOPE: RsScope = {
  ownedVars: new Set(),
  loopCarryParams: new Set(),
  mutatedParams: new Set(),
  refVars: new Set(),
  refRoots: new Map(),
  sliceVars: new Set(),
  extRoots: new Set(),
  selfRoSlots: new Set(),
  sliceLifetime: '',
};

export type RsTcoCtx = TcoCtx & {
  readonly trmcElCopy?: boolean;
};

export function rsTcoCtxForFn(f: Fn): RsTcoCtx | null {
  if (f.tailRecursive) {
    const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
    return { name: f.name, params: tcoParams };
  }
  if (f.trmc === true && f.ret.k === 'list') {
    return { name: f.name, params: f.params, trmcElTy: rsTy(f.ret.el), trmcElCopy: rsIsCopyTy(f.ret.el) };
  }
  if (f.recordTrmc !== undefined) {
    return { name: f.name, params: f.params, recordTrmc: f.recordTrmc };
  }
  if (f.optionTrmc !== undefined) {
    return { name: f.name, params: f.params, optionTrmc: f.optionTrmc };
  }
  if (f.rightFold !== undefined) {
    return { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: rsTy(f.ret) };
  }
  return null;
}

export function rsZeroCloneDup(ty: Ty, refExpr: string, depth = 0): string {
  if (rsIsCopyTy(ty)) return `*(${refExpr})`;
  if (ty.k === 'list' || (ty.k === 'adt' && compilerState.recursiveAdts.has(tyName(ty)))) {
    return `Rc::clone(${refExpr})`;
  }
  if (ty.k === 'adt') {
    const n = tyName(ty);
    const cs = adtCtors(ty);
    if (cs.length === 1 && cs[0] !== undefined) {
      const c = cs[0];
      if (c.fields.length === 0) return `${n}::${id(c.name)}`;
      const binds = c.fields.map((_, i) => `__df${depth}_${i}`);
      const dups = c.fields.map((f, i) => rsZeroCloneDup(f.ty, `__df${depth}_${i}`, depth + 1));
      return `{ let ${n}::${id(c.name)}(${binds.join(', ')}) = ${refExpr}; ${n}::${id(c.name)}(${dups.join(', ')}) }`;
    }
    const arms = cs
      .map((c) => {
        if (c.fields.length === 0) return `${n}::${id(c.name)} => ${n}::${id(c.name)}`;
        const binds = c.fields.map((_, i) => `__df${depth}_${i}`);
        const dups = c.fields.map((f, i) => rsZeroCloneDup(f.ty, `__df${depth}_${i}`, depth + 1));
        return `${n}::${id(c.name)}(${binds.join(', ')}) => ${n}::${id(c.name)}(${dups.join(', ')})`;
      })
      .join(', ');
    return `match ${refExpr} { ${arms} }`;
  }
  return `*(${refExpr})`;
}
