import type { EmitTargetKind } from '../emit.js';
import { adtCtors, baseCtorsOf } from '../phases/frontend.js';
import {
  type AdtTy,
  compilerState,
  type Fn,
  id,
  type Law,
  type Param,
  refuse,
  type Ty,
  tyName,
  type Val,
} from '../phases/ir.js';

export function enumerate(t: Ty, depth: number): Val[] {
  switch (t.k) {
    case 'nat':
      return [0, 1, 2].map((n) => ({ nat: n }));
    case 'u32':
      return [0, 1, 0x7fffffff, 0x80000000, 0xffffffff].map((n) => ({ u32: n }));
    case 'bool':
      return [{ bool: false }, { bool: true }];
    case 'list': {
      // one element per constructor first, so short traces already mix every op
      const els = enumerate(t.el, depth + 1).slice(0, depth === 0 ? 4 : 2);
      const out: Val[] = [{ list: [], el: t.el }];
      let layer: Val[][] = [[]];
      for (let len = 1; len <= (depth === 0 ? compilerState.listLen : 2); len++) {
        layer = layer.flatMap((xs) => els.map((e) => [...xs, e]));
        for (const xs of layer) out.push({ list: xs, el: t.el });
      }
      return out;
    }
    case 'adt': {
      const ctors = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(tyName(t));
      const chosen = isRec && depth >= compilerState.adtDepth ? baseCtorsOf(t) : ctors;
      const perCtor = chosen.map((c) => {
        let rows: Val[][] = [[]];
        for (const f of c.fields) {
          const fv = enumerate(f.ty, depth + 1).slice(0, isRec ? 2 : 3);
          rows = rows.flatMap((r) => fv.map((v) => [...r, v]));
        }
        return rows.map((args): Val => ({ ctor: c.name, ty: t, args }));
      });
      const out: Val[] = [];
      let maxCtorRows = 0;
      for (const vs of perCtor) if (vs.length > maxCtorRows) maxCtorRows = vs.length;
      for (let i = 0; i < maxCtorRows; i++) {
        for (const vs of perCtor) {
          const v = vs[i];
          if (v !== undefined) out.push(v);
        }
      }
      return out;
    }
  }
}

export function corpus(params: Param[], cap: number): Val[][] {
  if (cap <= 0) return [];
  // The cross product is never materialised: its rows are decoded by index, the first parameter most
  // significant, so a law of several structured parameters costs `cap` rows and not their product.
  const sets = params.map((p) => enumerate(p.ty, 0));
  const total = sets.reduce((n, vs) => n * vs.length, 1);
  const pick = (index: number): Val[] => {
    const row: Val[] = [];
    let rest = index;
    for (let k = sets.length - 1; k >= 0; k--) {
      const vs = sets[k];
      const v = vs?.[rest % vs.length];
      if (vs === undefined || v === undefined) throw new Error('corpus index');
      row.unshift(v);
      rest = Math.floor(rest / vs.length);
    }
    return row;
  };
  const stride = total / cap;
  return Array.from({ length: Math.min(total, cap) }, (_, i) => pick(total <= cap ? i : Math.floor(i * stride)));
}

export function checkIdCollisions(
  fns: readonly Fn[],
  laws: readonly Law[],
  adts: readonly AdtTy[],
  targetKind: EmitTargetKind,
): void {
  const fnIds = new Map<string, string>();
  for (const f of fns) {
    const emitted = id(f.name);
    const prev = fnIds.get(emitted);
    if (prev !== undefined && prev !== f.name) {
      refuse(`emitted identifier collision: ${prev} and ${f.name} both map to ${emitted}`);
    }
    fnIds.set(emitted, f.name);
  }
  const lawIds = new Map<string, string>();
  const lawUpperIds = new Map<string, string>();
  const checkUpper = targetKind === 'rust-module' || targetKind === 'ts-module';
  for (const l of laws) {
    const emitted = id(l.name);
    const prev = lawIds.get(emitted);
    if (prev !== undefined && prev !== l.name) {
      refuse(`emitted law identifier collision: ${prev} and ${l.name} both map to law_${emitted}`);
    }
    lawIds.set(emitted, l.name);
    if (checkUpper) {
      const upper = emitted.toUpperCase();
      const prevUpper = lawUpperIds.get(upper);
      if (prevUpper !== undefined && prevUpper !== l.name) {
        refuse(`emitted law constant collision: ${prevUpper} and ${l.name} both map to SEED_${upper}`);
      }
      lawUpperIds.set(upper, l.name);
    }
  }
  for (const a of adts) {
    const an = tyName(a);
    const ctorIds = new Map<string, string>();
    for (const c of adtCtors(a)) {
      const emitted = id(c.name);
      const prev = ctorIds.get(emitted);
      if (prev !== undefined && prev !== c.name) {
        refuse(`emitted constructor identifier collision on ${an}: ${prev} and ${c.name} both map to ${emitted}`);
      }
      ctorIds.set(emitted, c.name);
    }
  }
}
