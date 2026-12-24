// TypeScript expression emitter and side-effect filter for unused let bindings.
import { ctorInfoFor } from '../../../phases/frontend.js';
import {
  type AdtTagPredRule,
  type CondInlineRule,
  expandCondInlineCall,
  type NullaryAdtEqRule,
} from '../../../phases/interproc-superopt.js';
import { children, type Expr, id, refuse, rtId, tsRel, type Ty, tyName } from '../../../phases/ir.js';

export function tsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'number';
    case 'u32':
      return 'number';
    case 'bool':
      return 'boolean';
    case 'list':
      return `List<${tsTy(t.el)}>`;
    case 'adt':
      return tyName(t);
  }
}

export type TsInlineRules = {
  readonly conds: ReadonlyMap<string, CondInlineRule>;
  readonly tagPreds: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>;
  readonly zeroCtors?: Map<
    string,
    {
      readonly constName: string;
      readonly adtName: string;
      readonly ctorName: string;
    }
  >;
  readonly constLists?: Map<string, { readonly constName: string; readonly elTy: Ty; readonly rhs: string }>;
};

export let activeTsRules: TsInlineRules = {
  conds: new Map(),
  tagPreds: new Map(),
  nullaryEqs: new Map(),
};

function tsClosedAtomTag(e: Expr): string | null {
  if (e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil') return e.k;
  if (e.k === 'ctor') return e.args[0] === undefined ? e.ctor : null;
  return tsClosedListTail(e);
}

function tsClosedListTail(e: Expr): string | null {
  let cur: Expr = e;
  while (cur.k === 'cons') {
    if (tsClosedAtomTag(cur.h) === null) return null;
    cur = cur.t;
  }
  return cur.k === 'nil' ? 'nil' : null;
}

export function setActiveTsRules(rules: TsInlineRules): void {
  activeTsRules = rules;
}

export function tsExpr(e: Expr): string {
  switch (e.k) {
    case 'var':
      return e.n;
    case 'nat':
      return String(e.v);
    case 'u32':
      return String(e.v >>> 0);
    case 'bool':
      return String(e.v);
    case 'natbin':
      return `${rtId(`nat_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'natun':
      return `${rtId(`nat_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32bin':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'u32un':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32shift':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'u32tonat':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32fromnat':
      return `${rtId('u32_from_nat')}(${tsExpr(e.a)})`;
    case 'booltonat':
      return `(${tsExpr(e.a)} ? 1 : 0)`;
    case 'cmp':
      return e.ty === 'u32'
        ? `(((${tsExpr(e.a)}) >>> 0) ${tsRel(e.op)} ((${tsExpr(e.b)}) >>> 0))`
        : `(${tsExpr(e.a)} ${tsRel(e.op)} ${tsExpr(e.b)})`;
    case 'append':
      return `${rtId('list_append')}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'nil':
      return 'NIL';
    case 'cons': {
      const hCode = tsExpr(e.h);
      const tCode = tsExpr(e.t);
      const rhs = `{ $: "Con", head: ${hCode}, tail: ${tCode} } as const`;
      if (activeTsRules.constLists !== undefined && tsClosedListTail(e) !== null) {
        const key = `${tsTy(e.el)}::${rhs}`;
        let entry = activeTsRules.constLists.get(key);
        if (entry === undefined) {
          entry = {
            constName: `__L${activeTsRules.constLists.size}`,
            elTy: e.el,
            rhs,
          };
          activeTsRules.constLists.set(key, entry);
        }
        return entry.constName;
      }
      return rhs;
    }
    case 'ctor': {
      const info = ctorInfoFor(e.ctor, e.ty);
      if (info.fields.length === 0 && activeTsRules.zeroCtors !== undefined) {
        const an = tyName(e.ty);
        const key = `${an}::${e.ctor}`;
        let entry = activeTsRules.zeroCtors.get(key);
        if (entry === undefined) {
          entry = {
            constName: `__C_${an}_${id(e.ctor)}`,
            adtName: an,
            ctorName: e.ctor,
          };
          activeTsRules.zeroCtors.set(key, entry);
        }
        return entry.constName;
      }
      return `{ $: "${e.ctor}"${info.fields.map((f, i) => `, ${f.name}: ${tsExpr(e.args[i] ?? refuse('missing field'))}`).join('')} } as const`;
    }
    case 'call': {
      const eqRule = activeTsRules.nullaryEqs.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhs = e.args[eqRule.lhsIdx];
        const rhs = e.args[eqRule.rhsIdx];
        if (lhs !== undefined && rhs !== undefined) {
          const op = eqRule.invert ? '!==' : '===';
          return `((${tsExpr(lhs)}).$ ${op} (${tsExpr(rhs)}).$)`;
        }
      }
      const tpRule = activeTsRules.tagPreds.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        const op = tpRule.invert ? '!==' : '===';
        return `((${tsExpr(e.args[0])}).$ ${op} ${JSON.stringify(tpRule.targetCtor)})`;
      }
      const exp = expandCondInlineCall(e, activeTsRules.conds);
      if (exp !== null) {
        const cCode = tsExpr(exp.cond);
        if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
          if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
          if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
          return String(exp.trueExpr.v);
        }
        if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
          return `(${cCode} && ${tsExpr(exp.trueExpr)})`;
        }
        if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
          return `(${cCode} || ${tsExpr(exp.falseExpr)})`;
        }
        if (exp.falseExpr.k === 'bool' && exp.falseExpr.v) {
          return `((!${cCode}) || ${tsExpr(exp.trueExpr)})`;
        }
        if (exp.trueExpr.k === 'bool' && !exp.trueExpr.v) {
          return `((!${cCode}) && ${tsExpr(exp.falseExpr)})`;
        }
      }
      return `${id(e.f)}(${e.args.map(tsExpr).join(', ')})`;
    }
  }
}

/**
 * Emits only potentially-throwing subexpressions of an unused `let` binding as safe `void (...);`
 * statements, peeling pure constructors/lists/variables so dead `{ $: "Foo", ... } as const`
 * literals never appear as invalid JS block statements or keep dead destructured fields alive.
 */
export function emitTsUnusedExprEffects(e: Expr, ind: string): string {
  switch (e.k) {
    case 'var':
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return '';
    case 'natbin':
      if (e.op === 'add' || e.op === 'mul' || e.op === 'shl' || e.op === 'pow' || e.op === 'geom') {
        return `${ind}void (${tsExpr(e)});\n`;
      }
      return emitTsUnusedExprEffects(e.a, ind) + emitTsUnusedExprEffects(e.b, ind);
    case 'natun':
      if (e.op === 'double' || e.op === 'tri' || e.op === 'sum_sq' || e.op === 'tetra') {
        return `${ind}void (${tsExpr(e)});\n`;
      }
      return emitTsUnusedExprEffects(e.a, ind);
    case 'call': {
      if (activeTsRules.nullaryEqs.has(e.f) || activeTsRules.tagPreds.has(e.f)) {
        return e.args.map((a) => emitTsUnusedExprEffects(a, ind)).join('');
      }
      const exp = expandCondInlineCall(e, activeTsRules.conds);
      if (exp !== null) {
        const condFx = emitTsUnusedExprEffects(exp.cond, ind);
        const tFx = emitTsUnusedExprEffects(exp.trueExpr, '');
        const fFx = emitTsUnusedExprEffects(exp.falseExpr, '');
        if (tFx === '' && fFx === '') return condFx;
        return `${ind}void (${tsExpr(e)});\n`;
      }
      return `${ind}void (${tsExpr(e)});\n`;
    }
    default:
      return children(e)
        .map((c) => emitTsUnusedExprEffects(c, ind))
        .join('');
  }
}
