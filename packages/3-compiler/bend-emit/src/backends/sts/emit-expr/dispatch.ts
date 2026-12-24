// Main expression code generator dispatcher for Scoped TypeScript (--sts-module) and TS (--ts-module).
import { type Expr, rtId, tsRel, tyName } from '../../../phases/ir.js';
import { evalStaticStsCond, type StsEmitCtx, stsExprMayThrow } from '../../../phases/sts-analysis.js';
import { extractStsMinMaxOperands, stsScalarCseKeyAndDeps } from '../emit-stmt/step-cse.js';
import { stsU32CmpOperand, stsU32Operand } from '../u32-expr.js';
import { stsEmitCallExpr, stsEmitConsExpr, stsEmitCtorExpr } from './adt-and-call.js';
import { stsEmitNatBinExpr, stsEmitNatCmpExpr, stsEmitNatUnExpr } from './nat-ops.js';
import { stsEmitU32BinExpr, stsEmitU32FromNatExpr, stsEmitU32ShiftExpr, stsEmitU32UnExpr } from './u32-ops.js';

export function stsU32OperandWith(e: Expr, ctx: StsEmitCtx): string {
  return stsU32Operand(e, ctx, stsExpr);
}

export function stsU32CmpOperandWith(e: Expr, ctx: StsEmitCtx): string {
  return stsU32CmpOperand(e, ctx, stsExpr);
}

export function stsExpr(e: Expr, ctx: StsEmitCtx): string {
  if (ctx.cseExprToVar !== undefined && e.k !== 'var' && e.k !== 'nat' && e.k !== 'u32' && e.k !== 'bool') {
    const cseInfo = stsScalarCseKeyAndDeps(e, ctx);
    const hit = cseInfo !== null ? ctx.cseExprToVar.get(cseInfo.key) : undefined;
    if (hit !== undefined) return ctx.u32VarMap.get(hit.varName) ?? hit.varName;
  }
  switch (e.k) {
    case 'var': {
      const resolved = ctx.varCopyMap?.get(e.n) ?? e.n;
      const baseExpr = ctx.fieldAccessMap?.get(resolved)?.expr ?? ctx.u32VarMap.get(resolved) ?? resolved;
      const nullaryAn = ctx.int32NullaryVars?.get(resolved);
      return nullaryAn !== undefined ? `__mk_${nullaryAn}(${baseExpr})` : baseExpr;
    }
    case 'nat':
      return ctx.natRepr === 'u32' ? String(e.v >>> 0) : String(e.v);
    case 'u32':
      return String(e.v >>> 0);
    case 'bool':
      return String(e.v);
    case 'booltonat':
      return `(${stsExpr(e.a, ctx)} ? 1 : 0)`;
    case 'natbin':
      return stsEmitNatBinExpr(e, ctx, stsExpr, stsU32OperandWith, stsU32CmpOperandWith);
    case 'natun':
      return stsEmitNatUnExpr(e, ctx, stsExpr, stsU32OperandWith);
    case 'u32bin':
      return stsEmitU32BinExpr(e, ctx, stsExpr, stsU32OperandWith, stsU32CmpOperandWith);
    case 'u32un':
      return stsEmitU32UnExpr(e, ctx, stsU32OperandWith);
    case 'u32shift':
      return stsEmitU32ShiftExpr(e, ctx, stsExpr, stsU32OperandWith);
    case 'u32tonat':
      if (e.op === 'to_nat') return stsU32OperandWith(e.a, ctx);
      ctx.used.u32Ops.add(e.op);
      return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)})`;
    case 'u32fromnat':
      return stsEmitU32FromNatExpr(e, ctx, stsExpr, stsU32OperandWith);
    case 'cmp': {
      const folded = evalStaticStsCond(e, ctx);
      if (folded !== null) return String(folded);
      if (ctx.isSts && (e.op === '<' || e.op === '<=' || e.op === '>' || e.op === '>=')) {
        const isCheapAtom = (x: Expr): boolean => x.k === 'var' || x.k === 'nat' || x.k === 'u32';
        if (isCheapAtom(e.a)) {
          const mmR = extractStsMinMaxOperands(e.b, ctx);
          if (mmR !== null && !stsExprMayThrow(mmR.a, ctx) && !stsExprMayThrow(mmR.b, ctx)) {
            const c1 = stsExpr({ k: 'cmp', ty: e.ty, op: e.op, a: e.a, b: mmR.a }, ctx);
            const c2 = stsExpr({ k: 'cmp', ty: e.ty, op: e.op, a: e.a, b: mmR.b }, ctx);
            const useAnd =
              ((e.op === '>' || e.op === '>=') && mmR.kind === 'max') ||
              ((e.op === '<' || e.op === '<=') && mmR.kind === 'min');
            return `(${c1} ${useAnd ? '&&' : '||'} ${c2})`;
          }
        }
        if (isCheapAtom(e.b)) {
          const mmL = extractStsMinMaxOperands(e.a, ctx);
          if (mmL !== null && !stsExprMayThrow(mmL.a, ctx) && !stsExprMayThrow(mmL.b, ctx)) {
            const c1 = stsExpr({ k: 'cmp', ty: e.ty, op: e.op, a: mmL.a, b: e.b }, ctx);
            const c2 = stsExpr({ k: 'cmp', ty: e.ty, op: e.op, a: mmL.b, b: e.b }, ctx);
            const useAnd =
              ((e.op === '<' || e.op === '<=') && mmL.kind === 'max') ||
              ((e.op === '>' || e.op === '>=') && mmL.kind === 'min');
            return `(${c1} ${useAnd ? '&&' : '||'} ${c2})`;
          }
        }
      }
      if (e.ty === 'u32' || ctx.natRepr === 'u32') {
        return `(${stsU32CmpOperandWith(e.a, ctx)} ${tsRel(e.op)} ${stsU32CmpOperandWith(e.b, ctx)})`;
      }
      return stsEmitNatCmpExpr(e, ctx, stsExpr);
    }
    case 'append': {
      const elName = tyName(e.el);
      ctx.used.appendEls.set(elName, e.el);
      return `${rtId(`list_append_${elName}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
    }
    case 'nil':
      return 'NIL';
    case 'cons':
      return stsEmitConsExpr(e, ctx, stsExpr);
    case 'ctor':
      return stsEmitCtorExpr(e, ctx, stsExpr);
    case 'call':
      return stsEmitCallExpr(e, ctx, stsExpr);
  }
}
