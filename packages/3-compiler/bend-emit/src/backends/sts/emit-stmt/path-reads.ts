// Path-maximum variable read and U32 coercion analysis for STS/TS field demand-inlining.
import { children, type Expr, type Stmt, stmtReadsVar } from '../../../phases/ir.js';
import { expandStsInlineCall, type StsEmitCtx, type StsNatRepr } from '../../../phases/sts-analysis.js';

export function stmtBindsVarName(s: Stmt, target: string): boolean {
  switch (s.k) {
    case 'unreachable':
    case 'ret':
      return false;
    case 'let':
      return s.n === target || stmtBindsVarName(s.body, target);
    case 'match':
      return (
        s.arms.some((a) => a.binds.some((b) => b.n === target) || stmtBindsVarName(a.body, target)) ||
        (s.dflt !== null && stmtBindsVarName(s.dflt, target))
      );
  }
}

export function maxPathExpandedVarReads(s: Stmt, varName: string, condRules: StsEmitCtx['condRules']): number {
  const exprReads = (e: Expr): number => {
    const inlined = expandStsInlineCall(e, condRules);
    if (inlined !== null) {
      return exprReads(inlined.cond) + Math.max(exprReads(inlined.trueExpr), exprReads(inlined.falseExpr));
    }
    if (e.k === 'var') return e.n === varName ? 1 : 0;
    if ((e.k === 'natbin' || e.k === 'u32bin') && (e.op === 'min' || e.op === 'max' || e.op === 'sub')) {
      return exprReads(e.a) * 2 + exprReads(e.b) * 2;
    }
    if ((e.k === 'natbin' || e.k === 'u32bin') && (e.op === 'div' || e.op === 'mod')) {
      return exprReads(e.a) + exprReads(e.b) * 2;
    }
    if (e.k === 'natun' && e.op === 'log2') {
      return exprReads(e.a) * 2;
    }
    let sum = 0;
    for (const ch of children(e)) sum += exprReads(ch);
    return sum;
  };
  const stmtReads = (st: Stmt): number => {
    switch (st.k) {
      case 'unreachable':
        return 0;
      case 'ret':
        return exprReads(st.e);
      case 'let':
        return exprReads(st.e) + (st.n === varName ? 0 : stmtReads(st.body));
      case 'match': {
        let scrutReads = st.scrut === varName ? 1 : 0;
        if (st.scrut === varName && st.ty.k === 'nat') {
          if (st.arms.some((a) => a.ctor === 'Succ' && a.binds[0] !== undefined && stmtReadsVar(a.body, a.binds[0].n)))
            scrutReads = 2;
        }
        let maxArm = st.dflt !== null ? stmtReads(st.dflt) : 0;
        for (const a of st.arms) {
          if (!a.binds.some((b) => b.n === varName)) {
            const r = stmtReads(a.body);
            if (r > maxArm) maxArm = r;
          }
        }
        return scrutReads + maxArm;
      }
    }
  };
  return stmtReads(s);
}

export function maxPathU32Coercions(
  s: Stmt,
  varName: string,
  natRepr: StsNatRepr,
  condRules: StsEmitCtx['condRules'],
): number {
  const exprCoercions = (e: Expr, inU32Op: boolean): number => {
    const inlined = expandStsInlineCall(e, condRules);
    if (inlined !== null) {
      return (
        exprCoercions(inlined.cond, false) +
        Math.max(exprCoercions(inlined.trueExpr, inU32Op), exprCoercions(inlined.falseExpr, inU32Op))
      );
    }
    if (e.k === 'var') {
      return e.n === varName && inU32Op ? 1 : 0;
    }
    const dupTernary =
      (e.k === 'natbin' && natRepr === 'u32' && (e.op === 'min' || e.op === 'max' || e.op === 'sub')) ||
      (e.k === 'u32bin' && (e.op === 'min' || e.op === 'max'));
    if (dupTernary) {
      return exprCoercions(e.a, true) * 2 + exprCoercions(e.b, true) * 2;
    }
    const childInU32 =
      e.k === 'u32bin' ||
      e.k === 'u32un' ||
      e.k === 'u32shift' ||
      (e.k === 'u32tonat' && e.op === 'to_nat') ||
      e.k === 'u32fromnat' ||
      (e.k === 'cmp' && (e.ty === 'u32' || natRepr === 'u32')) ||
      ((e.k === 'natbin' || e.k === 'natun') && natRepr === 'u32');
    let sum = 0;
    for (const ch of children(e)) sum += exprCoercions(ch, childInU32);
    return sum;
  };
  const stmtCoercions = (st: Stmt): number => {
    switch (st.k) {
      case 'ret':
        return exprCoercions(st.e, false);
      case 'let':
        return exprCoercions(st.e, false) + (st.n === varName ? 0 : stmtCoercions(st.body));
      case 'unreachable':
        return 0;
      case 'match': {
        let scrutCost = 0;
        if (st.scrut === varName && st.ty.k === 'nat' && natRepr === 'u32') {
          for (const a of st.arms) {
            if (a.ctor === 'Succ' && a.binds[0] !== undefined) {
              scrutCost = 1;
              break;
            }
          }
        }
        let maxArm = st.dflt !== null ? stmtCoercions(st.dflt) : 0;
        for (const a of st.arms) {
          if (!a.binds.some((b) => b.n === varName)) {
            const c = stmtCoercions(a.body);
            if (c > maxArm) maxArm = c;
          }
        }
        return scrutCost + maxArm;
      }
    }
  };
  return stmtCoercions(s);
}
