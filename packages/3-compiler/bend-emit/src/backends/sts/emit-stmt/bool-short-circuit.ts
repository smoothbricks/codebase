// Boolean short-circuit (`&&` / `||` / `!`) return collapse and path-maximum field-read analysis for STS/TS.
import type { CheckFree } from '@smoothbricks/aspects';
import { children, type Expr, type Stmt, stmtReadsVar } from '../../../phases/ir.js';
import { expandStsInlineCall, type StsEmitCtx, type StsNatRepr } from '../../../phases/sts-analysis.js';

/** @checkfree */
function stripOuterParens(raw: string): CheckFree<string> {
  let s = raw.trim();
  while (s.startsWith('(') && s.endsWith(')')) {
    let depth = 0;
    let inQuote: string | null = null;
    let wrapsAll = true;
    for (let i = 0; i < s.length; i++) {
      const ch = s[i];
      if (inQuote !== null) {
        if (ch === '\\') i++;
        else if (ch === inQuote) inQuote = null;
        continue;
      }
      if (ch === '"' || ch === "'") {
        inQuote = ch;
      } else if (ch === '(' || ch === '[' || ch === '{') {
        depth++;
      } else if (ch === ')' || ch === ']' || ch === '}') {
        depth--;
        if (depth === 0 && i < s.length - 1) {
          wrapsAll = false;
          break;
        }
      }
    }
    if (!wrapsAll || depth !== 0) break;
    s = s.slice(1, -1).trim();
  }
  return s;
}

interface TopLevelScan {
  readonly hasSpacesOutside: boolean;
  readonly hasAnd: boolean;
  readonly hasOr: boolean;
  readonly hasTernary: boolean;
  readonly eqSplit: { readonly lhs: string; readonly op: '===' | '!=='; readonly rhs: string } | null;
}

/** @checkfree */
function scanTopLevel(s: string): CheckFree<TopLevelScan> {
  let depth = 0;
  let inQuote: string | null = null;
  let hasSpacesOutside = false;
  let hasAnd = false;
  let hasOr = false;
  let hasTernary = false;
  let hasOtherOp = false;
  let eqPos = -1;
  let eqOp: '===' | '!==' | null = null;
  let eqCount = 0;

  for (let i = 0; i < s.length; i++) {
    const ch = s[i];
    if (inQuote !== null) {
      if (ch === '\\') i++;
      else if (ch === inQuote) inQuote = null;
      continue;
    }
    if (ch === '"' || ch === "'") {
      inQuote = ch;
      continue;
    }
    if (ch === '(' || ch === '[' || ch === '{') {
      depth++;
      continue;
    }
    if (ch === ')' || ch === ']' || ch === '}') {
      depth--;
      continue;
    }
    if (depth !== 0) continue;
    if (ch === ' ' || ch === '\t') {
      hasSpacesOutside = true;
      continue;
    }
    if (s.startsWith('&&', i)) {
      hasAnd = true;
      i++;
    } else if (s.startsWith('||', i)) {
      hasOr = true;
      i++;
    } else if (ch === '?' && s[i + 1] !== '.' && s[i + 1] !== '?') {
      hasTernary = true;
    } else if (s.startsWith('===', i) || s.startsWith('!==', i)) {
      eqOp = s.startsWith('===', i) ? '===' : '!==';
      eqPos = i;
      eqCount++;
      i += 2;
    } else if (ch === '<' || ch === '>' || ch === '&' || ch === '|' || ch === '^') {
      hasOtherOp = true;
    }
  }

  const eqSplit =
    eqCount === 1 && eqOp !== null && !hasAnd && !hasOr && !hasTernary && !hasOtherOp
      ? { lhs: s.slice(0, eqPos).trim(), op: eqOp, rhs: s.slice(eqPos + 3).trim() }
      : null;
  return { hasSpacesOutside, hasAnd, hasOr, hasTernary, eqSplit };
}

/** @checkfree */
function wrapForLogical(raw: string, parentOp: '&&' | '||'): CheckFree<string> {
  const s = stripOuterParens(raw);
  const info = scanTopLevel(s);
  if (info.hasTernary) return `(${s})`;
  if (parentOp === '&&' && info.hasOr) return `(${s})`;
  if (parentOp === '||' && info.hasAnd) return `(${s})`;
  if ((parentOp === '&&' && info.hasAnd) || (parentOp === '||' && info.hasOr)) return s;
  if (!info.hasSpacesOutside) return s;
  return `(${s})`;
}

/** @checkfree */
function negateBoolCode(raw: string): CheckFree<string> {
  const s = stripOuterParens(raw);
  if (s === 'true') return 'false';
  if (s === 'false') return 'true';
  if (s.startsWith('!')) {
    const rest = s.slice(1).trim();
    if (!scanTopLevel(rest).hasSpacesOutside) return stripOuterParens(rest);
  }
  const info = scanTopLevel(s);
  if (info.eqSplit !== null) {
    const nextOp = info.eqSplit.op === '===' ? '!==' : '===';
    return `${info.eqSplit.lhs} ${nextOp} ${info.eqSplit.rhs}`;
  }
  if (!info.hasSpacesOutside) return `!${s}`;
  return `!(${s})`;
}

function extractSingleReturnExpr(code: string): string | null {
  const trimmed = code.trim();
  if (!trimmed.startsWith('return ') || !trimmed.endsWith(';') || trimmed.includes('\n')) return null;
  const inner = trimmed.slice('return '.length, -1).trim();
  return inner.includes(';') || inner === '' ? null : inner;
}

export function tryCollapseStsBoolIfReturn(condCode: string, tCode: string, fCode: string, ind: string): string | null {
  const tExpr = extractSingleReturnExpr(tCode);
  const fExpr = extractSingleReturnExpr(fCode);
  if (tExpr === null || fExpr === null) return null;
  const tIsBoolLit = tExpr === 'true' || tExpr === 'false';
  const fIsBoolLit = fExpr === 'true' || fExpr === 'false';
  if (!tIsBoolLit && !fIsBoolLit) return null;

  if (tExpr === 'true' && fExpr === 'false') return `${ind}return ${stripOuterParens(condCode)};\n`;
  if (tExpr === 'false' && fExpr === 'true') return `${ind}return ${negateBoolCode(condCode)};\n`;
  if (tExpr === fExpr) return null;
  if (tExpr === 'true') {
    return `${ind}return ${wrapForLogical(condCode, '||')} || ${wrapForLogical(fExpr, '||')};\n`;
  }
  if (fExpr === 'false') {
    return `${ind}return ${wrapForLogical(condCode, '&&')} && ${wrapForLogical(tExpr, '&&')};\n`;
  }
  if (tExpr === 'false') {
    return `${ind}return ${wrapForLogical(negateBoolCode(condCode), '&&')} && ${wrapForLogical(fExpr, '&&')};\n`;
  }
  return `${ind}return ${wrapForLogical(negateBoolCode(condCode), '||')} || ${wrapForLogical(tExpr, '||')};\n`;
}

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
