// Boolean short-circuit (`&&` / `||` / `!`) and 2-leaf pure decision-DAG ternary return collapse for STS/TS.
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
import { tryCollapseSameCtorObjReturn } from './obj-return-mux.js';

export { maxPathExpandedVarReads, maxPathU32Coercions, stmtBindsVarName } from './path-reads.js';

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

interface TernarySplit extends Acyclic {
  readonly cond: string;
  readonly yes: string;
  readonly no: string;
}

interface TopLevelScan extends Acyclic {
  readonly hasSpacesOutside: boolean;
  readonly hasAnd: boolean;
  readonly hasOr: boolean;
  readonly hasTernary: boolean;
  readonly eqSplit: { readonly lhs: string; readonly op: '===' | '!=='; readonly rhs: string } | null;
  readonly ternarySplit: TernarySplit | null;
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
  let qPos = -1;
  let colonPos = -1;
  let nestedQ = 0;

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
      if (qPos === -1) qPos = i;
      else nestedQ++;
    } else if (ch === ':' && qPos !== -1) {
      if (nestedQ > 0) nestedQ--;
      else if (colonPos === -1) colonPos = i;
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
  const ternarySplit =
    qPos > 0 && colonPos > qPos
      ? {
          cond: stripOuterParens(s.slice(0, qPos)),
          yes: stripOuterParens(s.slice(qPos + 1, colonPos)),
          no: stripOuterParens(s.slice(colonPos + 1)),
        }
      : null;
  return { hasSpacesOutside, hasAnd, hasOr, hasTernary, eqSplit, ternarySplit };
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

function isPureReturnLeafAtom(raw: string): boolean {
  const s = stripOuterParens(raw);
  return (
    /^[A-Za-z_$][A-Za-z0-9_$]*(?:\.[A-Za-z_$][A-Za-z0-9_$]*)*$/.test(s) ||
    /^(?:\d+|true|false|"[^"\\]*"|'[^'\\]*')$/.test(s)
  );
}

function combineDisj(a: string, b: string): string {
  const sa = stripOuterParens(a);
  const sb = stripOuterParens(b);
  if (sa === 'true' || sb === 'true') return 'true';
  if (sa === 'false') return sb;
  if (sb === 'false' || sa === sb) return sa;
  const na = stripOuterParens(negateBoolCode(sa));
  if (sb === na || sa === stripOuterParens(negateBoolCode(sb))) return 'true';
  const wNaConj = wrapForLogical(na, '&&');
  if (sb.startsWith(`${wNaConj} && `)) return combineDisj(sa, sb.slice(wNaConj.length + 4));
  const wSaDisj = wrapForLogical(sa, '||');
  if (sb.startsWith(`${wSaDisj} || `)) return sb;
  return `${wSaDisj} || ${wrapForLogical(sb, '||')}`;
}

function combineConj(a: string, b: string): string {
  const sa = stripOuterParens(a);
  const sb = stripOuterParens(b);
  if (sa === 'false' || sb === 'false') return 'false';
  if (sa === 'true') return sb;
  if (sb === 'true' || sa === sb) return sa;
  const na = stripOuterParens(negateBoolCode(sa));
  if (sb === na || sa === stripOuterParens(negateBoolCode(sb))) return 'false';
  const wNaDisj = wrapForLogical(na, '||');
  if (sb.startsWith(`${wNaDisj} || `)) return combineConj(sa, sb.slice(wNaDisj.length + 4));
  const wSaConj = wrapForLogical(sa, '&&');
  if (sb.startsWith(`${wSaConj} && `)) return sb;
  return `${wSaConj} && ${wrapForLogical(sb, '&&')}`;
}

/** Factor `cond ? c1 : c2` into a short-circuit boolean formula when `c1` and `c2` share a pure prefix. */
function combineBoolMux(cond: string, c1Raw: string, c2Raw: string): string | null {
  const c1 = stripOuterParens(c1Raw);
  const c2 = stripOuterParens(c2Raw);
  if (c1 === c2) return c1;
  if (c2.startsWith(`${c1} || `) && isPureReturnLeafAtom(c1)) {
    const rest = c2.slice(c1.length + 4).trim();
    return combineDisj(c1, combineConj(negateBoolCode(cond), rest));
  }
  if (c1.startsWith(`${c2} || `) && isPureReturnLeafAtom(c2)) {
    const rest = c1.slice(c2.length + 4).trim();
    return combineDisj(c2, combineConj(cond, rest));
  }
  if (c2.startsWith(`${c1} && `) && isPureReturnLeafAtom(c1)) {
    const rest = c2.slice(c1.length + 4).trim();
    return combineConj(c1, combineDisj(cond, rest));
  }
  if (c1.startsWith(`${c2} && `) && isPureReturnLeafAtom(c2)) {
    const rest = c1.slice(c2.length + 4).trim();
    return combineConj(c2, combineDisj(negateBoolCode(cond), rest));
  }
  return null;
}

function splitTopLevelAsCast(raw: string): { readonly expr: string; readonly castTy: string | null } {
  const s = stripOuterParens(raw);
  let depth = 0;
  let inQuote: string | null = null;
  let asPos = -1;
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
    } else if (depth === 0 && s.startsWith(' as ', i)) {
      asPos = i;
    }
  }
  if (asPos <= 0) return { expr: s, castTy: null };
  const castTy = s.slice(asPos + 4).trim();
  if (!/^[A-Za-z0-9_$<>, &|[\]]+$/.test(castTy)) return { expr: s, castTy: null };
  let core = stripOuterParens(s.slice(0, asPos));
  if (castTy.includes(' & ')) {
    const basePrefix = ` as ${castTy.slice(0, castTy.indexOf(' & ')).trim()}`;
    if (core.endsWith(basePrefix)) {
      core = stripOuterParens(core.slice(0, core.length - basePrefix.length));
    }
  }
  return { expr: core, castTy };
}

function wrapReturnWithCast(exprCode: string, castTy: string | null, ind: string): string {
  if (castTy === null) return `${ind}return ${exprCode};\n`;
  const needsParens = scanTopLevel(exprCode).hasSpacesOutside;
  const wrapped = needsParens ? `(${exprCode})` : exprCode;
  if (exprCode.trimStart().startsWith('{') && castTy.includes(' & ')) {
    const baseTy = castTy.slice(0, castTy.indexOf(' & ')).trim();
    return `${ind}return (${wrapped} as ${baseTy} as ${castTy});\n`;
  }
  return `${ind}return (${wrapped} as ${castTy});\n`;
}

function extractSingleReturnExpr(code: string): string | null {
  const trimmed = code.trim();
  if (!trimmed.startsWith('return ') || !trimmed.endsWith(';') || trimmed.includes('\n')) return null;
  const inner = trimmed.slice('return '.length, -1).trim();
  return inner.includes(';') || inner === '' ? null : inner;
}

export function tryCollapseStsBoolIfReturn(condCode: string, tCode: string, fCode: string, ind: string): string | null {
  const rawT = extractSingleReturnExpr(tCode);
  const rawF = extractSingleReturnExpr(fCode);
  if (rawT === null || rawF === null) return null;
  const tExpr = stripOuterParens(rawT);
  const fExpr = stripOuterParens(rawF);
  if (tExpr === fExpr && isPureReturnLeafAtom(tExpr) && isPureReturnLeafAtom(condCode)) {
    return `${ind}return ${tExpr};\n`;
  }

  const tIsBoolLit = tExpr === 'true' || tExpr === 'false';
  const fIsBoolLit = fExpr === 'true' || fExpr === 'false';
  if (tIsBoolLit || fIsBoolLit) {
    if (tExpr === 'true' && fExpr === 'false') return `${ind}return ${stripOuterParens(condCode)};\n`;
    if (tExpr === 'false' && fExpr === 'true') return `${ind}return ${negateBoolCode(condCode)};\n`;
    if (tExpr === fExpr) return null;
    if (tExpr === 'true') return `${ind}return ${combineDisj(condCode, fExpr)};\n`;
    if (fExpr === 'false') return `${ind}return ${combineConj(condCode, tExpr)};\n`;
    if (tExpr === 'false') return `${ind}return ${combineConj(negateBoolCode(condCode), fExpr)};\n`;
    return `${ind}return ${combineDisj(negateBoolCode(condCode), tExpr)};\n`;
  }

  // Boolean common-prefix mux: `if (c) return p; else return p || q;` -> `return p || (!c && q);`
  const directBoolMux = combineBoolMux(condCode, tExpr, fExpr);
  if (directBoolMux !== null) return `${ind}return ${directBoolMux};\n`;

  // Strip a matching outer `as <ReturnAspect>` cast so Nat/U32/ADT branded returns fold identically and re-apply once.
  const tSplit = splitTopLevelAsCast(tExpr);
  const fSplit = splitTopLevelAsCast(fExpr);
  const sharedCast = tSplit.castTy === fSplit.castTy ? tSplit.castTy : null;
  const tCore = tSplit.castTy === sharedCast ? tSplit.expr : tExpr;
  const fCore = fSplit.castTy === sharedCast ? fSplit.expr : fExpr;
  if (tCore === fCore && isPureReturnLeafAtom(tCore) && isPureReturnLeafAtom(condCode)) {
    return wrapReturnWithCast(tCore, sharedCast, ind);
  }

  // Pure 2-leaf ternary & shared-outcome DAG absorption (`__C_ClearOwner` vs `__C_TaintLocks`, `o.v` vs `fallback`, etc.)
  const tTern = scanTopLevel(tCore).ternarySplit;
  const fTern = scanTopLevel(fCore).ternarySplit;
  if (
    tTern === null &&
    fTern === null &&
    tCore !== fCore &&
    isPureReturnLeafAtom(tCore) &&
    isPureReturnLeafAtom(fCore)
  ) {
    return wrapReturnWithCast(`${stripOuterParens(condCode)} ? ${tCore} : ${fCore}`, sharedCast, ind);
  }
  if (tTern === null && fTern !== null && isPureReturnLeafAtom(fTern.yes) && isPureReturnLeafAtom(fTern.no)) {
    if (tCore === fTern.yes) {
      return wrapReturnWithCast(`${combineDisj(condCode, fTern.cond)} ? ${fTern.yes} : ${fTern.no}`, sharedCast, ind);
    }
    if (tCore === fTern.no) {
      return wrapReturnWithCast(
        `${combineConj(negateBoolCode(condCode), fTern.cond)} ? ${fTern.yes} : ${fTern.no}`,
        sharedCast,
        ind,
      );
    }
  }
  if (tTern !== null && fTern === null && isPureReturnLeafAtom(tTern.yes) && isPureReturnLeafAtom(tTern.no)) {
    if (fCore === tTern.no) {
      return wrapReturnWithCast(`${combineConj(condCode, tTern.cond)} ? ${tTern.yes} : ${tTern.no}`, sharedCast, ind);
    }
    if (fCore === tTern.yes) {
      return wrapReturnWithCast(
        `${combineDisj(negateBoolCode(condCode), tTern.cond)} ? ${tTern.yes} : ${tTern.no}`,
        sharedCast,
        ind,
      );
    }
  }
  if (
    tTern !== null &&
    fTern !== null &&
    isPureReturnLeafAtom(tTern.yes) &&
    isPureReturnLeafAtom(tTern.no) &&
    tTern.yes === fTern.yes &&
    tTern.no === fTern.no
  ) {
    const muxCond = combineBoolMux(condCode, tTern.cond, fTern.cond);
    if (muxCond !== null) return wrapReturnWithCast(`${muxCond} ? ${tTern.yes} : ${tTern.no}`, sharedCast, ind);
  }
  const objMux = tryCollapseSameCtorObjReturn(condCode, tCore, fCore, negateBoolCode);
  if (objMux !== null) return wrapReturnWithCast(objMux, sharedCast, ind);
  return null;
}
