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

function extractSingleReturnExpr(code: string): string | null {
  const trimmed = code.trim();
  if (!trimmed.startsWith('return ') || !trimmed.endsWith(';') || trimmed.includes('\n')) return null;
  const inner = trimmed.slice('return '.length, -1).trim();
  return inner.includes(';') || inner === '' ? null : inner;
}

export function tryFoldStsPureTernaryExpr(condCode: string, rawT: string, rawF: string): string | null {
  const tCore = stripOuterParens(rawT);
  const fCore = stripOuterParens(rawF);
  if (tCore === fCore && isPureReturnLeafAtom(tCore) && isPureReturnLeafAtom(condCode)) {
    return tCore;
  }
  const tTern = scanTopLevel(tCore).ternarySplit;
  const fTern = scanTopLevel(fCore).ternarySplit;
  if (tTern === null && fTern !== null && isPureReturnLeafAtom(fTern.yes) && isPureReturnLeafAtom(fTern.no)) {
    if (tCore === fTern.yes) return `(${combineDisj(condCode, fTern.cond)} ? ${fTern.yes} : ${fTern.no})`;
    if (tCore === fTern.no)
      return `(${combineConj(negateBoolCode(condCode), fTern.cond)} ? ${fTern.yes} : ${fTern.no})`;
  }
  if (tTern !== null && fTern === null && isPureReturnLeafAtom(tTern.yes) && isPureReturnLeafAtom(tTern.no)) {
    if (fCore === tTern.no) return `(${combineConj(condCode, tTern.cond)} ? ${tTern.yes} : ${tTern.no})`;
    if (fCore === tTern.yes)
      return `(${combineDisj(negateBoolCode(condCode), tTern.cond)} ? ${tTern.yes} : ${tTern.no})`;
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
    if (muxCond !== null) return `(${muxCond} ? ${tTern.yes} : ${tTern.no})`;
  }
  return null;
}

/** Emit zero-alloca-double flattened early-return guard chains for inline conditional return trees in STS. */
export function emitFoldedStsEarlyReturnIf(condCode: string, tCode: string, fCode: string, ind: string): string {
  const tRet = extractSingleReturnExpr(tCode);
  const fRet = extractSingleReturnExpr(fCode);
  if (tRet !== null && fRet !== null) {
    const tExpr = stripOuterParens(tRet);
    const fExpr = stripOuterParens(fRet);
    if (tExpr === fExpr && isPureReturnLeafAtom(tExpr) && isPureReturnLeafAtom(condCode)) {
      return `${ind}return ${tExpr};\n`;
    }
    const tIsBool = tExpr === 'true' || tExpr === 'false';
    const fIsBool = fExpr === 'true' || fExpr === 'false';
    if (tIsBool || fIsBool) {
      const boolCollapsed = tryCollapseStsBoolIfReturn(condCode, tCode, fCode, ind);
      if (boolCollapsed !== null) return boolCollapsed;
    }
  }
  const dedentSpaces = (code: string, nSpaces: number): string => {
    const pad = ' '.repeat(nSpaces);
    return code
      .split('\n')
      .map((line) => (line.startsWith(pad) ? line.slice(nSpaces) : line))
      .join('\n');
  };
  if (dedentSpaces(tCode, 2) === fCode && isPureReturnLeafAtom(condCode)) {
    return fCode;
  }
  const parseLeadingIfBlock = (
    code: string,
    pad: string,
  ): { readonly c: string; readonly inner: string; readonly ret: string | null; readonly tail: string } | null => {
    const prefix = `${pad}if (`;
    if (!code.startsWith(prefix)) return null;
    const headEnd = code.indexOf(') {\n');
    if (headEnd <= prefix.length) return null;
    const c = code.slice(prefix.length, headEnd);
    let braceDepth = 1;
    let inQuote: string | null = null;
    let closeLineStart = -1;
    for (let i = headEnd + 4; i < code.length; i++) {
      const ch = code[i];
      if (inQuote !== null) {
        if (ch === '\\') i++;
        else if (ch === inQuote) inQuote = null;
        continue;
      }
      if (ch === '"' || ch === "'") {
        inQuote = ch;
      } else if (ch === '{') {
        braceDepth++;
      } else if (ch === '}') {
        braceDepth--;
        if (braceDepth === 0) {
          const expectedStart = i - pad.length;
          if (
            expectedStart >= headEnd + 4 &&
            code.slice(expectedStart, i + 2) === `${pad}}\n` &&
            code[expectedStart - 1] === '\n'
          ) {
            closeLineStart = expectedStart;
          }
          break;
        }
      }
    }
    if (closeLineStart < 0) return null;
    const inner = code.slice(headEnd + 4, closeLineStart);
    const r = extractSingleReturnExpr(inner);
    return {
      c,
      inner,
      ret: r !== null ? stripOuterParens(r) : null,
      tail: code.slice(closeLineStart + pad.length + 2),
    };
  };

  const tIf = parseLeadingIfBlock(tCode, `${ind}  `);
  if (tIf !== null) {
    if (tIf.ret !== null && dedentSpaces(tIf.tail, 2) === fCode) {
      return `${ind}if (${combineConj(condCode, tIf.c)}) {\n${ind}  return ${tIf.ret};\n${ind}}\n${fCode}`;
    }
    const tTailRet = extractSingleReturnExpr(tIf.tail);
    if (tTailRet !== null && dedentSpaces(tIf.inner, 4) === fCode) {
      return `${ind}if (${combineConj(condCode, negateBoolCode(tIf.c))}) {\n${ind}  return ${stripOuterParens(tTailRet)};\n${ind}}\n${fCode}`;
    }
  }
  const fIf = parseLeadingIfBlock(fCode, ind);
  if (tRet !== null && fIf !== null && fIf.ret !== null) {
    const tClean = stripOuterParens(tRet);
    if (tClean === fIf.ret) {
      return `${ind}if (${combineDisj(condCode, fIf.c)}) {\n${ind}  return ${tClean};\n${ind}}\n${fIf.tail}`;
    }
    const fTailRet = extractSingleReturnExpr(fIf.tail);
    if (fTailRet !== null && tClean === stripOuterParens(fTailRet)) {
      return `${ind}if (${combineConj(negateBoolCode(condCode), fIf.c)}) {\n${ind}  return ${fIf.ret};\n${ind}}\n${ind}return ${tClean};\n`;
    }
  }
  return `${ind}if (${condCode}) {\n${tCode}${ind}}\n${fCode}`;
}

export function tryCollapseStsBoolIfReturn(condCode: string, tCode: string, fCode: string, ind: string): string | null {
  const rawT = extractSingleReturnExpr(tCode);
  const rawF = extractSingleReturnExpr(fCode);
  if (rawT === null || rawF === null) return null;
  const tCore = stripOuterParens(rawT);
  const fCore = stripOuterParens(rawF);
  if (tCore === fCore && isPureReturnLeafAtom(tCore) && isPureReturnLeafAtom(condCode)) {
    return `${ind}return ${tCore};\n`;
  }

  const tIsBoolLit = tCore === 'true' || tCore === 'false';
  const fIsBoolLit = fCore === 'true' || fCore === 'false';
  if (tIsBoolLit || fIsBoolLit) {
    if (tCore === 'true' && fCore === 'false') return `${ind}return ${stripOuterParens(condCode)};\n`;
    if (tCore === 'false' && fCore === 'true') return `${ind}return ${negateBoolCode(condCode)};\n`;
    if (tCore === fCore) return null;
    if (tCore === 'true') return `${ind}return ${combineDisj(condCode, fCore)};\n`;
    if (fCore === 'false') return `${ind}return ${combineConj(condCode, tCore)};\n`;
    if (tCore === 'false') return `${ind}return ${combineConj(negateBoolCode(condCode), fCore)};\n`;
    return `${ind}return ${combineDisj(negateBoolCode(condCode), tCore)};\n`;
  }

  const directBoolMux = combineBoolMux(condCode, tCore, fCore);
  if (directBoolMux !== null) return `${ind}return ${directBoolMux};\n`;

  const foldedTern = tryFoldStsPureTernaryExpr(condCode, tCore, fCore);
  if (foldedTern !== null) return `${ind}return ${stripOuterParens(foldedTern)};\n`;

  const tTern = scanTopLevel(tCore).ternarySplit;
  const fTern = scanTopLevel(fCore).ternarySplit;
  if (
    tTern === null &&
    fTern === null &&
    tCore !== fCore &&
    isPureReturnLeafAtom(tCore) &&
    isPureReturnLeafAtom(fCore)
  ) {
    return `${ind}return ${stripOuterParens(condCode)} ? ${tCore} : ${fCore};\n`;
  }
  const objMux = tryCollapseSameCtorObjReturn(condCode, tCore, fCore, negateBoolCode);
  if (objMux !== null) return `${ind}return ${objMux};\n`;
  return null;
}

export function splitTopLevelStsTernary(
  raw: string,
): { readonly cond: string; readonly yes: string; readonly no: string } | null {
  return scanTopLevel(stripOuterParens(raw)).ternarySplit;
}
