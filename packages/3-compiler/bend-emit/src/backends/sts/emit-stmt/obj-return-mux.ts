// Same-constructor pure flat object-literal return factoring (`if (c) return { $: "K", ... }; else return { $: "K", ... };`).
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';

interface ObjPropEntry extends Acyclic {
  readonly key: string;
  readonly val: string;
}

/** @checkfree */
export function isPureLeafAtomExpr(raw: string): CheckFree<boolean> {
  const s = raw.trim();
  return (
    /^[A-Za-z_$][A-Za-z0-9_$]*(?:\.[A-Za-z_$][A-Za-z0-9_$]*)*$/.test(s) ||
    /^(?:\d+|true|false|"[^"\\]*"|'[^'\\]*')$/.test(s)
  );
}

/** @checkfree */
function parseFlatObjProps(raw: string): CheckFree<ObjPropEntry[] | null> {
  const s = raw.trim();
  if (!s.startsWith('{') || !s.endsWith('}')) return null;
  const inner = s.slice(1, -1).trim();
  if (inner === '') return null;

  const parts: string[] = [];
  let depth = 0;
  let inQuote: string | null = null;
  let start = 0;
  for (let i = 0; i < inner.length; i++) {
    const ch = inner[i];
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
      if (depth < 0) return null;
    } else if (depth === 0 && ch === ',') {
      const seg = inner.slice(start, i).trim();
      if (seg !== '') parts.push(seg);
      start = i + 1;
    }
  }
  if (depth !== 0 || inQuote !== null) return null;
  const tail = inner.slice(start).trim();
  if (tail !== '') parts.push(tail);
  if (parts.length < 2) return null;

  const out: ObjPropEntry[] = [];
  for (const part of parts) {
    if (part.startsWith('...')) return null;
    const colon = part.indexOf(':');
    if (colon <= 0) return null;
    const key = part.slice(0, colon).trim();
    if (!/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(key)) return null;
    const val = part.slice(colon + 1).trim();
    if (val === '') return null;
    out.push({ key, val });
  }
  return out;
}

/** @checkfree */
function wrapCondForTernary(condRaw: string): CheckFree<string> {
  const c = condRaw.trim();
  return c.includes('?') ? `(${c})` : c;
}

/** @checkfree */
export function tryCollapseSameCtorObjReturn(
  condCode: string,
  tCore: string,
  fCore: string,
  negateBool: (raw: string) => string,
  allowNested = true,
): CheckFree<string | null> {
  const tProps = parseFlatObjProps(tCore);
  const fProps = parseFlatObjProps(fCore);
  if (tProps === null || fProps === null || tProps.length !== fProps.length) return null;

  let diffCount = 0;
  const mergedFields: string[] = [];
  const condTern = wrapCondForTernary(condCode);

  for (let i = 0; i < tProps.length; i++) {
    const tp = tProps[i];
    const fp = fProps[i];
    if (tp === undefined || fp === undefined || tp.key !== fp.key) return null;
    if (tp.key === '$' && tp.val !== fp.val) return null;

    if (tp.val === fp.val) {
      if (!isPureLeafAtomExpr(tp.val)) {
        // Allow identical nested pure object literals (e.g. `grant: { $: "Grant", ... }`) only when every nested leaf is pure.
        const nestedSame = allowNested ? parseFlatObjProps(tp.val) : null;
        if (nestedSame === null || !nestedSame.every((p) => isPureLeafAtomExpr(p.val))) return null;
      }
      mergedFields.push(`${tp.key}: ${tp.val}`);
      continue;
    }

    diffCount++;
    if (diffCount > 2) return null;
    if (tp.val === 'true' && fp.val === 'false') {
      mergedFields.push(`${tp.key}: ${condCode.trim()}`);
    } else if (tp.val === 'false' && fp.val === 'true') {
      mergedFields.push(`${tp.key}: ${negateBool(condCode)}`);
    } else if (isPureLeafAtomExpr(tp.val) && isPureLeafAtomExpr(fp.val)) {
      mergedFields.push(`${tp.key}: ${condTern} ? ${tp.val} : ${fp.val}`);
    } else if (allowNested) {
      const nested = tryCollapseSameCtorObjReturn(condCode, tp.val, fp.val, negateBool, false);
      if (nested === null) return null;
      mergedFields.push(`${tp.key}: ${nested}`);
    } else {
      return null;
    }
  }

  if (diffCount === 0) return null;
  return `{ ${mergedFields.join(', ')} }`;
}
