// Generalized in-place unique-Rc (`Rc::get_mut`) Spine Copy-on-Write emitter for List-TRMC functions.
//
// For any List-TRMC function `f(..., xs: List<T>, ...) -> List<T>` whose read-only spine parameter
// `xs` shares the output element type `T` and whose non-spine parameters are loop-invariant `Copy`
// values (`snoc`, `snocu`, `remove`, `drop_id`, `rm_w`, `rm_h`, `filter`, in-place `map`), emits
// an owned `pub fn f(..., mut xs: Rc<List<T>>, ...)` entry point that traverses and mutates
// uniquely-owned `Rc<List<T>>` nodes (`strong_count == 1 && weak_count == 0`) in-place with zero
// `Vec::new()` scratch buffers and zero prefix `Rc::new()` re-allocations, falling back to
// `__ro_f(..., &**__cur, ...)` at the first shared node (`strong_count > 1`).

import { adtCtors } from '../../phases/frontend.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  children,
  type Expr,
  exprReadsVar,
  extractBoolIfStmt,
  type Fn,
  id,
  refuse,
  type Stmt,
  stmtReadsVar,
  tyName,
} from '../../phases/ir.js';
import { rsExpr } from './emit-expr.js';
import { formatRsMatchArm } from './emit-stmt/branch-moves.js';
import { EMPTY_RS_SCOPE, rsIsCopyTy, type RsParamRoKind, rsTy } from './types.js';

export interface RsCowListSpec {
  readonly listIdx: number;
  readonly listParamName: string;
  readonly elTyRs: string;
  readonly nilBody: Stmt;
  readonly conBody: Stmt;
  readonly headName: string | null;
  readonly tailName: string | null;
  readonly bindHeadCopy: boolean;
  readonly pureSnocElemParam: string | null;
  readonly needsRoWorker: boolean;
}

const EMPTY_MOVES: ReadonlySet<string> = new Set();

function exprCallsSelf(e: Expr, fnName: string): boolean {
  if (e.k === 'call' && e.f === fnName) return true;
  for (const ch of children(e)) {
    if (exprCallsSelf(ch, fnName)) return true;
  }
  return false;
}

function isSelfTailStep(e: Expr, f: Fn, listIdx: number, tailName: string | null): boolean {
  if (e.k !== 'call' || e.f !== f.name || e.args.length !== f.params.length || tailName === null) return false;
  for (let i = 0; i < e.args.length; i += 1) {
    const arg = e.args[i];
    if (arg === undefined || arg.k !== 'var') return false;
    if (i === listIdx) {
      if (arg.n !== tailName) return false;
    } else if (arg.n !== f.params[i]?.name) {
      return false;
    }
  }
  return true;
}

function validateNilStmt(st: Stmt, fnName: string, listParamName: string): boolean {
  switch (st.k) {
    case 'unreachable':
      return true;
    case 'ret':
      return !exprCallsSelf(st.e, fnName);
    case 'let':
      return (
        st.n !== listParamName &&
        rsIsCopyTy(st.ty) &&
        !exprCallsSelf(st.e, fnName) &&
        validateNilStmt(st.body, fnName, listParamName)
      );
    case 'match': {
      if (st.ty.k === 'u32' || !rsIsCopyTy(st.ty)) return false;
      for (const a of st.arms) {
        for (const b of a.binds) {
          if (b.n === listParamName || !rsIsCopyTy(b.ty)) return false;
        }
        if (!validateNilStmt(a.body, fnName, listParamName)) return false;
      }
      return st.dflt === null || validateNilStmt(st.dflt, fnName, listParamName);
    }
  }
}

interface ConScanState {
  valid: boolean;
  readsHeadOutsideIdentityCons: boolean;
}

function scanConStmt(
  st: Stmt,
  f: Fn,
  listIdx: number,
  listParamName: string,
  headName: string | null,
  tailName: string | null,
  elIsCopy: boolean,
  state: ConScanState,
): void {
  if (!state.valid) return;
  const checkPureExpr = (ex: Expr): boolean => {
    if (exprCallsSelf(ex, f.name)) return false;
    if (tailName !== null && exprReadsVar(ex, tailName)) return false;
    if (headName !== null && exprReadsVar(ex, headName)) {
      if (!elIsCopy) return false;
      state.readsHeadOutsideIdentityCons = true;
    }
    return true;
  };
  switch (st.k) {
    case 'unreachable':
      return;
    case 'let':
      if (
        st.n === listParamName ||
        st.n === headName ||
        st.n === tailName ||
        !rsIsCopyTy(st.ty) ||
        !checkPureExpr(st.e)
      ) {
        state.valid = false;
        return;
      }
      scanConStmt(st.body, f, listIdx, listParamName, headName, tailName, elIsCopy, state);
      return;
    case 'match': {
      if (st.ty.k === 'u32' || !rsIsCopyTy(st.ty) || st.scrut === tailName) {
        state.valid = false;
        return;
      }
      if (headName !== null && st.scrut === headName) {
        if (!elIsCopy) {
          state.valid = false;
          return;
        }
        state.readsHeadOutsideIdentityCons = true;
      }
      for (const a of st.arms) {
        for (const b of a.binds) {
          if (b.n === listParamName || b.n === headName || b.n === tailName || !rsIsCopyTy(b.ty)) {
            state.valid = false;
            return;
          }
        }
        scanConStmt(a.body, f, listIdx, listParamName, headName, tailName, elIsCopy, state);
        if (!state.valid) return;
      }
      if (st.dflt !== null) {
        scanConStmt(st.dflt, f, listIdx, listParamName, headName, tailName, elIsCopy, state);
      }
      return;
    }
    case 'ret': {
      const e = st.e;
      if (e.k === 'cons' && isSelfTailStep(e.t, f, listIdx, tailName)) {
        if (headName !== null && e.h.k === 'var' && e.h.n === headName) return;
        if (!checkPureExpr(e.h)) state.valid = false;
        return;
      }
      if (isSelfTailStep(e, f, listIdx, tailName)) return;
      if (tailName !== null && e.k === 'var' && e.n === tailName) return;
      if (!checkPureExpr(e)) state.valid = false;
    }
  }
}

export function detectCowListTrmc(
  f: Fn,
  roSlots: ReadonlySet<number> | undefined,
  roKinds: ReadonlyMap<number, RsParamRoKind> | undefined,
  hasExternalRoCallers = true,
): RsCowListSpec | null {
  if (f.trmc !== true || f.ret.k !== 'list' || roSlots === undefined || roSlots.size !== 1) return null;
  let listIdx = -1;
  for (const idx of roSlots) listIdx = idx;
  if (listIdx < 0 || (roKinds?.get(listIdx) ?? 'list') !== 'list') return null;
  const listParam = f.params[listIdx];
  if (listParam === undefined || listParam.ty.k !== 'list') return null;
  const elTyRs = rsTy(f.ret.el);
  if (rsTy(listParam.ty.el) !== elTyRs) return null;
  for (let i = 0; i < f.params.length; i += 1) {
    if (i === listIdx) continue;
    const p = f.params[i];
    if (p === undefined || !rsIsCopyTy(p.ty)) return null;
  }
  if (f.body.k !== 'match' || f.body.scrut !== listParam.name || f.body.ty.k !== 'list' || f.body.dflt !== null) {
    return null;
  }
  const armMap = new Map<string, Arm>();
  for (const a of f.body.arms) armMap.set(a.ctor, a);
  const nilArm = armMap.get('Nil');
  const conArm = armMap.get('Con');
  if (nilArm === undefined || conArm === undefined) return null;
  if (stmtReadsVar(nilArm.body, listParam.name) || stmtReadsVar(conArm.body, listParam.name)) return null;
  if (!validateNilStmt(nilArm.body, f.name, listParam.name)) return null;

  const hb = conArm.binds[0];
  const tb = conArm.binds[1];
  const headName = hb !== undefined && stmtReadsVar(conArm.body, hb.n) ? hb.n : null;
  const tailName = tb !== undefined && stmtReadsVar(conArm.body, tb.n) ? tb.n : null;
  const elIsCopy = rsIsCopyTy(f.ret.el);
  const scan: ConScanState = { valid: true, readsHeadOutsideIdentityCons: false };
  scanConStmt(conArm.body, f, listIdx, listParam.name, headName, tailName, elIsCopy, scan);
  if (!scan.valid) return null;

  const otherIdx = f.params.length === 2 ? 1 - listIdx : -1;
  const otherParam = otherIdx >= 0 ? f.params[otherIdx] : undefined;
  const isPureSnoc =
    otherParam !== undefined &&
    rsIsCopyTy(f.ret.el) &&
    !scan.readsHeadOutsideIdentityCons &&
    conArm.body.k === 'ret' &&
    conArm.body.e.k === 'cons' &&
    headName !== null &&
    conArm.body.e.h.k === 'var' &&
    conArm.body.e.h.n === headName &&
    isSelfTailStep(conArm.body.e.t, f, listIdx, tailName) &&
    nilArm.body.k === 'ret' &&
    nilArm.body.e.k === 'cons' &&
    nilArm.body.e.t.k === 'nil' &&
    nilArm.body.e.h.k === 'var' &&
    nilArm.body.e.h.n === otherParam.name;
  const pureSnocElemParam = isPureSnoc && otherParam !== undefined ? otherParam.name : null;

  return {
    listIdx,
    listParamName: listParam.name,
    elTyRs,
    nilBody: nilArm.body,
    conBody: conArm.body,
    headName,
    tailName,
    bindHeadCopy: headName !== null && scan.readsHeadOutsideIdentityCons,
    pureSnocElemParam,
    needsRoWorker: hasExternalRoCallers || pureSnocElemParam === null,
  };
}

function emitCowStmt(st: Stmt, ind: string, f: Fn, spec: RsCowListSpec, isCon: boolean): string {
  const bif = extractBoolIfStmt(st);
  if (bif !== null) {
    const condCode = rsExpr(bif.condExpr, EMPTY_MOVES, undefined, EMPTY_RS_SCOPE);
    const tCode = emitCowStmt(bif.tArm, `${ind}  `, f, spec, isCon);
    const fCode = emitCowStmt(bif.fArm, `${ind}  `, f, spec, isCon);
    return `${ind}if ${condCode} {\n${tCode}${ind}} else {\n${fCode}${ind}}\n`;
  }
  switch (st.k) {
    case 'unreachable':
      return `${ind}unreachable!()\n`;
    case 'let':
      return `${ind}let ${st.n}: ${rsTy(st.ty)} = ${rsExpr(st.e, EMPTY_MOVES, undefined, EMPTY_RS_SCOPE)};\n${emitCowStmt(st.body, ind, f, spec, isCon)}`;
    case 'match': {
      const armByCtor = new Map<string, Arm>();
      for (const a of st.arms) armByCtor.set(a.ctor, a);
      const renderArm = (a: Arm | undefined, ind2: string): string => {
        const target = a !== undefined ? a.body : st.dflt;
        return target !== null ? emitCowStmt(target, ind2, f, spec, isCon) : `${ind2}unreachable!()\n`;
      };
      if (st.ty.k === 'nat') {
        const z = armByCtor.get('Zero');
        const p = armByCtor.get('Succ');
        const pb = p?.binds[0];
        const usePred = pb !== undefined && stmtReadsVar(p?.body ?? st.dflt ?? undefined, pb.n);
        return `${ind}if ${st.scrut} == 0 {\n${renderArm(z, `${ind}  `)}${ind}} else {\n${usePred && pb !== undefined ? `${ind}  let ${pb.n}: u64 = ${st.scrut} - 1;\n` : ''}${renderArm(p, `${ind}  `)}${ind}}\n`;
      }
      if (st.ty.k === 'bool') {
        return `${ind}if ${st.scrut} {\n${renderArm(armByCtor.get('True'), `${ind}  `)}${ind}} else {\n${renderArm(armByCtor.get('False'), `${ind}  `)}${ind}}\n`;
      }
      if (st.ty.k !== 'adt') return refuse('unexpected non-Copy match inside Spine-CoW emitter');
      const an = tyName(st.ty);
      const ctors = adtCtors(st.ty);
      const collapse = analyzeAdtMatchCollapse(st, ctors);
      const isSingle = ctors.length === 1 && collapse === null;
      const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
      let out = isSingle ? '' : `${ind}match ${st.scrut} {\n`;
      for (const c of iterCtors) {
        const a = armByCtor.get(c.name);
        const aBody = a?.body ?? st.dflt ?? undefined;
        const bindInd = isSingle ? ind : `${ind}    `;
        const seen = new Set<string>();
        let decls = '';
        const fs = c.fields.map((_, i) => {
          const b = a?.binds[i];
          if (b === undefined || !stmtReadsVar(aBody, b.n)) return `_f${i}__`;
          if (/^[a-z_]/.test(b.n) && b.n !== '_' && !seen.has(b.n)) {
            seen.add(b.n);
            return b.n;
          }
          decls += `${bindInd}let ${b.n}: ${rsTy(b.ty)} = f${i}__;\n`;
          return `f${i}__`;
        });
        const pat = `${an}::${id(c.name)}${fs.length > 0 ? `(${fs.join(', ')})` : ''}`;
        if (isSingle) return `${ind}let ${pat} = ${st.scrut};\n${decls}${renderArm(a, ind)}`;
        out += formatRsMatchArm(ind, pat, decls, renderArm(a, `${ind}    `));
      }
      if (collapse !== null) {
        out += formatRsMatchArm(ind, '_', '', emitCowStmt(collapse.majorityStmt, `${ind}    `, f, spec, isCon));
      }
      return `${out}${ind}}\n`;
    }
    case 'ret': {
      const e = st.e;
      if (!isCon) {
        if (e.k === 'nil') return `${ind}return ${spec.listParamName};\n`;
        if (e.k === 'cons' && e.t.k === 'nil') {
          return `${ind}*__cur = Rc::new(List::Con(${rsExpr(e.h, EMPTY_MOVES, undefined, EMPTY_RS_SCOPE)}, __cur.clone()));\n${ind}return ${spec.listParamName};\n`;
        }
        return `${ind}*__cur = ${rsExpr(e, EMPTY_MOVES, undefined, EMPTY_RS_SCOPE)};\n${ind}return ${spec.listParamName};\n`;
      }
      if (e.k === 'cons' && isSelfTailStep(e.t, f, spec.listIdx, spec.tailName)) {
        if (spec.headName !== null && e.h.k === 'var' && e.h.n === spec.headName) {
          return `${ind}let Some(List::Con(_, __t)) = Rc::get_mut(__cur) else { unreachable!() };\n${ind}__cur = __t;\n${ind}continue;\n`;
        }
        const nh = rsExpr(e.h, EMPTY_MOVES, undefined, EMPTY_RS_SCOPE);
        return `${ind}let __nh = ${nh};\n${ind}let Some(List::Con(__hm, __t)) = Rc::get_mut(__cur) else { unreachable!() };\n${ind}*__hm = __nh;\n${ind}__cur = __t;\n${ind}continue;\n`;
      }
      if (isSelfTailStep(e, f, spec.listIdx, spec.tailName)) {
        return `${ind}let __next = match &**__cur { List::Con(_, __t) => __t.clone(), List::Nil => unreachable!() };\n${ind}*__cur = __next;\n${ind}continue;\n`;
      }
      if (spec.tailName !== null && e.k === 'var' && e.n === spec.tailName) {
        return `${ind}let __next = match &**__cur { List::Con(_, __t) => __t.clone(), List::Nil => unreachable!() };\n${ind}*__cur = __next;\n${ind}return ${spec.listParamName};\n`;
      }
      return `${ind}*__cur = ${rsExpr(e, EMPTY_MOVES, undefined, EMPTY_RS_SCOPE)};\n${ind}return ${spec.listParamName};\n`;
    }
  }
}

export function rsCowSnocHelper(): string {
  return `#[inline]
fn __ro_cow_snoc<T: Copy>(mut s: &List<T>, y: T) -> Rc<List<T>> {
  let mut v = Vec::new();
  while let List::Con(h, t) = s { v.push(*h); s = &**t; }
  let mut r = Rc::new(List::Con(y, Rc::new(List::Nil)));
  while let Some(h) = v.pop() { r = Rc::new(List::Con(h, r)); }
  r
}
#[inline]
fn __cow_snoc<T: Copy>(mut xs: Rc<List<T>>, y: T) -> Rc<List<T>> {
  let mut c = &mut xs;
  loop {
    if matches!(&**c, List::Nil) { *c = Rc::new(List::Con(y, c.clone())); return xs; }
    if Rc::strong_count(c) != 1 || Rc::weak_count(c) != 0 { *c = __ro_cow_snoc(&**c, y); return xs; }
    let Some(List::Con(_, t)) = Rc::get_mut(c) else { unreachable!() };
    c = t;
  }
}\n`;
}

export function rsEmitCowSnocRoWorker(f: Fn, spec: RsCowListSpec): string {
  const roParams = f.params
    .map((x, idx) => `${x.name}: ${idx === spec.listIdx ? `&'a List<${spec.elTyRs}>` : rsTy(x.ty)}`)
    .join(', ');
  return `\n#[inline]\nfn __ro_${id(f.name)}<'a>(${roParams}) -> ${rsTy(f.ret)} {\n  __ro_cow_snoc(${spec.listParamName}, ${spec.pureSnocElemParam})\n}`;
}

export function rsEmitCowListPubFn(f: Fn, spec: RsCowListSpec): string {
  const pubParams = f.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ');
  if (spec.pureSnocElemParam !== null) {
    return `\npub fn ${id(f.name)}(${pubParams}) -> ${rsTy(f.ret)} {\n  __cow_snoc(${spec.listParamName}, ${spec.pureSnocElemParam})\n}\n`;
  }
  const roArgs = f.params.map((x, idx) => (idx === spec.listIdx ? '&**__cur' : x.name)).join(', ');
  const headBind =
    spec.bindHeadCopy && spec.headName !== null
      ? `    let ${spec.headName}: ${spec.elTyRs} = match &**__cur { List::Con(__h, _) => *__h, List::Nil => unreachable!() };\n`
      : '';
  const nilCode = emitCowStmt(spec.nilBody, '      ', f, spec, false);
  const conCode = emitCowStmt(spec.conBody, '    ', f, spec, true);
  return (
    `pub fn ${id(f.name)}(${pubParams}) -> ${rsTy(f.ret)} {\n` +
    `  let mut ${spec.listParamName} = ${spec.listParamName};\n` +
    `  let mut __cur: &mut Rc<List<${spec.elTyRs}>> = &mut ${spec.listParamName};\n` +
    `  loop {\n` +
    `    if matches!(&**__cur, List::Nil) {\n` +
    `${nilCode}` +
    `    }\n` +
    `    if Rc::strong_count(__cur) != 1 || Rc::weak_count(__cur) != 0 {\n` +
    `      *__cur = __ro_${id(f.name)}(${roArgs});\n` +
    `      return ${spec.listParamName};\n` +
    `    }\n` +
    `${headBind}` +
    `${conCode}` +
    `  }\n` +
    `}\n`
  );
}
