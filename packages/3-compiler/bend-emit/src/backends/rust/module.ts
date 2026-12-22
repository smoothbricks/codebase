// Rust module, standalone runner, and corpus driver emitter.
import { adtCtors, baseCtorsOf } from '../../phases/frontend.js';
import {
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
  expandCondInlineCall,
} from '../../phases/interproc-superopt.js';
import {
  children,
  compilerState,
  type CtorInfo,
  type Expr,
  exprReadsVar,
  genTys,
  id,
  MIX,
  type NatBinOp,
  type NatUnOp,
  type Program,
  rtId,
  seedOf,
  type Ty,
  tyHasRecAdt,
  tyName,
  type U32Op,
  type Val,
  valExpr,
  withChildren,
} from '../../phases/ir.js';
import { matchOptionTrmcStep, matchRecordTrmcStmt, matchRightFoldStep } from '../../phases/loop-superopt.js';
import {
  computeBorrowedParams,
  computeCopyAdts,
  EMPTY_RS_SCOPE,
  isCopyTyWith,
  rsBuildRemMoves,
  rsCountRawOwnedExpr,
  rsIsCopyTy,
  type RsScope,
  rsTcoCtxForFn,
  rsTy,
  setActiveRsRules,
} from './analysis.js';
import { rsEmitFunction, rsExpr } from './emit-fn.js';

function rsShow(t: Ty, x: string): string {
  return `show_${tyName(t)}(&${x})`;
}

function rsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>): string {
  let o = `fn ${rtId('nat_add')}(a: u64, b: u64) -> u64 { let s = a + b; assert!(s < (1u64 << 48), "Nat past 2^48"); s }\n`;
  if (ops.has('double')) o += `fn ${rtId('nat_double')}(a: u64) -> u64 { ${rtId('nat_add')}(a, a) }\n`;
  if (ops.has('tri'))
    o += `fn ${rtId('nat_tri')}(a: u64) -> u64 { if a <= 1 { 0 } else if (a & 1) == 0 { (a >> 1).checked_mul(a - 1).expect("Nat overflow") } else { a.checked_mul((a - 1) >> 1).expect("Nat overflow") } }\n`;
  if (ops.has('sum_sq'))
    o += `fn ${rtId('nat_sum_sq')}(a: u64) -> u64 { if a <= 1 { return 0; } assert!(a <= 94519, "Nat past 2^48"); let p = if (a & 1) == 0 { (a >> 1) * (a - 1) } else { a * ((a - 1) >> 1) }; let q = (a << 1) - 1; if p % 3 == 0 { (p / 3) * q } else { p * (q / 3) } }\n`;
  if (ops.has('tetra'))
    o += `fn ${rtId('nat_tetra')}(a: u64) -> u64 { if a <= 1 { return 0; } assert!(a <= 119086, "Nat past 2^48"); let p = if (a & 1) == 0 { (a >> 1) * (a - 1) } else { a * ((a - 1) >> 1) }; let q = a + 1; if p % 3 == 0 { (p / 3) * q } else { p * (q / 3) } }\n`;
  if (ops.has('prefix_xor'))
    o += `fn ${rtId('nat_prefix_xor')}(a: u64) -> u64 { match a & 3 { 0 => 0, 1 => a - 1, 2 => 1, _ => a } }\n`;
  if (ops.has('sub')) o += `fn ${rtId('nat_sub')}(a: u64, b: u64) -> u64 { a.saturating_sub(b) }\n`;
  if (ops.has('mul'))
    o += `fn ${rtId('nat_mul')}(a: u64, b: u64) -> u64 { let p = a.checked_mul(b).expect("Nat past 2^48"); assert!(p < (1u64 << 48), "Nat past 2^48"); p }\n`;
  if (ops.has('div')) o += `fn ${rtId('nat_div')}(a: u64, b: u64) -> u64 { if b == 0 { 0 } else { a / b } }\n`;
  if (ops.has('mod')) o += `fn ${rtId('nat_mod')}(a: u64, b: u64) -> u64 { if b == 0 { a } else { a % b } }\n`;
  if (ops.has('min')) o += `fn ${rtId('nat_min')}(a: u64, b: u64) -> u64 { if a < b { a } else { b } }\n`;
  if (ops.has('max')) o += `fn ${rtId('nat_max')}(a: u64, b: u64) -> u64 { if a < b { b } else { a } }\n`;
  if (ops.has('bit_and')) o += `fn ${rtId('nat_bit_and')}(a: u64, b: u64) -> u64 { a & b }\n`;
  if (ops.has('bit_or')) o += `fn ${rtId('nat_bit_or')}(a: u64, b: u64) -> u64 { a | b }\n`;
  if (ops.has('bit_xor')) o += `fn ${rtId('nat_bit_xor')}(a: u64, b: u64) -> u64 { a ^ b }\n`;
  if (ops.has('shl'))
    o += `fn ${rtId('nat_shl')}(a: u64, b: u64) -> u64 { if a == 0 { return 0; } assert!(b < 48, "Nat past 2^48"); let r = a << b; assert!(r < (1u64 << 48) && (r >> b) == a, "Nat past 2^48"); r }\n`;
  if (ops.has('shr')) o += `fn ${rtId('nat_shr')}(a: u64, b: u64) -> u64 { if b >= 48 { 0 } else { a >> b } }\n`;
  if (ops.has('pow'))
    o += `fn ${rtId('nat_pow')}(a: u64, b: u64) -> u64 { if b == 0 || a == 1 { return 1; } if a == 0 { return 0; } assert!(b <= 47, "Nat past 2^48"); let mut res = 1u64; let mut base = a; let mut exp = b; loop { if (exp & 1) != 0 { res = res.checked_mul(base).expect("Nat past 2^48"); assert!(res < (1u64 << 48), "Nat past 2^48"); } exp >>= 1; if exp == 0 { break; } base = base.checked_mul(base).expect("Nat past 2^48"); assert!(base < (1u64 << 48), "Nat past 2^48"); } res }\n`;
  if (ops.has('geom'))
    o += `fn ${rtId('nat_geom')}(a: u64, b: u64) -> u64 { if b == 0 { return 0; } if a == 0 { return 1; } if a == 1 { assert!(b < (1u64 << 48), "Nat past 2^48"); return b; } assert!(b <= 48, "Nat past 2^48"); if a == 2 { return (1u64 << b) - 1; } let mut s = 1u64; for _ in 1..b { s = s.checked_mul(a).and_then(|x| x.checked_add(1)).expect("Nat past 2^48"); assert!(s < (1u64 << 48), "Nat past 2^48"); } s }\n`;
  if (ops.has('popcount')) o += `fn ${rtId('nat_popcount')}(a: u64) -> u64 { a.count_ones() as u64 }\n`;
  if (ops.has('ctz_z0'))
    o += `fn ${rtId('nat_ctz_z0')}(a: u64) -> u64 { if a == 0 { 0 } else { a.trailing_zeros() as u64 } }\n`;
  if (ops.has('ctz_z64'))
    o += `fn ${rtId('nat_ctz_z64')}(a: u64) -> u64 { if a == 0 { 64 } else { a.trailing_zeros() as u64 } }\n`;
  if (ops.has('bit_len')) o += `fn ${rtId('nat_bit_len')}(a: u64) -> u64 { (64 - a.leading_zeros()) as u64 }\n`;
  if (ops.has('log2'))
    o += `fn ${rtId('nat_log2')}(a: u64) -> u64 { if a == 0 { 0 } else { (63 - a.leading_zeros()) as u64 } }\n`;
  return o;
}

function rsU32Helpers(ops: ReadonlySet<U32Op>): string {
  let o = '';
  if (ops.has('add')) o += `fn ${rtId('u32_add')}(a: u32, b: u32) -> u32 { a.wrapping_add(b) }\n`;
  if (ops.has('sub')) o += `fn ${rtId('u32_sub')}(a: u32, b: u32) -> u32 { a.wrapping_sub(b) }\n`;
  if (ops.has('mul')) o += `fn ${rtId('u32_mul')}(a: u32, b: u32) -> u32 { a.wrapping_mul(b) }\n`;
  if (ops.has('div')) o += `fn ${rtId('u32_div')}(a: u32, b: u32) -> u32 { if b == 0 { 0 } else { a / b } }\n`;
  if (ops.has('mod')) o += `fn ${rtId('u32_mod')}(a: u32, b: u32) -> u32 { if b == 0 { a } else { a % b } }\n`;
  if (ops.has('bit_and')) o += `fn ${rtId('u32_bit_and')}(a: u32, b: u32) -> u32 { a & b }\n`;
  if (ops.has('bit_or')) o += `fn ${rtId('u32_bit_or')}(a: u32, b: u32) -> u32 { a | b }\n`;
  if (ops.has('bit_xor')) o += `fn ${rtId('u32_bit_xor')}(a: u32, b: u32) -> u32 { a ^ b }\n`;
  if (ops.has('min')) o += `fn ${rtId('u32_min')}(a: u32, b: u32) -> u32 { if a < b { a } else { b } }\n`;
  if (ops.has('max')) o += `fn ${rtId('u32_max')}(a: u32, b: u32) -> u32 { if a < b { b } else { a } }\n`;
  if (ops.has('inc')) o += `fn ${rtId('u32_inc')}(a: u32) -> u32 { a.wrapping_add(1) }\n`;
  if (ops.has('not')) o += `fn ${rtId('u32_not')}(a: u32) -> u32 { !a }\n`;
  if (ops.has('shl1')) o += `fn ${rtId('u32_shl1')}(a: u32) -> u32 { a << 1 }\n`;
  if (ops.has('shr1')) o += `fn ${rtId('u32_shr1')}(a: u32) -> u32 { a >> 1 }\n`;
  if (ops.has('shl'))
    o += `fn ${rtId('u32_shl')}(a: u32, n: u64) -> u32 { if n >= 32 { 0 } else { a << (n as u32) } }\n`;
  if (ops.has('shr'))
    o += `fn ${rtId('u32_shr')}(a: u32, n: u64) -> u32 { if n >= 32 { 0 } else { a >> (n as u32) } }\n`;
  if (ops.has('to_nat')) o += `fn ${rtId('u32_to_nat')}(a: u32) -> u64 { a as u64 }\n`;
  if (ops.has('from_nat')) o += `fn ${rtId('u32_from_nat')}(n: u64) -> u32 { n as u32 }\n`;
  if (ops.has('popcount')) o += `fn ${rtId('u32_popcount')}(a: u32) -> u64 { a.count_ones() as u64 }\n`;
  if (ops.has('ctz')) o += `fn ${rtId('u32_ctz')}(a: u32) -> u64 { a.trailing_zeros() as u64 }\n`;
  if (ops.has('log2'))
    o += `fn ${rtId('u32_log2')}(a: u32) -> u64 { if a == 0 { 0 } else { (31 - a.leading_zeros()) as u64 } }\n`;
  return o;
}

export function emitRust(p: Program, module: string | null = null): string {
  const tagPreds = collectAdtTagPredRules(p.fns);
  const nullaryEqs = collectNullaryAdtEqRules(p.fns, tagPreds);
  const conds = collectCondInlineRules(p.fns);
  const copyAdts = computeCopyAdts(p.adts);
  const { roParams, roParamKinds, coldCloneRoParams } = computeBorrowedParams(
    p.fns,
    conds,
    tagPreds,
    nullaryEqs,
    copyAdts,
    p.laws,
  );
  const roWorkerFns = new Set<string>();
  let needsListAppend = false;
  let allAppendElemCopy = true;
  const scanExprCalls = (e: Expr): void => {
    if (e.k === 'append') {
      needsListAppend = true;
      if (!isCopyTyWith(e.el, copyAdts)) allAppendElemCopy = false;
    }
    if (e.k === 'call') {
      const exp = expandCondInlineCall(e, conds);
      if (exp !== null) {
        scanExprCalls(exp.cond);
        scanExprCalls(exp.trueExpr);
        scanExprCalls(exp.falseExpr);
        return;
      }
      if (roParams.has(e.f)) roWorkerFns.add(e.f);
    }
    for (const ch of children(e)) scanExprCalls(ch);
  };
  for (const fn of p.fns) {
    const tco = rsTcoCtxForFn(fn);
    const scanStmt = (st: typeof fn.body): void => {
      if (tco?.recordTrmc !== undefined) {
        const recStep = matchRecordTrmcStmt(st, tco.name, tco.recordTrmc);
        if (recStep !== null) {
          for (const a of recStep.selfArgs) scanExprCalls(a);
          for (const u of recStep.updates) {
            if (u.k === 'cons') scanExprCalls(u.elem);
            else if (u.k === 'add') scanExprCalls(u.delta);
          }
          return;
        }
      }
      if (st.k === 'let') {
        scanExprCalls(st.e);
        scanStmt(st.body);
      } else if (st.k === 'match') {
        for (const a of st.arms) scanStmt(a.body);
        if (st.dflt !== null) scanStmt(st.dflt);
      } else if (st.k === 'ret') {
        if (tco !== null && st.e.k === 'call' && st.e.f === tco.name) {
          for (const a of st.e.args) scanExprCalls(a);
          return;
        }
        if (tco?.trmcElTy !== undefined) {
          if (st.e.k === 'cons' && st.e.t.k === 'call' && st.e.t.f === tco.name) {
            scanExprCalls(st.e.h);
            for (const a of st.e.t.args) scanExprCalls(a);
            return;
          }
          if (st.e.k === 'append' && st.e.b.k === 'call' && st.e.b.f === tco.name) {
            scanExprCalls(st.e.a);
            for (const a of st.e.b.args) scanExprCalls(a);
            return;
          }
        }
        if (tco?.optionTrmc !== undefined) {
          const step = matchOptionTrmcStep(st.e, tco.name, tco.optionTrmc);
          if (step !== null) {
            scanExprCalls(step.elem);
            for (const a of step.selfArgs) scanExprCalls(a);
            return;
          }
        }
        if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
          const step = matchRightFoldStep(st.e, tco.name, tco.rightFold);
          if (step !== null) {
            for (const ce of step.capturedExprs) scanExprCalls(ce);
            for (const a of step.selfArgs) scanExprCalls(a);
            return;
          }
        }
        scanExprCalls(st.e);
      }
    };
    scanStmt(fn.body);
  }
  for (const l of p.laws) {
    for (const h of l.hyps) {
      scanExprCalls(h.a);
      scanExprCalls(h.b);
    }
    scanExprCalls(l.a);
    scanExprCalls(l.b);
  }
  setActiveRsRules({
    conds,
    tagPreds,
    nullaryEqs,
    copyAdts,
    roParams,
    roParamKinds,
    coldCloneRoParams,
    roWorkerFns,
  });

  let o =
    module !== null
      ? `// GENERATED by bend-emit from a checked Bend book. Do not edit.\n${module}#![allow(non_snake_case, non_camel_case_types, unused_variables, unused_mut, unused_parens, unused_comparisons, unreachable_code, dead_code, clippy::all, clippy::pedantic, clippy::nursery)]\nuse std::rc::Rc;\n\n`
      : '// GENERATED by bend-emit from a checked Bend book. Do not edit.\n#![allow(non_snake_case, non_camel_case_types, unused_variables, unused_mut, unused_parens, unused_comparisons, unreachable_code, dead_code)]\nuse std::rc::Rc;\n\n';
  o += '#[derive(Clone, PartialEq)]\npub enum List<T> { Nil, Con(T, Rc<List<T>>) }\n\n';
  o += rsNatHelpers(p.natOps);
  o += rsU32Helpers(p.u32Ops);
  if (needsListAppend) {
    const bound = allAppendElemCopy ? 'Copy' : 'Clone';
    const elemCopy = allAppendElemCopy ? '*h' : 'h.clone()';
    o += `fn ${rtId('list_append')}<T: ${bound}>(a: &List<T>, b: Rc<List<T>>) -> Rc<List<T>> {\n  if matches!(a, List::Nil) { return b; }\n  let mut xs = Vec::new(); let mut c: &List<T> = a;\n  while let List::Con(h, t) = c { xs.push(${elemCopy}); c = &**t; }\n  let mut r = b; for h in xs.into_iter().rev() { r = Rc::new(List::Con(h, r)); } r\n}\n`;
  }
  o += '\n';
  for (const a of p.adts) {
    const an = tyName(a);
    const rty = rsTy(a);
    const isRec = compilerState.recursiveAdts.has(an);
    const deriveTrait = copyAdts.has(an) ? '#[derive(Copy, Clone, PartialEq)]' : '#[derive(Clone, PartialEq)]';
    const ctors = adtCtors(a);
    o += `${deriveTrait}\npub enum ${an} { ${ctors
      .map((c) => (c.fields.length ? `${id(c.name)}(${c.fields.map((f) => rsTy(f.ty)).join(', ')})` : id(c.name)))
      .join(', ')} }\n`;
    o += `pub fn write_${an}(x: &${rty}, out: &mut String) {\n  match ${isRec ? '&**x' : 'x'} {\n${ctors
      .map((c) => {
        const fs = c.fields.map((_, i) => `f${i}`);
        const body = fs.length
          ? `{ out.push_str("${c.name}("); ${c.fields.map((f, i) => `${i ? `out.push(','); ` : ''}write_${tyName(f.ty)}(f${i}, out);`).join(' ')} out.push(')'); }`
          : `out.push_str("${c.name}"),`;
        return `    ${an}::${id(c.name)}${fs.length ? `(${fs.join(', ')})` : ''} => ${body}\n`;
      })
      .join('')}  }\n}\n`;
    o += `pub fn show_${an}(x: &${rty}) -> String { let mut s = String::new(); write_${an}(x, &mut s); s }\n\n`;
  }
  o +=
    'pub fn write_Nat(x: &u64, out: &mut String) { out.push_str(&x.to_string()); }\npub fn write_Bool(x: &bool, out: &mut String) { out.push_str(if *x { "true" } else { "false" }); }\n';
  o += 'pub fn show_Nat(x: &u64) -> String { x.to_string() }\npub fn show_Bool(x: &bool) -> String { x.to_string() }\n';
  if (p.hasU32) {
    o +=
      'pub fn write_U32(x: &u32, out: &mut String) { out.push_str(&x.to_string()); }\npub fn show_U32(x: &u32) -> String { x.to_string() }\n';
  }
  for (const l of p.lists) {
    if (l.k !== 'list') continue;
    o += `pub fn write_${tyName(l)}(x: &Rc<List<${rsTy(l.el)}>>, out: &mut String) {\n  out.push('['); let mut c: &List<${rsTy(l.el)}> = &**x; let mut first = true;\n  while let List::Con(h, t) = c { if !first { out.push(','); } first = false; write_${tyName(l.el)}(h, out); c = &**t; }\n  out.push(']');\n}\n`;
    o += `pub fn show_${tyName(l)}(x: &Rc<List<${rsTy(l.el)}>>) -> String { let mut s = String::new(); write_${tyName(l)}(x, &mut s); s }\n`;
  }
  for (const f of p.fns) {
    o += rsEmitFunction(f);
  }
  const fnByName = new Map(p.fns.map((f) => [f.name, f]));
  const emptyMoveSet: ReadonlySet<string> = new Set();
  for (const l of p.laws) {
    let lawA = l.a;
    let lawB = l.b;
    const cseLets: { readonly name: string; readonly ty: Ty; readonly expr: Expr }[] = [];
    let cseSeq = 0;
    for (;;) {
      const counts = new Map<string, { count: number; expr: Expr }>();
      const scanCse = (ex: Expr): void => {
        for (const ch of children(ex)) scanCse(ch);
        if (
          ex.k === 'call' &&
          ex.args.length > 0 &&
          !conds.has(ex.f) &&
          !tagPreds.has(ex.f) &&
          !nullaryEqs.has(ex.f) &&
          fnByName.has(ex.f)
        ) {
          const key = JSON.stringify(ex);
          const prev = counts.get(key);
          if (prev !== undefined) prev.count += 1;
          else counts.set(key, { count: 1, expr: ex });
        }
      };
      scanCse(lawA);
      scanCse(lawB);
      let pickedKey: string | null = null;
      let pickedExpr: Expr | null = null;
      for (const [k, entry] of counts) {
        if (entry.count >= 2) {
          pickedKey = k;
          pickedExpr = entry.expr;
          break;
        }
      }
      if (pickedKey === null || pickedExpr === null || pickedExpr.k !== 'call') break;
      const callee = fnByName.get(pickedExpr.f);
      if (callee === undefined) break;
      const cseName = `__law_cse_${cseSeq++}`;
      const varReplacement: Expr = { k: 'var', n: cseName, ty: callee.ret };
      const targetKey = pickedKey;
      const replaceExpr = (ex: Expr): Expr => {
        if (ex.k === 'call' && JSON.stringify(ex) === targetKey) return varReplacement;
        return withChildren(ex, replaceExpr);
      };
      cseLets.push({ name: cseName, ty: callee.ret, expr: pickedExpr });
      lawA = replaceExpr(lawA);
      lawB = replaceExpr(lawB);
    }

    const lawOwned = new Set(l.params.filter((x) => !rsIsCopyTy(x.ty)).map((x) => x.name));
    for (const c of cseLets) {
      if (!rsIsCopyTy(c.ty)) lawOwned.add(c.name);
    }
    const lawScope: RsScope = { ...EMPTY_RS_SCOPE, ownedVars: lawOwned };
    const bIsDirectParamBorrow = lawB.k === 'var' && lawOwned.has(lawB.n) && rsCountRawOwnedExpr(lawA, lawB.n) > 0;
    const aIsDirectParamBorrow =
      !bIsDirectParamBorrow && lawA.k === 'var' && lawOwned.has(lawA.n) && rsCountRawOwnedExpr(lawB, lawA.n) > 0;
    let evalBFirst = false;
    let aBorrowsMovedByB = false;
    const trackedLawVars = [
      ...l.params.map((x) => ({ name: x.name, ty: x.ty })),
      ...cseLets.map((c) => ({ name: c.name, ty: c.ty })),
    ];
    for (const param of trackedLawVars) {
      if (rsIsCopyTy(param.ty)) continue;
      const aOwned =
        aIsDirectParamBorrow && param.name === (lawA.k === 'var' ? lawA.n : '')
          ? 0
          : rsCountRawOwnedExpr(lawA, param.name);
      const bOwned =
        bIsDirectParamBorrow && param.name === (lawB.k === 'var' ? lawB.n : '')
          ? 0
          : rsCountRawOwnedExpr(lawB, param.name);
      if (aOwned === 0 && exprReadsVar(lawA, param.name) && bOwned > 0) aBorrowsMovedByB = true;
      if (bOwned === 0 && exprReadsVar(lawB, param.name) && aOwned > 0) evalBFirst = true;
    }
    if (aBorrowsMovedByB) evalBFirst = false;
    const lawExprs: Expr[] = [];
    for (const h of l.hyps) {
      lawExprs.push(h.a, h.b);
    }
    for (const c of cseLets) {
      lawExprs.push(c.expr);
    }
    if (bIsDirectParamBorrow) {
      lawExprs.push(lawA);
    } else if (aIsDirectParamBorrow) {
      lawExprs.push(lawB);
    } else if (evalBFirst) {
      lawExprs.push(lawB, lawA);
    } else {
      lawExprs.push(lawA, lawB);
    }
    const lawRem = rsBuildRemMoves(lawExprs, 'exit', null, lawScope);
    o += `\npub fn law_${id(l.name)}(${l.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ')}) -> (bool, String) {\n`;
    for (const h of l.hyps)
      o += `  if ${rsShow(h.ty, `(${rsExpr(h.a, emptyMoveSet, lawRem, lawScope)})`)} != ${rsShow(h.ty, `(${rsExpr(h.b, emptyMoveSet, lawRem, lawScope)})`)} { return (true, "vacuous".to_string()); }\n`;
    for (const c of cseLets) {
      o += `  let ${c.name}: ${rsTy(c.ty)} = ${rsExpr(c.expr, emptyMoveSet, lawRem, lawScope)};\n`;
    }
    if (bIsDirectParamBorrow && lawB.k === 'var') {
      const sbCode = rsShow(l.ty, lawB.n);
      const aCode = rsExpr(lawA, emptyMoveSet, lawRem, lawScope);
      o += `  let sb = ${sbCode};\n  let a = ${aCode};\n  let sa = ${rsShow(l.ty, 'a')};\n  (sa == sb, sa)\n}\n`;
    } else if (aIsDirectParamBorrow && lawA.k === 'var') {
      const saCode = rsShow(l.ty, lawA.n);
      const bCode = rsExpr(lawB, emptyMoveSet, lawRem, lawScope);
      o += `  let sa = ${saCode};\n  let b = ${bCode};\n  (sa == ${rsShow(l.ty, 'b')}, sa)\n}\n`;
    } else {
      if (evalBFirst) {
        const bCode = rsExpr(lawB, emptyMoveSet, lawRem, lawScope);
        const aCode = rsExpr(lawA, emptyMoveSet, lawRem, lawScope);
        o += `  let b = ${bCode};\n  let a = ${aCode};\n`;
      } else {
        const aCode = rsExpr(lawA, emptyMoveSet, lawRem, lawScope);
        const bCode = rsExpr(lawB, emptyMoveSet, lawRem, lawScope);
        o += `  let a = ${aCode};\n  let b = ${bCode};\n`;
      }
      o += `  let sa = ${rsShow(l.ty, 'a')};\n  (sa == ${rsShow(l.ty, 'b')}, sa)\n}\n`;
    }
  }
  if (module !== null) return o + emitRustCorpus(p);
  o +=
    '\nfn main() {\n  let allow_vacuous = std::env::args().any(|a| a == "--allow-vacuous");\n  let mut failed = 0u64;\n';
  p.laws.forEach((l, li) => {
    const cs = p.cases.get(l.name) ?? [];
    o += `  {\n    let mut pass = 0u64; let mut tested = 0u64; let mut vacuous = 0u64; let n = ${cs.length}u64;\n`;
    cs.forEach((row, i) => {
      o += `    { let (ok, v) = law_${id(l.name)}(${row.map((v) => rsExpr(valExpr(v))).join(', ')}); println!("law ${l.name} ${i} {} {}", ok, v); if !ok { tested += 1; } else if v == "vacuous" { pass += 1; vacuous += 1; } else { pass += 1; tested += 1; } }\n`;
    });
    o += `    println!("summary ${l.name} {}/{} ${l.proven ? 'proven' : 'open'} tested={} vacuous={}", pass, n, tested, vacuous);\n`;
    o += `    ${l.params.length > 0 ? `let mut r = Rng(${seedOf(li)}); ` : ''}let mut ppass = 0u64; let mut ptested = 0u64; let mut pvacuous = 0u64;\n`;
    o += `    for i in 0..${p.props} { ${l.params.map((x) => `let ${x.name} = gen_${tyName(x.ty)}(&mut r, ${p.propLen}); `).join('')}let (ok, v) = law_${id(l.name)}(${l.params.map((x) => x.name).join(', ')}); println!("prop ${l.name} {} {} {}", i, ok, v); if !ok { ptested += 1; } else if v == "vacuous" { ppass += 1; pvacuous += 1; } else { ppass += 1; ptested += 1; } }\n`;
    o += `    println!("propsummary ${l.name} {}/${p.props} tested={} vacuous={}", ppass, ptested, pvacuous);\n`;
    o += `    let tot = n + ${p.props}u64; let tot_tested = tested + ptested; let tot_vacuous = vacuous + pvacuous; let law_failed = (n - pass) + (${p.props}u64 - ppass);\n`;
    o += `    println!("definedness ${l.name} total={} tested={} vacuous={} failed={}", tot, tot_tested, tot_vacuous, law_failed);\n`;
    o += '    failed += law_failed; if !allow_vacuous && tot > 0 && tot_tested == 0 { failed += 1; }\n  }\n';
  });
  o += '  std::process::exit(if failed == 0 { 0 } else { 1 });\n}\n';
  o += `\nstruct Rng(u64);\nimpl Rng { fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(${MIX.inc}); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(${MIX.m1}); z = (z ^ (z >> 27)).wrapping_mul(${MIX.m2}); z ^ (z >> 31) } }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += 'fn gen_Nat(r: &mut Rng, _m: u64) -> u64 { r.next() % 3 }\n';
    else if (t.k === 'u32') o += 'fn gen_U32(r: &mut Rng, _m: u64) -> u32 { (r.next() & 0xffff_ffff) as u32 }\n';
    else if (t.k === 'bool') o += 'fn gen_Bool(r: &mut Rng, _m: u64) -> bool { r.next() % 2 == 0 }\n';
    else if (t.k === 'list')
      o += `fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} { let k = r.next() % (m + 1); let mut xs = Vec::new(); for _ in 0..k { xs.push(gen_${tyName(t.el)}(r, 3)); } let mut l: ${rsTy(t)} = Rc::new(List::Nil); for x in xs.into_iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(n);
      const wrap = (body: string): string => (isRec ? `Rc::new(${body})` : body);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `let f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}${wrap(`${n}::${id(c.name)}${c.fields.length ? `(${c.fields.map((_, j) => `f${j}`).join(', ')})` : ''}`)}`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} {\n  let d = if m > 3 { 3 } else { m };\n  if d == 0 {\n    match r.next() % ${base.length} {\n${base.map((c, i) => `      ${i === base.length - 1 ? '_' : String(i)} => { ${arm(c, '0')} }\n`).join('')}    }\n  } else {\n    match r.next() % ${cs.length} {\n${cs.map((c, i) => `      ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, 'd - 1')} }\n`).join('')}    }\n  }\n}\n`;
      } else {
        o += `fn gen_${n}(r: &mut Rng, _m: u64) -> ${rsTy(t)} {\n  match r.next() % ${cs.length} {\n${cs.map((c, i) => `    ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, '3')} }\n`).join('')}  }\n}\n`;
      }
    }
  }
  return o;
}

export function emitRustCorpus(p: Program): string {
  let o = `\npub struct Rng(pub u64);\nimpl Rng { pub fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(${MIX.inc}); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(${MIX.m1}); z = (z ^ (z >> 27)).wrapping_mul(${MIX.m2}); z ^ (z >> 31) } }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += 'pub fn gen_Nat(r: &mut Rng, _m: u64) -> u64 { r.next() % 3 }\n';
    else if (t.k === 'u32') o += 'pub fn gen_U32(r: &mut Rng, _m: u64) -> u32 { (r.next() & 0xffff_ffff) as u32 }\n';
    else if (t.k === 'bool') o += 'pub fn gen_Bool(r: &mut Rng, _m: u64) -> bool { r.next() % 2 == 0 }\n';
    else if (t.k === 'list')
      o += `pub fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} { let k = r.next() % (m + 1); let mut xs = Vec::new(); for _ in 0..k { xs.push(gen_${tyName(t.el)}(r, 3)); } let mut l: ${rsTy(t)} = Rc::new(List::Nil); for x in xs.into_iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(n);
      const wrap = (body: string): string => (isRec ? `Rc::new(${body})` : body);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `let f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}${wrap(`${n}::${id(c.name)}${c.fields.length ? `(${c.fields.map((_, j) => `f${j}`).join(', ')})` : ''}`)}`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `pub fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} {\n  let d = if m > 3 { 3 } else { m };\n  if d == 0 {\n    match r.next() % ${base.length} {\n${base.map((c, i) => `      ${i === base.length - 1 ? '_' : String(i)} => { ${arm(c, '0')} }\n`).join('')}    }\n  } else {\n    match r.next() % ${cs.length} {\n${cs.map((c, i) => `      ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, 'd - 1')} }\n`).join('')}    }\n  }\n}\n`;
      } else {
        o +=
          `fn gen_${n}(r: &mut Rng, _m: u64) -> ${rsTy(t)} {\n  match r.next() % ${cs.length} {\n${cs.map((c, i) => `    ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, '3')} }\n`).join('')}  }\n}\n`.replace(
            'fn gen_',
            'pub fn gen_',
          );
      }
    }
  }
  if (p.laws.length > 0) {
    o +=
      '\n#[derive(Clone, Copy, Debug, PartialEq, Eq)]\npub struct LawStats { pub total: u64, pub tested: u64, pub vacuous: u64, pub failed: u64 }\nimpl LawStats {\n  pub fn is_vacuous(&self) -> bool { self.total > 0 && self.tested == 0 }\n  pub fn passed(&self) -> bool { self.failed == 0 && !self.is_vacuous() }\n}\n';
  }
  p.laws.forEach((l, li) => {
    const tys = l.params.map((x) => rsTy(x.ty));
    const tuple = tys.length === 1 ? `(${tys[0]},)` : `(${tys.join(', ')})`;
    const rows = p.cases.get(l.name) ?? [];
    const formatRow = (row: Val[]): string =>
      row.length === 0
        ? '()'
        : row.length === 1
          ? `(${row[0] !== undefined ? rsExpr(valExpr(row[0])) : ''},)`
          : `(${row.map((v) => rsExpr(valExpr(v))).join(', ')})`;
    const corpusBlock =
      rows.length === 0 ? '{ vec![] }' : `{\n  vec![\n${rows.map((row) => `    ${formatRow(row)},\n`).join('')}  ]\n}`;
    o += `\n/// ${l.name} (${l.proven ? 'proven' : 'open'}): ${rows.length} enumerated cases.\npub fn corpus_${id(l.name)}() -> Vec<${tuple}> ${corpusBlock}\n`;
    o += `/// ${l.name}'s seed and draw size: the same stream every target draws.\npub const SEED_${id(l.name).toUpperCase()}: u64 = ${seedOf(li)};\npub const PROPS_${id(l.name).toUpperCase()}: u64 = ${p.props};\npub const PROP_LEN_${id(l.name).toUpperCase()}: u64 = ${p.propLen};\n`;
    const pat =
      l.params.length === 0
        ? '()'
        : l.params.length === 1
          ? `(${l.params[0]?.name},)`
          : `(${l.params.map((x) => x.name).join(', ')})`;
    const argList = l.params.map((x) => x.name).join(', ');
    if (l.params.length === 0) {
      o += `pub fn check_${id(l.name)}_definedness() -> LawStats {\n  let runs = (corpus_${id(l.name)}().len() as u64) + PROPS_${id(l.name).toUpperCase()};\n  if runs == 0 { return LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 }; }\n  let (ok, v) = law_${id(l.name)}();\n  if !ok { LawStats { total: runs, tested: runs, vacuous: 0, failed: runs } } else if v == "vacuous" { LawStats { total: runs, tested: 0, vacuous: runs, failed: 0 } } else { LawStats { total: runs, tested: runs, vacuous: 0, failed: 0 } }\n}\n`;
    } else {
      o += `pub fn check_${id(l.name)}_definedness() -> LawStats {\n  let mut s = LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 };\n  for ${pat} in corpus_${id(l.name)}() {\n    let (ok, v) = law_${id(l.name)}(${argList});\n    s.total += 1; if !ok { s.failed += 1; s.tested += 1; } else if v == "vacuous" { s.vacuous += 1; } else { s.tested += 1; }\n  }\n  let mut r = Rng(SEED_${id(l.name).toUpperCase()});\n  for _ in 0..PROPS_${id(l.name).toUpperCase()} {\n    ${l.params.map((x) => `let ${x.name} = gen_${tyName(x.ty)}(&mut r, PROP_LEN_${id(l.name).toUpperCase()}); `).join('')}let (ok, v) = law_${id(l.name)}(${argList});\n    s.total += 1; if !ok { s.failed += 1; s.tested += 1; } else if v == "vacuous" { s.vacuous += 1; } else { s.tested += 1; }\n  }\n  s\n}\n`;
    }
  });
  return o;
}
