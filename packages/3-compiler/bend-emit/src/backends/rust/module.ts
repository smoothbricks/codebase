// Rust module, standalone runner, and corpus driver emitter.
import { adtCtors } from '../../phases/frontend.js';
import {
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
  expandCondInlineCall,
} from '../../phases/interproc-superopt.js';
import {
  children,
  compilerState,
  type Expr,
  exprReadsVar,
  id,
  type NatBinOp,
  type NatUnOp,
  type Program,
  rtId,
  seedOf,
  type Ty,
  tyName,
  type U32Op,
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
import { emitRustCorpus, emitRustGenerators } from './corpus.js';
import { detectCowListTrmc, type RsCowListSpec, rsCowSnocHelper } from './cow-list-trmc.js';
import { rsEmitFunction, rsExpr } from './emit-fn.js';
import { rsZeroCloneDup } from './types.js';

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
      if (nullaryEqs.has(e.f) && e.args.length === 2) {
        for (const ch of e.args) scanExprCalls(ch);
        return;
      }
      if (tagPreds.has(e.f) && e.args.length === 1) {
        for (const ch of e.args) scanExprCalls(ch);
        return;
      }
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
  const fnByName = new Map(p.fns.map((f) => [f.name, f]));
  const scanQueue: string[] = p.fns.map((f) => f.name);
  for (const l of p.laws) {
    for (const h of l.hyps) {
      scanExprCalls(h.a);
      scanExprCalls(h.b);
    }
    scanExprCalls(l.a);
    scanExprCalls(l.b);
  }
  const visitedFns = new Set<string>();
  while (scanQueue.length > 0) {
    const fnKey = scanQueue.pop();
    if (fnKey === undefined || visitedFns.has(fnKey)) continue;
    visitedFns.add(fnKey);
    const fn = fnByName.get(fnKey);
    if (fn === undefined) continue;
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
            if (tco.rightFold.k === 'call') {
              if (roParams.has(tco.rightFold.stepFn)) roWorkerFns.add(tco.rightFold.stepFn);
            }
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
  const cowListSpecs = new Map<string, RsCowListSpec>();
  let needsCowSnocHelper = false;
  for (const fn of p.fns) {
    if (coldCloneRoParams.has(fn.name)) continue;
    const spec = detectCowListTrmc(fn, roParams.get(fn.name), roParamKinds.get(fn.name), roWorkerFns.has(fn.name));
    if (spec !== null) {
      cowListSpecs.set(fn.name, spec);
      if (spec.pureSnocElemParam !== null) needsCowSnocHelper = true;
      if (spec.needsRoWorker) roWorkerFns.add(fn.name);
    }
  }
  setActiveRsRules({
    conds,
    tagPreds,
    nullaryEqs,
    copyAdts,
    roParams,
    roParamKinds,
    coldCloneRoParams,
    cowListSpecs,
    roWorkerFns,
  });

  let o =
    module !== null
      ? `// GENERATED by bend-emit from a checked Bend book. Do not edit.\n${module}#![allow(non_snake_case, non_camel_case_types, unused_variables, unused_mut, unused_parens, unused_comparisons, unreachable_code, dead_code, clippy::all, clippy::pedantic, clippy::nursery)]\nuse std::rc::Rc;\n\n`
      : '// GENERATED by bend-emit from a checked Bend book. Do not edit.\n#![allow(non_snake_case, non_camel_case_types, unused_variables, unused_mut, unused_parens, unused_comparisons, unreachable_code, dead_code)]\nuse std::rc::Rc;\n\n';
  o += '#[derive(Clone, PartialEq)]\npub enum List<T> { Nil, Con(T, Rc<List<T>>) }\n\n';
  o += rsNatHelpers(p.natOps);
  o += rsU32Helpers(p.u32Ops);
  if (needsCowSnocHelper) {
    o += rsCowSnocHelper();
  }
  if (needsListAppend) {
    const bound = allAppendElemCopy ? 'Copy' : 'Clone';
    const elemCopy = allAppendElemCopy ? '*h' : 'h.clone()';
    o += `fn ${rtId('list_append')}<T: ${bound}>(a: &List<T>, b: Rc<List<T>>) -> Rc<List<T>> {\n  if matches!(a, List::Nil) { return b; }\n  let mut xs = Vec::new(); let mut c: &List<T> = a;\n  while let List::Con(h, t) = c { xs.push(${elemCopy}); c = &**t; }\n  let mut r = b; for h in xs.into_iter().rev() { r = Rc::new(List::Con(h, r)); } r\n}\n`;
  }
  o += '\n';
  if (p.adts.length > 0 || p.lists.length > 0) {
    o +=
      "fn __show<T>(x: &T, wf: fn(&T, &mut String)) -> String { let mut s = String::new(); wf(x, &mut s); s }\n#[inline] fn __wc<T>(x: &T, out: &mut String, wf: fn(&T, &mut String)) { out.push(','); wf(x, out); }\n";
  }
  for (const a of p.adts) {
    const an = tyName(a);
    const rty = rsTy(a);
    const isRec = compilerState.recursiveAdts.has(an);
    const deriveTrait = copyAdts.has(an) ? '#[derive(Copy, Clone, PartialEq)]' : '#[derive(Clone, PartialEq)]';
    const ctors = adtCtors(a);
    o += `${deriveTrait}\npub enum ${an} { ${ctors
      .map((c) => (c.fields.length ? `${id(c.name)}(${c.fields.map((f) => rsTy(f.ty)).join(', ')})` : id(c.name)))
      .join(', ')} }\n`;
    if (ctors.length === 1 && ctors[0] !== undefined) {
      const c = ctors[0];
      const fs = c.fields.map((_, i) => `f${i}`);
      const body = fs.length
        ? `let ${an}::${id(c.name)}(${fs.join(', ')}) = ${isRec ? '&**x' : 'x'}; out.push_str("${c.name}("); ${c.fields.map((f, i) => (i ? `__wc(f${i}, out, write_${tyName(f.ty)});` : `write_${tyName(f.ty)}(f${i}, out);`)).join(' ')} out.push(')');`
        : `out.push_str("${c.name}");`;
      o += `pub fn write_${an}(x: &${rty}, out: &mut String) { ${body} }\n`;
    } else {
      o += `pub fn write_${an}(x: &${rty}, out: &mut String) { match ${isRec ? '&**x' : 'x'} { ${ctors
        .map((c) => {
          const fs = c.fields.map((_, i) => `f${i}`);
          const body = fs.length
            ? `{ out.push_str("${c.name}("); ${c.fields.map((f, i) => (i ? `__wc(f${i}, out, write_${tyName(f.ty)});` : `write_${tyName(f.ty)}(f${i}, out);`)).join(' ')} out.push(')'); }`
            : `out.push_str("${c.name}"),`;
          return `${an}::${id(c.name)}${fs.length ? `(${fs.join(', ')})` : ''} => ${body}`;
        })
        .join(' ')} } }\n`;
    }
    o += `pub fn show_${an}(x: &${rty}) -> String { __show(x, write_${an}) }\n`;
  }
  o +=
    'pub fn write_Nat(x: &u64, out: &mut String) { out.push_str(&x.to_string()); }\npub fn write_Bool(x: &bool, out: &mut String) { out.push_str(if *x { "true" } else { "false" }); }\n';
  o += 'pub fn show_Nat(x: &u64) -> String { x.to_string() }\npub fn show_Bool(x: &bool) -> String { x.to_string() }\n';
  if (p.hasU32) {
    o +=
      'pub fn write_U32(x: &u32, out: &mut String) { out.push_str(&x.to_string()); }\npub fn show_U32(x: &u32) -> String { x.to_string() }\n';
  }
  const listTys: (Ty & { readonly k: 'list' })[] = [];
  for (const l of p.lists) if (l.k === 'list') listTys.push(l);
  if (listTys.length > 0) {
    o +=
      "fn __write_list<T>(x: &List<T>, out: &mut String, wf: fn(&T, &mut String)) { out.push('['); let mut c = x; let mut first = true; while let List::Con(h, t) = c { if !first { out.push(','); } first = false; wf(h, out); c = &**t; } out.push(']'); }\n";
  }
  for (const l of listTys) {
    o += `pub fn write_${tyName(l)}(x: &Rc<List<${rsTy(l.el)}>>, out: &mut String) { __write_list(&**x, out, write_${tyName(l.el)}); }\n`;
    o += `pub fn show_${tyName(l)}(x: &Rc<List<${rsTy(l.el)}>>) -> String { __show(x, write_${tyName(l)}) }\n`;
  }
  for (const f of p.fns) {
    o += rsEmitFunction(f);
  }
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

    const buildLawBody = (asCodeOnly: boolean): string => {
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
      for (const h of l.hyps) lawExprs.push(h.a, h.b);
      for (const c of cseLets) lawExprs.push(c.expr);
      if (bIsDirectParamBorrow) lawExprs.push(lawA);
      else if (aIsDirectParamBorrow) lawExprs.push(lawB);
      else if (evalBFirst) lawExprs.push(lawB, lawA);
      else lawExprs.push(lawA, lawB);
      const lawRem = rsBuildRemMoves(lawExprs, 'exit', null, lawScope);
      let body = '';
      const vacRet = asCodeOnly ? '2u8' : '(true, "vacuous".to_string())';
      for (const h of l.hyps) {
        body += `  if (${rsExpr(h.a, emptyMoveSet, lawRem, lawScope)}) != (${rsExpr(h.b, emptyMoveSet, lawRem, lawScope)}) { return ${vacRet}; }\n`;
      }
      for (const c of cseLets) {
        body += `  let ${c.name}: ${rsTy(c.ty)} = ${rsExpr(c.expr, emptyMoveSet, lawRem, lawScope)};\n`;
      }
      if (bIsDirectParamBorrow && lawB.k === 'var') {
        const aCode = rsExpr(lawA, emptyMoveSet, lawRem, lawScope);
        body += `  let __b_hold = ${rsZeroCloneDup(l.ty, `&${lawB.n}`)};\n  let a = ${aCode};\n`;
        body += asCodeOnly ? '  u8::from(a == __b_hold)\n' : `  (a == __b_hold, ${rsShow(l.ty, 'a')})\n`;
      } else if (aIsDirectParamBorrow && lawA.k === 'var') {
        const bCode = rsExpr(lawB, emptyMoveSet, lawRem, lawScope);
        body += `  let __a_hold = ${rsZeroCloneDup(l.ty, `&${lawA.n}`)};\n  let b = ${bCode};\n`;
        body += asCodeOnly ? '  u8::from(__a_hold == b)\n' : `  (__a_hold == b, ${rsShow(l.ty, '__a_hold')})\n`;
      } else {
        if (evalBFirst) {
          const bCode = rsExpr(lawB, emptyMoveSet, lawRem, lawScope);
          const aCode = rsExpr(lawA, emptyMoveSet, lawRem, lawScope);
          body += `  let b = ${bCode};\n  let a = ${aCode};\n`;
        } else if (lawB.k === 'bool') {
          const aCode = rsExpr(lawA, emptyMoveSet, lawRem, lawScope);
          if (asCodeOnly) {
            body += lawB.v ? `  u8::from(${aCode})\n` : `  u8::from(!(${aCode}))\n`;
          } else {
            body += `  let a = ${aCode};\n  (${lawB.v ? 'a' : '!a'}, ${rsShow(l.ty, 'a')})\n`;
          }
          return body;
        } else if (
          asCodeOnly &&
          (lawB.k === 'nat' || lawB.k === 'u32' || (lawB.k === 'ctor' && lawB.args.length === 0))
        ) {
          const aCode = rsExpr(lawA, emptyMoveSet, lawRem, lawScope);
          const bCode = rsExpr(lawB, emptyMoveSet, lawRem, lawScope);
          body += `  u8::from((${aCode}) == ${bCode})\n`;
          return body;
        } else {
          const aCode = rsExpr(lawA, emptyMoveSet, lawRem, lawScope);
          const bCode = rsExpr(lawB, emptyMoveSet, lawRem, lawScope);
          body += `  let a = ${aCode};\n  let b = ${bCode};\n`;
        }
        body += asCodeOnly ? '  u8::from(a == b)\n' : `  (a == b, ${rsShow(l.ty, 'a')})\n`;
      }
      return body;
    };

    const paramSig = l.params.map((x) => `${x.name}: ${rsTy(x.ty)}`).join(', ');
    o += `\npub fn law_${id(l.name)}(${paramSig}) -> (bool, String) {\n${buildLawBody(false)}}\n`;
    if (module !== null) {
      o += `fn __eval_${id(l.name)}(${paramSig}) -> u8 {\n${buildLawBody(true)}}\n`;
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
  return o + emitRustGenerators(p, false);
}

export { emitRustCorpus } from './corpus.js';
