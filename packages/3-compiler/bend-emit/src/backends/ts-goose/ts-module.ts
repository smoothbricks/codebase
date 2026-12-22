// TypeScript module, DAG-shared corpus, machine driver, and standalone law runner emitter.
import { adtCtors, baseCtorsOf } from '../../phases/frontend.js';
import {
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
} from '../../phases/interproc-superopt.js';
import {
  children,
  compilerState,
  type CtorInfo,
  type Expr,
  genTys,
  id,
  MIX,
  type Program,
  rtId,
  seedOf,
  showVal,
  type TcoCtx,
  type Ty,
  tyHasRecAdt,
  tyName,
  type Val,
  valExpr,
  withChildren,
} from '../../phases/ir.js';
import { matchRightFoldStep } from '../../phases/loop-superopt.js';
import { setActiveTsRules, tsExpr, tsNatHelpers, tsStmt, tsTy, tsU32Helpers } from './ts-expr-stmt.js';

function tsGens(p: Program, ex: string): string {
  let o = `\nconst M64 = (1n << 64n) - 1n;\n${ex}class Rng { s: bigint; constructor(seed: bigint) { this.s = seed; } next(): bigint { this.s = (this.s + ${MIX.inc}n) & M64; let z = this.s; z = ((z ^ (z >> 30n)) * ${MIX.m1}n) & M64; z = ((z ^ (z >> 27n)) * ${MIX.m2}n) & M64; return z ^ (z >> 31n); } }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += `${ex}function gen_Nat(r: Rng, _m: number): number { return Number(r.next() % 3n); }\n`;
    else if (t.k === 'u32')
      o += `${ex}function gen_U32(r: Rng, _m: number): number { return Number(r.next() & 0xffffffffn); }\n`;
    else if (t.k === 'bool')
      o += `${ex}function gen_Bool(r: Rng, _m: number): boolean { return r.next() % 2n === 0n; }\n`;
    else if (t.k === 'list')
      o += `${ex}function gen_${n}(r: Rng, m: number): ${tsTy(t)} { const k = Number(r.next() % BigInt(m + 1)); const xs: ${tsTy(t.el)}[] = []; for (let j = 0; j < k; j++) xs.push(gen_${tyName(t.el)}(r, 3)); let l: ${tsTy(t)} = NIL; for (let j = xs.length - 1; j >= 0; j--) { const h = xs[j]; if (h === undefined) throw new Error("index"); l = { $: "Con", head: h, tail: l }; } return l; }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(n);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `const f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}return { $: "${c.name}"${c.fields.map((f, j) => `, ${f.name}: f${j}`).join('')} };`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `${ex}function gen_${n}(r: Rng, m: number): ${n} {\n  const d = m > 3 ? 3 : m;\n  if (d === 0) {\n    const c = r.next() % ${base.length}n;\n${base.map((c, i) => `    if (c === ${i}n) { ${arm(c, '0')} }\n`).join('')}    throw new Error("gen");\n  }\n  const c = r.next() % ${cs.length}n;\n${cs.map((c, i) => `  if (c === ${i}n) { ${arm(c, 'd - 1')} }\n`).join('')}  throw new Error("gen");\n}\n`;
      } else {
        o += `${ex}function gen_${n}(r: Rng, _m: number): ${n} {\n  const c = r.next() % ${cs.length}n;\n${cs.map((c, i) => `  if (c === ${i}n) { ${arm(c, '3')} }\n`).join('')}  throw new Error("gen");\n}\n`;
      }
    }
  }
  return o;
}

export function emitTsCorpus(p: Program): string {
  let o = '';
  if (p.laws.length > 0) {
    o +=
      '\nexport interface LawStats { readonly total: number; readonly tested: number; readonly vacuous: number; readonly failed: number; readonly isVacuous: boolean; readonly passed: boolean; }\n';
  }
  interface TsValPool {
    readonly key: string;
    readonly tsType: string;
    readonly entries: string[];
    readonly indexByCode: Map<string, number>;
  }
  const pools: TsValPool[] = [];
  const poolByKey = new Map<string, TsValPool>();
  const ensurePool = (t: Ty): TsValPool => {
    const key = tyName(t);
    let pool = poolByKey.get(key);
    if (pool === undefined) {
      pool = { key, tsType: tsTy(t), entries: [], indexByCode: new Map() };
      poolByKey.set(key, pool);
      pools.push(pool);
    }
    return pool;
  };
  const isScalarTy = (t: Ty): boolean => t.k === 'nat' || t.k === 'u32' || t.k === 'bool';
  const scalarTsExpr = (v: Val): string => {
    if ('nat' in v) return String(v.nat);
    if ('u32' in v) return String(v.u32 >>> 0);
    if ('bool' in v) return String(v.bool);
    return tsExpr(valExpr(v));
  };
  let needsClist = false;
  const internTsStructured = (v: Val, t: Ty): number => {
    let rhs: string;
    if ('list' in v && t.k === 'list') {
      if (v.list.length === 0) {
        rhs = 'NIL';
      } else {
        needsClist = true;
        const elExprs = v.list.map((ev) =>
          isScalarTy(t.el) ? scalarTsExpr(ev) : `__cval_${tyName(t.el)}(${internTsStructured(ev, t.el)})`,
        );
        rhs = `__clist([${elExprs.join(', ')}])`;
      }
    } else if ('ctor' in v && t.k === 'adt') {
      const cInfo = adtCtors(t).find((c) => c.name === v.ctor);
      const fields =
        cInfo !== undefined
          ? cInfo.fields.map((f, fi) => {
              const av = v.args[fi];
              if (av === undefined) return '';
              const fExpr = isScalarTy(f.ty)
                ? scalarTsExpr(av)
                : `__cval_${tyName(f.ty)}(${internTsStructured(av, f.ty)})`;
              return `, ${f.name}: ${fExpr}`;
            })
          : [];
      rhs = `{ $: ${JSON.stringify(v.ctor)}${fields.join('')} }`;
    } else {
      rhs = tsExpr(valExpr(v));
    }
    const pool = ensurePool(t);
    let idx = pool.indexByCode.get(rhs);
    if (idx === undefined) {
      idx = pool.entries.length;
      pool.entries.push(rhs);
      pool.indexByCode.set(rhs, idx);
    }
    return idx;
  };

  const lawBodies: string[] = [];
  p.laws.forEach((l, li) => {
    const tuple = `[${l.params.map((x) => tsTy(x.ty)).join(', ')}]`;
    const rows = p.cases.get(l.name) ?? [];
    const useIndexed = rows.length >= 16 && l.params.some((x) => !isScalarTy(x.ty));
    let corpusBlock: string;
    if (rows.length === 0) {
      corpusBlock = '{ return []; }';
    } else if (useIndexed) {
      const flatCells: string[] = [];
      for (const row of rows) {
        row.forEach((v, pi) => {
          const pt = l.params[pi]?.ty;
          if (pt === undefined) return;
          if (pt.k === 'nat' && 'nat' in v) flatCells.push(String(v.nat));
          else if (pt.k === 'u32' && 'u32' in v) flatCells.push(String(v.u32 >>> 0));
          else if (pt.k === 'bool' && 'bool' in v) flatCells.push(v.bool ? '1' : '0');
          else flatCells.push(String(internTsStructured(v, pt)));
        });
      }
      const kCols = l.params.length;
      const colExprs = l.params.map((x, pi) => {
        const cell = pi === 0 ? '(ROWS[i] ?? 0)' : `(ROWS[i + ${pi}] ?? 0)`;
        if (x.ty.k === 'nat') return cell;
        if (x.ty.k === 'u32') return `(${cell} >>> 0)`;
        if (x.ty.k === 'bool') return `${cell} !== 0`;
        return `__cval_${tyName(x.ty)}(${cell})`;
      });
      corpusBlock = `{\n  const ROWS: readonly number[] = [\n    ${flatCells.join(', ')}\n  ];\n  const out: ${tuple}[] = [];\n  for (let i = 0; i < ROWS.length; i += ${kCols}) {\n    out.push([${colExprs.join(', ')}]);\n  }\n  return out;\n}`;
    } else {
      corpusBlock = `{\n  return [\n${rows.map((row) => `    [${row.map((v) => tsExpr(valExpr(v))).join(', ')}],\n`).join('')}  ];\n}`;
    }
    let lb = `\n/** ${l.name} (${l.proven ? 'proven' : 'open'}): ${rows.length} enumerated cases. */\nexport function corpus_${id(l.name)}(): ${tuple}[] ${corpusBlock}\n`;
    lb += `/** ${l.name}'s seed and draw size: the same stream every target draws. */\nexport const SEED_${id(l.name).toUpperCase()} = ${seedOf(li)}n;\nexport const PROPS_${id(l.name).toUpperCase()} = ${p.props};\nexport const PROP_LEN_${id(l.name).toUpperCase()} = ${p.propLen};\n`;
    const pat = `[${l.params.map((x) => x.name).join(', ')}]`;
    const argList = l.params.map((x) => x.name).join(', ');
    if (l.params.length === 0) {
      lb += `export function check_${id(l.name)}_definedness(): LawStats {\n  const runs = corpus_${id(l.name)}().length + PROPS_${id(l.name).toUpperCase()};\n  if (runs === 0) return { total: 0, tested: 0, vacuous: 0, failed: 0, isVacuous: false, passed: true };\n  const [ok, v] = law_${id(l.name)}();\n  const total = runs;\n  const failed = !ok ? runs : 0;\n  const vacuous = ok && v === "vacuous" ? runs : 0;\n  const tested = !ok || v !== "vacuous" ? runs : 0;\n  const isVacuous = total > 0 && tested === 0;\n  return { total, tested, vacuous, failed, isVacuous, passed: failed === 0 && !isVacuous };\n}\n`;
    } else {
      lb += `export function check_${id(l.name)}_definedness(): LawStats {\n  let total = 0; let tested = 0; let vacuous = 0; let failed = 0;\n  for (const ${pat} of corpus_${id(l.name)}()) {\n    const [ok, v] = law_${id(l.name)}(${argList});\n    total++; if (!ok) { failed++; tested++; } else if (v === "vacuous") vacuous++; else tested++;\n  }\n  const r = new Rng(SEED_${id(l.name).toUpperCase()});\n  for (let i = 0; i < PROPS_${id(l.name).toUpperCase()}; i++) {\n    ${l.params.map((x) => `const ${x.name} = gen_${tyName(x.ty)}(r, PROP_LEN_${id(l.name).toUpperCase()}); `).join('')}const [ok, v] = law_${id(l.name)}(${argList});\n    total++; if (!ok) { failed++; tested++; } else if (v === "vacuous") vacuous++; else tested++;\n  }\n  const isVacuous = total > 0 && tested === 0;\n  return { total, tested, vacuous, failed, isVacuous, passed: failed === 0 && !isVacuous };\n}\n`;
    }
    lawBodies.push(lb);
  });

  if (needsClist) {
    o +=
      'function __clist<T>(xs: readonly T[]): List<T> { let l: List<T> = NIL; for (let i = xs.length - 1; i >= 0; i--) { const h = xs[i]; if (h === undefined) throw new Error("clist"); l = { $: "Con", head: h, tail: l }; } return l; }\n';
  }
  for (const pool of pools) {
    const cases = pool.entries.map((entry, idx) => `    case ${idx}: v = ${entry}; break;\n`).join('');
    o += `const __CP_${pool.key}: (${pool.tsType} | undefined)[] = [];\nfunction __cval_${pool.key}(i: number): ${pool.tsType} {\n  const c = __CP_${pool.key}[i];\n  if (c !== undefined) return c;\n  let v: ${pool.tsType};\n  switch (i) {\n${cases}    default: throw new Error("cval");\n  }\n  __CP_${pool.key}[i] = v;\n  return v;\n}\n`;
  }
  return o + lawBodies.join('');
}
export function emitTsMachines(p: Program): string {
  let o = '';
  for (const m of p.machines) {
    o += `\n/** Machine ${m.name}: ${m.inputs.length} enumerated inputs. */\nexport function inputs_${m.name}(): ${tsTy(m.inputTy)}[] {\n  return [\n${m.inputs.map((v) => `    ${tsExpr(valExpr(v))},\n`).join('')}  ];\n}\n`;
    o += `\nexport const machine_${m.name} = {\n  name: ${JSON.stringify(m.name)},\n  init: ${id(m.init.name)},\n  step: ${id(m.step.name)},\n  inputs: inputs_${m.name},\n  showState: show_${tyName(m.stateTy)},\n  showInput: show_${tyName(m.inputTy)},${m.handled !== null ? `\n  isHandledSelfLoop: ${id(m.handled.name)},` : ''}\n} as const;\n`;
  }
  return o;
}

export function emitTs(p: Program, module: string | null = null): string {
  const tagPreds = collectAdtTagPredRules(p.fns);
  const nullaryEqs = collectNullaryAdtEqRules(p.fns, tagPreds);
  const conds = collectCondInlineRules(
    p.fns,
    (fn) => fn.ret.k === 'bool' && fn.params.every((pr, i) => i === 0 || pr.ty.k === 'bool'),
  );
  const zeroCtors = new Map<
    string,
    { readonly constName: string; readonly adtName: string; readonly ctorName: string }
  >();
  const constLists = new Map<string, { readonly constName: string; readonly elTy: Ty; readonly rhs: string }>();
  setActiveTsRules({ conds, tagPreds, nullaryEqs, zeroCtors, constLists });
  const ex = module !== null ? 'export ' : '';
  let o = `// GENERATED by bend-emit from a checked Bend book. Do not edit.\n${module ?? ''}`;
  o += `export type List<T> = { readonly $: "Nil" } | { readonly $: "Con"; readonly head: T; readonly tail: List<T> };\n${ex}const NIL: { readonly $: "Nil" } = { $: "Nil" };\n`;
  o += tsNatHelpers(p.natOps, ex);
  o += tsU32Helpers(p.u32Ops, ex);
  o += `${ex}function ${rtId('list_append')}<T>(a: List<T>, b: List<T>): List<T> { if (a.$ === "Nil") return b; const root: { $: "Con"; head: T; tail: List<T> } = { $: "Con", head: a.head, tail: b }; let last = root; for (let c = a.tail; c.$ === "Con"; c = c.tail) { const next: { $: "Con"; head: T; tail: List<T> } = { $: "Con", head: c.head, tail: b }; last.tail = next; last = next; } return root; }\n`;
  o += `${ex}function show_Nat(x: number): string { return String(x); }\n${ex}function show_Bool(x: boolean): string { return String(x); }\n`;
  if (p.hasU32) {
    o += `${ex}function show_U32(x: number): string { return String(x >>> 0); }\n`;
  }
  for (const a of p.adts) {
    const an = tyName(a);
    const ctors = adtCtors(a);
    o += `export type ${an} = ${ctors
      .map((c) => `{ readonly $: "${c.name}"${c.fields.map((f) => `; readonly ${f.name}: ${tsTy(f.ty)}`).join('')} }`)
      .join(' | ')};\n`;
    o += `${ex}function show_${an}(x: ${an}): string {\n  switch (x.$) {\n${ctors
      .map(
        (c) =>
          `    case "${c.name}": return ${c.fields.length ? `"${c.name}(" + ${c.fields.map((f) => `show_${tyName(f.ty)}(x.${f.name})`).join(` + "," + `)} + ")"` : `"${c.name}"`};\n`,
      )
      .join('')}  }\n}\n`;
  }
  for (const l of p.lists) {
    if (l.k !== 'list') continue;
    o += `${ex}function show_${tyName(l)}(x: ${tsTy(l)}): string { const xs: string[] = []; for (let c = x; c.$ === "Con"; c = c.tail) xs.push(show_${tyName(l.el)}(c.head)); return "[" + xs.join(",") + "]"; }\n`;
  }
  const headerOut = o;
  o = '';
  const fnMapForRf = new Map(p.fns.map((fn) => [fn.name, fn]));
  const resolveScalarRfPrefix = (fn: (typeof p.fns)[number]): string | undefined => {
    const spec = fn.rightFold;
    if (spec === undefined || spec.captured[0] === undefined) return undefined;
    if (!spec.captured.every((c) => c.ty.k === 'nat' || c.ty.k === 'u32' || c.ty.k === 'bool')) return undefined;
    const directOtherCalls = new Set<string>();
    const collectExpr = (ex: Expr): void => {
      if (ex.k === 'call') directOtherCalls.add(ex.f);
      for (const ch of children(ex)) collectExpr(ch);
    };
    const collectStmt = (st: typeof fn.body): void => {
      if (st.k === 'unreachable') return;
      if (st.k === 'let') {
        collectExpr(st.e);
        collectStmt(st.body);
        return;
      }
      if (st.k === 'match') {
        for (const a of st.arms) collectStmt(a.body);
        if (st.dflt !== null) collectStmt(st.dflt);
        return;
      }
      if (st.e.k === 'call' && st.e.f === fn.name) {
        for (const arg of st.e.args) collectExpr(arg);
        return;
      }
      const rfStep = matchRightFoldStep(st.e, fn.name, spec);
      if (rfStep !== null) {
        for (const ce of rfStep.capturedExprs) collectExpr(ce);
        for (const sa of rfStep.selfArgs) collectExpr(sa);
        return;
      }
      collectExpr(st.e);
    };
    collectStmt(fn.body);
    if (spec.k === 'call') directOtherCalls.add(spec.stepFn);
    const seen = new Set<string>();
    const queue = [...directOtherCalls];
    while (queue.length > 0) {
      const cur = queue.pop();
      if (cur === undefined || seen.has(cur)) continue;
      if (cur === fn.name) return undefined;
      seen.add(cur);
      const callee = fnMapForRf.get(cur);
      if (callee !== undefined) {
        const subExpr = (ex: Expr): void => {
          if (ex.k === 'call') queue.push(ex.f);
          for (const ch of children(ex)) subExpr(ch);
        };
        const subStmt = (st: typeof callee.body): void => {
          if (st.k === 'ret') subExpr(st.e);
          else if (st.k === 'let') {
            subExpr(st.e);
            subStmt(st.body);
          } else if (st.k === 'match') {
            for (const a of st.arms) subStmt(a.body);
            if (st.dflt !== null) subStmt(st.dflt);
          }
        };
        subStmt(callee.body);
      }
    }
    return `__RF_${id(fn.name)}`;
  };
  const rfTaType = (k: string): string => (k === 'u32' ? 'Uint32Array' : k === 'bool' ? 'Uint8Array' : 'Float64Array');
  for (const f of p.fns) {
    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `  let ${f.additiveAcc.name}: ${tsTy(f.additiveAcc.ty)} = ${f.additiveAcc.ty.k === 'u32' ? (f.additiveAcc.init ?? 0) >>> 0 : (f.additiveAcc.init ?? 0)};\n`
          : '';
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${tsTy(f.ret)} {\n${accDecl}  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.trmc === true && f.ret.k === 'list') {
      const elTy = tsTy(f.ret.el);
      const tco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
      const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${tsTy(f.ret)} {\n${trmcDecls}  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.recordTrmc !== undefined) {
      const retTs = tsTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, recordTrmc: f.recordTrmc, recordRetTy: retTs };
      const trmcDecls = [
        ...f.recordTrmc.listFields.map((lf) => {
          const elTy = tsTy(lf.elTy);
          return `  let __trmc_head_${lf.idx}: List<${elTy}> = NIL;\n  let __trmc_last_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
        }),
        ...f.recordTrmc.addFields.map((af) => `  let __trmc_a_${af.idx}: number = 0;\n`),
      ].join('');
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${retTs} {\n${trmcDecls}  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.optionTrmc !== undefined) {
      const elTy = tsTy(f.optionTrmc.elTy);
      const retTs = tsTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, optionTrmc: f.optionTrmc, recordRetTy: retTs };
      const trmcDecls = `  let __trmc_head: List<${elTy}> = NIL;\n  let __trmc_last: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } | null = null;\n`;
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${retTs} {\n${trmcDecls}  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else if (f.rightFold !== undefined) {
      const retTs = tsTy(f.ret);
      const scalarRfPrefix = resolveScalarRfPrefix(f);
      if (scalarRfPrefix !== undefined) {
        const prefix = scalarRfPrefix;
        const modBufs = f.rightFold.captured
          .map((c, i) => {
            const ta = rfTaType(c.ty.k);
            return `let ${prefix}_${i}: ${ta} = new ${ta}(256);\n`;
          })
          .join('');
        const locBufs = f.rightFold.captured
          .map((c, i) => `  let __rf_b${i}: ${rfTaType(c.ty.k)} = ${prefix}_${i};\n`)
          .join('');
        const tco: TcoCtx = {
          name: f.name,
          params: f.params,
          rightFold: f.rightFold,
          recordRetTy: retTs,
          rfScalarPrefix: prefix,
        };
        o += `\n${modBufs}export function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${retTs} {\n${locBufs}  let __rf_sp: number = 0;\n  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
      } else {
        const rfTyName = `__Rf_${id(f.name)}`;
        const rfFields = f.rightFold.captured.map((c, i) => `readonly a${i}: ${tsTy(c.ty)}; `).join('');
        const rfTypeDecl = `type ${rfTyName} = { ${rfFields}readonly prev: ${rfTyName} | null };\n`;
        const tco: TcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retTs };
        o += `\n${rfTypeDecl}export function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${retTs} {\n  let __rf_top: ${rfTyName} | null = null;\n  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
      }
    } else {
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${tsTy(f.ret)} {\n${tsStmt(f.body, '  ', null)}}\n`;
    }
  }
  const fnByName = new Map(p.fns.map((f) => [f.name, f]));
  for (const l of p.laws) {
    let lawA = l.a;
    let lawB = l.b;
    const cseDecls: string[] = [];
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
      const varRep: Expr = { k: 'var', n: cseName, ty: callee.ret };
      const targetKey = pickedKey;
      const rep = (ex: Expr): Expr =>
        ex.k === 'call' && JSON.stringify(ex) === targetKey ? varRep : withChildren(ex, rep);
      cseDecls.push(`  const ${cseName}: ${tsTy(callee.ret)} = ${tsExpr(pickedExpr)};\n`);
      lawA = rep(lawA);
      lawB = rep(lawB);
    }
    o += `\nexport function law_${id(l.name)}(${l.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): [boolean, string] {\n`;
    for (const h of l.hyps)
      o += `  if (show_${tyName(h.ty)}(${tsExpr(h.a)}) !== show_${tyName(h.ty)}(${tsExpr(h.b)})) return [true, "vacuous"];\n`;
    o += cseDecls.join('');
    o += `  const sa = show_${tyName(l.ty)}(${tsExpr(lawA)});\n  return [sa === show_${tyName(l.ty)}(${tsExpr(lawB)}), sa];\n}\n`;
  }
  const buildSingletons = (): string => {
    let sOut = '';
    for (const s of zeroCtors.values()) {
      sOut += `const ${s.constName}: ${s.adtName} = { $: ${JSON.stringify(s.ctorName)} };\n`;
    }
    for (const l of constLists.values()) {
      sOut += `const ${l.constName}: List<${tsTy(l.elTy)}> = ${l.rhs};\n`;
    }
    setActiveTsRules({ conds, tagPreds, nullaryEqs });
    return sOut;
  };
  if (module !== null) {
    const tail = tsGens(p, ex) + emitTsCorpus(p) + emitTsMachines(p);
    return headerOut + buildSingletons() + o + tail;
  }
  let m =
    '\nif (import.meta.main) {\n  const allowVacuous = process.argv.includes("--allow-vacuous");\n  let failed = 0;\n';
  p.laws.forEach((l, li) => {
    const cs = p.cases.get(l.name) ?? [];
    m += '  {\n    let pass = 0; let tested = 0; let vacuous = 0;\n';
    cs.forEach((row, i) => {
      m += `    { const [ok, v] = law_${id(l.name)}(${row.map((v) => tsExpr(valExpr(v))).join(', ')}); console.log(\`law ${l.name} ${i} \${ok} \${v}\${ok ? "" : " | args ${row.map(showVal).join(' ; ')}"}\`); if (!ok) { tested++; } else if (v === "vacuous") { pass++; vacuous++; } else { pass++; tested++; } }\n`;
    });
    m += `    console.log(\`summary ${l.name} \${pass}/${cs.length} tested=\${tested} vacuous=\${vacuous}\`);\n`;
    m += `    const r = new Rng(${seedOf(li)}n);\n    let ppass = 0; let ptested = 0; let pvacuous = 0;\n    for (let i = 0; i < ${p.props}; i++) {\n${l.params.map((x) => `      const ${x.name} = gen_${tyName(x.ty)}(r, ${p.propLen});\n`).join('')}      const [ok, v] = law_${id(l.name)}(${l.params.map((x) => x.name).join(', ')});\n      console.log(\`prop ${l.name} \${i} \${ok} \${v}\${ok ? "" : " | args " + [${l.params.map((x) => `show_${tyName(x.ty)}(${x.name})`).join(', ')}].join(" ; ")}\`);\n      if (!ok) { ptested++; } else if (v === "vacuous") { ppass++; pvacuous++; } else { ppass++; ptested++; }\n    }\n    console.log(\`propsummary ${l.name} \${ppass}/${p.props} tested=\${ptested} vacuous=\${pvacuous}\`);\n`;
    m += `    const tot = ${cs.length + p.props}; const totTested = tested + ptested; const totVacuous = vacuous + pvacuous; const lawFailed = (${cs.length} - pass) + (${p.props} - ppass);\n    console.log(\`definedness ${l.name} total=\${tot} tested=\${totTested} vacuous=\${totVacuous} failed=\${lawFailed}\`);\n    failed += lawFailed;\n    if (!allowVacuous && tot > 0 && totTested === 0) failed++;\n  }\n`;
  });
  m += '  process.exit(failed === 0 ? 0 : 1);\n}\n';
  o += tsGens(p, '');
  return `${headerOut}${buildSingletons()}${o}${m}`;
}
