// TypeScript structural equality, unboxed 32-bit SplitMix64 RNG, DAG corpus pools, machine drivers, and CLI runner.
import { adtCtors, baseCtorsOf } from '../../phases/frontend.js';
import {
  compilerState,
  type CtorInfo,
  genTys,
  id,
  type Program,
  seedOf,
  showVal,
  type Ty,
  tyHasRecAdt,
  tyName,
  type Val,
  valExpr,
} from '../../phases/ir.js';
import { tsExpr, tsTy } from './ts-expr-stmt.js';

export function tsEqExpr(t: Ty, a: string, b: string): string {
  if (t.k === 'nat' || t.k === 'bool') return `(${a}) === (${b})`;
  if (t.k === 'u32') return `((${a}) >>> 0) === ((${b}) >>> 0)`;
  return `__eq_${tyName(t)}(${a}, ${b})`;
}

export function tsEqHelpers(p: Program, ex = ''): string {
  if (p.laws.length === 0) return '';
  const needed = new Set<string>();
  const adtByName = new Map(p.adts.map((a) => [tyName(a), a]));
  const listByName = new Map(p.lists.filter((l) => l.k === 'list').map((l) => [tyName(l), l]));
  const markTy = (t: Ty): void => {
    if (t.k === 'nat' || t.k === 'bool' || t.k === 'u32') return;
    const tn = tyName(t);
    if (needed.has(tn)) return;
    needed.add(tn);
    const adt = adtByName.get(tn);
    if (adt !== undefined) {
      for (const c of adtCtors(adt)) {
        for (const f of c.fields) markTy(f.ty);
      }
      return;
    }
    const lst = listByName.get(tn);
    if (lst !== undefined && lst.k === 'list') markTy(lst.el);
  };
  for (const l of p.laws) {
    markTy(l.ty);
    for (const h of l.hyps) markTy(h.ty);
  }
  if (needed.size === 0) return '';
  let o = '';
  for (const a of p.adts) {
    if (!needed.has(tyName(a))) continue;
    const an = tyName(a);
    const ctors = adtCtors(a);
    if (ctors.every((c) => c.fields.length === 0)) {
      o += `${ex}function __eq_${an}(a: ${an}, b: ${an}): boolean { return a.$ === b.$; }\n`;
    } else if (ctors.length === 1 && ctors[0] !== undefined) {
      const c0 = ctors[0];
      const cmp = c0.fields.map((f) => tsEqExpr(f.ty, `a.${f.name}`, `b.${f.name}`)).join(' && ');
      o += `${ex}function __eq_${an}(a: ${an}, b: ${an}): boolean { return a === b || (${cmp}); }\n`;
    } else {
      const payloadCtors = ctors.filter((c) => c.fields.length > 0);
      const hasNullary = payloadCtors.length < ctors.length;
      const arms = payloadCtors
        .map((c, ci) => {
          const cmp = c.fields.map((f) => tsEqExpr(f.ty, `a.${f.name}`, `b.${f.name}`)).join(' && ');
          const lbl = !hasNullary && ci === payloadCtors.length - 1 ? 'default' : `case "${c.name}"`;
          return `    ${lbl}: return b.$ === "${c.name}" && ${cmp};\n`;
        })
        .join('');
      const dflt = hasNullary ? '    default: return a.$ === b.$;\n' : '';
      o += `${ex}function __eq_${an}(a: ${an}, b: ${an}): boolean {\n  if (a === b) return true;\n  switch (a.$) {\n${arms}${dflt}  }\n}\n`;
    }
  }
  for (const l of p.lists) {
    if (l.k !== 'list' || !needed.has(tyName(l))) continue;
    const lt = tsTy(l);
    o += `${ex}function __eq_${tyName(l)}(a: ${lt}, b: ${lt}): boolean {\n  let ca: ${lt} = a;\n  let cb: ${lt} = b;\n  while (ca !== cb) {\n    if (ca.$ === "Nil" || cb.$ === "Nil") return ca.$ === cb.$;\n    if (!(${tsEqExpr(l.el, 'ca.head', 'cb.head')})) return false;\n    ca = ca.tail;\n    cb = cb.tail;\n  }\n  return true;\n}\n`;
  }
  return o;
}

const TS_FAST_RNG_CLASS = `class Rng {
  lo: number;
  hi: number;
  outHi = 0;
  constructor(seed: bigint) {
    this.lo = Number(seed & 0xffffffffn) >>> 0;
    this.hi = Number((seed >> 32n) & 0xffffffffn) >>> 0;
  }
  stepLo(): number {
    const oLo = this.lo;
    const nLo = (oLo + 0x7f4a7c15) >>> 0;
    const nHi = (this.hi + 0x9e3779b9 + (nLo < oLo ? 1 : 0)) >>> 0;
    this.lo = nLo;
    this.hi = nHi;
    let zLo = (nLo ^ ((nLo >>> 30) | (nHi << 2))) >>> 0;
    let zHi = (nHi ^ (nHi >>> 30)) >>> 0;
    const a0 = zLo & 0xffff;
    const a1 = zLo >>> 16;
    const p00 = Math.imul(a0, 0xe5b9) >>> 0;
    const p01 = Math.imul(a0, 0x1ce4) >>> 0;
    const p10 = Math.imul(a1, 0xe5b9) >>> 0;
    const p11 = Math.imul(a1, 0x1ce4) >>> 0;
    const mid1 = ((p00 >>> 16) + (p01 & 0xffff) + (p10 & 0xffff)) >>> 0;
    const c1 = ((mid1 >>> 16) + (p01 >>> 16) + (p10 >>> 16) + p11) >>> 0;
    const m1Hi = (c1 + Math.imul(zLo, 0xbf58476d) + Math.imul(zHi, 0x1ce4e5b9)) >>> 0;
    const m1Lo = Math.imul(zLo, 0x1ce4e5b9) >>> 0;
    zLo = (m1Lo ^ ((m1Lo >>> 27) | (m1Hi << 5))) >>> 0;
    zHi = (m1Hi ^ (m1Hi >>> 27)) >>> 0;
    const b0 = zLo & 0xffff;
    const b1 = zLo >>> 16;
    const q00 = Math.imul(b0, 0x11eb) >>> 0;
    const q01 = Math.imul(b0, 0x1331) >>> 0;
    const q10 = Math.imul(b1, 0x11eb) >>> 0;
    const q11 = Math.imul(b1, 0x1331) >>> 0;
    const mid2 = ((q00 >>> 16) + (q01 & 0xffff) + (q10 & 0xffff)) >>> 0;
    const c2 = ((mid2 >>> 16) + (q01 >>> 16) + (q10 >>> 16) + q11) >>> 0;
    const m2Hi = (c2 + Math.imul(zLo, 0x94d049bb) + Math.imul(zHi, 0x133111eb)) >>> 0;
    const m2Lo = Math.imul(zLo, 0x133111eb) >>> 0;
    this.outHi = (m2Hi ^ (m2Hi >>> 31)) >>> 0;
    return (m2Lo ^ ((m2Lo >>> 31) | (m2Hi << 1))) >>> 0;
  }
  nextMod(k: number): number {
    const rLo = this.stepLo();
    return (((this.outHi % k) * 4294967296) + rLo) % k;
  }
  next(): bigint {
    const rLo = this.stepLo();
    return (BigInt(this.outHi) << 32n) | BigInt(rLo);
  }
}`;

export function tsGens(p: Program, ex: string): string {
  const tys = genTys(p);
  if (ex === '' && tys.length === 0 && p.laws.every((l) => l.params.length === 0)) return '';
  let o = `\n${ex}${TS_FAST_RNG_CLASS}\n`;
  const emitPickCtors = (
    adtName: string,
    cs: readonly CtorInfo[],
    dExpr: string,
    indent: string,
    nullaryConsts: string[],
  ): string => {
    const armBody = (c: CtorInfo): string => {
      if (c.fields.length === 0) {
        const cname = `__G_${adtName}_${id(c.name)}`;
        nullaryConsts.push(`const ${cname}: ${adtName} = { $: ${JSON.stringify(c.name)} };\n`);
        return `return ${cname};`;
      }
      const fDecls = c.fields
        .map((f, j) => `const f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `)
        .join('');
      return `${fDecls}return { $: ${JSON.stringify(c.name)}${c.fields.map((f, j) => `, ${f.name}: f${j}`).join('')} };`;
    };
    const first = cs[0];
    if (cs.length === 1 && first !== undefined) {
      return `${indent}r.stepLo();\n${indent}${armBody(first)}\n`;
    }
    const second = cs[1];
    if (cs.length === 2 && first !== undefined && second !== undefined) {
      return `${indent}if ((r.stepLo() & 1) === 0) { ${armBody(first)} }\n${indent}${armBody(second)}\n`;
    }
    const idxExpr = (cs.length & (cs.length - 1)) === 0 ? `(r.stepLo() & ${cs.length - 1})` : `r.nextMod(${cs.length})`;
    const cases = cs
      .map((c, i) =>
        i === cs.length - 1 ? `${indent}  default: { ${armBody(c)} }\n` : `${indent}  case ${i}: { ${armBody(c)} }\n`,
      )
      .join('');
    return `${indent}switch (${idxExpr}) {\n${cases}${indent}}\n`;
  };

  for (const t of tys) {
    const n = tyName(t);
    if (t.k === 'nat') o += `${ex}function gen_Nat(r: Rng, _m: number): number { return r.nextMod(3); }\n`;
    else if (t.k === 'u32') o += `${ex}function gen_U32(r: Rng, _m: number): number { return r.stepLo(); }\n`;
    else if (t.k === 'bool')
      o += `${ex}function gen_Bool(r: Rng, _m: number): boolean { return (r.stepLo() & 1) === 0; }\n`;
    else if (t.k === 'list') {
      const elTy = tsTy(t.el);
      const genEl = `gen_${tyName(t.el)}(r, 3)`;
      o += `${ex}function gen_${n}(r: Rng, m: number): ${tsTy(t)} { const k = r.nextMod(m + 1); if (k === 0) return NIL; const root: { $: "Con"; head: ${elTy}; tail: ${tsTy(t)} } = { $: "Con", head: ${genEl}, tail: NIL }; let last = root; for (let j = 1; j < k; j++) { const next: { $: "Con"; head: ${elTy}; tail: ${tsTy(t)} } = { $: "Con", head: ${genEl}, tail: NIL }; last.tail = next; last = next; } return root; }\n`;
    } else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(n);
      const nullaryDecls: string[] = [];
      let fnBody: string;
      if (isRec) {
        const base = baseCtorsOf(t);
        const basePick = emitPickCtors(n, base, '0', '    ', nullaryDecls);
        const recPick = emitPickCtors(n, cs, 'd - 1', '  ', nullaryDecls);
        fnBody = `${ex}function gen_${n}(r: Rng, m: number): ${n} {\n  const d = m > 3 ? 3 : m;\n  if (d === 0) {\n${basePick}  }\n${recPick}}\n`;
      } else {
        const pick = emitPickCtors(n, cs, '3', '  ', nullaryDecls);
        fnBody = `${ex}function gen_${n}(r: Rng, _m: number): ${n} {\n${pick}}\n`;
      }
      const uniqueNullary = [...new Set(nullaryDecls)];
      o += uniqueNullary.join('') + fnBody;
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

  const rowTableDecls: string[] = [];
  const rowTableByCells = new Map<string, string>();
  const ensureRowTable = (cellsCode: string): string => {
    let tbl = rowTableByCells.get(cellsCode);
    if (tbl === undefined) {
      tbl = `__CROWS_${rowTableDecls.length}`;
      rowTableByCells.set(cellsCode, tbl);
      rowTableDecls.push(`const ${tbl}: readonly number[] = [${cellsCode}];\n`);
    }
    return tbl;
  };

  const lawBodies: string[] = [];
  p.laws.forEach((l, li) => {
    const lid = id(l.name);
    const upper = lid.toUpperCase();
    const tuple = `[${l.params.map((x) => tsTy(x.ty)).join(', ')}]`;
    const rows = p.cases.get(l.name) ?? [];
    const useIndexed = rows.length >= 4 && l.params.length > 0 && l.params.some((x) => !isScalarTy(x.ty));
    let corpusBlock: string;
    let indexedLoop = '';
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
      const tbl = ensureRowTable(flatCells.join(', '));
      const kCols = l.params.length;
      const colExprs = l.params.map((x, pi) => {
        const cell = pi === 0 ? `(${tbl}[i] ?? 0)` : `(${tbl}[i + ${pi}] ?? 0)`;
        if (x.ty.k === 'nat') return cell;
        if (x.ty.k === 'u32') return `(${cell} >>> 0)`;
        if (x.ty.k === 'bool') return `${cell} !== 0`;
        return `__cval_${tyName(x.ty)}(${cell})`;
      });
      corpusBlock = `{\n  const out: ${tuple}[] = [];\n  for (let i = 0; i < ${tbl}.length; i += ${kCols}) {\n    out.push([${colExprs.join(', ')}]);\n  }\n  return out;\n}`;
      indexedLoop = `  for (let i = 0; i < ${tbl}.length; i += ${kCols}) {\n    const st = __eval_${lid}(${colExprs.join(', ')});\n    total++; if (st === 0) { failed++; tested++; } else if (st === 2) vacuous++; else tested++;\n  }\n`;
    } else {
      corpusBlock = `{\n  return [\n${rows.map((row) => `    [${row.map((v) => tsExpr(valExpr(v))).join(', ')}],\n`).join('')}  ];\n}`;
    }
    let lb = `\n/** ${l.name} (${l.proven ? 'proven' : 'open'}): ${rows.length} enumerated cases. */\nexport function corpus_${lid}(): ${tuple}[] ${corpusBlock}\n`;
    lb += `/** ${l.name}'s seed and draw size: the same stream every target draws. */\nexport const SEED_${upper} = ${seedOf(li)}n;\nexport const PROPS_${upper} = ${p.props};\nexport const PROP_LEN_${upper} = ${p.propLen};\n`;
    const pat = `[${l.params.map((x) => x.name).join(', ')}]`;
    const argList = l.params.map((x) => x.name).join(', ');
    if (l.params.length === 0) {
      lb += `export function check_${lid}_definedness(): LawStats {\n  const runs = ${rows.length} + PROPS_${upper};\n  if (runs === 0) return { total: 0, tested: 0, vacuous: 0, failed: 0, isVacuous: false, passed: true };\n  const st = __eval_${lid}();\n  const total = runs;\n  const failed = st === 0 ? runs : 0;\n  const vacuous = st === 2 ? runs : 0;\n  const tested = st !== 2 ? runs : 0;\n  const isVacuous = total > 0 && tested === 0;\n  return { total, tested, vacuous, failed, isVacuous, passed: failed === 0 && !isVacuous };\n}\n`;
    } else {
      const corpusLoop =
        rows.length === 0
          ? ''
          : useIndexed
            ? indexedLoop
            : `  for (const ${pat} of corpus_${lid}()) {\n    const st = __eval_${lid}(${argList});\n    total++; if (st === 0) { failed++; tested++; } else if (st === 2) vacuous++; else tested++;\n  }\n`;
      lb += `export function check_${lid}_definedness(): LawStats {\n  let total = 0; let tested = 0; let vacuous = 0; let failed = 0;\n${corpusLoop}  const r = new Rng(SEED_${upper});\n  for (let i = 0; i < PROPS_${upper}; i++) {\n    ${l.params.map((x) => `const ${x.name} = gen_${tyName(x.ty)}(r, PROP_LEN_${upper}); `).join('')}const st = __eval_${lid}(${argList});\n    total++; if (st === 0) { failed++; tested++; } else if (st === 2) vacuous++; else tested++;\n  }\n  const isVacuous = total > 0 && tested === 0;\n  return { total, tested, vacuous, failed, isVacuous, passed: failed === 0 && !isVacuous };\n}\n`;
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
  o += rowTableDecls.join('');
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

export function emitTsStandaloneMain(p: Program): string {
  let m =
    '\nif (import.meta.main) {\n  const allowVacuous = process.argv.includes("--allow-vacuous");\n  let failed = 0;\n';
  p.laws.forEach((l, li) => {
    const cs = p.cases.get(l.name) ?? [];
    m += '  {\n    let pass = 0; let tested = 0; let vacuous = 0;\n';
    cs.forEach((row, i) => {
      m += `    { const [ok, v] = law_${id(l.name)}(${row.map((v) => tsExpr(valExpr(v))).join(', ')}); console.log(\`law ${l.name} ${i} \${ok} \${v}\${ok ? "" : " | args ${row.map(showVal).join(' ; ')}"}\`); if (!ok) { tested++; } else if (v === "vacuous") { pass++; vacuous++; } else { pass++; tested++; } }\n`;
    });
    m += `    console.log(\`summary ${l.name} \${pass}/${cs.length} tested=\${tested} vacuous=\${vacuous}\`);\n`;
    const rngDecl = l.params.length > 0 ? `    const r = new Rng(${seedOf(li)}n);\n` : '';
    const failArgsExpr =
      l.params.length > 0
        ? `" | args " + [${l.params.map((x) => `show_${tyName(x.ty)}(${x.name})`).join(', ')}].join(" ; ")`
        : `""`;
    m += `${rngDecl}    let ppass = 0; let ptested = 0; let pvacuous = 0;\n    for (let i = 0; i < ${p.props}; i++) {\n${l.params.map((x) => `      const ${x.name} = gen_${tyName(x.ty)}(r, ${p.propLen});\n`).join('')}      const [ok, v] = law_${id(l.name)}(${l.params.map((x) => x.name).join(', ')});\n      console.log(\`prop ${l.name} \${i} \${ok} \${v}\${ok ? "" : ${failArgsExpr}}\`);\n      if (!ok) { ptested++; } else if (v === "vacuous") { ppass++; pvacuous++; } else { ppass++; ptested++; }\n    }\n    console.log(\`propsummary ${l.name} \${ppass}/${p.props} tested=\${ptested} vacuous=\${pvacuous}\`);\n`;
    m += `    const tot = ${cs.length + p.props}; const totTested = tested + ptested; const totVacuous = vacuous + pvacuous; const lawFailed = (${cs.length} - pass) + (${p.props} - ppass);\n    console.log(\`definedness ${l.name} total=\${tot} tested=\${totTested} vacuous=\${totVacuous} failed=\${lawFailed}\`);\n    failed += lawFailed;\n    if (!allowVacuous && tot > 0 && totTested === 0) failed++;\n  }\n`;
  });
  m += '  process.exit(failed === 0 ? 0 : 1);\n}\n';
  return m;
}
