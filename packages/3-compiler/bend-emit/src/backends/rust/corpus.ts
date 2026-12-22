// Rust seeded splitmix64 generators and zero-clone DAG-indexed law corpus emitter.
import { adtCtors, baseCtorsOf } from '../../phases/frontend.js';
import {
  compilerState,
  type CtorInfo,
  genTys,
  id,
  MIX,
  type Program,
  seedOf,
  type Ty,
  tyHasRecAdt,
  tyName,
  type Val,
  valExpr,
} from '../../phases/ir.js';
import { rsTy } from './analysis.js';
import { rsExpr } from './emit-fn.js';

export function emitRustGenerators(p: Program, pubVis: boolean): string {
  const vis = pubVis ? 'pub ' : '';
  let o = `\n${vis}struct Rng(${vis}u64);\nimpl Rng { ${vis}fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(${MIX.inc}); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(${MIX.m1}); z = (z ^ (z >> 27)).wrapping_mul(${MIX.m2}); z ^ (z >> 31) } }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += `${vis}fn gen_Nat(r: &mut Rng, _m: u64) -> u64 { r.next() % 3 }\n`;
    else if (t.k === 'u32') o += `${vis}fn gen_U32(r: &mut Rng, _m: u64) -> u32 { (r.next() & 0xffff_ffff) as u32 }\n`;
    else if (t.k === 'bool') o += `${vis}fn gen_Bool(r: &mut Rng, _m: u64) -> bool { r.next() % 2 == 0 }\n`;
    else if (t.k === 'list')
      o += `${vis}fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} { let k = r.next() % (m + 1); let mut xs = Vec::new(); for _ in 0..k { xs.push(gen_${tyName(t.el)}(r, 3)); } let mut l: ${rsTy(t)} = Rc::new(List::Nil); for x in xs.into_iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(n);
      const wrap = (body: string): string => (isRec ? `Rc::new(${body})` : body);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `let f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}${wrap(`${n}::${id(c.name)}${c.fields.length ? `(${c.fields.map((_, j) => `f${j}`).join(', ')})` : ''}`)}`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `${vis}fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} {\n  let d = if m > 3 { 3 } else { m };\n  if d == 0 {\n    match r.next() % ${base.length} {\n${base.map((c, i) => `      ${i === base.length - 1 ? '_' : String(i)} => { ${arm(c, '0')} }\n`).join('')}    }\n  } else {\n    match r.next() % ${cs.length} {\n${cs.map((c, i) => `      ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, 'd - 1')} }\n`).join('')}    }\n  }\n}\n`;
      } else {
        o += `${vis}fn gen_${n}(r: &mut Rng, _m: u64) -> ${rsTy(t)} {\n  match r.next() % ${cs.length} {\n${cs.map((c, i) => `    ${i === cs.length - 1 ? '_' : String(i)} => { ${arm(c, '3')} }\n`).join('')}  }\n}\n`;
      }
    }
  }
  return o;
}

function isPrimitiveScalarTy(t: Ty): boolean {
  return t.k === 'nat' || t.k === 'u32' || t.k === 'bool';
}

function formatScalarVal(v: Val): string {
  if ('nat' in v) return `${v.nat}u64`;
  if ('u32' in v) return `${v.u32 >>> 0}u32`;
  if ('bool' in v) return String(v.bool);
  return rsExpr(valExpr(v));
}

export function emitRustCorpus(p: Program): string {
  let o = emitRustGenerators(p, true);
  if (p.laws.length > 0) {
    o +=
      '\n#[derive(Clone, Copy, Debug, PartialEq, Eq)]\npub struct LawStats { pub total: u64, pub tested: u64, pub vacuous: u64, pub failed: u64 }\nimpl LawStats {\n  pub fn is_vacuous(&self) -> bool { self.total > 0 && self.tested == 0 }\n  pub fn passed(&self) -> bool { self.failed == 0 && !self.is_vacuous() }\n}\n';
  }

  interface RsValPool {
    readonly key: string;
    readonly rustType: string;
    readonly entries: string[];
    readonly indexByCode: Map<string, number>;
  }
  const pools: RsValPool[] = [];
  const poolByKey = new Map<string, RsValPool>();
  const ensurePool = (t: Ty): RsValPool => {
    const key = tyName(t);
    let pool = poolByKey.get(key);
    if (pool === undefined) {
      pool = { key, rustType: rsTy(t), entries: [], indexByCode: new Map() };
      poolByKey.set(key, pool);
      pools.push(pool);
    }
    return pool;
  };
  let needsClistCopy = false;
  let needsClistIdx = false;

  const internStructuredVal = (v: Val, t: Ty): number => {
    let rhs: string;
    if ('list' in v && t.k === 'list') {
      if (v.list.length === 0) {
        rhs = 'Rc::new(List::Nil)';
      } else if (isPrimitiveScalarTy(t.el)) {
        needsClistCopy = true;
        rhs = `__clist_val(&[${v.list.map(formatScalarVal).join(', ')}])`;
      } else {
        needsClistIdx = true;
        const elKey = tyName(t.el);
        const idxs = v.list.map((ev) => internStructuredVal(ev, t.el));
        rhs = `__clist_idx(&[${idxs.join(', ')}], __cval_${elKey})`;
      }
    } else if ('ctor' in v && t.k === 'adt') {
      const an = tyName(t);
      const cn = id(v.ctor);
      const isRec = compilerState.recursiveAdts.has(an);
      const cInfo = adtCtors(t).find((c) => c.name === v.ctor);
      const fieldExprs =
        cInfo !== undefined
          ? cInfo.fields.map((f, fi) => {
              const av = v.args[fi];
              if (av === undefined) return 'unreachable!()';
              if (isPrimitiveScalarTy(f.ty)) return formatScalarVal(av);
              const cIdx = internStructuredVal(av, f.ty);
              return `__cval_${tyName(f.ty)}(${cIdx})`;
            })
          : [];
      const raw = fieldExprs.length === 0 ? `${an}::${cn}` : `${an}::${cn}(${fieldExprs.join(', ')})`;
      rhs = isRec ? `Rc::new(${raw})` : raw;
    } else {
      rhs = rsExpr(valExpr(v));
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

  const lawChunks: string[] = [];
  p.laws.forEach((l, li) => {
    const tys = l.params.map((x) => rsTy(x.ty));
    const tuple = tys.length === 1 ? `(${tys[0]},)` : `(${tys.join(', ')})`;
    const rows = p.cases.get(l.name) ?? [];
    const useIndexed = rows.length >= 25 && l.params.some((x) => !isPrimitiveScalarTy(x.ty));
    let corpusBlock: string;
    if (rows.length === 0) {
      corpusBlock = '{ vec![] }';
    } else if (useIndexed) {
      const hasU32Param = l.params.some((x) => x.ty.k === 'u32');
      let maxCell = 0;
      const pushCell = (n: number, out: string[]): void => {
        if (n > maxCell) maxCell = n;
        out.push(String(n));
      };
      const flatCells: string[] = [];
      for (const row of rows) {
        row.forEach((v, pi) => {
          const pt = l.params[pi]?.ty;
          if (pt === undefined) return;
          if (pt.k === 'nat' && 'nat' in v) pushCell(Number(v.nat), flatCells);
          else if (pt.k === 'u32' && 'u32' in v) pushCell(v.u32 >>> 0, flatCells);
          else if (pt.k === 'bool' && 'bool' in v) pushCell(v.bool ? 1 : 0, flatCells);
          else pushCell(internStructuredVal(v, pt), flatCells);
        });
      }
      const kCols = l.params.length;
      const buildCols = l.params.map((x, pi) => {
        if (x.ty.k === 'nat') return `r[${pi}] as u64`;
        if (x.ty.k === 'u32') return `r[${pi}] as u32`;
        if (x.ty.k === 'bool') return `r[${pi}] != 0`;
        return `__cval_${tyName(x.ty)}(r[${pi}] as usize)`;
      });
      const cellTy = maxCell > 0xffff_ffff ? 'u64' : hasU32Param || maxCell > 0xffff ? 'u32' : 'u16';
      const outTuple = buildCols.length === 1 ? `(${buildCols[0]},)` : `(${buildCols.join(', ')})`;
      corpusBlock = `{\n  const ROWS: &[${cellTy}] = &[\n    ${flatCells.join(', ')}\n  ];\n  ROWS.chunks_exact(${kCols}).map(|r| ${outTuple}).collect()\n}`;
    } else {
      const formatRow = (row: Val[]): string =>
        row.length === 0
          ? '()'
          : row.length === 1
            ? `(${row[0] !== undefined ? rsExpr(valExpr(row[0])) : ''},)`
            : `(${row.map((v) => rsExpr(valExpr(v))).join(', ')})`;
      corpusBlock = `{\n  vec![\n${rows.map((row) => `    ${formatRow(row)},\n`).join('')}  ]\n}`;
    }

    let lc = `\n/// ${l.name} (${l.proven ? 'proven' : 'open'}): ${rows.length} enumerated cases.\npub fn corpus_${id(l.name)}() -> Vec<${tuple}> ${corpusBlock}\n`;
    lc += `/// ${l.name}'s seed and draw size: the same stream every target draws.\npub const SEED_${id(l.name).toUpperCase()}: u64 = ${seedOf(li)};\npub const PROPS_${id(l.name).toUpperCase()}: u64 = ${p.props};\npub const PROP_LEN_${id(l.name).toUpperCase()}: u64 = ${p.propLen};\n`;
    const pat =
      l.params.length === 0
        ? '()'
        : l.params.length === 1
          ? `(${l.params[0]?.name},)`
          : `(${l.params.map((x) => x.name).join(', ')})`;
    const argList = l.params.map((x) => x.name).join(', ');
    if (l.params.length === 0) {
      lc += `pub fn check_${id(l.name)}_definedness() -> LawStats {\n  let runs = (corpus_${id(l.name)}().len() as u64) + PROPS_${id(l.name).toUpperCase()};\n  if runs == 0 { return LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 }; }\n  let (ok, v) = law_${id(l.name)}();\n  if !ok { LawStats { total: runs, tested: runs, vacuous: 0, failed: runs } } else if v == "vacuous" { LawStats { total: runs, tested: 0, vacuous: runs, failed: 0 } } else { LawStats { total: runs, tested: runs, vacuous: 0, failed: 0 } }\n}\n`;
    } else {
      lc += `pub fn check_${id(l.name)}_definedness() -> LawStats {\n  let mut s = LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 };\n  for ${pat} in corpus_${id(l.name)}() {\n    let (ok, v) = law_${id(l.name)}(${argList});\n    s.total += 1; if !ok { s.failed += 1; s.tested += 1; } else if v == "vacuous" { s.vacuous += 1; } else { s.tested += 1; }\n  }\n  let mut r = Rng(SEED_${id(l.name).toUpperCase()});\n  for _ in 0..PROPS_${id(l.name).toUpperCase()} {\n    ${l.params.map((x) => `let ${x.name} = gen_${tyName(x.ty)}(&mut r, PROP_LEN_${id(l.name).toUpperCase()}); `).join('')}let (ok, v) = law_${id(l.name)}(${argList});\n    s.total += 1; if !ok { s.failed += 1; s.tested += 1; } else if v == "vacuous" { s.vacuous += 1; } else { s.tested += 1; }\n  }\n  s\n}\n`;
    }
    lawChunks.push(lc);
  });

  if (needsClistCopy) {
    o +=
      '\nfn __clist_val<T: Copy>(xs: &[T]) -> Rc<List<T>> { let mut l = Rc::new(List::Nil); for &x in xs.iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n';
  }
  if (needsClistIdx) {
    o +=
      '\nfn __clist_idx<T>(xs: &[u16], mk: fn(usize) -> T) -> Rc<List<T>> { let mut l = Rc::new(List::Nil); for &i in xs.iter().rev() { l = Rc::new(List::Con(mk(i as usize), l)); } l }\n';
  }
  for (const pool of pools) {
    const arms = pool.entries
      .map((entry, idx) => `    ${idx === pool.entries.length - 1 ? '_' : String(idx)} => ${entry},\n`)
      .join('');
    o += `\nfn __cval_${pool.key}(i: usize) -> ${pool.rustType} {\n  match i {\n${arms}  }\n}\n`;
  }

  return o + lawChunks.join('');
}
