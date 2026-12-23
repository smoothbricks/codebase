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
import { activeRsRules, isCopyTyWith, rsTy } from './analysis.js';
import { rsExpr } from './emit-fn.js';
import { rsZeroCloneDup } from './types.js';

export function emitRustGenerators(p: Program, pubVis: boolean): string {
  const vis = pubVis ? 'pub ' : '';
  const tys = genTys(p);
  const hasListGen = tys.some((t) => t.k === 'list');
  let o = `\n${vis}struct Rng(${vis}u64);\nimpl Rng { ${vis}fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(${MIX.inc}); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(${MIX.m1}); z = (z ^ (z >> 27)).wrapping_mul(${MIX.m2}); z ^ (z >> 31) } }\n`;
  if (hasListGen) {
    o +=
      '#[inline(always)] fn __gen_list<T>(r: &mut Rng, m: u64, mut gf: impl FnMut(&mut Rng, u64) -> T) -> Rc<List<T>> { let k = (r.next() % (m + 1)) as usize; if k == 0 { return Rc::new(List::Nil); } let mut xs = Vec::with_capacity(k); for _ in 0..k { xs.push(gf(r, 3)); } let mut l = Rc::new(List::Nil); for x in xs.into_iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n';
  }
  for (const t of tys) {
    const n = tyName(t);
    if (t.k === 'nat') o += `${vis}fn gen_Nat(r: &mut Rng, _m: u64) -> u64 { r.next() % 3 }\n`;
    else if (t.k === 'u32') o += `${vis}fn gen_U32(r: &mut Rng, _m: u64) -> u32 { (r.next() & 0xffff_ffff) as u32 }\n`;
    else if (t.k === 'bool') o += `${vis}fn gen_Bool(r: &mut Rng, _m: u64) -> bool { r.next() % 2 == 0 }\n`;
    else if (t.k === 'list')
      o += `${vis}fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} { __gen_list(r, m, gen_${tyName(t.el)}) }\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(n);
      const wrap = (body: string): string => (isRec ? `Rc::new(${body})` : body);
      const arm = (c: CtorInfo, dExpr: string): string =>
        wrap(
          `${n}::${id(c.name)}${c.fields.length ? `(${c.fields.map((f) => `gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'})`).join(', ')})` : ''}`,
        );
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `${vis}fn gen_${n}(r: &mut Rng, m: u64) -> ${rsTy(t)} {\n  let d = if m > 3 { 3 } else { m };\n  if d == 0 {\n    match r.next() % ${base.length} {\n${base.map((c, i) => `      ${i === base.length - 1 ? '_' : String(i)} => ${arm(c, '0')},\n`).join('')}    }\n  } else {\n    match r.next() % ${cs.length} {\n${cs.map((c, i) => `      ${i === cs.length - 1 ? '_' : String(i)} => ${arm(c, 'd - 1')},\n`).join('')}    }\n  }\n}\n`;
      } else if (cs.length === 1 && cs[0] !== undefined) {
        o += `${vis}fn gen_${n}(r: &mut Rng, _m: u64) -> ${rsTy(t)} { let _ = r.next(); ${arm(cs[0], '3')} }\n`;
      } else {
        o += `${vis}fn gen_${n}(r: &mut Rng, _m: u64) -> ${rsTy(t)} {\n  match r.next() % ${cs.length} {\n${cs.map((c, i) => `    ${i === cs.length - 1 ? '_' : String(i)} => ${arm(c, '3')},\n`).join('')}  }\n}\n`;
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
      '\n#[derive(Clone, Copy, Debug, PartialEq, Eq)]\npub struct LawStats { pub total: u64, pub tested: u64, pub vacuous: u64, pub failed: u64 }\nimpl LawStats {\n  pub fn is_vacuous(&self) -> bool { self.total > 0 && self.tested == 0 }\n  pub fn passed(&self) -> bool { self.failed == 0 && !self.is_vacuous() }\n  fn record(&mut self, code: u8) { self.total += 1; match code { 0 => { self.failed += 1; self.tested += 1; } 2 => { self.vacuous += 1; } _ => { self.tested += 1; } } }\n}\n#[inline(always)] fn __run_law<T>(corpus: Vec<T>, seed: u64, props: u64, eval: impl Fn(T) -> u8, mut gf: impl FnMut(&mut Rng) -> T) -> LawStats { let mut s = LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 }; for t in corpus { s.record(eval(t)); } let mut r = Rng(seed); for _ in 0..props { s.record(eval(gf(&mut r))); } s }\n';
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

  interface SharedRowsEntry {
    readonly placeholder: string;
    readonly name: string;
    readonly cellTy: string;
    readonly body: string;
    count: number;
  }
  const sharedRowsEntries: SharedRowsEntry[] = [];
  const sharedRowsBySig = new Map<string, SharedRowsEntry>();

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
      const maxColVal = l.params.map(() => 0);
      const pushCell = (n: number, pi: number, out: string[]): void => {
        if (n > maxCell) maxCell = n;
        if (n > (maxColVal[pi] ?? 0)) maxColVal[pi] = n;
        out.push(String(n));
      };
      const flatCells: string[] = [];
      for (const row of rows) {
        row.forEach((v, pi) => {
          const pt = l.params[pi]?.ty;
          if (pt === undefined) return;
          if (pt.k === 'nat' && 'nat' in v) pushCell(Number(v.nat), pi, flatCells);
          else if (pt.k === 'u32' && 'u32' in v) pushCell(v.u32 >>> 0, pi, flatCells);
          else if (pt.k === 'bool' && 'bool' in v) pushCell(v.bool ? 1 : 0, pi, flatCells);
          else pushCell(internStructuredVal(v, pt), pi, flatCells);
        });
      }
      const cellTy = maxCell > 0xffff_ffff ? 'u64' : hasU32Param || maxCell > 0xffff ? 'u32' : 'u16';
      const rowsLiteral = flatCells.join(', ');
      const sigKey = `${cellTy}:${rowsLiteral}`;
      let entry = sharedRowsBySig.get(sigKey);
      if (entry === undefined) {
        const idx = sharedRowsEntries.length;
        entry = {
          placeholder: `__CROWS_PH_${idx}__`,
          name: `__CROWS_${idx}`,
          cellTy,
          body: rowsLiteral,
          count: 1,
        };
        sharedRowsBySig.set(sigKey, entry);
        sharedRowsEntries.push(entry);
      } else {
        entry.count += 1;
      }
      const kCols = l.params.length;
      const poolSetup: string[] = [];
      const buildCols = l.params.map((x, pi) => {
        if (x.ty.k === 'nat') return `r[${pi}] as u64`;
        if (x.ty.k === 'u32') return `r[${pi}] as u32`;
        if (x.ty.k === 'bool') return `r[${pi}] != 0`;
        const colMax = maxColVal[pi] ?? 0;
        if (!isCopyTyWith(x.ty, activeRsRules.copyAdts) && rows.length > colMax + 1) {
          poolSetup.push(
            `  let __p${pi}: [${rsTy(x.ty)}; ${colMax + 1}] = std::array::from_fn(__cval_${tyName(x.ty)});\n`,
          );
          return rsZeroCloneDup(x.ty, `&__p${pi}[r[${pi}] as usize]`);
        }
        return `__cval_${tyName(x.ty)}(r[${pi}] as usize)`;
      });
      const outTuple = buildCols.length === 1 ? `(${buildCols[0]},)` : `(${buildCols.join(', ')})`;
      corpusBlock = `{\n${poolSetup.join('')}${entry.placeholder}.chunks_exact(${kCols}).map(|r| ${outTuple}).collect()\n}`;
    } else {
      const formatRow = (row: Val[]): string =>
        row.length === 0
          ? '()'
          : row.length === 1
            ? `(${row[0] !== undefined ? rsExpr(valExpr(row[0])) : ''},)`
            : `(${row.map((v) => rsExpr(valExpr(v))).join(', ')})`;
      corpusBlock = `{\n  vec![\n${rows.map((row) => `    ${formatRow(row)},\n`).join('')}  ]\n}`;
    }

    const lid = id(l.name);
    const upper = lid.toUpperCase();
    let lc = `\n/// ${l.name} (${l.proven ? 'proven' : 'open'}): ${rows.length} enumerated cases.\npub fn corpus_${lid}() -> Vec<${tuple}> ${corpusBlock}\n`;
    lc += `pub const SEED_${upper}: u64 = ${seedOf(li)};\npub const PROPS_${upper}: u64 = ${p.props};\npub const PROP_LEN_${upper}: u64 = ${p.propLen};\n`;
    const pat =
      l.params.length === 0
        ? '()'
        : l.params.length === 1
          ? `(${l.params[0]?.name},)`
          : `(${l.params.map((x) => x.name).join(', ')})`;
    const argList = l.params.map((x) => x.name).join(', ');
    if (l.params.length === 0) {
      lc += `pub fn check_${lid}_definedness() -> LawStats { let runs = (corpus_${lid}().len() as u64) + PROPS_${upper}; if runs == 0 { return LawStats { total: 0, tested: 0, vacuous: 0, failed: 0 }; } match __eval_${lid}() { 0 => LawStats { total: runs, tested: runs, vacuous: 0, failed: runs }, 2 => LawStats { total: runs, tested: 0, vacuous: runs, failed: 0 }, _ => LawStats { total: runs, tested: runs, vacuous: 0, failed: 0 } } }\n`;
    } else {
      const genTuple =
        l.params.length === 1
          ? `(${l.params.map((x) => `gen_${tyName(x.ty)}(r, PROP_LEN_${upper})`).join(', ')},)`
          : `(${l.params.map((x) => `gen_${tyName(x.ty)}(r, PROP_LEN_${upper})`).join(', ')})`;
      lc += `pub fn check_${lid}_definedness() -> LawStats { __run_law(corpus_${lid}(), SEED_${upper}, PROPS_${upper}, |${pat}| __eval_${lid}(${argList}), |r| ${genTuple}) }\n`;
    }
    lawChunks.push(lc);
  });

  if (needsClistCopy) {
    o +=
      '\nfn __clist_val<T: Copy>(xs: &[T]) -> Rc<List<T>> { let mut l = Rc::new(List::Nil); for &x in xs.iter().rev() { l = Rc::new(List::Con(x, l)); } l }\n';
  }
  if (needsClistIdx) {
    o +=
      '\n#[inline(always)] fn __clist_idx<T>(xs: &[u16], mk: impl Fn(usize) -> T) -> Rc<List<T>> { let mut l = Rc::new(List::Nil); for &i in xs.iter().rev() { l = Rc::new(List::Con(mk(i as usize), l)); } l }\n';
  }
  for (const pool of pools) {
    if (pool.entries.length <= 1) {
      o += `\nfn __cval_${pool.key}(_i: usize) -> ${pool.rustType} { ${pool.entries[0] ?? 'unreachable!()'} }\n`;
    } else {
      const arms = pool.entries
        .map((entry, idx) => `    ${idx === pool.entries.length - 1 ? '_' : String(idx)} => ${entry},\n`)
        .join('');
      o += `\nfn __cval_${pool.key}(i: usize) -> ${pool.rustType} {\n  match i {\n${arms}  }\n}\n`;
    }
  }
  let joinedLaws = lawChunks.join('');
  for (const sr of sharedRowsEntries) {
    if (sr.count >= 2) {
      o += `\nconst ${sr.name}: &[${sr.cellTy}] = &[${sr.body}];\n`;
      joinedLaws = joinedLaws.replaceAll(`${sr.placeholder}.chunks_exact(`, `  ${sr.name}.chunks_exact(`);
    } else {
      joinedLaws = joinedLaws.replace(
        `${sr.placeholder}.chunks_exact(`,
        `  const ROWS: &[${sr.cellTy}] = &[\n    ${sr.body}\n  ];\n  ROWS.chunks_exact(`,
      );
    }
  }

  return o + joinedLaws;
}
