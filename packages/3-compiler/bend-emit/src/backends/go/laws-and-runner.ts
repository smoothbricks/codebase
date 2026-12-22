// Go law drivers, DAG-indexed static corpus pools, emitGo entry, and differential conformance runner.
import { adtCtors, baseCtorsOf } from '../../phases/frontend.js';
import {
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
} from '../../phases/interproc-superopt.js';
import {
  compilerState,
  type CtorInfo,
  genTys,
  MIX,
  type Program,
  seedOf,
  type Ty,
  tyHasRecAdt,
  tyName,
  type Val,
  valExpr,
} from '../../phases/ir.js';
import { goData, goExpr, setActiveGoRules } from './emit-expr-stmt.js';
import { goCtorName, goHelper, goName, goTy } from './names-and-helpers.js';

function isScalarGoTy(t: Ty): boolean {
  return t.k === 'nat' || t.k === 'u32' || t.k === 'bool';
}

function scalarGoValExpr(v: Val): string {
  if ('nat' in v) return `uint64(${v.nat})`;
  if ('u32' in v) return `uint32(${v.u32 >>> 0})`;
  if ('bool' in v) return v.bool ? 'true' : 'false';
  return goExpr(valExpr(v));
}

function goValues(p: Program): string {
  let out = `
func writeNat(s *strings.Builder, x uint64) { s.WriteString(strconv.FormatUint(x, 10)) }${p.hasU32 ? '\nfunc writeU32(s *strings.Builder, x uint32) { s.WriteString(strconv.FormatUint(uint64(x), 10)) }' : ''}
func writeBool(s *strings.Builder, x bool) { s.WriteString(strconv.FormatBool(x)) }
func display[T any](x T, write func(*strings.Builder, T)) string {
  var s strings.Builder
  write(&s, x)
  return s.String()
}

type rng uint64
func (r *rng) next() uint64 {
  *r += ${MIX.inc}
  z := uint64(*r)
  z = (z ^ (z >> 30)) * ${MIX.m1}
  z = (z ^ (z >> 27)) * ${MIX.m2}
  return z ^ (z >> 31)
}
func genNat(r *rng, _ uint64) uint64 { return r.next() % 3 }${p.hasU32 ? '\nfunc genU32(r *rng, _ uint64) uint32 { return uint32(r.next()) }' : ''}
func genBool(r *rng, _ uint64) bool { return r.next() % 2 == 0 }
`;
  for (const t of genTys(p)) {
    if (t.k !== 'list' && t.k !== 'adt') continue;
    const ty = goTy(t);
    const writer = `func ${goHelper('write', t)}(s *strings.Builder, x ${ty})`;
    const gen = `func ${goHelper('gen', t)}(r *rng, m uint64) ${ty}`;
    if (t.k === 'list') {
      out += `\n${writer} {\n  s.WriteByte('[')\n  for ; x != nil; x = x.Tail { ${goHelper('write', t.el)}(s, x.Head); if x.Tail != nil { s.WriteByte(',') } }\n  s.WriteByte(']')\n}\n`;
      out += `${gen} {\n  var head ${ty}\n  end := &head\n  for n := r.next() % (m + 1); n != 0; n-- { *end = &List[${goTy(t.el)}]{Head: ${goHelper('gen', t.el)}(r, 3)}; end = &(*end).Tail }\n  return head\n}\n`;
    } else {
      const cs = adtCtors(t);
      const binding = cs.some((c) => c.fields.length > 0) ? 'v := ' : '';
      out += `\n${writer} {\n  switch ${binding}x.(type) {\n`;
      for (const c of cs) {
        out += `  case ${goCtorName(t, c.name)}:\n    s.WriteString(${JSON.stringify(c.name + (c.fields.length ? '(' : ''))})\n`;
        c.fields.forEach((f, i) => {
          if (i > 0) out += `    s.WriteByte(',')\n`;
          out += `    ${goHelper('write', f.ty)}(s, v.F${i})\n`;
        });
        if (c.fields.length) out += `    s.WriteByte(')')\n`;
      }
      const isRec = compilerState.recursiveAdts.has(tyName(t));
      const goGenArm = (c: CtorInfo, dExpr: string): string =>
        `${goCtorName(t, c.name)}{${c.fields.map((f) => `${goHelper('gen', f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'})`).join(', ')}}`;
      if (isRec) {
        const base = baseCtorsOf(t);
        out += `  default: panic("invalid Bend value")\n  }\n}\n${gen} {\n  d := m\n  if d > 3 { d = 3 }\n  if d == 0 {\n    switch r.next() % ${base.length} {\n`;
        base.forEach((c, i) => {
          out += `    ${i === base.length - 1 ? 'default' : `case ${i}`}: return ${goGenArm(c, '0')}\n`;
        });
        out += `    }\n  }\n  switch r.next() % ${cs.length} {\n`;
        cs.forEach((c, i) => {
          out += `  ${i === cs.length - 1 ? 'default' : `case ${i}`}: return ${goGenArm(c, 'd - 1')}\n`;
        });
        out += '  }\n}\n';
      } else {
        out += `  default: panic("invalid Bend value")\n  }\n}\n${gen} {\n  switch r.next() % ${cs.length} {\n`;
        cs.forEach((c, i) => {
          out += `  ${i === cs.length - 1 ? 'default' : `case ${i}`}: return ${goGenArm(c, '3')}\n`;
        });
        out += '  }\n}\n';
      }
    }
  }
  return out;
}

function goShow(t: Ty, x: string): string {
  switch (t.k) {
    case 'nat':
      return `strconv.FormatUint(${x}, 10)`;
    case 'u32':
      return `strconv.FormatUint(uint64(${x}), 10)`;
    case 'bool':
      return `strconv.FormatBool(${x})`;
    default:
      return `display[${goTy(t)}](${x}, ${goHelper('write', t)})`;
  }
}

interface GoCorpusPool {
  readonly key: string;
  readonly goType: string;
  readonly entries: string[];
  readonly indexByCode: Map<string, number>;
}

function emitGoLawsAndPools(p: Program, includeDefinedness: boolean): string {
  const poolMap = new Map<string, GoCorpusPool>();
  const pools: GoCorpusPool[] = [];
  const initSteps: string[] = [];
  let needsGoClist = false;

  const ensurePool = (t: Ty): GoCorpusPool => {
    const key = goName('cp', tyName(t));
    const existing = poolMap.get(key);
    if (existing !== undefined) return existing;
    const created: GoCorpusPool = { key, goType: goTy(t), entries: [], indexByCode: new Map() };
    poolMap.set(key, created);
    pools.push(created);
    return created;
  };

  const internGoStructured = (v: Val, t: Ty): number => {
    let rhs: string;
    if ('list' in v && t.k === 'list') {
      const elGoTy = goTy(t.el);
      if (v.list.length === 0) {
        rhs = `(*List[${elGoTy}])(nil)`;
      } else {
        needsGoClist = true;
        const elPoolKey = goName('cp', tyName(t.el));
        const elExprs = v.list.map((ev) =>
          isScalarGoTy(t.el) ? scalarGoValExpr(ev) : `${elPoolKey}[${internGoStructured(ev, t.el)}]`,
        );
        rhs = `__goClist([]${elGoTy}{${elExprs.join(', ')}})`;
      }
    } else if ('ctor' in v && t.k === 'adt') {
      const cInfo = adtCtors(t).find((c) => c.name === v.ctor);
      const fields =
        cInfo !== undefined
          ? cInfo.fields.map((f, fi) => {
              const av = v.args[fi];
              if (av === undefined) return '';
              if (isScalarGoTy(f.ty)) return scalarGoValExpr(av);
              const fPoolKey = goName('cp', tyName(f.ty));
              return `${fPoolKey}[${internGoStructured(av, f.ty)}]`;
            })
          : [];
      rhs = `${goCtorName(t, v.ctor)}{${fields.join(', ')}}`;
    } else {
      rhs = goExpr(valExpr(v));
    }
    const pool = ensurePool(t);
    let idx = pool.indexByCode.get(rhs);
    if (idx === undefined) {
      idx = pool.entries.length;
      pool.entries.push(rhs);
      pool.indexByCode.set(rhs, idx);
      initSteps.push(`  ${pool.key}[${idx}] = ${rhs}\n`);
    }
    return idx;
  };

  const lawChunks: string[] = [];
  p.laws.forEach((law, index) => {
    const params = law.params.map((x) => `${x.name} ${goTy(x.ty)}`);
    const args = law.params.map((x) => x.name);
    const name = goName('Law', law.name);
    let out = `\nfunc ${name}(${params.join(', ')}) (bool, string) {\n`;
    for (const h of law.hyps) {
      const atom = isScalarGoTy(h.ty);
      const a = goExpr(h.a);
      const b = goExpr(h.b);
      out += `  if ${atom ? a : goShow(h.ty, a)} != ${atom ? b : goShow(h.ty, b)} { return true, "vacuous" }\n`;
    }
    const atom = isScalarGoTy(law.ty);
    if (atom) out += `  a := ${goExpr(law.a)}\n  return a == ${goExpr(law.b)}, ${goShow(law.ty, 'a')}\n}\n`;
    else out += `  lhs := ${goShow(law.ty, goExpr(law.a))}\n  return lhs == ${goShow(law.ty, goExpr(law.b))}, lhs\n}\n`;

    const visit = ['kind string', 'index int', 'ok bool', 'lhs string', ...params].join(', ');
    out += `\nfunc ${goName('Drive', law.name)}(visit func(${visit})) {\n`;
    out += `  run := func(${['kind string', 'index int', ...params].join(', ')}) {\n    ok, lhs := ${name}(${args.join(', ')})\n    visit(${['kind', 'index', 'ok', 'lhs', ...args].join(', ')})\n  }\n`;

    const rows = p.cases.get(law.name) ?? [];
    const useIndexed = rows.length >= 16 && law.params.some((x) => !isScalarGoTy(x.ty));
    if (useIndexed) {
      const flatCells: string[] = [];
      for (const row of rows) {
        row.forEach((v, pi) => {
          const pt = law.params[pi]?.ty;
          if (pt === undefined) return;
          if (pt.k === 'nat' && 'nat' in v) flatCells.push(String(v.nat));
          else if (pt.k === 'u32' && 'u32' in v) flatCells.push(String(v.u32 >>> 0));
          else if (pt.k === 'bool' && 'bool' in v) flatCells.push(v.bool ? '1' : '0');
          else flatCells.push(String(internGoStructured(v, pt)));
        });
      }
      const kCols = law.params.length;
      const colExprs = law.params.map((x, pi) => {
        const cell = pi === 0 ? 'rows[off]' : `rows[off+${pi}]`;
        if (x.ty.k === 'nat') return cell;
        if (x.ty.k === 'u32') return `uint32(${cell})`;
        if (x.ty.k === 'bool') return `${cell} != 0`;
        return `${goName('cp', tyName(x.ty))}[int(${cell})]`;
      });
      out += `  rows := [...]uint64{${flatCells.join(', ')}}\n`;
      out += `  for ci, off := 0, 0; off < len(rows); ci, off = ci+1, off+${kCols} {\n    run(${['"law"', 'ci', ...colExprs].join(', ')})\n  }\n`;
    } else {
      rows.forEach((row, i) => {
        out += `  run(${['"law"', i, ...row.map((v) => goExpr(valExpr(v)))].join(', ')})\n`;
      });
    }

    if (args.length > 0) out += `  r := rng(${seedOf(index)})\n`;
    const draws = law.params.map((x) => `${goHelper('gen', x.ty)}(&r, ${p.propLen})`);
    out += `  for i := 0; i < ${p.props}; i++ { run(${['"prop"', 'i', ...draws].join(', ')}) }\n}\n`;
    if (includeDefinedness) {
      const ignored = law.params.map((x) => `_ ${goTy(x.ty)}`);
      out += `\nfunc ${goName('Check', `${law.name}_definedness`)}() LawStats {\n  var s LawStats\n  ${goName('Drive', law.name)}(func(${['_ string', '_ int', 'ok bool', 'lhs string', ...ignored].join(', ')}) {\n    s.Total++\n    if !ok { s.Failed++; s.Tested++ } else if lhs == "vacuous" { s.Vacuous++ } else { s.Tested++ }\n  })\n  return s\n}\n`;
    }
    lawChunks.push(out);
  });

  let poolOut = '';
  if (needsGoClist) {
    poolOut +=
      '\nfunc __goClist[T any](xs []T) *List[T] {\n  var l *List[T]\n  for i := len(xs) - 1; i >= 0; i-- { l = &List[T]{Head: xs[i], Tail: l} }\n  return l\n}\n';
  }
  if (pools.length > 0) {
    for (const pool of pools) {
      poolOut += `var ${pool.key} = make([]${pool.goType}, ${pool.entries.length})\n`;
    }
    poolOut += `func init() {\n${initSteps.join('')}}\n`;
  }
  return poolOut + lawChunks.join('');
}

export function emitGo(p: Program, module: string | null = null): string {
  const tagPreds = collectAdtTagPredRules(p.fns);
  const nullaryEqs = collectNullaryAdtEqRules(p.fns, tagPreds);
  const conds = collectCondInlineRules(p.fns, (fn) => {
    const fBody = fn.body;
    if (fn.ret.k !== 'bool' || fBody.k !== 'match') return false;
    const tArm = fBody.arms.find((a) => a.ctor === 'True')?.body ?? fBody.dflt;
    const fArm = fBody.arms.find((a) => a.ctor === 'False')?.body ?? fBody.dflt;
    if (tArm?.k !== 'ret' || fArm?.k !== 'ret') return false;
    const scrutN = fBody.scrut;
    const allParamsUsed = fn.params.every((pr) => pr.name === scrutN || tArm.e.k !== 'bool' || fArm.e.k !== 'bool');
    const isShortCircuit =
      (tArm.e.k === 'bool' && fArm.e.k === 'bool' && tArm.e.v !== fArm.e.v) ||
      (fArm.e.k === 'bool' && !fArm.e.v) ||
      (tArm.e.k === 'bool' && tArm.e.v);
    return allParamsUsed && isShortCircuit && fn.params.length <= 2;
  });
  setActiveGoRules({ conds, tagPreds, nullaryEqs });
  const needBits =
    p.natOps.has('popcount') ||
    p.natOps.has('ctz_z0') ||
    p.natOps.has('ctz_z64') ||
    p.natOps.has('bit_len') ||
    p.natOps.has('log2') ||
    p.u32Ops.has('popcount') ||
    p.u32Ops.has('ctz') ||
    p.u32Ops.has('log2');
  let out = `// Code generated by bend-emit from a checked Bend book. DO NOT EDIT.\n${module ?? ''}package ${module === null ? 'main' : 'bendmodel'}\n`;
  const imports: string[] = [];
  if (needBits) imports.push('"math/bits"');
  if (p.laws.length > 0) {
    imports.push('"strconv"', '"strings"');
    if (module === null) imports.push('"fmt"', '"os"');
  }
  if (imports.length > 0) {
    out += `\nimport (\n${imports.map((imp) => `  ${imp}\n`).join('')})\n`;
  }
  out += `\n${goData(p)}`;
  if (p.laws.length > 0) out += goValues(p);
  if (module !== null && p.laws.length > 0) {
    out +=
      '\ntype LawStats struct { Total int; Tested int; Vacuous int; Failed int }\nfunc (s LawStats) IsVacuous() bool { return s.Total > 0 && s.Tested == 0 }\nfunc (s LawStats) Passed() bool { return s.Failed == 0 && !s.IsVacuous() }\n';
  }
  out += emitGoLawsAndPools(p, module !== null);
  if (module !== null) return out;
  if (p.laws.length === 0) return `${out}\nfunc main() {}\n`;
  out +=
    '\nfunc main() {\n  allowVacuous := false\n  for _, arg := range os.Args[1:] { if arg == "--allow-vacuous" { allowVacuous = true } }\n  failed := false\n';
  for (const l of p.laws) {
    const params = l.params.map((x) => `${x.name} ${goTy(x.ty)}`);
    const show = l.params.map((x) => goShow(x.ty, x.name)).join(', ');
    out += `  {\n    total, tested, vacuous, lawFailed := 0, 0, 0, 0\n    ${goName('Drive', l.name)}(func(${['kind string', 'index int', 'ok bool', 'lhs string', ...params].join(', ')}) {\n      fmt.Printf("%s %s %d %t %s", kind, ${JSON.stringify(l.name)}, index, ok, lhs)\n      total++\n      if !ok { failed = true; lawFailed++; tested++; fmt.Print(" | args ", strings.Join([]string{${show}}, " ; ")) } else if lhs == "vacuous" { vacuous++ } else { tested++ }\n      fmt.Println()\n    })\n    fmt.Printf("definedness %s total=%d tested=%d vacuous=%d failed=%d\\n", ${JSON.stringify(l.name)}, total, tested, vacuous, lawFailed)\n    if !allowVacuous && total > 0 && tested == 0 { failed = true }\n  }\n`;
  }
  return `${out}  if failed { os.Exit(1) }\n}\n`;
}

export function emitRunner(stem: string, p: Program): string {
  const laws = p.laws.map((l) => ({ name: l.name, cases: p.cases.get(l.name)?.length ?? 0, proven: l.proven }));
  return `// GENERATED by bend-emit. Compare the checked laws on Rust, Goose, Go and TypeScript.
import { spawnSync } from "node:child_process";
const here = import.meta.dir;
const sh = (cmd: string, args: string[]) => {
  const t0 = performance.now();
  const r = spawnSync(cmd, args, { cwd: here, encoding: "utf8", maxBuffer: 1 << 28 });
  return { code: r.status ?? -1, out: r.stdout ?? "", err: r.error?.message ?? r.stderr ?? "", ms: performance.now() - t0 };
};
const build = process.argv.includes("--build");
const allowVacuous = process.argv.includes("--allow-vacuous");
const extra = allowVacuous ? ["--allow-vacuous"] : [];
if (build) {
  const rs = sh("rustc", ["-C", "opt-level=1", "--edition", "2021", "${stem}.rs", "-o", "${stem}_rs"]);
  if (rs.code !== 0) { console.error(rs.err); process.exit(2); }
  const gs = sh(process.env.GOOSE ?? "goose", ["build", "${stem}.goose"]);
  if (gs.code !== 0) { console.error(gs.err + gs.out); process.exit(2); }
  const go = sh("go", ["build", "-o", "${stem}_go", "${stem}.go"]);
  if (go.code !== 0) { console.error(go.err); process.exit(2); }
}
const runs = {
  rust: sh("./${stem}_rs", extra),
  goose: sh("./${stem}", []),
  go: sh("./${stem}_go", extra),
  ts: sh("bun", ["${stem}.ts", ...extra]),
};
type Row = { law: string; i: string; ok: string; v: string; args: string; kind: string };
const parse = (out: string): Row[] => out.split("\\n").filter((l) => l.startsWith("law ") || l.startsWith("prop ")).map((l) => {
  const [kind = "", law = "", i = "", ok = "", ...rest] = l.split(" ");
  const [v = "", args = ""] = rest.join(" ").split(" | args ");
  return { kind, law, i, ok, v, args };
});
const targets = ["rust", "goose", "go", "ts"] as const;
const rows = { rust: parse(runs.rust.out), goose: parse(runs.goose.out), go: parse(runs.go.out), ts: parse(runs.ts.out) };
const laws: { name: string; cases: number; proven: boolean }[] = ${JSON.stringify(laws)};
const isLawVacuous = (xs: Row[]): boolean => xs.length > 0 && xs.every((r) => r.ok === "true" && r.v === "vacuous");
let bad = 0;
for (const t of targets) {
  const anyVac = laws.some((l) => isLawVacuous(rows[t].filter((r) => r.law === l.name)));
  const vacFail = anyVac && (t === "goose" || !allowVacuous);
  const code = rows[t].some((r) => r.ok === "false") || vacFail ? 1 : 0;
  if (runs[t].code !== code || rows[t].length !== ${laws.reduce((n, l) => n + l.cases + p.props, 0)}) {
    console.error(t + ": unexpected exit or row count", runs[t].code, rows[t].length, runs[t].err);
    process.exit(2);
  }
}
for (const { name: law, cases, proven } of laws) {
  const per = targets.map((t) => rows[t].filter((r) => r.law === law));
  const ts = rows.ts.filter((r) => r.law === law);
  let disagree = -1;
  for (let k = 0; k < Math.max(cases + ${p.props}, ...per.map((xs) => xs.length)); k++) {
    const ref = ts[k];
    const kind = k < cases ? "law" : "prop";
    const i = String(k < cases ? k : k - cases);
    if (!ref || (ref.ok !== "true" && ref.ok !== "false") || per.some((xs, t) => {
      const r = xs[k];
      return !r || r.kind !== kind || r.i !== i || r.ok !== ref.ok || r.v !== ref.v
        || (targets[t] === "go" && r.args !== ref.args);
    })) { disagree = k; break; }
  }
  const fail = ts.find((r) => r.ok !== "true");
  const vacuous = ts.filter((r) => r.ok === "true" && r.v === "vacuous").length;
  const tested = ts.length - vacuous;
  const counts = per.map((xs, i) => targets[i] + " " + xs.filter((r) => r.ok === "true").length + "/" + xs.length);
  const vacFail = !allowVacuous && ts.length > 0 && tested === 0;
  const verdict = disagree < 0 && !fail && !vacFail ? "PASS" : vacFail && disagree < 0 && !fail ? "VACUOUS" : "FAIL";
  if (verdict !== "PASS") bad++;
  console.log(verdict + " " + law + " [" + (proven ? "proven" : "open") + "]: " + counts.join("  ") + "  tested=" + tested + " vacuous=" + vacuous + "  targets " + (disagree < 0 ? "agree" : "DISAGREE at row " + disagree));
  if (fail !== undefined) console.log(\`  counterexample (\${fail.kind} \${fail.i}): args \${fail.args}  lhs = \${fail.v}\`);
  if (disagree >= 0) for (const [i, xs] of per.entries()) console.log("  " + targets[i] + ": " + JSON.stringify(xs[disagree] ?? "missing"));
}
console.log("runtime ms: " + targets.map((t) => t + " " + runs[t].ms.toFixed(0)).join("  "));
process.exit(bad === 0 ? 0 : 1);
`;
}
