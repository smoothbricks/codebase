// Coq/Goose model emitter and TypeScript law/corpus/machine driver emitter.
import { adtCtors, baseCtorsOf, ctorInfoFor } from '../phases/frontend.js';
import {
  type AdtTagPredRule,
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
  type CondInlineRule,
  expandCondInlineCall,
  type NullaryAdtEqRule,
} from '../phases/interproc-superopt.js';
import {
  analyzeAdtMatchCollapse,
  type Arm,
  compilerState,
  type CtorInfo,
  type Expr,
  genTys,
  id,
  MIX,
  type NatBinOp,
  type NatUnOp,
  type Program,
  type RecordTrmcSpec,
  refuse,
  rtId,
  scheduleIrTcoMoves,
  seedOf,
  showVal,
  type Stmt,
  stmtReadsVar,
  type TcoCtx,
  tsRel,
  type Ty,
  tyHasRecAdt,
  tyName,
  type U32Op,
  valExpr,
} from '../phases/ir.js';
import {
  type MatchedRecordTrmcStep,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from '../phases/loop-superopt.js';

function gsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'i64';
    case 'u32':
      return refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
    case 'bool':
      return 'bool';
    case 'list':
      return 'i64'; // an index into this list type's arena; -1 is Nil
    case 'adt':
      return tyName(t);
  }
}

function gsExpr(e: Expr): string {
  switch (e.k) {
    case 'var':
      return e.n;
    case 'nat':
      return String(e.v);
    case 'u32':
    case 'u32bin':
    case 'u32un':
    case 'u32shift':
    case 'u32tonat':
    case 'u32fromnat':
      return refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
    case 'bool':
      return String(e.v);
    case 'natbin':
      return `${rtId(`nat_${e.op}`)}(${gsExpr(e.a)}, ${gsExpr(e.b)})`;
    case 'natun':
      return `${rtId(`nat_${e.op}`)}(${gsExpr(e.a)})`;
    case 'booltonat':
      return `${rtId('nat_from_bool')}(${gsExpr(e.a)})`;
    case 'cmp':
      if (e.ty === 'u32') {
        return refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
      }
      return `(${gsExpr(e.a)} ${e.op} ${gsExpr(e.b)})`;
    case 'append':
      return `append_${tyName({ k: 'list', el: e.el })}(${gsExpr(e.a)}, ${gsExpr(e.b)})`;
    case 'nil':
      return '-1';
    case 'cons':
      return `cons_${tyName({ k: 'list', el: e.el })}(${gsExpr(e.h)}, ${gsExpr(e.t)})`;
    case 'ctor': {
      const info = ctorInfoFor(e.ctor, e.ty);
      const an = tyName(e.ty);
      const cn = id(e.ctor);
      return info.fields.length === 0
        ? `${an}.${cn}`
        : `${an}.${cn} { ${info.fields.map((f, i) => `${f.name}: ${gsExpr(e.args[i] ?? refuse('missing field'))}`).join(', ')} }`;
    }
    case 'call':
      return `${id(e.f)}(${e.args.map(gsExpr).join(', ')})`;
  }
}

function gsStmt(s: Stmt, ind: string): string {
  switch (s.k) {
    case 'ret':
      return `${ind}return ${gsExpr(s.e)};\n`;
    case 'let':
      return `${ind}let ${s.n}: ${gsTy(s.ty)} = ${gsExpr(s.e)};\n${gsStmt(s.body, ind)}`;
    case 'unreachable':
      return `${ind}abort("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string): string =>
        a !== undefined
          ? gsStmt(a.body, ind2)
          : s.dflt !== null
            ? gsStmt(s.dflt, ind2)
            : `${ind2}abort("unreachable");\n`;
      if (t.k === 'nat') {
        const pb = arm('Succ')?.binds[0];
        return `${ind}if ${s.scrut} == 0 {\n${body(arm('Zero'), `${ind}  `)}${ind}} else {\n${pb !== undefined ? `${ind}  let ${pb.n}: i64 = ${s.scrut} - 1;\n` : ''}${body(arm('Succ'), `${ind}  `)}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if ${s.scrut} {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32')
        return refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
      if (t.k === 'list') {
        const c = arm('Con');
        const [hb, tb] = c?.binds ?? [];
        const ar = `ARENA_${tyName(t)}`;
        return `${ind}if ${s.scrut} < 0 {\n${body(arm('Nil'), `${ind}  `)}${ind}} else {\n${hb !== undefined ? `${ind}  let ${hb.n}: ${gsTy(hb.ty)} = ${ar}[${s.scrut}].head;\n` : ''}${tb !== undefined ? `${ind}  let ${tb.n}: i64 = ${ar}[${s.scrut}].tail;\n` : ''}${body(c, `${ind}  `)}${ind}}\n`;
      }
      let out = `${ind}match ${s.scrut} {\n`;
      for (const c of adtCtors(t)) {
        const a = arm(c.name);
        out += `${ind}  ${id(c.name)}${c.fields.length ? ' v__' : ''} => {\n`;
        a?.binds.forEach((b, i) => {
          out += `${ind}    let ${b.n}: ${gsTy(b.ty)} = v__.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        out += `${body(a, `${ind}    `)}${ind}  },\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}

function gsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>): string {
  let o = `fn ${rtId('nat_add')}(a: i64, b: i64) -> i64 { let s = a + b; assert(s < (1 << 48)); return s; }\n`;
  o += `fn ${rtId('nat_from_bool')}(b: bool) -> i64 { if b { return 1; } return 0; }\n`;
  if (ops.has('double')) o += `fn ${rtId('nat_double')}(a: i64) -> i64 { return ${rtId('nat_add')}(a, a); }\n`;
  if (ops.has('tri'))
    o += `fn ${rtId('nat_tri')}(a: i64) -> i64 { if a <= 1 { return 0; } if a % 2 == 0 { return ${rtId('nat_mul')}(a / 2, a - 1); } return ${rtId('nat_mul')}(a, (a - 1) / 2); }\n`;
  if (ops.has('sum_sq'))
    o += `fn ${rtId('nat_sum_sq')}(a: i64) -> i64 { if a <= 1 { return 0; } assert(a <= 94519); var p = 0; if a % 2 == 0 { p = (a / 2) * (a - 1); } else { p = a * ((a - 1) / 2); } let q = 2 * a - 1; if p % 3 == 0 { return (p / 3) * q; } return p * (q / 3); }\n`;
  if (ops.has('tetra'))
    o += `fn ${rtId('nat_tetra')}(a: i64) -> i64 { if a <= 1 { return 0; } assert(a <= 119086); var p = 0; if a % 2 == 0 { p = (a / 2) * (a - 1); } else { p = a * ((a - 1) / 2); } let q = a + 1; if p % 3 == 0 { return (p / 3) * q; } return p * (q / 3); }\n`;
  if (ops.has('prefix_xor'))
    o += `fn ${rtId('nat_prefix_xor')}(a: i64) -> i64 { if a <= 0 { return 0; } let r = a % 4; if r == 0 { return 0; } if r == 1 { return a - 1; } if r == 2 { return 1; } return a; }\n`;
  if (ops.has('sub')) o += `fn ${rtId('nat_sub')}(a: i64, b: i64) -> i64 { if a > b { return a - b; } return 0; }\n`;
  if (ops.has('mul') || ops.has('tri') || ops.has('pow') || ops.has('geom'))
    o += `fn ${rtId('nat_mul')}(a: i64, b: i64) -> i64 { if a != 0 && b > (((1 << 48) - 1) / a) { assert(false); } let p = a * b; assert(p < (1 << 48)); return p; }\n`;
  if (ops.has('div')) o += `fn ${rtId('nat_div')}(a: i64, b: i64) -> i64 { if b == 0 { return 0; } return a / b; }\n`;
  if (ops.has('mod')) o += `fn ${rtId('nat_mod')}(a: i64, b: i64) -> i64 { if b == 0 { return a; } return a % b; }\n`;
  if (ops.has('min')) o += `fn ${rtId('nat_min')}(a: i64, b: i64) -> i64 { if a < b { return a; } return b; }\n`;
  if (ops.has('max')) o += `fn ${rtId('nat_max')}(a: i64, b: i64) -> i64 { if a < b { return b; } return a; }\n`;
  if (ops.has('bit_and')) o += `fn ${rtId('nat_bit_and')}(a: i64, b: i64) -> i64 { return a & b; }\n`;
  if (ops.has('bit_or')) o += `fn ${rtId('nat_bit_or')}(a: i64, b: i64) -> i64 { return a | b; }\n`;
  if (ops.has('bit_xor')) o += `fn ${rtId('nat_bit_xor')}(a: i64, b: i64) -> i64 { return a ^ b; }\n`;
  if (ops.has('shl'))
    o += `fn ${rtId('nat_shl')}(a: i64, b: i64) -> i64 { if a == 0 { return 0; } assert(b < 48); let r = a << b; assert(r < (1 << 48) && (r >> b) == a); return r; }\n`;
  if (ops.has('shr')) o += `fn ${rtId('nat_shr')}(a: i64, b: i64) -> i64 { if b >= 48 { return 0; } return a >> b; }\n`;
  if (ops.has('pow'))
    o += `fn ${rtId('nat_pow')}(a: i64, b: i64) -> i64 { if b == 0 || a == 1 { return 1; } if a == 0 { return 0; } assert(b <= 47); var res = 1; var base = a; var exp = b; while exp > 0 { if (exp & 1) != 0 { res = ${rtId('nat_mul')}(res, base); } exp = exp >> 1; if exp > 0 { base = ${rtId('nat_mul')}(base, base); } } return res; }\n`;
  if (ops.has('geom'))
    o += `fn ${rtId('nat_geom')}(a: i64, b: i64) -> i64 { if b == 0 { return 0; } if a == 0 { return 1; } if a == 1 { return b; } assert(b <= 48); var s = 1; var i = 1; while i < b { s = ${rtId('nat_add')}(${rtId('nat_mul')}(s, a), 1); i = i + 1; } return s; }\n`;
  if (ops.has('popcount'))
    o += `fn ${rtId('nat_popcount')}(a: i64) -> i64 { var x = a; var c = 0; while x != 0 { x = x & (x - 1); c = c + 1; } return c; }\n`;
  if (ops.has('ctz_z0'))
    o += `fn ${rtId('nat_ctz_z0')}(a: i64) -> i64 { if a == 0 { return 0; } var x = a; var c = 0; while (x & 1) == 0 { x = x >> 1; c = c + 1; } return c; }\n`;
  if (ops.has('ctz_z64'))
    o += `fn ${rtId('nat_ctz_z64')}(a: i64) -> i64 { if a == 0 { return 64; } var x = a; var c = 0; while (x & 1) == 0 { x = x >> 1; c = c + 1; } return c; }\n`;
  if (ops.has('bit_len'))
    o += `fn ${rtId('nat_bit_len')}(a: i64) -> i64 { var x = a; var c = 0; while x > 0 { x = x >> 1; c = c + 1; } return c; }\n`;
  if (ops.has('log2'))
    o += `fn ${rtId('nat_log2')}(a: i64) -> i64 { var x = a; var c = 0; while x > 1 { x = x >> 1; c = c + 1; } return c; }\n`;
  return `${o}\n`;
}

export function emitGoose(p: Program): string {
  if (p.hasU32 || p.u32Ops.size > 0) {
    refuse('Goose target does not support U32 (use --ts-module, --rust-module, --go-module, or --c-module)');
  }
  let o = '// GENERATED by bend-emit from a checked Bend book. Do not edit.\n\n';
  o += gsNatHelpers(p.natOps);
  for (const a of p.adts) {
    const an = tyName(a);
    o += `enum ${an} { ${adtCtors(a)
      .map((c) =>
        c.fields.length
          ? `${id(c.name)} { ${c.fields.map((f) => `${f.name}: ${gsTy(f.ty)}`).join(', ')} }`
          : id(c.name),
      )
      .join(', ')} }\n`;
  }
  for (const l of p.lists) {
    if (l.k !== 'list') continue;
    const n = tyName(l);
    o += `struct Cell_${n} { head: ${gsTy(l.el)}, tail: i64 }\nvar ARENA_${n}: Cell_${n}[>..] = [];\n`;
    o += `fn cons_${n}(h: ${gsTy(l.el)}, t: i64) -> i64 { ARENA_${n}.push(Cell_${n} { head: h, tail: t }); return ARENA_${n}.len - 1; }\n`;
    o += `fn append_${n}(a: i64, b: i64) -> i64 {\n  var xs: ${gsTy(l.el)}[>..] = [];\n  var c = a;\n  while c >= 0 { xs.push(ARENA_${n}[c].head); c = ARENA_${n}[c].tail; }\n  var r = b;\n  var i = xs.len - 1;\n  while i >= 0 { r = cons_${n}(xs[i], r); i = i - 1; }\n  return r;\n}\n`;
  }
  o +=
    '\nfn show_Nat(x: i64, out: u8[>..]&) { format(out, x); }\nfn show_Bool(x: bool, out: u8[>..]&) { format(out, x); }\n';
  for (const a of p.adts) {
    const an = tyName(a);
    o += `fn show_${an}(x: ${an}, out: u8[>..]&) {\n  match x {\n${adtCtors(a)
      .map((c) =>
        c.fields.length
          ? `    ${id(c.name)} v => { format(out, "${c.name}("); ${c.fields.map((f, i) => `${i ? `format(out, ","); ` : ''}show_${tyName(f.ty)}(v.${f.name}, out);`).join(' ')} format(out, ")"); },\n`
          : `    ${id(c.name)} => { format(out, "${c.name}"); },\n`,
      )
      .join('')}  }\n}\n`;
  }
  for (const l of p.lists) {
    if (l.k !== 'list') continue;
    const n = tyName(l);
    o += `fn show_${n}(x: i64, out: u8[>..]&) {\n  format(out, "[");\n  var c = x;\n  var first = true;\n  while c >= 0 { if !first { format(out, ","); } first = false; show_${tyName(l.el)}(ARENA_${n}[c].head, out); c = ARENA_${n}[c].tail; }\n  format(out, "]");\n}\n`;
  }
  for (const f of p.fns) {
    o += `\n${f.recursive ? 'recursive ' : ''}fn ${id(f.name)}(${f.params.map((x) => `${x.name}: ${gsTy(x.ty)}`).join(', ')}) -> ${gsTy(f.ret)} {\n${gsStmt(f.gooseBody ?? f.body, '  ')}}\n`;
  }
  for (const l of p.laws) {
    const params = [...l.params.map((x) => `${x.name}: ${gsTy(x.ty)}`), 'out: u8[>..]&'].join(', ');
    o += `\nfn law_${id(l.name)}(${params}) -> bool {\n`;
    l.hyps.forEach((h, i) => {
      o += `  var ha${i}: u8[>..] = [];\n  var hb${i}: u8[>..] = [];\n  show_${tyName(h.ty)}(${gsExpr(h.a)}, ha${i});\n  show_${tyName(h.ty)}(${gsExpr(h.b)}, hb${i});\n  if !eq_bytes(ha${i}, hb${i}) { format(out, "vacuous"); return true; }\n`;
    });
    o += `  var sb: u8[>..] = [];\n  show_${tyName(l.ty)}(${gsExpr(l.a)}, out);\n  show_${tyName(l.ty)}(${gsExpr(l.b)}, sb);\n  return eq_bytes(out, sb);\n}\n`;
  }
  o +=
    '\nfn eq_bytes(a: u8[:], b: u8[:]) -> bool {\n  if a.len != b.len { return false; }\n  for i in a.len { if a[i] != b[i] { return false; } }\n  return true;\n}\n';
  o +=
    'fn is_vacuous(v: u8[:]) -> bool {\n  return v.len == 7 && v[0] == 118 && v[1] == 97 && v[2] == 99 && v[3] == 117 && v[4] == 111 && v[5] == 117 && v[6] == 115;\n}\n';
  o += '\nfn main() {\n  var failed = 0;\n';
  p.laws.forEach((l, li) => {
    const cs = p.cases.get(l.name) ?? [];
    o += '  {\n    var pass = 0;\n    var tested = 0;\n    var vacuous = 0;\n';
    cs.forEach((row, i) => {
      o += `    { var v: u8[>..] = []; let ok = law_${id(l.name)}(${[...row.map((v) => gsExpr(valExpr(v))), 'v'].join(', ')}); print("law ${l.name} ${i} ", ok, " ", v); if !ok { tested++; } else if is_vacuous(v) { pass++; vacuous++; } else { pass++; tested++; } }\n`;
    });
    o += `    print("summary ${l.name} ", pass, "/", ${cs.length}, " ${l.proven ? 'proven' : 'open'} tested=", tested, " vacuous=", vacuous);\n`;
    o += `    var r = Rng { s: ${seedOf(li)} };\n    var ppass = 0;\n    var ptested = 0;\n    var pvacuous = 0;\n    for i in ${p.props} {\n${l.params.map((x) => `      let ${x.name} = gen_${tyName(x.ty)}(r, ${p.propLen});\n`).join('')}      var v: u8[>..] = [];\n      let ok = law_${id(l.name)}(${[...l.params.map((x) => x.name), 'v'].join(', ')});\n      print("prop ${l.name} ", i, " ", ok, " ", v);\n      if !ok { ptested++; } else if is_vacuous(v) { ppass++; pvacuous++; } else { ppass++; ptested++; }\n    }\n`;
    o += `    print("propsummary ${l.name} ", ppass, "/${p.props} tested=", ptested, " vacuous=", pvacuous);\n`;
    o += `    let tot = ${cs.length + p.props};\n    let tot_tested = tested + ptested;\n    let tot_vacuous = vacuous + pvacuous;\n    let law_failed = (${cs.length} - pass) + (${p.props} - ppass);\n    print("definedness ${l.name} total=", tot, " tested=", tot_tested, " vacuous=", tot_vacuous, " failed=", law_failed);\n    failed = failed + law_failed;\n    if tot > 0 && tot_tested == 0 { failed = failed + 1; }\n  }\n`;
  });
  o += '  if failed != 0 { exit(1); }\n}\n';
  o += `\nstruct Rng { s: u64 }\nfn rng_next(r: Rng&) -> u64 { r.s = r.s + ${MIX.inc}; var z = r.s; z = (z ^ (z >> 30)) * ${MIX.m1}; z = (z ^ (z >> 27)) * ${MIX.m2}; return z ^ (z >> 31); }\n`;
  for (const t of genTys(p)) {
    const n = tyName(t);
    if (t.k === 'nat') o += 'fn gen_Nat(r: Rng&, m: i64) -> i64 { return (rng_next(r) % 3) as i64; }\n';
    else if (t.k === 'bool') o += 'fn gen_Bool(r: Rng&, m: i64) -> bool { return rng_next(r) % 2 == 0; }\n';
    else if (t.k === 'list')
      o += `fn gen_${n}(r: Rng&, m: i64) -> i64 {\n  let k = (rng_next(r) % ((m + 1) as u64)) as i64;\n  var xs: ${gsTy(t.el)}[>..] = [];\n  for j in k { xs.push(gen_${tyName(t.el)}(r, 3)); }\n  var l: i64 = -1;\n  var j = k - 1;\n  while j >= 0 { l = cons_${n}(xs[j], l); j = j - 1; }\n  return l;\n}\n`;
    else if (t.k === 'adt') {
      const cs = adtCtors(t);
      const isRec = compilerState.recursiveAdts.has(n);
      const arm = (c: CtorInfo, dExpr: string): string =>
        `${c.fields.map((f, j) => `let f${j} = gen_${tyName(f.ty)}(r, ${tyHasRecAdt(f.ty) ? dExpr : '3'}); `).join('')}return ${c.fields.length ? `${n}.${id(c.name)} { ${c.fields.map((f, j) => `${f.name}: f${j}`).join(', ')} }` : `${n}.${id(c.name)}`};`;
      if (isRec) {
        const base = baseCtorsOf(t);
        o += `fn gen_${n}(r: Rng&, m: i64) -> ${n} {\n  var d = m;\n  if d > 3 { d = 3; }\n  if d == 0 {\n    let c = rng_next(r) % ${base.length};\n${base.map((c, i) => `    if c == ${i} { ${arm(c, '0')} }\n`).join('')}    abort("gen");\n  }\n  let c = rng_next(r) % ${cs.length};\n${cs.map((c, i) => `  if c == ${i} { ${arm(c, 'd - 1')} }\n`).join('')}  abort("gen");\n}\n`;
      } else {
        o += `fn gen_${n}(r: Rng&, m: i64) -> ${n} {\n  let c = rng_next(r) % ${cs.length};\n${cs.map((c, i) => `  if c == ${i} { ${arm(c, '3')} }\n`).join('')}  abort("gen");\n}\n`;
      }
    }
  }
  return o;
}

// ---------- TypeScript

function tsTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'number';
    case 'u32':
      return 'number';
    case 'bool':
      return 'boolean';
    case 'list':
      return `List<${tsTy(t.el)}>`;
    case 'adt':
      return tyName(t);
  }
}

type TsInlineRules = {
  readonly conds: ReadonlyMap<string, CondInlineRule>;
  readonly tagPreds: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>;
  readonly zeroCtors?: Map<string, { readonly constName: string; readonly adtName: string; readonly ctorName: string }>;
  readonly constLists?: Map<string, { readonly constName: string; readonly elTy: Ty; readonly rhs: string }>;
};

let activeTsRules: TsInlineRules = {
  conds: new Map(),
  tagPreds: new Map(),
  nullaryEqs: new Map(),
};

function tsClosedAtomTag(e: Expr): string | null {
  if (e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil') return e.k;
  if (e.k === 'ctor') return e.args.length === 0 ? e.ctor : null;
  return tsClosedListTail(e);
}

function tsClosedListTail(e: Expr): string | null {
  let cur: Expr = e;
  while (cur.k === 'cons') {
    if (tsClosedAtomTag(cur.h) === null) return null;
    cur = cur.t;
  }
  return cur.k === 'nil' ? 'nil' : null;
}

function tsExpr(e: Expr): string {
  switch (e.k) {
    case 'var':
      return e.n;
    case 'nat':
      return String(e.v);
    case 'u32':
      return String(e.v >>> 0);
    case 'bool':
      return String(e.v);
    case 'natbin':
      return `${rtId(`nat_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'natun':
      return `${rtId(`nat_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32bin':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'u32un':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32shift':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'u32tonat':
      return `${rtId(`u32_${e.op}`)}(${tsExpr(e.a)})`;
    case 'u32fromnat':
      return `${rtId('u32_from_nat')}(${tsExpr(e.a)})`;
    case 'booltonat':
      return `(${tsExpr(e.a)} ? 1 : 0)`;
    case 'cmp':
      return e.ty === 'u32'
        ? `(((${tsExpr(e.a)}) >>> 0) ${tsRel(e.op)} ((${tsExpr(e.b)}) >>> 0))`
        : `(${tsExpr(e.a)} ${tsRel(e.op)} ${tsExpr(e.b)})`;
    case 'append':
      return `${rtId('list_append')}(${tsExpr(e.a)}, ${tsExpr(e.b)})`;
    case 'nil':
      return 'NIL';
    case 'cons': {
      const hCode = tsExpr(e.h);
      const tCode = tsExpr(e.t);
      const rhs = `{ $: "Con", head: ${hCode}, tail: ${tCode} }`;
      if (activeTsRules.constLists !== undefined && tsClosedListTail(e) !== null) {
        const key = `${tsTy(e.el)}::${rhs}`;
        let entry = activeTsRules.constLists.get(key);
        if (entry === undefined) {
          entry = { constName: `__L${activeTsRules.constLists.size}`, elTy: e.el, rhs };
          activeTsRules.constLists.set(key, entry);
        }
        return entry.constName;
      }
      return rhs;
    }
    case 'ctor': {
      const info = ctorInfoFor(e.ctor, e.ty);
      if (info.fields.length === 0 && activeTsRules.zeroCtors !== undefined) {
        const an = tyName(e.ty);
        const key = `${an}::${e.ctor}`;
        let entry = activeTsRules.zeroCtors.get(key);
        if (entry === undefined) {
          entry = { constName: `__C_${an}_${id(e.ctor)}`, adtName: an, ctorName: e.ctor };
          activeTsRules.zeroCtors.set(key, entry);
        }
        return entry.constName;
      }
      return `{ $: "${e.ctor}"${info.fields.map((f, i) => `, ${f.name}: ${tsExpr(e.args[i] ?? refuse('missing field'))}`).join('')} } as const`;
    }
    case 'call': {
      const eqRule = activeTsRules.nullaryEqs.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhs = e.args[eqRule.lhsIdx];
        const rhs = e.args[eqRule.rhsIdx];
        if (lhs !== undefined && rhs !== undefined) {
          const op = eqRule.invert ? '!==' : '===';
          return `((${tsExpr(lhs)}).$ ${op} (${tsExpr(rhs)}).$)`;
        }
      }
      const tpRule = activeTsRules.tagPreds.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        const op = tpRule.invert ? '!==' : '===';
        return `((${tsExpr(e.args[0])}).$ ${op} ${JSON.stringify(tpRule.targetCtor)})`;
      }
      const exp = expandCondInlineCall(e, activeTsRules.conds);
      if (exp !== null) {
        const cCode = tsExpr(exp.cond);
        if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
          if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
          if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
          return String(exp.trueExpr.v);
        }
        if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
          return `(${cCode} && ${tsExpr(exp.trueExpr)})`;
        }
        if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
          return `(${cCode} || ${tsExpr(exp.falseExpr)})`;
        }
      }
      return `${id(e.f)}(${e.args.map(tsExpr).join(', ')})`;
    }
  }
}

function tsEmitRecordTrmcStep(step: MatchedRecordTrmcStep, spec: RecordTrmcSpec, tco: TcoCtx, ind: string): string {
  let code = '';
  for (const lf of spec.listFields) {
    const up = step.updates[lf.idx];
    if (up?.k === 'cons') {
      const elTy = tsTy(lf.elTy);
      code += `${ind}const __node_${lf.idx}: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${tsExpr(up.elem)}, tail: NIL };\n`;
      code += `${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __node_${lf.idx}; } else { __trmc_head_${lf.idx} = __node_${lf.idx}; }\n${ind}__trmc_last_${lf.idx} = __node_${lf.idx};\n`;
    }
  }
  for (const af of spec.addFields) {
    const up = step.updates[af.idx];
    if (up?.k === 'add') {
      code +=
        af.scalarKind === 'nat'
          ? `${ind}__trmc_a_${af.idx} = ${rtId('nat_add')}(__trmc_a_${af.idx}, ${tsExpr(up.delta)});\n`
          : `${ind}__trmc_a_${af.idx} = ((__trmc_a_${af.idx} + ((${tsExpr(up.delta)}) >>> 0)) >>> 0);\n`;
    }
  }
  code += tsEmitSelfStepAssigns(step.selfArgs, tco, ind);
  return `${code}${ind}continue tail;\n`;
}

function tsEmitSelfStepAssigns(args: readonly Expr[], tco: TcoCtx, ind: string): string {
  let out = '';
  for (const op of scheduleIrTcoMoves(tco.params, args)) {
    const p = op.param;
    if (op.k === 'direct') {
      out += `${ind}${p.name} = ${tsExpr(op.expr)};\n`;
    } else if (op.k === 'save_temp') {
      out += `${ind}const __t${op.slot}: ${tsTy(p.ty)} = ${tsExpr(op.expr)};\n`;
    } else {
      out += `${ind}${p.name} = __t${op.slot};\n`;
    }
  }
  return out;
}

function tsStmt(s: Stmt, ind: string, tco: TcoCtx | null): string {
  if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
    const recStep = matchRecordTrmcStmt(s, tco.name, tco.recordTrmc);
    if (recStep !== null) return tsEmitRecordTrmcStep(recStep, tco.recordTrmc, tco, ind);
  }
  switch (s.k) {
    case 'ret':
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        return `${tsEmitSelfStepAssigns(s.e.args, tco, ind)}${ind}continue tail;\n`;
      }
      if (tco?.trmcElTy !== undefined) {
        if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
          const elTy = tco.trmcElTy;
          const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${tsExpr(s.e.h)}, tail: NIL };\n`;
          const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
          return `${nodeDecl}${linkCode}${tsEmitSelfStepAssigns(s.e.t.args, tco, ind)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
          const elTy = tco.trmcElTy;
          const loopCode = `${ind}for (let __c: List<${elTy}> = ${tsExpr(s.e.a)}; __c.$ === "Con"; __c = __c.tail) { const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: __c.head, tail: NIL }; if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; } __trmc_last = __node; }\n`;
          return `${loopCode}${tsEmitSelfStepAssigns(s.e.b.args, tco, ind)}${ind}continue tail;\n`;
        }
        return `${ind}const __res: List<${tco.trmcElTy}> = ${tsExpr(s.e)};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __res; return __trmc_head; }\n${ind}return __res;\n`;
      }
      if (tco?.recordTrmc !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.recordTrmc;
        if (s.e.k === 'ctor' && s.e.ctor === spec.ctor && s.e.args.length === spec.fields.length) {
          const listMap = new Map(spec.listFields.map((lf) => [lf.idx, lf]));
          const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
          let prep = '';
          const fieldPairs: string[] = [];
          s.e.args.forEach((arg, idx) => {
            const fname = spec.fields[idx]?.name ?? `f${idx}`;
            const lf = listMap.get(idx);
            const af = addMap.get(idx);
            if (lf !== undefined) {
              if (arg.k === 'nil') {
                fieldPairs.push(`, ${fname}: __trmc_head_${idx}`);
              } else {
                const elTy = tsTy(lf.elTy);
                prep += `${ind}let __out_${idx}: List<${elTy}> = ${tsExpr(arg)};\n${ind}if (__trmc_last_${idx} !== null) { __trmc_last_${idx}.tail = __out_${idx}; __out_${idx} = __trmc_head_${idx}; }\n`;
                fieldPairs.push(`, ${fname}: __out_${idx}`);
              }
            } else if (af !== undefined) {
              const isZeroLit = (arg.k === 'nat' && arg.v === 0) || (arg.k === 'u32' && arg.v >>> 0 === 0);
              if (isZeroLit) {
                fieldPairs.push(`, ${fname}: __trmc_a_${idx}`);
              } else {
                prep += `${ind}const __af_${idx}: number = ${tsExpr(arg)};\n`;
                const sumCode =
                  af.scalarKind === 'nat'
                    ? `${rtId('nat_add')}(__trmc_a_${idx}, __af_${idx})`
                    : `((__trmc_a_${idx} + (__af_${idx} >>> 0)) >>> 0)`;
                fieldPairs.push(`, ${fname}: (__trmc_a_${idx} === 0 ? __af_${idx} : ${sumCode})`);
              }
            } else {
              fieldPairs.push(`, ${fname}: ${tsExpr(arg)}`);
            }
          });
          return `${prep}${ind}return { $: "${spec.ctor}"${fieldPairs.join('')} };\n`;
        }
        const singleLf = spec.listFields.length === 1 && spec.addFields.length === 0 ? spec.listFields[0] : undefined;
        if (singleLf !== undefined) {
          const rebuild = spec.fields
            .map((fl, i) => `, ${fl.name}: ${i === singleLf.idx ? `__trmc_head_${singleLf.idx}` : `__res.${fl.name}`}`)
            .join('');
          return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (__trmc_last_${singleLf.idx} !== null) { __trmc_last_${singleLf.idx}.tail = __res.${singleLf.name}; return { $: "${spec.ctor}"${rebuild} }; }\n${ind}return __res;\n`;
        }
        const emptyCond = [
          ...spec.listFields.map((lf) => `__trmc_last_${lf.idx} === null`),
          ...spec.addFields.map((af) => `__trmc_a_${af.idx} === 0`),
        ].join(' && ');
        let mergeCode = '';
        const listSet = new Set(spec.listFields.map((lf) => lf.idx));
        const addMap = new Map(spec.addFields.map((af) => [af.idx, af]));
        for (const lf of spec.listFields) {
          const elTy = tsTy(lf.elTy);
          mergeCode += `${ind}let __out_${lf.idx}: List<${elTy}> = __res.${lf.name};\n${ind}if (__trmc_last_${lf.idx} !== null) { __trmc_last_${lf.idx}.tail = __res.${lf.name}; __out_${lf.idx} = __trmc_head_${lf.idx}; }\n`;
        }
        for (const af of spec.addFields) {
          const sumExpr =
            af.scalarKind === 'nat'
              ? `${rtId('nat_add')}(__trmc_a_${af.idx}, __res.${af.name})`
              : `((__trmc_a_${af.idx} + (__res.${af.name} >>> 0)) >>> 0)`;
          mergeCode += `${ind}const __sum_${af.idx}: number = __trmc_a_${af.idx} === 0 ? __res.${af.name} : ${sumExpr};\n`;
        }
        const rebuildFields = spec.fields
          .map(
            (fl, i) =>
              `, ${fl.name}: ${listSet.has(i) ? `__out_${i}` : addMap.has(i) ? `__sum_${i}` : `__res.${fl.name}`}`,
          )
          .join('');
        return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (${emptyCond}) return __res;\n${mergeCode}${ind}return { $: "${spec.ctor}"${rebuildFields} };\n`;
      }
      if (tco?.optionTrmc !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.optionTrmc;
        const step = matchOptionTrmcStep(s.e, tco.name, spec);
        const elTy = tsTy(spec.elTy);
        if (step !== null) {
          const nodeDecl = `${ind}const __node: { $: "Con"; head: ${elTy}; tail: List<${elTy}> } = { $: "Con", head: ${tsExpr(step.elem)}, tail: NIL };\n`;
          const linkCode = `${ind}if (__trmc_last !== null) { __trmc_last.tail = __node; } else { __trmc_head = __node; }\n${ind}__trmc_last = __node;\n`;
          return `${nodeDecl}${linkCode}${tsEmitSelfStepAssigns(step.selfArgs, tco, ind)}${ind}continue tail;\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.noneCtor) {
          return `${ind}return ${tsExpr(s.e)};\n`;
        }
        if (s.e.k === 'ctor' && s.e.ctor === spec.someCtor && s.e.args[0] !== undefined) {
          return `${ind}const __tail: List<${elTy}> = ${tsExpr(s.e.args[0])};\n${ind}if (__trmc_last !== null) { __trmc_last.tail = __tail; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; }\n${ind}return { $: "${spec.someCtor}", ${spec.someFieldName}: __tail };\n`;
        }
        return `${ind}const __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}if (__trmc_last === null) return __res;\n${ind}switch (__res.$) { case "${spec.noneCtor}": return __res; case "${spec.someCtor}": { __trmc_last.tail = __res.${spec.someFieldName}; return { $: "${spec.someCtor}", ${spec.someFieldName}: __trmc_head }; } }\n`;
      }
      if (tco?.rightFold !== undefined && tco.recordRetTy !== undefined) {
        const spec = tco.rightFold;
        const step = matchRightFoldStep(s.e, tco.name, spec);
        if (step !== null) {
          const fields = step.capturedExprs.map((ce, i) => `a${i}: ${tsExpr(ce)}, `).join('');
          const pushCode = `${ind}__rf_top = { ${fields}prev: __rf_top };\n`;
          return `${pushCode}${tsEmitSelfStepAssigns(step.selfArgs, tco, ind)}${ind}continue tail;\n`;
        }
        let foldExpr: string;
        if (spec.k === 'call') {
          const argsArr = Array.from({ length: spec.totalArity }, () => '__res');
          spec.captured.forEach((c, i) => {
            argsArr[c.argIdx] = `__rf_top.a${i}`;
          });
          foldExpr = `${id(spec.stepFn)}(${argsArr.join(', ')})`;
        } else {
          const lhs = spec.recIdx === 0 ? '__res' : '__rf_top.a0';
          const rhs = spec.recIdx === 0 ? '__rf_top.a0' : '__res';
          foldExpr = `${rtId(`${spec.binKind === 'natbin' ? 'nat' : 'u32'}_${spec.op}`)}(${lhs}, ${rhs})`;
        }
        return `${ind}let __res: ${tco.recordRetTy} = ${tsExpr(s.e)};\n${ind}while (__rf_top !== null) { __res = ${foldExpr}; __rf_top = __rf_top.prev; }\n${ind}return __res;\n`;
      }
      return `${ind}return ${tsExpr(s.e)};\n`;
    case 'let': {
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
        const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
        if (tArm !== null && fArm !== null && !stmtReadsVar(tArm, s.n) && !stmtReadsVar(fArm, s.n)) {
          return `${ind}if (${tsExpr(s.e)}) {\n${tsStmt(tArm, `${ind}  `, tco)}${ind}} else {\n${tsStmt(fArm, `${ind}  `, tco)}${ind}}\n`;
        }
      }
      return `${ind}const ${s.n} = ${tsExpr(s.e)};\n${tsStmt(s.body, ind, tco)}`;
    }
    case 'unreachable':
      return `${ind}throw new Error("unreachable");\n`;
    case 'match': {
      const t = s.ty;
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const body = (a: Arm | undefined, ind2: string): string =>
        a !== undefined
          ? tsStmt(a.body, ind2, tco)
          : s.dflt !== null
            ? tsStmt(s.dflt, ind2, tco)
            : `${ind2}throw new Error("unreachable");\n`;
      if (t.k === 'nat') {
        const pb = arm('Succ')?.binds[0];
        const succ = body(arm('Succ'), `${ind}  `);
        const bound =
          pb !== undefined && new RegExp(`\\b${pb.n}\\b`).test(succ) ? `${ind}  const ${pb.n} = ${s.scrut} - 1;\n` : '';
        return `${ind}if (${s.scrut} === 0) {\n${body(arm('Zero'), `${ind}  `)}${ind}} else {\n${bound}${succ}${ind}}\n`;
      }
      if (t.k === 'bool')
        return `${ind}if (${s.scrut}) {\n${body(arm('True'), `${ind}  `)}${ind}} else {\n${body(arm('False'), `${ind}  `)}${ind}}\n`;
      if (t.k === 'u32') return refuse('TypeScript target does not support pattern matching directly on U32');
      const ctors =
        t.k === 'list'
          ? [
              { name: 'Nil', fields: [] },
              { name: 'Con', fields: [{ name: 'head' }, { name: 'tail' }] },
            ]
          : adtCtors(t);
      const collapse = t.k === 'adt' ? analyzeAdtMatchCollapse(s, ctors) : null;
      const iterCtors = collapse !== null ? collapse.explicitCtors : ctors;
      let out = `${ind}switch (${s.scrut}.$) {\n`;
      for (const c of iterCtors) {
        const a = arm(c.name);
        out += `${ind}  case "${c.name}": {\n`;
        const arms = body(a, `${ind}    `);
        // a field the arm never reads is not bound: the emitted module compiles under noUnusedLocals
        a?.binds.forEach((b, i) => {
          if (new RegExp(`\\b${b.n}\\b`).test(arms))
            out += `${ind}    const ${b.n} = ${s.scrut}.${c.fields[i]?.name ?? refuse('field')};\n`;
        });
        out += `${arms}${ind}  }\n`;
      }
      if (collapse !== null) {
        out += `${ind}  default: {\n${tsStmt(collapse.majorityStmt, `${ind}    `, tco)}${ind}  }\n`;
      }
      return `${out}${ind}}\n`;
    }
  }
}

function tsNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>, ex: string): string {
  let o = `${ex}function ${rtId('nat_add')}(a: number, b: number): number { const s = a + b; if (!(s < 2 ** 48)) throw new Error("Nat past 2^48"); return s; }\n`;
  if (ops.has('double'))
    o += `${ex}function ${rtId('nat_double')}(a: number): number { return ${rtId('nat_add')}(a, a); }\n`;
  if (ops.has('tri'))
    o += `${ex}function ${rtId('nat_tri')}(a: number): number { if (a > 23726566) throw new Error("Nat past 2^48"); return a <= 1 ? 0 : (a * (a - 1)) / 2; }\n`;
  if (ops.has('sum_sq'))
    o += `${ex}function ${rtId('nat_sum_sq')}(a: number): number { if (a > 94519) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = 2 * a - 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('tetra'))
    o += `${ex}function ${rtId('nat_tetra')}(a: number): number { if (a > 119086) throw new Error("Nat past 2^48"); if (a <= 1) return 0; const p = (a & 1) === 0 ? (a / 2) * (a - 1) : a * ((a - 1) / 2); const q = a + 1; return p % 3 === 0 ? (p / 3) * q : p * (q / 3); }\n`;
  if (ops.has('prefix_xor'))
    o += `${ex}function ${rtId('nat_prefix_xor')}(a: number): number { if (a <= 0) return 0; const r = a % 4; return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a; }\n`;
  if (ops.has('sub'))
    o += `${ex}function ${rtId('nat_sub')}(a: number, b: number): number { return a > b ? a - b : 0; }\n`;
  if (ops.has('mul'))
    o += `${ex}function ${rtId('nat_mul')}(a: number, b: number): number { const p = a * b; if (!(p < 2 ** 48)) throw new Error("Nat past 2^48"); return p; }\n`;
  if (ops.has('div'))
    o += `${ex}function ${rtId('nat_div')}(a: number, b: number): number { return b === 0 ? 0 : Math.floor(a / b); }\n`;
  if (ops.has('mod'))
    o += `${ex}function ${rtId('nat_mod')}(a: number, b: number): number { return b === 0 ? a : a % b; }\n`;
  if (ops.has('min')) o += `${ex}function ${rtId('nat_min')}(a: number, b: number): number { return a < b ? a : b; }\n`;
  if (ops.has('max')) o += `${ex}function ${rtId('nat_max')}(a: number, b: number): number { return a < b ? b : a; }\n`;
  if (ops.has('bit_and'))
    o += `${ex}function ${rtId('nat_bit_and')}(a: number, b: number): number { return Number(BigInt(a) & BigInt(b)); }\n`;
  if (ops.has('bit_or'))
    o += `${ex}function ${rtId('nat_bit_or')}(a: number, b: number): number { return Number(BigInt(a) | BigInt(b)); }\n`;
  if (ops.has('bit_xor'))
    o += `${ex}function ${rtId('nat_bit_xor')}(a: number, b: number): number { return Number(BigInt(a) ^ BigInt(b)); }\n`;
  if (ops.has('shl'))
    o += `${ex}function ${rtId('nat_shl')}(a: number, b: number): number { if (a === 0) return 0; if (b >= 48) throw new Error("Nat past 2^48"); const r = BigInt(a) << BigInt(b); if (r >= (1n << 48n)) throw new Error("Nat past 2^48"); return Number(r); }\n`;
  if (ops.has('shr'))
    o += `${ex}function ${rtId('nat_shr')}(a: number, b: number): number { return b >= 48 ? 0 : Number(BigInt(a) >> BigInt(b)); }\n`;
  if (ops.has('pow'))
    o += `${ex}function ${rtId('nat_pow')}(a: number, b: number): number { if (b === 0 || a === 1) return 1; if (a === 0) return 0; if (b > 47) throw new Error("Nat past 2^48"); let res = 1; let base = a; let exp = b; for (;;) { if ((exp & 1) !== 0) { res *= base; if (!(res < 2 ** 48)) throw new Error("Nat past 2^48"); } exp = Math.floor(exp / 2); if (exp === 0) return res; base *= base; if (!(base < 2 ** 48)) throw new Error("Nat past 2^48"); } }\n`;
  if (ops.has('geom'))
    o += `${ex}function ${rtId('nat_geom')}(a: number, b: number): number { if (b === 0) return 0; if (a === 0) return 1; if (a === 1) return b; if (b > 48) throw new Error("Nat past 2^48"); if (a === 2) return (2 ** b) - 1; let s = 1; for (let i = 1; i < b; i++) { s = s * a + 1; if (!(s < 2 ** 48)) throw new Error("Nat past 2^48"); } return s; }\n`;
  if (ops.has('popcount'))
    o += `${ex}function ${rtId('nat_popcount')}(a: number): number { let x = BigInt(a); let c = 0; while (x !== 0n) { x &= x - 1n; c++; } return c; }\n`;
  if (ops.has('ctz_z0'))
    o += `${ex}function ${rtId('nat_ctz_z0')}(a: number): number { if (a === 0) return 0; let x = BigInt(a); let c = 0; while ((x & 1n) === 0n) { x >>= 1n; c++; } return c; }\n`;
  if (ops.has('ctz_z64'))
    o += `${ex}function ${rtId('nat_ctz_z64')}(a: number): number { if (a === 0) return 64; let x = BigInt(a); let c = 0; while ((x & 1n) === 0n) { x >>= 1n; c++; } return c; }\n`;
  if (ops.has('bit_len'))
    o += `${ex}function ${rtId('nat_bit_len')}(a: number): number { if (a === 0) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 64 - Math.clz32(hi) : 32 - Math.clz32(a >>> 0); }\n`;
  if (ops.has('log2'))
    o += `${ex}function ${rtId('nat_log2')}(a: number): number { if (a <= 1) return 0; const hi = Math.floor(a / 4294967296) >>> 0; return hi !== 0 ? 63 - Math.clz32(hi) : 31 - Math.clz32(a >>> 0); }\n`;
  return o;
}

function tsU32Helpers(ops: ReadonlySet<U32Op>, ex: string): string {
  let o = '';
  if (ops.has('add'))
    o += `${ex}function ${rtId('u32_add')}(a: number, b: number): number { return ((a >>> 0) + (b >>> 0)) >>> 0; }\n`;
  if (ops.has('sub'))
    o += `${ex}function ${rtId('u32_sub')}(a: number, b: number): number { return ((a >>> 0) - (b >>> 0)) >>> 0; }\n`;
  if (ops.has('mul'))
    o += `${ex}function ${rtId('u32_mul')}(a: number, b: number): number { return Math.imul(a >>> 0, b >>> 0) >>> 0; }\n`;
  if (ops.has('div'))
    o += `${ex}function ${rtId('u32_div')}(a: number, b: number): number { const y = b >>> 0; return y === 0 ? 0 : Math.floor((a >>> 0) / y) >>> 0; }\n`;
  if (ops.has('mod'))
    o += `${ex}function ${rtId('u32_mod')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return y === 0 ? x : (x % y) >>> 0; }\n`;
  if (ops.has('bit_and'))
    o += `${ex}function ${rtId('u32_bit_and')}(a: number, b: number): number { return ((a >>> 0) & (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_or'))
    o += `${ex}function ${rtId('u32_bit_or')}(a: number, b: number): number { return ((a >>> 0) | (b >>> 0)) >>> 0; }\n`;
  if (ops.has('bit_xor'))
    o += `${ex}function ${rtId('u32_bit_xor')}(a: number, b: number): number { return ((a >>> 0) ^ (b >>> 0)) >>> 0; }\n`;
  if (ops.has('min'))
    o += `${ex}function ${rtId('u32_min')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return x < y ? x : y; }\n`;
  if (ops.has('max'))
    o += `${ex}function ${rtId('u32_max')}(a: number, b: number): number { const x = a >>> 0; const y = b >>> 0; return x < y ? y : x; }\n`;
  if (ops.has('inc')) o += `${ex}function ${rtId('u32_inc')}(a: number): number { return ((a >>> 0) + 1) >>> 0; }\n`;
  if (ops.has('not')) o += `${ex}function ${rtId('u32_not')}(a: number): number { return (~(a >>> 0)) >>> 0; }\n`;
  if (ops.has('shl1')) o += `${ex}function ${rtId('u32_shl1')}(a: number): number { return ((a >>> 0) << 1) >>> 0; }\n`;
  if (ops.has('shr1')) o += `${ex}function ${rtId('u32_shr1')}(a: number): number { return (a >>> 0) >>> 1; }\n`;
  if (ops.has('shl'))
    o += `${ex}function ${rtId('u32_shl')}(a: number, n: number): number { return n >= 32 ? 0 : ((a >>> 0) << n) >>> 0; }\n`;
  if (ops.has('shr'))
    o += `${ex}function ${rtId('u32_shr')}(a: number, n: number): number { return n >= 32 ? 0 : (a >>> 0) >>> n; }\n`;
  if (ops.has('to_nat')) o += `${ex}function ${rtId('u32_to_nat')}(a: number): number { return a >>> 0; }\n`;
  if (ops.has('from_nat')) o += `${ex}function ${rtId('u32_from_nat')}(n: number): number { return n >>> 0; }\n`;
  if (ops.has('popcount'))
    o += `${ex}function ${rtId('u32_popcount')}(a: number): number { let x = a >>> 0; x = (x - ((x >>> 1) & 0x55555555)) >>> 0; x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0; return (Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24); }\n`;
  if (ops.has('ctz'))
    o += `${ex}function ${rtId('u32_ctz')}(a: number): number { const x = a >>> 0; return x === 0 ? 32 : (31 - Math.clz32((x & (-x | 0)) >>> 0)); }\n`;
  if (ops.has('log2'))
    o += `${ex}function ${rtId('u32_log2')}(a: number): number { const x = a >>> 0; return x === 0 ? 0 : (31 - Math.clz32(x)); }\n`;
  return o;
}

// The seeded generators, the same splitmix64 stream in every target.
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

// Module mode: each law's enumerated corpus, its seed and its draw size, beside the generators, for a
// binding driver that runs the model and the code on the same inputs.
export function emitTsCorpus(p: Program): string {
  let o = '';
  if (p.laws.length > 0) {
    o +=
      '\nexport interface LawStats { readonly total: number; readonly tested: number; readonly vacuous: number; readonly failed: number; readonly isVacuous: boolean; readonly passed: boolean; }\n';
  }
  p.laws.forEach((l, li) => {
    const tuple = `[${l.params.map((x) => tsTy(x.ty)).join(', ')}]`;
    const rows = p.cases.get(l.name) ?? [];
    const corpusBlock =
      rows.length === 0
        ? '{ return []; }'
        : `{\n  return [\n${rows.map((row) => `    [${row.map((v) => tsExpr(valExpr(v))).join(', ')}],\n`).join('')}  ];\n}`;
    o += `\n/** ${l.name} (${l.proven ? 'proven' : 'open'}): ${rows.length} enumerated cases. */\nexport function corpus_${id(l.name)}(): ${tuple}[] ${corpusBlock}\n`;
    o += `/** ${l.name}'s seed and draw size: the same stream every target draws. */\nexport const SEED_${id(l.name).toUpperCase()} = ${seedOf(li)}n;\nexport const PROPS_${id(l.name).toUpperCase()} = ${p.props};\nexport const PROP_LEN_${id(l.name).toUpperCase()} = ${p.propLen};\n`;
    const pat = `[${l.params.map((x) => x.name).join(', ')}]`;
    const argList = l.params.map((x) => x.name).join(', ');
    if (l.params.length === 0) {
      o += `export function check_${id(l.name)}_definedness(): LawStats {\n  const runs = corpus_${id(l.name)}().length + PROPS_${id(l.name).toUpperCase()};\n  if (runs === 0) return { total: 0, tested: 0, vacuous: 0, failed: 0, isVacuous: false, passed: true };\n  const [ok, v] = law_${id(l.name)}();\n  const total = runs;\n  const failed = !ok ? runs : 0;\n  const vacuous = ok && v === "vacuous" ? runs : 0;\n  const tested = !ok || v !== "vacuous" ? runs : 0;\n  const isVacuous = total > 0 && tested === 0;\n  return { total, tested, vacuous, failed, isVacuous, passed: failed === 0 && !isVacuous };\n}\n`;
    } else {
      o += `export function check_${id(l.name)}_definedness(): LawStats {\n  let total = 0; let tested = 0; let vacuous = 0; let failed = 0;\n  for (const ${pat} of corpus_${id(l.name)}()) {\n    const [ok, v] = law_${id(l.name)}(${argList});\n    total++; if (!ok) { failed++; tested++; } else if (v === "vacuous") vacuous++; else tested++;\n  }\n  const r = new Rng(SEED_${id(l.name).toUpperCase()});\n  for (let i = 0; i < PROPS_${id(l.name).toUpperCase()}; i++) {\n    ${l.params.map((x) => `const ${x.name} = gen_${tyName(x.ty)}(r, PROP_LEN_${id(l.name).toUpperCase()}); `).join('')}const [ok, v] = law_${id(l.name)}(${argList});\n    total++; if (!ok) { failed++; tested++; } else if (v === "vacuous") vacuous++; else tested++;\n  }\n  const isVacuous = total > 0 && tested === 0;\n  return { total, tested, vacuous, failed, isVacuous, passed: failed === 0 && !isVacuous };\n}\n`;
    }
  });
  return o;
}

export function emitTsMachines(p: Program): string {
  let o = '';
  for (const m of p.machines) {
    o += `\n/** Machine ${m.name}: ${m.inputs.length} enumerated inputs. */\nexport function inputs_${m.name}(): ${tsTy(m.inputTy)}[] {\n  return [\n${m.inputs.map((v) => `    ${tsExpr(valExpr(v))},\n`).join('')}  ];\n}\n`;
    o += `\nexport const machine_${m.name} = {\n  name: ${JSON.stringify(m.name)},\n  init: ${id(m.init.name)},\n  step: ${id(m.step.name)},\n  inputs: inputs_${m.name},\n  showState: show_${tyName(m.stateTy)},\n  showInput: show_${tyName(m.inputTy)},${m.handled !== null ? `\n  isHandledSelfLoop: ${id(m.handled.name)},` : ''}\n} as const;\n`;
  }
  return o;
}

// Pure Scoped TypeScript (STS) 48-bit exact Nat helpers with zero BigInt usage.
// Compiles cleanly under scriptc --tier static-only with zero dynamic fallbacks.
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
  activeTsRules = { conds, tagPreds, nullaryEqs, zeroCtors, constLists };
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
      const rfTyName = `__Rf_${id(f.name)}`;
      const rfFields = f.rightFold.captured.map((c, i) => `readonly a${i}: ${tsTy(c.ty)}; `).join('');
      const rfTypeDecl = `type ${rfTyName} = { ${rfFields}readonly prev: ${rfTyName} | null };\n`;
      const tco: TcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retTs };
      o += `\n${rfTypeDecl}export function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${retTs} {\n  let __rf_top: ${rfTyName} | null = null;\n  tail: for (;;) {\n${tsStmt(f.body, '    ', tco)}  }\n}\n`;
    } else {
      o += `\nexport function ${id(f.name)}(${f.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): ${tsTy(f.ret)} {\n${tsStmt(f.body, '  ', null)}}\n`;
    }
  }
  for (const l of p.laws) {
    o += `\nexport function law_${id(l.name)}(${l.params.map((x) => `${x.name}: ${tsTy(x.ty)}`).join(', ')}): [boolean, string] {\n`;
    for (const h of l.hyps)
      o += `  if (show_${tyName(h.ty)}(${tsExpr(h.a)}) !== show_${tyName(h.ty)}(${tsExpr(h.b)})) return [true, "vacuous"];\n`;
    o += `  const sa = show_${tyName(l.ty)}(${tsExpr(l.a)});\n  return [sa === show_${tyName(l.ty)}(${tsExpr(l.b)}), sa];\n}\n`;
  }
  const buildSingletons = (): string => {
    let sOut = '';
    for (const s of zeroCtors.values()) {
      sOut += `const ${s.constName}: ${s.adtName} = { $: ${JSON.stringify(s.ctorName)} };\n`;
    }
    for (const l of constLists.values()) {
      sOut += `const ${l.constName}: List<${tsTy(l.elTy)}> = ${l.rhs};\n`;
    }
    activeTsRules = { conds, tagPreds, nullaryEqs };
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

// ---------- Go

// Leave ordinary model names readable; encode qualified names in a disjoint namespace.
