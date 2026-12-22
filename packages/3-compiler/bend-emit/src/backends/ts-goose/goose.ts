// Coq/Goose verification model emitter.
import { adtCtors, baseCtorsOf, ctorInfoFor } from '../../phases/frontend.js';
import {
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
  refuse,
  rtId,
  seedOf,
  type Stmt,
  type Ty,
  tyHasRecAdt,
  tyName,
  valExpr,
} from '../../phases/ir.js';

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
