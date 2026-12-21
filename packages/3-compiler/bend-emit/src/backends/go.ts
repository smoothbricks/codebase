// Go target emitter and multi-target differential conformance runner generator.
import { adtCtors, baseCtorsOf } from '../phases/frontend.js';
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
  type AdtTy,
  analyzeAdtMatchCollapse,
  children,
  compilerState,
  type CtorInfo,
  type Expr,
  genTys,
  type Law,
  MIX,
  type NatBinOp,
  type NatUnOp,
  type Program,
  refuse,
  seedOf,
  type Stmt,
  type TcoCtx,
  type Ty,
  tyHasRecAdt,
  tyName,
  type U32Op,
  valExpr,
} from '../phases/ir.js';

function goName(role: string, name: string): string {
  return /^[A-Za-z0-9_]+$/.test(name)
    ? `${role}_${name}`
    : `${role}Q_${name.replace(/[^a-zA-Z0-9]/gu, (c) => `_${c.codePointAt(0)?.toString(16)}_`)}`;
}

function goCtorName(t: AdtTy, ctorName: string): string {
  return t.args.length === 0 ? goName('Ctor', ctorName) : goName('Ctor', `${tyName(t)}_${ctorName}`);
}

function goTy(t: Ty): string {
  switch (t.k) {
    case 'nat':
      return 'uint64';
    case 'u32':
      return 'uint32';
    case 'bool':
      return 'bool';
    case 'list':
      return `*List[${goTy(t.el)}]`;
    case 'adt':
      return goName('Type', tyName(t));
  }
}

function goHelper(op: string, t: Ty): string {
  switch (t.k) {
    case 'nat':
      return `${op}Nat`;
    case 'u32':
      return `${op}U32`;
    case 'bool':
      return `${op}Bool`;
    case 'list':
      return goHelper(`${op}List`, t.el);
    case 'adt':
      return goName(`${op}Type`, tyName(t));
  }
}

function goNatBinFn(op: NatBinOp): string {
  switch (op) {
    case 'add':
      return 'natAdd';
    case 'sub':
      return 'natSub';
    case 'mul':
      return 'natMul';
    case 'div':
      return 'natDiv';
    case 'mod':
      return 'natMod';
    case 'min':
      return 'natMin';
    case 'max':
      return 'natMax';
    case 'bit_and':
      return 'natBitAnd';
    case 'bit_or':
      return 'natBitOr';
    case 'bit_xor':
      return 'natBitXor';
    case 'shl':
      return 'natShl';
    case 'shr':
      return 'natShr';
    case 'pow':
      return 'natPow';
    case 'geom':
      return 'natGeom';
  }
}

function goNatUnFn(op: NatUnOp): string {
  switch (op) {
    case 'double':
      return 'natDouble';
    case 'tri':
      return 'natTri';
    case 'sum_sq':
      return 'natSumSq';
    case 'tetra':
      return 'natTetra';
    case 'prefix_xor':
      return 'natPrefixXor';
    case 'popcount':
      return 'natPopcount';
    case 'ctz_z0':
      return 'natCtzZ0';
    case 'ctz_z64':
      return 'natCtzZ64';
    case 'bit_len':
      return 'natBitLen';
    case 'log2':
      return 'natLog2';
  }
}

function goU32OpFn(op: U32Op): string {
  switch (op) {
    case 'add':
      return 'u32Add';
    case 'sub':
      return 'u32Sub';
    case 'mul':
      return 'u32Mul';
    case 'div':
      return 'u32Div';
    case 'mod':
      return 'u32Mod';
    case 'bit_and':
      return 'u32BitAnd';
    case 'bit_or':
      return 'u32BitOr';
    case 'bit_xor':
      return 'u32BitXor';
    case 'min':
      return 'u32Min';
    case 'max':
      return 'u32Max';
    case 'inc':
      return 'u32Inc';
    case 'not':
      return 'u32Not';
    case 'shl1':
      return 'u32Shl1';
    case 'shr1':
      return 'u32Shr1';
    case 'shl':
      return 'u32Shl';
    case 'shr':
      return 'u32Shr';
    case 'to_nat':
      return 'u32ToNat';
    case 'from_nat':
      return 'u32FromNat';
    case 'popcount':
      return 'u32Popcount';
    case 'ctz':
      return 'u32Ctz';
    case 'log2':
      return 'u32Log2';
  }
}

type GoInlineRules = {
  readonly conds: ReadonlyMap<string, CondInlineRule>;
  readonly tagPreds: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>;
};

let activeGoRules: GoInlineRules = {
  conds: new Map(),
  tagPreds: new Map(),
  nullaryEqs: new Map(),
};

function goExpr(e: Expr): string {
  switch (e.k) {
    case 'var':
      return e.n;
    case 'nat':
      return `uint64(${e.v})`;
    case 'u32':
      return `uint32(${e.v >>> 0})`;
    case 'bool':
      return String(e.v);
    case 'natbin':
      return `${goNatBinFn(e.op)}(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'natun':
      return `${goNatUnFn(e.op)}(${goExpr(e.a)})`;
    case 'u32bin':
      return `${goU32OpFn(e.op)}(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'u32un':
      return `${goU32OpFn(e.op)}(${goExpr(e.a)})`;
    case 'u32shift':
      return `${goU32OpFn(e.op)}(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'u32tonat':
      return `${goU32OpFn(e.op)}(${goExpr(e.a)})`;
    case 'u32fromnat':
      return `u32FromNat(${goExpr(e.a)})`;
    case 'booltonat':
      return `(func() uint64 { if ${goExpr(e.a)} { return 1 }; return 0 }())`;
    case 'cmp':
      return `(${goExpr(e.a)} ${e.op} ${goExpr(e.b)})`;
    case 'nil':
      return `(*List[${goTy(e.el)}])(nil)`;
    case 'cons':
      return `&List[${goTy(e.el)}]{${goExpr(e.h)}, ${goExpr(e.t)}}`;
    case 'append':
      return `listAppend(${goExpr(e.a)}, ${goExpr(e.b)})`;
    case 'ctor':
      return `${goCtorName(e.ty, e.ctor)}{${e.args.map(goExpr).join(', ')}}`;
    case 'call': {
      const eqRule = activeGoRules.nullaryEqs.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhs = e.args[eqRule.lhsIdx];
        const rhs = e.args[eqRule.rhsIdx];
        if (lhs !== undefined && rhs !== undefined) {
          const op = eqRule.invert ? '!=' : '==';
          return `(${goExpr(lhs)} ${op} ${goExpr(rhs)})`;
        }
      }
      const tpRule = activeGoRules.tagPreds.get(e.f);
      if (tpRule !== undefined && tpRule.isNullaryAdt && e.args.length === 1 && e.args[0] !== undefined) {
        const op = tpRule.invert ? '!=' : '==';
        return `(${goExpr(e.args[0])} ${op} ${goCtorName(tpRule.adt, tpRule.targetCtor)}{})`;
      }
      const exp = expandCondInlineCall(e, activeGoRules.conds);
      if (exp !== null) {
        const cCode = goExpr(exp.cond);
        if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
          if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
          if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
        }
        if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
          return `(${cCode} && ${goExpr(exp.trueExpr)})`;
        }
        if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
          return `(${cCode} || ${goExpr(exp.falseExpr)})`;
        }
      }
      return `${goName('Fn', e.f)}(${e.args.map(goExpr).join(', ')})`;
    }
  }
}

// Only live pattern variables are legal Go locals. IR binders are already unique within a function.
function goReads(s: Stmt, used: Set<string>): void {
  const walk = (e: Expr): void => {
    if (e.k === 'var') used.add(e.n);
    else for (const child of children(e)) walk(child);
  };
  switch (s.k) {
    case 'ret':
      walk(s.e);
      break;
    case 'unreachable':
      break;
    case 'let':
      walk(s.e);
      goReads(s.body, used);
      break;
    case 'match':
      used.add(s.scrut);
      for (const a of s.arms) goReads(a.body, used);
      if (s.dflt !== null) goReads(s.dflt, used);
  }
}

function goStmt(s: Stmt, used: ReadonlySet<string>, ind: string, tco: TcoCtx | null): string {
  switch (s.k) {
    case 'ret':
      if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
        const lhsParts: string[] = [];
        const rhsParts: string[] = [];
        s.e.args.forEach((a, i) => {
          const p = tco.params[i];
          if (p === undefined) {
            refuse('tail call arity');
            return;
          }
          if (a.k === 'var' && a.n === p.name) return;
          lhsParts.push(p.name);
          rhsParts.push(goExpr(a));
        });
        const assignLine = lhsParts.length > 0 ? `${ind}${lhsParts.join(', ')} = ${rhsParts.join(', ')}\n` : '';
        return `${assignLine}${ind}continue tail\n`;
      }
      return `${ind}return ${goExpr(s.e)}\n`;
    case 'unreachable':
      return `${ind}panic("unreachable Bend pattern")\n`;
    case 'let': {
      if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
        const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
        const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
        const armReadsTarget = (st: Stmt): boolean => {
          const tmp = new Set<string>();
          goReads(st, tmp);
          return tmp.has(s.n);
        };
        if (tArm !== null && fArm !== null && !armReadsTarget(tArm) && !armReadsTarget(fArm)) {
          let cond = goExpr(s.e);
          if (cond.startsWith('(') && cond.endsWith(')')) {
            let depth = 0;
            let wrapsAll = true;
            for (let ci = 0; ci < cond.length; ci++) {
              const ch = cond[ci];
              if (ch === '(') depth++;
              else if (ch === ')') depth--;
              if (depth === 0 && ci < cond.length - 1) {
                wrapsAll = false;
                break;
              }
            }
            if (wrapsAll) cond = cond.slice(1, -1);
          }
          return `${ind}if ${cond} {\n${goStmt(tArm, used, `${ind}\t`, tco)}${ind}} else {\n${goStmt(fArm, used, `${ind}\t`, tco)}${ind}}\n`;
        }
      }
      return `${ind}${s.n} := ${goExpr(s.e)}\n${goStmt(s.body, used, ind, tco)}`;
    }
    case 'match': {
      if (s.ty.k === 'u32') return refuse('Go target does not support pattern matching directly on U32');
      const x = s.scrut;
      const bindVariant = s.arms.some((a) => a.binds.some((b) => used.has(b.n)));
      const on =
        s.ty.k === 'nat'
          ? `${x} == 0`
          : s.ty.k === 'list'
            ? `${x} == nil`
            : s.ty.k === 'bool'
              ? x
              : `${bindVariant ? 'variant := ' : ''}${x}.(type)`;
      let out = `${ind}switch ${on} {\n`;
      const goCollapse = s.ty.k === 'adt' ? analyzeAdtMatchCollapse(s, adtCtors(s.ty)) : null;
      const explicitSet = goCollapse !== null ? new Set(goCollapse.explicitCtors.map((c) => c.name)) : null;
      for (const a of s.arms) {
        if (explicitSet !== null && !explicitSet.has(a.ctor)) continue;
        const pattern = s.ty.k === 'adt' ? goCtorName(s.ty, a.ctor) : String(['Zero', 'True', 'Nil'].includes(a.ctor));
        out += `${ind}case ${pattern}:\n`;
        a.binds.forEach((b, i) => {
          if (!used.has(b.n)) return;
          const field =
            s.ty.k === 'nat' ? `${x} - 1` : s.ty.k === 'list' ? `${x}.${i === 0 ? 'Head' : 'Tail'}` : `variant.F${i}`;
          out += `${ind}\t${b.n} := ${field}\n`;
        });
        out += goStmt(a.body, used, `${ind}\t`, tco);
      }
      const goDflt = goCollapse !== null ? goCollapse.majorityStmt : (s.dflt ?? { k: 'unreachable' });
      return `${out}${ind}default:\n${goStmt(goDflt, used, `${ind}\t`, tco)}${ind}}\n`;
    }
  }
}

function goNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>): string {
  let out = `func natAdd(a, b uint64) uint64 {
  if a >= 1 << 48 || b >= (1 << 48) - a { panic("Nat past 2^48") }
  return a + b
}
`;
  if (ops.has('double')) out += 'func natDouble(a uint64) uint64 { return natAdd(a, a) }\n';
  if (ops.has('tri'))
    out +=
      'func natTri(a uint64) uint64 { if a <= 1 { return 0 }; if (a & 1) == 0 { return natMul(a>>1, a-1) }; return natMul(a, (a-1)>>1) }\n';
  if (ops.has('sum_sq'))
    out +=
      'func natSumSq(a uint64) uint64 { if a <= 1 { return 0 }; if a > 94519 { panic("Nat past 2^48") }; var p uint64; if (a & 1) == 0 { p = (a >> 1) * (a - 1) } else { p = a * ((a - 1) >> 1) }; q := (a << 1) - 1; if p%3 == 0 { return (p / 3) * q }; return p * (q / 3) }\n';
  if (ops.has('tetra'))
    out +=
      'func natTetra(a uint64) uint64 { if a <= 1 { return 0 }; if a > 119086 { panic("Nat past 2^48") }; var p uint64; if (a & 1) == 0 { p = (a >> 1) * (a - 1) } else { p = a * ((a - 1) >> 1) }; q := a + 1; if p%3 == 0 { return (p / 3) * q }; return p * (q / 3) }\n';
  if (ops.has('prefix_xor'))
    out +=
      'func natPrefixXor(a uint64) uint64 { switch a & 3 { case 0: return 0; case 1: return a - 1; case 2: return 1; default: return a } }\n';
  if (ops.has('sub')) out += 'func natSub(a, b uint64) uint64 { if a > b { return a - b }; return 0 }\n';
  if (ops.has('mul') || ops.has('tri') || ops.has('pow') || ops.has('geom'))
    out +=
      'func natMul(a, b uint64) uint64 { if a >= (1<<48) || b >= (1<<48) || (a != 0 && b > ((1<<48)-1)/a) { panic("Nat past 2^48") }; return a * b }\n';
  if (ops.has('div')) out += 'func natDiv(a, b uint64) uint64 { if b == 0 { return 0 }; return a / b }\n';
  if (ops.has('mod')) out += 'func natMod(a, b uint64) uint64 { if b == 0 { return a }; return a % b }\n';
  if (ops.has('min')) out += 'func natMin(a, b uint64) uint64 { if a < b { return a }; return b }\n';
  if (ops.has('max')) out += 'func natMax(a, b uint64) uint64 { if a < b { return b }; return a }\n';
  if (ops.has('bit_and')) out += 'func natBitAnd(a, b uint64) uint64 { return a & b }\n';
  if (ops.has('bit_or')) out += 'func natBitOr(a, b uint64) uint64 { return a | b }\n';
  if (ops.has('bit_xor')) out += 'func natBitXor(a, b uint64) uint64 { return a ^ b }\n';
  if (ops.has('shl'))
    out +=
      'func natShl(a, b uint64) uint64 { if a == 0 { return 0 }; if b >= 48 { panic("Nat past 2^48") }; r := a << b; if r >= (1<<48) || (r>>b) != a { panic("Nat past 2^48") }; return r }\n';
  if (ops.has('shr')) out += 'func natShr(a, b uint64) uint64 { if b >= 48 { return 0 }; return a >> b }\n';
  if (ops.has('pow'))
    out +=
      'func natPow(a, b uint64) uint64 { if b == 0 || a == 1 { return 1 }; if a == 0 { return 0 }; if b > 47 { panic("Nat past 2^48") }; res := uint64(1); base := a; exp := b; for { if (exp & 1) != 0 { res = natMul(res, base) }; exp >>= 1; if exp == 0 { return res }; base = natMul(base, base) } }\n';
  if (ops.has('geom'))
    out +=
      'func natGeom(a, b uint64) uint64 { if b == 0 { return 0 }; if a == 0 { return 1 }; if a == 1 { return b }; if b > 48 { panic("Nat past 2^48") }; if a == 2 { return (uint64(1) << b) - 1 }; s := uint64(1); for i := uint64(1); i < b; i++ { s = natAdd(natMul(s, a), 1) }; return s }\n';
  if (ops.has('popcount')) out += 'func natPopcount(a uint64) uint64 { return uint64(bits.OnesCount64(a)) }\n';
  if (ops.has('ctz_z0'))
    out += 'func natCtzZ0(a uint64) uint64 { if a == 0 { return 0 }; return uint64(bits.TrailingZeros64(a)) }\n';
  if (ops.has('ctz_z64'))
    out += 'func natCtzZ64(a uint64) uint64 { if a == 0 { return 64 }; return uint64(bits.TrailingZeros64(a)) }\n';
  if (ops.has('bit_len')) out += 'func natBitLen(a uint64) uint64 { return uint64(bits.Len64(a)) }\n';
  if (ops.has('log2'))
    out += 'func natLog2(a uint64) uint64 { if a == 0 { return 0 }; return uint64(bits.Len64(a) - 1) }\n';
  return out;
}

function goU32Helpers(ops: ReadonlySet<U32Op>): string {
  let out = '';
  if (ops.has('add')) out += 'func u32Add(a, b uint32) uint32 { return a + b }\n';
  if (ops.has('sub')) out += 'func u32Sub(a, b uint32) uint32 { return a - b }\n';
  if (ops.has('mul')) out += 'func u32Mul(a, b uint32) uint32 { return a * b }\n';
  if (ops.has('div')) out += 'func u32Div(a, b uint32) uint32 { if b == 0 { return 0 }; return a / b }\n';
  if (ops.has('mod')) out += 'func u32Mod(a, b uint32) uint32 { if b == 0 { return a }; return a % b }\n';
  if (ops.has('bit_and')) out += 'func u32BitAnd(a, b uint32) uint32 { return a & b }\n';
  if (ops.has('bit_or')) out += 'func u32BitOr(a, b uint32) uint32 { return a | b }\n';
  if (ops.has('bit_xor')) out += 'func u32BitXor(a, b uint32) uint32 { return a ^ b }\n';
  if (ops.has('min')) out += 'func u32Min(a, b uint32) uint32 { if a < b { return a }; return b }\n';
  if (ops.has('max')) out += 'func u32Max(a, b uint32) uint32 { if a < b { return b }; return a }\n';
  if (ops.has('inc')) out += 'func u32Inc(a uint32) uint32 { return a + 1 }\n';
  if (ops.has('not')) out += 'func u32Not(a uint32) uint32 { return ^a }\n';
  if (ops.has('shl1')) out += 'func u32Shl1(a uint32) uint32 { return a << 1 }\n';
  if (ops.has('shr1')) out += 'func u32Shr1(a uint32) uint32 { return a >> 1 }\n';
  if (ops.has('shl')) out += 'func u32Shl(a uint32, n uint64) uint32 { if n >= 32 { return 0 }; return a << n }\n';
  if (ops.has('shr')) out += 'func u32Shr(a uint32, n uint64) uint32 { if n >= 32 { return 0 }; return a >> n }\n';
  if (ops.has('to_nat')) out += 'func u32ToNat(a uint32) uint64 { return uint64(a) }\n';
  if (ops.has('from_nat')) out += 'func u32FromNat(n uint64) uint32 { return uint32(n) }\n';
  if (ops.has('popcount')) out += 'func u32Popcount(a uint32) uint64 { return uint64(bits.OnesCount32(a)) }\n';
  if (ops.has('ctz')) out += 'func u32Ctz(a uint32) uint64 { return uint64(bits.TrailingZeros32(a)) }\n';
  if (ops.has('log2'))
    out += 'func u32Log2(a uint32) uint64 { if a == 0 { return 0 }; return uint64(31 - bits.LeadingZeros32(a)) }\n';
  return out;
}

function goData(p: Program): string {
  let out = `type List[T any] struct { Head T; Tail *List[T] }

func listAppend[T any](a, b *List[T]) *List[T] {
  var head *List[T]
  end := &head
  for ; a != nil; a = a.Tail { *end = &List[T]{Head: a.Head}; end = &(*end).Tail }
  *end = b
  return head
}

${goNatHelpers(p.natOps)}${goU32Helpers(p.u32Ops)}`;
  for (const adt of p.adts) {
    const an = tyName(adt);
    const marker = goName('is', an);
    out += `\ntype ${goName('Type', an)} interface { ${marker}() }\n`;
    for (const c of adtCtors(adt)) {
      const name = goCtorName(adt, c.name);
      out += `type ${name} struct { ${c.fields.map((f, i) => `F${i} ${goTy(f.ty)}`).join('; ')} }\nfunc (${name}) ${marker}() {}\n`;
    }
  }
  for (const f of p.fns) {
    const used = new Set<string>();
    goReads(f.body, used);
    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `\tvar ${f.additiveAcc.name} ${goTy(f.additiveAcc.ty)} = ${f.additiveAcc.ty.k === 'u32' ? (f.additiveAcc.init ?? 0) >>> 0 : (f.additiveAcc.init ?? 0)}\n`
          : '';
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      out += `\nfunc ${goName('Fn', f.name)}(${f.params.map((x) => `${x.name} ${goTy(x.ty)}`).join(', ')}) ${goTy(f.ret)} {\n${accDecl}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco)}\t}\n}\n`;
    } else {
      out += `\nfunc ${goName('Fn', f.name)}(${f.params.map((x) => `${x.name} ${goTy(x.ty)}`).join(', ')}) ${goTy(f.ret)} {\n${goStmt(f.body, used, '\t', null)}}\n`;
    }
  }
  return out;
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

function goLaw(p: Program, law: Law, index: number, includeDefinedness: boolean): string {
  const params = law.params.map((x) => `${x.name} ${goTy(x.ty)}`);
  const args = law.params.map((x) => x.name);
  const name = goName('Law', law.name);
  let out = `\nfunc ${name}(${params.join(', ')}) (bool, string) {\n`;
  for (const h of law.hyps) {
    const atom = h.ty.k === 'nat' || h.ty.k === 'u32' || h.ty.k === 'bool';
    const a = goExpr(h.a);
    const b = goExpr(h.b);
    out += `  if ${atom ? a : goShow(h.ty, a)} != ${atom ? b : goShow(h.ty, b)} { return true, "vacuous" }\n`;
  }
  const atom = law.ty.k === 'nat' || law.ty.k === 'u32' || law.ty.k === 'bool';
  if (atom) out += `  a := ${goExpr(law.a)}\n  return a == ${goExpr(law.b)}, ${goShow(law.ty, 'a')}\n}\n`;
  else out += `  lhs := ${goShow(law.ty, goExpr(law.a))}\n  return lhs == ${goShow(law.ty, goExpr(law.b))}, lhs\n}\n`;
  const visit = ['kind string', 'index int', 'ok bool', 'lhs string', ...params].join(', ');
  out += `\nfunc ${goName('Drive', law.name)}(visit func(${visit})) {\n`;
  out += `  run := func(${['kind string', 'index int', ...params].join(', ')}) {\n    ok, lhs := ${name}(${args.join(', ')})\n    visit(${['kind', 'index', 'ok', 'lhs', ...args].join(', ')})\n  }\n`;
  (p.cases.get(law.name) ?? []).forEach((row, i) => {
    out += `  run(${['"law"', i, ...row.map((v) => goExpr(valExpr(v)))].join(', ')})\n`;
  });
  if (args.length > 0) out += `  r := rng(${seedOf(index)})\n`;
  const draws = law.params.map((x) => `${goHelper('gen', x.ty)}(&r, ${p.propLen})`);
  out += `  for i := 0; i < ${p.props}; i++ { run(${['"prop"', 'i', ...draws].join(', ')}) }\n}\n`;
  if (includeDefinedness) {
    const ignored = law.params.map((x) => `_ ${goTy(x.ty)}`);
    out += `\nfunc ${goName('Check', `${law.name}_definedness`)}() LawStats {\n  var s LawStats\n  ${goName('Drive', law.name)}(func(${['_ string', '_ int', 'ok bool', 'lhs string', ...ignored].join(', ')}) {\n    s.Total++\n    if !ok { s.Failed++; s.Tested++ } else if lhs == "vacuous" { s.Vacuous++ } else { s.Tested++ }\n  })\n  return s\n}\n`;
  }
  return out;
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
  activeGoRules = { conds, tagPreds, nullaryEqs };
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
  p.laws.forEach((l, i) => {
    out += goLaw(p, l, i, module !== null);
  });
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

// ---- package entry ------------------------------------------------------------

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
