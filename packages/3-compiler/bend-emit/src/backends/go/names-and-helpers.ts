// Go identifier mangling, type mapping, and runtime scalar helper emission.
import type { AdtTagPredRule, CondInlineRule, NullaryAdtEqRule } from '../../phases/interproc-superopt.js';
import { type AdtTy, type NatBinOp, type NatUnOp, type Ty, tyName, type U32Op } from '../../phases/ir.js';

export interface GoInlineRules {
  readonly conds: ReadonlyMap<string, CondInlineRule>;
  readonly tagPreds: ReadonlyMap<string, AdtTagPredRule>;
  readonly nullaryEqs: ReadonlyMap<string, NullaryAdtEqRule>;
}

export function goName(role: string, name: string): string {
  return /^[A-Za-z0-9_]+$/.test(name)
    ? `${role}_${name}`
    : `${role}Q_${name.replace(/[^a-zA-Z0-9]/gu, (c) => `_${c.codePointAt(0)?.toString(16)}_`)}`;
}

export function goCtorName(t: AdtTy, ctorName: string): string {
  return t.args.length === 0 ? goName('Ctor', ctorName) : goName('Ctor', `${tyName(t)}_${ctorName}`);
}

export function goTy(t: Ty): string {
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

export function goHelper(op: string, t: Ty): string {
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

export function goNatBinFn(op: NatBinOp): string {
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

export function goNatUnFn(op: NatUnOp): string {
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

export function goU32OpFn(op: U32Op): string {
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

export function goNatHelpers(ops: ReadonlySet<NatBinOp | NatUnOp>): string {
  let out = `func boolToNat(b bool) uint64 { if b { return 1 }; return 0 }
func natAdd(a, b uint64) uint64 {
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

export function goU32Helpers(ops: ReadonlySet<U32Op>): string {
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
