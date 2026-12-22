// Reference IR evaluator and Bend2 Base.Nat / Base.U32 intrinsic equivalence verifier.
import * as Bend from '../../../vendor/bend2/bend.js';
import {
  type Arm,
  compilerState,
  type Expr,
  type Fn,
  type H,
  type NatBinOp,
  type NatUnOp,
  pairs,
  refuse,
  type Rel,
  type Stmt,
  type U32BinOp,
  type U32ShiftOp,
  type U32ToNatOp,
  type U32UnOp,
} from '../ir.js';
import {
  BASE_NAT_BIN,
  BASE_NAT_CMP,
  BASE_NAT_UN,
  BASE_U32_BIN,
  BASE_U32_CMP,
  BASE_U32_SHIFT,
  BASE_U32_TO_NAT,
  BASE_U32_UN,
} from './compile.js';

// ---- lowering: the model's meaning at the target's cost ------------------------

// A Nat or Bool value of the IR's evaluator.
export type V = number | boolean;

export function evalNatBin(op: NatBinOp, a: number, b: number): number {
  switch (op) {
    case 'add':
      return a + b;
    case 'sub':
      return a > b ? a - b : 0;
    case 'mul':
      return a * b;
    case 'div':
      return b === 0 ? 0 : Math.floor(a / b);
    case 'mod':
      return b === 0 ? a : a % b;
    case 'min':
      return a < b ? a : b;
    case 'max':
      return a < b ? b : a;
    case 'bit_and':
      return Number(BigInt(a) & BigInt(b));
    case 'bit_or':
      return Number(BigInt(a) | BigInt(b));
    case 'bit_xor':
      return Number(BigInt(a) ^ BigInt(b));
    case 'shl':
      return a === 0 ? 0 : Number(BigInt(a) << BigInt(b));
    case 'shr':
      return b >= 48 ? 0 : Number(BigInt(a) >> BigInt(b));
    case 'pow': {
      if (b === 0 || a === 1) return 1;
      if (a === 0) return 0;
      if (b > 47) throw new Error('Nat past 2^48');
      const r = BigInt(a) ** BigInt(b);
      if (r >= 1n << 48n) throw new Error('Nat past 2^48');
      return Number(r);
    }
    case 'geom': {
      if (b === 0) return 0;
      if (a === 0) return 1;
      if (a === 1) return b;
      if (b > 48) throw new Error('Nat past 2^48');
      let acc = 1n;
      const base = BigInt(a);
      for (let i = 1; i < b; i++) {
        acc = acc * base + 1n;
        if (acc >= 1n << 48n) throw new Error('Nat past 2^48');
      }
      return Number(acc);
    }
  }
}

export function evalNatUn(op: NatUnOp, a: number): number {
  if (op === 'double') return a + a;
  if (op === 'tri') return a <= 1 ? 0 : Number((BigInt(a) * BigInt(a - 1)) / 2n);
  if (op === 'sum_sq') {
    if (a <= 1) return 0;
    if (a > 94519) throw new Error('Nat past 2^48');
    return Number((BigInt(a - 1) * BigInt(a) * BigInt(2 * a - 1)) / 6n);
  }
  if (op === 'tetra') {
    if (a <= 1) return 0;
    if (a > 119086) throw new Error('Nat past 2^48');
    return Number((BigInt(a - 1) * BigInt(a) * BigInt(a + 1)) / 6n);
  }
  if (op === 'prefix_xor') {
    if (a <= 0) return 0;
    const r = a % 4;
    return r === 0 ? 0 : r === 1 ? a - 1 : r === 2 ? 1 : a;
  }
  if (op === 'bit_len') {
    if (a === 0) return 0;
    let x = BigInt(a);
    let c = 0;
    while (x > 0n) {
      x >>= 1n;
      c += 1;
    }
    return c;
  }
  if (op === 'log2') {
    if (a <= 1) return 0;
    let x = BigInt(a);
    let c = 0;
    while (x > 1n) {
      x >>= 1n;
      c += 1;
    }
    return c;
  }
  if (op === 'popcount') {
    let x = BigInt(a);
    let c = 0;
    while (x !== 0n) {
      x &= x - 1n;
      c += 1;
    }
    return c;
  }
  if (a === 0) return op === 'ctz_z0' ? 0 : 64;
  let x = BigInt(a);
  let c = 0;
  while ((x & 1n) === 0n) {
    x >>= 1n;
    c += 1;
  }
  return c;
}

export function evalU32Bin(op: U32BinOp, a0: number, b0: number): number {
  const a = a0 >>> 0;
  const b = b0 >>> 0;
  switch (op) {
    case 'add':
      return (a + b) >>> 0;
    case 'sub':
      return (a - b) >>> 0;
    case 'mul':
      return Math.imul(a, b) >>> 0;
    case 'div':
      return b === 0 ? 0 : Math.floor(a / b) >>> 0;
    case 'mod':
      return b === 0 ? a : (a % b) >>> 0;
    case 'bit_and':
      return (a & b) >>> 0;
    case 'bit_or':
      return (a | b) >>> 0;
    case 'bit_xor':
      return (a ^ b) >>> 0;
    case 'min':
      return a < b ? a : b;
    case 'max':
      return a < b ? b : a;
  }
}

export function evalU32Un(op: U32UnOp, a0: number): number {
  const a = a0 >>> 0;
  switch (op) {
    case 'inc':
      return (a + 1) >>> 0;
    case 'not':
      return ~a >>> 0;
    case 'shl1':
      return (a << 1) >>> 0;
    case 'shr1':
      return a >>> 1;
  }
}

export function evalU32Shift(op: U32ShiftOp, a0: number, n: number): number {
  const a = a0 >>> 0;
  if (n >= 32) return 0;
  return op === 'shl' ? (a << n) >>> 0 : a >>> n;
}

export function evalU32ToNat(op: U32ToNatOp, a0: number): number {
  const a = a0 >>> 0;
  if (op === 'to_nat') return a;
  if (op === 'log2') return a === 0 ? 0 : 31 - Math.clz32(a);
  if (op === 'popcount') {
    let x = a;
    x = (x - ((x >>> 1) & 0x55555555)) >>> 0;
    x = ((x & 0x33333333) + ((x >>> 2) & 0x33333333)) >>> 0;
    return Math.imul(((x + (x >>> 4)) & 0x0f0f0f0f) >>> 0, 0x01010101) >>> 24;
  }
  return a === 0 ? 32 : 31 - Math.clz32((a & (-a | 0)) >>> 0);
}

export function evalU32FromNat(n: number): number {
  return n >>> 0;
}

export function holds(op: Rel, a: number, b: number): boolean {
  switch (op) {
    case '==':
      return a === b;
    case '!=':
      return a !== b;
    case '<=':
      return a <= b;
    case '<':
      return a < b;
    case '>=':
      return a >= b;
    case '>':
      return a > b;
  }
}

// Evaluates a def over Nat and Bool, the reference a lowering is checked against.
export function evalFn(fns: ReadonlyMap<string, Fn>, f: Fn, args: readonly V[]): V {
  const env = new Map<string, V>();
  f.params.forEach((p, i) => {
    const a = args[i];
    if (a !== undefined) env.set(p.name, a);
  });
  return evalStmt(fns, f.body, env);
}

export function evalStmt(fns: ReadonlyMap<string, Fn>, s: Stmt, env: Map<string, V>): V {
  switch (s.k) {
    case 'ret':
      return evalExpr(fns, s.e, env);
    case 'let':
      return evalStmt(fns, s.body, new Map(env).set(s.n, evalExpr(fns, s.e, env)));
    case 'unreachable':
      throw new Error('evaluated an unreachable arm');
    case 'match': {
      const v = env.get(s.scrut);
      const arm = (c: string): Arm | undefined => s.arms.find((a) => a.ctor === c);
      const take = (a: Arm | undefined, bound: V[]): V => {
        if (a === undefined) {
          if (s.dflt === null) throw new Error(`no arm for ${s.scrut}`);
          return evalStmt(fns, s.dflt, env);
        }
        const env2 = new Map(env);
        a.binds.forEach((b, i) => {
          const x = bound[i];
          if (x !== undefined) env2.set(b.n, x);
        });
        return evalStmt(fns, a.body, env2);
      };
      if (typeof v === 'number') return v === 0 ? take(arm('Zero'), []) : take(arm('Succ'), [v - 1]);
      if (typeof v === 'boolean') return take(arm(v ? 'True' : 'False'), []);
      throw new Error(`unbound scrutinee ${s.scrut}`);
    }
  }
}

export function evalExpr(fns: ReadonlyMap<string, Fn>, e: Expr, env: Map<string, V>): V {
  const nat = (x: Expr): number => {
    const v = evalExpr(fns, x, env);
    if (typeof v !== 'number') throw new Error('a Bool where a Nat is expected');
    return v;
  };
  switch (e.k) {
    case 'var': {
      const v = env.get(e.n);
      if (v === undefined) throw new Error(`unbound ${e.n}`);
      return v;
    }
    case 'nat':
      return e.v;
    case 'u32':
      return e.v >>> 0;
    case 'bool':
      return e.v;
    case 'natbin':
      return evalNatBin(e.op, nat(e.a), nat(e.b));
    case 'natun':
      return evalNatUn(e.op, nat(e.a));
    case 'u32bin':
      return evalU32Bin(e.op, nat(e.a), nat(e.b));
    case 'u32un':
      return evalU32Un(e.op, nat(e.a));
    case 'u32shift':
      return evalU32Shift(e.op, nat(e.a), nat(e.b));
    case 'u32tonat':
      return evalU32ToNat(e.op, nat(e.a));
    case 'u32fromnat':
      return evalU32FromNat(nat(e.a));
    case 'booltonat': {
      const bv = evalExpr(fns, e.a, env);
      if (typeof bv !== 'boolean') throw new Error('a Nat where a Bool is expected');
      return bv ? 1 : 0;
    }
    case 'cmp':
      return e.ty === 'u32' ? holds(e.op, nat(e.a) >>> 0, nat(e.b) >>> 0) : holds(e.op, nat(e.a), nat(e.b));
    case 'call': {
      const f = fns.get(e.f);
      if (f === undefined) throw new Error(`no def ${e.f}`);
      return evalFn(
        fns,
        f,
        e.args.map((a) => evalExpr(fns, a, env)),
      );
    }
    case 'append':
    case 'nil':
    case 'cons':
    case 'ctor':
      throw new Error(`${e.k} is outside the Nat/Bool evaluator`);
  }
}

// Verify used Base Nat.* intrinsics directly against their Bend recursive definitions.
function bendToNat(t0: H, limit = 100000): number {
  let acc = 0;
  let cur = Bend.term_wnf(compilerState.book, t0);
  while (acc < limit) {
    if (cur.$ === 'Lit' && cur.k === 'Nat') return acc + cur.v;
    if (cur.$ === 'Ctr' && cur.k === 'Zero') return acc;
    if (cur.$ === 'Ctr' && cur.k === 'Succ' && cur.x[0] !== undefined) {
      acc += 1;
      cur = Bend.term_wnf(compilerState.book, cur.x[0]);
      continue;
    }
    throw new Error(`expected Nat value, got ${cur.$}`);
  }
  throw new Error('Nat evaluation limit exceeded');
}

function bendToBool(t0: H): boolean {
  const cur = Bend.term_wnf(compilerState.book, t0);
  if (cur.$ === 'Ctr' && cur.k === 'True') return true;
  if (cur.$ === 'Ctr' && cur.k === 'False') return false;
  throw new Error(`expected Bool value, got ${cur.$}`);
}

function bendToU32(t0: H): number {
  const cur = Bend.term_wnf(compilerState.book, t0);
  if (cur.$ === 'Lit' && cur.k === 'U32') return cur.v >>> 0;
  if (cur.$ !== 'Ctr' || cur.k !== 'U32' || cur.x[0] === undefined) {
    throw new Error(`expected U32 value, got ${cur.$}`);
  }
  let n = 0;
  let i = 0;
  let w = Bend.term_wnf(compilerState.book, cur.x[0]);
  while (w.$ === 'Ctr' && w.k === 'WCon' && w.x[0] !== undefined && w.x[1] !== undefined) {
    const b = Bend.term_wnf(compilerState.book, w.x[0]);
    if (b.$ !== 'Ctr' || (b.k !== 'True' && b.k !== 'False')) {
      throw new Error(`expected Bool bit in Word(32n), got ${b.$}`);
    }
    if (b.k === 'True') n += 2 ** i;
    i += 1;
    w = Bend.term_wnf(compilerState.book, w.x[1]);
  }
  if (i !== 32 || w.$ !== 'Ctr' || w.k !== 'WNil') {
    throw new Error(`expected 32-bit Word, got ${i} bits ending in ${w.$}`);
  }
  return n >>> 0;
}

export function verifyUsedBaseNatIntrinsics(): void {
  const boundary: readonly [number, number][] = [
    [0, 0],
    [0, 1],
    [1, 0],
    [1, 1],
    [0, 5],
    [5, 0],
    [7, 3],
    [6, 3],
    [3, 7],
    [12, 4],
    [13, 5],
  ];
  const sample: [number, number][] = [...boundary, ...pairs(202601n, 24, 14n)];
  const unSample = [0, 1, 2, 3, 5, 12, 13, 25];
  for (const k of compilerState.usedBaseNat) {
    if (compilerState.book.tlds[k] === undefined) continue;
    const binOp = BASE_NAT_BIN.get(k);
    if (binOp !== undefined) {
      for (const [u, v] of sample) {
        const got = bendToNat(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('Nat', u)), Bend.Lit('Nat', v)));
        const want = evalNatBin(binOp, u, v);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${v}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const unOp = BASE_NAT_UN.get(k);
    if (unOp !== undefined) {
      for (const u of unSample) {
        const got = bendToNat(Bend.App(Bend.Ref(k), Bend.Lit('Nat', u)));
        const want = evalNatUn(unOp, u);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const rel = BASE_NAT_CMP.get(k);
    if (rel !== undefined) {
      for (const [u, v] of sample) {
        const got = bendToBool(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('Nat', u)), Bend.Lit('Nat', v)));
        const want = holds(rel, u, v);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${v}) evaluated to ${got}, expected ${want}`);
      }
    }
  }
}

export function verifyUsedBaseU32Intrinsics(): void {
  if (compilerState.usedBaseU32.size === 0) return;
  const words = [0, 1, 31, 32, 33, 0x7fffffff, 0x80000000, 0xffffffff] as const;
  const binPairs: readonly [number, number][] = [
    [0, 0],
    [0, 1],
    [1, 0],
    [1, 1],
    [0, 0xffffffff],
    [0xffffffff, 0],
    [0xffffffff, 1],
    [0x7fffffff, 1],
    [0x7fffffff, 0x80000000],
    [0x80000000, 0x80000000],
    [0xffffffff, 0xffffffff],
    [33, 31],
    [31, 33],
    [0x80000000, 32],
  ];
  const shifts = [0, 1, 31, 32, 33] as const;
  const smallNats = [0, 1, 2, 7, 31, 32, 33, 255] as const;
  for (const k of compilerState.usedBaseU32) {
    if (compilerState.book.tlds[k] === undefined) continue;
    const binOp = BASE_U32_BIN.get(k);
    if (binOp !== undefined) {
      for (const [u, v] of binPairs) {
        const got = bendToU32(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)), Bend.Lit('U32', v)));
        const want = evalU32Bin(binOp, u, v);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${v}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const unOp = BASE_U32_UN.get(k);
    if (unOp !== undefined) {
      for (const u of words) {
        const got = bendToU32(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)));
        const want = evalU32Un(unOp, u);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const shiftOp = BASE_U32_SHIFT.get(k);
    if (shiftOp !== undefined) {
      for (const u of [0, 1, 0x7fffffff, 0x80000000, 0xffffffff]) {
        for (const n of shifts) {
          const got = bendToU32(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)), Bend.Lit('Nat', n)));
          const want = evalU32Shift(shiftOp, u, n);
          if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${n}) evaluated to ${got}, expected ${want}`);
        }
      }
      continue;
    }
    const rel = BASE_U32_CMP.get(k);
    if (rel !== undefined) {
      for (const [u, v] of binPairs) {
        const got = bendToBool(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)), Bend.Lit('U32', v)));
        const want = holds(rel, u >>> 0, v >>> 0);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}, ${v}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    const toNatOp = BASE_U32_TO_NAT.get(k);
    if (toNatOp !== undefined) {
      const sampleWords = toNatOp === 'to_nat' ? smallNats : words;
      for (const u of sampleWords) {
        const got = bendToNat(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)));
        const want = evalU32ToNat(toNatOp, u);
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    if (k === 'U32.from_nat') {
      for (const n of smallNats) {
        const got = bendToU32(Bend.App(Bend.Ref(k), Bend.Lit('Nat', n)));
        const want = evalU32FromNat(n);
        if (got !== want) refuse(`Base intrinsic ${k}(${n}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    if (k === 'U32.is_zero') {
      for (const u of words) {
        const got = bendToBool(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)));
        const want = u >>> 0 === 0;
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    if (k === 'U32.is_even') {
      for (const u of words) {
        const got = bendToBool(Bend.App(Bend.Ref(k), Bend.Lit('U32', u)));
        const want = ((u >>> 0) & 1) === 0;
        if (got !== want) refuse(`Base intrinsic ${k}(${u}) evaluated to ${got}, expected ${want}`);
      }
      continue;
    }
    if (k === 'U32.clamp') {
      const triples: readonly [number, number, number][] = [
        [0, 5, 10],
        [7, 5, 10],
        [15, 5, 10],
        [0xffffffff, 0, 0x80000000],
      ];
      for (const [x, lo, hi] of triples) {
        const got = bendToU32(
          Bend.App(Bend.App(Bend.App(Bend.Ref(k), Bend.Lit('U32', x)), Bend.Lit('U32', lo)), Bend.Lit('U32', hi)),
        );
        const want = evalU32Bin('min', evalU32Bin('max', x, lo), hi);
        if (got !== want) refuse(`Base intrinsic ${k}(${x}, ${lo}, ${hi}) evaluated to ${got}, expected ${want}`);
      }
    }
  }
}
