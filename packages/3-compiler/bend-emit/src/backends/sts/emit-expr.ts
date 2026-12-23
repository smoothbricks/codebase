// Expression code generator for Scoped TypeScript (--sts-module) and Production TypeScript (--ts-module).
import { ctorInfoFor } from '../../phases/frontend.js';
import { type Expr, id, MAX_SAFE_NAT, powerOfTwoShiftU32, refuse, rtId, tsRel, tyName } from '../../phases/ir.js';
import {
  canEvalModU32,
  expandStsInlineCall,
  isStsCheapAtom,
  refineStsBoundsForCond,
  type StsEmitCtx,
  stsNatMaxBound,
  stsNatSubtreeMayOverflow,
  stsTy,
  u32ModMaskExpr,
} from '../../phases/sts-analysis.js';
import { stsModU32Expr, stsU32MulCode, stsU32Operand, tryCollapseStsContiguousEqChain } from './u32-expr.js';

export function stsU32OperandWith(e: Expr, ctx: StsEmitCtx): string {
  return stsU32Operand(e, ctx, stsExpr);
}

function closedConstAtomTag(e: Expr): string | null {
  if (e.k === 'nat' || e.k === 'u32' || e.k === 'bool' || e.k === 'nil') return e.k;
  if (e.k === 'ctor') return e.args.length === 0 ? e.ctor : null;
  return closedConstListTail(e);
}

function closedConstListTail(e: Expr): string | null {
  let cur: Expr = e;
  while (cur.k === 'cons') {
    if (closedConstAtomTag(cur.h) === null) return null;
    cur = cur.t;
  }
  return cur.k === 'nil' ? 'nil' : null;
}

export function stsExpr(e: Expr, ctx: StsEmitCtx): string {
  switch (e.k) {
    case 'var':
      return ctx.u32VarMap.get(e.n) ?? e.n;
    case 'nat':
      return ctx.natRepr === 'u32' ? String(e.v >>> 0) : String(e.v);
    case 'u32':
      return String(e.v >>> 0);
    case 'bool':
      return String(e.v);
    case 'booltonat':
      return `(${stsExpr(e.a, ctx)} ? 1 : 0)`;
    case 'natbin': {
      if (ctx.natRepr === 'u32') {
        const aCode = e.a.k === 'booltonat' ? stsExpr(e.a, ctx) : stsU32OperandWith(e.a, ctx);
        const bCode = e.b.k === 'booltonat' ? stsExpr(e.b, ctx) : stsU32OperandWith(e.b, ctx);
        switch (e.op) {
          case 'add':
            return `((${aCode} + ${bCode}) >>> 0)`;
          case 'sub': {
            const ua = stsU32OperandWith(e.a, ctx);
            const ub = stsU32OperandWith(e.b, ctx);
            return `(${ua} > ${ub} ? ((${ua} - ${ub}) >>> 0) : 0)`;
          }
          case 'min': {
            const ua = stsU32OperandWith(e.a, ctx);
            const ub = stsU32OperandWith(e.b, ctx);
            return `(${ua} < ${ub} ? ${ua} : ${ub})`;
          }
          case 'max': {
            const ua = stsU32OperandWith(e.a, ctx);
            const ub = stsU32OperandWith(e.b, ctx);
            return `(${ua} > ${ub} ? ${ua} : ${ub})`;
          }
          case 'mul':
            return stsU32MulCode(stsU32OperandWith(e.a, ctx), e.a, stsU32OperandWith(e.b, ctx), e.b);
          case 'bit_and':
            return `((${stsU32OperandWith(e.a, ctx)} & ${stsU32OperandWith(e.b, ctx)}) >>> 0)`;
          case 'bit_or':
            return `((${stsU32OperandWith(e.a, ctx)} | ${stsU32OperandWith(e.b, ctx)}) >>> 0)`;
          case 'bit_xor':
            return `((${stsU32OperandWith(e.a, ctx)} ^ ${stsU32OperandWith(e.b, ctx)}) >>> 0)`;
          case 'shl':
            if (e.b.k === 'nat') {
              const sh = e.b.v >>> 0;
              if (sh >= 32) return '0';
              const ua = stsU32OperandWith(e.a, ctx);
              return sh === 0 ? ua : `((${ua} << ${sh}) >>> 0)`;
            }
            if (isStsCheapAtom(e.a) && isStsCheapAtom(e.b)) {
              const ua = stsU32OperandWith(e.a, ctx);
              const ub = stsU32OperandWith(e.b, ctx);
              return `(${ub} >= 32 ? 0 : ((${ua} << ${ub}) >>> 0))`;
            }
            ctx.used.natOps.add('shl');
            return `${rtId('nat_shl')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'shr':
            if (e.b.k === 'nat') {
              const sh = e.b.v >>> 0;
              if (sh >= 32) return '0';
              const ua = stsU32OperandWith(e.a, ctx);
              return sh === 0 ? ua : `(${ua} >>> ${sh})`;
            }
            if (isStsCheapAtom(e.a) && isStsCheapAtom(e.b)) {
              const ua = stsU32OperandWith(e.a, ctx);
              const ub = stsU32OperandWith(e.b, ctx);
              return `(${ub} >= 32 ? 0 : (${ua} >>> ${ub}))`;
            }
            ctx.used.natOps.add('shr');
            return `${rtId('nat_shr')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'div':
            if (e.b.k === 'nat' && e.b.v >>> 0 > 0) {
              const ua = stsU32OperandWith(e.a, ctx);
              const sh = powerOfTwoShiftU32(e.b.v);
              if (sh !== null) return sh === 0 ? ua : `(${ua} >>> ${sh})`;
              return `(Math.floor(${ua} / ${e.b.v >>> 0}) >>> 0)`;
            }
            ctx.used.natOps.add('div');
            return `${rtId('nat_div')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'mod':
            if (e.b.k === 'nat' && e.b.v >>> 0 > 0) {
              const ua = stsU32OperandWith(e.a, ctx);
              const sh = powerOfTwoShiftU32(e.b.v);
              if (sh !== null) return sh === 0 ? '0' : `((${ua} & ${((1 << sh) >>> 0) - 1}) >>> 0)`;
              return `((${ua} % ${e.b.v >>> 0}) >>> 0)`;
            }
            ctx.used.natOps.add('mod');
            return `${rtId('nat_mod')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'pow':
            ctx.used.natOps.add('pow');
            return `${rtId('nat_pow')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
          case 'geom':
            if (e.a.k === 'nat' && e.a.v >>> 0 === 2 && isStsCheapAtom(e.b)) {
              const ub = stsU32OperandWith(e.b, ctx);
              return `(${ub} === 0 ? 0 : (${ub} >= 32 ? 4294967295 : (((1 << ${ub}) - 1) >>> 0)))`;
            }
            ctx.used.natOps.add('geom');
            return `${rtId('nat_geom')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        }
      }
      const maxB = stsNatMaxBound(e, ctx.varMaxBounds, ctx.condRules);
      switch (e.op) {
        case 'add':
          if (maxB <= MAX_SAFE_NAT) return `(${stsExpr(e.a, ctx)} + ${stsExpr(e.b, ctx)})`;
          ctx.used.natOps.add('add');
          return `${rtId('nat_add')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'mul':
          if (e.a.k === 'nat' && e.a.v === 0 && !stsNatSubtreeMayOverflow(e.b, ctx.varMaxBounds, ctx.condRules))
            return '0';
          if (e.b.k === 'nat' && e.b.v === 0 && !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules))
            return '0';
          if (maxB <= MAX_SAFE_NAT) return `(${stsExpr(e.a, ctx)} * ${stsExpr(e.b, ctx)})`;
          ctx.used.natOps.add('mul');
          return `${rtId('nat_mul')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'sub': {
          const aCode = stsExpr(e.a, ctx);
          if (!ctx.isSts && !isStsCheapAtom(e.a)) {
            const bCode = e.b.k === 'nat' && e.b.v === 1 ? '1' : stsExpr(e.b, ctx);
            return `Math.max(0, ${aCode} - ${bCode})`;
          }
          if (e.b.k === 'nat' && e.b.v === 1) {
            return `(${aCode} > 0 ? (${aCode} - 1) : 0)`;
          }
          const bCode = stsExpr(e.b, ctx);
          if (!ctx.isSts && !isStsCheapAtom(e.b)) return `Math.max(0, ${aCode} - ${bCode})`;
          return `(${aCode} > ${bCode} ? (${aCode} - ${bCode}) : 0)`;
        }
        case 'min': {
          const aCode = stsExpr(e.a, ctx);
          const bCode = stsExpr(e.b, ctx);
          if (!ctx.isSts && (!isStsCheapAtom(e.a) || !isStsCheapAtom(e.b))) return `Math.min(${aCode}, ${bCode})`;
          return `(${aCode} < ${bCode} ? ${aCode} : ${bCode})`;
        }
        case 'max': {
          const aCode = stsExpr(e.a, ctx);
          const bCode = stsExpr(e.b, ctx);
          if (!ctx.isSts && (!isStsCheapAtom(e.a) || !isStsCheapAtom(e.b))) return `Math.max(${aCode}, ${bCode})`;
          return `(${aCode} > ${bCode} ? ${aCode} : ${bCode})`;
        }
        case 'shr':
          if (e.b.k === 'nat') {
            if (e.b.v >= 48) return '0';
            if (e.b.v === 0) return stsExpr(e.a, ctx);
            if (stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff && e.b.v < 32) {
              return `(${stsU32OperandWith(e.a, ctx)} >>> ${e.b.v})`;
            }
            return `Math.floor(${stsExpr(e.a, ctx)} / ${2 ** e.b.v})`;
          }
          ctx.used.natOps.add('shr');
          return `${rtId('nat_shr')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'div':
          if (e.b.k === 'nat' && e.b.v > 0) {
            if (e.b.v === 1) return stsExpr(e.a, ctx);
            if (stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff) {
              const sh = powerOfTwoShiftU32(e.b.v);
              if (sh !== null) return `(${stsU32OperandWith(e.a, ctx)} >>> ${sh})`;
            }
            return `Math.floor(${stsExpr(e.a, ctx)} / ${e.b.v})`;
          }
          ctx.used.natOps.add('div');
          return `${rtId('nat_div')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'mod':
          if (e.b.k === 'nat' && e.b.v > 0) {
            if (e.b.v === 1) return '0';
            if (stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff) {
              const sh = powerOfTwoShiftU32(e.b.v);
              if (sh !== null) return `((${stsU32OperandWith(e.a, ctx)} & ${((1 << sh) >>> 0) - 1}) >>> 0)`;
            }
            return `(${stsExpr(e.a, ctx)} % ${e.b.v})`;
          }
          ctx.used.natOps.add('mod');
          return `${rtId('nat_mod')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'shl':
          if (e.b.k === 'nat') {
            if (e.b.v === 0) return stsExpr(e.a, ctx);
            if (maxB <= 0xffffffff && e.b.v < 32) {
              return `((${stsU32OperandWith(e.a, ctx)} << ${e.b.v}) >>> 0)`;
            }
            if (maxB <= MAX_SAFE_NAT && e.b.v < 48) {
              return `(${stsExpr(e.a, ctx)} * ${2 ** e.b.v})`;
            }
          }
          ctx.used.natOps.add('shl');
          return `${rtId('nat_shl')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'bit_and':
          if (e.b.k === 'nat' && e.b.v === 0 && !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules))
            return '0';
          if (e.a.k === 'nat' && e.a.v === 0 && !stsNatSubtreeMayOverflow(e.b, ctx.varMaxBounds, ctx.condRules))
            return '0';
          if (
            stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff ||
            stsNatMaxBound(e.b, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff
          ) {
            return `((${stsU32OperandWith(e.a, ctx)} & ${stsU32OperandWith(e.b, ctx)}) >>> 0)`;
          }
          ctx.used.natOps.add('bit_and');
          return `${rtId('nat_bit_and')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'bit_or':
          if (
            stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff &&
            stsNatMaxBound(e.b, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff
          ) {
            return `((${stsU32OperandWith(e.a, ctx)} | ${stsU32OperandWith(e.b, ctx)}) >>> 0)`;
          }
          ctx.used.natOps.add('bit_or');
          return `${rtId('nat_bit_or')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        case 'bit_xor':
          if (
            stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff &&
            stsNatMaxBound(e.b, ctx.varMaxBounds, ctx.condRules) <= 0xffffffff
          ) {
            return `((${stsU32OperandWith(e.a, ctx)} ^ ${stsU32OperandWith(e.b, ctx)}) >>> 0)`;
          }
          ctx.used.natOps.add('bit_xor');
          return `${rtId('nat_bit_xor')}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
        default:
          ctx.used.natOps.add(e.op);
          return `${rtId(`nat_${e.op}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
      }
    }
    case 'natun': {
      if (ctx.natRepr === 'u32' && e.op === 'double') {
        return `((${stsU32OperandWith(e.a, ctx)} << 1) >>> 0)`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'bit_len') {
        return `((32 - Math.clz32(${stsU32OperandWith(e.a, ctx)})) >>> 0)`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'log2' && isStsCheapAtom(e.a)) {
        const ua = stsU32OperandWith(e.a, ctx);
        return `(${ua} === 0 ? 0 : ((31 - Math.clz32(${ua})) >>> 0))`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'prefix_xor' && isStsCheapAtom(e.a)) {
        const ua = stsU32OperandWith(e.a, ctx);
        return `(((${ua} & 3) === 0 ? 0 : (${ua} & 3) === 1 ? (${ua} - 1) >>> 0 : (${ua} & 3) === 2 ? 1 : ${ua}) >>> 0)`;
      }
      if (ctx.natRepr === 'u32' && e.op === 'tri' && isStsCheapAtom(e.a)) {
        const ua = stsU32OperandWith(e.a, ctx);
        return `((((${ua} & 1) === 0 ? Math.imul(${ua} >>> 1, (${ua} - 1) | 0) : Math.imul(${ua} | 0, (${ua} - 1) >>> 1)) >>> 0))`;
      }
      if (ctx.natRepr !== 'u32') {
        const aMax = stsNatMaxBound(e.a, ctx.varMaxBounds, ctx.condRules);
        const eMax = stsNatMaxBound(e, ctx.varMaxBounds, ctx.condRules);
        if (e.op === 'double' && eMax <= MAX_SAFE_NAT) {
          return `(${stsExpr(e.a, ctx)} * 2)`;
        }
        if (e.op === 'tri' && eMax <= MAX_SAFE_NAT && isStsCheapAtom(e.a)) {
          const ac = stsExpr(e.a, ctx);
          return `(${ac} <= 1 ? 0 : ((${ac} * (${ac} - 1)) / 2))`;
        }
        if (e.op === 'bit_len' && aMax <= 0xffffffff) {
          return `(32 - Math.clz32(${stsU32OperandWith(e.a, ctx)}))`;
        }
        if (e.op === 'log2' && aMax <= 0xffffffff && isStsCheapAtom(e.a)) {
          const ua = stsU32OperandWith(e.a, ctx);
          return `(${ua} === 0 ? 0 : (31 - Math.clz32(${ua})))`;
        }
      }
      ctx.used.natOps.add(e.op);
      return `${rtId(`nat_${e.op}`)}(${stsExpr(e.a, ctx)})`;
    }
    case 'u32bin': {
      if (e.op === 'div' && e.b.k === 'u32' && e.b.v >>> 0 > 0) {
        const sh = powerOfTwoShiftU32(e.b.v);
        if (sh !== null) {
          const ua = stsU32OperandWith(e.a, ctx);
          return sh === 0 ? ua : `(${ua} >>> ${sh})`;
        }
      }
      const maskCode = e.op === 'mod' ? u32ModMaskExpr(e.b) : '';
      if (maskCode !== '') {
        return `((${stsU32OperandWith(e.a, ctx)} & ${maskCode}) >>> 0)`;
      }
      if (e.op === 'div' || e.op === 'mod') {
        const isNz = e.b.k === 'u32' && e.b.v >>> 0 !== 0;
        if (e.op === 'div') {
          if (isNz) ctx.used.divNz = true;
          else ctx.used.div = true;
        } else if (isNz) {
          ctx.used.modNz = true;
        } else {
          ctx.used.mod = true;
        }
        if (isNz) {
          return `${rtId(`u32_${e.op}_nz`)}(${stsExpr(e.a, ctx)}, (${stsExpr(e.b, ctx)} as UInt32 & NonZero))`;
        }
        return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
      }
      const ua = stsU32OperandWith(e.a, ctx);
      const ub = stsU32OperandWith(e.b, ctx);
      switch (e.op) {
        case 'add':
          return `((${ua} + ${ub}) >>> 0)`;
        case 'sub':
          return `((${ua} - ${ub}) >>> 0)`;
        case 'mul':
          return stsU32MulCode(ua, e.a, ub, e.b);
        case 'bit_and':
          return `((${ua} & ${ub}) >>> 0)`;
        case 'bit_or':
          return `((${ua} | ${ub}) >>> 0)`;
        case 'bit_xor':
          return `((${ua} ^ ${ub}) >>> 0)`;
        case 'min':
          return `(${ua} < ${ub} ? ${ua} : ${ub})`;
        case 'max':
          return `(${ua} > ${ub} ? ${ua} : ${ub})`;
      }
    }
    case 'u32un': {
      const ua = stsU32OperandWith(e.a, ctx);
      switch (e.op) {
        case 'inc':
          return `((${ua} + 1) >>> 0)`;
        case 'not':
          return `((~${ua}) >>> 0)`;
        case 'shl1':
          return `((${ua} << 1) >>> 0)`;
        case 'shr1':
          return `(${ua} >>> 1)`;
      }
    }
    case 'u32shift':
      if (e.b.k === 'nat') {
        if (e.b.v >= 32) return '0';
        const ua = stsU32OperandWith(e.a, ctx);
        if (e.b.v === 0) return ua;
        return e.op === 'shl' ? `((${ua} << ${e.b.v}) >>> 0)` : `(${ua} >>> ${e.b.v})`;
      }
      ctx.used.u32Ops.add(e.op);
      return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
    case 'u32tonat':
      if (e.op === 'to_nat') return stsU32OperandWith(e.a, ctx);
      ctx.used.u32Ops.add(e.op);
      return `${rtId(`u32_${e.op}`)}(${stsExpr(e.a, ctx)})`;
    case 'u32fromnat':
      if (ctx.natRepr === 'u32') return stsU32OperandWith(e.a, ctx);
      if (
        !stsNatSubtreeMayOverflow(e.a, ctx.varMaxBounds, ctx.condRules) &&
        canEvalModU32(e.a, ctx.varMaxBounds, ctx.condRules)
      ) {
        return stsModU32Expr(e.a, ctx, stsExpr);
      }
      return stsU32OperandWith(e.a, ctx);
    case 'cmp':
      return e.ty === 'u32' || ctx.natRepr === 'u32'
        ? `(${stsU32OperandWith(e.a, ctx)} ${tsRel(e.op)} ${stsU32OperandWith(e.b, ctx)})`
        : `(${stsExpr(e.a, ctx)} ${tsRel(e.op)} ${stsExpr(e.b, ctx)})`;
    case 'append': {
      const elName = tyName(e.el);
      ctx.used.appendEls.set(elName, e.el);
      return `${rtId(`list_append_${elName}`)}(${stsExpr(e.a, ctx)}, ${stsExpr(e.b, ctx)})`;
    }
    case 'nil':
      return 'NIL';
    case 'cons': {
      const hCode = stsExpr(e.h, ctx);
      const tCode = stsExpr(e.t, ctx);
      const rhs = `{ $: "Con", head: ${hCode}, tail: ${tCode} }`;
      if (ctx.used.constListSingletons !== undefined && closedConstListTail(e) !== null) {
        const key = `${stsTy(e.el, ctx)}::${rhs}`;
        let entry = ctx.used.constListSingletons.get(key);
        if (entry === undefined) {
          entry = { constName: `__L${ctx.used.constListSingletons.size}`, elTy: e.el, rhs };
          ctx.used.constListSingletons.set(key, entry);
        }
        return entry.constName;
      }
      return rhs;
    }
    case 'ctor': {
      const an = tyName(e.ty);
      const nullaryMap = ctx.nullaryAdts.get(an);
      if (nullaryMap !== undefined) {
        const tag = nullaryMap.get(e.ctor);
        if (tag !== undefined) return `(${tag} as ${an})`;
      }
      const info = ctorInfoFor(e.ctor, e.ty);
      if (info.fields.length === 0 && ctx.used.zeroCtorSingletons !== undefined) {
        const key = `${an}::${e.ctor}`;
        let entry = ctx.used.zeroCtorSingletons.get(key);
        if (entry === undefined) {
          entry = { constName: `__C_${an}_${id(e.ctor)}`, adtName: an, ctorName: e.ctor };
          ctx.used.zeroCtorSingletons.set(key, entry);
        }
        return entry.constName;
      }
      return `{ $: "${e.ctor}"${info.fields.map((f, i) => `, ${f.name}: ${stsExpr(e.args[i] ?? refuse('missing field'), ctx)}`).join('')} }`;
    }
    case 'call': {
      const eqRule = ctx.nullaryEqRules?.get(e.f);
      if (eqRule !== undefined && e.args.length === 2) {
        const lhsArg = e.args[eqRule.lhsIdx];
        const rhsArg = e.args[eqRule.rhsIdx];
        if (lhsArg !== undefined && rhsArg !== undefined) {
          const lhs = stsExpr(lhsArg, ctx);
          const rhs = stsExpr(rhsArg, ctx);
          const op = eqRule.invert ? '!==' : '===';
          return ctx.nullaryAdts.has(eqRule.adtName) ? `(${lhs} ${op} ${rhs})` : `((${lhs}).$ ${op} (${rhs}).$)`;
        }
      }
      const tpRule = ctx.tagPredRules?.get(e.f);
      if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
        const argCode = stsExpr(e.args[0], ctx);
        const op = tpRule.invert ? '!==' : '===';
        const nullaryMap = ctx.nullaryAdts.get(tpRule.adtName);
        if (nullaryMap !== undefined) {
          const tag = nullaryMap.get(tpRule.targetCtor);
          if (tag !== undefined) return `(${argCode} ${op} (${tag} as ${tpRule.adtName}))`;
        }
        return `((${argCode}).$ ${op} ${JSON.stringify(tpRule.targetCtor)})`;
      }
      const rangeCollapsed = tryCollapseStsContiguousEqChain(e, ctx, stsExpr);
      if (rangeCollapsed !== null) return rangeCollapsed;
      const exp = expandStsInlineCall(e, ctx.condRules);
      if (exp !== null) {
        const cCode = stsExpr(exp.cond, ctx);
        if (exp.trueExpr.k === 'bool' && exp.falseExpr.k === 'bool') {
          if (!exp.trueExpr.v && exp.falseExpr.v) return `(!${cCode})`;
          if (exp.trueExpr.v && !exp.falseExpr.v) return cCode;
          return String(exp.trueExpr.v);
        }
        const tCtx: StsEmitCtx = {
          ...ctx,
          varMaxBounds: refineStsBoundsForCond(exp.cond, true, ctx.varMaxBounds, ctx.condRules),
        };
        const fCtx: StsEmitCtx = {
          ...ctx,
          varMaxBounds: refineStsBoundsForCond(exp.cond, false, ctx.varMaxBounds, ctx.condRules),
        };
        if (exp.falseExpr.k === 'bool' && !exp.falseExpr.v) {
          return `(${cCode} && ${stsExpr(exp.trueExpr, tCtx)})`;
        }
        if (exp.trueExpr.k === 'bool' && exp.trueExpr.v) {
          return `(${cCode} || ${stsExpr(exp.falseExpr, fCtx)})`;
        }
        if (exp.falseExpr.k === 'bool' && exp.falseExpr.v) {
          return `((!${cCode}) || ${stsExpr(exp.trueExpr, tCtx)})`;
        }
        if (exp.trueExpr.k === 'bool' && !exp.trueExpr.v) {
          return `((!${cCode}) && ${stsExpr(exp.falseExpr, fCtx)})`;
        }
        return `(${cCode} ? ${stsExpr(exp.trueExpr, tCtx)} : ${stsExpr(exp.falseExpr, fCtx)})`;
      }
      return `${id(e.f)}(${e.args.map((a) => stsExpr(a, ctx)).join(', ')})`;
    }
  }
}
