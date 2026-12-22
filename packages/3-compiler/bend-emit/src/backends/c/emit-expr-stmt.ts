// C11 expression and statement emitter with zero-temp parallel TCO moves and destination-passing arena TRMC.
import { type CCondRule, type CEqRule, type CTagRule, expandCCond } from './rules-and-liveness.js';
import {
  type AdtLayout,
  type CArm,
  type CExpr,
  collectUsedVars,
  type CParam,
  type CStmt,
  type CTcoCtx,
  type CTy,
  cVar,
} from './types-and-layout.js';

export interface CExprStmtEnv {
  readonly prefix: string;
  readonly useArena: boolean;
  readonly layoutMap: ReadonlyMap<string, AdtLayout>;
  readonly condRules: ReadonlyMap<string, CCondRule>;
  readonly tagRules: ReadonlyMap<string, CTagRule>;
  readonly eqRules: ReadonlyMap<string, CEqRule>;
  readonly fnCName: ReadonlyMap<string, string>;
  readonly isRecAdt: (t: CTy) => boolean;
  readonly cTy: (t: CTy) => string;
  readonly tyName: (t: CTy) => string;
  readonly showRawTy: (t: CTy) => string;
  readonly id: (k: string) => string;
  readonly refuse: (what: string) => never;
}

export interface CExprStmtEmitter {
  readonly cExpr: (e: CExpr) => string;
  readonly cStmt: (s: CStmt, retTy: CTy, used: ReadonlySet<string>, ind: string, tco: CTcoCtx | null) => string;
  readonly didUseUnreachable: () => boolean;
}

function cExprReadsVar(ex: CExpr, target: string): boolean {
  switch (ex.k) {
    case 'var':
      return ex.n === target;
    case 'nat':
    case 'u32':
    case 'bool':
    case 'nil':
      return false;
    case 'natun':
    case 'u32un':
    case 'u32tonat':
    case 'u32fromnat':
    case 'booltonat':
      return cExprReadsVar(ex.a, target);
    case 'natbin':
    case 'u32bin':
    case 'u32shift':
    case 'cmp':
    case 'append':
      return cExprReadsVar(ex.a, target) || cExprReadsVar(ex.b, target);
    case 'cons':
      return cExprReadsVar(ex.h, target) || cExprReadsVar(ex.t, target);
    case 'ctor':
    case 'call':
      return ex.args.some((ch) => cExprReadsVar(ch, target));
  }
}

export function createCExprStmtEmitter(env: CExprStmtEnv): CExprStmtEmitter {
  const {
    prefix,
    useArena,
    layoutMap,
    condRules,
    tagRules,
    eqRules,
    fnCName,
    isRecAdt,
    cTy,
    tyName,
    showRawTy,
    id,
    refuse,
  } = env;
  let usesUnreachable = false;

  const emitUnreachable = (ind: string): string => {
    usesUnreachable = true;
    return `${ind}BEND_UNREACHABLE();\n`;
  };

  const cExpr = (e: CExpr): string => {
    switch (e.k) {
      case 'var':
        return cVar(e.n);
      case 'nat':
        return `UINT64_C(${e.v})`;
      case 'u32':
        return `UINT32_C(${e.v})`;
      case 'bool':
        return e.v ? 'true' : 'false';
      case 'natbin':
        return `bend_nat_${e.op}(${cExpr(e.a)}, ${cExpr(e.b)})`;
      case 'natun':
        return `bend_nat_${e.op}(${cExpr(e.a)})`;
      case 'u32bin':
        return `bend_u32_${e.op}(${cExpr(e.a)}, ${cExpr(e.b)})`;
      case 'u32un':
        return `bend_u32_${e.op}(${cExpr(e.a)})`;
      case 'u32shift':
        return `bend_u32_${e.op}(${cExpr(e.a)}, ${cExpr(e.b)})`;
      case 'u32tonat':
        return `bend_u32_${e.op}(${cExpr(e.a)})`;
      case 'u32fromnat':
        return `bend_u32_from_nat(${cExpr(e.a)})`;
      case 'booltonat':
        return `(${cExpr(e.a)} ? UINT64_C(1) : UINT64_C(0))`;
      case 'cmp':
        return `(${cExpr(e.a)} ${e.op} ${cExpr(e.b)})`;
      case 'nil':
        if (!useArena) return refuse('C11 target does not support List operation nil');
        return 'NULL';
      case 'cons': {
        if (!useArena) return refuse('C11 target does not support List operation cons');
        const listKey = tyName({ k: 'list', el: e.el });
        return `${prefix}_cons_${listKey}(bend_arena, ${cExpr(e.h)}, ${cExpr(e.t)})`;
      }
      case 'append': {
        if (!useArena) return refuse('C11 target does not support List operation append');
        const listKey = tyName({ k: 'list', el: e.el });
        return `${prefix}_append_${listKey}(bend_arena, ${cExpr(e.a)}, ${cExpr(e.b)})`;
      }
      case 'ctor': {
        const layout = layoutMap.get(tyName(e.ty));
        if (layout === undefined) return refuse(`C11 target missing ADT layout for ${showRawTy(e.ty)}`);
        const c = layout.ctors.find((x) => x.name === e.ctor);
        if (c === undefined) return refuse(`unknown constructor ${e.ctor} of ${showRawTy(e.ty)}`);
        if (isRecAdt(e.ty)) {
          const mkName = `${layout.cType}_mk_${id(c.name)}`;
          const callArgs = ['bend_arena', ...c.fields.map((_f, i) => cExpr(e.args[i] ?? refuse('missing field')))];
          return `${mkName}(${callArgs.join(', ')})`;
        }
        if (layout.kind === 'enum') return c.constName;
        if (layout.kind === 'product') {
          const inits = c.fields
            .map((f, i) => `.${f.cName} = ${cExpr(e.args[i] ?? refuse('missing field'))}`)
            .join(', ');
          return `((${layout.cType}){ ${inits} })`;
        }
        if (layout.kind === 'tagged') {
          if (c.fields.length === 0) return `((${layout.cType}){ .tag = ${c.constName} })`;
          const inits = c.fields
            .map((f, i) => `.${f.cName} = ${cExpr(e.args[i] ?? refuse('missing field'))}`)
            .join(', ');
          return `((${layout.cType}){ .tag = ${c.constName}, .payload = { .${c.memberName} = { ${inits} } } })`;
        }
        return refuse(`cannot construct uninhabited type ${showRawTy(e.ty)}`);
      }
      case 'call': {
        const eqRule = eqRules.get(e.f);
        if (eqRule !== undefined && e.args.length === 2 && e.args[0] !== undefined && e.args[1] !== undefined) {
          const op = eqRule.invert ? '!=' : '==';
          return `(${cExpr(e.args[0])} ${op} ${cExpr(e.args[1])})`;
        }
        const tpRule = tagRules.get(e.f);
        if (tpRule !== undefined && e.args.length === 1 && e.args[0] !== undefined) {
          const op = tpRule.invert ? '!=' : '==';
          const aCode = cExpr(e.args[0]);
          return tpRule.layout.kind === 'enum'
            ? `(${aCode} ${op} ${tpRule.constName})`
            : `((${aCode}).tag ${op} ${tpRule.constName})`;
        }
        const exp = expandCCond(e, condRules);
        if (exp !== null) {
          const cCode = cExpr(exp.cond);
          if (exp.tExpr.k === 'bool' && exp.fExpr.k === 'bool') {
            if (!exp.tExpr.v && exp.fExpr.v) return `(!${cCode})`;
            if (exp.tExpr.v && !exp.fExpr.v) return cCode;
            return exp.tExpr.v ? 'true' : 'false';
          }
          if (exp.fExpr.k === 'bool' && !exp.fExpr.v) return `(${cCode} && ${cExpr(exp.tExpr)})`;
          if (exp.tExpr.k === 'bool' && exp.tExpr.v) return `(${cCode} || ${cExpr(exp.fExpr)})`;
          return `(${cCode} ? ${cExpr(exp.tExpr)} : ${cExpr(exp.fExpr)})`;
        }
        const targetName = fnCName.get(e.f);
        if (targetName === undefined) return refuse(`C11 target missing function ${e.f}`);
        const callArgs = [...(useArena ? ['bend_arena'] : []), ...e.args.map(cExpr)];
        return `${targetName}(${callArgs.join(', ')})`;
      }
    }
  };

  const emitScheduledTcoUpdates = (
    callArgs: readonly CExpr[],
    tco: CTcoCtx,
    ind: string,
    wrapBlock: boolean,
  ): string => {
    interface CActiveItem {
      readonly slot: number;
      readonly param: CParam;
      readonly expr: CExpr;
    }
    const active: CActiveItem[] = [];
    for (let i = 0; i < callArgs.length; i++) {
      const a = callArgs[i];
      const p = tco.params[i];
      if (a === undefined || p === undefined) {
        refuse('tail call arity');
        return '';
      }
      if (a.k === 'var' && a.n === p.name) continue;
      active.push({ slot: i, param: p, expr: a });
    }
    let bodyLines = '';
    let deferred = '';
    let hasTemp = false;
    while (active.length > 0) {
      let picked = -1;
      for (let pos = 0; pos < active.length; pos++) {
        const cand = active[pos];
        if (cand === undefined) continue;
        const readLater = active.some((other, opos) => opos !== pos && cExprReadsVar(other.expr, cand.param.name));
        if (!readLater) {
          picked = pos;
          break;
        }
      }
      if (picked >= 0) {
        const item = active[picked];
        active.splice(picked, 1);
        if (item !== undefined) bodyLines += `__IND__${cVar(item.param.name)} = ${cExpr(item.expr)};\n`;
      } else {
        const item = active.shift();
        if (item !== undefined) {
          hasTemp = true;
          bodyLines += `__IND__${cTy(item.param.ty)} tco_${item.slot} = ${cExpr(item.expr)};\n`;
          deferred += `__IND__${cVar(item.param.name)} = tco_${item.slot};\n`;
        }
      }
    }
    if (!wrapBlock && !hasTemp) {
      return `${(bodyLines + deferred).replaceAll('__IND__', ind)}${ind}continue;\n`;
    }
    if (!wrapBlock && hasTemp) {
      return `${ind}{\n${(bodyLines + deferred).replaceAll('__IND__', `${ind}  `)}${ind}  continue;\n${ind}}\n`;
    }
    return `${(bodyLines + deferred).replaceAll('__IND__', ind)}${ind}continue;\n`;
  };

  const cStmt = (s: CStmt, retTy: CTy, used: ReadonlySet<string>, ind: string, tco: CTcoCtx | null): string => {
    switch (s.k) {
      case 'ret': {
        if (tco !== null && s.e.k === 'call' && s.e.f === tco.name) {
          return emitScheduledTcoUpdates(s.e.args, tco, ind, false);
        }
        if (tco !== null && tco.trmcListKey !== undefined && tco.trmcStructName !== undefined) {
          if (s.e.k === 'cons' && s.e.t.k === 'call' && s.e.t.f === tco.name) {
            const hCode = cExpr(s.e.h);
            const moves = emitScheduledTcoUpdates(s.e.t.args, tco, `${ind}  `, true);
            return (
              `${ind}{\n` +
              `${ind}  ${tco.trmcStructName} *bend_trmc_node = ${prefix}_cons_${tco.trmcListKey}(bend_arena, ${hCode}, NULL);\n` +
              `${ind}  if (bend_trmc_node == NULL) return NULL;\n` +
              `${ind}  *bend_trmc_tail = bend_trmc_node;\n` +
              `${ind}  bend_trmc_tail = &bend_trmc_node->tail;\n` +
              moves +
              `${ind}}\n`
            );
          }
          if (s.e.k === 'append' && s.e.b.k === 'call' && s.e.b.f === tco.name) {
            const aCode = cExpr(s.e.a);
            const moves = emitScheduledTcoUpdates(s.e.b.args, tco, `${ind}  `, true);
            return (
              `${ind}{\n` +
              `${ind}  ${tco.trmcStructName} *bend_trmc_seg = ${prefix}_append_${tco.trmcListKey}(bend_arena, ${aCode}, NULL);\n` +
              `${ind}  if (bend_arena != NULL && bend_arena->oom) return NULL;\n` +
              `${ind}  if (bend_trmc_seg != NULL) {\n` +
              `${ind}    *bend_trmc_tail = bend_trmc_seg;\n` +
              `${ind}    while ((*bend_trmc_tail) != NULL) bend_trmc_tail = &(*bend_trmc_tail)->tail;\n` +
              `${ind}  }\n` +
              moves +
              `${ind}}\n`
            );
          }
          const baseCode = cExpr(s.e);
          return (
            `${ind}{\n` +
            `${ind}  ${tco.trmcStructName} *bend_trmc_base = ${baseCode};\n` +
            `${ind}  if (bend_arena != NULL && bend_arena->oom) return NULL;\n` +
            `${ind}  *bend_trmc_tail = bend_trmc_base;\n` +
            `${ind}  return bend_trmc_head;\n` +
            `${ind}}\n`
          );
        }
        return `${ind}return ${cExpr(s.e)};\n`;
      }
      case 'let': {
        if (s.ty.k === 'bool' && s.body.k === 'match' && s.body.ty.k === 'bool' && s.body.scrut === s.n) {
          const tArm = s.body.arms.find((a) => a.ctor === 'True')?.body ?? s.body.dflt;
          const fArm = s.body.arms.find((a) => a.ctor === 'False')?.body ?? s.body.dflt;
          const armReadsTarget = (st: CStmt): boolean => {
            const tmp = new Set<string>();
            collectUsedVars(st, tmp, tco);
            return tmp.has(s.n);
          };
          if (tArm !== null && fArm !== null && !armReadsTarget(tArm) && !armReadsTarget(fArm)) {
            let cond = cExpr(s.e);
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
            return `${ind}if (${cond}) {\n${cStmt(tArm, retTy, used, `${ind}  `, tco)}${ind}} else {\n${cStmt(fArm, retTy, used, `${ind}  `, tco)}${ind}}\n`;
          }
        }
        return `${ind}${cTy(s.ty)} ${cVar(s.n)} = ${cExpr(s.e)};\n${cStmt(s.body, retTy, used, ind, tco)}`;
      }
      case 'unreachable':
        return emitUnreachable(ind);
      case 'match': {
        const scrut = cVar(s.scrut);
        const arm = (ctorName: string): CArm | undefined => s.arms.find((a) => a.ctor === ctorName);
        const emitBranch = (a: CArm | undefined, ind2: string): string =>
          a !== undefined
            ? cStmt(a.body, retTy, used, ind2, tco)
            : s.dflt !== null
              ? cStmt(s.dflt, retTy, used, ind2, tco)
              : emitUnreachable(ind2);

        if (s.ty.k === 'nat') {
          const z = arm('Zero');
          const p = arm('Succ');
          const pb = p?.binds[0];
          const predBind =
            pb !== undefined && used.has(pb.n) ? `${ind}  uint64_t ${cVar(pb.n)} = ${scrut} - UINT64_C(1);\n` : '';
          return `${ind}if (${scrut} == UINT64_C(0)) {\n${emitBranch(z, `${ind}  `)}${ind}} else {\n${predBind}${emitBranch(p, `${ind}  `)}${ind}}\n`;
        }
        if (s.ty.k === 'bool') {
          return `${ind}if (${scrut}) {\n${emitBranch(arm('True'), `${ind}  `)}${ind}} else {\n${emitBranch(arm('False'), `${ind}  `)}${ind}}\n`;
        }
        if (s.ty.k === 'u32') return refuse('C11 target does not support pattern matching directly on U32');
        if (s.ty.k === 'list') {
          if (!useArena) return refuse(`C11 target does not support matching on ${showRawTy(s.ty)}`);
          const nilArm = arm('Nil');
          const conArm = arm('Con');
          let conBinds = '';
          const hb = conArm?.binds[0];
          const tb = conArm?.binds[1];
          if (hb !== undefined && used.has(hb.n)) conBinds += `${ind}  ${cTy(hb.ty)} ${cVar(hb.n)} = ${scrut}->head;\n`;
          if (tb !== undefined && used.has(tb.n)) conBinds += `${ind}  ${cTy(tb.ty)} ${cVar(tb.n)} = ${scrut}->tail;\n`;
          return `${ind}if (${scrut} == NULL) {\n${emitBranch(nilArm, `${ind}  `)}${ind}} else {\n${conBinds}${emitBranch(conArm, `${ind}  `)}${ind}}\n`;
        }
        const layout = layoutMap.get(tyName(s.ty));
        if (layout === undefined) return refuse(`C11 target missing ADT layout for ${showRawTy(s.ty)}`);
        const recPtr = isRecAdt(s.ty);
        const nullGuard = recPtr
          ? `${ind}if (${scrut} == NULL) { static const ${cTy(retTy)} bend_oom_zero; return bend_oom_zero; }\n`
          : '';
        const memberOp = recPtr ? '->' : '.';
        if (layout.kind === 'empty') {
          return s.dflt !== null ? cStmt(s.dflt, retTy, used, ind, tco) : emitUnreachable(ind);
        }
        if (layout.kind === 'product') {
          const c = layout.ctors[0];
          if (c === undefined) return emitUnreachable(ind);
          const a = arm(c.name);
          if (a === undefined) {
            return s.dflt !== null ? cStmt(s.dflt, retTy, used, ind, tco) : emitUnreachable(ind);
          }
          let out = `${nullGuard}${ind}{\n`;
          a.binds.forEach((b, i) => {
            if (!used.has(b.n)) return;
            const f = c.fields[i];
            if (f === undefined) refuse(`missing field ${i} of ${c.name}`);
            out += `${ind}  ${cTy(b.ty)} ${cVar(b.n)} = ${scrut}${memberOp}${f.cName};\n`;
          });
          out += `${cStmt(a.body, retTy, used, `${ind}  `, tco)}${ind}}\n`;
          return out;
        }
        const switchExpr = layout.kind === 'enum' ? scrut : `${scrut}${memberOp}tag`;
        const ctorByName = new Map(layout.ctors.map((x) => [x.name, x]));
        let majStmt: CStmt | null = null;
        const majCtors = new Set<string>();
        if (layout.ctors.length >= 3) {
          const armByCtor = new Map(s.arms.map((a) => [a.ctor, a]));
          const groups: { key: string; stmt: CStmt; names: string[] }[] = [];
          for (const c of layout.ctors) {
            const a = armByCtor.get(c.name);
            const eff = a !== undefined ? a.body : s.dflt;
            if (eff === null || eff.k === 'unreachable') continue;
            if (a !== undefined && a.binds.some((b) => used.has(b.n))) continue;
            const key = JSON.stringify(eff);
            const g = groups.find((x) => x.key === key);
            if (g !== undefined) g.names.push(c.name);
            else groups.push({ key, stmt: eff, names: [c.name] });
          }
          let best: { key: string; stmt: CStmt; names: string[] } | undefined;
          for (const g of groups) {
            if (g.names.length >= 2 && (best === undefined || g.names.length > best.names.length)) best = g;
          }
          if (best !== undefined) {
            majStmt = best.stmt;
            for (const nm of best.names) majCtors.add(nm);
          }
        }
        let out = `${nullGuard}${ind}switch (${switchExpr}) {\n`;
        for (const a of s.arms) {
          if (majCtors.has(a.ctor)) continue;
          const c = ctorByName.get(a.ctor);
          if (c === undefined) return refuse(`unknown constructor ${a.ctor} of ${showRawTy(s.ty)}`);
          out += `${ind}  case ${c.constName}: {\n`;
          a.binds.forEach((b, i) => {
            if (!used.has(b.n)) return;
            const f = c.fields[i];
            if (f === undefined) refuse(`missing field ${i} of ${c.name}`);
            out += `${ind}    ${cTy(b.ty)} ${cVar(b.n)} = ${scrut}${memberOp}payload.${c.memberName}.${f.cName};\n`;
          });
          out += `${cStmt(a.body, retTy, used, `${ind}    `, tco)}${ind}  }\n`;
        }
        const effDflt = majStmt ?? s.dflt;
        const dfltBody =
          effDflt !== null ? cStmt(effDflt, retTy, used, `${ind}    `, tco) : emitUnreachable(`${ind}    `);
        out += `${ind}  default: {\n${dfltBody}${ind}  }\n${ind}}\n`;
        return out;
      }
    }
  };

  return { cExpr, cStmt, didUseUnreachable: () => usesUnreachable };
}
