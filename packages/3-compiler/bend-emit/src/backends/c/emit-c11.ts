// Pure, reentrant, freestanding C11 translation-unit and header emitter.
import type { CEmission, CProgramInput } from '../../c-emit.js';
import { createCExprStmtEmitter } from './emit-expr-stmt.js';
import { analyzeCProgramFunctions } from './rules-and-liveness.js';
import { cNatHelpers, cU32Helpers, sanitizeCComment } from './runtime-helpers.js';
import {
  type AdtLayout,
  type AdtLayoutKind,
  cFieldNames,
  collectUsedVars,
  type CParam,
  cSafeIdent,
  type CTcoCtx,
  type CTy,
  cVar,
  topoSortAdts,
} from './types-and-layout.js';

/** Emit a pure, reentrant, lock-free C11 translation unit and matching header. */
export function emitC11(input: CProgramInput): CEmission {
  const {
    prefix,
    modelName,
    emittedBy,
    arena = false,
    closureDigest,
    provenLaws,
    fns,
    exportedNames,
    adts,
    adtCtors,
    recursiveAdts,
    lists,
    natOps,
    u32Ops,
    id,
    tyName,
    showRawTy,
    refuse,
  } = input;

  if (exportedNames.size === 0 || fns.length === 0) {
    refuse('C11 target requires at least one exported function (--fns)');
  }
  const hasHeapTypes = lists.length > 0 || recursiveAdts.size > 0;
  if (!arena) {
    if (lists.length > 0) {
      const first = lists[0];
      refuse(
        `C11 target does not support heap-allocated ${first !== undefined ? showRawTy(first) : 'List'} (pure value-level C11 has no allocator; pass --c-arena for freestanding bump-arena allocation)`,
      );
    }
    if (recursiveAdts.size > 0) {
      const names = [...recursiveAdts].sort().join(', ');
      refuse(
        `C11 target does not support recursive ADT ${names} (pure value-level C11 has no allocator; pass --c-arena for freestanding bump-arena allocation)`,
      );
    }
  }
  const useArena = arena && hasHeapTypes;
  const arenaType = `${prefix}_Arena`;

  const sortedAdts = topoSortAdts(adts, adtCtors, tyName, useArena ? recursiveAdts : new Set<string>(), refuse);

  const globalIds = new Map<string, string>();
  const claimGlobal = (cName: string, desc: string): void => {
    const prev = globalIds.get(cName);
    if (prev !== undefined && prev !== desc) {
      refuse(`emitted C11 identifier collision: ${prev} and ${desc} both map to ${cName}`);
    }
    globalIds.set(cName, desc);
  };

  for (const op of natOps) claimGlobal(`bend_nat_${op}`, `internal Nat helper ${op}`);
  for (const op of u32Ops) claimGlobal(`bend_u32_${op}`, `internal U32 helper ${op}`);

  const layoutMap = new Map<string, AdtLayout>();
  const layouts: AdtLayout[] = [];
  for (const adt of sortedAdts) {
    const key = tyName(adt);
    const cType = `${prefix}_${key}`;
    claimGlobal(cType, `type ${showRawTy(adt)}`);
    const rawCtors = adtCtors(adt);
    const hasFields = rawCtors.some((c) => c.fields.length > 0);
    const kind: AdtLayoutKind =
      rawCtors.length === 0 ? 'empty' : !hasFields ? 'enum' : rawCtors.length === 1 ? 'product' : 'tagged';
    const tagType = kind === 'tagged' ? `${cType}_Tag` : null;
    if (tagType !== null) claimGlobal(tagType, `tag enum of ${showRawTy(adt)}`);
    const usedMembers = new Set<string>();
    const ctors = rawCtors.map((c, idx) => {
      const constName = `${cType}_${id(c.name)}`;
      if (kind === 'enum' || kind === 'tagged') {
        claimGlobal(constName, `constructor ${c.name} of ${showRawTy(adt)}`);
      }
      let memberName = cSafeIdent(id(c.name), `ctor_${idx}`);
      if (usedMembers.has(memberName)) memberName = `${memberName}_${idx}`;
      usedMembers.add(memberName);
      const fNames = cFieldNames(c.fields);
      const fields = c.fields.map((f, fi) => ({ cName: fNames[fi] ?? `f${fi}`, ty: f.ty }));
      return { name: c.name, constName, memberName, fields };
    });
    const layout: AdtLayout = { adt, key, cType, tagType, kind, ctors };
    layoutMap.set(key, layout);
    layouts.push(layout);
  }

  const listStructName = (t: CTy): string => `${prefix}_${tyName(t)}`;
  const isRecAdt = (t: CTy): boolean => t.k === 'adt' && useArena && recursiveAdts.has(tyName(t));
  const listTypes: { readonly ty: Extract<CTy, { k: 'list' }>; readonly key: string; readonly structName: string }[] =
    [];
  if (useArena) {
    claimGlobal(arenaType, 'freestanding bump arena type');
    claimGlobal(`${prefix}_arena_init`, 'freestanding bump arena init');
    claimGlobal(`${prefix}_arena_alloc`, 'freestanding bump arena allocator');
    for (const l of lists) {
      if (l.k !== 'list') continue;
      const key = tyName(l);
      const structName = listStructName(l);
      claimGlobal(structName, `list node ${showRawTy(l)}`);
      claimGlobal(`${prefix}_cons_${key}`, `list cons helper ${showRawTy(l)}`);
      claimGlobal(`${prefix}_append_${key}`, `list append helper ${showRawTy(l)}`);
      listTypes.push({ ty: l, key, structName });
    }
    for (const layout of layouts) {
      if (!recursiveAdts.has(layout.key)) continue;
      for (const c of layout.ctors) {
        claimGlobal(`${layout.cType}_mk_${id(c.name)}`, `recursive ADT constructor ${layout.key}.${c.name}`);
      }
    }
  }

  const cTy = (t: CTy): string => {
    switch (t.k) {
      case 'nat':
        return 'uint64_t';
      case 'u32':
        return 'uint32_t';
      case 'bool':
        return 'bool';
      case 'list':
        if (!useArena) return refuse(`C11 target does not support heap-allocated ${showRawTy(t)}`);
        return `${listStructName(t)} *`;
      case 'adt': {
        const layout = layoutMap.get(tyName(t));
        if (layout === undefined) return refuse(`C11 target missing ADT layout for ${showRawTy(t)}`);
        return recursiveAdts.has(layout.key) && useArena ? `${layout.cType} *` : layout.cType;
      }
    }
  };

  const { condRules, tagRules, eqRules, activeFns, fnCName, exportedFunctions } = analyzeCProgramFunctions({
    prefix,
    fns,
    exportedNames,
    layoutMap,
    isRecAdt,
    tyName,
    id,
    claimGlobal,
  });

  let typeDecls = '';
  if (useArena) {
    typeDecls += `#ifndef BEND_MAYBE_UNUSED
#if defined(__clang__) || defined(__GNUC__)
#define BEND_MAYBE_UNUSED __attribute__((unused))
#else
#define BEND_MAYBE_UNUSED
#endif
#endif

typedef struct {
  uint8_t *buf;
  size_t cap;
  size_t pos;
  bool oom;
} ${arenaType};

static inline BEND_MAYBE_UNUSED ${arenaType} ${prefix}_arena_init(uint8_t *buf, size_t cap) {
  return ((${arenaType}){ .buf = buf, .cap = cap, .pos = 0, .oom = false });
}

static inline BEND_MAYBE_UNUSED void *${prefix}_arena_alloc(${arenaType} *a, size_t size, size_t align) {
  if (a == NULL || a->oom) return NULL;
  size_t mask = align > 1 ? (align - 1) : 0;
  size_t off = (a->pos + mask) & ~mask;
  if (off < a->pos || off > a->cap || size > (a->cap - off)) {
    a->oom = true;
    return NULL;
  }
  a->pos = off + size;
  return (void *)(a->buf + off);
}

`;
    for (const l of listTypes) typeDecls += `typedef struct ${l.structName}_s ${l.structName};\n`;
    for (const layout of layouts) {
      if (recursiveAdts.has(layout.key)) typeDecls += `typedef struct ${layout.cType}_s ${layout.cType};\n`;
    }
    if (listTypes.length > 0 || recursiveAdts.size > 0) typeDecls += '\n';
  }
  for (const layout of layouts) {
    const rec = useArena && recursiveAdts.has(layout.key);
    switch (layout.kind) {
      case 'empty':
        typeDecls += `typedef uint8_t ${layout.cType};\n\n`;
        break;
      case 'enum':
        typeDecls += `typedef enum {\n${layout.ctors.map((c, i) => `  ${c.constName} = ${i}`).join(',\n')}\n} ${layout.cType};\n\n`;
        break;
      case 'product': {
        const ctor = layout.ctors[0];
        if (ctor === undefined) continue;
        const fieldsCode = ctor.fields.map((f) => `  ${cTy(f.ty)} ${f.cName};`).join('\n');
        typeDecls += rec
          ? `struct ${layout.cType}_s {\n${fieldsCode}\n};\n\n`
          : `typedef struct {\n${fieldsCode}\n} ${layout.cType};\n\n`;
        break;
      }
      case 'tagged': {
        const payloadCtors = layout.ctors.filter((c) => c.fields.length > 0);
        typeDecls += `typedef enum {\n${layout.ctors.map((c, i) => `  ${c.constName} = ${i}`).join(',\n')}\n} ${layout.tagType};\n\n`;
        const body = `  ${layout.tagType} tag;\n  union {\n${payloadCtors
          .map(
            (c) =>
              `    struct {\n${c.fields.map((f) => `      ${cTy(f.ty)} ${f.cName};`).join('\n')}\n    } ${c.memberName};`,
          )
          .join('\n')}\n  } payload;`;
        typeDecls += rec
          ? `struct ${layout.cType}_s {\n${body}\n};\n\n`
          : `typedef struct {\n${body}\n} ${layout.cType};\n\n`;
        break;
      }
    }
  }
  if (useArena) {
    for (const l of listTypes) {
      const elC = cTy(l.ty.el);
      typeDecls += `struct ${l.structName}_s {\n  ${elC} head;\n  ${l.structName} *tail;\n};\n\n`;
      typeDecls += `static inline BEND_MAYBE_UNUSED ${l.structName} *${prefix}_cons_${l.key}(${arenaType} *a, ${elC} head, ${l.structName} *tail) {
  ${l.structName} *node = (${l.structName} *)${prefix}_arena_alloc(a, sizeof(${l.structName}), _Alignof(${l.structName}));
  if (node == NULL) return NULL;
  node->head = head;
  node->tail = tail;
  return node;
}

static inline BEND_MAYBE_UNUSED ${l.structName} *${prefix}_append_${l.key}(${arenaType} *a, ${l.structName} *xs, ${l.structName} *ys) {
  ${l.structName} *head = NULL;
  ${l.structName} **end = &head;
  for (; xs != NULL; xs = xs->tail) {
    ${l.structName} *node = (${l.structName} *)${prefix}_arena_alloc(a, sizeof(${l.structName}), _Alignof(${l.structName}));
    if (node == NULL) return NULL;
    node->head = xs->head;
    node->tail = NULL;
    *end = node;
    end = &node->tail;
  }
  *end = ys;
  return head;
}

`;
    }
    for (const layout of layouts) {
      if (!recursiveAdts.has(layout.key)) continue;
      for (const c of layout.ctors) {
        const mkName = `${layout.cType}_mk_${id(c.name)}`;
        const params = [`${arenaType} *a`, ...c.fields.map((f) => `${cTy(f.ty)} ${f.cName}`)].join(', ');
        const initLines =
          layout.kind === 'product'
            ? c.fields.map((f) => `  node->${f.cName} = ${f.cName};`).join('\n')
            : (() => {
                const fl = c.fields.map((f) => `  node->payload.${c.memberName}.${f.cName} = ${f.cName};`).join('\n');
                return `  node->tag = ${c.constName};${fl.length > 0 ? `\n${fl}` : ''}`;
              })();
        typeDecls += `static inline BEND_MAYBE_UNUSED ${layout.cType} *${mkName}(${params}) {
  ${layout.cType} *node = (${layout.cType} *)${prefix}_arena_alloc(a, sizeof(${layout.cType}), _Alignof(${layout.cType}));
  if (node == NULL) return NULL;
${initLines}
  return node;
}

`;
      }
    }
  }

  const formatParams = (params: readonly CParam[]): string => {
    const parts = [
      ...(useArena ? [`${arenaType} *bend_arena`] : []),
      ...params.map((p) => `${cTy(p.ty)} ${cVar(p.name)}`),
    ];
    return parts.length === 0 ? 'void' : parts.join(', ');
  };

  const { cExpr, cStmt, didUseUnreachable } = createCExprStmtEmitter({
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
  });

  const exportedProtos: string[] = [];
  const staticProtos: string[] = [];
  const fnDefs: string[] = [];

  for (const f of activeFns) {
    const cName = fnCName.get(f.name);
    if (cName === undefined) return refuse(`C11 target missing function ${f.name}`);
    const isExported = exportedNames.has(f.name);
    const sigLine = `${cTy(f.ret)} ${cName}(${formatParams(f.params)})`;
    if (isExported) exportedProtos.push(`${sigLine};`);
    else staticProtos.push(`static ${sigLine};`);

    const isTrmcList = useArena && f.trmc === true && f.ret.k === 'list';
    const tcoParams = f.tailRecursive && f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
    const tco: CTcoCtx | null = f.tailRecursive
      ? { name: f.name, params: tcoParams }
      : isTrmcList
        ? {
            name: f.name,
            params: f.params,
            trmcListKey: tyName(f.ret),
            trmcStructName: listStructName(f.ret),
          }
        : null;
    const used = new Set<string>();
    collectUsedVars(f.body, used, tco);
    if (f.tailRecursive && f.additiveAcc?.initExpr !== undefined) {
      collectUsedVars({ k: 'ret', e: f.additiveAcc.initExpr }, used, null);
    }
    const unusedSilencers = [
      ...(useArena ? ['  (void)bend_arena;\n'] : []),
      ...f.params.filter((p) => !used.has(p.name)).map((p) => `  (void)${cVar(p.name)};\n`),
    ].join('');

    const linkage = isExported ? '' : 'static ';
    if (f.tailRecursive && tco !== null) {
      const accInit =
        f.additiveAcc !== undefined
          ? `  ${cTy(f.additiveAcc.ty)} ${cVar(f.additiveAcc.name)} = ${
              f.additiveAcc.initExpr !== undefined
                ? cExpr(f.additiveAcc.initExpr)
                : f.additiveAcc.ty.k === 'u32'
                  ? `UINT32_C(${(f.additiveAcc.init ?? 0) >>> 0})`
                  : `UINT64_C(${f.additiveAcc.init ?? 0})`
            };\n`
          : '';
      fnDefs.push(
        `${linkage}${sigLine} {\n${unusedSilencers}${accInit}  for (;;) {\n${cStmt(f.body, f.ret, used, '    ', tco)}  }\n}`,
      );
    } else if (isTrmcList && tco !== null && tco.trmcStructName !== undefined) {
      const trmcInit =
        `  ${tco.trmcStructName} *bend_trmc_head = NULL;\n` +
        `  ${tco.trmcStructName} **bend_trmc_tail = &bend_trmc_head;\n`;
      fnDefs.push(
        `${linkage}${sigLine} {\n${unusedSilencers}${trmcInit}  for (;;) {\n${cStmt(f.body, f.ret, used, '    ', tco)}  }\n}`,
      );
    } else {
      fnDefs.push(`${linkage}${sigLine} {\n${unusedSilencers}${cStmt(f.body, f.ret, used, '  ', null)}}`);
    }
  }

  const digestLine = closureDigest ? `/* Closure-BLAKE3: ${sanitizeCComment(closureDigest)} */\n` : '';
  const lawsLine =
    provenLaws !== undefined && provenLaws.length > 0
      ? `/* Proven-Laws: ${sanitizeCComment(provenLaws.join(', '))} */\n`
      : '';
  const provenance = `/* GENERATED by bend-emit from a checked Bend book. Do not edit. */\n/* Model: ${sanitizeCComment(modelName)}, checked by bend2 before emission. */\n${digestLine}${lawsLine}/* ${sanitizeCComment(emittedBy)} */\n`;

  const header = `${provenance}#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

${typeDecls}${exportedProtos.join('\n')}

#ifdef __cplusplus
}
#endif
`;

  const unreachableMacro = didUseUnreachable()
    ? `#if defined(__clang__) || defined(__GNUC__)
#define BEND_UNREACHABLE() __builtin_unreachable()
#else
#define BEND_UNREACHABLE() do { for (;;) {} } while (0)
#endif

`
    : '';

  const natHelpersBlock = cNatHelpers(natOps);
  const u32HelpersBlock = cU32Helpers(u32Ops);
  const allProtos = [...exportedProtos, ...staticProtos];
  const protosBlock = allProtos.length > 0 ? `${allProtos.join('\n')}\n\n` : '';

  const source = `${provenance}
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

${unreachableMacro}${typeDecls}${natHelpersBlock}${u32HelpersBlock}${protosBlock}${fnDefs.join('\n\n')}
`;

  return { source, header, prefix, exportedFunctions };
}
