import * as Bend from '../../vendor/bend2/bend.js';
import { buildSkeletonNode, countLeaves, replaceTypedHolesWithBareTodo } from './builder.js';
import { freshLocalName, isProofDef, showHTerm, singleHoleTarget, topoOrderDefs } from './proof-status.js';
import type {
  BuildEnv,
  L,
  OpenVar,
  OrigParam,
  SkeletonDef,
  SkeletonOptions,
  SkeletonResult,
  SkelNode,
} from './types.js';

function formatPattern(adtName: string, ctorName: string, fieldNames: readonly string[]): string {
  const bare = Bend.name_key(ctorName);
  if (adtName === 'Nat') {
    if (bare === 'Zero' && fieldNames.length === 0) return '0n';
    if (bare === 'Succ' && fieldNames.length === 1 && fieldNames[0] !== undefined) {
      return `1n+${fieldNames[0]}`;
    }
  }
  return `${bare}{${fieldNames.join(', ')}}`;
}

function canCoalesceNextMatch(node: Extract<SkelNode, { k: 'match' }>): string | null {
  let nextScrut: string | null = null;
  for (const arm of node.arms) {
    if (arm.body.k !== 'match') return null;
    if (arm.fieldNames.includes(arm.body.scrutName)) return null;
    if (nextScrut === null) {
      nextScrut = arm.body.scrutName;
    } else if (nextScrut !== arm.body.scrutName) {
      return null;
    }
  }
  return nextScrut;
}

function renderNode(node: SkelNode, indent: string): string[] {
  if (node.k === 'leaf') {
    return [`${indent}${node.code}`];
  }
  // Coalesce uniform multi-scrutinee matches (e.g. `match a b:` or `match h r:`)
  const scruts: string[] = [node.scrutName];
  type Row = { patterns: string[]; body: SkelNode };
  let rows: Row[] = node.arms.map((a) => ({
    patterns: [formatPattern(node.adtName, a.ctorName, a.fieldNames)],
    body: a.body,
  }));

  let probe: Extract<SkelNode, { k: 'match' }> = node;
  for (;;) {
    const nextScrut = canCoalesceNextMatch(probe);
    if (nextScrut === null) break;
    // Single-pass verify & expand: every current row must match on `nextScrut`
    const expanded: Row[] = [];
    let mismatch = false;
    for (const r of rows) {
      if (r.body.k !== 'match' || r.body.scrutName !== nextScrut) {
        mismatch = true;
        break;
      }
      for (const innerArm of r.body.arms) {
        expanded.push({
          patterns: [...r.patterns, formatPattern(r.body.adtName, innerArm.ctorName, innerArm.fieldNames)],
          body: innerArm.body,
        });
      }
    }
    if (mismatch) break;
    scruts.push(nextScrut);
    rows = expanded;
    const first = rows[0]?.body;
    if (first === undefined || first.k !== 'match') break;
    probe = first;
  }

  const lines: string[] = [`${indent}match ${scruts.join(' ')}:`];
  for (const r of rows) {
    lines.push(`${indent}  case ${r.patterns.join(' ')}:`);
    lines.push(...renderNode(r.body, `${indent}    `));
  }
  return lines;
}

function buildDefHeader(book: Bend.Book, name: string, def: Bend.Def, paramNames: readonly string[]): string {
  const displayName = Bend.name_key(name);
  if (def.l === true) {
    return `def ${displayName}(${paramNames.join(', ')}):`;
  }
  // Standalone lemma: render full typed signature from def.T
  const paramSpecs: string[] = [];
  const bnd: string[] = [];
  let cur = Bend.term_force(def.T);
  for (let i = 0; i < paramNames.length && cur.$ === 'All'; i++) {
    const pname = paramNames[i] ?? cur.k;
    const qStr = Bend.quant_show(cur.q);
    const tyStr = showHTerm(book, cur.A, bnd, false);
    paramSpecs.push(`${qStr}${pname}: ${tyStr}`);
    bnd.push(pname);
    cur = Bend.term_force(cur.B(Bend.Var(pname, i)));
  }
  const retStr = showHTerm(book, cur, bnd, false);
  return `def ${displayName}(${paramSpecs.join(', ')}) -> ${retStr}:`;
}

function parseAndCheckSingleDef(book: Bend.Book, defName: string, def: Bend.Def, source: string): L {
  // Clone tlds into a fresh map so we never mutate the caller's checked book and can
  // cleanly redefine a single-hole standalone lemma without prototype shadowing.
  const tlds: Record<string, Bend.TLD> = Object.create(null);
  for (const [key, entry] of Object.entries(book.tlds)) {
    if (key === defName) {
      if (def.l === true) {
        tlds[key] = { ...def, v: null };
      }
      continue;
    }
    tlds[key] = entry;
  }
  const scratch: Bend.Book = {
    tlds,
    ctrs: book.ctrs,
    order: [],
    tmps: book.tmps,
    hols: 0,
  };
  Bend.parse_book(scratch, '', source, def.m ?? '', {});
  const parsed = scratch.tlds[defName];
  if (parsed === undefined || parsed.$ !== 'Def' || parsed.v === null) {
    throw new Error(`bend-emit skeleton: failed to parse generated skeleton for ${defName}`);
  }
  return Bend.def_check(scratch, defName, parsed);
}

// ---- entry point -----------------------------------------------------------

function generateOneSkeleton(
  book: Bend.Book,
  defName: string,
  def: Bend.Def,
  recAdtCache: Map<string, boolean>,
): { def: SkeletonDef; checkedBody: L } {
  // Peel leading `All` parameters from def.T
  const origParams: OrigParam[] = [];
  const openVars: OpenVar[] = [];
  const lhsQs: Bend.Quant[] = [];
  const usedNames = new Set<string>();

  let tel = Bend.term_force(def.T);
  let d = 0;
  while (tel.$ === 'All') {
    const pname = freshLocalName(tel.k, usedNames, book);
    usedNames.add(pname);
    origParams.push({ name: pname, depth: d, quant: tel.q });
    openVars.push({ name: pname, depth: d, quant: tel.q, ty: tel.A, recDepth: 0 });
    lhsQs.push(tel.q);
    tel = Bend.term_force(tel.B(Bend.Var(pname, d)));
    d++;
  }
  const templateGoal = tel;

  const env: BuildEnv = {
    book,
    defName,
    def,
    origParams,
    lhsQs,
    templateGoal,
    recAdtCache,
    nodeBudget: 64,
  };

  const tree = buildSkeletonNode(env, def.T, openVars, [], usedNames, Bend.Ref(defName), origParams.length, 0, false);

  const paramNames = origParams.map((p) => p.name);
  const header = buildDefHeader(book, defName, def, paramNames);
  const bodyLines = renderNode(tree, '  ');
  let source = `${header}\n${bodyLines.join('\n')}`;
  let checkedBody: L;
  try {
    checkedBody = parseAndCheckSingleDef(book, defName, def, source);
  } catch {
    // Fallback if a printed goal annotation could not be re-parsed (e.g. exotic type syntax):
    // emit bare `?TODO` leaves so the skeleton is guaranteed to pass Bend2's checker.
    const fallbackTree = replaceTypedHolesWithBareTodo(tree);
    source = `${header}\n${renderNode(fallbackTree, '  ').join('\n')}`;
    checkedBody = parseAndCheckSingleDef(book, defName, def, source);
  }

  return {
    def: {
      name: Bend.name_key(defName),
      kind: def.l === true ? 'law' : 'lemma',
      source,
      leaves: countLeaves(tree),
    },
    checkedBody,
  };
}

function importedOrigin(tld: Bend.Def): string | null {
  if (tld.b === true) return 'Base';
  const mod = tld.m ?? '';
  return mod.length > 0 ? mod : null;
}

/**
 * Generates proof skeletons for unfilled or single-hole laws and proof lemmas in a checked book.
 * Never overwrites an existing non-hole proof (returns such names in `skipped`).
 */
export function generateSkeletons(book: Bend.Book, options: SkeletonOptions = {}): SkeletonResult {
  const requested = options.laws;
  const candidateKeys: string[] = [];

  if (requested !== undefined && requested.length > 0) {
    const seen = new Set<string>();
    for (const rawName of requested) {
      if (seen.has(rawName)) continue;
      seen.add(rawName);
      const tld = book.tlds[rawName];
      if (tld === undefined || tld.$ !== 'Def') {
        throw new Error(`bend-emit refuses: ${rawName} is not a def or law in this book`);
      }
      const origin = importedOrigin(tld);
      if (origin !== null) {
        throw new Error(
          `bend-emit refuses: ${rawName} is defined in imported book ${origin}; run skeleton on that book`,
        );
      }
      if (!isProofDef(book, tld)) {
        throw new Error(`bend-emit refuses: ${rawName} is not a law or proof lemma`);
      }
      candidateKeys.push(rawName);
    }
  } else {
    const seen = new Set<string>();
    for (const k of book.order) {
      if (seen.has(k)) continue;
      seen.add(k);
      const tld = book.tlds[k];
      if (tld === undefined || tld.$ !== 'Def') continue;
      if (importedOrigin(tld) !== null) continue;
      if (isProofDef(book, tld)) candidateKeys.push(k);
    }
  }

  const eligible: string[] = [];
  const skipped: string[] = [];
  for (const k of candidateKeys) {
    const tld = book.tlds[k];
    if (tld === undefined || tld.$ !== 'Def') continue;
    if (tld.v === null || singleHoleTarget(tld.v) !== null) {
      eligible.push(k);
    } else {
      skipped.push(Bend.name_key(k));
    }
  }

  const recAdtCache = new Map<string, boolean>();
  const generatedMap = new Map<string, SkeletonDef>();
  const checkedBodies = new Map<string, L>();
  for (const k of eligible) {
    const tld = book.tlds[k];
    if (tld === undefined || tld.$ !== 'Def') continue;
    const { def, checkedBody } = generateOneSkeleton(book, k, tld, recAdtCache);
    generatedMap.set(k, def);
    checkedBodies.set(k, checkedBody);
  }

  const orderedKeys = topoOrderDefs(book, eligible, checkedBodies);
  const defs: SkeletonDef[] = [];
  for (const k of orderedKeys) {
    const d = generatedMap.get(k);
    if (d !== undefined) defs.push(d);
  }

  return {
    defs,
    skipped,
    source: defs.map((d) => d.source).join('\n\n'),
  };
}
