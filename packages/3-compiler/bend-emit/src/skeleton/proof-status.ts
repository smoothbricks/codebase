import * as Bend from '../../vendor/bend2/bend.js';
import type { H, L } from './types.js';

function ltermHasHole(book: Bend.Book, term: L, visited: Set<string>): boolean {
  switch (term.$) {
    case 'Hol':
      return true;
    case 'Ann':
      // Types are dead; only the proof term itself can introduce a live hole.
      return ltermHasHole(book, term.x, visited);
    case 'Ref': {
      const k = term.k;
      const tld = book.tlds[k];
      if (tld === undefined || tld.$ !== 'Def' || tld.b === true || tld.i !== undefined) {
        return false;
      }
      if (tld.v === null) return true;
      if (visited.has(k)) return false;
      visited.add(k);
      const body = tld.e ?? Bend.term_lower(tld.v, 0);
      return ltermHasHole(book, body, visited);
    }
    case 'Lam':
      return ltermHasHole(book, term.f, visited);
    case 'Let':
      return term.v.some((v) => ltermHasHole(book, v, visited)) || ltermHasHole(book, term.f, visited);
    case 'App':
      return ltermHasHole(book, term.f, visited) || ltermHasHole(book, term.x, visited);
    case 'Ctr':
      return term.x.some((x) => ltermHasHole(book, x, visited));
    case 'Mat':
      return ltermHasHole(book, term.h, visited) || ltermHasHole(book, term.m, visited);
    case 'Rwt':
      // Motive `p` is dead; evidence `e` and continuation `f` are live.
      return ltermHasHole(book, term.e, visited) || ltermHasHole(book, term.f, visited);
    case 'Sub':
      return ltermHasHole(book, term.f, visited);
    case 'Var':
    case 'Typ':
    case 'Qnt':
    case 'Qua':
    case 'Min':
    case 'All':
    case 'ADT':
    case 'Lit':
    case 'Efq':
    case 'Eql':
    case 'Rfl':
      return false;
  }
}

/**
 * Returns true iff `k` is a defined `Def` whose checked proof body contains no `Hol`
 * directly or in any user proof def it reaches.
 */
export function defIsProven(book: Bend.Book, k: string): boolean {
  const t = book.tlds[k];
  if (t === undefined || t.$ !== 'Def' || t.v === null) return false;
  const visited = new Set<string>([k]);
  const body = t.e ?? Bend.term_lower(t.v, 0);
  return !ltermHasHole(book, body, visited);
}

/** Returns true iff `v` is a lambda spine whose body is a single hole (`?TODO` or `{?TODO : T}`). */
export function singleHoleTarget(v: H): Extract<H, { $: 'Hol' }> | null {
  let cur = Bend.term_force(v);
  let d = 0;
  while (cur.$ === 'Lam') {
    cur = Bend.term_force(cur.f(Bend.Var(cur.k, d++)));
  }
  while (cur.$ === 'Ann') {
    cur = Bend.term_force(cur.x);
  }
  return cur.$ === 'Hol' ? cur : null;
}

export function unitOrEmptyKind(t0: H): 'Unit' | 'Empty' | null {
  const t = Bend.term_force(t0);
  if ((t.$ === 'ADT' || t.$ === 'Ref') && (t.k === 'Unit' || t.k === 'Empty')) return t.k;
  return null;
}

export function asIsTrueTerm(book: Bend.Book, t0: H): H | null {
  const t = Bend.term_force(t0);
  if (t.$ !== 'App') return null;
  const [head, args] = Bend.term_unapply(t);
  const h = Bend.term_force(head);
  if (h.$ !== 'Ref' || args.length !== 1 || args[0] === undefined) return null;
  const def = book.tlds[h.k];
  if (def === undefined || def.$ !== 'Def') return null;
  const bare = h.k.includes(':') ? h.k.slice(h.k.indexOf(':') + 1) : h.k;
  if (def.v !== null) {
    const onTrue = Bend.term_wnf(book, Bend.App(Bend.Ref(h.k), Bend.Ctr('True', [])));
    const onFalse = Bend.term_wnf(book, Bend.App(Bend.Ref(h.k), Bend.Ctr('False', [])));
    if (unitOrEmptyKind(onTrue) === 'Unit' && unitOrEmptyKind(onFalse) === 'Empty') return args[0];
    return null;
  }
  if (bare === 'IsTrue') return args[0];
  return null;
}

export function isProofDef(book: Bend.Book, t: Bend.Def): boolean {
  if (t.b === true || t.i !== undefined) return false;
  let cur = Bend.term_force(t.T);
  let d = 0;
  while (cur.$ === 'All') {
    cur = Bend.term_force(cur.B(Bend.Var(cur.k, d++)));
  }
  const forced = Bend.term_force(cur);
  if (forced.$ === 'Typ') return false;
  if (t.l === true) return true;
  if (forced.$ === 'Eql' || asIsTrueTerm(book, forced) !== null) return true;
  const wnf = Bend.term_wnf(book, forced);
  return wnf.$ === 'Eql' || unitOrEmptyKind(wnf) !== null;
}

// ---- dependency collection & topological ordering --------------------------

export function collectTermRefs(term: L, out: Set<string>): void {
  switch (term.$) {
    case 'Ref':
      out.add(term.k);
      return;
    case 'Typ':
      collectTermRefs(term.g, out);
      return;
    case 'Min':
      collectTermRefs(term.a, out);
      collectTermRefs(term.b, out);
      return;
    case 'All':
      collectTermRefs(term.A, out);
      collectTermRefs(term.B, out);
      return;
    case 'Lam':
      collectTermRefs(term.f, out);
      return;
    case 'Let':
      for (const v of term.v) collectTermRefs(v, out);
      collectTermRefs(term.f, out);
      return;
    case 'App':
      collectTermRefs(term.f, out);
      collectTermRefs(term.x, out);
      return;
    case 'ADT':
      for (const x of term.x) collectTermRefs(x, out);
      return;
    case 'Ctr':
      for (const x of term.x) collectTermRefs(x, out);
      return;
    case 'Mat':
      collectTermRefs(term.h, out);
      collectTermRefs(term.m, out);
      return;
    case 'Eql':
      collectTermRefs(term.a, out);
      collectTermRefs(term.b, out);
      collectTermRefs(term.T, out);
      return;
    case 'Rwt':
      collectTermRefs(term.e, out);
      collectTermRefs(term.p, out);
      collectTermRefs(term.f, out);
      return;
    case 'Ann':
      collectTermRefs(term.x, out);
      collectTermRefs(term.T, out);
      return;
    case 'Sub':
      collectTermRefs(term.f, out);
      return;
    case 'Var':
    case 'Qnt':
    case 'Qua':
    case 'Lit':
    case 'Efq':
    case 'Rfl':
    case 'Hol':
      return;
  }
}

export function topoOrderDefs(
  book: Bend.Book,
  selected: readonly string[],
  generatedBodies: ReadonlyMap<string, L>,
): string[] {
  const selectedSet = new Set(selected);
  // Book declaration order as deterministic tie-breaker
  const declRank = new Map<string, number>();
  for (let i = 0; i < book.order.length; i++) {
    const k = book.order[i];
    if (k !== undefined && !declRank.has(k)) declRank.set(k, i);
  }
  const baseOrder = [...selected].sort((a, b) => (declRank.get(a) ?? 0) - (declRank.get(b) ?? 0));

  const deps = new Map<string, string[]>();
  for (const k of baseOrder) {
    const refs = new Set<string>();
    const tld = book.tlds[k];
    if (tld !== undefined && tld.$ === 'Def') {
      collectTermRefs(Bend.term_lower(tld.T, 0), refs);
    }
    const gen = generatedBodies.get(k);
    if (gen !== undefined) collectTermRefs(gen, refs);
    const direct = [...refs]
      .filter((r) => r !== k && selectedSet.has(r))
      .sort((a, b) => (declRank.get(a) ?? 0) - (declRank.get(b) ?? 0));
    deps.set(k, direct);
  }

  const out: string[] = [];
  const state = new Map<string, 'visiting' | 'done'>();
  const visit = (k: string, stack: string[]): void => {
    const st = state.get(k);
    if (st === 'done') return;
    if (st === 'visiting') {
      const cycle = [...stack.slice(stack.indexOf(k)), k].join(' -> ');
      throw new Error(`bend-emit refuses: mutual dependency cycle among proof defs: ${cycle}`);
    }
    state.set(k, 'visiting');
    stack.push(k);
    for (const d of deps.get(k) ?? []) {
      visit(d, stack);
    }
    stack.pop();
    state.set(k, 'done');
    out.push(k);
  };
  for (const k of baseOrder) visit(k, []);
  return out;
}

export function freshLocalName(base: string, usedNames: ReadonlySet<string>, book: Bend.Book): string {
  const clean = base.replace(/[^A-Za-z0-9_]/g, '_') || 'x';
  const collides = (candidate: string): boolean =>
    usedNames.has(candidate) ||
    book.tlds[candidate] !== undefined ||
    book.ctrs[candidate] !== undefined ||
    candidate === 'match' ||
    candidate === 'case' ||
    candidate === 'def' ||
    candidate === 'law' ||
    candidate === 'type' ||
    candidate === 'for' ||
    candidate === 'import';
  if (!collides(clean)) return clean;
  for (let i = 0; ; i++) {
    const candidate = `${clean}${i}`;
    if (!collides(candidate)) return candidate;
  }
}

export function showHTerm(book: Bend.Book, term: H, bnd: readonly string[], useSnf: boolean): string {
  const lowered = Bend.term_lower(useSnf ? Bend.term_snf(book, term) : term, bnd.length);
  return Bend.term_show(lowered, -1, [...bnd]);
}

export function showGoalType(book: Bend.Book, goal: H, bnd: readonly string[]): string {
  const forced = Bend.term_force(goal);
  const wnf = Bend.term_wnf(book, forced);
  if (wnf.$ === 'Eql') {
    const a = showHTerm(book, wnf.a, bnd, true);
    const b = showHTerm(book, wnf.b, bnd, true);
    const T = showHTerm(book, wnf.T, bnd, false);
    return `{${a} == ${b} : ${T}}`;
  }
  const pred = asIsTrueTerm(book, forced);
  if (pred !== null) {
    const [head] = Bend.term_unapply(forced);
    const headName = head.$ === 'Ref' ? Bend.name_key(head.k) : showHTerm(book, head, bnd, false);
    return `${headName}(${showHTerm(book, pred, bnd, true)})`;
  }
  return showHTerm(book, forced, bnd, false);
}
