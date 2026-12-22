import * as Bend from '../../vendor/bend2/bend.js';
import { collectTermRefs, showHTerm } from './proof-status.js';
import type { BuildEnv, CtxEntry, H, L, OpenVar } from './types.js';

export function adtFamilyKey(book: Bend.Book, ty: H): string | null {
  const w = Bend.term_wnf(book, ty);
  return w.$ === 'ADT' ? w.k : null;
}

/**
 * Returns true iff the ADT family `adtKey` is self- or mutually-recursive
 * (its constructor fields reach `adtKey` again).
 */
export function isRecursiveAdt(book: Bend.Book, adtKey: string, cache: Map<string, boolean>): boolean {
  const cached = cache.get(adtKey);
  if (cached !== undefined) return cached;
  const visited = new Set<string>();
  const stack: string[] = [adtKey];
  let result = false;
  while (stack.length > 0 && !result) {
    const cur = stack.pop();
    if (cur === undefined) continue;
    const tld = book.tlds[cur];
    if (tld === undefined || tld.$ !== 'ADT') continue;
    for (const ctr of tld.c) {
      let tel = Bend.term_force(ctr.T);
      for (let i = 0; i < tld.n && tel.$ === 'All'; i++) {
        tel = Bend.term_force(tel.B(Bend.Var('_', i)));
      }
      let d = tld.n;
      while (tel.$ === 'All') {
        const refs = new Set<string>();
        collectTermRefs(Bend.term_lower(tel.A, d), refs);
        for (const r of refs) {
          if (r === adtKey) {
            result = true;
            break;
          }
          if (!visited.has(r) && book.tlds[r]?.$ === 'ADT') {
            visited.add(r);
            stack.push(r);
          }
        }
        if (result) break;
        const collectAdts = (lt: L): void => {
          switch (lt.$) {
            case 'ADT':
              if (lt.k === adtKey) {
                result = true;
              } else if (!visited.has(lt.k) && book.tlds[lt.k]?.$ === 'ADT') {
                visited.add(lt.k);
                stack.push(lt.k);
              }
              for (const x of lt.x) collectAdts(x);
              return;
            case 'All':
              collectAdts(lt.A);
              collectAdts(lt.B);
              return;
            case 'App':
              collectAdts(lt.f);
              collectAdts(lt.x);
              return;
            case 'Lam':
              collectAdts(lt.f);
              return;
            default:
              return;
          }
        };
        collectAdts(Bend.term_lower(tel.A, d));
        if (result) break;
        tel = Bend.term_force(tel.B(Bend.Var(tel.k, d++)));
      }
      if (result) break;
    }
  }
  cache.set(adtKey, result);
  return result;
}

/**
 * Inspects a WNF-reduced term to find open-variable scrutinees blocking computation
 * of defined functions in `book`. Maps blocking depth -> whether found inside a stepped-into arm.
 */
export function collectBlockingOpenVars(
  book: Bend.Book,
  term0: H,
  openByDepth: ReadonlyMap<number, OpenVar>,
  hasSplitRec: boolean,
  recAdtCache: Map<string, boolean>,
  out: Map<number, boolean>,
  visitingFns: Set<string>,
  fuel = 32,
): void {
  if (fuel <= 0) return;
  const t = Bend.term_wnf(book, term0);
  switch (t.$) {
    case 'Ctr': {
      for (const x of t.x) {
        collectBlockingOpenVars(book, x, openByDepth, hasSplitRec, recAdtCache, out, visitingFns, fuel - 1);
      }
      return;
    }
    case 'App':
    case 'Ref': {
      const [head, args] = Bend.term_unapply(t);
      const h = Bend.term_force(head);
      if (h.$ === 'Ref') {
        const tld = book.tlds[h.k];
        if (tld !== undefined && tld.$ === 'Def' && tld.v !== null && !visitingFns.has(h.k)) {
          const nextVisiting = new Set(visitingFns);
          nextVisiting.add(h.k);
          traceDefMat(book, tld.v, args, false, openByDepth, hasSplitRec, recAdtCache, out, nextVisiting, fuel - 1);
          return;
        }
      }
      for (const a of args) {
        collectBlockingOpenVars(book, a, openByDepth, hasSplitRec, recAdtCache, out, new Set<string>(), fuel - 1);
      }
      return;
    }
    case 'Eql': {
      collectBlockingOpenVars(book, t.a, openByDepth, hasSplitRec, recAdtCache, out, visitingFns, fuel - 1);
      collectBlockingOpenVars(book, t.b, openByDepth, hasSplitRec, recAdtCache, out, visitingFns, fuel - 1);
      return;
    }
    case 'Ann': {
      collectBlockingOpenVars(book, t.x, openByDepth, hasSplitRec, recAdtCache, out, visitingFns, fuel - 1);
      return;
    }
    default:
      return;
  }
}

function litToCtr(lit: Extract<H, { $: 'Lit' }>): { k: string; x: H[] } | null {
  if (lit.k === 'Nat') {
    const n = lit.v;
    if (n === 0) return { k: 'Zero', x: [] };
    return { k: 'Succ', x: [Bend.Lit('Nat', n - 1)] };
  }
  return null;
}

function traceDefMat(
  book: Bend.Book,
  body0: H,
  args: readonly H[],
  steppedIntoArm: boolean,
  openByDepth: ReadonlyMap<number, OpenVar>,
  hasSplitRec: boolean,
  recAdtCache: Map<string, boolean>,
  out: Map<number, boolean>,
  visitingFns: Set<string>,
  fuel: number,
): void {
  if (fuel <= 0) return;
  let body = Bend.term_force(body0);
  let idx = 0;
  while (body.$ === 'Lam' && idx < args.length) {
    const arg = args[idx];
    if (arg === undefined) break;
    body = Bend.term_force(body.f(arg));
    idx++;
  }
  const restArgs = args.slice(idx);
  if (body.$ === 'Mat' && restArgs.length > 0) {
    const scrutArg = restArgs[0];
    if (scrutArg === undefined) return;
    const scrut = Bend.term_wnf(book, scrutArg);
    if (scrut.$ === 'Var') {
      const ov = openByDepth.get(scrut.i);
      if (ov !== undefined && ov.quant.$ !== 'None') {
        const fam = adtFamilyKey(book, ov.ty);
        if (fam !== null) {
          const rec = isRecursiveAdt(book, fam, recAdtCache);
          const allowed = rec
            ? (ov.recDepth === 0 && !hasSplitRec) || (steppedIntoArm && ov.recDepth < 3)
            : ov.recDepth === 0;
          if (allowed) {
            out.set(ov.depth, (out.get(ov.depth) ?? false) || steppedIntoArm);
          }
        }
      }
      for (const extra of restArgs.slice(1)) {
        collectBlockingOpenVars(book, extra, openByDepth, hasSplitRec, recAdtCache, out, visitingFns, fuel - 1);
      }
      return;
    }
    if (scrut.$ === 'Ctr' || scrut.$ === 'Lit') {
      const ctr = scrut.$ === 'Ctr' ? { k: scrut.k, x: scrut.x } : litToCtr(scrut);
      if (ctr === null) return;
      let cur: H = body;
      while (cur.$ === 'Mat') {
        if (cur.k === ctr.k) {
          traceDefMat(
            book,
            cur.h,
            [...ctr.x, ...restArgs.slice(1)],
            true,
            openByDepth,
            hasSplitRec,
            recAdtCache,
            out,
            visitingFns,
            fuel - 1,
          );
          return;
        }
        cur = Bend.term_force(cur.m);
      }
      if (cur.$ !== 'Efq') {
        traceDefMat(book, cur, restArgs, true, openByDepth, hasSplitRec, recAdtCache, out, visitingFns, fuel - 1);
      }
      return;
    }
    // Computed scrutinee is a strictly smaller subterm: reset visitingFns so nested calls
    // like `not(not(b))` or `run(ys, run(xs, s))` are chased; also check remaining args.
    collectBlockingOpenVars(book, scrut, openByDepth, hasSplitRec, recAdtCache, out, new Set<string>(), fuel - 1);
    for (const extra of restArgs.slice(1)) {
      collectBlockingOpenVars(book, extra, openByDepth, hasSplitRec, recAdtCache, out, visitingFns, fuel - 1);
    }
    return;
  }
  if (body.$ === 'Efq') return;
  // Reached a non-Mat body expression: apply any remaining args and inspect it.
  let app: H = body;
  for (const a of restArgs) app = Bend.App(app, a);
  collectBlockingOpenVars(book, app, openByDepth, hasSplitRec, recAdtCache, out, visitingFns, fuel - 1);
}

// ---- recursive call synthesis ----------------------------------------------

/**
 * Unifies a goal template (containing original parameter Vars with depths 0..n-1)
 * against the current branch's WNF-reduced goal to discover candidate recursive arguments.
 */
function matchGoalTemplate(
  book: Bend.Book,
  tmpl0: H,
  cur0: H,
  origDepths: ReadonlySet<number>,
  subst: Map<number, H>,
): boolean {
  const tmpl = Bend.term_wnf(book, tmpl0);
  const cur = Bend.term_wnf(book, cur0);
  if (tmpl.$ === 'Var' && origDepths.has(tmpl.i)) {
    const prev = subst.get(tmpl.i);
    if (prev === undefined) {
      subst.set(tmpl.i, cur);
      return true;
    }
    return Bend.term_compare('EQ', book, prev, cur, 1000);
  }
  if (tmpl.$ === 'Var') {
    return cur.$ === 'Var' && tmpl.i === cur.i;
  }
  if (tmpl.$ === 'Ref') {
    return cur.$ === 'Ref' && tmpl.k === cur.k;
  }
  if (tmpl.$ === 'Lit') {
    if (cur.$ === 'Lit') return tmpl.k === cur.k && tmpl.v === cur.v;
    const tc = litToCtr(tmpl);
    if (tc !== null && cur.$ === 'Ctr' && cur.k === tc.k && cur.x.length === tc.x.length) {
      return tc.x.every((x, i) => {
        const cx = cur.x[i];
        return cx !== undefined && matchGoalTemplate(book, x, cx, origDepths, subst);
      });
    }
    return false;
  }
  if (tmpl.$ === 'Ctr') {
    if (cur.$ === 'Lit') {
      const cc = litToCtr(cur);
      if (cc !== null && cc.k === tmpl.k && cc.x.length === tmpl.x.length) {
        return tmpl.x.every((x, i) => {
          const cx = cc.x[i];
          return cx !== undefined && matchGoalTemplate(book, x, cx, origDepths, subst);
        });
      }
      return false;
    }
    if (cur.$ !== 'Ctr' || cur.k !== tmpl.k || cur.x.length !== tmpl.x.length) return false;
    return tmpl.x.every((x, i) => {
      const cx = cur.x[i];
      return cx !== undefined && matchGoalTemplate(book, x, cx, origDepths, subst);
    });
  }
  if (tmpl.$ === 'App') {
    if (cur.$ !== 'App') return false;
    return (
      matchGoalTemplate(book, tmpl.f, cur.f, origDepths, subst) &&
      matchGoalTemplate(book, tmpl.x, cur.x, origDepths, subst)
    );
  }
  if (tmpl.$ === 'Eql') {
    if (cur.$ !== 'Eql') return false;
    return (
      matchGoalTemplate(book, tmpl.a, cur.a, origDepths, subst) &&
      matchGoalTemplate(book, tmpl.b, cur.b, origDepths, subst)
    );
  }
  if (tmpl.$ === 'ADT') {
    if (cur.$ !== 'ADT' || cur.k !== tmpl.k || cur.x.length !== tmpl.x.length) return false;
    return tmpl.x.every((x, i) => {
      const cx = cur.x[i];
      return cx !== undefined && matchGoalTemplate(book, x, cx, origDepths, subst);
    });
  }
  return false;
}

function stripCells(t0: H): H {
  const t = Bend.term_force(t0);
  switch (t.$) {
    case 'Ctr':
      return Bend.Ctr(t.k, t.x.map(stripCells));
    case 'App':
      return Bend.App(stripCells(t.f), stripCells(t.x));
    case 'Ann':
      return stripCells(t.x);
    default:
      return t;
  }
}

function matchLiveHypothesis(
  book: Bend.Book,
  liveEntries: readonly CtxEntry[],
  wantTy: H,
  depth: number,
): CtxEntry | undefined {
  for (let i = 0; i < liveEntries.length; i++) {
    const entry = liveEntries[i];
    if (entry !== undefined && Bend.term_compare('LE', book, entry.ty, wantTy, depth)) return entry;
  }
  return undefined;
}

export function tryBuildRecursiveCall(
  env: BuildEnv,
  goal: H,
  lhsT: H,
  allEntries: readonly CtxEntry[],
  bnd: readonly string[],
  depth: number,
): string | null {
  const origDepths = new Set(env.origParams.map((p) => p.depth));
  const subst = new Map<number, H>();
  if (!matchGoalTemplate(env.book, env.templateGoal, goal, origDepths, subst)) {
    return null;
  }

  // Instantiate def.T left-to-right to fill arguments (including hypothesis parameters from ctx).
  const liveEntries: CtxEntry[] = [];
  const entryByDepth = new Map<number, CtxEntry>();
  for (const e of allEntries) {
    entryByDepth.set(e.depth, e);
    if (e.quant.$ !== 'None') liveEntries.push(e);
  }
  const args: H[] = [];
  let tel = Bend.term_force(env.def.T);
  for (let i = 0; i < env.origParams.length; i++) {
    const param = env.origParams[i];
    if (param === undefined || tel.$ !== 'All') return null;
    let arg = subst.get(param.depth);
    if (arg === undefined) {
      // Try an exact type match from live context entries (handles hypothesis parameters)
      const wantTy = tel.A;
      const found = matchLiveHypothesis(env.book, liveEntries, wantTy, depth);
      if (found !== undefined) {
        arg = Bend.Var(found.name, found.depth);
      } else {
        // Check if original param is still live and unchanged in scope
        const sameDepth = entryByDepth.get(param.depth);
        if (sameDepth !== undefined && Bend.term_compare('LE', env.book, sameDepth.ty, wantTy, depth)) {
          arg = Bend.Var(sameDepth.name, sameDepth.depth);
        } else {
          return null;
        }
      }
    }
    const cleanArg = stripCells(arg);
    args.push(cleanArg);
    tel = Bend.term_force(tel.B(cleanArg));
  }

  // Verify the instantiated return type fits the current goal!
  if (!Bend.term_compare('LE', env.book, tel, goal, depth)) {
    return null;
  }

  // Verify Bend2's left-to-right structural descent rule against lhs.t!
  const cols = Bend.term_unapply(stripCells(lhsT))[1];
  let ord: 'LT' | 'EQ' | 'GT' = 'EQ';
  for (let j = 0; j < cols.length && j < args.length && ord === 'EQ'; j++) {
    const q = env.lhsQs[j];
    const arg = args[j];
    const col = cols[j];
    if (q === undefined || arg === undefined || col === undefined) return null;
    ord = Bend.term_descend(q, arg, col);
  }
  if (ord !== 'LT') return null;

  // Render the call using Bend2's own printer
  const renderedArgs = args.map((a) => showHTerm(env.book, a, bnd, true));
  return `${Bend.name_key(env.defName)}(${renderedArgs.join(', ')})`;
}
