import * as Bend from '../../vendor/bend2/bend.js';
import { adtFamilyKey, collectBlockingOpenVars, isRecursiveAdt, tryBuildRecursiveCall } from './blocking-analysis.js';
import { asIsTrueTerm, freshLocalName, showGoalType, unitOrEmptyKind } from './proof-status.js';
import type { BuildEnv, CtxEntry, H, OpenVar, SkelArm, SkeletonLeafCounts, SkelNode } from './types.js';

interface ProbedTel {
  readonly allEntries: readonly CtxEntry[];
  readonly goal: H;
  readonly fullLhsT: H;
  readonly bnd: readonly string[];
  readonly endDepth: number;
}

function probeTelescope(
  tel0: H,
  openVars: readonly OpenVar[],
  closedEntries: readonly CtxEntry[],
  lhsT0: H,
  lhsN0: number,
): ProbedTel {
  const allEntries: CtxEntry[] = [...closedEntries];
  const bnd: string[] = closedEntries.map((e) => e.name);
  let tel = Bend.term_force(tel0);
  let lhsT = lhsT0;
  let lhsN = lhsN0;
  let d = closedEntries.length;

  for (const ov of openVars) {
    if (tel.$ !== 'All') break;
    const x: H = Bend.Var(ov.name, d);
    allEntries.push({ name: ov.name, depth: d, quant: tel.q, ty: tel.A });
    bnd.push(ov.name);
    if (lhsN > 0) {
      lhsT = Bend.term_apply(lhsT, x);
      lhsN--;
    }
    tel = Bend.term_force(tel.B(x));
    d++;
  }

  return { allEntries, goal: tel, fullLhsT: lhsT, bnd, endDepth: d };
}

export function buildSkeletonNode(
  env: BuildEnv,
  tel0: H,
  openVars: readonly OpenVar[],
  closedEntries: readonly CtxEntry[],
  usedNames: ReadonlySet<string>,
  lhsT0: H,
  lhsN0: number,
  splitDepth: number,
  hasSplitRec: boolean,
): SkelNode {
  const probed = probeTelescope(tel0, openVars, closedEntries, lhsT0, lhsN0);
  const goalForced = Bend.term_force(probed.goal);
  const goalWnf = Bend.term_wnf(env.book, goalForced);

  // 1. Check reflexivity / Unit{} discharge
  if (goalWnf.$ === 'Eql' && Bend.term_compare('EQ', env.book, goalWnf.a, goalWnf.b, probed.endDepth)) {
    return { k: 'leaf', kind: 'refl', code: '{==}' };
  }
  if (unitOrEmptyKind(goalWnf) === 'Unit') {
    return { k: 'leaf', kind: 'refl', code: 'Unit{}' };
  }

  // 2. Check for an Empty hypothesis in context (e.g. IsTrue(False{}))
  for (const entry of probed.allEntries) {
    if (entry.quant.$ === 'None') continue;
    const entryWnf = Bend.term_wnf(env.book, entry.ty);
    if (unitOrEmptyKind(entryWnf) === 'Empty') {
      const goalStr = showGoalType(env.book, goalForced, probed.bnd);
      return { k: 'leaf', kind: 'absurd', code: `Empty.absurd(${goalStr}, ${entry.name})` };
    }
  }

  // 3. Check for an exact assumption hypothesis in context
  for (const entry of probed.allEntries) {
    if (entry.quant.$ === 'None') continue;
    if (Bend.term_compare('LE', env.book, entry.ty, goalForced, probed.endDepth)) {
      return { k: 'leaf', kind: 'assumption', code: entry.name };
    }
  }

  // 4. Check for a direct structurally-decreasing recursive call
  const recCall = tryBuildRecursiveCall(
    env,
    goalForced,
    probed.fullLhsT,
    probed.allEntries,
    probed.bnd,
    probed.endDepth,
  );
  if (recCall !== null) {
    return { k: 'leaf', kind: 'recursive', code: recCall };
  }

  // 5. Find blocking open variables in the goal (and if none, in hypotheses)
  if (splitDepth < 6 && env.nodeBudget > 0 && openVars.length > 0) {
    // Re-index openVars by their probed depth (closedEntries.length + j)
    const openByDepth = new Map<number, OpenVar>();
    const openIdxByDepth = new Map<number, number>();
    for (let j = 0; j < openVars.length; j++) {
      const ov = openVars[j];
      const entry = probed.allEntries[closedEntries.length + j];
      if (ov === undefined || entry === undefined) continue;
      openByDepth.set(entry.depth, { ...ov, depth: entry.depth, quant: entry.quant, ty: entry.ty });
      openIdxByDepth.set(entry.depth, j);
    }

    const blocking = new Map<number, boolean>();
    const visiting = new Set<string>();
    const pred = asIsTrueTerm(env.book, goalForced);
    if (pred !== null) {
      collectBlockingOpenVars(env.book, pred, openByDepth, hasSplitRec, env.recAdtCache, blocking, visiting);
    } else {
      collectBlockingOpenVars(env.book, goalWnf, openByDepth, hasSplitRec, env.recAdtCache, blocking, visiting);
    }

    if (blocking.size === 0) {
      for (const entry of probed.allEntries) {
        if (entry.quant.$ === 'None') continue;
        const hPred = asIsTrueTerm(env.book, entry.ty);
        if (hPred !== null) {
          collectBlockingOpenVars(env.book, hPred, openByDepth, hasSplitRec, env.recAdtCache, blocking, visiting);
        } else {
          const hWnf = Bend.term_wnf(env.book, entry.ty);
          if (hWnf.$ === 'Eql') {
            collectBlockingOpenVars(env.book, hWnf, openByDepth, hasSplitRec, env.recAdtCache, blocking, visiting);
          }
        }
      }
    }

    if (blocking.size > 0) {
      // Pick the earliest blocking binder in `openVars` order (required by Bend2's match_flatten)
      let bestIdx = -1;
      let bestStepped = false;
      for (const [d, stepped] of blocking) {
        const idx = openIdxByDepth.get(d);
        if (idx !== undefined && (bestIdx < 0 || idx < bestIdx)) {
          bestIdx = idx;
          bestStepped = stepped;
        }
      }

      if (bestIdx >= 0) {
        // Advance telescope past openVars[0..bestIdx-1] (closing them as Lam)
        let curTel = Bend.term_force(tel0);
        let curLhsT = lhsT0;
        let curLhsN = lhsN0;
        const nextClosed: CtxEntry[] = [...closedEntries];
        let d = closedEntries.length;
        for (let m = 0; m < bestIdx; m++) {
          const ov = openVars[m];
          if (ov === undefined || curTel.$ !== 'All') break;
          const x: H = Bend.Var(ov.name, d);
          nextClosed.push({ name: ov.name, depth: d, quant: curTel.q, ty: curTel.A });
          if (curLhsN > 0) {
            curLhsT = Bend.term_apply(curLhsT, x);
            curLhsN--;
          }
          curTel = Bend.term_force(curTel.B(x));
          d++;
        }

        const targetVar = openVars[bestIdx];
        if (targetVar !== undefined && curTel.$ === 'All') {
          const scrutTyWnf = Bend.term_wnf(env.book, curTel.A);
          if (scrutTyWnf.$ === 'ADT') {
            const adt = Bend.book_adt(env.book, scrutTyWnf, Bend.ctx_nil(), env.defName);
            if (adt.c.length > 0 && adt.c.length <= env.nodeBudget) {
              env.nodeBudget -= adt.c.length;
              const tailOpen = openVars.slice(bestIdx + 1);
              const scrutAll = curTel;
              const nextHasSplitRec = hasSplitRec || isRecursiveAdt(env.book, scrutTyWnf.k, env.recAdtCache);
              const arms: SkelArm[] = [];

              for (const ctr of adt.c) {
                const filledTel = Bend.tele_fill(env.book, ctr.T, scrutTyWnf.x, Bend.ctx_nil(), env.defName);
                const armUsed = new Set(usedNames);
                const fieldVars: OpenVar[] = [];
                const fieldNames: string[] = [];

                // Eagerly inspect constructor fields so `fieldVars` and `fieldNames` are complete
                // before descending into the arm (the HOAS telescope below is lazy).
                let scanTel = filledTel;
                for (let fi = 0; fi < ctr.n; fi++) {
                  const cAll = Bend.tele_head(env.book, scanTel, Bend.ctx_nil(), env.defName);
                  const cDem: Bend.Quant =
                    cAll.q.$ === 'None' ? Bend.None() : cAll.q.$ === 'Lone' ? scrutAll.q : Bend.Many();
                  const fname = freshLocalName(cAll.k, armUsed, env.book);
                  armUsed.add(fname);
                  fieldNames.push(fname);
                  const fAdt = adtFamilyKey(env.book, cAll.A);
                  const isRecField = fAdt !== null && fAdt === scrutTyWnf.k;
                  fieldVars.push({
                    name: fname,
                    depth: 0, // assigned during probeTelescope
                    quant: cDem,
                    ty: cAll.A,
                    recDepth: isRecField ? targetVar.recDepth + 1 : 0,
                  });
                  scanTel = cAll.B(Bend.Var(fname, nextClosed.length + fi));
                }

                // Pure HOAS arm telescope mirroring Bend2's `term_check_mat_goal`
                const buildArmTel = (ctel: H, fi: number, xs: H[]): H => {
                  if (fi === ctr.n) {
                    return scrutAll.B(Bend.Ctr(ctr.k, xs));
                  }
                  const cAll = Bend.tele_head(env.book, ctel, Bend.ctx_nil(), env.defName);
                  const fv = fieldVars[fi];
                  const cDem: Bend.Quant =
                    fv?.quant ?? (cAll.q.$ === 'None' ? Bend.None() : cAll.q.$ === 'Lone' ? scrutAll.q : Bend.Many());
                  const fname = fv?.name ?? cAll.k;
                  return Bend.All(cDem, fname, 0, cAll.A, (x: H) => buildArmTel(cAll.B(x), fi + 1, [...xs, x]));
                };

                const armTel = buildArmTel(filledTel, 0, []);
                const armLhsT = curLhsN > 0 ? Bend.lhs_ext(curLhsT, ctr.k, ctr.n) : curLhsT;
                const armLhsN = curLhsN > 0 ? curLhsN - 1 + ctr.n : curLhsN;
                const armOpenVars: OpenVar[] = [...fieldVars, ...tailOpen];

                const armBody = buildSkeletonNode(
                  env,
                  armTel,
                  armOpenVars,
                  nextClosed,
                  armUsed,
                  armLhsT,
                  armLhsN,
                  splitDepth + 1,
                  nextHasSplitRec,
                );
                arms.push({ ctorName: ctr.k, fieldNames, body: armBody });
              }

              const matchNode: SkelNode = {
                k: 'match',
                scrutName: targetVar.name,
                adtName: scrutTyWnf.k,
                arms,
              };
              // Prune secondary multi-way helper splits where every single arm is an unsolved hole
              // (zero closed leaves), while keeping direct subject-arm splits (e.g. `match a b:`).
              if (splitDepth >= 1 && !bestStepped && arms.length > 1) {
                const counts = countLeaves(matchNode);
                if (counts.holes === counts.total) {
                  const goalStr = showGoalType(env.book, goalForced, probed.bnd);
                  return { k: 'leaf', kind: 'hole', code: `{?TODO : ${goalStr}}` };
                }
              }
              return matchNode;
            }
          }
        }
      }
    }
  }

  // 6. Unsolved leaf: emit typed hole naming the remaining goal
  const goalStr = showGoalType(env.book, goalForced, probed.bnd);
  return { k: 'leaf', kind: 'hole', code: `{?TODO : ${goalStr}}` };
}

export function countLeaves(node: SkelNode): SkeletonLeafCounts {
  if (node.k === 'leaf') {
    return {
      total: 1,
      refl: node.kind === 'refl' ? 1 : 0,
      recursive: node.kind === 'recursive' ? 1 : 0,
      absurd: node.kind === 'absurd' ? 1 : 0,
      assumption: node.kind === 'assumption' ? 1 : 0,
      holes: node.kind === 'hole' ? 1 : 0,
    };
  }
  let total = 0;
  let refl = 0;
  let recursive = 0;
  let absurd = 0;
  let assumption = 0;
  let holes = 0;
  for (const arm of node.arms) {
    const c = countLeaves(arm.body);
    total += c.total;
    refl += c.refl;
    recursive += c.recursive;
    absurd += c.absurd;
    assumption += c.assumption;
    holes += c.holes;
  }
  return { total, refl, recursive, absurd, assumption, holes };
}

export function replaceTypedHolesWithBareTodo(node: SkelNode): SkelNode {
  if (node.k === 'leaf') {
    if (node.kind === 'hole') return { k: 'leaf', kind: 'hole', code: '?TODO' };
    return node;
  }
  return {
    ...node,
    arms: node.arms.map((a) => ({ ...a, body: replaceTypedHolesWithBareTodo(a.body) })),
  };
}
