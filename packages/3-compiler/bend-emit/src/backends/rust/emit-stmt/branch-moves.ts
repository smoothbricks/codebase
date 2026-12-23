// Branch-scoped last-use move-set refinement and match-arm formatting helpers for Rust codegen.
import type { Stmt } from '../../../phases/ir.js';
import { rsCountVarUsesStmt, rsHasLiveRefBorrow, type RsScope, type RsTcoCtx } from '../analysis.js';

/**
 * Narrow `baseMoves` when entering a mutually exclusive branch (`if`/`else` or `match` arm):
 * any owned variable with zero live reference borrows whose remaining occurrence count in
 * `branch` drops to `1` becomes eligible for zero-clone move / Spine-CoW inside `branch`.
 */
export function refineBranchMoveSet(
  branch: Stmt | undefined,
  baseMoves: ReadonlySet<string>,
  scope: RsScope,
  tco: RsTcoCtx | null,
): Set<string> {
  const out = new Set(baseMoves);
  if (branch === undefined || scope.ownedVars.size === 0) return out;
  for (const ov of scope.ownedVars) {
    if (out.has(ov) || scope.refVars.has(ov) || scope.sliceVars.has(ov)) continue;
    if (rsHasLiveRefBorrow(branch, ov, scope.refRoots)) continue;
    const includeUnchanged = tco !== null && scope.loopCarryParams.has(ov);
    if (rsCountVarUsesStmt(branch, ov, tco, includeUnchanged) === 1) {
      out.add(ov);
    }
  }
  return out;
}

export function formatRsMatchArm(ind: string, pat: string, decls: string, renderedBody: string): string {
  if (decls === '') {
    const trimmed = renderedBody.trim();
    if (!trimmed.includes('\n') && (trimmed.startsWith('return ') || trimmed === 'unreachable!()')) {
      return `${ind}  ${pat} => ${trimmed.endsWith(';') ? trimmed.slice(0, -1) : trimmed},\n`;
    }
  }
  return `${ind}  ${pat} => {\n${decls}${renderedBody}${ind}  }\n`;
}
