// Switch-arm deduplication, nullary singleton-to-scrutinee normalization, stacked cases, and 1-arm ternary collapse.
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
import { tryCollapseStsBoolIfReturn } from './bool-short-circuit.js';

export interface EmittedSwitchArm extends Acyclic {
  readonly label: string;
  readonly body: string;
  readonly projectsScrut: boolean;
  readonly ownSelfToken?: string;
}

export interface FoldSwitchOptions extends Acyclic {
  readonly selfReplacement?: string;
  readonly scrutIdent?: string;
  readonly keepDecl?: { readonly varName: string; readonly declLine: string };
  readonly allowReturnCollapse?: boolean;
}

/** @checkfree */
function dedentFourSpaces(code: string): CheckFree<string> {
  return code
    .split('\n')
    .map((line) => (line.startsWith('    ') ? line.slice(4) : line))
    .join('\n');
}

export function codeProjectsIdent(code: string, ident: string): boolean {
  if (!/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(ident)) return true;
  return new RegExp(`(?<!\\.)\\b${ident}\\.`).test(code);
}

export function codeReadsIdent(code: string, ident: string): boolean {
  if (!/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(ident)) return false;
  return new RegExp(`(?<!\\.)\\b${ident}\\b`).test(code);
}

function replaceExactToken(code: string, token: string, replacement: string): string {
  if (!code.includes(token)) return code;
  if (/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(token)) {
    return code.replace(new RegExp(`(?<!\\.)\\b${token}\\b`, 'g'), replacement);
  }
  return code.split(token).join(replacement);
}

export function emitFoldedSwitch(
  ind: string,
  scrutDisc: string,
  explicitArms: readonly EmittedSwitchArm[],
  defaultArm: { readonly body: string; readonly projectsScrut: boolean; readonly ownSelfToken?: string } | null,
  options?: FoldSwitchOptions,
): string {
  const selfRep = options?.selfReplacement;
  const normOf = (arm: {
    readonly body: string;
    readonly projectsScrut: boolean;
    readonly ownSelfToken?: string;
  }): string =>
    !arm.projectsScrut && selfRep !== undefined && arm.ownSelfToken !== undefined
      ? replaceExactToken(arm.body, arm.ownSelfToken, selfRep)
      : arm.body;

  const explicitNorms = explicitArms.map(normOf);
  const dfltNorm = defaultArm !== null ? normOf(defaultArm) : null;
  const canAbsorbIntoDefault = defaultArm !== null && !defaultArm.projectsScrut;

  let dfltUsesNorm = false;
  const kept: {
    readonly label: string;
    readonly body: string;
    readonly norm: string;
    readonly projectsScrut: boolean;
  }[] = [];
  explicitArms.forEach((a, idx) => {
    const norm = explicitNorms[idx] ?? a.body;
    if (canAbsorbIntoDefault && !a.projectsScrut) {
      if (a.body === defaultArm.body) return;
      if (dfltNorm !== null && norm === dfltNorm) {
        dfltUsesNorm = true;
        return;
      }
    }
    kept.push({ label: a.label, body: a.body, norm, projectsScrut: a.projectsScrut });
  });

  const finalDefaultBody =
    defaultArm !== null ? (dfltUsesNorm && dfltNorm !== null ? dfltNorm : defaultArm.body) : null;
  const keepDecl = options?.keepDecl;
  const withNeededKeep = (bodyOut: string): string =>
    keepDecl !== undefined && codeReadsIdent(bodyOut, keepDecl.varName) ? `${keepDecl.declLine}${bodyOut}` : bodyOut;

  if (kept.length === 0 && finalDefaultBody !== null) {
    let bodyOut = dedentFourSpaces(finalDefaultBody);
    if (keepDecl !== undefined && options?.scrutIdent !== undefined && codeReadsIdent(bodyOut, keepDecl.varName)) {
      bodyOut = replaceExactToken(bodyOut, keepDecl.varName, options.scrutIdent);
    }
    return withNeededKeep(bodyOut);
  }

  const normCounts = new Map<string, number>();
  for (const arm of kept) {
    if (!arm.projectsScrut) {
      normCounts.set(arm.norm, (normCounts.get(arm.norm) ?? 0) + 1);
    }
  }

  const groups: { labels: string[]; body: string; projectsScrut: boolean }[] = [];
  for (const arm of kept) {
    const chosenBody = !arm.projectsScrut && (normCounts.get(arm.norm) ?? 0) >= 2 ? arm.norm : arm.body;
    const existing = !arm.projectsScrut ? groups.find((g) => !g.projectsScrut && g.body === chosenBody) : undefined;
    if (existing !== undefined) {
      existing.labels.push(arm.label);
    } else {
      groups.push({ labels: [arm.label], body: chosenBody, projectsScrut: arm.projectsScrut });
    }
  }

  if (
    options?.allowReturnCollapse === true &&
    groups.length === 1 &&
    groups[0]?.labels.length === 1 &&
    finalDefaultBody !== null
  ) {
    const onlyLabel = groups[0].labels[0] ?? '';
    if (onlyLabel.startsWith('case ')) {
      const caseLit = onlyLabel.slice('case '.length).trim();
      let caseBody = dedentFourSpaces(groups[0].body);
      let dfltBody = dedentFourSpaces(finalDefaultBody);
      if (keepDecl !== undefined && options.scrutIdent !== undefined) {
        caseBody = replaceExactToken(caseBody, keepDecl.varName, options.scrutIdent);
        dfltBody = replaceExactToken(dfltBody, keepDecl.varName, options.scrutIdent);
      }
      const collapsed = tryCollapseStsBoolIfReturn(`${scrutDisc} === ${caseLit}`, caseBody, dfltBody, ind);
      if (collapsed !== null) return collapsed;
    }
  }

  let out = `${ind}switch (${scrutDisc}) {\n`;
  for (const g of groups) {
    for (let i = 0; i < g.labels.length; i++) {
      const lbl = g.labels[i] ?? 'default';
      if (i < g.labels.length - 1) {
        out += `${ind}  ${lbl}:\n`;
      } else {
        out += `${ind}  ${lbl}: {\n${g.body}${ind}  }\n`;
      }
    }
  }
  if (finalDefaultBody !== null) {
    out += `${ind}  default: {\n${finalDefaultBody}${ind}  }\n`;
  }
  out += `${ind}}\n`;
  return withNeededKeep(out);
}
