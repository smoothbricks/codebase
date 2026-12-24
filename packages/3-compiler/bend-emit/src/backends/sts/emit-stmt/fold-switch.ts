// Switch-arm deduplication, stacked non-projecting case labels, and default-arm absorption for STS/TS.
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';

export interface EmittedSwitchArm extends Acyclic {
  readonly label: string;
  readonly body: string;
  readonly projectsScrut: boolean;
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

/** @checkfree */
export function emitFoldedSwitch(
  ind: string,
  scrutDisc: string,
  explicitArms: readonly EmittedSwitchArm[],
  defaultArm: { readonly body: string; readonly projectsScrut: boolean } | null,
  prefixCode = '',
): CheckFree<string> {
  const canAbsorbIntoDefault = defaultArm !== null && !defaultArm.projectsScrut;
  const kept = canAbsorbIntoDefault
    ? explicitArms.filter((a) => a.projectsScrut || a.body !== defaultArm.body)
    : [...explicitArms];

  if (kept.length === 0 && defaultArm !== null && prefixCode === '') {
    return dedentFourSpaces(defaultArm.body);
  }

  const groups: { labels: string[]; body: string; projectsScrut: boolean }[] = [];
  for (const arm of kept) {
    const existing = !arm.projectsScrut ? groups.find((g) => !g.projectsScrut && g.body === arm.body) : undefined;
    if (existing !== undefined) {
      existing.labels.push(arm.label);
    } else {
      groups.push({ labels: [arm.label], body: arm.body, projectsScrut: arm.projectsScrut });
    }
  }

  let out = `${prefixCode}${ind}switch (${scrutDisc}) {\n`;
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
  if (defaultArm !== null) {
    out += `${ind}  default: {\n${defaultArm.body}${ind}  }\n`;
  }
  return `${out}${ind}}\n`;
}
