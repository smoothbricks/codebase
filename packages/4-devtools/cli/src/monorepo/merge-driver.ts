import { spawnSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import typia from 'typia';

export const MERGE_DRIVER_KINDS = ['cargo-toml', 'json-manifest', 'barrel-index'] as const;
export type MergeDriverKind = (typeof MERGE_DRIVER_KINDS)[number];

export function isMergeDriverKind(value: string): value is MergeDriverKind {
  return value === 'cargo-toml' || value === 'json-manifest' || value === 'barrel-index';
}

export type StructuralMergeResult =
  | { readonly kind: 'merged'; readonly text: string }
  | { readonly kind: 'conflict'; readonly reason: string }
  | { readonly kind: 'fallback' };

type StepOutcome<T> =
  | { readonly kind: 'ok'; readonly value: T }
  | { readonly kind: 'conflict'; readonly reason: string }
  | { readonly kind: 'fallback' };

type JsonPrimitive = string | number | boolean | null;
type JsonObject = { [key: string]: JsonValue };
type JsonValue = JsonPrimitive | JsonValue[] | JsonObject;

const parseJsonValue = typia.json.createIsParse<JsonValue>();

function isJsonObject(value: JsonValue): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function deepEqual(left: JsonValue, right: JsonValue): boolean {
  if (left === right) {
    return true;
  }
  if (Array.isArray(left) && Array.isArray(right)) {
    if (left.length !== right.length) {
      return false;
    }
    return left.every((item, index) => {
      const other = right[index];
      return other !== undefined && deepEqual(item, other);
    });
  }
  if (isJsonObject(left) && isJsonObject(right)) {
    const leftKeys = Object.keys(left);
    const rightKeys = Object.keys(right);
    if (leftKeys.length !== rightKeys.length) {
      return false;
    }
    return leftKeys.every((key) => {
      if (!Object.hasOwn(right, key)) {
        return false;
      }
      const leftVal = left[key];
      const rightVal = right[key];
      return leftVal !== undefined && rightVal !== undefined && deepEqual(leftVal, rightVal);
    });
  }
  return false;
}

function arrayElementKey(value: JsonValue): string | null {
  if (value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
    return `p:${JSON.stringify(value)}`;
  }
  if (isJsonObject(value) && typeof value.path === 'string') {
    return `path:${value.path}`;
  }
  return null;
}

function indexUniqueArray(values: readonly JsonValue[]): Map<string, JsonValue> | null {
  const result = new Map<string, JsonValue>();
  for (const value of values) {
    const key = arrayElementKey(value);
    if (key === null || result.has(key)) {
      return null;
    }
    result.set(key, value);
  }
  return result;
}

function mergeJsonArrays(
  base: readonly JsonValue[],
  ours: readonly JsonValue[],
  theirs: readonly JsonValue[],
  path: string,
): StepOutcome<JsonValue[]> {
  const baseMap = indexUniqueArray(base);
  const oursMap = indexUniqueArray(ours);
  const theirsMap = indexUniqueArray(theirs);
  if (baseMap === null || oursMap === null || theirsMap === null) {
    return { kind: 'fallback' };
  }

  const orderedKeys: string[] = [];
  const seen = new Set<string>();
  const addKey = (key: string): void => {
    if (!seen.has(key)) {
      seen.add(key);
      orderedKeys.push(key);
    }
  };
  for (const key of oursMap.keys()) addKey(key);
  for (const key of theirsMap.keys()) addKey(key);

  const merged: JsonValue[] = [];
  for (const key of orderedKeys) {
    const bVal = baseMap.get(key);
    const oVal = oursMap.get(key);
    const tVal = theirsMap.get(key);

    if (oVal !== undefined && tVal !== undefined) {
      if (bVal !== undefined) {
        const outcome = mergeJsonValue(bVal, oVal, tVal, `${path}[${key}]`);
        if (outcome.kind !== 'ok') return outcome;
        merged.push(outcome.value);
      } else if (deepEqual(oVal, tVal)) {
        merged.push(oVal);
      } else {
        return { kind: 'conflict', reason: `divergent additions at ${path}[${key}]` };
      }
      continue;
    }

    if (oVal !== undefined && tVal === undefined) {
      if (bVal === undefined) {
        merged.push(oVal);
      } else if (deepEqual(oVal, bVal)) {
        // Deleted in theirs, unchanged in ours -> delete.
      } else {
        return { kind: 'conflict', reason: `edit vs delete at ${path}[${key}]` };
      }
      continue;
    }

    if (oVal === undefined && tVal !== undefined) {
      if (bVal === undefined) {
        merged.push(tVal);
      } else if (deepEqual(tVal, bVal)) {
        // Deleted in ours, unchanged in theirs -> delete.
      } else {
        return { kind: 'conflict', reason: `delete vs edit at ${path}[${key}]` };
      }
    }
  }

  return { kind: 'ok', value: merged };
}

function isSortedStrings(keys: readonly string[]): boolean {
  for (let index = 1; index < keys.length; index++) {
    const prev = keys[index - 1];
    const curr = keys[index];
    if (prev !== undefined && curr !== undefined && prev > curr) {
      return false;
    }
  }
  return true;
}

const SORTED_OBJECT_KEYS = new Set([
  'dependencies',
  'devDependencies',
  'peerDependencies',
  'optionalDependencies',
  'overrides',
  'patchedDependencies',
  'catalog',
  'scripts',
]);

function mergeJsonObjects(
  base: JsonObject,
  ours: JsonObject,
  theirs: JsonObject,
  path: string,
  parentKey?: string,
): StepOutcome<JsonObject> {
  const keys: string[] = [];
  const seen = new Set<string>();
  const addKey = (key: string): void => {
    if (!seen.has(key)) {
      seen.add(key);
      keys.push(key);
    }
  };
  for (const key of Object.keys(ours)) addKey(key);
  for (const key of Object.keys(theirs)) addKey(key);

  const shouldSort =
    parentKey !== undefined &&
    SORTED_OBJECT_KEYS.has(parentKey) &&
    isSortedStrings(Object.keys(ours)) &&
    isSortedStrings(Object.keys(theirs));
  if (shouldSort) {
    keys.sort();
  }

  const merged: JsonObject = {};
  for (const key of keys) {
    const keyPath = path === '' ? key : `${path}.${key}`;
    const inBase = Object.hasOwn(base, key);
    const inOurs = Object.hasOwn(ours, key);
    const inTheirs = Object.hasOwn(theirs, key);
    const bVal = base[key];
    const oVal = ours[key];
    const tVal = theirs[key];

    if (inOurs && inTheirs && oVal !== undefined && tVal !== undefined) {
      if (inBase && bVal !== undefined) {
        const outcome = mergeJsonValue(bVal, oVal, tVal, keyPath, key);
        if (outcome.kind !== 'ok') return outcome;
        merged[key] = outcome.value;
      } else if (deepEqual(oVal, tVal)) {
        merged[key] = oVal;
      } else if (isJsonObject(oVal) && isJsonObject(tVal)) {
        const outcome = mergeJsonObjects({}, oVal, tVal, keyPath, key);
        if (outcome.kind !== 'ok') return outcome;
        merged[key] = outcome.value;
      } else {
        return { kind: 'conflict', reason: `divergent additions for key "${keyPath}"` };
      }
      continue;
    }

    if (inOurs && !inTheirs && oVal !== undefined) {
      if (!inBase) {
        merged[key] = oVal;
      } else if (bVal !== undefined && deepEqual(oVal, bVal)) {
        // Deleted in theirs.
      } else {
        return { kind: 'conflict', reason: `edit vs delete for key "${keyPath}"` };
      }
      continue;
    }

    if (!inOurs && inTheirs && tVal !== undefined) {
      if (!inBase) {
        merged[key] = tVal;
      } else if (bVal !== undefined && deepEqual(tVal, bVal)) {
        // Deleted in ours.
      } else {
        return { kind: 'conflict', reason: `delete vs edit for key "${keyPath}"` };
      }
    }
  }
  return { kind: 'ok', value: merged };
}

function mergeJsonValue(
  base: JsonValue,
  ours: JsonValue,
  theirs: JsonValue,
  path: string,
  parentKey?: string,
): StepOutcome<JsonValue> {
  if (deepEqual(ours, theirs)) {
    return { kind: 'ok', value: ours };
  }
  if (deepEqual(ours, base)) {
    return { kind: 'ok', value: theirs };
  }
  if (deepEqual(theirs, base)) {
    return { kind: 'ok', value: ours };
  }
  if (isJsonObject(base) && isJsonObject(ours) && isJsonObject(theirs)) {
    return mergeJsonObjects(base, ours, theirs, path, parentKey);
  }
  if (Array.isArray(base) && Array.isArray(ours) && Array.isArray(theirs)) {
    return mergeJsonArrays(base, ours, theirs, path);
  }
  return { kind: 'conflict', reason: `divergent values at "${path || '<root>'}"` };
}

function detectIndent(text: string): string {
  const match = /^\s*\{\r?\n([ \t]+)"/m.exec(text);
  return match?.[1] ?? '  ';
}

/**
 * Structural 3-way merge for strict JSON manifests (`package.json`, `tsconfig*.json`).
 * Returns `'fallback'` for JSONC or non-keyable arrays so `git merge-file` handles them,
 * and `'conflict'` on true semantic conflicts (which `runMergeDriver` never lets exit 0).
 */
export function mergeJsonManifestText(base: string, ours: string, theirs: string): StructuralMergeResult {
  if (ours === theirs) {
    return { kind: 'merged', text: ours };
  }
  if (ours === base) {
    return { kind: 'merged', text: theirs };
  }
  if (theirs === base) {
    return { kind: 'merged', text: ours };
  }
  let baseVal: JsonValue | null;
  let oursVal: JsonValue | null;
  let theirsVal: JsonValue | null;
  try {
    baseVal = parseJsonValue(base);
    oursVal = parseJsonValue(ours);
    theirsVal = parseJsonValue(theirs);
  } catch {
    return { kind: 'fallback' };
  }
  if (baseVal === null || oursVal === null || theirsVal === null) {
    return { kind: 'fallback' };
  }
  const outcome = mergeJsonValue(baseVal, oursVal, theirsVal, '');
  if (outcome.kind === 'conflict') {
    return outcome;
  }
  if (outcome.kind === 'fallback') {
    return { kind: 'fallback' };
  }
  const indent = detectIndent(ours);
  const trailingNewline = ours.endsWith('\n') || theirs.endsWith('\n') ? '\n' : '';
  return { kind: 'merged', text: `${JSON.stringify(outcome.value, null, indent)}${trailingNewline}` };
}

interface TomlSection {
  header: string;
  body: string;
}

function splitTomlSections(text: string): TomlSection[] {
  const lines = text.split('\n');
  const sections: TomlSection[] = [];
  let header = '';
  let bodyLines: string[] = [];

  for (const line of lines) {
    if (/^\s*\[[^\]]+\]\s*(#.*)?$/.test(line)) {
      sections.push({ header, body: bodyLines.join('\n') });
      header = line.trim();
      bodyLines = [];
    } else {
      bodyLines.push(line);
    }
  }
  sections.push({ header, body: bodyLines.join('\n') });
  return sections;
}

interface TomlEntry {
  key: string;
  leading: string;
  valueLine: string;
}

function formatTomlEntry(leading: string, valueLine: string): string {
  return leading === '' ? valueLine : `${leading}\n${valueLine}`;
}

function parseTomlKeyEntries(body: string): { entries: Map<string, TomlEntry>; trailing: string } | null {
  const lines = body.split('\n');
  const entries = new Map<string, TomlEntry>();
  let pending: string[] = [];
  let index = 0;

  while (index < lines.length) {
    const line = lines[index] ?? '';
    const trimmed = line.trim();
    if (trimmed === '' || trimmed.startsWith('#')) {
      pending.push(line);
      index++;
      continue;
    }
    const keyMatch = /^([A-Za-z0-9_.-]+|"[^"]+")\s*=/.exec(trimmed);
    if (!keyMatch?.[1]) {
      return null;
    }
    const key = keyMatch[1];
    if (entries.has(key)) {
      return null;
    }
    const valueLines = [line];
    let brackets = countBracketDelta(line);
    while (brackets > 0 && index + 1 < lines.length) {
      index++;
      const nextLine = lines[index] ?? '';
      valueLines.push(nextLine);
      brackets += countBracketDelta(nextLine);
    }
    if (brackets !== 0) {
      return null;
    }
    const valueText = valueLines.join('\n');
    entries.set(key, { key, leading: pending.join('\n'), valueLine: valueText });
    pending = [];
    index++;
  }

  return { entries, trailing: pending.join('\n') };
}

function countBracketDelta(line: string): number {
  let delta = 0;
  let inDouble = false;
  let inSingle = false;
  let escaped = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (escaped) {
      escaped = false;
      continue;
    }
    if (inDouble) {
      if (ch === '\\') escaped = true;
      else if (ch === '"') inDouble = false;
      continue;
    }
    if (inSingle) {
      if (ch === "'") inSingle = false;
      continue;
    }
    if (ch === '#') break;
    if (ch === '"') inDouble = true;
    else if (ch === "'") inSingle = true;
    else if (ch === '[' || ch === '{') delta++;
    else if (ch === ']' || ch === '}') delta--;
  }
  return delta;
}

interface TomlArrayItem {
  readonly key: string;
  readonly line: string;
  /** Line normalized without optional trailing comma after the string literal so comment/indent edits still compare cleanly. */
  readonly canonical: string;
}

function ensureTomlArrayItemTrailingComma(line: string): string {
  const match = /^(\s*"[^"]+")(,?)(\s*(?:#.*)?)$/.exec(line);
  if (!match?.[1]) {
    return line;
  }
  const valuePart = match[1];
  const commaPart = match[2] ?? '';
  const suffixPart = match[3] ?? '';
  if (commaPart.includes(',')) {
    return line;
  }
  return `${valuePart},${suffixPart}`;
}

function parseMultilineStringArray(valueBlock: string): {
  prefix: string;
  items: TomlArrayItem[];
  suffix: string;
} | null {
  const lines = valueBlock.split('\n');
  if (lines.length < 2) {
    return null;
  }
  const first = lines[0];
  const last = lines[lines.length - 1];
  if (first === undefined || last === undefined || !first.trimEnd().endsWith('[') || last.trim() !== ']') {
    return null;
  }
  const items: TomlArrayItem[] = [];
  const seen = new Set<string>();
  for (let i = 1; i < lines.length - 1; i++) {
    const line = lines[i] ?? '';
    const trimmed = line.trim();
    if (trimmed === '' || trimmed.startsWith('#')) {
      return null;
    }
    const strMatch = /^(\s*"([^"]+)")(,?)(\s*(?:#.*)?)$/.exec(line);
    if (!strMatch?.[1] || !strMatch[2]) {
      return null;
    }
    const key = strMatch[2];
    if (seen.has(key)) {
      return null;
    }
    seen.add(key);
    const canonical = `${strMatch[1]}${strMatch[4] ?? ''}`;
    items.push({ key, line, canonical });
  }
  return { prefix: first, items, suffix: last };
}

function mergeTomlStringArray(base: string, ours: string, theirs: string, keyName: string): StepOutcome<string> {
  const bArr = parseMultilineStringArray(base);
  const oArr = parseMultilineStringArray(ours);
  const tArr = parseMultilineStringArray(theirs);
  if (bArr === null || oArr === null || tArr === null) {
    return { kind: 'fallback' };
  }
  const bMap = new Map(bArr.items.map((item) => [item.key, item]));
  const oMap = new Map(oArr.items.map((item) => [item.key, item]));
  const tMap = new Map(tArr.items.map((item) => [item.key, item]));

  const keys: string[] = [];
  const seen = new Set<string>();
  for (const item of oArr.items) {
    seen.add(item.key);
    keys.push(item.key);
  }
  for (const item of tArr.items) {
    if (!seen.has(item.key)) {
      seen.add(item.key);
      keys.push(item.key);
    }
  }

  const mergedLines: string[] = [];
  for (const key of keys) {
    const bItem = bMap.get(key);
    const oItem = oMap.get(key);
    const tItem = tMap.get(key);

    if (oItem !== undefined && tItem !== undefined) {
      if (bItem !== undefined) {
        if (oItem.canonical === tItem.canonical || tItem.canonical === bItem.canonical) {
          mergedLines.push(oItem.line);
        } else if (oItem.canonical === bItem.canonical) {
          mergedLines.push(tItem.line);
        } else {
          return { kind: 'conflict', reason: `divergent edits to ${keyName} array entry "${key}"` };
        }
      } else if (oItem.canonical === tItem.canonical) {
        mergedLines.push(oItem.line);
      } else {
        return { kind: 'conflict', reason: `divergent additions to ${keyName} array entry "${key}"` };
      }
      continue;
    }

    if (oItem !== undefined && tItem === undefined) {
      if (bItem === undefined) {
        mergedLines.push(oItem.line);
      } else if (oItem.canonical === bItem.canonical) {
        // Unchanged in ours, deleted in theirs -> omit.
      } else {
        return { kind: 'conflict', reason: `edit vs delete on ${keyName} array entry "${key}"` };
      }
      continue;
    }

    if (oItem === undefined && tItem !== undefined) {
      if (bItem === undefined) {
        mergedLines.push(tItem.line);
      } else if (tItem.canonical === bItem.canonical) {
        // Deleted in ours, unchanged in theirs -> omit.
      } else {
        return { kind: 'conflict', reason: `delete vs edit on ${keyName} array entry "${key}"` };
      }
    }
  }

  // Every non-final array element must terminate with a comma (preserving trailing `# comment`).
  const formattedLines = mergedLines.map((line, idx) =>
    idx < mergedLines.length - 1 ? ensureTomlArrayItemTrailingComma(line) : line,
  );

  return { kind: 'ok', value: [oArr.prefix, ...formattedLines, oArr.suffix].join('\n') };
}

function mergeTomlSectionBody(base: string, ours: string, theirs: string, sectionHeader: string): StepOutcome<string> {
  if (ours === theirs) return { kind: 'ok', value: ours };
  if (ours === base) return { kind: 'ok', value: theirs };
  if (theirs === base) return { kind: 'ok', value: ours };

  const bParsed = parseTomlKeyEntries(base);
  const oParsed = parseTomlKeyEntries(ours);
  const tParsed = parseTomlKeyEntries(theirs);
  if (bParsed === null || oParsed === null || tParsed === null) {
    return { kind: 'fallback' };
  }

  const keys: string[] = [];
  const seen = new Set<string>();
  for (const key of oParsed.entries.keys()) {
    seen.add(key);
    keys.push(key);
  }
  for (const key of tParsed.entries.keys()) {
    if (!seen.has(key)) {
      seen.add(key);
      keys.push(key);
    }
  }

  const label = sectionHeader === '' ? '<root>' : sectionHeader;
  const blocks: string[] = [];
  for (const key of keys) {
    const bEntry = bParsed.entries.get(key);
    const oEntry = oParsed.entries.get(key);
    const tEntry = tParsed.entries.get(key);

    if (oEntry !== undefined && tEntry !== undefined) {
      let mergedLeading: string;
      if (oEntry.leading === tEntry.leading || (bEntry !== undefined && tEntry.leading === bEntry.leading)) {
        mergedLeading = oEntry.leading;
      } else if (bEntry !== undefined && oEntry.leading === bEntry.leading) {
        mergedLeading = tEntry.leading;
      } else {
        return { kind: 'conflict', reason: `divergent leading comments above ${label} key "${key}"` };
      }

      let mergedValue: string;
      if (oEntry.valueLine === tEntry.valueLine) {
        mergedValue = oEntry.valueLine;
      } else if (bEntry !== undefined && oEntry.valueLine === bEntry.valueLine) {
        mergedValue = tEntry.valueLine;
      } else if (bEntry !== undefined && tEntry.valueLine === bEntry.valueLine) {
        mergedValue = oEntry.valueLine;
      } else if (bEntry !== undefined) {
        const arrayOutcome = mergeTomlStringArray(
          bEntry.valueLine,
          oEntry.valueLine,
          tEntry.valueLine,
          `${label}.${key}`,
        );
        if (arrayOutcome.kind === 'ok') {
          mergedValue = arrayOutcome.value;
        } else if (arrayOutcome.kind === 'conflict') {
          return arrayOutcome;
        } else {
          return { kind: 'conflict', reason: `divergent edits to ${label} key "${key}"` };
        }
      } else {
        return { kind: 'conflict', reason: `divergent additions for ${label} key "${key}"` };
      }

      blocks.push(formatTomlEntry(mergedLeading, mergedValue));
      continue;
    }

    if (oEntry !== undefined && tEntry === undefined) {
      if (bEntry === undefined) {
        blocks.push(formatTomlEntry(oEntry.leading, oEntry.valueLine));
      } else if (oEntry.valueLine === bEntry.valueLine && oEntry.leading === bEntry.leading) {
        // Deleted in theirs.
      } else {
        return { kind: 'conflict', reason: `edit vs delete on ${label} key "${key}"` };
      }
      continue;
    }

    if (oEntry === undefined && tEntry !== undefined) {
      if (bEntry === undefined) {
        blocks.push(formatTomlEntry(tEntry.leading, tEntry.valueLine));
      } else if (tEntry.valueLine === bEntry.valueLine && tEntry.leading === bEntry.leading) {
        // Deleted in ours.
      } else {
        return { kind: 'conflict', reason: `delete vs edit on ${label} key "${key}"` };
      }
    }
  }

  let trailing: string;
  if (oParsed.trailing === tParsed.trailing || tParsed.trailing === bParsed.trailing) {
    trailing = oParsed.trailing;
  } else if (oParsed.trailing === bParsed.trailing) {
    trailing = tParsed.trailing;
  } else {
    return { kind: 'conflict', reason: `divergent trailing comments in ${label}` };
  }

  if (blocks.length === 0) {
    return { kind: 'ok', value: trailing };
  }
  return { kind: 'ok', value: trailing === '' ? blocks.join('\n') : `${blocks.join('\n')}\n${trailing}` };
}

/**
 * Comment-preserving structural 3-way merge for `Cargo.toml` manifests.
 * Merges disjoint section additions, table key additions/deletions, and multiline
 * string-list arrays (such as `[workspace] members`). Returns `'conflict'` on real
 * semantic conflicts and `'fallback'` only on unsupported syntax (e.g., `[[bin]]`).
 */
export function mergeCargoTomlText(base: string, ours: string, theirs: string): StructuralMergeResult {
  if (ours === theirs) return { kind: 'merged', text: ours };
  if (ours === base) return { kind: 'merged', text: theirs };
  if (theirs === base) return { kind: 'merged', text: ours };

  const bSections = splitTomlSections(base);
  const oSections = splitTomlSections(ours);
  const tSections = splitTomlSections(theirs);

  const indexSections = (sections: readonly TomlSection[]): Map<string, string> | null => {
    const map = new Map<string, string>();
    for (const section of sections) {
      if (map.has(section.header)) {
        // Repeated headers (e.g., [[bin]]) fall back to git merge-file.
        return null;
      }
      map.set(section.header, section.body);
    }
    return map;
  };

  const bMap = indexSections(bSections);
  const oMap = indexSections(oSections);
  const tMap = indexSections(tSections);
  if (bMap === null || oMap === null || tMap === null) {
    return { kind: 'fallback' };
  }

  const headers: string[] = [];
  const seen = new Set<string>();
  for (const section of oSections) {
    seen.add(section.header);
    headers.push(section.header);
  }
  for (const section of tSections) {
    if (!seen.has(section.header)) {
      seen.add(section.header);
      headers.push(section.header);
    }
  }

  const output: string[] = [];
  for (const header of headers) {
    const bBody = bMap.get(header);
    const oBody = oMap.get(header);
    const tBody = tMap.get(header);

    let mergedBody: string | undefined;
    if (oBody !== undefined && tBody !== undefined) {
      if (bBody !== undefined) {
        const outcome = mergeTomlSectionBody(bBody, oBody, tBody, header);
        if (outcome.kind !== 'ok') {
          return outcome;
        }
        mergedBody = outcome.value;
      } else if (oBody === tBody) {
        mergedBody = oBody;
      } else {
        return { kind: 'conflict', reason: `divergent additions of section ${header || '<root>'}` };
      }
    } else if (oBody !== undefined && tBody === undefined) {
      if (bBody === undefined) {
        mergedBody = oBody;
      } else if (oBody === bBody) {
        continue;
      } else {
        return { kind: 'conflict', reason: `edit vs delete on section ${header || '<root>'}` };
      }
    } else if (oBody === undefined && tBody !== undefined) {
      if (bBody === undefined) {
        mergedBody = tBody;
      } else if (tBody === bBody) {
        continue;
      } else {
        return { kind: 'conflict', reason: `delete vs edit on section ${header || '<root>'}` };
      }
    }

    if (mergedBody === undefined) {
      continue;
    }
    if (header === '') {
      if (mergedBody !== '') {
        output.push(mergedBody);
      }
    } else {
      output.push(mergedBody === '' ? header : `${header}\n${mergedBody}`);
    }
  }

  return { kind: 'merged', text: output.join('\n') };
}

interface BarrelDocument {
  headerComments: string[];
  statements: string[];
}

function stripTrailingLineComment(line: string): string {
  let inSingle = false;
  let inDouble = false;
  let escaped = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (escaped) {
      escaped = false;
      continue;
    }
    if (inSingle) {
      if (ch === '\\') escaped = true;
      else if (ch === "'") inSingle = false;
      continue;
    }
    if (inDouble) {
      if (ch === '\\') escaped = true;
      else if (ch === '"') inDouble = false;
      continue;
    }
    if (ch === "'") inSingle = true;
    else if (ch === '"') inDouble = true;
    else if (ch === '/' && line[i + 1] === '/') {
      return line.slice(0, i).trimEnd();
    }
  }
  return line;
}

function parseBarrelFile(text: string): BarrelDocument | null {
  const lines = text.split('\n');
  const headerComments: string[] = [];
  const statements: string[] = [];
  let inHeader = true;
  let current: string[] = [];
  let braceDepth = 0;

  for (const line of lines) {
    const trimmed = line.trim();
    const code = stripTrailingLineComment(trimmed);
    if (current.length === 0) {
      if (trimmed === '') {
        if (inHeader && headerComments.length > 0) {
          headerComments.push(line);
        }
        continue;
      }
      if (trimmed.startsWith('//') || trimmed.startsWith('/*') || trimmed.startsWith('*')) {
        if (!inHeader) {
          return null;
        }
        headerComments.push(line);
        continue;
      }
      if (!/^export\s+(?:type\s+)?(?:\*|\{)/.test(code)) {
        return null;
      }
      inHeader = false;
      current.push(line);
      for (const ch of code) {
        if (ch === '{') braceDepth++;
        else if (ch === '}') braceDepth--;
      }
      if (braceDepth === 0 && /from\s+['"][^'"]+['"];?$/.test(code)) {
        statements.push(current.join('\n'));
        current = [];
      }
      continue;
    }

    current.push(line);
    for (const ch of code) {
      if (ch === '{') braceDepth++;
      else if (ch === '}') braceDepth--;
    }
    if (braceDepth === 0 && /from\s+['"][^'"]+['"];?$/.test(code)) {
      statements.push(current.join('\n'));
      current = [];
    }
  }

  if (current.length > 0 || braceDepth !== 0) {
    return null;
  }
  return { headerComments, statements };
}

function barrelStatementKey(stmt: string): string | null {
  const stripped = stmt
    .split('\n')
    .map((line) => stripTrailingLineComment(line).trim())
    .filter((line) => line !== '')
    .join(' ')
    .replace(/\s+/g, ' ')
    .trim();
  const namedMatch = /^export\s+(type\s+)?\{[\s\S]*\}\s*from\s+['"]([^'"]+)['"];?$/.exec(stripped);
  if (namedMatch?.[2]) {
    const isType = namedMatch[1] !== undefined;
    return `named:${isType ? 'type' : 'value'}:${namedMatch[2]}`;
  }
  const starMatch = /^export\s+(type\s+)?\*(?:\s+as\s+[A-Za-z_$][A-Za-z0-9_$]*)?\s+from\s+['"]([^'"]+)['"];?$/.exec(
    stripped,
  );
  if (starMatch?.[2]) {
    return `star:${stripped.replace(/;$/, '')}`;
  }
  return null;
}

function indexBarrelStatements(statements: readonly string[]): Map<string, string> | null {
  const map = new Map<string, string>();
  for (const stmt of statements) {
    const key = barrelStatementKey(stmt);
    if (key === null || map.has(key)) {
      // Duplicate named export statements targeting the same module in one file -> fallback.
      return null;
    }
    map.set(key, stmt);
  }
  return map;
}

/**
 * Structural 3-way merge for pure TypeScript barrel `index.ts` files (files containing
 * only leading comments and `export ... from '...'` re-export statements).
 * Returns `'fallback'` for non-barrel files so `git merge-file` handles normal code,
 * and `'conflict'` when both sides touch named exports targeting the same module specifier.
 */
export function mergeBarrelIndexText(base: string, ours: string, theirs: string): StructuralMergeResult {
  if (ours === theirs) return { kind: 'merged', text: ours };
  if (ours === base) return { kind: 'merged', text: theirs };
  if (theirs === base) return { kind: 'merged', text: ours };

  const bDoc = parseBarrelFile(base);
  const oDoc = parseBarrelFile(ours);
  const tDoc = parseBarrelFile(theirs);
  if (bDoc === null || oDoc === null || tDoc === null) {
    return { kind: 'fallback' };
  }

  const bHeader = bDoc.headerComments.join('\n');
  const oHeader = oDoc.headerComments.join('\n');
  const tHeader = tDoc.headerComments.join('\n');
  let mergedHeader: string;
  if (oHeader === tHeader || tHeader === bHeader) {
    mergedHeader = oHeader;
  } else if (oHeader === bHeader) {
    mergedHeader = tHeader;
  } else {
    return { kind: 'conflict', reason: 'divergent barrel header comments' };
  }

  const bMap = indexBarrelStatements(bDoc.statements);
  const oMap = indexBarrelStatements(oDoc.statements);
  const tMap = indexBarrelStatements(tDoc.statements);
  if (bMap === null || oMap === null || tMap === null) {
    return { kind: 'fallback' };
  }

  const keys: string[] = [];
  const seen = new Set<string>();
  for (const key of oMap.keys()) {
    seen.add(key);
    keys.push(key);
  }
  for (const key of tMap.keys()) {
    if (!seen.has(key)) {
      seen.add(key);
      keys.push(key);
    }
  }

  const mergedStatements: string[] = [];
  for (const key of keys) {
    const bStmt = bMap.get(key);
    const oStmt = oMap.get(key);
    const tStmt = tMap.get(key);

    if (oStmt !== undefined && tStmt !== undefined) {
      if (oStmt === tStmt || (bStmt !== undefined && tStmt === bStmt)) {
        mergedStatements.push(oStmt);
      } else if (bStmt !== undefined && oStmt === bStmt) {
        mergedStatements.push(tStmt);
      } else {
        return { kind: 'conflict', reason: `concurrent divergent re-exports for "${key}"` };
      }
      continue;
    }

    if (oStmt !== undefined && tStmt === undefined) {
      if (bStmt === undefined) {
        mergedStatements.push(oStmt);
      } else if (oStmt === bStmt) {
        // Deleted in theirs.
      } else {
        return { kind: 'conflict', reason: `edit vs delete on re-export "${key}"` };
      }
      continue;
    }

    if (oStmt === undefined && tStmt !== undefined) {
      if (bStmt === undefined) {
        mergedStatements.push(tStmt);
      } else if (tStmt === bStmt) {
        // Deleted in ours.
      } else {
        return { kind: 'conflict', reason: `delete vs edit on re-export "${key}"` };
      }
    }
  }

  const parts: string[] = [];
  if (mergedHeader.trim() !== '') {
    parts.push(mergedHeader.replace(/\n+$/, ''));
  }
  if (mergedStatements.length > 0) {
    parts.push(mergedStatements.join('\n'));
  }
  return { kind: 'merged', text: parts.length === 0 ? '' : `${parts.join('\n\n')}\n` };
}

function ensureTrailingNewline(text: string): string {
  return text === '' || text.endsWith('\n') ? text : `${text}\n`;
}

/**
 * Git custom merge driver entrypoint (`%O %A %B [%P]`).
 * Writes merged content back into `oursPath` (`%A`) and returns `0` on clean merge.
 * Delegates to `git merge-file` on `'fallback'`. On `'conflict'`, always exits `1`
 * (writing explicit conflict markers if `git merge-file` would have merged non-overlapping
 * hunks cleanly with duplicate keys or semantic conflicts).
 */
export function runMergeDriver(kind: MergeDriverKind, basePath: string, oursPath: string, theirsPath: string): number {
  const base = readFileSync(basePath, 'utf8');
  const ours = readFileSync(oursPath, 'utf8');
  const theirs = readFileSync(theirsPath, 'utf8');

  let result: StructuralMergeResult;
  switch (kind) {
    case 'json-manifest':
      result = mergeJsonManifestText(base, ours, theirs);
      break;
    case 'cargo-toml':
      result = mergeCargoTomlText(base, ours, theirs);
      break;
    case 'barrel-index':
      result = mergeBarrelIndexText(base, ours, theirs);
      break;
  }

  if (result.kind === 'merged') {
    writeFileSync(oursPath, result.text, 'utf8');
    return 0;
  }

  if (result.kind === 'fallback') {
    const fallback = spawnSync('git', ['merge-file', oursPath, basePath, theirsPath], {
      stdio: 'inherit',
      timeout: 30_000,
    });
    return fallback.status ?? 1;
  }

  console.error(`merge-driver (${kind}): conflict: ${result.reason}`);
  const merged = spawnSync('git', ['merge-file', oursPath, basePath, theirsPath], {
    stdio: 'inherit',
    timeout: 30_000,
  });
  if (merged.status !== 0) {
    return 1;
  }
  // git merge-file succeeded textually on non-overlapping hunks that still carry a semantic conflict
  // (e.g. duplicate keys added in different positions); refuse silent exit 0 and write conflict markers.
  const marked = `<<<<<<< ours\n${ensureTrailingNewline(ours)}=======\n${ensureTrailingNewline(theirs)}>>>>>>> theirs\n`;
  writeFileSync(oursPath, marked, 'utf8');
  return 1;
}
