import { spawnSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import typia from 'typia';

export const MERGE_DRIVER_KINDS = ['cargo-toml', 'json-manifest', 'barrel-index'] as const;
export type MergeDriverKind = (typeof MERGE_DRIVER_KINDS)[number];

export function isMergeDriverKind(value: string): value is MergeDriverKind {
  return value === 'cargo-toml' || value === 'json-manifest' || value === 'barrel-index';
}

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

const CONFLICT = Symbol('merge-conflict');
type MergeOutcome<T> = T | typeof CONFLICT;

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
): MergeOutcome<JsonValue[]> {
  const baseMap = indexUniqueArray(base);
  const oursMap = indexUniqueArray(ours);
  const theirsMap = indexUniqueArray(theirs);
  if (baseMap === null || oursMap === null || theirsMap === null) {
    return CONFLICT;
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
        const value = mergeJsonValue(bVal, oVal, tVal);
        if (value === CONFLICT) return CONFLICT;
        merged.push(value);
      } else if (deepEqual(oVal, tVal)) {
        merged.push(oVal);
      } else {
        return CONFLICT;
      }
      continue;
    }

    if (oVal !== undefined && tVal === undefined) {
      if (bVal === undefined) {
        // Added in ours.
        merged.push(oVal);
      } else if (deepEqual(oVal, bVal)) {
        // Deleted in theirs, unchanged in ours -> delete.
      } else {
        return CONFLICT;
      }
      continue;
    }

    if (oVal === undefined && tVal !== undefined) {
      if (bVal === undefined) {
        // Added in theirs.
        merged.push(tVal);
      } else if (deepEqual(tVal, bVal)) {
        // Deleted in ours, unchanged in theirs -> delete.
      } else {
        return CONFLICT;
      }
    }
  }

  return merged;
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
  parentKey?: string,
): MergeOutcome<JsonObject> {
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
    const inBase = Object.hasOwn(base, key);
    const inOurs = Object.hasOwn(ours, key);
    const inTheirs = Object.hasOwn(theirs, key);
    const bVal = base[key];
    const oVal = ours[key];
    const tVal = theirs[key];

    if (inOurs && inTheirs && oVal !== undefined && tVal !== undefined) {
      if (inBase && bVal !== undefined) {
        const value = mergeJsonValue(bVal, oVal, tVal, key);
        if (value === CONFLICT) return CONFLICT;
        merged[key] = value;
      } else if (deepEqual(oVal, tVal)) {
        merged[key] = oVal;
      } else if (isJsonObject(oVal) && isJsonObject(tVal)) {
        const value = mergeJsonObjects({}, oVal, tVal, key);
        if (value === CONFLICT) return CONFLICT;
        merged[key] = value;
      } else {
        return CONFLICT;
      }
      continue;
    }

    if (inOurs && !inTheirs && oVal !== undefined) {
      if (!inBase) {
        merged[key] = oVal;
      } else if (bVal !== undefined && deepEqual(oVal, bVal)) {
        // Deleted in theirs.
      } else {
        return CONFLICT;
      }
      continue;
    }

    if (!inOurs && inTheirs && tVal !== undefined) {
      if (!inBase) {
        merged[key] = tVal;
      } else if (bVal !== undefined && deepEqual(tVal, bVal)) {
        // Deleted in ours.
      } else {
        return CONFLICT;
      }
    }
  }
  return merged;
}

function mergeJsonValue(
  base: JsonValue,
  ours: JsonValue,
  theirs: JsonValue,
  parentKey?: string,
): MergeOutcome<JsonValue> {
  if (deepEqual(ours, theirs)) {
    return ours;
  }
  if (deepEqual(ours, base)) {
    return theirs;
  }
  if (deepEqual(theirs, base)) {
    return ours;
  }
  if (isJsonObject(base) && isJsonObject(ours) && isJsonObject(theirs)) {
    return mergeJsonObjects(base, ours, theirs, parentKey);
  }
  if (Array.isArray(base) && Array.isArray(ours) && Array.isArray(theirs)) {
    return mergeJsonArrays(base, ours, theirs);
  }
  return CONFLICT;
}

function detectIndent(text: string): string {
  const match = /^\s*\{\r?\n([ \t]+)"/m.exec(text);
  return match?.[1] ?? '  ';
}

/**
 * Structural 3-way merge for strict JSON manifests (`package.json`, `tsconfig*.json`).
 * Returns `null` on real conflicts or JSONC input containing comments so the caller
 * can delegate to `git merge-file`.
 */
export function mergeJsonManifestText(base: string, ours: string, theirs: string): { merged: string } | null {
  if (ours === theirs) {
    return { merged: ours };
  }
  if (ours === base) {
    return { merged: theirs };
  }
  if (theirs === base) {
    return { merged: ours };
  }
  let baseVal: JsonValue | null;
  let oursVal: JsonValue | null;
  let theirsVal: JsonValue | null;
  try {
    baseVal = parseJsonValue(base);
    oursVal = parseJsonValue(ours);
    theirsVal = parseJsonValue(theirs);
  } catch {
    return null;
  }
  if (baseVal === null || oursVal === null || theirsVal === null) {
    return null;
  }
  const merged = mergeJsonValue(baseVal, oursVal, theirsVal);
  if (merged === CONFLICT) {
    return null;
  }
  const indent = detectIndent(ours);
  const trailingNewline = ours.endsWith('\n') || theirs.endsWith('\n') ? '\n' : '';
  return { merged: `${JSON.stringify(merged, null, indent)}${trailingNewline}` };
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
  block: string;
  valueLine: string;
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
    const block = pending.length > 0 ? `${pending.join('\n')}\n${valueText}` : valueText;
    entries.set(key, { key, block, valueLine: valueText });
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

function parseMultilineStringArray(valueBlock: string): {
  prefix: string;
  items: { key: string; line: string }[];
  suffix: string;
} | null {
  const lines = valueBlock.split('\n');
  if (lines.length < 3) {
    return null;
  }
  const first = lines[0];
  const last = lines[lines.length - 1];
  if (first === undefined || last === undefined || !first.trimEnd().endsWith('[') || last.trim() !== ']') {
    return null;
  }
  const items: { key: string; line: string }[] = [];
  const seen = new Set<string>();
  for (let i = 1; i < lines.length - 1; i++) {
    const line = lines[i] ?? '';
    const trimmed = line.trim();
    if (trimmed === '' || trimmed.startsWith('#')) {
      return null;
    }
    const strMatch = /^"([^"]+)",?\s*(#.*)?$/.exec(trimmed);
    if (!strMatch?.[1]) {
      return null;
    }
    const key = strMatch[1];
    if (seen.has(key)) {
      return null;
    }
    seen.add(key);
    items.push({ key, line });
  }
  return { prefix: first, items, suffix: last };
}

function mergeTomlStringArray(base: string, ours: string, theirs: string): string | null {
  const bArr = parseMultilineStringArray(base);
  const oArr = parseMultilineStringArray(ours);
  const tArr = parseMultilineStringArray(theirs);
  if (bArr === null || oArr === null || tArr === null) {
    return null;
  }
  const bMap = new Map(bArr.items.map((item) => [item.key, item.line]));
  const oMap = new Map(oArr.items.map((item) => [item.key, item.line]));
  const tMap = new Map(tArr.items.map((item) => [item.key, item.line]));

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
    const inBase = bMap.has(key);
    const oLine = oMap.get(key);
    const tLine = tMap.get(key);
    if (oLine !== undefined && tLine !== undefined) {
      mergedLines.push(oLine);
    } else if (oLine !== undefined) {
      if (!inBase) {
        mergedLines.push(oLine);
      }
      // If inBase and absent in theirs -> deleted by theirs.
    } else if (tLine !== undefined) {
      if (!inBase) {
        mergedLines.push(tLine);
      }
      // If inBase and absent in ours -> deleted by ours.
    }
  }

  return [oArr.prefix, ...mergedLines, oArr.suffix].join('\n');
}

function mergeTomlSectionBody(base: string, ours: string, theirs: string): string | null {
  if (ours === theirs) return ours;
  if (ours === base) return theirs;
  if (theirs === base) return ours;

  const bParsed = parseTomlKeyEntries(base);
  const oParsed = parseTomlKeyEntries(ours);
  const tParsed = parseTomlKeyEntries(theirs);
  if (bParsed === null || oParsed === null || tParsed === null) {
    return null;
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

  const blocks: string[] = [];
  for (const key of keys) {
    const bEntry = bParsed.entries.get(key);
    const oEntry = oParsed.entries.get(key);
    const tEntry = tParsed.entries.get(key);

    if (oEntry !== undefined && tEntry !== undefined) {
      if (oEntry.valueLine === tEntry.valueLine) {
        blocks.push(oEntry.block);
      } else if (bEntry !== undefined && oEntry.valueLine === bEntry.valueLine) {
        blocks.push(tEntry.block);
      } else if (bEntry !== undefined && tEntry.valueLine === bEntry.valueLine) {
        blocks.push(oEntry.block);
      } else if (bEntry !== undefined) {
        const mergedArray = mergeTomlStringArray(bEntry.valueLine, oEntry.valueLine, tEntry.valueLine);
        if (mergedArray === null) {
          return null;
        }
        const leadingPrefix = oEntry.block.slice(0, oEntry.block.length - oEntry.valueLine.length);
        blocks.push(`${leadingPrefix}${mergedArray}`);
      } else {
        return null;
      }
      continue;
    }

    if (oEntry !== undefined && tEntry === undefined) {
      if (bEntry === undefined) {
        blocks.push(oEntry.block);
      } else if (oEntry.valueLine === bEntry.valueLine) {
        // Deleted in theirs.
      } else {
        return null;
      }
      continue;
    }

    if (oEntry === undefined && tEntry !== undefined) {
      if (bEntry === undefined) {
        blocks.push(tEntry.block);
      } else if (tEntry.valueLine === bEntry.valueLine) {
        // Deleted in ours.
      } else {
        return null;
      }
    }
  }

  const trailing = oParsed.trailing === bParsed.trailing ? tParsed.trailing : oParsed.trailing;
  if (blocks.length === 0) {
    return trailing;
  }
  return trailing === '' ? blocks.join('\n') : `${blocks.join('\n')}\n${trailing}`;
}

/**
 * Comment-preserving structural 3-way merge for `Cargo.toml` manifests.
 * Merges disjoint section additions, table key additions/deletions, and multiline
 * string-list arrays (such as `[workspace] members`). Returns `null` on real conflicts.
 */
export function mergeCargoTomlText(base: string, ours: string, theirs: string): { merged: string } | null {
  if (ours === theirs) return { merged: ours };
  if (ours === base) return { merged: theirs };
  if (theirs === base) return { merged: ours };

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
    return null;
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

    let mergedBody: string | null = null;
    if (oBody !== undefined && tBody !== undefined) {
      if (bBody !== undefined) {
        mergedBody = mergeTomlSectionBody(bBody, oBody, tBody);
      } else if (oBody === tBody) {
        mergedBody = oBody;
      } else {
        return null;
      }
    } else if (oBody !== undefined && tBody === undefined) {
      if (bBody === undefined) {
        mergedBody = oBody;
      } else if (oBody === bBody) {
        continue;
      } else {
        return null;
      }
    } else if (oBody === undefined && tBody !== undefined) {
      if (bBody === undefined) {
        mergedBody = tBody;
      } else if (tBody === bBody) {
        continue;
      } else {
        return null;
      }
    }

    if (mergedBody === null) {
      return null;
    }
    if (header === '') {
      if (mergedBody !== '') {
        output.push(mergedBody);
      }
    } else {
      output.push(mergedBody === '' ? header : `${header}\n${mergedBody}`);
    }
  }

  return { merged: output.join('\n') };
}

interface BarrelDocument {
  headerComments: string[];
  statements: string[];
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
      if (!/^export\s+(?:type\s+)?(?:\*|\{)/.test(trimmed)) {
        return null;
      }
      inHeader = false;
      current.push(line);
      for (const ch of trimmed) {
        if (ch === '{') braceDepth++;
        else if (ch === '}') braceDepth--;
      }
      if (braceDepth === 0 && /from\s+['"][^'"]+['"];?$/.test(trimmed)) {
        statements.push(current.join('\n'));
        current = [];
      }
      continue;
    }

    current.push(line);
    for (const ch of trimmed) {
      if (ch === '{') braceDepth++;
      else if (ch === '}') braceDepth--;
    }
    if (braceDepth === 0 && /from\s+['"][^'"]+['"];?$/.test(trimmed)) {
      statements.push(current.join('\n'));
      current = [];
    }
  }

  if (current.length > 0 || braceDepth !== 0) {
    return null;
  }
  return { headerComments, statements };
}

function normalizeStatementKey(stmt: string): string {
  return stmt.replace(/\s+/g, ' ').trim();
}

/**
 * Structural 3-way merge for pure TypeScript barrel `index.ts` files (files containing
 * only leading comments and `export ... from '...'` re-export statements).
 * Returns `null` if any side contains non-barrel statements so the caller delegates
 * cleanly to `git merge-file`.
 */
export function mergeBarrelIndexText(base: string, ours: string, theirs: string): { merged: string } | null {
  if (ours === theirs) return { merged: ours };
  if (ours === base) return { merged: theirs };
  if (theirs === base) return { merged: ours };

  const bDoc = parseBarrelFile(base);
  const oDoc = parseBarrelFile(ours);
  const tDoc = parseBarrelFile(theirs);
  if (bDoc === null || oDoc === null || tDoc === null) {
    return null;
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
    return null;
  }

  const bSet = new Set(bDoc.statements.map(normalizeStatementKey));
  const oMap = new Map(oDoc.statements.map((stmt) => [normalizeStatementKey(stmt), stmt]));
  const tMap = new Map(tDoc.statements.map((stmt) => [normalizeStatementKey(stmt), stmt]));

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
    const inBase = bSet.has(key);
    const oStmt = oMap.get(key);
    const tStmt = tMap.get(key);
    if (oStmt !== undefined && tStmt !== undefined) {
      mergedStatements.push(oStmt);
    } else if (oStmt !== undefined) {
      if (!inBase) {
        mergedStatements.push(oStmt);
      }
    } else if (tStmt !== undefined) {
      if (!inBase) {
        mergedStatements.push(tStmt);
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
  return { merged: parts.length === 0 ? '' : `${parts.join('\n\n')}\n` };
}

/**
 * Git custom merge driver entrypoint (`%O %A %B [%P]`).
 * Writes merged content back into `oursPath` (`%A`) and returns `0` on clean merge,
 * or delegates to `git merge-file` when a real conflict or unsupported syntax is found.
 */
export function runMergeDriver(kind: MergeDriverKind, basePath: string, oursPath: string, theirsPath: string): number {
  const base = readFileSync(basePath, 'utf8');
  const ours = readFileSync(oursPath, 'utf8');
  const theirs = readFileSync(theirsPath, 'utf8');

  let result: { merged: string } | null;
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

  if (result !== null) {
    writeFileSync(oursPath, result.merged, 'utf8');
    return 0;
  }

  const fallback = spawnSync('git', ['merge-file', oursPath, basePath, theirsPath], {
    stdio: 'inherit',
    timeout: 30_000,
  });
  return fallback.status ?? 1;
}
