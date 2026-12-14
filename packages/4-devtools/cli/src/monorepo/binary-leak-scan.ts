import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { getWorkspacePackages } from '../lib/workspace.js';
import { loadConfiguredPublicDenylistPatterns } from './public-denylist.js';

/** Finding code for leaked host paths, private names, or internal visibility terms in compiled binaries. */
const VIS_BINARY_LEAK_CODE = 'VIS-BINARY-LEAK';

export interface BinaryLeakFinding {
  readonly code: typeof VIS_BINARY_LEAK_CODE;
  readonly binary: string;
  readonly section: string;
  readonly rule: 'host-path' | 'denylist' | 'private-package';
  readonly match: string;
  readonly snippet: string;
}

export interface BinaryLeakScanOptions {
  /** Additional regex patterns (e.g. from `smoothbricks.publicDenylist` or sibling project names). */
  readonly denylistPatterns?: readonly RegExp[];
  /** Private workspace package names that must never appear in a public binary. */
  readonly privatePackageNames?: readonly string[];
}

interface BinarySection {
  readonly name: string;
  readonly bytes: Uint8Array;
}

const ELF_MAGIC = [0x7f, 0x45, 0x4c, 0x46] as const;
const MACHO_MAGIC_64_LE = 0xfeedfacf;
const MACHO_MAGIC_64_BE = 0xcffaedfe;
const MACHO_MAGIC_32_LE = 0xfeedface;
const MACHO_MAGIC_32_BE = 0xcefaedfe;
const MACHO_FAT_MAGIC = 0xcafebabe;
const MACHO_FAT_CIGAM = 0xbebafeca;

const ELF_INSPECTED_SECTIONS = new Set(['.rodata', '.strtab', '.dynstr', '.comment']);
const MACHO_INSPECTED_SECTIONS = new Set(['__cstring', '__const', '__oslogstring', '__objc_methname']);

/** True when `bytes` begins with an ELF or Mach-O (including universal/fat) binary header. */
export function isNativeBinaryBytes(bytes: Uint8Array): boolean {
  if (bytes.byteLength < 4) return false;
  if (
    bytes[0] === ELF_MAGIC[0] &&
    bytes[1] === ELF_MAGIC[1] &&
    bytes[2] === ELF_MAGIC[2] &&
    bytes[3] === ELF_MAGIC[3]
  ) {
    return true;
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const magic = view.getUint32(0, false);
  return (
    magic === MACHO_MAGIC_64_LE ||
    magic === MACHO_MAGIC_64_BE ||
    magic === MACHO_MAGIC_32_LE ||
    magic === MACHO_MAGIC_32_BE ||
    magic === MACHO_FAT_MAGIC ||
    magic === MACHO_FAT_CIGAM
  );
}

function readCString(bytes: Uint8Array, offset: number, maxLen = 256): string {
  const end = Math.min(bytes.byteLength, offset + maxLen);
  let i = offset;
  while (i < end && bytes[i] !== 0) {
    i++;
  }
  return new TextDecoder('utf-8', { fatal: false }).decode(bytes.subarray(offset, i));
}

function extractElfSections(bytes: Uint8Array): BinarySection[] {
  if (bytes.byteLength < 64) return [];
  const eiClass = bytes[4];
  const eiData = bytes[5];
  const littleEndian = eiData === 1;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);

  let shoff: number;
  let shentsize: number;
  let shnum: number;
  let shstrndx: number;

  if (eiClass === 2) {
    // 64-bit ELF
    shoff = Number(view.getBigUint64(40, littleEndian));
    shentsize = view.getUint16(58, littleEndian);
    shnum = view.getUint16(60, littleEndian);
    shstrndx = view.getUint16(62, littleEndian);
  } else if (eiClass === 1) {
    // 32-bit ELF
    shoff = view.getUint32(32, littleEndian);
    shentsize = view.getUint16(46, littleEndian);
    shnum = view.getUint16(48, littleEndian);
    shstrndx = view.getUint16(50, littleEndian);
  } else {
    return [];
  }

  if (shoff === 0 || shnum === 0 || shentsize < 40 || shstrndx >= shnum) {
    return [];
  }
  const shTableEnd = shoff + shnum * shentsize;
  if (shTableEnd > bytes.byteLength) return [];

  const strShBase = shoff + shstrndx * shentsize;
  const strOff =
    eiClass === 2
      ? Number(view.getBigUint64(strShBase + 24, littleEndian))
      : view.getUint32(strShBase + 16, littleEndian);
  const strSize =
    eiClass === 2
      ? Number(view.getBigUint64(strShBase + 32, littleEndian))
      : view.getUint32(strShBase + 20, littleEndian);
  if (strOff + strSize > bytes.byteLength) return [];
  const shstrtab = bytes.subarray(strOff, strOff + strSize);

  const sections: BinarySection[] = [];
  for (let i = 0; i < shnum; i++) {
    const base = shoff + i * shentsize;
    const nameIdx = view.getUint32(base, littleEndian);
    const name = readCString(shstrtab, nameIdx);
    if (!ELF_INSPECTED_SECTIONS.has(name)) continue;
    const offset =
      eiClass === 2 ? Number(view.getBigUint64(base + 24, littleEndian)) : view.getUint32(base + 16, littleEndian);
    const size =
      eiClass === 2 ? Number(view.getBigUint64(base + 32, littleEndian)) : view.getUint32(base + 20, littleEndian);
    if (offset + size <= bytes.byteLength && size > 0) {
      sections.push({ name, bytes: bytes.subarray(offset, offset + size) });
    }
  }
  return sections;
}

function extractMachoSections(bytes: Uint8Array): BinarySection[] {
  if (bytes.byteLength < 32) return [];
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const rawMagicBE = view.getUint32(0, false);

  // Fat / universal Mach-O: iterate slices.
  if (rawMagicBE === MACHO_FAT_MAGIC || rawMagicBE === MACHO_FAT_CIGAM) {
    const nfat = view.getUint32(4, false);
    const sections: BinarySection[] = [];
    for (let i = 0; i < nfat && 8 + (i + 1) * 20 <= bytes.byteLength; i++) {
      const offset = view.getUint32(8 + i * 20 + 8, false);
      const size = view.getUint32(8 + i * 20 + 12, false);
      if (offset + size <= bytes.byteLength) {
        sections.push(...extractMachoSections(bytes.subarray(offset, offset + size)));
      }
    }
    return sections;
  }

  let is64 = false;
  let littleEndian = true;
  if (rawMagicBE === MACHO_MAGIC_64_BE) {
    is64 = true;
    littleEndian = true;
  } else if (rawMagicBE === MACHO_MAGIC_64_LE) {
    is64 = true;
    littleEndian = false;
  } else if (rawMagicBE === MACHO_MAGIC_32_BE) {
    is64 = false;
    littleEndian = true;
  } else if (rawMagicBE === MACHO_MAGIC_32_LE) {
    is64 = false;
    littleEndian = false;
  } else {
    return [];
  }

  const ncmds = view.getUint32(16, littleEndian);
  let cursor = is64 ? 32 : 28;
  const sections: BinarySection[] = [];

  for (let i = 0; i < ncmds && cursor + 8 <= bytes.byteLength; i++) {
    const cmd = view.getUint32(cursor, littleEndian);
    const cmdsize = view.getUint32(cursor + 4, littleEndian);
    if (cmdsize < 8 || cursor + cmdsize > bytes.byteLength) break;

    // LC_SEGMENT_64 (0x19) or LC_SEGMENT (0x1)
    if (cmd === 0x19 && is64 && cmdsize >= 72) {
      const nsects = view.getUint32(cursor + 64, littleEndian);
      let sectCursor = cursor + 72;
      for (let s = 0; s < nsects && sectCursor + 80 <= cursor + cmdsize; s++) {
        const sectName = readCString(bytes, sectCursor, 16);
        const segName = readCString(bytes, sectCursor + 16, 16);
        if (MACHO_INSPECTED_SECTIONS.has(sectName)) {
          const size = Number(view.getBigUint64(sectCursor + 40, littleEndian));
          const offset = view.getUint32(sectCursor + 48, littleEndian);
          if (offset + size <= bytes.byteLength && size > 0) {
            sections.push({ name: `${segName},${sectName}`, bytes: bytes.subarray(offset, offset + size) });
          }
        }
        sectCursor += 80;
      }
    } else if (cmd === 0x1 && !is64 && cmdsize >= 56) {
      const nsects = view.getUint32(cursor + 48, littleEndian);
      let sectCursor = cursor + 56;
      for (let s = 0; s < nsects && sectCursor + 68 <= cursor + cmdsize; s++) {
        const sectName = readCString(bytes, sectCursor, 16);
        const segName = readCString(bytes, sectCursor + 16, 16);
        if (MACHO_INSPECTED_SECTIONS.has(sectName)) {
          const size = view.getUint32(sectCursor + 36, littleEndian);
          const offset = view.getUint32(sectCursor + 40, littleEndian);
          if (offset + size <= bytes.byteLength && size > 0) {
            sections.push({ name: `${segName},${sectName}`, bytes: bytes.subarray(offset, offset + size) });
          }
        }
        sectCursor += 68;
      }
    } else if (cmd === 0x2 && cmdsize >= 24) {
      // LC_SYMTAB: include string table for symbol-name leak detection.
      const stroff = view.getUint32(cursor + 16, littleEndian);
      const strsize = view.getUint32(cursor + 20, littleEndian);
      if (stroff + strsize <= bytes.byteLength && strsize > 0) {
        sections.push({ name: 'LC_SYMTAB.strtab', bytes: bytes.subarray(stroff, stroff + strsize) });
      }
    }

    cursor += cmdsize;
  }
  return sections;
}

/** Extract `.rodata` / symbol-table sections from ELF or Mach-O binaries, falling back to full binary scan. */
function extractBinaryStringSections(bytes: Uint8Array): BinarySection[] {
  if (
    bytes.byteLength >= 4 &&
    bytes[0] === ELF_MAGIC[0] &&
    bytes[1] === ELF_MAGIC[1] &&
    bytes[2] === ELF_MAGIC[2] &&
    bytes[3] === ELF_MAGIC[3]
  ) {
    const elf = extractElfSections(bytes);
    if (elf.length > 0) return elf;
  } else {
    const macho = extractMachoSections(bytes);
    if (macho.length > 0) return macho;
  }
  return [{ name: '.raw', bytes }];
}

/**
 * Extract contiguous printable ASCII strings of length >= `minLength` from binary bytes.
 * Operates in a single linear pass with zero per-byte string concatenation.
 */
function extractPrintableStrings(bytes: Uint8Array, minLength = 6): string[] {
  const strings: string[] = [];
  const decoder = new TextDecoder('ascii');
  let start = -1;
  for (let i = 0; i < bytes.byteLength; i++) {
    const b = bytes[i] ?? 0;
    const printable = b >= 0x20 && b <= 0x7e;
    if (printable) {
      if (start === -1) start = i;
    } else if (start !== -1) {
      if (i - start >= minLength) {
        strings.push(decoder.decode(bytes.subarray(start, i)));
      }
      start = -1;
    }
  }
  if (start !== -1 && bytes.byteLength - start >= minLength) {
    strings.push(decoder.decode(bytes.subarray(start)));
  }
  return strings;
}

/**
 * Host developer paths that must never be baked into released binaries (e.g. via `CARGO_MANIFEST_DIR`
 * or unremapped rustc `--remap-path-prefix` paths). Generic placeholders like `/home/<user>` or
 * runtime system paths like `/Users/Shared` are excluded.
 */
const HOST_PATH_LEAK_PATTERNS: readonly RegExp[] = [
  /\/Users\/(?!Shared\b|<)[a-zA-Z0-9._-]+\/(?:Dev|\.cowshed|Library\/|Desktop|Documents|Projects|work)/,
  /\/home\/(?!<)[a-zA-Z0-9._-]+\/(?:Dev|\.cowshed|Projects|work|src)/,
  /\/\.cowshed\/mnt\/[a-zA-Z0-9._-]+\//,
  /\/private\/cowshed\/mnt\/[a-zA-Z0-9._-]+\//,
];

function escapeRegExp(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function truncateSnippet(value: string, maxLen = 120): string {
  return value.length <= maxLen ? value : `${value.slice(0, maxLen - 1)}…`;
}

/**
 * Scan `.rodata` / `__cstring` / symbol-table strings of a native binary for `VIS-BINARY-LEAK`
 * violations: host developer paths, public-denylist terms, or private workspace package names.
 */
export function scanBinaryBytesForVisLeaks(
  binaryName: string,
  bytes: Uint8Array,
  options: BinaryLeakScanOptions = {},
): BinaryLeakFinding[] {
  const sections = extractBinaryStringSections(bytes);
  const findings: BinaryLeakFinding[] = [];
  const seen = new Set<string>();
  const privatePkgRegexes = (options.privatePackageNames ?? []).map((name) => ({
    name,
    regex: new RegExp(`(?<![a-zA-Z0-9/_-])${escapeRegExp(name)}(?![a-zA-Z0-9_-])`),
  }));
  const denylistPatterns = options.denylistPatterns ?? [];

  const record = (finding: BinaryLeakFinding): void => {
    const key = `${finding.section}:${finding.rule}:${finding.match}`;
    if (seen.has(key)) return;
    seen.add(key);
    findings.push(finding);
  };

  for (const section of sections) {
    for (const text of extractPrintableStrings(section.bytes)) {
      for (const pattern of HOST_PATH_LEAK_PATTERNS) {
        const match = pattern.exec(text);
        if (match !== null) {
          record({
            code: VIS_BINARY_LEAK_CODE,
            binary: binaryName,
            section: section.name,
            rule: 'host-path',
            match: match[0],
            snippet: truncateSnippet(text),
          });
          break;
        }
      }
      for (const pattern of denylistPatterns) {
        const match = pattern.exec(text);
        if (match !== null) {
          record({
            code: VIS_BINARY_LEAK_CODE,
            binary: binaryName,
            section: section.name,
            rule: 'denylist',
            match: match[0],
            snippet: truncateSnippet(text),
          });
        }
      }
      for (const pkg of privatePkgRegexes) {
        if (pkg.regex.test(text)) {
          record({
            code: VIS_BINARY_LEAK_CODE,
            binary: binaryName,
            section: section.name,
            rule: 'private-package',
            match: pkg.name,
            snippet: truncateSnippet(text),
          });
        }
      }
    }
  }
  return findings;
}

/** Collect private (`npm:private` or `vis:private`) workspace package names for public-binary leak scanning. */
export function workspacePrivatePackageNames(root: string): string[] {
  return getWorkspacePackages(root)
    .filter((pkg) => pkg.tags.includes('npm:private') || pkg.tags.includes('vis:private'))
    .map((pkg) => pkg.name)
    .sort();
}

/** Format `VIS-BINARY-LEAK` findings into human-readable refusal lines. */
export function formatBinaryLeakFindings(findings: readonly BinaryLeakFinding[]): string[] {
  return findings.map(
    (finding) =>
      `[${finding.code}] ${finding.binary} (${finding.section}, ${finding.rule}): leaked "${finding.match}" in "${finding.snippet}"`,
  );
}

/** CLI command: scan one or more native binary paths for `VIS-BINARY-LEAK` violations. */
export function checkBinaryLeaks(root: string, binaryPaths: readonly string[]): void {
  if (binaryPaths.length === 0) {
    throw new Error('check-binary-leak requires at least one binary path.');
  }
  const privatePackageNames = workspacePrivatePackageNames(root);
  const denylistPatterns = loadConfiguredPublicDenylistPatterns(root);
  const allFindings: BinaryLeakFinding[] = [];
  for (const inputPath of binaryPaths) {
    const resolved = inputPath.startsWith('/') ? inputPath : join(root, inputPath);
    const bytes = new Uint8Array(readFileSync(resolved));
    allFindings.push(...scanBinaryBytesForVisLeaks(inputPath, bytes, { privatePackageNames, denylistPatterns }));
  }
  if (allFindings.length > 0) {
    throw new Error(formatBinaryLeakFindings(allFindings).join('\n'));
  }
}
