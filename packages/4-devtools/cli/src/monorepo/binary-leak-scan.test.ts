import { describe, expect, it } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { getWorkspacePackages } from '../lib/workspace.js';
import { packReleaseTarball } from '../release/pack.js';
import {
  checkBinaryLeaks,
  formatBinaryLeakFindings,
  isNativeBinaryBytes,
  scanBinaryBytesForVisLeaks,
} from './binary-leak-scan.js';
import { PUBLIC_DENYLIST_ENV } from './public-denylist.js';

/** Build a minimal valid 64-bit little-endian ELF binary with `.shstrtab` and `.rodata` sections. */
function buildSyntheticElf64(rodataPayload: string): Uint8Array {
  const encoder = new TextEncoder();
  const shstrtab = encoder.encode('\0.shstrtab\0.rodata\0');
  const rodata = encoder.encode(`${rodataPayload}\0`);

  const ehdrSize = 64;
  const shstrtabOff = ehdrSize;
  const rodataOff = shstrtabOff + shstrtab.byteLength;
  const shoff = (rodataOff + rodata.byteLength + 7) & ~7;
  const shentsize = 64;
  const shnum = 3;
  const totalSize = shoff + shnum * shentsize;

  const buf = new Uint8Array(totalSize);
  const view = new DataView(buf.buffer);

  // ELF header
  buf.set([0x7f, 0x45, 0x4c, 0x46, 2, 1, 1, 0], 0); // ELF64, LE, v1
  view.setUint16(16, 2, true); // ET_EXEC
  view.setUint16(18, 62, true); // EM_X86_64
  view.setUint32(20, 1, true); // EV_CURRENT
  view.setBigUint64(40, BigInt(shoff), true); // e_shoff
  view.setUint16(52, ehdrSize, true); // e_ehsize
  view.setUint16(58, shentsize, true); // e_shentsize
  view.setUint16(60, shnum, true); // e_shnum
  view.setUint16(62, 1, true); // e_shstrndx = section 1 (.shstrtab)

  buf.set(shstrtab, shstrtabOff);
  buf.set(rodata, rodataOff);

  // Section 1: .shstrtab
  const sh1 = shoff + shentsize;
  view.setUint32(sh1 + 0, 1, true); // sh_name -> ".shstrtab"
  view.setUint32(sh1 + 4, 3, true); // SHT_STRTAB
  view.setBigUint64(sh1 + 24, BigInt(shstrtabOff), true);
  view.setBigUint64(sh1 + 32, BigInt(shstrtab.byteLength), true);

  // Section 2: .rodata
  const sh2 = shoff + 2 * shentsize;
  view.setUint32(sh2 + 0, 11, true); // sh_name -> ".rodata"
  view.setUint32(sh2 + 4, 1, true); // SHT_PROGBITS
  view.setBigUint64(sh2 + 24, BigInt(rodataOff), true);
  view.setBigUint64(sh2 + 32, BigInt(rodata.byteLength), true);

  return buf;
}

/** Build a minimal valid 64-bit little-endian Mach-O binary with a `__TEXT,__cstring` section. */
function buildSyntheticMacho64(cstringPayload: string): Uint8Array {
  const encoder = new TextEncoder();
  const cstring = encoder.encode(`${cstringPayload}\0`);

  const headerSize = 32;
  const segCmdSize = 72 + 80; // segment_command_64 + 1 section_64
  const cstringOff = headerSize + segCmdSize;
  const totalSize = cstringOff + cstring.byteLength;

  const buf = new Uint8Array(totalSize);
  const view = new DataView(buf.buffer);

  // Mach-O 64-bit LE header: MH_MAGIC_64 = 0xfeedfacf
  view.setUint32(0, 0xfeedfacf, true);
  view.setUint32(16, 1, true); // ncmds = 1
  view.setUint32(20, segCmdSize, true); // sizeofcmds

  // LC_SEGMENT_64 (0x19)
  view.setUint32(headerSize + 0, 0x19, true);
  view.setUint32(headerSize + 4, segCmdSize, true);
  buf.set(encoder.encode('__TEXT'), headerSize + 8);
  view.setUint32(headerSize + 64, 1, true); // nsects = 1

  // section_64: __cstring in __TEXT
  const sect = headerSize + 72;
  buf.set(encoder.encode('__cstring'), sect + 0);
  buf.set(encoder.encode('__TEXT'), sect + 16);
  view.setBigUint64(sect + 40, BigInt(cstring.byteLength), true); // size
  view.setUint32(sect + 48, cstringOff, true); // offset

  buf.set(cstring, cstringOff);
  return buf;
}

describe('VIS-BINARY-LEAK scanner', () => {
  it('accepts clean ELF64 and Mach-O 64 binaries with runtime store paths only', () => {
    const elf = buildSyntheticElf64('cowshed 0.5.5\0/private/cowshed/store/gateway.sock\0/home/<user>/project');
    const macho = buildSyntheticMacho64('cowshed 0.5.5\0/Users/Shared/cowshed\0usage: cowshed exec');

    expect(isNativeBinaryBytes(elf)).toBe(true);
    expect(isNativeBinaryBytes(macho)).toBe(true);
    expect(scanBinaryBytesForVisLeaks('dist/bin/linux-x64/cowshed', elf)).toEqual([]);
    expect(scanBinaryBytesForVisLeaks('dist/bin/darwin-arm64/cowshed', macho)).toEqual([]);
  });

  it('flags host developer paths, denylist terms, and private package names in ELF .rodata and Mach-O __cstring', () => {
    const elf = buildSyntheticElf64(
      'panic at /home/alice/Dev/workspace/crates/cowshed/src/main.rs\0@priv/internal-only',
    );
    const elfFindings = scanBinaryBytesForVisLeaks('dist/bin/linux-x64/cowshed', elf, {
      privatePackageNames: ['@priv/internal-only'],
      denylistPatterns: [/\bsecret-codename\b/i],
    });
    expect(elfFindings.map((f) => [f.code, f.section, f.rule])).toEqual([
      ['VIS-BINARY-LEAK', '.rodata', 'host-path'],
      ['VIS-BINARY-LEAK', '.rodata', 'private-package'],
    ]);
    expect(formatBinaryLeakFindings(elfFindings)[0]).toContain('[VIS-BINARY-LEAK]');

    const macho = buildSyntheticMacho64('build from /Users/bob/.cowshed/mnt/proj/ws/lib.rs and secret-codename');
    const machoFindings = scanBinaryBytesForVisLeaks('dist/bin/darwin-arm64/cowshed', macho, {
      denylistPatterns: [/\bsecret-codename\b/i],
    });
    expect(machoFindings.map((f) => [f.code, f.section, f.rule])).toEqual([
      ['VIS-BINARY-LEAK', '__TEXT,__cstring', 'host-path'],
      ['VIS-BINARY-LEAK', '__TEXT,__cstring', 'denylist'],
    ]);
  });

  it('refuses a packed release tarball whose dist/bin native binary leaks a host path', async () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-vis-binary-pack-'));
    try {
      writeFileSync(
        join(root, 'package.json'),
        `${JSON.stringify(
          {
            name: 'fixture-root',
            private: true,
            repository: { type: 'git', url: 'https://github.com/example/fixture.git' },
            workspaces: ['packages/*/*'],
          },
          null,
          2,
        )}\n`,
      );
      const pkgDir = join(root, 'packages/6-platform/sample-cli');
      mkdirSync(join(pkgDir, 'dist/bin/linux-x64'), { recursive: true });
      mkdirSync(join(pkgDir, 'dist/ts'), { recursive: true });
      writeFileSync(
        join(pkgDir, 'package.json'),
        `${JSON.stringify(
          {
            name: '@fixture/sample-cli',
            version: '1.0.0',
            type: 'module',
            repository: { type: 'git', url: 'https://github.com/example/fixture.git' },
            exports: {
              '.': { types: './dist/ts/index.d.ts', import: './dist/ts/index.js', default: './dist/ts/index.js' },
            },
            files: ['dist'],
            nx: { name: 'sample-cli', tags: ['npm:public'] },
          },
          null,
          2,
        )}\n`,
      );
      writeFileSync(join(pkgDir, 'dist/ts/index.js'), 'export const ok = true;\n');
      writeFileSync(join(pkgDir, 'dist/ts/index.d.ts'), 'export declare const ok: boolean;\n');
      writeFileSync(
        join(pkgDir, 'dist/bin/linux-x64/cowshed'),
        buildSyntheticElf64('leaked /home/alice/Dev/private/src/lib.rs'),
      );

      const pkg = getWorkspacePackages(root).find((entry) => entry.name === '@fixture/sample-cli');
      expect(pkg).toBeDefined();
      if (!pkg) return;

      await expect(
        packReleaseTarball(
          root,
          pkg,
          {},
          {
            loadProjects: async () => ({}),
            runNx: async () => undefined,
          },
        ),
      ).rejects.toThrow(/\[VIS-BINARY-LEAK\]/);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  it('enforces configured publicDenylist patterns in packReleaseTarball and checkBinaryLeaks', async () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-vis-binary-denylist-'));
    const prevDenylist = process.env[PUBLIC_DENYLIST_ENV];
    process.env[PUBLIC_DENYLIST_ENV] = '\\btop-secret-codename\\b';
    try {
      writeFileSync(
        join(root, 'package.json'),
        `${JSON.stringify(
          {
            name: 'fixture-root',
            private: true,
            repository: { type: 'git', url: 'https://github.com/example/fixture.git' },
            workspaces: ['packages/*/*'],
          },
          null,
          2,
        )}\n`,
      );
      const pkgDir = join(root, 'packages/6-platform/sample-cli');
      mkdirSync(join(pkgDir, 'dist/bin/linux-x64'), { recursive: true });
      mkdirSync(join(pkgDir, 'dist/ts'), { recursive: true });
      writeFileSync(
        join(pkgDir, 'package.json'),
        `${JSON.stringify(
          {
            name: '@fixture/sample-cli',
            version: '1.0.0',
            type: 'module',
            repository: { type: 'git', url: 'https://github.com/example/fixture.git' },
            exports: {
              '.': { types: './dist/ts/index.d.ts', import: './dist/ts/index.js', default: './dist/ts/index.js' },
            },
            files: ['dist'],
            nx: { name: 'sample-cli', tags: ['npm:public'] },
          },
          null,
          2,
        )}\n`,
      );
      writeFileSync(join(pkgDir, 'dist/ts/index.js'), 'export const ok = true;\n');
      writeFileSync(join(pkgDir, 'dist/ts/index.d.ts'), 'export declare const ok: boolean;\n');
      const binaryPath = join(pkgDir, 'dist/bin/linux-x64/cowshed');
      writeFileSync(binaryPath, buildSyntheticElf64('banner mentioning top-secret-codename'));

      expect(() => checkBinaryLeaks(root, [binaryPath])).toThrow(/\[VIS-BINARY-LEAK\].*denylist.*top-secret-codename/);

      const pkg = getWorkspacePackages(root).find((entry) => entry.name === '@fixture/sample-cli');
      expect(pkg).toBeDefined();
      if (!pkg) return;

      await expect(
        packReleaseTarball(
          root,
          pkg,
          {},
          {
            loadProjects: async () => ({}),
            runNx: async () => undefined,
          },
        ),
      ).rejects.toThrow(/\[VIS-BINARY-LEAK\].*denylist.*top-secret-codename/);
    } finally {
      if (prevDenylist === undefined) {
        delete process.env[PUBLIC_DENYLIST_ENV];
      } else {
        process.env[PUBLIC_DENYLIST_ENV] = prevDenylist;
      }
      rmSync(root, { recursive: true, force: true });
    }
  });
});
