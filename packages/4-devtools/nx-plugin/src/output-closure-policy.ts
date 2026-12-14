import { spawnSync } from 'node:child_process';
import { closeSync, lstatSync, openSync, readdirSync, readlinkSync, readSync, realpathSync, statSync } from 'node:fs';
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { Minimatch } from 'minimatch';
import type { ProjectGraph } from 'nx/src/devkit-exports.js';
import { getOutputsForTargetAndConfiguration } from 'nx/src/devkit-exports.js';
import { taskConfigurations } from './build-state-output-policy.js';

/** Positional reads from one file; a short read past the end returns fewer bytes. */
export type ReadAt = (offset: number, length: number) => Uint8Array;

/** The load metadata of one binary. Paths are exactly as the file spells them. */
export type Binary =
  | {
      readonly format: 'mach-o';
      /** MH_EXECUTE in any slice: `@executable_path` is then this file's own directory. */
      readonly executable: boolean;
      readonly loads: readonly string[];
      readonly rpaths: readonly string[];
    }
  | {
      readonly format: 'elf';
      readonly interpreter: string | null;
      readonly needed: readonly string[];
      /** DT_RUNPATH when present (the loader then ignores DT_RPATH), else DT_RPATH; split on `:`. */
      readonly searchPaths: readonly string[];
    };

/** A file whose magic claims a format but whose structure does not hold: never "not a binary". */
export class MalformedBinaryError extends Error {
  override readonly name = 'MalformedBinaryError';
}

const MH_MAGIC = 0xfeedface;
const MH_MAGIC_64 = 0xfeedfacf;
const MH_CIGAM = 0xcefaedfe;
const MH_CIGAM_64 = 0xcffaedfe;
const FAT_MAGIC = 0xcafebabe;
const FAT_MAGIC_64 = 0xcafebabf;
const MH_EXECUTE = 2;
const LC_LOAD_DYLIB = 0xc;
const LC_LOAD_WEAK_DYLIB = 0x80000018;
const LC_RPATH = 0x8000001c;
const LC_REEXPORT_DYLIB = 0x8000001f;
const LC_LAZY_LOAD_DYLIB = 0x20;
const LC_LOAD_UPWARD_DYLIB = 0x80000023;
const DYLIB_LOADS = new Set([
  LC_LOAD_DYLIB,
  LC_LOAD_WEAK_DYLIB,
  LC_REEXPORT_DYLIB,
  LC_LAZY_LOAD_DYLIB,
  LC_LOAD_UPWARD_DYLIB,
]);
const MAX_FAT_ARCHES = 30;

const PT_LOAD = 1;
const PT_DYNAMIC = 2;
const PT_INTERP = 3;
const DT_NULL = 0n;
const DT_NEEDED = 1n;
const DT_STRTAB = 5n;
const DT_RPATH = 15n;
const DT_RUNPATH = 29n;

export const DEFAULT_DEVENV_GC_ROOT = 'tooling/direnv/.devenv/gc/shell';

function exactly(read: ReadAt, offset: number, length: number, what: string): DataView {
  const bytes = read(offset, length);
  if (bytes.length !== length) throw new MalformedBinaryError(`${what} at ${offset} runs past the end of the file`);
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

function cString(view: DataView, offset: number, what: string): string {
  const bytes = new Uint8Array(view.buffer, view.byteOffset, view.byteLength);
  if (offset >= bytes.length) throw new MalformedBinaryError(`${what} string offset ${offset} is outside its command`);
  const end = bytes.indexOf(0, offset);
  return new TextDecoder('utf-8', { fatal: true }).decode(bytes.subarray(offset, end === -1 ? bytes.length : end));
}

function machOSlice(read: ReadAt, base: number): { executable: boolean; loads: string[]; rpaths: string[] } {
  const raw = exactly(read, base, 4, 'Mach-O magic').getUint32(0, false);
  const little = raw === MH_CIGAM || raw === MH_CIGAM_64;
  const wide = raw === MH_MAGIC_64 || raw === MH_CIGAM_64;
  if (!little && raw !== MH_MAGIC && raw !== MH_MAGIC_64) {
    throw new MalformedBinaryError(`a universal slice at ${base} is not a Mach-O image`);
  }
  const headerSize = wide ? 32 : 28;
  const header = exactly(read, base, headerSize, 'Mach-O header');
  const filetype = header.getUint32(12, little);
  const ncmds = header.getUint32(16, little);
  const sizeofcmds = header.getUint32(20, little);
  const commands = exactly(read, base + headerSize, sizeofcmds, 'Mach-O load commands');
  const loads: string[] = [];
  const rpaths: string[] = [];
  let at = 0;
  for (let index = 0; index < ncmds; index += 1) {
    if (at + 8 > sizeofcmds) throw new MalformedBinaryError(`load command ${index} runs past sizeofcmds`);
    const cmd = commands.getUint32(at, little);
    const cmdsize = commands.getUint32(at + 4, little);
    if (cmdsize < 8 || at + cmdsize > sizeofcmds) {
      throw new MalformedBinaryError(`load command ${index} has size ${cmdsize}`);
    }
    const command = new DataView(commands.buffer, commands.byteOffset + at, cmdsize);
    if (DYLIB_LOADS.has(cmd)) loads.push(cString(command, command.getUint32(8, little), 'dylib'));
    else if (cmd === LC_RPATH) rpaths.push(cString(command, command.getUint32(8, little), 'rpath'));
    at += cmdsize;
  }
  return { executable: filetype === MH_EXECUTE, loads, rpaths };
}

function machO(read: ReadAt, magic: number): Binary | null {
  if (magic === FAT_MAGIC || magic === FAT_MAGIC_64) {
    const count = exactly(read, 4, 4, 'universal header').getUint32(0, false);
    if (count === 0 || count > MAX_FAT_ARCHES) return null;
    const entry = magic === FAT_MAGIC_64 ? 32 : 20;
    const arches = exactly(read, 8, count * entry, 'universal arch table');
    const slices = Array.from({ length: count }, (_, index) => {
      const at = index * entry;
      const offset =
        magic === FAT_MAGIC_64 ? Number(arches.getBigUint64(at + 8, false)) : arches.getUint32(at + 8, false);
      return machOSlice(read, offset);
    });
    return {
      format: 'mach-o',
      executable: slices.some((slice) => slice.executable),
      loads: [...new Set(slices.flatMap((slice) => slice.loads))],
      rpaths: [...new Set(slices.flatMap((slice) => slice.rpaths))],
    };
  }
  return { format: 'mach-o', ...machOSlice(read, 0) };
}

function elf(read: ReadAt): Binary {
  const ident = exactly(read, 0, 16, 'ELF identification');
  const wide = ident.getUint8(4) === 2;
  const little = ident.getUint8(5) === 1;
  if (ident.getUint8(4) !== 1 && !wide) throw new MalformedBinaryError(`ELF class ${ident.getUint8(4)}`);
  if (ident.getUint8(5) !== 2 && !little) throw new MalformedBinaryError(`ELF data encoding ${ident.getUint8(5)}`);
  const header = exactly(read, 0, wide ? 64 : 52, 'ELF header');
  const word = (view: DataView, at: number) =>
    wide ? Number(view.getBigUint64(at, little)) : view.getUint32(at, little);
  const phoff = word(header, wide ? 0x20 : 0x1c);
  const phentsize = header.getUint16(wide ? 0x36 : 0x2a, little);
  const phnum = header.getUint16(wide ? 0x38 : 0x2c, little);
  const segments: { type: number; offset: number; vaddr: number; filesz: number }[] = [];
  if (phnum > 0) {
    const table = exactly(read, phoff, phentsize * phnum, 'ELF program headers');
    for (let index = 0; index < phnum; index += 1) {
      const at = index * phentsize;
      segments.push({
        type: table.getUint32(at, little),
        offset: word(table, at + (wide ? 8 : 4)),
        vaddr: word(table, at + (wide ? 16 : 8)),
        filesz: word(table, at + (wide ? 32 : 16)),
      });
    }
  }
  const interp = segments.find((segment) => segment.type === PT_INTERP);
  const interpreter =
    interp === undefined ? null : cString(exactly(read, interp.offset, interp.filesz, 'PT_INTERP'), 0, 'PT_INTERP');
  const dynamic = segments.find((segment) => segment.type === PT_DYNAMIC);
  if (dynamic === undefined) return { format: 'elf', interpreter, needed: [], searchPaths: [] };

  const table = exactly(read, dynamic.offset, dynamic.filesz, 'PT_DYNAMIC');
  const entry = wide ? 16 : 8;
  const entries: { tag: bigint; value: number }[] = [];
  for (let at = 0; at + entry <= dynamic.filesz; at += entry) {
    const tag = wide ? table.getBigInt64(at, little) : BigInt(table.getInt32(at, little));
    if (tag === DT_NULL) break;
    entries.push({ tag, value: word(table, at + entry / 2) });
  }
  const strtab = entries.find(({ tag }) => tag === DT_STRTAB);
  const named = entries.filter(({ tag }) => tag === DT_NEEDED || tag === DT_RPATH || tag === DT_RUNPATH);
  if (named.length === 0) return { format: 'elf', interpreter, needed: [], searchPaths: [] };
  if (strtab === undefined) throw new MalformedBinaryError('PT_DYNAMIC names libraries but has no DT_STRTAB');
  const load = segments.find(
    ({ type, vaddr, filesz }) => type === PT_LOAD && vaddr <= strtab.value && strtab.value < vaddr + filesz,
  );
  if (load === undefined) throw new MalformedBinaryError(`DT_STRTAB ${strtab.value} is in no PT_LOAD segment`);
  const strtabOffset = load.offset + (strtab.value - load.vaddr);
  const strtabView = exactly(read, strtabOffset, load.filesz - (strtab.value - load.vaddr), 'DT_STRTAB');
  const text = (tag: bigint) =>
    named.filter((entryItem) => entryItem.tag === tag).map(({ value }) => cString(strtabView, value, 'dynamic'));
  const runpath = text(DT_RUNPATH);
  const search = (runpath.length > 0 ? runpath : text(DT_RPATH)).flatMap((list) => list.split(':'));
  return { format: 'elf', interpreter, needed: text(DT_NEEDED), searchPaths: search.filter((path) => path !== '') };
}

/** The load metadata of a Mach-O or ELF file, or null for any other file. */
export function parseBinary(read: ReadAt): Binary | null {
  const head = read(0, 4);
  if (head.length < 4) return null;
  const magic = new DataView(head.buffer, head.byteOffset, 4).getUint32(0, false);
  if (magic === 0x7f454c46) return elf(read);
  if ([MH_MAGIC, MH_MAGIC_64, MH_CIGAM, MH_CIGAM_64, FAT_MAGIC, FAT_MAGIC_64].includes(magic)) {
    return machO(read, magic);
  }
  return null;
}

const STORE = '/nix/store/';

/** The Nix store path (`/nix/store/<hash>-<name>`) holding `path`, or null outside the store. */
export function storePathOf(path: string): string | null {
  if (!path.startsWith(STORE)) return null;
  const name = path.slice(STORE.length).split('/')[0];
  return name === undefined || name === '' ? null : STORE + name;
}

const MACOS_SYSTEM = ['/usr/lib/', '/System/Library/'];
const LINUX_DEFAULT_DIRECTORIES = [
  '/lib',
  '/usr/lib',
  '/lib64',
  '/usr/lib64',
  '/lib/x86_64-linux-gnu',
  '/usr/lib/x86_64-linux-gnu',
  '/lib/aarch64-linux-gnu',
  '/usr/lib/aarch64-linux-gnu',
];

export interface Loader {
  readonly path: string | null;
  readonly directories: readonly string[];
}

export interface Loaders {
  readonly of: (interpreter: string) => Loader;
  readonly host: Loader;
}

export const FHS_LOADER: Loader = { path: null, directories: LINUX_DEFAULT_DIRECTORIES };

export interface ClosureWorld {
  readonly realpath: (path: string) => string | null;
  readonly declared: ReadonlySet<string>;
  readonly inside: (path: string) => boolean;
  readonly loaders: Loaders;
}

export type Placement =
  | { readonly kind: 'inside'; readonly path: string }
  | { readonly kind: 'declared'; readonly storePath: string }
  | { readonly kind: 'os'; readonly path: string }
  | { readonly kind: 'undeclared-store'; readonly storePath: string; readonly present: boolean }
  | { readonly kind: 'outside'; readonly path: string }
  | { readonly kind: 'unresolved'; readonly candidates: readonly string[] };

const REFUSED: Record<Placement['kind'], boolean> = {
  inside: false,
  declared: false,
  os: false,
  'undeclared-store': true,
  outside: true,
  unresolved: true,
};
export const isRefusedPlacement = (placement: Placement): boolean => REFUSED[placement.kind];

function place(path: string, world: ClosureWorld, os: (path: string) => boolean): Placement {
  const real = world.realpath(path);
  const store = storePathOf(real ?? path);
  if (store !== null) {
    return world.declared.has(store)
      ? { kind: 'declared', storePath: store }
      : { kind: 'undeclared-store', storePath: store, present: real !== null };
  }
  if (real !== null && world.inside(real)) return { kind: 'inside', path: real };
  if (os(path)) return { kind: 'os', path };
  return real === null ? { kind: 'unresolved', candidates: [path] } : { kind: 'outside', path: real };
}

const macosSystem = (path: string) => MACOS_SYSTEM.some((prefix) => path.startsWith(prefix));

export interface BinaryDependency {
  readonly named: string;
  readonly placement: Placement;
}

/** Resolve every dynamic dependency of the binary at canonical path `file`. */
export function binaryDependencies(file: string, binary: Binary, world: ClosureWorld): BinaryDependency[] {
  const directory = dirname(file);
  if (binary.format === 'mach-o') {
    const expand = (path: string): string | null => {
      if (path.startsWith('@loader_path/')) return join(directory, path.slice('@loader_path/'.length));
      if (path.startsWith('@executable_path/')) {
        return binary.executable ? join(directory, path.slice('@executable_path/'.length)) : null;
      }
      return isAbsolute(path) ? path : null;
    };
    const rpaths = binary.rpaths.map((rpath) => ({ named: rpath, path: expand(rpath) }));
    const judged: BinaryDependency[] = [];
    for (const { named, path } of rpaths) {
      if (path !== null && storePathOf(path) !== null) {
        judged.push({ named, placement: place(path, world, macosSystem) });
      }
    }
    for (const load of binary.loads) {
      if (load.startsWith('@rpath/')) {
        const leaf = load.slice('@rpath/'.length);
        const candidates = rpaths.flatMap(({ path }) => (path === null ? [] : [join(path, leaf)]));
        const hit = candidates.find((candidate) => macosSystem(candidate) || world.realpath(candidate) !== null);
        judged.push({
          named: load,
          placement: hit === undefined ? { kind: 'unresolved', candidates } : place(hit, world, macosSystem),
        });
        continue;
      }
      const path = expand(load);
      judged.push({
        named: load,
        placement: path === null ? { kind: 'unresolved', candidates: [load] } : place(path, world, macosSystem),
      });
    }
    return judged;
  }

  const origin = (path: string) => path.replace(/\$(?:ORIGIN|\{ORIGIN\})/g, directory);
  const searchPaths = binary.searchPaths.map((named) => ({ named, path: origin(named) }));
  const linuxDefault = (path: string) => LINUX_DEFAULT_DIRECTORIES.includes(dirname(path));
  const { interpreter } = binary;
  const loader = interpreter === null ? world.loaders.host : world.loaders.of(interpreter);
  const judged: BinaryDependency[] = [];
  if (interpreter !== null) {
    judged.push({ named: interpreter, placement: place(interpreter, world, linuxDefault) });
  }
  for (const { named, path } of searchPaths) {
    if (storePathOf(path) !== null) judged.push({ named, placement: place(path, world, linuxDefault) });
  }
  for (const soname of binary.needed) {
    if (soname.includes('/')) {
      judged.push({ named: soname, placement: place(resolve(directory, soname), world, linuxDefault) });
      continue;
    }
    if (loader.path !== null && basename(loader.path) === soname) {
      judged.push({ named: soname, placement: place(loader.path, world, linuxDefault) });
      continue;
    }
    const candidates = [...searchPaths.map(({ path }) => path), ...loader.directories].map((path) =>
      join(path, soname),
    );
    const hit = candidates.find((candidate) => world.realpath(candidate) !== null);
    judged.push({
      named: soname,
      placement: hit === undefined ? { kind: 'unresolved', candidates } : place(hit, world, linuxDefault),
    });
  }
  return judged;
}

const GLOB_SYNTAX = /[*?[\]{}!]/;

export interface TargetOutputPatterns {
  readonly project: string;
  readonly target: string;
  readonly outputs: readonly string[];
}

export function targetOutputPatterns(graph: ProjectGraph): TargetOutputPatterns[] {
  const found: TargetOutputPatterns[] = [];
  for (const [project, node] of Object.entries(graph.nodes).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
    for (const [target, configuration] of Object.entries(node.data.targets ?? {})) {
      if ((configuration.outputs ?? []).length === 0) continue;
      const outputs = new Set<string>();
      for (const name of taskConfigurations(configuration)) {
        for (const output of getOutputsForTargetAndConfiguration({ project, target, configuration: name }, {}, node)) {
          outputs.add(output);
        }
      }
      found.push({ project, target, outputs: [...outputs].sort() });
    }
  }
  return found;
}

interface Member {
  readonly path: string;
  readonly kind: 'file' | 'symlink' | 'directory';
}

function isMissing(error: unknown): boolean {
  return error instanceof Error && 'code' in error && (error.code === 'ENOENT' || error.code === 'ENOTDIR');
}

function lstatOrNull(path: string) {
  try {
    return lstatSync(path);
  } catch (error) {
    if (isMissing(error)) return null;
    throw error;
  }
}

function* walk(directory: string): Generator<string> {
  const stats = lstatOrNull(directory);
  if (stats === null) return;
  yield directory;
  if (!stats.isDirectory()) return;
  for (const entry of readdirSync(directory).sort()) yield* walk(join(directory, entry));
}

function members(root: string, { outputs }: TargetOutputPatterns): Member[] {
  const include = outputs.filter((output) => !output.startsWith('!'));
  const exclude = outputs
    .filter((output) => output.startsWith('!'))
    .map((output) => new Minimatch(output.slice(1), { dot: true }));
  const excluded = (path: string) => exclude.some((glob) => glob.match(relative(root, path)));
  const found = new Map<string, Member>();
  const add = (path: string) => {
    if (excluded(path) || found.has(path)) return;
    const stats = lstatOrNull(path);
    if (stats === null) return;
    found.set(path, {
      path,
      kind: stats.isSymbolicLink() ? 'symlink' : stats.isDirectory() ? 'directory' : 'file',
    });
  };
  for (const output of include) {
    if (!GLOB_SYNTAX.test(output)) {
      add(join(root, output));
      continue;
    }
    const segments = output.split('/');
    const literal = segments.findIndex((segment) => GLOB_SYNTAX.test(segment));
    const base = join(root, ...segments.slice(0, literal));
    const glob = new Minimatch(output, { dot: true });
    for (const path of walk(base)) if (glob.match(relative(root, path))) add(path);
  }
  return [...found.values()];
}

export function canonicalPath(path: string): string | null {
  try {
    return realpathSync(path);
  } catch (error) {
    if (isMissing(error)) return null;
    throw error;
  }
}

export function readBinaryFile(path: string): Binary | null {
  const fd = openSync(path, 'r');
  try {
    const read: ReadAt = (offset, length) => {
      const buffer = new Uint8Array(length);
      let filled = 0;
      while (filled < length) {
        const count = readSync(fd, buffer, filled, length - filled, offset + filled);
        if (count === 0) break;
        filled += count;
      }
      return buffer.subarray(0, filled);
    };
    return parseBinary(read);
  } finally {
    closeSync(fd);
  }
}

export interface OutputClosureFinding {
  readonly task: string;
  readonly file: string;
  readonly named: string;
  readonly placement: Placement;
}

export interface OutputClosureVerdict {
  readonly findings: readonly OutputClosureFinding[];
  readonly targets: number;
  readonly files: number;
  readonly binaries: number;
  readonly dependencies: Readonly<Record<Placement['kind'], number>>;
}

/** Judge every declared output of every target in `graph` that exists on disk under `root`. */
export function judgeOutputClosure(
  graph: ProjectGraph,
  root: string,
  declared: ReadonlySet<string>,
  loaders: Loaders,
): OutputClosureVerdict {
  const findings: OutputClosureFinding[] = [];
  const counts: Record<Placement['kind'], number> = {
    inside: 0,
    declared: 0,
    os: 0,
    'undeclared-store': 0,
    outside: 0,
    unresolved: 0,
  };
  let files = 0;
  let binaries = 0;
  const targets = targetOutputPatterns(graph);
  for (const outputs of targets) {
    const task = `${outputs.project}:${outputs.target}`;
    const declaredMembers = members(root, outputs);
    const roots = declaredMembers.flatMap(({ path }) => {
      const real = canonicalPath(path);
      return real === null ? [] : [real];
    });
    const inside = (path: string) => roots.some((member) => path === member || path.startsWith(member + sep));
    const world: ClosureWorld = { realpath: canonicalPath, declared, inside, loaders };
    const judge = (file: string, named: string, placement: Placement) => {
      counts[placement.kind] += 1;
      if (isRefusedPlacement(placement)) findings.push({ task, file: relative(root, file), named, placement });
    };
    const seen = new Set<string>();
    for (const member of declaredMembers) {
      for (const path of member.kind === 'directory' ? walk(member.path) : [member.path]) {
        if (seen.has(path)) continue;
        seen.add(path);
        const stats = lstatSync(path);
        if (stats.isSymbolicLink()) {
          files += 1;
          const target = resolve(dirname(path), readlinkSync(path));
          const real = canonicalPath(target);
          if (real !== null && inside(real)) continue;
          judge(
            path,
            readlinkSync(path),
            place(target, world, () => false),
          );
          continue;
        }
        if (!stats.isFile()) continue;
        files += 1;
        const binary = readBinaryFile(path);
        if (binary === null) continue;
        binaries += 1;
        for (const { named, placement } of binaryDependencies(canonicalPath(path) ?? path, binary, world)) {
          judge(path, named, placement);
        }
      }
    }
  }
  return { findings, targets: targets.length, files, binaries, dependencies: counts };
}

function loadsOf(path: string, world: ClosureWorld): Binary | string | null {
  let binary: Binary | null;
  try {
    binary = readBinaryFile(path);
  } catch (error) {
    if (error instanceof MalformedBinaryError) return error.message;
    throw error;
  }
  if (binary !== null) binaryDependencies(world.realpath(path) ?? path, binary, world);
  return binary;
}

/** Canonical document of everything `judgeOutputClosure` reads, for `--key` runtime-input caching. */
export function judgedOutputClosureWorld(
  graph: ProjectGraph,
  root: string,
  loaders: Loaders,
  gcRootRelativePath = DEFAULT_DEVENV_GC_ROOT,
): unknown {
  const answers = new Map<string, string | null>();
  const realpath = (path: string): string | null => {
    const known = answers.get(path);
    if (known !== undefined) return known;
    const real = canonicalPath(path);
    answers.set(path, real);
    return real;
  };
  const world: ClosureWorld = { realpath, declared: new Set(), inside: () => false, loaders };
  const targets = targetOutputPatterns(graph).map((outputs) => {
    const files: unknown[] = [];
    for (const member of members(root, outputs)) {
      realpath(member.path);
      for (const path of member.kind === 'directory' ? walk(member.path) : [member.path]) {
        const stats = lstatSync(path);
        const at = relative(root, path);
        if (stats.isSymbolicLink()) {
          const link = readlinkSync(path);
          realpath(resolve(dirname(path), link));
          files.push([at, 'symlink', link]);
        } else if (stats.isFile()) {
          files.push([at, 'file', loadsOf(path, world)]);
        } else {
          files.push([at, 'directory']);
        }
      }
    }
    return [`${outputs.project}:${outputs.target}`, outputs.outputs, files];
  });
  return {
    targets,
    answers: [...answers].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
    shell: canonicalPath(join(root, gcRootRelativePath)),
    runtime: realpathSync(process.execPath),
    platform: `${process.platform}-${process.arch}`,
  };
}

export function describeOutputClosureFinding({ task, file, named, placement }: OutputClosureFinding): string {
  const why = (() => {
    switch (placement.kind) {
      case 'undeclared-store':
        return `${placement.storePath} is not in the devenv shell's closure${placement.present ? '' : ' and is already gone from the store'}`;
      case 'outside':
        return `resolves to ${placement.path}, outside the target's outputs, the devenv closure and the OS`;
      case 'unresolved':
        return `resolves nowhere (tried ${placement.candidates.join(', ')})`;
      case 'inside':
      case 'declared':
      case 'os':
        return `passes (${placement.kind})`;
    }
  })();
  return `error[OUTPUT-CLOSURE]: ${task} ${file} loads ${named}: ${why}`;
}

/** Query the Nix store closure kept alive by the checkout's devenv shell GC root. */
export function devenvClosure(checkout: string, gcRootRelativePath = DEFAULT_DEVENV_GC_ROOT): ReadonlySet<string> {
  const root = join(checkout, gcRootRelativePath);
  try {
    statSync(root);
  } catch (error) {
    if (isMissing(error)) throw new Error(`${root} is missing: the devenv shell has no GC root to declare its closure`);
    throw error;
  }
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: local nix-store closure query against the local store database with no network access
  const run = spawnSync('nix-store', ['--query', '--requisites', root], {
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  if (run.status !== 0) {
    throw new Error(`nix-store --query --requisites ${root} failed (exit ${run.status ?? run.signal}): ${run.stderr}`);
  }
  const paths = run.stdout.split('\n').filter((line) => line !== '');
  const malformed = paths.find((path) => storePathOf(path) !== path);
  if (malformed !== undefined) throw new Error(`nix-store listed ${malformed}, which is not a store path`);
  if (paths.length === 0) throw new Error(`nix-store listed an empty closure for ${root}`);
  return new Set(paths);
}

const SYSTEM_DIRECTORY = /^path\.system_dirs\[0x[0-9a-f]+\]=(.*)$/;
const QUOTED_PATH = /^"(\/[^"\\]*)"$/;

/** Parse `ld.so --list-diagnostics` output for compiled-in `path.system_dirs` entries. */
export function loaderSystemDirectories(diagnostics: string): string[] {
  const directories = diagnostics.split('\n').flatMap((line) => {
    const value = SYSTEM_DIRECTORY.exec(line)?.[1];
    if (value === undefined) return [];
    const path = QUOTED_PATH.exec(value)?.[1];
    if (path === undefined) throw new Error(`malformed loader diagnostics line: ${line}`);
    return [path.replace(/\/+$/, '')];
  });
  if (directories.length === 0) throw new Error('loader diagnostics name no path.system_dirs');
  return directories;
}

/** Build the host's ELF dynamic loader resolver (`ld.so --list-diagnostics` on Linux, slibdir fallback elsewhere). */
export function shellLoaders(): Loaders {
  const shell = readBinaryFile(realpathSync(process.execPath));
  const runsElf = shell?.format === 'elf';
  const ask = (interpreter: string): Loader => {
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: local dynamic loader diagnostic query that prints compiled-in paths and exits immediately
    const run = spawnSync(interpreter, ['--list-diagnostics'], { encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 });
    if (run.status !== 0) {
      throw new Error(`${interpreter} --list-diagnostics failed (exit ${run.status ?? run.signal}): ${run.stderr}`);
    }
    try {
      return { path: interpreter, directories: loaderSystemDirectories(run.stdout) };
    } catch (error) {
      throw new Error(`${interpreter} --list-diagnostics: ${error instanceof Error ? error.message : String(error)}`);
    }
  };
  const known = new Map<string, Loader>();
  const of = (interpreter: string): Loader => {
    const cached = known.get(interpreter);
    if (cached !== undefined) return cached;
    const loader =
      storePathOf(interpreter) === null
        ? { path: interpreter, directories: LINUX_DEFAULT_DIRECTORIES }
        : canonicalPath(interpreter) === null
          ? { path: interpreter, directories: [] }
          : runsElf
            ? ask(interpreter)
            : { path: interpreter, directories: [dirname(interpreter)] };
    known.set(interpreter, loader);
    return loader;
  };
  const host = shell?.format === 'elf' && shell.interpreter !== null ? of(shell.interpreter) : FHS_LOADER;
  return { of, host };
}
