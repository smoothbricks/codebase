/** Shared artifact target naming conventions and ISA-aware TargetPlatform helpers; no graph construction or filesystem imports. */
export const MACOS_PLATFORM_TARGET_GLOBS = ['*-macos', '*-ios'] as const;
export const LINUX_PLATFORM_TARGET_GLOBS = ['*-linux'] as const;
export const PLATFORM_TARGET_GLOBS = [...MACOS_PLATFORM_TARGET_GLOBS, ...LINUX_PLATFORM_TARGET_GLOBS] as const;

/**
 * The Nx configuration that builds what ships. A cargo build target's default
 * options compile cargo's `dev` profile, which every local build, test and
 * gate shares; this configuration adds `--release`. Only release tooling
 * selects it, so a shipped artifact is the only thing compiled twice.
 */
export const RELEASE_CONFIGURATION = 'production';

/**
 * Canonical LLVM 23 ISA equivalence classes across Apple Silicon, x86-64, and ARM64 Neoverse.
 * Physical host CPUs sharing an identical LLVM instruction feature set collapse to the lowest
 * canonical class to eliminate duplicate cross-builds:
 * - Apple Silicon: `apple-m1`, `apple-m2` (`apple-m3` variants share M2's LLVM feature set:
 *   BF16, BTI, FRINT, I8MM and collapse to `apple-m2`), `apple-m4`, and `apple-m5` (distinct
 *   monotonic tiers; Pro/Max/Ultra variants alias their base generation).
 * - x86-64: `baseline` (`x86-64` / `x86-64-v1` / `generic`), `x86-64-v2`, `x86-64-v3`,
 *   and `x86-64-v4` (strictly monotonic microarchitecture levels).
 * - Linux ARM64 (Neoverse): `neoverse-n1`, `neoverse-n2`, `neoverse-v1`, and `neoverse-v2`
 *   (partial order where `neoverse-v2` satisfies `n1`, `v1`, and `n2`, while `n2` and `v1` are
 *   incomparable).
 */
export type CanonicalIsaClass =
  | 'apple-m1'
  | 'apple-m2'
  | 'apple-m4'
  | 'apple-m5'
  | 'baseline'
  | 'x86-64-v2'
  | 'x86-64-v3'
  | 'x86-64-v4'
  | 'neoverse-n1'
  | 'neoverse-n2'
  | 'neoverse-v1'
  | 'neoverse-v2';

export interface ParsedTargetPlatform {
  readonly os: string;
  readonly arch: string;
  /** Base `<os>-<arch>` (or `wasm32-unknown-unknown`) without any `@<isa_class>` suffix. */
  readonly base: string;
  /** Canonicalized ISA equivalence class when explicitly specified. */
  readonly isaClass?: CanonicalIsaClass;
  /** Canonical `<os>-<arch>[@<isa_class>]` string. */
  readonly canonical: string;
}

export interface TargetCpuFlagOptions {
  /**
   * Nx configuration name. In `production`, targets without an explicit `@<isa_class>` always use
   * the portable baseline (`apple-m1` / `baseline`) and ignore ambient env overrides, whereas
   * targets that explicitly declare `@<isa_class>` (e.g. `darwin-arm64@apple-m5`) emit that ISA.
   */
  readonly configuration?: string;
  /** Optional environment to read `SMOO_TARGET_CPU` / `SCRIPTC_TARGET_CPU` for dev/fleet native builds. */
  readonly env?: Readonly<NodeJS.ProcessEnv>;
}

export interface ParsedTargetNamePlatform {
  /** Target prefix before `-<arch>-<targetFamily>[-<tier>]` or `-<targetFamily>[-<tier>]`. */
  readonly prefix: string;
  readonly family: 'darwin' | 'linux';
  readonly targetFamily: 'macos' | 'linux';
  readonly arch?: 'arm64' | 'x64';
  readonly isaClass?: CanonicalIsaClass;
}

export interface HostCanonicalPlatformProbes {
  readonly platform?: string;
  readonly arch?: string;
  readonly readSysctl?: (key: string) => string | null;
  readonly readCpuInfo?: () => string | null;
}

const CPU_ALIASES: Readonly<Record<string, CanonicalIsaClass>> = {
  'apple-m1': 'apple-m1',
  'apple-m1-pro': 'apple-m1',
  'apple-m1-max': 'apple-m1',
  'apple-m1-ultra': 'apple-m1',
  'apple-m2': 'apple-m2',
  'apple-m2-pro': 'apple-m2',
  'apple-m2-max': 'apple-m2',
  'apple-m2-ultra': 'apple-m2',
  // M3 shares the exact same LLVM ISA feature set as M2 (BF16, BTI, FRINT, I8MM).
  'apple-m3': 'apple-m2',
  'apple-m3-pro': 'apple-m2',
  'apple-m3-max': 'apple-m2',
  'apple-m3-ultra': 'apple-m2',
  'apple-m4': 'apple-m4',
  'apple-m4-pro': 'apple-m4',
  'apple-m4-max': 'apple-m4',
  'apple-m4-ultra': 'apple-m4',
  'apple-m5': 'apple-m5',
  'apple-m5-pro': 'apple-m5',
  'apple-m5-max': 'apple-m5',
  'apple-m5-ultra': 'apple-m5',
  baseline: 'baseline',
  generic: 'baseline',
  'x86-64': 'baseline',
  x86_64: 'baseline',
  'x86-64-v1': 'baseline',
  'x86-64-v2': 'x86-64-v2',
  x86_64_v2: 'x86-64-v2',
  'x86-64-v3': 'x86-64-v3',
  x86_64_v3: 'x86-64-v3',
  'x86-64-v4': 'x86-64-v4',
  x86_64_v4: 'x86-64-v4',
  'neoverse-n1': 'neoverse-n1',
  'neoverse-n2': 'neoverse-n2',
  'neoverse-v1': 'neoverse-v1',
  'neoverse-v2': 'neoverse-v2',
};

const APPLE_SILICON_RANK: Readonly<Record<string, number>> = {
  'apple-m1': 1,
  'apple-m2': 2,
  'apple-m4': 4,
  'apple-m5': 5,
};

const X86_64_RANK: Readonly<Record<string, number>> = {
  baseline: 0,
  'x86-64-v2': 2,
  'x86-64-v3': 3,
  'x86-64-v4': 4,
};

const NEOVERSE_SATISFIES: Readonly<Record<string, ReadonlySet<CanonicalIsaClass>>> = {
  'neoverse-n1': new Set<CanonicalIsaClass>(['baseline', 'neoverse-n1']),
  'neoverse-v1': new Set<CanonicalIsaClass>(['baseline', 'neoverse-n1', 'neoverse-v1']),
  'neoverse-n2': new Set<CanonicalIsaClass>(['baseline', 'neoverse-n1', 'neoverse-n2']),
  'neoverse-v2': new Set<CanonicalIsaClass>(['baseline', 'neoverse-n1', 'neoverse-v1', 'neoverse-n2', 'neoverse-v2']),
};

const ISA_TIER_SUFFIXES: readonly (readonly [suffix: string, isaClass: CanonicalIsaClass])[] = [
  ['neoverse-v2', 'neoverse-v2'],
  ['neoverse-v1', 'neoverse-v1'],
  ['neoverse-n2', 'neoverse-n2'],
  ['neoverse-n1', 'neoverse-n1'],
  ['m5', 'apple-m5'],
  ['m4', 'apple-m4'],
  ['m2', 'apple-m2'],
  ['v4', 'x86-64-v4'],
  ['v3', 'x86-64-v3'],
  ['v2', 'x86-64-v2'],
];

const ISA_CLASS_TO_SUFFIX: Readonly<Partial<Record<CanonicalIsaClass, string>>> = {
  'apple-m2': 'm2',
  'apple-m4': 'm4',
  'apple-m5': 'm5',
  'x86-64-v2': 'v2',
  'x86-64-v3': 'v3',
  'x86-64-v4': 'v4',
  'neoverse-n1': 'neoverse-n1',
  'neoverse-n2': 'neoverse-n2',
  'neoverse-v1': 'neoverse-v1',
  'neoverse-v2': 'neoverse-v2',
};

/**
 * Short directory/target suffix for a non-baseline ISA tier (e.g. `apple-m5` -> `m5`, `x86-64-v3` -> `v3`).
 * Portable baseline tiers (`apple-m1`, `baseline`, or omitted) return `''`.
 */
export function isaTierSuffix(isaClass?: CanonicalIsaClass): string {
  if (isaClass === undefined) return '';
  return ISA_CLASS_TO_SUFFIX[isaClass] ?? '';
}

/** Inverse of `isaTierSuffix`: maps `m5` -> `apple-m5`, `v3` -> `x86-64-v3`, etc. */
export function parseIsaTierSuffix(suffix: string): CanonicalIsaClass | undefined {
  const normalized = suffix.trim().toLowerCase();
  for (const [candidate, isaClass] of ISA_TIER_SUFFIXES) {
    if (candidate === normalized) return isaClass;
  }
  return undefined;
}

/** Numeric rank within a platform's ISA family for selecting the highest compatible tier. */
export function isaTierRank(isaClass?: CanonicalIsaClass): number {
  if (isaClass === undefined || isaClass === 'baseline') return 0;
  const apple = APPLE_SILICON_RANK[isaClass];
  if (apple !== undefined) return apple;
  const x86 = X86_64_RANK[isaClass];
  if (x86 !== undefined) return x86;
  const neoverse = NEOVERSE_SATISFIES[isaClass];
  if (neoverse !== undefined) return neoverse.size;
  return 0;
}

/**
 * Collapse a physical CPU name or alias to its canonical LLVM ISA equivalence class.
 * Notably collapses `apple-m3` -> `apple-m2` while keeping `apple-m1`, `apple-m2`, `apple-m4`,
 * `apple-m5`, `baseline`, `x86-64-v2|v3|v4`, and `neoverse-n1|n2|v1|v2` distinct.
 */
export function canonicalizeTargetCpu(cpu: string): CanonicalIsaClass {
  const normalized = cpu.trim().toLowerCase();
  const canonical = CPU_ALIASES[normalized];
  if (canonical === undefined) {
    throw new Error(`Unsupported target CPU / ISA class: ${JSON.stringify(cpu)}`);
  }
  return canonical;
}

/**
 * Parse a canonical `<os>-<arch>[@<isa_class>]` platform identifier (or `wasm32-unknown-unknown`).
 */
export function parseTargetPlatform(raw: string): ParsedTargetPlatform {
  const trimmed = raw.trim();
  if (trimmed.length === 0 || trimmed === 'host') {
    throw new Error(`Invalid target platform ${JSON.stringify(raw)}; expected <os>-<arch>[@<isa_class>]`);
  }
  const atIndex = trimmed.indexOf('@');
  if (atIndex !== -1 && trimmed.indexOf('@', atIndex + 1) !== -1) {
    throw new Error(`Invalid target platform ${JSON.stringify(raw)}; multiple '@' ISA separators`);
  }
  const basePart = (atIndex === -1 ? trimmed : trimmed.slice(0, atIndex)).toLowerCase();
  const rawIsa = atIndex === -1 ? undefined : trimmed.slice(atIndex + 1);
  if (rawIsa !== undefined && rawIsa.trim().length === 0) {
    throw new Error(`Invalid target platform ${JSON.stringify(raw)}; empty ISA class after '@'`);
  }

  let os: string;
  let arch: string;
  if (basePart === 'wasm32-unknown-unknown') {
    os = 'wasm32';
    arch = 'unknown-unknown';
  } else {
    const dashIndex = basePart.indexOf('-');
    if (dashIndex <= 0 || dashIndex === basePart.length - 1) {
      throw new Error(`Invalid target platform ${JSON.stringify(raw)}; expected <os>-<arch>[@<isa_class>]`);
    }
    os = basePart.slice(0, dashIndex);
    arch = basePart.slice(dashIndex + 1);
  }

  const isaClass = rawIsa === undefined ? undefined : canonicalizeTargetCpu(rawIsa);
  if (isaClass !== undefined) {
    if (isaClass.startsWith('apple-m') && (os !== 'darwin' || (arch !== 'arm64' && arch !== 'any'))) {
      throw new Error(`ISA class ${isaClass} is only valid for darwin-arm64, got ${raw}`);
    }
    if (isaClass.startsWith('x86-64-') && arch !== 'x64' && arch !== 'any') {
      throw new Error(`ISA class ${isaClass} is only valid for x64 platforms, got ${raw}`);
    }
    if (isaClass.startsWith('neoverse-') && arch !== 'arm64' && arch !== 'any') {
      throw new Error(`ISA class ${isaClass} is only valid for arm64 platforms, got ${raw}`);
    }
  }

  const base = `${os}-${arch}`;
  return {
    os,
    arch,
    base,
    ...(isaClass === undefined ? {} : { isaClass }),
    canonical: isaClass === undefined ? base : `${base}@${isaClass}`,
  };
}

/** Format a canonical `<os>-<arch>[@<isa_class>]` platform identifier. */
export function formatTargetPlatform(base: string, isaClass?: string): string {
  const parsedBase = parseTargetPlatform(base).base;
  if (isaClass === undefined || isaClass.trim().length === 0) {
    return parsedBase;
  }
  return parseTargetPlatform(`${parsedBase}@${isaClass}`).canonical;
}

/** Strip any `@<isa_class>` suffix and return the base `<os>-<arch>` platform. */
export function platformBase(platform: string): string {
  return parseTargetPlatform(platform).base;
}

/**
 * Directory name under `dist/bin/` or `.cache/bin/` for a concrete platform.
 * Portable baselines keep `<os>-<arch>` (`darwin-arm64`, `linux-x64`); explicit ISA tiers
 * append `-<tier>` (`darwin-arm64-m5`, `linux-x64-v3`).
 */
export function platformBinDirectory(platform: string): string {
  const parsed = parseTargetPlatform(platform);
  const suffix = isaTierSuffix(parsed.isaClass);
  return suffix === '' ? parsed.base : `${parsed.base}-${suffix}`;
}

/**
 * Nx target suffix for a concrete platform (`arm64-macos`, `arm64-macos-m5`, `x64-linux-v3`).
 */
export function platformTargetSuffix(platform: string): string {
  const parsed = parseTargetPlatform(platform);
  const targetFamily = parsed.os === 'darwin' ? 'macos' : parsed.os === 'linux' ? 'linux' : null;
  if (targetFamily === null) {
    throw new Error(`Unsupported platform family for target suffix: ${platform}`);
  }
  const suffix = isaTierSuffix(parsed.isaClass);
  return suffix === '' ? `${parsed.arch}-${targetFamily}` : `${parsed.arch}-${targetFamily}-${suffix}`;
}

/** Portable baseline ISA class used for unmarked release builds and unmarked workers. */
export function defaultPortableTargetCpu(platform: string): CanonicalIsaClass {
  const parsed = parseTargetPlatform(platform);
  if (parsed.os === 'darwin' && parsed.arch === 'arm64') {
    return 'apple-m1';
  }
  return 'baseline';
}

/**
 * Resolve the effective concrete platform list for a package given optional workspace-level
 * `smoo.platforms` and package-level `smoo.platforms`.
 *
 * Rules:
 * - Explicit tiers only: never infers unlisted tiers (such as `apple-m2`, `apple-m3`, or `apple-m4`).
 * - Package-level `smoo.platforms` narrows (never explodes) the workspace list:
 *   - An untiered package entry like `darwin-arm64` inherits the workspace's declared `darwin-arm64@*`
 *     tiers (e.g. `darwin-arm64@apple-m1` + `darwin-arm64@apple-m5`).
 *   - A tiered package entry like `darwin-arm64@apple-m1` pins that exact tier.
 */
export function resolvePackagePlatforms(
  workspacePlatforms?: readonly string[],
  packagePlatforms?: readonly string[],
): string[] {
  const canonicalizeList = (entries: readonly string[] | undefined, source: string): ParsedTargetPlatform[] => {
    if (entries === undefined) return [];
    const out: ParsedTargetPlatform[] = [];
    for (const entry of entries) {
      if (entry.trim() === 'host') {
        throw new Error(`${source}: smoo.platforms must name concrete platforms`);
      }
      out.push(parseTargetPlatform(entry));
    }
    return out;
  };

  const ws = canonicalizeList(workspacePlatforms, 'workspace');
  const pkg = canonicalizeList(packagePlatforms, 'package');

  const dedupe = (items: readonly string[]): string[] => [...new Set(items)];

  if (pkg.length === 0) {
    return dedupe(ws.map((item) => item.canonical));
  }
  if (ws.length === 0) {
    return dedupe(pkg.map((item) => item.canonical));
  }

  const resolved: string[] = [];
  for (const entry of pkg) {
    if (entry.isaClass !== undefined) {
      resolved.push(entry.canonical);
      continue;
    }
    const inherited = ws.filter((candidate) =>
      entry.arch === 'any' ? candidate.os === entry.os : candidate.base === entry.base,
    );
    if (inherited.length > 0) {
      for (const item of inherited) resolved.push(item.canonical);
    } else {
      resolved.push(entry.canonical);
    }
  }
  return dedupe(resolved);
}

/**
 * Whether a worker advertising `workerPlatform` can execute an artifact built for `requiredPlatform`.
 * Respects OS/arch matching (`any` wildcard on required arch) and monotonic LLVM ISA feature inclusion.
 */
export function isPlatformCompatible(workerPlatform: string, requiredPlatform: string): boolean {
  const worker = parseTargetPlatform(workerPlatform);
  const required = parseTargetPlatform(requiredPlatform);
  if (worker.os !== required.os) return false;
  if (required.arch !== 'any' && worker.arch !== required.arch) return false;

  const workerIsa = worker.isaClass ?? defaultPortableTargetCpu(worker.base);
  const requiredIsa = required.isaClass ?? defaultPortableTargetCpu(required.base);
  if (workerIsa === requiredIsa) return true;
  if (requiredIsa === 'baseline') return true;
  if (worker.os === 'darwin' && worker.arch === 'arm64' && requiredIsa === 'apple-m1') return true;

  const workerApple = APPLE_SILICON_RANK[workerIsa];
  const requiredApple = APPLE_SILICON_RANK[requiredIsa];
  if (workerApple !== undefined && requiredApple !== undefined) {
    return workerApple >= requiredApple;
  }

  const workerX86 = X86_64_RANK[workerIsa];
  const requiredX86 = X86_64_RANK[requiredIsa];
  if (workerX86 !== undefined && requiredX86 !== undefined) {
    return workerX86 >= requiredX86;
  }

  const neoverseSet = NEOVERSE_SATISFIES[workerIsa];
  if (neoverseSet !== undefined) {
    return neoverseSet.has(requiredIsa);
  }

  return false;
}

/**
 * Resolve the effective canonical LLVM target CPU for a build.
 * - An explicit `@<isa_class>` (e.g. `darwin-arm64@apple-m5`) ALWAYS resolves to that ISA class,
 *   even in `production` release builds.
 * - Unmarked platforms in `production` always fall back to the portable baseline (`apple-m1` / `baseline`),
 *   ignoring ambient dev/fleet `SMOO_TARGET_CPU` / `SCRIPTC_TARGET_CPU` overrides.
 */
export function resolveEffectiveTargetCpu(platform: string, options: TargetCpuFlagOptions = {}): CanonicalIsaClass {
  const parsed = parseTargetPlatform(platform);
  if (parsed.isaClass !== undefined) {
    return parsed.isaClass;
  }
  if (options.configuration === RELEASE_CONFIGURATION) {
    return defaultPortableTargetCpu(parsed.base);
  }
  const envCpu = options.env?.SMOO_TARGET_CPU?.trim() || options.env?.SCRIPTC_TARGET_CPU?.trim();
  if (envCpu !== undefined && envCpu.length > 0) {
    return canonicalizeTargetCpu(envCpu);
  }
  return defaultPortableTargetCpu(parsed.base);
}

/** Rustc/Cargo `-C target-cpu=<class>` flags for a target platform and build configuration. */
export function rustTargetCpuFlags(platform: string, options: TargetCpuFlagOptions = {}): string[] {
  const cpu = resolveEffectiveTargetCpu(platform, options);
  return cpu === 'baseline' ? [] : ['-C', `target-cpu=${cpu}`];
}

/** Clang `-mcpu=<class>` (ARM64) or `-march=<class>` (x86-64) flags for a target platform and build configuration. */
export function clangMcpuFlags(platform: string, options: TargetCpuFlagOptions = {}): string[] {
  const cpu = resolveEffectiveTargetCpu(platform, options);
  if (cpu === 'baseline') return [];
  if (cpu.startsWith('x86-64-')) return [`-march=${cpu}`];
  return [`-mcpu=${cpu}`];
}

/** `scriptc` `--target-cpu=<class>` flags for a target platform and build configuration. */
export function scriptcTargetCpuFlags(platform: string, options: TargetCpuFlagOptions = {}): string[] {
  const cpu = resolveEffectiveTargetCpu(platform, options);
  return cpu === 'baseline' ? [] : [`--target-cpu=${cpu}`];
}

/**
 * Classify an Apple Silicon host's canonical LLVM ISA equivalence class from macOS `sysctl` probes.
 * `machdep.cpu.brand_string` distinguishes M5 / M4 / M2-or-M3 (collapsed to `apple-m2`) / M1;
 * `hw.optional.arm.FEAT_CSSC` (`= 1`) serves as a hardware feature fallback when the brand string is absent.
 */
export function classifyDarwinArm64Isa(probes: {
  readonly brandString?: string | null;
  readonly featCssc?: string | number | null;
}): CanonicalIsaClass {
  const brand = probes.brandString?.trim() ?? '';
  if (/\bapple\s+m5\b/i.test(brand)) return 'apple-m5';
  if (/\bapple\s+m4\b/i.test(brand)) return 'apple-m4';
  if (/\bapple\s+m[23]\b/i.test(brand)) return 'apple-m2';
  if (/\bapple\s+m1\b/i.test(brand)) return 'apple-m1';
  if (String(probes.featCssc ?? '').trim() === '1') return 'apple-m4';
  return 'apple-m1';
}

/**
 * Classify a Linux x86-64 host's canonical microarchitecture level from `/proc/cpuinfo` `flags`.
 */
export function classifyLinuxX64Isa(cpuinfo: string): CanonicalIsaClass {
  const flags = new Set<string>();
  for (const line of cpuinfo.split(/\r?\n/)) {
    const match = /^flags\s*:\s*(.+)$/i.exec(line);
    if (match?.[1] === undefined) continue;
    for (const token of match[1].toLowerCase().split(/\s+/)) {
      if (token.length > 0) flags.add(token);
    }
  }
  if (flags.has('avx512f')) return 'x86-64-v4';
  if (flags.has('avx2')) return 'x86-64-v3';
  if (flags.has('sse4_2')) return 'x86-64-v2';
  return 'baseline';
}

function defaultReadSysctl(key: string): string | null {
  try {
    if (typeof process === 'undefined' || typeof process.getBuiltinModule !== 'function') return null;
    const cp = process.getBuiltinModule('node:child_process');
    const res = cp.spawnSync('sysctl', ['-n', key], { encoding: 'utf8', timeout: 2000 });
    if (res.status !== 0 || typeof res.stdout !== 'string') return null;
    const trimmed = res.stdout.trim();
    return trimmed.length > 0 ? trimmed : null;
  } catch {
    return null;
  }
}

function defaultReadCpuInfo(): string | null {
  try {
    if (typeof process === 'undefined' || typeof process.getBuiltinModule !== 'function') return null;
    const fs = process.getBuiltinModule('node:fs');
    return fs.readFileSync('/proc/cpuinfo', 'utf8');
  } catch {
    return null;
  }
}

/**
 * Detect the running host's single canonical `<os>-<arch>[@<isa_class>]` platform.
 * - Darwin arm64: probes `machdep.cpu.brand_string` / `hw.optional.arm.FEAT_CSSC`
 *   (`darwin-arm64@apple-m5` on M5, `@apple-m4` on M4, `@apple-m2` on M2/M3, `@apple-m1` on M1).
 * - Linux x64: probes `/proc/cpuinfo` (`linux-x64@x86-64-v4|v3|v2|baseline`).
 * - Darwin x64 / Linux arm64: returns `darwin-x64` / `linux-arm64`.
 */
export function detectHostCanonicalPlatform(probes: HostCanonicalPlatformProbes = {}): string | null {
  const platform = probes.platform ?? (typeof process !== 'undefined' ? process.platform : '');
  const arch = probes.arch ?? (typeof process !== 'undefined' ? process.arch : '');
  if (platform === 'darwin') {
    if (arch === 'arm64') {
      const readSysctl = probes.readSysctl ?? defaultReadSysctl;
      const isa = classifyDarwinArm64Isa({
        brandString: readSysctl('machdep.cpu.brand_string'),
        featCssc: readSysctl('hw.optional.arm.FEAT_CSSC'),
      });
      return formatTargetPlatform('darwin-arm64', isa);
    }
    if (arch === 'x64') return 'darwin-x64';
    return null;
  }
  if (platform === 'linux') {
    if (arch === 'x64') {
      const readCpuInfo = probes.readCpuInfo ?? defaultReadCpuInfo;
      const cpuinfo = readCpuInfo();
      const isa = cpuinfo === null ? 'baseline' : classifyLinuxX64Isa(cpuinfo);
      return formatTargetPlatform('linux-x64', isa);
    }
    if (arch === 'arm64') return 'linux-arm64';
    return null;
  }
  return null;
}

/**
 * Parse a platform-suffixed Nx target name (e.g. `cli-arm64-macos`, `cli-arm64-macos-m5`,
 * `scriptc-x64-linux-v3`, `bundle-macos`). Returns `null` for non-platform targets.
 */
export function parseTargetNamePlatform(name: string): ParsedTargetNamePlatform | null {
  let baseName = name;
  let isaClass: CanonicalIsaClass | undefined;
  for (const [suffix, candidateIsa] of ISA_TIER_SUFFIXES) {
    if (name.endsWith(`-${suffix}`)) {
      baseName = name.slice(0, -(suffix.length + 1));
      isaClass = candidateIsa;
      break;
    }
  }

  let family: 'darwin' | 'linux' | undefined;
  let targetFamily: 'macos' | 'linux' | undefined;
  let familySuffixLength = 0;
  for (const glob of MACOS_PLATFORM_TARGET_GLOBS) {
    const suffix = glob.slice(1);
    if (baseName.endsWith(suffix)) {
      family = 'darwin';
      targetFamily = 'macos';
      familySuffixLength = suffix.length;
      break;
    }
  }
  if (family === undefined) {
    for (const glob of LINUX_PLATFORM_TARGET_GLOBS) {
      const suffix = glob.slice(1);
      if (baseName.endsWith(suffix)) {
        family = 'linux';
        targetFamily = 'linux';
        familySuffixLength = suffix.length;
        break;
      }
    }
  }
  if (family === undefined || targetFamily === undefined) return null;

  const beforeFamily = baseName.slice(0, baseName.length - familySuffixLength);
  let arch: 'arm64' | 'x64' | undefined;
  let prefix = beforeFamily;
  if (beforeFamily.endsWith('-arm64')) {
    arch = 'arm64';
    prefix = beforeFamily.slice(0, -'-arm64'.length);
  } else if (beforeFamily.endsWith('-x64')) {
    arch = 'x64';
    prefix = beforeFamily.slice(0, -'-x64'.length);
  }

  if (isaClass !== undefined) {
    if (isaClass.startsWith('apple-m') && (family !== 'darwin' || (arch !== undefined && arch !== 'arm64'))) {
      return null;
    }
    if (isaClass.startsWith('x86-64-') && arch !== undefined && arch !== 'x64') {
      return null;
    }
    if (isaClass.startsWith('neoverse-') && arch !== undefined && arch !== 'arm64') {
      return null;
    }
  }

  return {
    prefix,
    family,
    targetFamily,
    ...(arch === undefined ? {} : { arch }),
    ...(isaClass === undefined ? {} : { isaClass }),
  };
}

/** An execution constraint, not the machine on which the graph happened to be read. */
export function resolveTargetPlatform(
  name: string,
  explicit?: string,
  platforms?: readonly string[],
): string | undefined {
  if (explicit === 'host')
    throw new Error(`${name}: host is not a target platform; omit it or declare a concrete platform`);
  if (platforms?.includes('host')) throw new Error(`${name}: smoo.platforms must name concrete platforms`);
  const canonicalExplicit =
    explicit !== undefined && explicit.includes('@') ? parseTargetPlatform(explicit).canonical : explicit;
  const canonicalPlatforms = platforms?.map((entry) =>
    entry.includes('@') ? parseTargetPlatform(entry).canonical : entry,
  );
  const parsedName = parseTargetNamePlatform(name);
  if (parsedName === null)
    return (
      canonicalExplicit ??
      (canonicalPlatforms !== undefined && canonicalPlatforms.length > 0 ? canonicalPlatforms[0] : undefined)
    );
  const requiredBase = `${parsedName.family}-${parsedName.arch ?? 'any'}`;
  const required =
    parsedName.isaClass === undefined ? requiredBase : formatTargetPlatform(requiredBase, parsedName.isaClass);
  const explicitBase = canonicalExplicit === undefined ? undefined : platformBase(canonicalExplicit);
  if (
    explicitBase !== undefined &&
    (!explicitBase.startsWith(`${parsedName.family}-`) ||
      (parsedName.arch !== undefined && explicitBase !== requiredBase))
  ) {
    throw new Error(`${name}: platform ${explicit} conflicts with ${requiredBase}`);
  }
  if (parsedName.arch !== undefined || canonicalExplicit !== undefined) return canonicalExplicit ?? required;
  const matching = canonicalPlatforms?.filter((platform) => platformBase(platform).startsWith(`${parsedName.family}-`));
  return matching?.length === 1 ? matching[0] : required;
}

/** The machine that can execute the binaries inside a nextest archive or cross-compiled test binary. */
export function archiveRunnerPlatform(triple: string, isaClass?: string): string {
  const arch = triple.startsWith('aarch64-') ? 'arm64' : triple.startsWith('x86_64-') ? 'x64' : '';
  let base: string | undefined;
  if (arch !== '' && triple.endsWith('-apple-darwin')) base = `darwin-${arch}`;
  else if (arch !== '' && triple.includes('-linux-')) base = `linux-${arch}`;
  if (base === undefined) return triple;
  return isaClass === undefined ? base : formatTargetPlatform(base, isaClass);
}
