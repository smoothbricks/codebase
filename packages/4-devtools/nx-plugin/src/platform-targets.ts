/** Shared artifact target naming conventions and ISA-aware TargetPlatform helpers; no graph construction or filesystem access. */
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
  /** Nx configuration name; `production` always forces the portable baseline ISA. */
  readonly configuration?: string;
  /** Optional environment to read `SMOO_TARGET_CPU` / `SCRIPTC_TARGET_CPU` for dev/fleet native builds. */
  readonly env?: Readonly<NodeJS.ProcessEnv>;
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

/** Portable baseline ISA class used for `production` release builds and unmarked workers. */
export function defaultPortableTargetCpu(platform: string): CanonicalIsaClass {
  const parsed = parseTargetPlatform(platform);
  if (parsed.os === 'darwin' && parsed.arch === 'arm64') {
    return 'apple-m1';
  }
  return 'baseline';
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
 * `production` release builds ALWAYS default to the portable baseline (`apple-m1` / `baseline`),
 * ignoring ambient dev/fleet `SMOO_TARGET_CPU` / `SCRIPTC_TARGET_CPU` overrides.
 */
export function resolveEffectiveTargetCpu(platform: string, options: TargetCpuFlagOptions = {}): CanonicalIsaClass {
  const parsed = parseTargetPlatform(platform);
  if (options.configuration === RELEASE_CONFIGURATION) {
    return defaultPortableTargetCpu(parsed.base);
  }
  if (parsed.isaClass !== undefined) {
    return parsed.isaClass;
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

/** An execution constraint, not the machine on which the graph happened to be read. */
export function resolveTargetPlatform(
  name: string,
  explicit?: string,
  platforms?: readonly string[],
): string | undefined {
  const family = MACOS_PLATFORM_TARGET_GLOBS.some((glob) => name.endsWith(glob.slice(1)))
    ? 'darwin'
    : LINUX_PLATFORM_TARGET_GLOBS.some((glob) => name.endsWith(glob.slice(1)))
      ? 'linux'
      : undefined;
  if (explicit === 'host')
    throw new Error(`${name}: host is not a target platform; omit it or declare a concrete platform`);
  if (platforms?.includes('host')) throw new Error(`${name}: smoo.platforms must name concrete platforms`);
  const canonicalExplicit =
    explicit !== undefined && explicit.includes('@') ? parseTargetPlatform(explicit).canonical : explicit;
  const canonicalPlatforms = platforms?.map((entry) =>
    entry.includes('@') ? parseTargetPlatform(entry).canonical : entry,
  );
  if (family === undefined)
    return (
      canonicalExplicit ??
      (canonicalPlatforms !== undefined && canonicalPlatforms.length > 0 ? canonicalPlatforms[0] : undefined)
    );
  const stem = name.slice(0, name.lastIndexOf('-'));
  const arch = stem.endsWith('-arm64') ? 'arm64' : stem.endsWith('-x64') ? 'x64' : undefined;
  const required = `${family}-${arch ?? 'any'}`;
  const explicitBase = canonicalExplicit === undefined ? undefined : platformBase(canonicalExplicit);
  if (
    explicitBase !== undefined &&
    (!explicitBase.startsWith(`${family}-`) || (arch !== undefined && explicitBase !== required))
  ) {
    throw new Error(`${name}: platform ${explicit} conflicts with ${required}`);
  }
  if (arch !== undefined || canonicalExplicit !== undefined) return canonicalExplicit ?? required;
  const matching = canonicalPlatforms?.filter((platform) => platformBase(platform).startsWith(`${family}-`));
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
