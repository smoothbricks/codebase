import { describe, expect, it } from 'bun:test';
import { applyPlatformTestInference } from './index.js';
import {
  inferHostNativeTargets,
  inferHostPlatformTargetNames,
  resolveHostPlatform,
  scriptcTargetName,
} from './inference.js';
import {
  archiveRunnerPlatform,
  canonicalizeTargetCpu,
  clangMcpuFlags,
  classifyDarwinArm64Isa,
  classifyLinuxX64Isa,
  defaultPortableTargetCpu,
  detectHostCanonicalPlatform,
  formatTargetPlatform,
  isPlatformCompatible,
  parseTargetNamePlatform,
  parseTargetPlatform,
  platformBase,
  platformBinDirectory,
  platformTargetSuffix,
  RELEASE_CONFIGURATION,
  resolveEffectiveTargetCpu,
  resolvePackagePlatforms,
  resolveTargetPlatform,
  rustTargetCpuFlags,
  scriptcTargetCpuFlags,
} from './platform-targets.js';

describe('platform-targets ISA equivalence classes', () => {
  it('collapses apple-m3 variants onto apple-m2 while keeping M1, M2, M4, M5 distinct', () => {
    expect(canonicalizeTargetCpu('apple-m1')).toBe('apple-m1');
    expect(canonicalizeTargetCpu('apple-m1-max')).toBe('apple-m1');
    expect(canonicalizeTargetCpu('apple-m2')).toBe('apple-m2');
    expect(canonicalizeTargetCpu('apple-m3')).toBe('apple-m2');
    expect(canonicalizeTargetCpu('apple-m3-pro')).toBe('apple-m2');
    expect(canonicalizeTargetCpu('apple-m3-max')).toBe('apple-m2');
    expect(canonicalizeTargetCpu('apple-m4')).toBe('apple-m4');
    expect(canonicalizeTargetCpu('apple-m5')).toBe('apple-m5');
    expect(canonicalizeTargetCpu('apple-m5-max')).toBe('apple-m5');
  });

  it('preserves distinct x86-64 and Neoverse ISA classes and normalizes baseline aliases', () => {
    expect(canonicalizeTargetCpu('baseline')).toBe('baseline');
    expect(canonicalizeTargetCpu('x86-64')).toBe('baseline');
    expect(canonicalizeTargetCpu('generic')).toBe('baseline');
    expect(canonicalizeTargetCpu('x86-64-v2')).toBe('x86-64-v2');
    expect(canonicalizeTargetCpu('x86-64-v3')).toBe('x86-64-v3');
    expect(canonicalizeTargetCpu('x86-64-v4')).toBe('x86-64-v4');
    expect(canonicalizeTargetCpu('neoverse-n1')).toBe('neoverse-n1');
    expect(canonicalizeTargetCpu('neoverse-n2')).toBe('neoverse-n2');
    expect(canonicalizeTargetCpu('neoverse-v1')).toBe('neoverse-v1');
    expect(canonicalizeTargetCpu('neoverse-v2')).toBe('neoverse-v2');
    expect(() => canonicalizeTargetCpu('pentium4')).toThrow(/Unsupported target CPU/);
  });

  it('parses, formats, and strips canonical <os>-<arch>[@<isa_class>] platforms', () => {
    expect(parseTargetPlatform('darwin-arm64@apple-m3')).toEqual({
      os: 'darwin',
      arch: 'arm64',
      base: 'darwin-arm64',
      isaClass: 'apple-m2',
      canonical: 'darwin-arm64@apple-m2',
    });
    expect(parseTargetPlatform('linux-x64@x86-64-v3')).toEqual({
      os: 'linux',
      arch: 'x64',
      base: 'linux-x64',
      isaClass: 'x86-64-v3',
      canonical: 'linux-x64@x86-64-v3',
    });
    expect(parseTargetPlatform('wasm32-unknown-unknown')).toEqual({
      os: 'wasm32',
      arch: 'unknown-unknown',
      base: 'wasm32-unknown-unknown',
      canonical: 'wasm32-unknown-unknown',
    });
    expect(formatTargetPlatform('darwin-arm64', 'apple-m3')).toBe('darwin-arm64@apple-m2');
    expect(formatTargetPlatform('linux-arm64', 'neoverse-v2')).toBe('linux-arm64@neoverse-v2');
    expect(platformBase('darwin-arm64@apple-m5')).toBe('darwin-arm64');
    expect(platformBase('linux-x64')).toBe('linux-x64');
    expect(platformBinDirectory('darwin-arm64')).toBe('darwin-arm64');
    expect(platformBinDirectory('darwin-arm64@apple-m1')).toBe('darwin-arm64');
    expect(platformBinDirectory('darwin-arm64@apple-m5')).toBe('darwin-arm64-m5');
    expect(platformBinDirectory('linux-x64@x86-64-v3')).toBe('linux-x64-v3');
    expect(platformTargetSuffix('darwin-arm64@apple-m1')).toBe('arm64-macos');
    expect(platformTargetSuffix('darwin-arm64@apple-m5')).toBe('arm64-macos-m5');
    expect(platformTargetSuffix('linux-x64@x86-64-v4')).toBe('x64-linux-v4');
    expect(() => parseTargetPlatform('host')).toThrow(/Invalid target platform/);
    expect(() => parseTargetPlatform('linux-x64@apple-m4')).toThrow(/only valid for darwin-arm64/);
    expect(() => parseTargetPlatform('darwin-arm64@x86-64-v3')).toThrow(/only valid for x64/);
    expect(() => parseTargetPlatform('linux-x64@neoverse-v2')).toThrow(/only valid for arm64/);
  });

  it('evaluates monotonic worker-to-required platform & ISA compatibility', () => {
    expect(isPlatformCompatible('darwin-arm64@apple-m5', 'darwin-arm64')).toBe(true);
    expect(isPlatformCompatible('darwin-arm64@apple-m5', 'darwin-arm64@apple-m1')).toBe(true);
    expect(isPlatformCompatible('darwin-arm64@apple-m5', 'darwin-arm64@apple-m3')).toBe(true);
    expect(isPlatformCompatible('darwin-arm64@apple-m5', 'darwin-arm64@apple-m4')).toBe(true);
    expect(isPlatformCompatible('darwin-arm64@apple-m2', 'darwin-arm64@apple-m3')).toBe(true);
    expect(isPlatformCompatible('darwin-arm64@apple-m2', 'darwin-arm64@apple-m4')).toBe(false);
    expect(isPlatformCompatible('darwin-arm64', 'darwin-arm64@apple-m2')).toBe(false);
    expect(isPlatformCompatible('darwin-arm64', 'darwin-any')).toBe(true);
    expect(isPlatformCompatible('linux-x64@x86-64-v4', 'linux-x64@x86-64-v3')).toBe(true);
    expect(isPlatformCompatible('linux-x64@x86-64-v2', 'linux-x64@x86-64-v3')).toBe(false);
    expect(isPlatformCompatible('linux-x64@x86-64-v3', 'darwin-x64@x86-64-v3')).toBe(false);
    expect(isPlatformCompatible('linux-arm64@neoverse-v2', 'linux-arm64@neoverse-n2')).toBe(true);
    expect(isPlatformCompatible('linux-arm64@neoverse-v2', 'linux-arm64@neoverse-v1')).toBe(true);
    expect(isPlatformCompatible('linux-arm64@neoverse-n2', 'linux-arm64@neoverse-v1')).toBe(false);
  });

  it('maps ISA classes to rustc, clang, and scriptc flags, keeping explicit @isa in production while ignoring ambient env overrides', () => {
    expect(defaultPortableTargetCpu('darwin-arm64')).toBe('apple-m1');
    expect(defaultPortableTargetCpu('linux-x64')).toBe('baseline');

    // Explicit @<isa_class> targets preserve their ISA even in :production.
    const devEnv = { SMOO_TARGET_CPU: 'apple-m5', SCRIPTC_TARGET_CPU: 'apple-m4' };
    expect(
      resolveEffectiveTargetCpu('darwin-arm64@apple-m5', { configuration: RELEASE_CONFIGURATION, env: devEnv }),
    ).toBe('apple-m5');
    expect(rustTargetCpuFlags('darwin-arm64@apple-m5', { configuration: RELEASE_CONFIGURATION })).toEqual([
      '-C',
      'target-cpu=apple-m5',
    ]);
    expect(scriptcTargetCpuFlags('darwin-arm64@apple-m5', { configuration: RELEASE_CONFIGURATION })).toEqual([
      '--target-cpu=apple-m5',
    ]);
    expect(clangMcpuFlags('darwin-arm64@apple-m5', { configuration: RELEASE_CONFIGURATION })).toEqual([
      '-mcpu=apple-m5',
    ]);

    // Unmarked platforms in :production always force portable baseline, ignoring ambient dev env overrides.
    expect(resolveEffectiveTargetCpu('darwin-arm64', { configuration: RELEASE_CONFIGURATION, env: devEnv })).toBe(
      'apple-m1',
    );
    expect(rustTargetCpuFlags('darwin-arm64', { configuration: RELEASE_CONFIGURATION, env: devEnv })).toEqual([
      '-C',
      'target-cpu=apple-m1',
    ]);
    expect(clangMcpuFlags('darwin-arm64', { configuration: RELEASE_CONFIGURATION, env: devEnv })).toEqual([
      '-mcpu=apple-m1',
    ]);
    expect(scriptcTargetCpuFlags('darwin-arm64', { configuration: RELEASE_CONFIGURATION, env: devEnv })).toEqual([
      '--target-cpu=apple-m1',
    ]);
    expect(
      rustTargetCpuFlags('linux-x64', { configuration: RELEASE_CONFIGURATION, env: { SMOO_TARGET_CPU: 'x86-64-v4' } }),
    ).toEqual([]);
    expect(
      clangMcpuFlags('linux-x64', { configuration: RELEASE_CONFIGURATION, env: { SMOO_TARGET_CPU: 'x86-64-v4' } }),
    ).toEqual([]);

    // Dev / fleet builds honor explicit @<isa_class> and SMOO_TARGET_CPU / SCRIPTC_TARGET_CPU.
    expect(rustTargetCpuFlags('darwin-arm64', { env: { SMOO_TARGET_CPU: 'apple-m5' } })).toEqual([
      '-C',
      'target-cpu=apple-m5',
    ]);
    expect(clangMcpuFlags('darwin-arm64', { env: { SCRIPTC_TARGET_CPU: 'apple-m3' } })).toEqual(['-mcpu=apple-m2']);
    expect(scriptcTargetCpuFlags('darwin-arm64@apple-m3')).toEqual(['--target-cpu=apple-m2']);
    expect(clangMcpuFlags('linux-x64@x86-64-v3')).toEqual(['-march=x86-64-v3']);
    expect(rustTargetCpuFlags('linux-arm64@neoverse-v2')).toEqual(['-C', 'target-cpu=neoverse-v2']);
  });

  it('resolves workspace-level and package-level smoo.platforms with explicit tiers only (zero unrequested m2/m3/m4)', () => {
    const workspace = ['darwin-arm64@apple-m1', 'darwin-arm64@apple-m5', 'linux-x64', 'linux-arm64'];
    expect(resolvePackagePlatforms(workspace)).toEqual(workspace);

    // OS-restricted package narrows workspace list and inherits declared darwin-arm64@* tiers only.
    expect(resolvePackagePlatforms(workspace, ['darwin-arm64'])).toEqual([
      'darwin-arm64@apple-m1',
      'darwin-arm64@apple-m5',
    ]);

    // Pinned tier in package overrides workspace tiers for that base.
    expect(resolvePackagePlatforms(workspace, ['darwin-arm64@apple-m1'])).toEqual(['darwin-arm64@apple-m1']);
    expect(resolvePackagePlatforms(workspace, ['linux-x64', 'darwin-arm64@apple-m5'])).toEqual([
      'linux-x64',
      'darwin-arm64@apple-m5',
    ]);

    expect(() => resolvePackagePlatforms(['host'])).toThrow(/must name concrete platforms/);
    expect(() => resolvePackagePlatforms(workspace, ['host'])).toThrow(/must name concrete platforms/);
  });

  it('detects host canonical platform on Darwin arm64 and Linux x64', () => {
    expect(classifyDarwinArm64Isa({ brandString: 'Apple M5 Max', featCssc: '1' })).toBe('apple-m5');
    expect(classifyDarwinArm64Isa({ brandString: 'Apple M4 Pro', featCssc: '1' })).toBe('apple-m4');
    expect(classifyDarwinArm64Isa({ brandString: 'Apple M3 Max', featCssc: '0' })).toBe('apple-m2');
    expect(classifyDarwinArm64Isa({ brandString: 'Apple M2', featCssc: '0' })).toBe('apple-m2');
    expect(classifyDarwinArm64Isa({ brandString: 'Apple M1', featCssc: '0' })).toBe('apple-m1');
    expect(classifyDarwinArm64Isa({ featCssc: '1' })).toBe('apple-m4');

    expect(classifyLinuxX64Isa('flags\t: fpu sse4_2 avx2 avx512f\n')).toBe('x86-64-v4');
    expect(classifyLinuxX64Isa('flags\t: fpu sse4_2 avx2\n')).toBe('x86-64-v3');
    expect(classifyLinuxX64Isa('flags\t: fpu sse4_2\n')).toBe('x86-64-v2');
    expect(classifyLinuxX64Isa('flags\t: fpu sse2\n')).toBe('baseline');

    expect(
      detectHostCanonicalPlatform({
        platform: 'darwin',
        arch: 'arm64',
        readSysctl: (key) => (key === 'machdep.cpu.brand_string' ? 'Apple M5 Max' : '1'),
      }),
    ).toBe('darwin-arm64@apple-m5');
    expect(
      detectHostCanonicalPlatform({
        platform: 'linux',
        arch: 'x64',
        readCpuInfo: () => 'processor\t: 0\nflags\t\t: fpu sse4_2 avx2\n',
      }),
    ).toBe('linux-x64@x86-64-v3');
  });

  it('parses ISA-suffixed target names and resolves strict single-target host dev builds', () => {
    expect(parseTargetNamePlatform('cli-arm64-macos-m5')).toEqual({
      prefix: 'cli',
      family: 'darwin',
      targetFamily: 'macos',
      arch: 'arm64',
      isaClass: 'apple-m5',
    });
    expect(resolveTargetPlatform('cli-arm64-macos-m5')).toBe('darwin-arm64@apple-m5');
    expect(resolveTargetPlatform('scriptc-x64-linux-v3')).toBe('linux-x64@x86-64-v3');
    expect(resolveTargetPlatform('build-arm64-macos', 'darwin-arm64@apple-m3')).toBe('darwin-arm64@apple-m2');
    expect(archiveRunnerPlatform('aarch64-apple-darwin')).toBe('darwin-arm64');
    expect(archiveRunnerPlatform('aarch64-apple-darwin', 'apple-m3')).toBe('darwin-arm64@apple-m2');
    expect(archiveRunnerPlatform('x86_64-unknown-linux-gnu')).toBe('linux-x64');
    expect(archiveRunnerPlatform('aarch64-unknown-linux-gnu', 'neoverse-v2')).toBe('linux-arm64@neoverse-v2');

    const targets = [
      'cli-arm64-macos',
      'cli-arm64-macos-m5',
      'cli-record-arm64-macos',
      'cli-record-arm64-macos-m5',
      'cli-x64-linux',
    ];
    // On M5 Max: resolves strictly to ONE concrete tier per prefix (m5 only, never both m1 and m5).
    const m5Host = resolveHostPlatform('darwin', 'arm64', 'apple-m5');
    expect(inferHostPlatformTargetNames(targets, m5Host)).toEqual(['cli-arm64-macos-m5', 'cli-record-arm64-macos-m5']);
    expect(
      inferHostNativeTargets({
        declaredTargetNames: targets,
        inferredTargetNames: [],
        hostPlatform: m5Host,
        hasCargoNapi: false,
      })['cli-native']?.dependsOn,
    ).toEqual(['cli-arm64-macos-m5', 'cli-record-arm64-macos-m5']);

    // On M1 or M4 (no m4 target declared): resolves strictly to portable m1 target.
    expect(inferHostPlatformTargetNames(targets, resolveHostPlatform('darwin', 'arm64', 'apple-m1'))).toEqual([
      'cli-arm64-macos',
      'cli-record-arm64-macos',
    ]);
    expect(inferHostPlatformTargetNames(targets, resolveHostPlatform('darwin', 'arm64', 'apple-m4'))).toEqual([
      'cli-arm64-macos',
      'cli-record-arm64-macos',
    ]);

    // On M5 Max when only portable target exists: falls back to portable target.
    expect(inferHostPlatformTargetNames(['cli-arm64-macos', 'cli-x64-linux'], m5Host)).toEqual(['cli-arm64-macos']);

    expect(scriptcTargetName({ architecture: 'arm64', targetFamily: 'macos' }, 'apple-m1')).toBe('scriptc-arm64-macos');
    expect(scriptcTargetName({ architecture: 'arm64', targetFamily: 'macos' }, 'apple-m5')).toBe(
      'scriptc-arm64-macos-m5',
    );
  });
});

describe('applyPlatformTestInference build-vs-platform-test-run split', () => {
  it('stamps runPlatform and needsPlatformRunner on cargo cross-test runners and infers thin go/scriptc/platformTests runners', () => {
    const inferred = applyPlatformTestInference({
      projectRoot: 'packages/runtime',
      platforms: ['darwin-arm64', 'linux-x64'],
      pluginInstalled: true,
      targets: {
        test: {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          options: { command: 'bun test src/pure.test.ts', cwd: 'packages/runtime' },
          metadata: { smooTaskKind: 'test' },
        },
        'test-native': {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          options: { command: 'bun test src/native.test.ts', cwd: 'packages/runtime' },
          metadata: { platform: 'darwin-arm64', smooTaskKind: 'test' },
        },
        'cargo-cross-test-crate-ferris-aarch64-apple-darwin': {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          dependsOn: [],
          inputs: ['{projectRoot}/.config/nextest.toml'],
          outputs: [],
          metadata: { platform: 'darwin-arm64' },
        },
        'go-cross-test-build-aarch64-apple-darwin': {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          outputs: ['{projectRoot}/.cache/go-tests-aarch64-apple-darwin'],
        },
        'scriptc-cross-test-build-apfs-aarch64-apple-darwin': {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          outputs: ['{projectRoot}/.cache/scriptc-tests-aarch64-apple-darwin/apfs-test'],
        },
        'go-cross-test-build-x86_64-unknown-linux-gnu': {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          outputs: ['{projectRoot}/.cache/go-tests-x86_64-unknown-linux-gnu'],
        },
      },
      platformTests: {
        'seatbelt-suite': {
          platform: 'darwin-arm64@apple-m3',
          buildCommand: 'scriptc build src/seatbelt.test.ts --emit=exe -o dist/test-bin/darwin-arm64/seatbelt-test',
          buildOutputs: ['dist/test-bin/darwin-arm64/seatbelt-test'],
          command: './dist/test-bin/darwin-arm64/seatbelt-test',
          kind: 'scriptc',
        },
      },
    });

    // Platform-agnostic TS/pure-core `test` stays on Linux (never marked needsPlatformRunner).
    expect(inferred.test?.metadata?.needsPlatformRunner).toBeUndefined();
    expect(inferred.test?.metadata?.runPlatform).toBeUndefined();

    // OS-specific test-native gets runPlatform + needsPlatformRunner.
    expect(inferred['test-native']?.metadata).toMatchObject({
      platform: 'darwin-arm64',
      runPlatform: 'darwin-arm64',
      needsPlatformRunner: true,
    });

    // Cargo cross-test crate runner gets runPlatform + needsPlatformRunner while preserving dependsOn: [].
    expect(inferred['cargo-cross-test-crate-ferris-aarch64-apple-darwin']?.dependsOn).toEqual([]);
    expect(inferred['cargo-cross-test-crate-ferris-aarch64-apple-darwin']?.metadata).toMatchObject({
      platform: 'darwin-arm64',
      runPlatform: 'darwin-arm64',
      needsPlatformRunner: true,
    });

    // Go cross-test build leaves (both Darwin and Linux) infer separate thin runtime-only runners.
    expect(inferred['go-cross-test-aarch64-apple-darwin']).toMatchObject({
      dependsOn: ['go-cross-test-build-aarch64-apple-darwin'],
      inputs: [{ dependentTasksOutputFiles: '.cache/go-tests-aarch64-apple-darwin/**', transitive: false }],
      outputs: [],
      metadata: {
        platform: 'darwin-arm64',
        runPlatform: 'darwin-arm64',
        needsPlatformRunner: true,
        smooTaskKind: 'test',
      },
    });
    expect(inferred['go-cross-test-x86_64-unknown-linux-gnu']?.metadata).toMatchObject({
      platform: 'linux-x64',
      runPlatform: 'linux-x64',
      needsPlatformRunner: true,
    });

    // scriptc cross-test build leaf infers a thin runtime-only runner with zero compiler inputs.
    expect(inferred['scriptc-cross-test-apfs-aarch64-apple-darwin']).toMatchObject({
      dependsOn: ['scriptc-cross-test-build-apfs-aarch64-apple-darwin'],
      inputs: [{ dependentTasksOutputFiles: '.cache/scriptc-tests-aarch64-apple-darwin/apfs-test', transitive: false }],
      outputs: [],
      metadata: {
        platform: 'darwin-arm64',
        runPlatform: 'darwin-arm64',
        needsPlatformRunner: true,
        smooTaskKind: 'test',
      },
    });

    // Declared smoo.platformTests splits into cacheable cross-build leaf + thin platform runner.
    expect(inferred['seatbelt-suite-build']).toMatchObject({
      cache: true,
      outputs: ['{projectRoot}/dist/test-bin/darwin-arm64/seatbelt-test'],
      metadata: { platform: 'darwin-arm64@apple-m2', smooTaskKind: 'build' },
    });
    expect(inferred['seatbelt-suite']).toMatchObject({
      dependsOn: ['seatbelt-suite-build'],
      inputs: [{ dependentTasksOutputFiles: 'dist/test-bin/darwin-arm64/seatbelt-test', transitive: false }],
      outputs: [],
      metadata: {
        platform: 'darwin-arm64@apple-m2',
        runPlatform: 'darwin-arm64',
        needsPlatformRunner: true,
        smooTaskKind: 'test',
      },
    });
  });
});
