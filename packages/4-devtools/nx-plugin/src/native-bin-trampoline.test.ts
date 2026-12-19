import { afterEach, describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { chmod, mkdir, mkdtemp, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { renderManagedNativeBinTrampolines, renderNativeBinTrampoline } from './native-bin-trampoline.js';

const roots: string[] = [];

afterEach(async () => {
  await Promise.all(roots.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

async function writeExecutable(path: string, body: string, mode = 0o755): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, body);
  await chmod(path, mode);
}

describe('native-bin-trampoline', () => {
  it('selects highest compatible Darwin arm64 ISA tier, falls back when absent, and restores +x', async () => {
    const root = await mkdtemp(join(tmpdir(), 'native-trampoline-'));
    roots.push(root);
    const pkg = join(root, 'pkg');
    const bin = join(pkg, 'bin', 'demo');
    await writeExecutable(bin, renderNativeBinTrampoline({ binaryName: 'demo', packageName: '@example/demo' }));

    const m1 = join(pkg, 'dist', 'bin', 'darwin-arm64', 'demo');
    const m5 = join(pkg, 'dist', 'bin', 'darwin-arm64-m5', 'demo');
    await writeExecutable(m1, '#!/bin/sh\nprintf "m1:%s" "$*"\nexit 19\n', 0o644);
    await writeExecutable(m5, '#!/bin/sh\nprintf "m5:%s" "$*"\nexit 21\n', 0o644);

    const makeFakeHost = async (name: string, cssc: string, brand: string): Promise<string> => {
      const dir = join(root, `host-${name}`);
      await writeExecutable(join(dir, 'uname'), '#!/bin/sh\necho "Darwin arm64"\n');
      await writeExecutable(
        join(dir, 'sysctl'),
        `#!/bin/sh\nkey=$2\ncase "$key" in\n  hw.optional.arm.FEAT_CSSC) echo "${cssc}" ;;\n  machdep.cpu.brand_string) echo "${brand}" ;;\n  *) exit 1 ;;\nesac\n`,
      );
      return dir;
    };

    const m5Host = await makeFakeHost('m5', '1', 'Apple M5 Max');
    const m1Host = await makeFakeHost('m1', '0', 'Apple M1');

    const run = (hostDir: string) =>
      spawnSync(bin, ['hello', 'world'], {
        encoding: 'utf8',
        env: { PATH: `${hostDir}:${process.env.PATH ?? ''}` },
      });

    // M5 host picks m5 and restores +x.
    const resM5 = run(m5Host);
    expect(resM5.status).toBe(21);
    expect(resM5.stdout).toBe('m5:hello world');
    expect((await stat(m5)).mode & 0o111).toBe(0o111);

    // M1 host skips m5 and runs m1 (restoring +x).
    const resM1 = run(m1Host);
    expect(resM1.status).toBe(19);
    expect(resM1.stdout).toBe('m1:hello world');
    expect((await stat(m1)).mode & 0o111).toBe(0o111);

    // M5 host falls back to m1 when m5 is absent.
    await rm(m5);
    const resFallback = run(m5Host);
    expect(resFallback.status).toBe(19);
    expect(resFallback.stdout).toBe('m1:hello world');
  });

  it('selects Linux x86_64 v4/v3/baseline from cpuinfo and renders managed files with executable: true', async () => {
    const managed = renderManagedNativeBinTrampolines([
      { target: 'packages/demo/bin/demo', binaryName: 'demo', packageName: '@example/demo' },
    ]);
    expect(managed).toHaveLength(1);
    expect(managed[0]?.target).toBe('packages/demo/bin/demo');
    expect(managed[0]?.executable).toBe(true);

    const root = await mkdtemp(join(tmpdir(), 'native-trampoline-linux-'));
    roots.push(root);
    const pkg = join(root, 'pkg');
    const bin = join(pkg, 'bin', 'demo');
    await writeExecutable(bin, managed[0]?.content ?? '');

    await writeExecutable(join(pkg, 'dist', 'bin', 'linux-x64', 'demo'), '#!/bin/sh\nprintf "base"\n');
    await writeExecutable(join(pkg, 'dist', 'bin', 'linux-x64-v3', 'demo'), '#!/bin/sh\nprintf "v3"\n');
    await writeExecutable(join(pkg, 'dist', 'bin', 'linux-x64-v4', 'demo'), '#!/bin/sh\nprintf "v4"\n');

    const fakeBin = join(root, 'fake-linux');
    await writeExecutable(join(fakeBin, 'uname'), '#!/bin/sh\necho "Linux x86_64"\n');

    const cpuV4 = join(root, 'cpu-v4');
    const cpuV3 = join(root, 'cpu-v3');
    const cpuBase = join(root, 'cpu-base');
    await writeFile(cpuV4, 'flags\t: fpu sse4_2 avx2 avx512f\n');
    await writeFile(cpuV3, 'flags\t: fpu sse4_2 avx2\n');
    await writeFile(cpuBase, 'flags\t: fpu sse2\n');

    const runWith = (cpuinfo: string) =>
      spawnSync(bin, [], {
        encoding: 'utf8',
        env: { PATH: `${fakeBin}:${process.env.PATH ?? ''}`, SMOO_CPUINFO_PATH: cpuinfo },
      });

    expect(runWith(cpuV4).stdout).toBe('v4');
    expect(runWith(cpuV3).stdout).toBe('v3');
    expect(runWith(cpuBase).stdout).toBe('base');
  });
});
