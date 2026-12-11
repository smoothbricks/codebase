import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { emitBendRtLibrary } from './bendrt-lib.js';

function findBendMain(): string | null {
  const envDir = process.env.AXE_BEND2 || process.env.BEND2_DIR;
  if (!envDir) return null;
  return join(envDir, 'bend2', 'main.ts');
}

test('emitBendRtLibrary emits linkable BendRT C library with zero-spawn in-process calls', () => {
  const bendMain = findBendMain();
  if (!bendMain) {
    // Skip gracefully when Bend2 checkout is not provided in environment.
    return;
  }

  const dir = mkdtempSync(join(tmpdir(), 'bendrt-lib-test-'));
  try {
    const bookPath = join(dir, 'par_sum.bend');
    writeFileSync(
      bookPath,
      [
        'import Base',
        '',
        'def leaf(+i: U32) -> U32:',
        '  U32.add(U32.mul(i, 3), 1)',
        '',
        'def par_sum(+k: Nat, +i: U32) -> U32:',
        '  match k:',
        '    case 0n:',
        '      leaf(i)',
        '    case 1n+p:',
        '      a b = par_sum(p, i) par_sum(p, U32.add(i, U32.shln(1, p)))',
        '      U32.add(a, b)',
        '',
        'def main() -> IO(Unit):',
        '  IO.print(U32.show(par_sum!(4n, 0)))',
        '',
      ].join('\n'),
    );

    const emitted = emitBendRtLibrary({
      bendFile: bookPath,
      bendMain,
      prefix: 'parsum',
      functions: ['par_sum'],
    });
    expect(emitted.prefix).toBe('parsum');
    expect(emitted.exports).toHaveLength(1);
    expect(emitted.exports[0]?.cName).toBe('parsum_par_sum');
    expect(emitted.exports[0]?.arity).toBe(2);
    expect(emitted.source).not.toContain('int main(int argc, char** argv)');
    expect(emitted.header).toContain('uint64_t parsum_par_sum(uint64_t a0, uint64_t a1);');

    const libC = join(dir, 'parsum.c');
    const libH = join(dir, 'parsum.h');
    const driverC = join(dir, 'driver.c');
    const exe = join(dir, 'driver');
    writeFileSync(libC, emitted.source);
    writeFileSync(libH, emitted.header);
    writeFileSync(
      driverC,
      [
        '#include <stdio.h>',
        '#include <stdint.h>',
        '#include "parsum.h"',
        'int main(void) {',
        '  parsum_init(0, 4, 0);',
        '  // sum_{i=0..15} (3*i + 1) = 3*(15*16/2) + 16 = 376',
        '  uint64_t r1 = parsum_par_sum(4, 0);',
        '  // sum_{i=0..1023} (3*i + 1) = 3*(1023*1024/2) + 1024 = 1572352',
        '  uint64_t r2 = parsum_par_sum(10, 0);',
        '  printf("%llu %llu\\n", (unsigned long long)r1, (unsigned long long)r2);',
        '  return 0;',
        '}',
        '',
      ].join('\n'),
    );

    const cc = spawnSync('cc', ['-O2', '-pthread', libC, driverC, '-o', exe], {
      encoding: 'utf8',
      timeout: 60_000,
    });
    if (cc.status !== 0) {
      throw new Error(`cc failed:\n${cc.stdout}\n${cc.stderr}`);
    }
    const run = spawnSync(exe, [], { encoding: 'utf8', timeout: 30_000 });
    expect(run.status).toBe(0);
    expect(run.stdout.trim()).toBe('376 1572352');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
