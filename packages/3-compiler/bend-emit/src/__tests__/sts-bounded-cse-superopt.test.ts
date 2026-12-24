import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from '../cli.js';
import { findTool, getExportFn, strictTypeErrors } from './sts-test-helpers.js';

function withRealScriptcWorkspace<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-w81-'));
  const repoRoot = join(import.meta.dir, '..', '..', '..', '..', '..');
  mkdirSync(join(dir, 'node_modules', '@scriptc'), { recursive: true });
  mkdirSync(join(dir, 'node_modules', '@smoothbricks'), { recursive: true });
  symlinkSync(
    join(repoRoot, 'packages', '1-base', 'aspects', 'node_modules', '@scriptc', 'types'),
    join(dir, 'node_modules', '@scriptc', 'types'),
  );
  symlinkSync(join(repoRoot, 'packages', '1-base', 'aspects'), join(dir, 'node_modules', '@smoothbricks', 'aspects'));
  return fn(dir).finally(() => rmSync(dir, { recursive: true, force: true }));
}

test('Wave 81: synthesizes BoundedInt<Min, Max> return aspects (enabling scriptc .i32 calling-convention specialization), unboxes bounded TCO loop parameters to Int32, strength-reduces Nat.sub comparisons, and collapses copy-aliased min/max chains', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave81_bounded.bend');
    const stsPath = join(dir, 'wave81_bounded.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

def sample_interval(+idle_ms: Nat) -> Nat:
  Nat.max(250n, Nat.min(15000n, Nat.div(idle_ms, 4n)))

def lease_branch(+expired: Bool, +at: Nat, +now: Nat) -> Nat:
  match expired:
    case True{}:
      Nat.max(at, Nat.sub(now, 10000n))
    case False{}:
      at

def lease_look_at(+at: Nat, +now: Nat, +looked: Nat) -> Nat:
  lease_branch(Nat.is_gt(Nat.sub(now, looked), 20000n), at, now)

def nat_min_pick(+lt: Bool, +a: Nat, +b: Nat) -> Nat:
  match lt:
    case True{}:
      a
    case False{}:
      b

def nat_min_fn(+a: Nat, +b: Nat) -> Nat:
  nat_min_pick(Nat.is_lt(a, b), a, b)

def double_clamp(+want: Nat, +cap: Nat) -> Nat:
  c1 = nat_min_fn(want, cap)
  c2 = c1
  nat_min_fn(c2, cap)

def step_tco_go(+fuel: Nat, xs: List<Bool>, +acc: Nat) -> Nat:
  match fuel:
    case 0n:
      acc
    case 1n+f:
      match xs:
        case []:
          acc
        case +h <> rest:
          match h:
            case True{}:
              step_tco_go(f, rest, Nat.add(acc, 5n))
            case False{}:
              step_tco_go(f, rest, 1n+acc)

def step_tco(xs: List<Bool>, +limit: Nat) -> Nat:
  step_tco_go(Nat.min(limit, 40n), xs, 0n)

law w81_sanity_law:
  {(sample_interval(2000n), lease_look_at(5000n, 30000n, 5000n), double_clamp(4n, 10n), step_tco([True{}, False{}, True{}], 10n)) == (500n, 20000n, 4n, 11n) : Nat & Nat & Nat & Nat}

def w81_sanity_law():
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'sample_interval,lease_look_at,double_clamp,step_tco',
      '--laws',
      'w81_sanity_law',
      '--proven-kernel',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    // 1. Exact NonZero & BoundedInt<Min, Max> return aspects:
    expect(src).toMatch(
      /export function sample_interval\([^)]*\): NoThrow<CheckFree<Steady<number & NonNegative & NonZero & BitWidth<14> & BoundedInt<250, 15000>>>>/,
    );
    expect(src).toMatch(
      /export function step_tco\([^)]*\): NoThrow<CheckFree<Steady<number & NonNegative & BitWidth<8> & BoundedInt<0, 200>>>>/,
    );

    // 2. Direct Int32 parameter ABI specialization (`fuel: Int32`, `acc: Int32`, and `pred: Int32`):
    expect(src).toMatch(/function step_tco_go\(fuel_\d+: Int32, [^,]+, acc_\d+: Int32\)/);
    expect(src).toMatch(/const pred_\d+: Int32 = \(fuel_\d+ - 1\) \| 0;/);

    // 3. Nat.sub(now, looked) > 20000 strength-reduces to `now > (looked + 20000)` and proves `now >= 20001 >= 10000`,
    // eliminating BOTH saturating-sub ternaries in lease_look_at (leaving only the outer `if` + single `max` ternary):
    const leaseBody = src.split('export function lease_look_at(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(leaseBody).toContain('+ 20000');
    expect(leaseBody).not.toContain(': 0');

    // 4. Copy-aliased inlined-min chain collapses `nat_min_fn(c2, cap)` without a second ternary:
    const clampBody = src.split('export function double_clamp(').at(-1)?.split('\n}\n')[0] ?? '';
    expect((clampBody.match(/\?/g) ?? []).length).toBe(1);

    // 5. Bun runtime parity & real scriptc .i32 LLVM specialization:
    const mod: unknown = await import(stsPath);
    expect(getExportFn(mod, 'sample_interval')(100)).toBe(250);
    expect(getExportFn(mod, 'sample_interval')(2000)).toBe(500);
    expect(getExportFn(mod, 'sample_interval')(999999)).toBe(15000);
    expect(getExportFn(mod, 'lease_look_at')(5000, 30000, 5000)).toBe(20000);
    expect(getExportFn(mod, 'lease_look_at')(5000, 15000, 5000)).toBe(5000);
    expect(getExportFn(mod, 'double_clamp')(4, 10)).toBe(4);
    expect(getExportFn(mod, 'double_clamp')(14, 10)).toBe(10);
    const bs = {
      $: 'Con',
      head: true,
      tail: { $: 'Con', head: false, tail: { $: 'Con', head: true, tail: { $: 'Nil' } } },
    };
    expect(getExportFn(mod, 'step_tco')(bs, 10)).toBe(11);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave81.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect({ status: sc.status, stderr: sc.stderr }).toEqual({ status: 0, stderr: '' });
      const ll = readFileSync(llPath, 'utf8');
      expect(ll).toContain('step_tco_go.i32(');
    }
  });
});

test('Wave 82: hoists eager self-step CSE across TCO/Record-TRMC loops, reuses dominated scalar lets, and collapses idempotent condRule min/max chains', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave82_cse.bend');
    const stsPath = join(dir, 'wave82_cse.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

type AccPair is Data:
  APair{items: +List<Nat>, +total: Nat}

def min_pick(+lt: Bool, +a: Nat, +b: Nat) -> Nat:
  match lt:
    case True{}:
      a
    case False{}:
      b

def min_u(+a: Nat, +b: Nat) -> Nat:
  min_pick(Nat.is_lt(a, b), a, b)

def max_pick(+gt: Bool, +a: Nat, +b: Nat) -> Nat:
  match gt:
    case True{}:
      a
    case False{}:
      b

def max_u(+a: Nat, +b: Nat) -> Nat:
  max_pick(Nat.is_gt(a, b), a, b)

def chain_clamp(+want: Nat, +len: Nat) -> Nat:
  c1 = min_u(max_u(want, 1n), max_u(len, 1n))
  c2 = max_u(c1, 1n)
  min_u(c2, max_u(len, 1n))

def mix_step(+next_free: Nat, +next_held: Nat) -> Nat:
  Nat.add(Nat.mul(next_free, 2n), next_held)

def cons_apair(+st: Nat, rec: AccPair) -> AccPair:
  match rec:
    case APair{items, total}:
      APair{st <> items, total}

def pump_go(+xs: +List<Nat>, +st: Nat, +free: Nat, +held: Nat) -> AccPair:
  match xs:
    case []:
      APair{[], Nat.add(st, Nat.add(free, held))}
    case +h <> rest:
      cons_apair(st, pump_go(rest, mix_step(Nat.sub(free, h), Nat.add(held, h)), Nat.sub(free, h), Nat.add(held, h)))

def run_pump(+xs: +List<Nat>, +free: Nat, +held: Nat) -> AccPair:
  pump_go(xs, 0n, free, held)

law w82_sanity_law:
  {(chain_clamp(3n, 8n), run_pump([2n, 3n], 10n, 4n)) == (3n, APair{[0n, 22n], 33n}) : Nat & AccPair}

def w82_sanity_law():
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'chain_clamp,run_pump',
      '--laws',
      'w82_sanity_law',
      '--proven-kernel',
      '--sts-module',
      stsPath,
    ]);
    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    // 1. Eager Record-TRMC self-step CSE hoists `free - h` and `nat_add(held, h)` into `__s0` / `__s1` once per step:
    const pumpBody = src.split('function pump_go(')[1]?.split('\n}\n')[0] ?? '';
    expect(pumpBody).toContain('const __s0: number =');
    expect(pumpBody).toContain('const __s1: number =');
    expect((pumpBody.match(/nat_add\(held_/g) ?? []).length).toBe(1);

    // 2. `chain_clamp` collapses `max_u(c1, 1n)` and `min_u(c2, max_u(len, 1n))` with zero redundant ternaries:
    const clampBody = src.split('export function chain_clamp(').at(-1)?.split('\n}\n')[0] ?? '';
    expect((clampBody.match(/\?/g) ?? []).length).toBe(3);

    const mod: unknown = await import(stsPath);
    expect(getExportFn(mod, 'chain_clamp')(3, 8)).toBe(3);
    expect(getExportFn(mod, 'chain_clamp')(0, 0)).toBe(1);
    const xs = { $: 'Con', head: 2, tail: { $: 'Con', head: 3, tail: { $: 'Nil' } } };
    expect(getExportFn(mod, 'run_pump')(xs, 10, 4)).toEqual({
      $: 'APair',
      items: { $: 'Con', head: 0, tail: { $: 'Con', head: 22, tail: { $: 'Nil' } } },
      total: 33,
    });

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave82.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect({ status: sc.status, stderr: sc.stderr }).toEqual({ status: 0, stderr: '' });
    }
  });
});

test('Wave 84: specializes non-exported bounded parameters directly to Int32 GPR ABIs across helper/TRMC/TCO fns and synthesizes NonNegative, BitWidth<W>, and NonEmpty list return aspects', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave84_aspects.bend');
    const stsPath = join(dir, 'wave84_aspects.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

def clamp_slot(+x: Nat) -> Nat:
  Nat.min(x, 63n)

def mix_lane(+slot: Nat, +bias: Nat) -> Nat:
  Nat.add(Nat.mul(slot, 3n), bias)

def score_lane(+x: Nat, +y: Nat) -> Nat:
  mix_lane(clamp_slot(x), Nat.min(y, 15n))

def prepend_nonempty(+head: Nat, rest: List<Nat>) -> List<Nat>:
  Nat.min(head, 127n) <> rest

def build_header(+a: Nat, +b: Nat, tail: List<Nat>) -> List<Nat>:
  prepend_nonempty(clamp_slot(a), prepend_nonempty(clamp_slot(b), tail))

law w84_sanity_law:
  {(score_lane(10n, 5n), build_header(4n, 9n, [])) == (35n, [4n, 9n]) : Nat & List<Nat>}

def w84_sanity_law():
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'score_lane,build_header',
      '--laws',
      'w84_sanity_law',
      '--proven-kernel',
      '--aspects-import',
      '@smoothbricks/aspects',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    // 1. Rich covariant return aspects: NonNegative + BitWidth<8> + BoundedInt<0, 204> on score_lane, and List<number> & NonEmpty on build_header:
    expect(src).toMatch(
      /export function score_lane\([^)]*\): NoThrow<CheckFree<Steady<number & NonNegative & BitWidth<8> & BoundedInt<0, 204>>>>/,
    );
    expect(src).toMatch(/export function build_header\([^)]*\): NoThrow<List<number> & NonEmpty>/);
    expect(src).toContain('/** @establish NonEmpty */');
    expect(src).not.toMatch(/@establish\s*\*\//);

    // 2. Internal helper `prepend_nonempty` (or `mix_lane` if not inlined) receives direct `: Int32` parameter specialization:
    expect(src).toMatch(/function prepend_nonempty\(head_\d+: Int32,/);

    // 3. Bun runtime parity & real scriptc native LLVM IR `i32` parameter specialization:
    const mod: unknown = await import(stsPath);
    expect(getExportFn(mod, 'score_lane')(10, 5)).toBe(35);
    expect(getExportFn(mod, 'score_lane')(100, 99)).toBe(204);
    expect(getExportFn(mod, 'build_header')(4, 9, { $: 'Nil' })).toEqual({
      $: 'Con',
      head: 4,
      tail: { $: 'Con', head: 9, tail: { $: 'Nil' } },
    });

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave84.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect({ status: sc.status, stderr: sc.stderr }).toEqual({ status: 0, stderr: '' });
      const ll = readFileSync(llPath, 'utf8');
      expect(ll).toMatch(/@sc_f_prepend_nonempty\.i32\(i32 /);
    }
  });
});
