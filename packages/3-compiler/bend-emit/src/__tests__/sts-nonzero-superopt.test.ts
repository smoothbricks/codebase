import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from '../cli.js';
import { findTool, getExportFn, strictTypeErrors } from './sts-test-helpers.js';

function withRealScriptcWorkspace<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-w79-'));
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

test('Wave 79-80: path-sensitive NonZero lower bounds prune dead Zero arms, eliminate nat_div/nat_mod, promote dynamic U32 NonZero div/mod, fold constant replicates, unbox Int32 bounded accumulators, and emit & NonZero return aspects', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave79_nonzero.bend');
    const stsF64Path = join(dir, 'wave79_f64.sts.ts');
    const stsU32Path = join(dir, 'wave79_u32.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

def rep_zero(+n: Nat) -> List<Nat>:
  match n:
    case 0n:
      []
    case 1n+p:
      0n <> rep_zero(p)

def list_len_go(xs: List<Nat>, +acc: Nat) -> Nat:
  match xs:
    case []:
      acc
    case _ <> rest:
      list_len_go(rest, 1n+acc)

def list_len(xs: List<Nat>) -> Nat:
  list_len_go(xs, 0n)

def climb_go(+steps: Nat, +cur: Nat) -> Nat:
  match steps:
    case 0n:
      cur
    case 1n+s:
      climb_go(s, 1n+cur)

def bounded_acc_go(+fuel: Nat, xs: List<Bool>) -> Nat:
  match fuel:
    case 0n:
      0n
    case 1n+f:
      match xs:
        case []:
          0n
        case h <> rest:
          match h:
            case True{}:
              Nat.add(3n, bounded_acc_go(f, rest))
            case False{}:
              1n+bounded_acc_go(f, rest)

def bounded_acc(xs: List<Bool>, +x: Nat) -> Nat:
  bounded_acc_go(Nat.min(x, 100n), xs)

def prop_branch(+le: Bool, +tokens: Nat, +peak: Nat, +measured: Nat) -> Nat:
  match le:
    case True{}:
      peak
    case False{}:
      Nat.div(Nat.add(Nat.mul(tokens, peak), Nat.sub(measured, 1n)), measured)

def prop_zero_branch(+z: Bool, +tokens: Nat, +peak: Nat, +measured: Nat) -> Nat:
  match z:
    case True{}:
      peak
    case False{}:
      prop_branch(Nat.is_le(tokens, measured), tokens, peak, measured)

def proportional_ceil(+tokens: Nat, +peak: Nat, +measured: Nat) -> Nat:
  prop_zero_branch(Nat.is_eq(measured, 0n), tokens, peak, measured)

def room_step_branch(+fits: Bool, +base: Nat, +room: Nat, +step: Nat) -> Nat:
  match fits:
    case False{}:
      0n
    case True{}:
      Nat.add(Nat.div(Nat.sub(room, base), step), Nat.mod(Nat.sub(room, base), step))

def room_zero_branch(+z: Bool, +base: Nat, +room: Nat, +step: Nat) -> Nat:
  match z:
    case True{}:
      0n
    case False{}:
      room_step_branch(Nat.is_le(base, room), base, room, step)

def guarded_room_slots(+base: Nat, +room: Nat, +step: Nat) -> Nat:
  room_zero_branch(Nat.is_eq(step, 0n), base, room, step)

def min_workers(xs: List<Nat>, +want: Nat) -> Nat:
  match xs:
    case []:
      1n
    case _ <> _:
      climb_go(Nat.sub(Nat.min(Nat.max(want, 1n), list_len(xs)), 1n), Nat.max(list_len(rep_zero(1n)), 1n))

def u32_ratio_branch(+is_zero: Bool, +x: U32, +d: U32) -> U32:
  match is_zero:
    case True{}:
      0
    case False{}:
      U32.add(U32.div(x, d), U32.mod(x, d))

def u32_guarded_ratio(+x: U32, +d: U32) -> U32:
  u32_ratio_branch(U32.is_eq(d, 0), x, d)

law w79_sanity_law:
  {(proportional_ceil(6n, 100n, 4n), guarded_room_slots(20n, 55n, 10n), min_workers([9n, 8n, 7n], 2n), bounded_acc([True{}, False{}, True{}], 10n), U32.to_nat(u32_guarded_ratio(23, 5))) == (150n, 8n, 2n, 7n, 7n) : Nat & Nat & Nat & Nat & Nat}

def w79_sanity_law():
  {==}
`,
      'utf8',
    );

    const fns = 'proportional_ceil,guarded_room_slots,min_workers,bounded_acc,u32_guarded_ratio';
    await run([bendPath, '--fns', fns, '--laws', 'w79_sanity_law', '--proven-kernel', '--sts-module', stsF64Path]);
    await run([
      bendPath,
      '--fns',
      fns,
      '--laws',
      'w79_sanity_law',
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsU32Path,
    ]);

    const f64Src = readFileSync(stsF64Path, 'utf8');
    const u32Src = readFileSync(stsU32Path, 'utf8');
    expect(strictTypeErrors(stsF64Path)).toEqual([]);
    expect(strictTypeErrors(stsU32Path)).toEqual([]);

    // 1. Zero nat_div / nat_mod helper definitions or calls in either f64 or u32 emission:
    expect(f64Src).not.toContain('nat_div');
    expect(f64Src).not.toContain('nat_mod');
    expect(u32Src).not.toContain('nat_div');
    expect(u32Src).not.toContain('nat_mod');

    // 2. Dynamic U32 divisor guarded by `d === 0` promotes to u32_div_nz / u32_mod_nz with NonZero aspect cast:
    expect(f64Src).toContain('u32_div_nz(');
    expect(f64Src).toContain('u32_mod_nz(');
    expect(f64Src).not.toContain('function u32_div(');
    expect(f64Src).not.toContain('function u32_mod(');
    expect(f64Src).toContain('as UInt32 & NonZero');

    // 3. Branchless relational subtraction `(room - base)` under `base <= room` and pruned `rep_zero` helper:
    const slotsBody = f64Src.split('export function guarded_room_slots(')[1]?.split('\n}\n')[0] ?? '';
    expect(slotsBody).not.toContain('?');
    expect(f64Src).toContain('const __L0: List<number> = { $: "Con", head: 0, tail: NIL };');
    expect(f64Src).not.toContain('function rep_zero(');

    // 4. Automatic `& NonZero` return aspect on proven-positive `min_workers` & `Int32` unboxed bounded accumulator:
    expect(f64Src).toMatch(/export function min_workers\([^)]*\): NoThrow<CheckFree<Steady<number & NonZero>>>/);
    expect(u32Src).toMatch(/export function min_workers\([^)]*\): NoThrow<CheckFree<Steady<UInt32 & NonZero>>>/);
    expect(f64Src).toContain(': Int32 = (0 | 0);');

    // 5. Bun runtime parity:
    for (const p of [stsF64Path, stsU32Path]) {
      const mod: unknown = await import(p);
      expect(getExportFn(mod, 'proportional_ceil')(6, 100, 4)).toBe(150);
      expect(getExportFn(mod, 'proportional_ceil')(6, 100, 0)).toBe(100);
      expect(getExportFn(mod, 'guarded_room_slots')(20, 55, 10)).toBe(8);
      expect(getExportFn(mod, 'guarded_room_slots')(60, 55, 10)).toBe(0);
      expect(getExportFn(mod, 'guarded_room_slots')(20, 55, 0)).toBe(0);
      const xs = { $: 'Con', head: 9, tail: { $: 'Con', head: 8, tail: { $: 'Con', head: 7, tail: { $: 'Nil' } } } };
      expect(getExportFn(mod, 'min_workers')(xs, 2)).toBe(2);
      expect(getExportFn(mod, 'min_workers')({ $: 'Nil' }, 4)).toBe(1);
      const bs = {
        $: 'Con',
        head: true,
        tail: { $: 'Con', head: false, tail: { $: 'Con', head: true, tail: { $: 'Nil' } } },
      };
      expect(getExportFn(mod, 'bounded_acc')(bs, 10)).toBe(7);
      expect(getExportFn(mod, 'bounded_acc')(bs, 2)).toBe(4);
      expect(getExportFn(mod, 'u32_guarded_ratio')(23, 5)).toBe(7);
      expect(getExportFn(mod, 'u32_guarded_ratio')(23, 0)).toBe(0);
    }

    // 6. Real `scriptc build --tier static-only --strict --keep-exports --emit=llvm` verification:
    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      for (const [label, srcPath] of [
        ['f64', stsF64Path],
        ['u32', stsU32Path],
      ] as const) {
        const llPath = join(dir, `wave79_${label}.ll`);
        const sc = spawnSync(
          scriptc,
          ['build', srcPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
          { encoding: 'utf8' },
        );
        expect({ label, status: sc.status, stderr: sc.stderr }).toEqual({ label, status: 0, stderr: '' });
      }
    }
  });
});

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
        case h <> rest:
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
      /export function sample_interval\([^)]*\): NoThrow<CheckFree<Steady<number & NonZero & BoundedInt<250, 15000>>>>/,
    );
    expect(src).toMatch(/export function step_tco\([^)]*\): NoThrow<CheckFree<Steady<number & BoundedInt<0, 200>>>>/);

    // 2. Unboxed Int32 TCO loop parameter registers (`fuel` and `acc` + `pred`):
    expect(src).toMatch(/let fuel_\d+: Int32 = \(__in_fuel_\d+ \| 0\);/);
    expect(src).toMatch(/let acc_\d+: Int32 = \(__in_acc_\d+ \| 0\);/);
    expect(src).toMatch(/const pred_\d+: Int32 = \(fuel_\d+ - 1\) \| 0;/);

    // 3. Nat.sub(now, looked) > 20000 strength-reduces to `now > (looked + 20000)` and proves `now >= 20001 >= 10000`,
    // eliminating BOTH saturating-sub ternaries in lease_look_at (leaving only the outer `if` + single `max` ternary):
    const leaseBody = src.split('export function lease_look_at(')[1]?.split('\n}\n')[0] ?? '';
    expect(leaseBody).toContain('+ 20000');
    expect(leaseBody).not.toContain(': 0');

    // 4. Copy-aliased inlined-min chain collapses `nat_min_fn(c2, cap)` without a second ternary:
    const clampBody = src.split('export function double_clamp(')[1]?.split('\n}\n')[0] ?? '';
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
