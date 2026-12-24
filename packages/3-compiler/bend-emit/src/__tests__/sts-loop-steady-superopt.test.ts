import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from '../cli.js';
import { findTool, getExportFn, strictTypeErrors } from './sts-test-helpers.js';

function withRealScriptcWorkspace<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-w77-'));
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

test('Wave 77: Acyclic list-spine 2^43 & countdown-fuel loop bounds elide Safe-Nat 2^48 checks, infer Steady<T>, and unbox Int32 bitops under scriptc static-only', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave77_sts.bend');
    const stsPath = join(dir, 'wave77_sts.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

type Found is Data:
  FMiss{}
  FHit{idx: Nat}

type TriStatus is Data:
  SNone{}
  SWarn{code: Nat}
  SHalt{code: Nat, fatal: Bool}

def keep_unless_none(cur: TriStatus, fallback: TriStatus) -> TriStatus:
  match cur:
    case SNone{}:
      fallback
    case SWarn{_}:
      cur
    case SHalt{_, _}:
      cur

def list_len_acc(xs: List<Nat>, acc: Nat) -> Nat:
  match xs:
    case []:
      acc
    case _ <> rest:
      list_len_acc(rest, Nat.add(acc, 1n))

def list_len(xs: List<Nat>) -> Nat:
  list_len_acc(xs, 0n)

def find_idx_bump(f: Found) -> Found:
  match f:
    case FMiss{}:
      FMiss{}
    case FHit{i}:
      FHit{Nat.add(1n, i)}

def find_idx_pick(hit: Bool, rest_found: Found) -> Found:
  match hit:
    case True{}:
      FHit{0n}
    case False{}:
      find_idx_bump(rest_found)

def find_idx(xs: List<Nat>, +target: Nat) -> Found:
  match xs:
    case []:
      FMiss{}
    case h <> rest:
      find_idx_pick(Nat.is_eq(h, target), find_idx(rest, target))

def fuel_step_acc(fuel: Nat, hit: Bool, acc: Nat) -> Nat:
  match fuel:
    case 0n:
      acc
    case 1n+rem:
      match hit:
        case True{}:
          fuel_step_acc(rem, False{}, Nat.add(acc, 3n))
        case False{}:
          fuel_step_acc(rem, True{}, Nat.add(acc, 1n))

def bounded_fuel_score(x: Nat) -> Nat:
  fuel_step_acc(Nat.min(x, 64n), True{}, 0n)

def bit_metrics(+v: U32) -> Nat:
  Nat.add(U32.popcount(v), Nat.add(U32.ctz(v), U32.log2(v)))

law wave77_sanity_law:
  {Nat.add(list_len([4n, 9n]), Nat.add(bounded_fuel_score(10n), bit_metrics(12))) == 29n : Nat}

def wave77_sanity_law():
  {==}

law find_idx_law:
  {find_idx([4n, 9n], 9n) == FHit{1n} : Found}

def find_idx_law():
  {==}

law keep_status_law:
  for fb: TriStatus
  {keep_unless_none(SNone{}, fb) == fb : TriStatus}

def keep_status_law(fb):
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'list_len,find_idx,bounded_fuel_score,bit_metrics,keep_unless_none',
      '--laws',
      'wave77_sanity_law,find_idx_law,keep_status_law',
      '--proven-kernel',
      '--scriptc-types-import',
      '@smoothbricks/aspects',
      '--aspects-import',
      '@smoothbricks/aspects',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);
    expect(src).not.toContain('nat_add(');
    expect(src).toMatch(
      /export function list_len\([^)]*\): NoThrow<CheckFree<Steady<number & NonNegative & BitWidth<44>>>>/,
    );
    expect(src).toMatch(
      /export function bounded_fuel_score\([^)]*\): NoThrow<CheckFree<Steady<number & NonNegative & BitWidth<8> & BoundedInt<0, 192>>>>/,
    );
    expect(src).toMatch(
      /export function bit_metrics\([^)]*\): NoThrow<CheckFree<Steady<number & NonNegative & BitWidth<7> & BoundedInt<0, 95>>>>/,
    );
    expect(src).toMatch(/export function find_idx\([^)]*\): NoThrow<Found>/);
    expect(src).not.toMatch(/@establish\s*\*\//);
    expect(src).toContain('@checkfree @establish NonNegative, BitWidth(8), BoundedInt(0,192)');
    expect(src).toMatch(/export function keep_unless_none\([^)]*\): NoThrow<CheckFree<Steady<TriStatus>>>/);
    expect(src).toContain('let x: Int32 = a | 0;');

    const mod: unknown = await import(stsPath);
    const listLen = getExportFn(mod, 'list_len');
    const findIdx = getExportFn(mod, 'find_idx');
    const fuelScore = getExportFn(mod, 'bounded_fuel_score');
    const bitMetrics = getExportFn(mod, 'bit_metrics');
    const sample = { $: 'Con', head: 4, tail: { $: 'Con', head: 9, tail: { $: 'Nil' } } };
    expect(listLen(sample)).toBe(2);
    expect(findIdx(sample, 9)).toEqual({ $: 'FHit', idx: 1 });
    expect(findIdx(sample, 7)).toEqual({ $: 'FMiss' });
    expect(fuelScore(10)).toBe(20);
    expect(fuelScore(100)).toBe(128);
    expect(bitMetrics(12)).toBe(2 + 2 + 3);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave77_sts.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      const llSrc = readFileSync(llPath, 'utf8');
      expect(llSrc).not.toContain('@scr_exc_active');
      expect(llSrc).not.toContain('@scr_cyc_alloc');
      expect(llSrc).not.toContain('sc_rtrace_');
      expect(llSrc).not.toContain('retag');
    }
  });
});
