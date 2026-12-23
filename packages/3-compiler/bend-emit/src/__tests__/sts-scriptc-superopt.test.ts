import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from '../cli.js';
import { findTool, getExportFn, strictTypeErrors } from './sts-test-helpers.js';

function withRealScriptcWorkspace<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-w71-'));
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

test('Wave 71: --sts-module emits Acyclic/Immutable zero-cycle-GC contracts, O(1) shape-tag `in` narrowing, Int32[] scalar Right-Fold, generalized NoThrow, and compiles under `scriptc --tier static-only --strict`', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave71_sts.bend');
    const stsPath = join(dir, 'wave71_sts.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

type Mode is Data:
  MIdle{}
  MBusy{}
  MDraining{}

type Gate is Data:
  GClosed{}
  GOpen{limit: U32, used: U32}

type Decision is Data:
  DStop{mode: Mode}
  DWait{mode: Mode, need: U32}
  DRun{rem: U32, active: U32}

def step_idle(+fits: Bool, +limit: U32, +total: U32) -> Decision:
  match fits:
    case True{}:
      DRun{U32.sub(limit, total), total}
    case False{}:
      DWait{MBusy{}, U32.sub(total, limit)}

def step_gate(g: Gate, +mode: Mode, +ask: U32) -> Decision:
  match g:
    case GClosed{}:
      DStop{MIdle{}}
    case GOpen{+limit, +used}:
      match mode:
        case MIdle{}:
          step_idle(U32.is_le(U32.add(used, ask), limit), limit, U32.add(used, ask))
        case MBusy{}:
          DWait{MBusy{}, ask}
        case MDraining{}:
          DStop{MDraining{}}

def sum_active(xs: List<Decision>, acc: U32) -> U32:
  match xs:
    case []:
      acc
    case d <> rest:
      match d:
        case DStop{_}:
          sum_active(rest, acc)
        case DWait{_, _}:
          sum_active(rest, acc)
        case DRun{_, active}:
          sum_active(rest, U32.add(acc, active))

def xor_shift_fold(xs: List<U32>) -> U32:
  match xs:
    case []:
      0
    case h <> rest:
      U32.xor(h, U32.shl(xor_shift_fold(rest)))

def concat_u32(a: List<U32>, b: List<U32>) -> List<U32>:
  List.append(&1, U32, a, b)

law gate_closed_law:
  for +ask: U32
  {step_gate(GClosed{}, MIdle{}, ask) == DStop{MIdle{}} : Decision}

def gate_closed_law(ask):
  {==}

law fold_sanity_law:
  {U32.add(sum_active([DRun{4, 6}, DStop{MIdle{}}], 0), xor_shift_fold(concat_u32([3], [5]))) == 15 : U32}

def fold_sanity_law():
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'step_gate,sum_active,xor_shift_fold,concat_u32',
      '--laws',
      'gate_closed_law,fold_sanity_law',
      '--proven-kernel',
      '--nat-repr',
      'u32',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    // 1. Acyclic & Immutable contracts without SC7006 Int32-in-alias errors:
    expect(src).toContain('import type { Acyclic, Immutable, Int32, NoThrow } from "@scriptc/types";');
    expect(src).toContain('export type Mode = (0 | 1 | 2) & BoundedInt<0, 2>;');
    expect(src).not.toContain('& Int32 & BoundedInt');
    expect(src).toContain('type __List_Nil = Acyclic<{ readonly $: "Nil" }>;');
    expect(src).toContain('export const NIL: Immutable<__List_Nil> = { $: "Nil" };');
    expect(src).toContain('type __Adt_Gate_GOpen = Acyclic<');

    // 2. O(1) shape-tag `in` narrowing on 2-variant Gate & List<T>, and exhaustive `default:` on 3-variant Decision:
    expect(src).toContain('if ("limit" in g_');
    expect(src).toContain('if ("head" in xs_');
    expect(src).toContain('default: {');

    // 3. Generalized NoThrow<CheckFree<...>> across ADT, List, TCO, and scalar Int32[] Right-Fold:
    expect(src).toMatch(/export function step_gate\([^)]*\): NoThrow<CheckFree<Decision>>/);
    expect(src).toMatch(/export function sum_active\([^)]*\): NoThrow<CheckFree<UInt32>>/);
    expect(src).toMatch(/export function xor_shift_fold\([^)]*\): NoThrow<CheckFree<UInt32>>/);
    expect(src).toMatch(/export function concat_u32\([^)]*\): NoThrow<CheckFree<List<UInt32>>>/);
    expect(src).toContain('const __rf_0: Int32[] = [];');

    // 4. Runtime parity in Bun:
    const mod: unknown = await import(stsPath);
    const stepGate = getExportFn(mod, 'step_gate');
    const sumActive = getExportFn(mod, 'sum_active');
    const xorShiftFold = getExportFn(mod, 'xor_shift_fold');
    const concatU32 = getExportFn(mod, 'concat_u32');

    expect(stepGate({ $: 'GClosed' }, 0, 5)).toEqual({ $: 'DStop', mode: 0 });
    expect(stepGate({ $: 'GOpen', limit: 10, used: 3 }, 0, 4)).toEqual({ $: 'DRun', rem: 3, active: 7 });
    expect(stepGate({ $: 'GOpen', limit: 10, used: 8 }, 0, 5)).toEqual({ $: 'DWait', mode: 1, need: 3 });

    const dList = {
      $: 'Con',
      head: { $: 'DRun', rem: 3, active: 7 },
      tail: {
        $: 'Con',
        head: { $: 'DWait', mode: 1, need: 3 },
        tail: { $: 'Con', head: { $: 'DRun', rem: 1, active: 9 }, tail: { $: 'Nil' } },
      },
    };
    expect(sumActive(dList, 0)).toBe(16);
    const l1 = { $: 'Con', head: 3, tail: { $: 'Con', head: 5, tail: { $: 'Nil' } } };
    const l2 = { $: 'Con', head: 9, tail: { $: 'Nil' } };
    expect(xorShiftFold(concatU32(l1, l2))).toBe(3 ^ ((5 ^ (9 << 1)) << 1));

    // 5. Real `scriptc build --tier static-only --strict` + LLVM IR verification:
    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave71_sts.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect(sc.status).toBe(0);
      const llSrc = readFileSync(llPath, 'utf8');
      // Zero exception-polling globals and zero cycle-collector tracing across pure Acyclic ADTs & Lists!
      expect(llSrc).not.toContain('@scr_exc_active');
      expect(llSrc).not.toContain('sc_rtrace_');
      expect(llSrc).not.toContain('@scr_cyc_alloc');
    }
  });
});
