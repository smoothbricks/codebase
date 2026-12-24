import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from '../cli.js';
import { findTool, getExportFn, strictTypeErrors } from './sts-test-helpers.js';

function withRealScriptcWorkspace<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-w87-'));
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

test('Wave 87: path-sensitive record identity reuse, 1-ctor single-use field demand inlining, and short-circuit boolean returns', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave87_identity.bend');
    const stsPath = join(dir, 'wave87_identity.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

type OptNat is Data:
  OptNone{}
  OptSome{v: Nat}

type Phase is Data:
  PhaseIdle{}
  PhaseRun{}
  PhaseGap{}

type SlotState is Data:
  SlotState{closing: Bool, active: Nat, limit: OptNat, backlog: +List<Nat>}

def tick_limit(+active: Nat, limit: OptNat, backlog: +List<Nat>) -> SlotState:
  match limit:
    case OptSome{v}:
      SlotState{False{}, active, OptSome{v}, backlog}
    case _:
      SlotState{False{}, active, OptNone{}, backlog}

def tick_noop(+force: Bool, s: SlotState) -> SlotState:
  match force:
    case True{}:
      match s:
        case SlotState{+closing, +active, limit, backlog}:
          match closing:
            case True{}:
              SlotState{True{}, active, limit, backlog}
            case False{}:
              tick_limit(active, limit, backlog)
    case False{}:
      match s:
        case SlotState{+closing, +active, limit, backlog}:
          match closing:
            case True{}:
              SlotState{True{}, active, limit, backlog}
            case False{}:
              match active:
                case 0n:
                  SlotState{False{}, 0n, limit, backlog}
                case 1n+p:
                  SlotState{False{}, 1n+p, limit, backlog}

def can_reclaim(+s: SlotState, +probe_err: Bool, +phase: Phase) -> Bool:
  match s:
    case SlotState{+closing, +active, _, _}:
      match closing:
        case False{}:
          False{}
        case True{}:
          match active:
            case 0n:
              match probe_err:
                case True{}:
                  True{}
                case False{}:
                  match phase:
                    case PhaseGap{}:
                      True{}
                    case _:
                      False{}
            case 1n+_:
              False{}

law w87_sanity_law:
  {(tick_noop(True{}, SlotState{False{}, 0n, OptNone{}, []}), can_reclaim(SlotState{True{}, 0n, OptNone{}, []}, False{}, PhaseGap{})) == (SlotState{False{}, 0n, OptNone{}, []}, True{}) : SlotState & Bool}

def w87_sanity_law():
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'tick_noop,can_reclaim',
      '--laws',
      'w87_sanity_law',
      '--proven-kernel',
      '--aspects-import',
      '@smoothbricks/aspects',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    // 1. All branches of tick_noop reconstruct the identical SlotState under path-sensitive facts,
    // collapsing the entire function to zero-allocation Steady identity `return s_N;`!
    const tickBody = src.split('export function tick_noop(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(tickBody).not.toContain("$: 'SlotState'");
    expect(tickBody).not.toContain('$: "SlotState"');
    expect(src).toMatch(/export function tick_noop\([^)]*\): NoThrow<CheckFree<Steady<SlotState>>>/);

    // 2. can_reclaim inlines single-read 1-ctor fields on demand and collapses nested if/switch returns to && / || / ===:
    const reclaimBody = src.split('export function can_reclaim(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(reclaimBody).not.toContain('const closing');
    expect(reclaimBody).not.toContain('const active');
    expect(reclaimBody).not.toContain('switch (');
    expect(reclaimBody).toContain('&&');
    expect(reclaimBody).toContain('||');
    expect(reclaimBody).toContain('=== "PhaseGap"');

    // 3. Runtime semantic check including object reference identity (`toBe`) on no-op tick:
    const mod: unknown = await import(stsPath);
    const tickFn = getExportFn(mod, 'tick_noop');
    const reclaimFn = getExportFn(mod, 'can_reclaim');
    const st = { $: 'SlotState', closing: true, active: 0, limit: { $: 'OptNone' }, backlog: { $: 'Nil' } } as const;
    expect(tickFn(false, st)).toBe(st);
    expect(reclaimFn(st, false, { $: 'PhaseGap' })).toBe(true);
    expect(reclaimFn(st, false, { $: 'PhaseIdle' })).toBe(false);

    // 4. Real scriptc static-only strict LLVM compilation with --keep-exports:
    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave87_identity.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect({ status: sc.status, stderr: sc.stderr }).toEqual({ status: 0, stderr: '' });
      const ll = readFileSync(llPath, 'utf8');
      expect(ll).not.toContain('@scr_exc_active');
      expect(ll).not.toContain('@scr_cyc_alloc');
    }
  });
});
