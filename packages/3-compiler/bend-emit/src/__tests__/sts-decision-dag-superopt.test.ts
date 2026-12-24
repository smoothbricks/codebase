import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { run } from '../cli.js';
import { findTool, getExportFn, strictTypeErrors } from './sts-test-helpers.js';

function withRealScriptcWorkspace<T>(fn: (dir: string) => Promise<T>): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-sts-w90-'));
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

test('Wave 90: 2-leaf decision-DAG ternary factoring, multi-ctor single-read field demand inlining, and switch-arm folding', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave90_dag.bend');
    const stsPath = join(dir, 'wave90_dag.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

type Verdict is Data:
  Allow{}
  Deny{}

type OptVal is Data:
  NoneVal{}
  SomeVal{+v: Nat}

type Event4 is Data:
  EvNoopA{}
  EvNoopB{}
  EvNoopC{}
  EvBump{+delta: Nat}

def nat_add_p(+a: Nat, +b: Nat) -> Nat:
  match a:
    case 0n:
      b
    case 1n+p:
      1n+nat_add_p(p, b)

def decide_verdict(+a: Nat, +b: Nat, +gap: Bool, +proved: Bool, +ack: Bool) -> Verdict:
  match a:
    case 0n:
      match b:
        case 0n:
          match gap:
            case True{}:
              match proved:
                case True{}:
                  Allow{}
                case False{}:
                  Deny{}
            case False{}:
              match proved:
                case True{}:
                  Allow{}
                case False{}:
                  match ack:
                    case True{}:
                      Allow{}
                    case False{}:
                      Deny{}
        case 1n+_:
          Deny{}
    case 1n+_:
      Deny{}

def opt_val_or(o: OptVal, +fb: Nat) -> Nat:
  match o:
    case NoneVal{}:
      fb
    case SomeVal{v}:
      v

def opt_val_is_zero(o: OptVal) -> Bool:
  match o:
    case NoneVal{}:
      False{}
    case SomeVal{v}:
      match v:
        case 0n:
          True{}
        case 1n+_:
          False{}

def apply_event4(+cur: Nat, ev: Event4) -> Nat:
  match ev:
    case EvNoopA{}:
      cur
    case EvNoopB{}:
      cur
    case EvNoopC{}:
      cur
    case EvBump{delta}:
      nat_add_p(cur, delta)

law w90_sanity_law:
  {(decide_verdict(0n, 0n, True{}, True{}, False{}), opt_val_or(SomeVal{7n}, 3n), opt_val_is_zero(SomeVal{0n}), apply_event4(5n, EvNoopB{})) == (Allow{}, 7n, True{}, 5n) : Verdict & Nat & Bool & Nat}

def w90_sanity_law():
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'decide_verdict,opt_val_or,opt_val_is_zero,apply_event4',
      '--laws',
      'w90_sanity_law',
      '--proven-kernel',
      '--aspects-import',
      '@smoothbricks/aspects',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    // 1. 5-level 2-outcome enum decision tree collapses into a single factored short-circuit ternary:
    const decideBody = src.split('export function decide_verdict(')[1]?.split('\n}\n')[0] ?? '';
    expect(decideBody).not.toContain('if (');
    expect(decideBody).toContain('&&');
    expect(decideBody).toContain('||');
    expect(decideBody).toContain('? __C_Verdict_Allow : __C_Verdict_Deny');

    // 2. 2-ctor Option helpers inline `.v` on demand and collapse into single-line `"v" in` expressions:
    const optOrBody = src.split('export function opt_val_or(')[1]?.split('\n}\n')[0] ?? '';
    expect(optOrBody).toContain('"v" in ');
    expect(optOrBody).toContain('.v : ');
    expect(optOrBody).not.toContain('const v');

    const optZeroBody = src.split('export function opt_val_is_zero(')[1]?.split('\n}\n')[0] ?? '';
    expect(optZeroBody).toContain('"v" in ');
    expect(optZeroBody).toContain('.v === 0');
    expect(optZeroBody).not.toContain('const v');

    // 3. 3 identical no-op Event4 arms fold into default while EvBump inlines `.delta`:
    const applyBody = src.split('export function apply_event4(')[1]?.split('\n}\n')[0] ?? '';
    expect((applyBody.match(/case /g) ?? []).length).toBe(1);
    expect(applyBody).toContain('.delta');
    expect(applyBody).not.toContain('const delta');

    // 4. Runtime semantic parity:
    const mod: unknown = await import(stsPath);
    const decideFn = getExportFn(mod, 'decide_verdict');
    const optOrFn = getExportFn(mod, 'opt_val_or');
    const optZeroFn = getExportFn(mod, 'opt_val_is_zero');
    const applyFn = getExportFn(mod, 'apply_event4');
    expect(decideFn(0, 0, true, false, true)).toEqual({ $: 'Deny' });
    expect(decideFn(0, 0, false, false, true)).toEqual({ $: 'Allow' });
    expect(optOrFn({ $: 'SomeVal', v: 9 }, 2)).toBe(9);
    expect(optOrFn({ $: 'NoneVal' }, 2)).toBe(2);
    expect(optZeroFn({ $: 'SomeVal', v: 0 })).toBe(true);
    expect(optZeroFn({ $: 'NoneVal' })).toBe(false);
    expect(applyFn(10, { $: 'EvNoopC' })).toBe(10);
    expect(applyFn(10, { $: 'EvBump', delta: 4 })).toBe(14);

    // 5. Real scriptc static-only strict LLVM compilation with --keep-exports:
    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave90_dag.ll');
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
}, 60_000);
