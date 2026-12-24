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
    const decideBody = src.split('export function decide_verdict(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(decideBody).not.toContain('if (');
    expect(decideBody).toContain('&&');
    expect(decideBody).toContain('||');
    expect(decideBody).toContain('? __C_Verdict_Allow : __C_Verdict_Deny');

    // 2. 2-ctor Option helpers inline `.v` on demand and collapse into single-line `"v" in` expressions:
    const optOrBody = src.split('export function opt_val_or(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(optOrBody).toContain('"v" in ');
    expect(optOrBody).toContain('.v : ');
    expect(optOrBody).not.toContain('const v');

    const optZeroBody = src.split('export function opt_val_is_zero(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(optZeroBody).toContain('"v" in ');
    expect(optZeroBody).toContain('.v === 0');
    expect(optZeroBody).not.toContain('const v');

    // 3. 3 identical no-op Event4 arms fold into default while EvBump inlines `.delta`:
    const applyBody = src.split('export function apply_event4(').at(-1)?.split('\n}\n')[0] ?? '';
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
});

test('Wave 91: 3+-ctor single-exception ternary collapse, nullary singleton switch-arm unification, and same-ctor object-return mux', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave91_mux.bend');
    const stsPath = join(dir, 'wave91_mux.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

type Reason is Data:
  RNone{}
  RCpu{}
  RMem{}
  RLock{}

type Outcome is Data:
  Outcome{waiting: Reason, needs_cpu: Bool, free: Nat}

def first_reason(prev: Reason, next: Reason) -> Reason:
  match prev:
    case RNone{}:
      next
    case RCpu{}:
      prev
    case RMem{}:
      prev
    case RLock{}:
      prev

def finish_stop(r: Reason, +free: Nat) -> Outcome:
  match r:
    case RNone{}:
      Outcome{RNone{}, False{}, free}
    case RCpu{}:
      Outcome{RCpu{}, True{}, free}
    case RMem{}:
      Outcome{RMem{}, False{}, free}
    case RLock{}:
      Outcome{RLock{}, False{}, free}

def blocked_outcome(+has_items: Bool, +free: Nat) -> Outcome:
  match has_items:
    case True{}:
      Outcome{RLock{}, False{}, free}
    case False{}:
      Outcome{RNone{}, False{}, free}

law w91_sanity_law:
  {(first_reason(RNone{}, RLock{}), finish_stop(RMem{}, 4n), blocked_outcome(True{}, 2n)) == (RLock{}, Outcome{RMem{}, False{}, 4n}, Outcome{RLock{}, False{}, 2n}) : Reason & Outcome & Outcome}

def w91_sanity_law():
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'first_reason,finish_stop,blocked_outcome',
      '--laws',
      'w91_sanity_law',
      '--proven-kernel',
      '--aspects-import',
      '@smoothbricks/aspects',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);

    // 1. 4-ctor single-exception identity match collapses directly to ternary with zero __keep local:
    const firstBody = src.split('export function first_reason(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(firstBody).not.toContain('switch');
    expect(firstBody).not.toContain('__keep_');
    expect(firstBody).toContain('.$ === "RNone" ?');

    // 2. Nullary singleton-to-scrutinee normalization folds RNone/RMem/RLock into default -> 1-arm switch -> single Outcome object mux!
    const finishBody = src.split('export function finish_stop(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(finishBody).not.toContain('case "RMem"');
    expect(finishBody).not.toContain('case "RLock"');
    expect(finishBody).not.toContain('switch');
    expect(finishBody).toContain('needs_cpu:');

    // 3. Same-ctor pure object-literal return mux merges two Outcome allocations into one:
    const blockedBody = src.split('export function blocked_outcome(').at(-1)?.split('\n}\n')[0] ?? '';
    expect((blockedBody.match(/\$: "Outcome"/g) ?? []).length).toBe(1);
    expect(blockedBody).toContain('? __C_Reason_RLock : __C_Reason_RNone');

    const mod: unknown = await import(stsPath);
    const firstFn = getExportFn(mod, 'first_reason');
    const finishFn = getExportFn(mod, 'finish_stop');
    const blockedFn = getExportFn(mod, 'blocked_outcome');
    expect(firstFn({ $: 'RNone' }, { $: 'RCpu' })).toEqual({ $: 'RCpu' });
    expect(firstFn({ $: 'RMem' }, { $: 'RCpu' })).toEqual({ $: 'RMem' });
    expect(finishFn({ $: 'RCpu' }, 7)).toEqual({ $: 'Outcome', waiting: { $: 'RCpu' }, needs_cpu: true, free: 7 });
    expect(finishFn({ $: 'RMem' }, 7)).toEqual({ $: 'Outcome', waiting: { $: 'RMem' }, needs_cpu: false, free: 7 });
    expect(blockedFn(true, 3)).toEqual({ $: 'Outcome', waiting: { $: 'RLock' }, needs_cpu: false, free: 3 });
    expect(blockedFn(false, 3)).toEqual({ $: 'Outcome', waiting: { $: 'RNone' }, needs_cpu: false, free: 3 });

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave91_mux.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect({ status: sc.status, stderr: sc.stderr }).toEqual({ status: 0, stderr: '' });
      const ll = readFileSync(llPath, 'utf8');
      expect(ll).not.toContain('retag');
    }
  });
});

test('Wave 92: unsigned U32 comparison polarity on hoisted vars and zero-alloca-double flattened early-return inline pick_u32 guards', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave92_u32_guards.bend');
    const stsPath = join(dir, 'wave92_u32_guards.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

def pick_u32(+c: Bool, +t: U32, +f: U32) -> U32:
  match c:
    case True{}:
      t
    case False{}:
      f

def can_claim_high_u32(+mask: U32, +bit: U32, +cur: U32, +hwm: U32, +need: U32, +cap: U32) -> U32:
  pick_u32(U32.is_eq(U32.and(mask, bit), 0), 0, pick_u32(U32.is_eq(cur, hwm), pick_u32(U32.is_le(need, cap), pick_u32(U32.is_le(cur, U32.sub(cap, need)), 1, 0), 0), 0))

def choose_lane_u32(+a: U32, +b: U32) -> U32:
  pick_u32(U32.is_eq(a, 4294967295), 9, pick_u32(U32.is_le(a, b), U32.add(a, b), b))

law w92_high_bit_law:
  {(can_claim_high_u32(2147483648, 2147483648, 2147483648, 2147483648, 4, 2147483652), choose_lane_u32(2147483648, 1)) == (1, 1) : U32 & U32}

def w92_high_bit_law():
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'can_claim_high_u32,choose_lane_u32',
      '--laws',
      'w92_high_bit_law',
      '--proven-kernel',
      '--aspects-import',
      '@smoothbricks/aspects',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);
    expect(src).not.toMatch(/@establish\s*\*\//);

    const claimBody = src.split('export function can_claim_high_u32(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(claimBody).not.toContain('?');
    expect(claimBody).toContain('&&');
    expect(claimBody).toContain('(__u_need');
    expect(claimBody).toContain('>>> 0) <= (__u_cap');

    const laneBody = src.split('export function choose_lane_u32(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(laneBody).toContain('(4294967295 >>> 0)');
    expect(laneBody).not.toContain('?');

    const mod: unknown = await import(stsPath);
    const claimFn = getExportFn(mod, 'can_claim_high_u32');
    const laneFn = getExportFn(mod, 'choose_lane_u32');
    expect(claimFn(0x80000000, 0x80000000, 0x80000000, 0x80000000, 4, 0x80000004)).toBe(1);
    expect(claimFn(0x80000000, 0x80000000, 0x80000000, 0x80000000, 0x90000000, 4)).toBe(0);
    expect(laneFn(0xffffffff, 5)).toBe(9);
    expect(laneFn(0x80000000, 1)).toBe(1);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave92_u32_guards.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect({ status: sc.status, stderr: sc.stderr }).toEqual({ status: 0, stderr: '' });
      const ll = readFileSync(llPath, 'utf8');
      expect(ll).not.toMatch(/%s\d+ = alloca double/);
      expect(ll).not.toContain('tern.t');
      expect(ll).toContain('icmp ule i32');
    }
  });
});

test('Wave 93: branchless SWAR bit-implication closure, relational min/max expansion, embedded inline call lifting, and multi-tail guard fusion', async () => {
  await withRealScriptcWorkspace(async (dir) => {
    const bendPath = join(dir, 'wave93_swar_and_guards.bend');
    const stsPath = join(dir, 'wave93_swar_and_guards.sts.ts');
    writeFileSync(
      bendPath,
      `import Base

def pick_u32(+c: Bool, +t: U32, +f: U32) -> U32:
  match c:
    case True{}:
      t
    case False{}:
      f

def u32_max(+a: U32, +b: U32) -> U32:
  pick_u32(U32.is_gt(a, b), a, b)

def close_pow2_u32(+m: U32) -> U32:
  pick_u32(U32.is_eq(U32.and(m, 128), 0), m, U32.or(m, 64))

def close_ss_u32(+m: U32) -> U32:
  pick_u32(U32.is_eq(U32.and(m, 512), 0), m, U32.or(m, 1280))

def close_implications_u32(+mask: U32) -> U32:
  +m0: U32 = close_pow2_u32(close_ss_u32(U32.and(mask, 4095)))
  U32.and(pick_u32(U32.is_eq(U32.and(m0, 32), 0), m0, U32.or(m0, 31)), 4095)

def is_deductive_u32(+tag: U32) -> U32:
  pick_u32(U32.is_eq(tag, 1), 1, pick_u32(U32.is_eq(tag, 2), 1, pick_u32(U32.is_eq(tag, 3), 1, pick_u32(U32.is_eq(tag, 4), 1, 0))))

def effective_mask_u32(+proven: U32, +tag: U32) -> U32:
  pick_u32(U32.is_eq(is_deductive_u32(tag), 0), 0, close_implications_u32(proven))

def compute_gap_u32(+req: U32, +proven: U32, +tag: U32) -> U32:
  U32.and(U32.and(req, 4095), U32.xor(effective_mask_u32(proven, tag), 4095))

def needs_compaction_u32(+used: U32, +live: U32) -> U32:
  pick_u32(U32.is_gt(used, u32_max(32768, U32.mul(live, 4))), 1, 0)

def next_cap_u32(+live: U32, +add_len: U32) -> U32:
  u32_max(16384, u32_max(U32.mul(live, 2), U32.add(U32.add(live, add_len), 4096)))

def select_tier_nat(+verdict_only: Bool, +downstream_hit: Bool, +top_level: Bool, +self_contained: Bool) -> Nat:
  match verdict_only:
    case True{}:
      1n
    case False{}:
      match downstream_hit:
        case True{}:
          match top_level:
            case True{}:
              match self_contained:
                case True{}:
                  2n
                case False{}:
                  3n
            case False{}:
              1n
        case False{}:
          match self_contained:
            case True{}:
              2n
            case False{}:
              3n

law w93_swar_law:
  {(close_implications_u32(544), compute_gap_u32(1599, 544, 0), compute_gap_u32(1599, 544, 2), needs_compaction_u32(40000, 8000), next_cap_u32(100, 200), select_tier_nat(False{}, True{}, False{}, True{})) == (1855, 1599, 0, 1, 16384, 1n) : U32 & U32 & U32 & U32 & U32 & Nat}

def w93_swar_law():
  {==}
`,
      'utf8',
    );

    await run([
      bendPath,
      '--fns',
      'close_implications_u32,compute_gap_u32,needs_compaction_u32,next_cap_u32,select_tier_nat',
      '--laws',
      'w93_swar_law',
      '--proven-kernel',
      '--aspects-import',
      '@smoothbricks/aspects',
      '--sts-module',
      stsPath,
    ]);

    const src = readFileSync(stsPath, 'utf8');
    expect(strictTypeErrors(stsPath)).toEqual([]);
    expect(src).not.toContain(' ? ');

    const closeBody = src.split('export function close_implications_u32(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(closeBody).not.toContain('if (');
    expect(closeBody).toContain('0 - ((');
    expect(closeBody).toContain('<< 6');

    const gapBody = src.split('export function compute_gap_u32(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(gapBody).not.toContain('& 4095) >>> 0) & 4095');

    const compactBody = src.split('export function needs_compaction_u32(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(compactBody).toContain('> 32768');
    expect(compactBody).toContain('&&');

    const tierBody = src.split('export function select_tier_nat(').at(-1)?.split('\n}\n')[0] ?? '';
    expect(tierBody).toContain('||');
    expect(tierBody).toContain('&& !');

    const mod: unknown = await import(stsPath);
    const closeFn = getExportFn(mod, 'close_implications_u32');
    const gapFn = getExportFn(mod, 'compute_gap_u32');
    const compactFn = getExportFn(mod, 'needs_compaction_u32');
    const capFn = getExportFn(mod, 'next_cap_u32');
    const tierFn = getExportFn(mod, 'select_tier_nat');
    expect(closeFn(512 | 128 | 32)).toBe(512 | 1280 | 128 | 64 | 32 | 31);
    expect(gapFn(1599, 544, 0)).toBe(1599);
    expect(gapFn(1599, 544, 2)).toBe(0);
    expect(compactFn(30000, 100)).toBe(0);
    expect(compactFn(40000, 8000)).toBe(1);
    expect(compactFn(40000, 12000)).toBe(0);
    expect(capFn(100, 200)).toBe(16384);
    expect(capFn(20000, 100)).toBe(40000);
    expect(tierFn(false, true, false, true)).toBe(1);
    expect(tierFn(false, true, true, false)).toBe(3);

    const scriptc = findTool('scriptc');
    if (scriptc !== null) {
      const llPath = join(dir, 'wave93_swar_and_guards.ll');
      const sc = spawnSync(
        scriptc,
        ['build', stsPath, '--tier', 'static-only', '--strict', '--keep-exports', '--emit=llvm', '-o', llPath],
        { encoding: 'utf8' },
      );
      expect({ status: sc.status, stderr: sc.stderr }).toEqual({ status: 0, stderr: '' });
      const ll = readFileSync(llPath, 'utf8');
      expect(ll).not.toMatch(/%s\d+ = alloca double/);
      expect(ll).not.toContain('tern.');
      expect(ll).not.toContain('@scr_exc_active');
    }
  });
});
