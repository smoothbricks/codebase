# Proven scheduling, sizing, bounds, liveness, suite-minimum, and staging kernel for
# `@smoothbricks/exec-schedule` (consumed by `@smoothbricks/nx-plugin:bounded-exec`).
#
# Emitted via `@smoothbricks/bend-emit --proven-kernel --ts-module` into TWO disjoint modules:
#
# 1. `sizing-kernel.ts` (keyed — affects command/env/verdict):
#    cap_ceiling, clamp_positive, combine_ceilings, size_grant,
#    effective_cpu_active_ms, step_bounds, admission_wait_ms, step_admission_wait,
#    cpu_sample_interval_ms, cpu_progress_threshold_ms
#
# 2. `pool-kernel.ts` (outputNeutral — pool admission, memory scaling, lock-set exclusivity,
#    release-once, staging, retry, LPT):
#    charge_at, tokens_fitting, admit_queue, place_index, release_holder, staging_slots_grant,
#    compile_budget, killed_from_outside, lease_look_at, lease_remaining_ms,
#    suite_wall, suite_minimum, fewest_threads_within, whole_suite_minimum
#
# All memory quantities in `pool-kernel` are KiB-normalized (`*_kib`) so products like
# `room_kib * measured` and `peak_kib * tokens` stay far below the 48-bit Nat bound even
# on multi-TiB hosts.
import Base

# --- O(1) Nat & OptNat helpers (Nat.add/sub/mul/div/is_le lower to native O(1) ops) -----

type OptNat is Data:
  OptNone{}
  OptSome{v: Nat}

def opt_or(o: OptNat, fallback: Nat) -> Nat:
  match o:
    case OptNone{}:
      fallback
    case OptSome{v}:
      v

def if_nat(cond: Bool, a: Nat, b: Nat) -> Nat:
  match cond:
    case True{}:
      a
    case False{}:
      b

def min_nat(+a: Nat, +b: Nat) -> Nat:
  if_nat(Nat.is_le(a, b), a, b)

def max_nat(+a: Nat, +b: Nat) -> Nat:
  if_nat(Nat.is_le(a, b), b, a)

def pos_nat(n: Nat) -> Nat:
  match n:
    case 0n:
      1n
    case 1n+p:
      1n+p

# --- 1. Unified ceiling & clamping primitives (sizing-kernel) ---------------------------

# Cap `value` by `ceiling`, where `0n` means uncapped.
def cap_ceiling(+value: Nat, +ceiling: Nat) -> Nat:
  match ceiling:
    case 0n:
      value
    case 1n+c:
      min_nat(value, 1n+c)

# Cap `value` by `ceiling` (0 = uncapped), always at least 1.
def clamp_positive(+value: Nat, +ceiling: Nat) -> Nat:
  max_nat(1n, cap_ceiling(value, ceiling))

# Combine two optional ceilings (0 = absent): a configured ceiling may lower an inherited
# ceiling, never raise it.
def combine_ceilings(+inherited: Nat, +configured: Nat) -> Nat:
  match inherited configured:
    case 0n b:
      b
    case 1n+a 0n:
      1n+a
    case 1n+a 1n+b:
      min_nat(1n+a, 1n+b)

# Size a runner's thread/worker count from its bounded demand, pool grant, optional ceiling
# (0 = uncapped), and whether a case-gate lends extra tokens per test case.
def size_grant(+want: Nat, +grant: Nat, +ceiling: Nat, gated: Bool) -> Nat:
  match gated:
    case True{}:
      cap_ceiling(want, ceiling)
    case False{}:
      cap_ceiling(min_nat(want, grant), ceiling)

# --- 2. KiB-normalized tagged memory models (Flat / Proportional / Affine) --------------

type MemoryModel is Data:
  MemFlat{kib: Nat}
  MemProportional{peak_kib: Nat, measured: Nat}
  MemAffine{base_kib: Nat, per_job_kib: Nat}

def ceil_div(+num: Nat, +denom: Nat) -> Nat:
  match denom:
    case 0n:
      0n
    case 1n+d:
      Nat.div(Nat.add(num, d), 1n+d)

def charge_scaled(+peak_kib: Nat, +measured: Nat, +tokens: Nat, within: Bool) -> Nat:
  match within:
    case True{}:
      peak_kib
    case False{}:
      ceil_div(Nat.mul(tokens, peak_kib), measured)

def charge_proportional(+peak_kib: Nat, +measured: Nat, +tokens: Nat) -> Nat:
  match measured:
    case 0n:
      peak_kib
    case 1n+m:
      charge_scaled(peak_kib, 1n+m, tokens, Nat.is_le(tokens, 1n+m))

def charge_raw(+mem: MemoryModel, +tokens: Nat) -> Nat:
  match mem:
    case MemFlat{f}:
      f
    case MemProportional{p, m}:
      charge_proportional(p, m, tokens)
    case MemAffine{b, s}:
      Nat.add(b, Nat.mul(tokens, s))

# KiB charged for `tokens` jobs with an explicit lower floor `floor_kib`:
# - `tokens == 0`: 0
# - `tokens > 0`: `max(raw(mem, tokens), floor_kib)` where:
#   - `MemFlat{f}` -> `f`
#   - `MemProportional{p, m}` -> `max(p, ceil(p * tokens / m))` (flat `p` when `m == 0`)
#   - `MemAffine{b, s}` -> `b + s * tokens`
def charge_at(+mem: MemoryModel, +floor_kib: Nat, +tokens: Nat) -> Nat:
  match tokens:
    case 0n:
      0n
    case 1n+t:
      max_nat(charge_raw(mem, 1n+t), floor_kib)

def fit_flat(+f: Nat, +most: Nat, +room_kib: Nat) -> Nat:
  if_nat(Nat.is_le(f, room_kib), most, 0n)

def fit_prop_pos(+p1: Nat, +m1: Nat, +most: Nat, +room_kib: Nat) -> Nat:
  if_nat(
    Nat.is_le(1n+p1, room_kib),
    min_nat(most, Nat.div(Nat.mul(room_kib, 1n+m1), 1n+p1)),
    0n,
  )

def fit_prop(+p: Nat, +m: Nat, +most: Nat, +room_kib: Nat) -> Nat:
  match p m:
    case 0n m0:
      most
    case 1n+p1 0n:
      if_nat(Nat.is_le(1n+p1, room_kib), most, 0n)
    case 1n+p1 1n+m1:
      fit_prop_pos(p1, m1, most, room_kib)

def fit_affine_room(ok_b: Bool, +s: Nat, +b: Nat, +most: Nat, +room_kib: Nat) -> Nat:
  match ok_b s:
    case False{} s0:
      0n
    case True{} 0n:
      most
    case True{} 1n+s1:
      min_nat(most, Nat.div(Nat.sub(room_kib, b), 1n+s1))

def fit_mem(+mem: MemoryModel, +most: Nat, +room_kib: Nat) -> Nat:
  match mem:
    case MemFlat{f}:
      fit_flat(f, most, room_kib)
    case MemProportional{p, m}:
      fit_prop(p, m, most, room_kib)
    case MemAffine{b, s}:
      fit_affine_room(Nat.is_le(b, room_kib), s, b, most, room_kib)

def fit_after_floor(+mem: MemoryModel, +most: Nat, +room_kib: Nat, ok_floor: Bool) -> Nat:
  match ok_floor:
    case False{}:
      0n
    case True{}:
      fit_mem(mem, most, room_kib)

# Maximum jobs up to `most` whose KiB charge `C(k) = max(raw(k), floor_kib)` fits within `room_kib`;
# returns 0 when `most == 0`, `room_kib < floor_kib`, or `C(1) > room_kib`.
def tokens_fitting(+mem: MemoryModel, +floor_kib: Nat, +most: Nat, +room_kib: Nat) -> Nat:
  match most:
    case 0n:
      0n
    case 1n+m:
      fit_after_floor(mem, 1n+m, room_kib, Nat.is_le(floor_kib, room_kib))

# --- 3. Singleflight compile budget in MiB (pool-kernel) --------------------------------

type CompileBudget is Data:
  CompileBudget{want: Nat, charge_mib: Nat}

def cb_want(b: CompileBudget) -> Nat:
  match b:
    case CompileBudget{w, c}:
      w

# Size a sharded crate's singleflight precompile in MiB (4096 MiB / job, 52% of run memory
# capped at 18432 MiB = 18 GiB).
def compile_budget(+cores: Nat, +run_mem_mib: Nat) -> CompileBudget:
  match run_mem_mib:
    case 0n:
      CompileBudget{clamp_positive(4n, pos_nat(cores)), 0n}
    case 1n+m:
      CompileBudget{
        clamp_positive(Nat.div(1n+m, 4096n), pos_nat(cores)),
        min_nat(Nat.div(Nat.mul(1n+m, 52n), 100n), 18432n),
      }

# --- 4. Unified CPU + KiB Memory + Lock-Set pool admission ------------------------------

type Ask is Data:
  Ask{
    id: Nat,
    want: Nat,
    memory: MemoryModel,
    floor_kib: Nat,
    lock_set: +List<Nat>,
    alone: Bool,
    gated: Bool,
    lend: Bool,
    left: Nat,
  }

type Grant is Data:
  Grant{id: Nat, tokens: Nat, charge_kib: Nat, oversized: Bool, locks: +List<Nat>}

type WaitReason is Data:
  WaitNone{}
  WaitCpu{}
  WaitMemory{}
  WaitAlone{}
  WaitSettle{}
  WaitLock{}

type AdmitResult is Data:
  AdmitResult{grants: +List<Grant>, waiting: WaitReason, needs_cpu: Bool, free: Nat, held_kib: Nat}

type Step is Data:
  Stop{reason: WaitReason}
  Skip{reason: WaitReason, is_lend: Bool}
  Take{grant: Grant, stop_after: Bool, stop_reason: WaitReason}

def ar_grants(r: AdmitResult) -> +List<Grant>:
  match r:
    case AdmitResult{g, w, nc, f, hm}:
      g

def ar_needs_cpu(r: AdmitResult) -> Bool:
  match r:
    case AdmitResult{g, w, nc, f, hm}:
      nc

def ar_free(r: AdmitResult) -> Nat:
  match r:
    case AdmitResult{g, w, nc, f, hm}:
      f

def ar_held(r: AdmitResult) -> Nat:
  match r:
    case AdmitResult{g, w, nc, f, hm}:
      hm

def ar_cons(+g: Grant, r: AdmitResult) -> AdmitResult:
  match r:
    case AdmitResult{gs, w, nc, f, hm}:
      AdmitResult{g <> gs, w, nc, f, hm}

def reason_needs_cpu(r: WaitReason) -> Bool:
  match r:
    case WaitNone{}:
      False{}
    case WaitCpu{}:
      True{}
    case WaitMemory{}:
      False{}
    case WaitAlone{}:
      False{}
    case WaitSettle{}:
      False{}
    case WaitLock{}:
      False{}

def first_wait(prev: WaitReason, +next: WaitReason) -> WaitReason:
  match prev:
    case WaitNone{}:
      next
    case WaitCpu{}:
      WaitCpu{}
    case WaitMemory{}:
      WaitMemory{}
    case WaitAlone{}:
      WaitAlone{}
    case WaitSettle{}:
      WaitSettle{}
    case WaitLock{}:
      WaitLock{}

def nat_in(+x: Nat, xs: +List<Nat>) -> Bool:
  match xs:
    case Nil{}:
      False{}
    case Con{h, t}:
      Bool.or(Nat.is_eq(x, h), nat_in(x, t))

def locks_disjoint(a: +List<Nat>, +b: +List<Nat>) -> Bool:
  match a:
    case Nil{}:
      True{}
    case Con{h, t}:
      Bool.and(Bool.not(nat_in(h, b)), locks_disjoint(t, b))

def locks_union(a: +List<Nat>, +b: +List<Nat>) -> +List<Nat>:
  match a:
    case Nil{}:
      b
    case Con{h, t}:
      h <> locks_union(t, b)

def decide_tokens(
  +mem: MemoryModel,
  +floor_kib: Nat,
  +most: Nat,
  +room_kib: Nat,
  +has_mem: Bool,
  oversized: Bool,
) -> Nat:
  match has_mem:
    case False{}:
      most
    case True{}:
      match oversized:
        case True{}:
          1n
        case False{}:
          tokens_fitting(mem, floor_kib, most, room_kib)

def decide_charge(+mem: MemoryModel, +floor_kib: Nat, +tokens: Nat, has_mem: Bool) -> Nat:
  match has_mem:
    case False{}:
      0n
    case True{}:
      charge_at(mem, floor_kib, tokens)

def stop_wait_for(alone: Bool) -> WaitReason:
  match alone:
    case True{}:
      WaitAlone{}
    case False{}:
      WaitMemory{}

def make_take(
  +id: Nat,
  +mem: MemoryModel,
  +floor_kib: Nat,
  +locks: +List<Nat>,
  +alone: Bool,
  +has_mem: Bool,
  +oversized: Bool,
  +toks: Nat,
) -> Step:
  Take{
    Grant{id, toks, decide_charge(mem, floor_kib, toks, has_mem), oversized, locks},
    Bool.or(alone, oversized),
    stop_wait_for(alone),
  }

def step_with_cpu(
  +id: Nat,
  +mem: MemoryModel,
  +floor_kib: Nat,
  +locks: +List<Nat>,
  +alone: Bool,
  +has_mem: Bool,
  +oversized: Bool,
  +room_kib: Nat,
  +most: Nat,
) -> Step:
  match most:
    case 0n:
      Stop{WaitCpu{}}
    case 1n+m:
      make_take(
        id,
        mem,
        floor_kib,
        locks,
        alone,
        has_mem,
        oversized,
        decide_tokens(mem, floor_kib, 1n+m, room_kib, has_mem, oversized),
      )

def step_with_mem(
  +id: Nat,
  +want: Nat,
  +mem: MemoryModel,
  +floor_kib: Nat,
  +locks: +List<Nat>,
  +alone: Bool,
  +free: Nat,
  +has_mem: Bool,
  +oversized: Bool,
  +room_kib: Nat,
  mem_blocked: Bool,
) -> Step:
  match mem_blocked:
    case True{}:
      Stop{WaitMemory{}}
    case False{}:
      step_with_cpu(id, mem, floor_kib, locks, alone, has_mem, oversized, room_kib, min_nat(want, free))

def step_check_mem(
  +id: Nat,
  +want: Nat,
  +mem: MemoryModel,
  +floor_kib: Nat,
  +locks: +List<Nat>,
  +alone: Bool,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +min_kib: Nat,
  +oversized: Bool,
  +room_kib: Nat,
) -> Step:
  step_with_mem(
    id,
    want,
    mem,
    floor_kib,
    locks,
    alone,
    free,
    has_mem,
    oversized,
    room_kib,
    Bool.and(
      has_mem,
      Bool.and(
        Nat.is_gt(Nat.add(min_kib, held_kib), cap_kib),
        Bool.not(Bool.and(oversized, Bool.and(Nat.is_eq(holders, 0n), Nat.is_eq(held_kib, 0n)))),
      ),
    ),
  )

def step_with_settle(
  +id: Nat,
  +want: Nat,
  +mem: MemoryModel,
  +floor_kib: Nat,
  +locks: +List<Nat>,
  +alone: Bool,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  settle_blocked: Bool,
) -> Step:
  match settle_blocked:
    case True{}:
      Stop{WaitSettle{}}
    case False{}:
      step_check_mem(
        id,
        want,
        mem,
        floor_kib,
        locks,
        alone,
        free,
        has_mem,
        cap_kib,
        held_kib,
        holders,
        charge_at(mem, floor_kib, 1n),
        Bool.and(has_mem, Nat.is_gt(charge_at(mem, floor_kib, 1n), cap_kib)),
        Nat.sub(cap_kib, held_kib),
      )

def step_with_lock(
  +id: Nat,
  +want: Nat,
  +mem: MemoryModel,
  +floor_kib: Nat,
  +locks: +List<Nat>,
  +alone: Bool,
  +lend: Bool,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +lendable: Bool,
  lock_ok: Bool,
) -> Step:
  match lock_ok:
    case False{}:
      Skip{WaitLock{}, lend}
    case True{}:
      step_with_settle(
        id,
        want,
        mem,
        floor_kib,
        locks,
        alone,
        free,
        has_mem,
        cap_kib,
        held_kib,
        holders,
        Bool.and(lend, Bool.not(lendable)),
      )

def step_with_alone(
  +id: Nat,
  +want: Nat,
  +mem: MemoryModel,
  +floor_kib: Nat,
  +locks: +List<Nat>,
  +alone: Bool,
  +lend: Bool,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
  alone_blocked: Bool,
) -> Step:
  match alone_blocked:
    case True{}:
      Stop{WaitAlone{}}
    case False{}:
      step_with_lock(
        id,
        want,
        mem,
        floor_kib,
        locks,
        alone,
        lend,
        free,
        has_mem,
        cap_kib,
        held_kib,
        holders,
        lendable,
        locks_disjoint(locks, active_locks),
      )

def admit_step(
  req: Ask,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
) -> Step:
  match req:
    case Ask{+id, +want, +mem, +floor_kib, +locks, +alone, +gated, +lend, +left}:
      step_with_alone(
        id,
        want,
        mem,
        floor_kib,
        locks,
        alone,
        lend,
        free,
        has_mem,
        cap_kib,
        held_kib,
        holders,
        active_locks,
        lendable,
        Bool.and(alone, Nat.is_gt(holders, 0n)),
      )

def admit_after(
  +rest: +List<Ask>,
  st: Step,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
  +allow_backfill: Bool,
  +wait_acc: WaitReason,
) -> AdmitResult:
  match rest:
    case Nil{}:
      match st:
        case Stop{+reason}:
          AdmitResult{[], first_wait(wait_acc, reason), reason_needs_cpu(reason), free, held_kib}
        case Skip{reason, is_lend}:
          AdmitResult{[], first_wait(wait_acc, reason), False{}, free, held_kib}
        case Take{Grant{+id, +toks, +chg, +ov, +req_locks}, stop_after, stop_reason}:
          AdmitResult{[Grant{id, toks, chg, ov, req_locks}], wait_acc, False{}, Nat.sub(free, toks), Nat.add(held_kib, chg)}
    case Con{+next_req, +next_rest}:
      match st:
        case Skip{+reason, +is_lend}:
          admit_after(
            next_rest,
            admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, Bool.and(lendable, is_lend)),
            free,
            has_mem,
            cap_kib,
            held_kib,
            holders,
            active_locks,
            Bool.and(lendable, is_lend),
            allow_backfill,
            first_wait(wait_acc, reason),
          )
        case Stop{+reason}:
          match reason allow_backfill:
            case WaitMemory{} True{}:
              admit_after(
                next_rest,
                admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, False{}),
                free,
                has_mem,
                cap_kib,
                held_kib,
                holders,
                active_locks,
                False{},
                True{},
                first_wait(wait_acc, WaitMemory{}),
              )
            case WaitMemory{} False{}:
              AdmitResult{[], first_wait(wait_acc, WaitMemory{}), False{}, free, held_kib}
            case WaitNone{} bf0:
              AdmitResult{[], first_wait(wait_acc, WaitNone{}), False{}, free, held_kib}
            case WaitCpu{} bf0:
              AdmitResult{[], first_wait(wait_acc, WaitCpu{}), True{}, free, held_kib}
            case WaitAlone{} bf0:
              AdmitResult{[], first_wait(wait_acc, WaitAlone{}), False{}, free, held_kib}
            case WaitSettle{} bf0:
              AdmitResult{[], first_wait(wait_acc, WaitSettle{}), False{}, free, held_kib}
            case WaitLock{} bf0:
              AdmitResult{[], first_wait(wait_acc, WaitLock{}), False{}, free, held_kib}
        case Take{Grant{+id, +toks, +chg, +ov, +req_locks}, stop_after, +stop_reason}:
          match stop_after:
            case True{}:
              AdmitResult{[Grant{id, toks, chg, ov, req_locks}], first_wait(wait_acc, stop_reason), False{}, Nat.sub(free, toks), Nat.add(held_kib, chg)}
            case False{}:
              ar_cons(
                Grant{id, toks, chg, ov, req_locks},
                admit_after(
                  next_rest,
                  admit_step(
                    next_req,
                    Nat.sub(free, toks),
                    has_mem,
                    cap_kib,
                    Nat.add(held_kib, chg),
                    Nat.add(holders, 1n),
                    locks_union(req_locks, active_locks),
                    lendable,
                  ),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
                  locks_union(req_locks, active_locks),
                  lendable,
                  allow_backfill,
                  wait_acc,
                ),
              )

def admit_loop(
  queue: +List<Ask>,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
  +allow_backfill: Bool,
) -> AdmitResult:
  match queue:
    case Nil{}:
      AdmitResult{[], WaitNone{}, False{}, free, held_kib}
    case Con{+req, +rest}:
      admit_after(
        rest,
        admit_step(req, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable),
        free,
        has_mem,
        cap_kib,
        held_kib,
        holders,
        active_locks,
        lendable,
        allow_backfill,
        WaitNone{},
      )

def admit_when_alone(queue: +List<Ask>, +free: Nat, +held_kib: Nat) -> AdmitResult:
  match queue:
    case Nil{}:
      AdmitResult{[], WaitNone{}, False{}, free, held_kib}
    case Con{h, t}:
      AdmitResult{[], WaitAlone{}, False{}, free, held_kib}

def admit_queue(
  +queue: +List<Ask>,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  alone_held: Bool,
  +held_locks: +List<Nat>,
  +lendable: Bool,
  +allow_backfill: Bool,
) -> AdmitResult:
  match alone_held:
    case True{}:
      admit_when_alone(queue, free, held_kib)
    case False{}:
      admit_loop(queue, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable, allow_backfill)

# --- Release-once holder accounting (pool-kernel) ---------------------------------------

type Holder is Data:
  Holder{id: Nat, tokens: Nat, charge_kib: Nat, exclusive: Bool}

type ReleaseResult is Data:
  ReleaseResult{released: Bool, free: Nat, held_kib: Nat, holders: +List<Holder>}

def rr_released(r: ReleaseResult) -> Bool:
  match r:
    case ReleaseResult{rel, f, hk, hs}:
      rel

def rr_free(r: ReleaseResult) -> Nat:
  match r:
    case ReleaseResult{rel, f, hk, hs}:
      f

def rr_held(r: ReleaseResult) -> Nat:
  match r:
    case ReleaseResult{rel, f, hk, hs}:
      hk

def rr_holders(r: ReleaseResult) -> +List<Holder>:
  match r:
    case ReleaseResult{rel, f, hk, hs}:
      hs

def rr_cons(+h: Holder, r: ReleaseResult) -> ReleaseResult:
  match r:
    case ReleaseResult{rel, f, hk, hs}:
      ReleaseResult{rel, f, hk, h <> hs}

def release_holder_if(
  eq: Bool,
  +h: Holder,
  +toks: Nat,
  +chg: Nat,
  +rest: +List<Holder>,
  +free: Nat,
  +held_kib: Nat,
  rest_res: ReleaseResult,
) -> ReleaseResult:
  match eq:
    case True{}:
      ReleaseResult{True{}, Nat.add(free, toks), Nat.sub(held_kib, chg), rest}
    case False{}:
      rr_cons(h, rest_res)

def release_holder(+id: Nat, +free: Nat, +held_kib: Nat, hs: +List<Holder>) -> ReleaseResult:
  match hs:
    case Nil{}:
      ReleaseResult{False{}, free, held_kib, []}
    case Con{Holder{+hid, +toks, +chg, +ex}, +t}:
      release_holder_if(
        Nat.is_eq(id, hid),
        Holder{hid, toks, chg, ex},
        toks,
        chg,
        t,
        free,
        held_kib,
        release_holder(id, free, held_kib, t),
      )

# --- Queue placement: alone first, normal leaves next, lent leaves by remaining work desc ---

def place_match(hit: Bool, rest_idx: Nat) -> Nat:
  match hit:
    case True{}:
      0n
    case False{}:
      Nat.add(1n, rest_idx)

def place_alone(queue: +List<Ask>) -> Nat:
  match queue:
    case Nil{}:
      0n
    case Con{Ask{id, want, mem, fl, ls, alone, gated, lend, left}, t}:
      place_match(Bool.not(alone), place_alone(t))

def place_leaf(queue: +List<Ask>) -> Nat:
  match queue:
    case Nil{}:
      0n
    case Con{Ask{id, want, mem, fl, ls, alone, gated, lend, left}, t}:
      place_match(lend, place_leaf(t))

def place_lend(queue: +List<Ask>, +new_left: Nat) -> Nat:
  match queue:
    case Nil{}:
      0n
    case Con{Ask{id, want, mem, fl, ls, alone, gated, lend, left}, t}:
      place_match(Bool.and(lend, Nat.is_lt(left, new_left)), place_lend(t, new_left))

def place_index(queue: +List<Ask>, alone: Bool, lend: Bool, +left: Nat) -> Nat:
  match alone:
    case True{}:
      place_alone(queue)
    case False{}:
      match lend:
        case False{}:
          place_leaf(queue)
        case True{}:
          place_lend(queue, left)

# --- 4b. Pre-execution I/O staging slots (pool-kernel, decoupled from compute grants) ---

type StageAsk is Data:
  StageAsk{id: Nat, slots: Nat, mem_kib: Nat}

type StageGrant is Data:
  StageGrant{id: Nat, slots: Nat, mem_kib: Nat}

type StageWait is Data:
  StageWaitNone{}
  StageWaitSlots{}
  StageWaitMemory{}

type StageResult is Data:
  StageResult{grants: +List<StageGrant>, waiting: StageWait, free_slots: Nat, held_kib: Nat}

type StageStep is Data:
  StageStop{reason: StageWait}
  StageTake{grant: StageGrant}

def sr_grants(r: StageResult) -> +List<StageGrant>:
  match r:
    case StageResult{gs, w, fs, hk}:
      gs

def sr_free(r: StageResult) -> Nat:
  match r:
    case StageResult{gs, w, fs, hk}:
      fs

def sr_cons(+g: StageGrant, r: StageResult) -> StageResult:
  match r:
    case StageResult{gs, w, fs, hk}:
      StageResult{g <> gs, w, fs, hk}

def stage_step_slots(
  +id: Nat,
  +slots: Nat,
  +mem_kib: Nat,
  +has_mem: Bool,
  slots_blocked: Bool,
) -> StageStep:
  match slots_blocked:
    case True{}:
      StageStop{StageWaitSlots{}}
    case False{}:
      StageTake{StageGrant{id, slots, if_nat(has_mem, mem_kib, 0n)}}

def stage_step_mem(
  +id: Nat,
  +slots: Nat,
  +mem_kib: Nat,
  +free_slots: Nat,
  +has_mem: Bool,
  mem_blocked: Bool,
) -> StageStep:
  match mem_blocked:
    case True{}:
      StageStop{StageWaitMemory{}}
    case False{}:
      stage_step_slots(id, slots, mem_kib, has_mem, Nat.is_gt(slots, free_slots))

def stage_step(
  req: StageAsk,
  +free_slots: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
) -> StageStep:
  match req:
    case StageAsk{+id, +slots, +mem_kib}:
      stage_step_mem(
        id,
        slots,
        mem_kib,
        free_slots,
        has_mem,
        Bool.and(
          has_mem,
          Bool.and(
            Nat.is_gt(Nat.add(mem_kib, held_kib), cap_kib),
            Bool.not(Bool.and(Nat.is_gt(mem_kib, cap_kib), Nat.is_eq(held_kib, 0n))),
          ),
        ),
      )

def stage_after(
  +rest: +List<StageAsk>,
  st: StageStep,
  +free_slots: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
) -> StageResult:
  match rest:
    case Nil{}:
      match st:
        case StageStop{reason}:
          StageResult{[], reason, free_slots, held_kib}
        case StageTake{StageGrant{+id, +slots, +mk}}:
          StageResult{[StageGrant{id, slots, mk}], StageWaitNone{}, Nat.sub(free_slots, slots), Nat.add(held_kib, mk)}
    case Con{+next_req, +next_rest}:
      match st:
        case StageStop{reason}:
          StageResult{[], reason, free_slots, held_kib}
        case StageTake{StageGrant{+id, +slots, +mk}}:
          sr_cons(
            StageGrant{id, slots, mk},
            stage_after(
              next_rest,
              stage_step(next_req, Nat.sub(free_slots, slots), has_mem, cap_kib, Nat.add(held_kib, mk)),
              Nat.sub(free_slots, slots),
              has_mem,
              cap_kib,
              Nat.add(held_kib, mk),
            ),
          )

def staging_slots_grant(
  queue: +List<StageAsk>,
  +free_slots: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
) -> StageResult:
  match queue:
    case Nil{}:
      StageResult{[], StageWaitNone{}, free_slots, held_kib}
    case Con{+req, +rest}:
      stage_after(
        rest,
        stage_step(req, free_slots, has_mem, cap_kib, held_kib),
        free_slots,
        has_mem,
        cap_kib,
        held_kib,
      )

# --- 5. CPU liveness sampling & threshold (sizing-kernel) -------------------------------

# Sampling cadence for an idle bound: floor(idle_ms / 4), clamped to [250 ms, 15000 ms].
def cpu_sample_interval_ms(+idle_ms: Nat) -> Nat:
  max_nat(250n, min_nat(15000n, Nat.div(idle_ms, 4n)))

# Minimum total process-tree CPU time (ms) proving active progress: max(100, round(elapsed * 0.05)).
def cpu_progress_threshold_ms(+elapsed_ms: Nat) -> Nat:
  max_nat(100n, Nat.div(Nat.add(Nat.mul(elapsed_ms, 5n), 50n), 100n))

# --- 6. Outside OOM kill classification (pool-kernel) -----------------------------------

def killed_from_outside(sent_signal: Bool, bounded: Bool, is_sigkill: Bool, code: Nat) -> Bool:
  Bool.and(
    Bool.not(sent_signal),
    Bool.and(Bool.not(bounded), Bool.or(is_sigkill, Nat.is_eq(code, 137n))),
  )

# --- 7. Lease wait silence & remaining time (pool-kernel) -------------------------------

def lease_look_at(+at: Nat, +now: Nat, +looked: Nat) -> Nat:
  if_nat(
    Nat.is_gt(Nat.sub(now, looked), 20000n),
    max_nat(at, Nat.sub(now, 10000n)),
    at,
  )

def lease_remaining_ms(+due: Nat, +now: Nat) -> Nat:
  Nat.sub(due, now)

# --- 8. Bounds & admission wait state machines (sizing-kernel) --------------------------

type AdmWait is Data:
  AdmObserving{since: OptNat, waited_ms: Nat}
  AdmStopped{waited_ms: Nat}

type AdmEvent is Data:
  AdmSnap{at: Nat, waiting: Bool}
  AdmStop{at: Nat}

def opt_add(+o: OptNat, +at: Nat) -> OptNat:
  match o:
    case OptNone{}:
      OptNone{}
    case OptSome{v}:
      OptSome{Nat.add(at, v)}

def opt_sub_or(+o: OptNat, +at: Nat, +fallback: OptNat) -> OptNat:
  match o:
    case OptNone{}:
      fallback
    case OptSome{v}:
      OptSome{Nat.sub(v, at)}

def opt_if(+cond: Bool, +a: OptNat, +b: OptNat) -> OptNat:
  match cond:
    case True{}:
      a
    case False{}:
      b

def admission_wait_ms(+wait: AdmWait, +at: Nat) -> Nat:
  match wait:
    case AdmStopped{ms}:
      ms
    case AdmObserving{since, ms}:
      match since:
        case OptNone{}:
          ms
        case OptSome{s}:
          Nat.add(ms, Nat.sub(at, s))

def step_adm_snap(+waiting: Bool, +since: OptNat, +at: Nat, +ms: Nat) -> AdmWait:
  match waiting since:
    case True{} OptNone{}:
      AdmObserving{OptSome{at}, ms}
    case True{} OptSome{s}:
      AdmObserving{OptSome{s}, ms}
    case False{} OptNone{}:
      AdmObserving{OptNone{}, ms}
    case False{} OptSome{s}:
      AdmObserving{OptNone{}, Nat.add(ms, Nat.sub(at, s))}

def step_adm_observing(+since: OptNat, +ms: Nat, +ev: AdmEvent) -> AdmWait:
  match ev:
    case AdmStop{at}:
      AdmStopped{admission_wait_ms(AdmObserving{since, ms}, at)}
    case AdmSnap{at, waiting}:
      step_adm_snap(waiting, since, at, ms)

def step_admission_wait(+wait: AdmWait, +ev: AdmEvent) -> AdmWait:
  match wait:
    case AdmStopped{ms}:
      AdmStopped{ms}
    case AdmObserving{since, ms}:
      step_adm_observing(since, ms, ev)

type BoundLimits is Data:
  BoundLimits{idle_ms: OptNat, cpu_active_ms: OptNat, fixture_ms: OptNat, total_ms: OptNat}

type BoundsState is Data:
  BoundsState{
    idle: OptNat,
    cpu_active_ceiling: OptNat,
    cpu_active_remaining: OptNat,
    cpu_extended: Bool,
    fixture: OptNat,
    total: OptNat,
    queued: Bool,
    holds: OptNat,
    idle_remaining: OptNat,
    admission_waiting: Bool,
  }

type BoundEvt is Data:
  EvSpawn{at: Nat, wall_at: Nat, testing: Bool, fixture: Bool, queued: Bool, fixture_first: Bool}
  EvGranted{at: Nat, wall_at: Nat, testing: Bool, fixture: Bool}
  EvReleased{at: Nat}
  EvAdmissionQueue{at: Nat, waiting: Bool, testing: Bool}
  EvProgress{at: Nat, testing: Bool, was_testing: Bool, finished: Bool}
  EvReported{at: Nat, testing: Bool}
  EvCpuActive{at: Nat, testing: Bool}
  EvFixtureDone{}

def b_idle(b: BoundsState) -> OptNat:
  match b:
    case BoundsState{idle, cac, car, ce, fix, tot, q, h, ir, aw}:
      idle

def b_fixture(b: BoundsState) -> OptNat:
  match b:
    case BoundsState{idle, cac, car, ce, fix, tot, q, h, ir, aw}:
      fix

def effective_cpu_active_ms(+idle_ms: OptNat, +cpu_active_ms: OptNat) -> OptNat:
  match idle_ms:
    case OptNone{}:
      OptNone{}
    case OptSome{+idle}:
      OptSome{max_nat(idle, opt_or(cpu_active_ms, Nat.mul(idle, 3n)))}

def armed_bounds(
  +idle_ms: OptNat,
  +max_cpu: OptNat,
  +fixture_ms: OptNat,
  +total_ms: OptNat,
  +at: Nat,
  +wall_at: Nat,
  +testing: Bool,
  +fixture: Bool,
) -> BoundsState:
  BoundsState{
    opt_if(testing, opt_add(idle_ms, at), OptNone{}),
    opt_if(testing, opt_add(max_cpu, at), OptNone{}),
    max_cpu,
    False{},
    opt_if(fixture, opt_add(fixture_ms, wall_at), OptNone{}),
    opt_add(total_ms, wall_at),
    False{},
    OptNone{},
    idle_ms,
    False{},
  }

def opt_is_zero(+o: OptNat) -> Bool:
  match o:
    case OptNone{}:
      False{}
    case OptSome{v}:
      Nat.is_eq(v, 0n)

def step_spawn(
  +idle_ms: OptNat,
  +max_cpu: OptNat,
  +fixture_ms: OptNat,
  +total_ms: OptNat,
  +at: Nat,
  +wall_at: Nat,
  +testing: Bool,
  +fixture: Bool,
  queued: Bool,
  +fixture_first: Bool,
) -> BoundsState:
  match queued:
    case True{}:
      BoundsState{
        OptNone{},
        OptNone{},
        max_cpu,
        False{},
        opt_if(fixture_first, opt_add(fixture_ms, wall_at), OptNone{}),
        OptNone{},
        True{},
        OptSome{0n},
        idle_ms,
        False{},
      }
    case False{}:
      armed_bounds(idle_ms, max_cpu, fixture_ms, total_ms, at, wall_at, testing, fixture)

def step_granted_queued(
  +idle_ms: OptNat,
  +max_cpu: OptNat,
  +fixture_ms: OptNat,
  +total_ms: OptNat,
  +at: Nat,
  +wall_at: Nat,
  +testing: Bool,
  +fixture: Bool,
  +aw: Bool,
) -> BoundsState:
  BoundsState{
    opt_if(Bool.and(Bool.not(aw), testing), opt_add(idle_ms, at), OptNone{}),
    opt_if(Bool.and(Bool.not(aw), testing), opt_add(max_cpu, at), OptNone{}),
    max_cpu,
    False{},
    opt_if(fixture, opt_add(fixture_ms, wall_at), OptNone{}),
    opt_add(total_ms, wall_at),
    False{},
    OptSome{1n},
    idle_ms,
    aw,
  }

def step_granted_active(
  +idle: OptNat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +h: Nat,
  +ir: OptNat,
  +aw: Bool,
  +at: Nat,
  +testing: Bool,
  +resume: Bool,
) -> BoundsState:
  BoundsState{
    opt_if(resume, opt_add(ir, at), idle),
    opt_if(resume, opt_add(car, at), cac),
    car,
    ce,
    fix,
    tot,
    False{},
    OptSome{Nat.add(h, 1n)},
    ir,
    aw,
  }

def step_granted_hold(
  q: Bool,
  +idle: OptNat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +h: Nat,
  +ir: OptNat,
  +aw: Bool,
  +idle_ms: OptNat,
  +max_cpu: OptNat,
  +fixture_ms: OptNat,
  +total_ms: OptNat,
  +at: Nat,
  +wall_at: Nat,
  +testing: Bool,
  +fixture: Bool,
) -> BoundsState:
  match q:
    case True{}:
      step_granted_queued(idle_ms, max_cpu, fixture_ms, total_ms, at, wall_at, testing, fixture, aw)
    case False{}:
      step_granted_active(
        idle,
        cac,
        car,
        ce,
        fix,
        tot,
        h,
        ir,
        aw,
        at,
        testing,
        Bool.and(Nat.is_eq(h, 0n), Bool.and(Bool.not(aw), testing)),
      )

def step_granted(
  +b: BoundsState,
  +idle_ms: OptNat,
  +max_cpu: OptNat,
  +fixture_ms: OptNat,
  +total_ms: OptNat,
  +at: Nat,
  +wall_at: Nat,
  +testing: Bool,
  +fixture: Bool,
) -> BoundsState:
  match b:
    case BoundsState{+idle, +cac, +car, +ce, +fix, +tot, +q, holds, +ir, +aw}:
      match holds:
        case OptNone{}:
          BoundsState{idle, cac, car, ce, fix, tot, q, OptNone{}, ir, aw}
        case OptSome{+h}:
          step_granted_hold(q, idle, cac, car, ce, fix, tot, h, ir, aw, idle_ms, max_cpu, fixture_ms, total_ms, at, wall_at, testing, fixture)

def step_released(+b: BoundsState, +at: Nat) -> BoundsState:
  match b:
    case BoundsState{+idle, +cac, +car, +ce, +fix, +tot, +q, holds, +ir, +aw}:
      match holds:
        case OptNone{}:
          BoundsState{idle, cac, car, ce, fix, tot, q, OptNone{}, ir, aw}
        case OptSome{h}:
          match h:
            case 0n:
              BoundsState{idle, cac, car, ce, fix, tot, q, OptSome{0n}, ir, aw}
            case 1n+hp:
              match hp:
                case 0n:
                  BoundsState{
                    OptNone{},
                    OptNone{},
                    opt_sub_or(cac, at, car),
                    ce,
                    fix,
                    tot,
                    q,
                    OptSome{0n},
                    opt_sub_or(idle, at, ir),
                    aw,
                  }
                case 1n+hpp:
                  BoundsState{idle, cac, car, ce, fix, tot, q, OptSome{1n+hpp}, ir, aw}

def step_adm_q_change(
  +idle: OptNat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +q: Bool,
  +holds: OptNat,
  +ir: OptNat,
  +at: Nat,
  waiting: Bool,
  +testing: Bool,
) -> BoundsState:
  match waiting:
    case True{}:
      BoundsState{
        OptNone{},
        OptNone{},
        opt_sub_or(cac, at, car),
        ce,
        fix,
        tot,
        q,
        holds,
        opt_sub_or(idle, at, ir),
        True{},
      }
    case False{}:
      BoundsState{
        opt_if(Bool.and(Bool.not(q), Bool.and(Bool.not(opt_is_zero(holds)), testing)), opt_add(ir, at), OptNone{}),
        opt_if(Bool.and(Bool.not(q), Bool.and(Bool.not(opt_is_zero(holds)), testing)), opt_add(car, at), OptNone{}),
        car,
        ce,
        fix,
        tot,
        q,
        holds,
        ir,
        False{},
      }

def step_admission_queue(+b: BoundsState, +at: Nat, +waiting: Bool, +testing: Bool) -> BoundsState:
  match b:
    case BoundsState{+idle, +cac, +car, +ce, +fix, +tot, +q, +holds, +ir, aw}:
      match aw waiting:
        case True{} True{}:
          BoundsState{idle, cac, car, ce, fix, tot, q, holds, ir, True{}}
        case False{} False{}:
          BoundsState{idle, cac, car, ce, fix, tot, q, holds, ir, False{}}
        case True{} False{}:
          step_adm_q_change(idle, cac, car, ce, fix, tot, q, holds, ir, at, False{}, testing)
        case False{} True{}:
          step_adm_q_change(idle, cac, car, ce, fix, tot, q, holds, ir, at, True{}, testing)

def step_prog_restart(
  restart: Bool,
  idle_ms: OptNat,
  +idle: OptNat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +holds: OptNat,
  +ir: OptNat,
  +aw: Bool,
  +max_cpu: OptNat,
  +at: Nat,
) -> BoundsState:
  match restart idle_ms:
    case False{} im0:
      BoundsState{idle, cac, car, ce, fix, tot, False{}, holds, ir, aw}
    case True{} OptNone{}:
      BoundsState{idle, cac, car, ce, fix, tot, False{}, holds, ir, aw}
    case True{} OptSome{+im}:
      BoundsState{
        opt_if(Bool.or(opt_is_zero(holds), aw), OptNone{}, OptSome{Nat.add(at, im)}),
        opt_if(Bool.or(opt_is_zero(holds), aw), OptNone{}, opt_add(max_cpu, at)),
        max_cpu,
        False{},
        fix,
        tot,
        False{},
        holds,
        OptSome{im},
        aw,
      }

def step_prog_q(
  q: Bool,
  +idle: OptNat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +holds: OptNat,
  +ir: OptNat,
  +aw: Bool,
  +idle_ms: OptNat,
  +max_cpu: OptNat,
  +at: Nat,
  testing: Bool,
  moved: Bool,
  +restart: Bool,
) -> BoundsState:
  match q:
    case True{}:
      match moved:
        case True{}:
          BoundsState{idle, cac, max_cpu, False{}, fix, tot, True{}, holds, idle_ms, aw}
        case False{}:
          BoundsState{idle, cac, car, ce, fix, tot, True{}, holds, ir, aw}
    case False{}:
      match testing:
        case False{}:
          BoundsState{OptNone{}, OptNone{}, max_cpu, False{}, fix, tot, False{}, holds, idle_ms, aw}
        case True{}:
          step_prog_restart(restart, idle_ms, idle, cac, car, ce, fix, tot, holds, ir, aw, max_cpu, at)

def step_prog_or_rep(
  +b: BoundsState,
  +idle_ms: OptNat,
  +max_cpu: OptNat,
  +at: Nat,
  +testing: Bool,
  +moved: Bool,
  +restart: Bool,
) -> BoundsState:
  match b:
    case BoundsState{+idle, +cac, +car, +ce, +fix, +tot, +q, +holds, +ir, +aw}:
      step_prog_q(q, idle, cac, car, ce, fix, tot, holds, ir, aw, idle_ms, max_cpu, at, testing, moved, restart)

def step_cpu_active_ext.go(
  no_gain: Bool,
  +cur_idle: Nat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +holds: OptNat,
  +ir: OptNat,
  +at: Nat,
  +extended: Nat,
) -> BoundsState:
  match no_gain:
    case True{}:
      BoundsState{OptSome{cur_idle}, cac, car, ce, fix, tot, False{}, holds, ir, False{}}
    case False{}:
      BoundsState{OptSome{extended}, cac, car, True{}, fix, tot, False{}, holds, OptSome{Nat.sub(extended, at)}, False{}}

def step_cpu_active_ext(
  +cur_idle: Nat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +holds: OptNat,
  +ir: OptNat,
  +at: Nat,
  +extended: Nat,
) -> BoundsState:
  step_cpu_active_ext.go(Nat.is_le(extended, cur_idle), cur_idle, cac, car, ce, fix, tot, holds, ir, at, extended)

def step_cpu_active_if(
  +cur_idle: Nat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +holds: OptNat,
  +ir: OptNat,
  +im: Nat,
  +at: Nat,
  blocked: Bool,
) -> BoundsState:
  match blocked:
    case True{}:
      BoundsState{OptSome{cur_idle}, cac, car, ce, fix, tot, False{}, holds, ir, False{}}
    case False{}:
      step_cpu_active_ext(
        cur_idle,
        cac,
        car,
        ce,
        fix,
        tot,
        holds,
        ir,
        at,
        min_nat(Nat.add(at, im), opt_or(cac, Nat.add(at, im))),
      )

def step_cpu_active_opt(
  idle: OptNat,
  idle_ms: OptNat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +holds: OptNat,
  +ir: OptNat,
  +at: Nat,
) -> BoundsState:
  match idle idle_ms:
    case OptSome{+cur_idle} OptSome{+im}:
      step_cpu_active_if(cur_idle, cac, car, ce, fix, tot, holds, ir, im, at, opt_is_zero(holds))
    case OptNone{} im0:
      BoundsState{OptNone{}, cac, car, ce, fix, tot, False{}, holds, ir, False{}}
    case OptSome{cur_idle} OptNone{}:
      BoundsState{OptSome{cur_idle}, cac, car, ce, fix, tot, False{}, holds, ir, False{}}

def step_cpu_active_gate(
  q: Bool,
  aw: Bool,
  testing: Bool,
  +idle: OptNat,
  +idle_ms: OptNat,
  +cac: OptNat,
  +car: OptNat,
  +ce: Bool,
  +fix: OptNat,
  +tot: OptNat,
  +holds: OptNat,
  +ir: OptNat,
  +at: Nat,
) -> BoundsState:
  match q aw testing:
    case False{} False{} True{}:
      step_cpu_active_opt(idle, idle_ms, cac, car, ce, fix, tot, holds, ir, at)
    case True{} aw0 t0:
      BoundsState{idle, cac, car, ce, fix, tot, True{}, holds, ir, aw0}
    case False{} True{} t0:
      BoundsState{idle, cac, car, ce, fix, tot, False{}, holds, ir, True{}}
    case False{} False{} False{}:
      BoundsState{idle, cac, car, ce, fix, tot, False{}, holds, ir, False{}}

def step_cpu_active(+b: BoundsState, +idle_ms: OptNat, +at: Nat, +testing: Bool) -> BoundsState:
  match b:
    case BoundsState{+idle, +cac, +car, +ce, +fix, +tot, +q, +holds, +ir, +aw}:
      step_cpu_active_gate(q, aw, testing, idle, idle_ms, cac, car, ce, fix, tot, holds, ir, at)

def step_fixture_done(+b: BoundsState) -> BoundsState:
  match b:
    case BoundsState{idle, cac, car, ce, fix, tot, q, holds, ir, aw}:
      BoundsState{idle, cac, car, ce, OptNone{}, tot, q, holds, ir, aw}

def step_bounds(+b: BoundsState, +limits: BoundLimits, +ev: BoundEvt) -> BoundsState:
  match limits:
    case BoundLimits{+idle_ms, +cpu_active_ms, +fixture_ms, +total_ms}:
      match ev:
        case EvSpawn{at, wall_at, testing, fixture, queued, fixture_first}:
          step_spawn(idle_ms, effective_cpu_active_ms(idle_ms, cpu_active_ms), fixture_ms, total_ms, at, wall_at, testing, fixture, queued, fixture_first)
        case EvGranted{at, wall_at, testing, fixture}:
          step_granted(b, idle_ms, effective_cpu_active_ms(idle_ms, cpu_active_ms), fixture_ms, total_ms, at, wall_at, testing, fixture)
        case EvReleased{at}:
          step_released(b, at)
        case EvAdmissionQueue{at, waiting, testing}:
          step_admission_queue(b, at, waiting, testing)
        case EvProgress{at, testing, was_testing, finished}:
          step_prog_or_rep(b, idle_ms, effective_cpu_active_ms(idle_ms, cpu_active_ms), at, testing, finished, Bool.or(finished, Bool.not(was_testing)))
        case EvReported{at, testing}:
          step_prog_or_rep(b, idle_ms, effective_cpu_active_ms(idle_ms, cpu_active_ms), at, testing, True{}, True{})
        case EvCpuActive{at, testing}:
          step_cpu_active(b, idle_ms, at, testing)
        case EvFixtureDone{}:
          step_fixture_done(b)

# --- 9. LPT makespan & whole-suite minimum (pool-kernel) --------------------------------

def nat_list_len(+xs: +List<Nat>) -> Nat:
  match xs:
    case Nil{}:
      0n
    case Con{h, t}:
      Nat.add(1n, nat_list_len(t))

def replicate_zero(+n: Nat) -> +List<Nat>:
  match n:
    case 0n:
      []
    case 1n+p:
      0n <> replicate_zero(p)

def insert_asc.if(le_xh: Bool, +x: Nat, +h: Nat, +t: +List<Nat>, rest: +List<Nat>) -> +List<Nat>:
  match le_xh:
    case True{}:
      x <> h <> t
    case False{}:
      h <> rest

def insert_asc(+x: Nat, +xs: +List<Nat>) -> +List<Nat>:
  match xs:
    case Nil{}:
      [x]
    case Con{+h, +t}:
      insert_asc.if(Nat.is_le(x, h), x, h, t, insert_asc(x, t))

def insert_desc.if(ge_xh: Bool, +x: Nat, +h: Nat, +t: +List<Nat>, rest: +List<Nat>) -> +List<Nat>:
  match ge_xh:
    case True{}:
      x <> h <> t
    case False{}:
      h <> rest

def insert_desc(+x: Nat, +xs: +List<Nat>) -> +List<Nat>:
  match xs:
    case Nil{}:
      [x]
    case Con{+h, +t}:
      insert_desc.if(Nat.is_ge(x, h), x, h, t, insert_desc(x, t))

def lpt_free_after(+walls_desc: +List<Nat>, +free_asc: +List<Nat>) -> +List<Nat>:
  match walls_desc:
    case Nil{}:
      free_asc
    case Con{+w, +wt}:
      match free_asc:
        case Nil{}:
          []
        case Con{+soonest, +ft}:
          lpt_free_after(wt, insert_asc(Nat.add(soonest, w), ft))

def list_last(+xs: +List<Nat>, +def_val: Nat) -> Nat:
  match xs:
    case Nil{}:
      def_val
    case Con{h, t}:
      list_last(t, h)

def lpt_makespan(+walls_desc: +List<Nat>, +threads: Nat) -> Nat:
  list_last(lpt_free_after(walls_desc, replicate_zero(pos_nat(threads))), 0n)

def lpt_ends_desc(+walls_desc: +List<Nat>, +free_asc: +List<Nat>, +acc_desc: +List<Nat>) -> +List<Nat>:
  match walls_desc:
    case Nil{}:
      acc_desc
    case Con{+w, +wt}:
      match free_asc:
        case Nil{}:
          acc_desc
        case Con{+soonest, +ft}:
          lpt_ends_desc(wt, insert_asc(Nat.add(soonest, w), ft), insert_desc(Nat.add(soonest, w), acc_desc))

def keeps_finishing_desc_go(+rest: +List<Nat>, ok: Bool, +hi: Nat, +idle_ms: Nat) -> Bool:
  match rest ok:
    case r0 False{}:
      False{}
    case Nil{} True{}:
      Nat.is_le(hi, idle_ms)
    case Con{+lo, +more} True{}:
      keeps_finishing_desc_go(more, Nat.is_le(Nat.sub(hi, lo), idle_ms), lo, idle_ms)

def keeps_finishing_desc(+ends_desc: +List<Nat>, +idle_ms: Nat) -> Bool:
  match ends_desc:
    case Nil{}:
      True{}
    case Con{+hi, +rest}:
      keeps_finishing_desc_go(rest, True{}, hi, idle_ms)

def suite_wall(+walls_desc: +List<Nat>, +threads: Nat) -> Nat:
  match walls_desc:
    case Nil{}:
      0n
    case Con{+h, +t}:
      lpt_makespan(h <> t, min_nat(pos_nat(threads), nat_list_len(h <> t)))

def find_liveness_go(+remaining: Nat, done: Bool, +walls_desc: +List<Nat>, +idle_ms: Nat, +cur: Nat) -> Nat:
  match remaining done:
    case r0 True{}:
      cur
    case 0n False{}:
      cur
    case 1n+r False{}:
      find_liveness_go(
        r,
        keeps_finishing_desc(lpt_ends_desc(walls_desc, replicate_zero(pos_nat(Nat.add(cur, 1n))), []), idle_ms),
        walls_desc,
        idle_ms,
        Nat.add(cur, 1n),
      )

def suite_minimum(+walls_desc: +List<Nat>, +want: Nat, +idle_ms: Nat) -> Nat:
  match walls_desc:
    case Nil{}:
      1n
    case Con{+h, +t}:
      find_liveness_go(
        Nat.sub(min_nat(pos_nat(want), nat_list_len(h <> t)), 1n),
        keeps_finishing_desc(lpt_ends_desc(h <> t, replicate_zero(1n), []), idle_ms),
        h <> t,
        idle_ms,
        1n,
      )

def find_within_next_t(better: Bool, +cur: Nat, +best_t: Nat) -> Nat:
  if_nat(better, cur, best_t)

def find_within_next_w(better: Bool, +wall: Nat, +best_w: Nat) -> Nat:
  if_nat(better, wall, best_w)

# Tail-recursive, hoisted single-evaluation LPT search:
# - phase=True{}: evaluates `lpt_makespan(walls_desc, cur)` ONCE and transitions to phase=False{}.
# - phase=False{}, hit=False{}: inspects the already-evaluated `wall` binder, exits on hit or advances `cur + 1`.
# - phase=False{}, hit=True{}: returns `cur` immediately.
def find_within_go(
  +steps: Nat,
  phase: Bool,
  hit: Bool,
  +walls_desc: +List<Nat>,
  +target_ms: Nat,
  +cur: Nat,
  +wall: Nat,
  +best_t: Nat,
  +best_w: Nat,
  +has_best: Bool,
) -> Nat:
  match steps phase hit:
    case s0 False{} True{}:
      cur
    case 0n True{} h0:
      best_t
    case 0n False{} False{}:
      best_t
    case 1n+s True{} h0:
      find_within_go(
        s,
        False{},
        False{},
        walls_desc,
        target_ms,
        cur,
        lpt_makespan(walls_desc, cur),
        best_t,
        best_w,
        has_best,
      )
    case 1n+s False{} False{}:
      find_within_go(
        s,
        Nat.is_gt(wall, target_ms),
        Nat.is_le(wall, target_ms),
        walls_desc,
        target_ms,
        if_nat(Nat.is_le(wall, target_ms), cur, Nat.add(cur, 1n)),
        wall,
        find_within_next_t(Bool.or(Bool.not(has_best), Nat.is_lt(wall, best_w)), cur, best_t),
        find_within_next_w(Bool.or(Bool.not(has_best), Nat.is_lt(wall, best_w)), wall, best_w),
        True{},
      )

def fewest_threads_within(+walls_desc: +List<Nat>, +want: Nat, +target_ms: Nat) -> Nat:
  match walls_desc:
    case Nil{}:
      1n
    case Con{+h, +t}:
      find_within_go(
        Nat.add(Nat.mul(min_nat(pos_nat(want), nat_list_len(h <> t)), 2n), 1n),
        True{},
        False{},
        h <> t,
        target_ms,
        1n,
        0n,
        1n,
        0n,
        False{},
      )

def opt_liveness(has_idle: Bool, +ws: +List<Nat>, +cap: Nat, +idle_ms: Nat) -> Nat:
  match has_idle:
    case False{}:
      1n
    case True{}:
      suite_minimum(ws, cap, idle_ms)

def opt_floor(has_aging: Bool, +ws: +List<Nat>, +cap: Nat, +aging_ms: Nat) -> Nat:
  match has_aging:
    case False{}:
      1n
    case True{}:
      fewest_threads_within(ws, cap, Nat.add(suite_wall(ws, cap), aging_ms))

def whole_suite_small(
  small: Bool,
  +ws: +List<Nat>,
  +want: Nat,
  +has_idle: Bool,
  +idle_ms: Nat,
  +has_aging: Bool,
  +aging_ms: Nat,
) -> Nat:
  match small:
    case True{}:
      1n
    case False{}:
      max_nat(
        opt_liveness(has_idle, ws, min_nat(want, nat_list_len(ws)), idle_ms),
        opt_floor(has_aging, ws, min_nat(want, nat_list_len(ws)), aging_ms),
      )

def whole_suite_minimum(
  +walls_desc: +List<Nat>,
  +want: Nat,
  +has_idle: Bool,
  +idle_ms: Nat,
  +has_aging: Bool,
  +aging_ms: Nat,
) -> Nat:
  match walls_desc:
    case Nil{}:
      1n
    case Con{+h, +t}:
      whole_suite_small(Nat.is_le(want, 1n), h <> t, want, has_idle, idle_ms, has_aging, aging_ms)

# === Proven Laws ========================================================================

def BoolTy(b: Bool) -> Data:
  match b:
    case True{}:
      Unit
    case False{}:
      Empty

def true_ne_false(-A: Type, h: {True{} == False{} : Bool}) -> A:
  Empty.absurd(A, (%h : BoolTy(_); Unit{}))

def false_ne_true(-A: Type, h: {False{} == True{} : Bool}) -> A:
  true_ne_false(A, Equal.sym(Bool, False{}, True{}, h))

def add_zero_r(+a: Nat) -> {Nat.add(a, 0n) == a : Nat}:
  match a:
    case 0n:
      {==}
    case 1n+p:
      %add_zero_r(p) : {1n+Nat.add(p, 0n) == 1n+_ : Nat}
      {==}

def add_assoc(+a: Nat, +b: Nat, +c: Nat) -> {Nat.add(Nat.add(a, b), c) == Nat.add(a, Nat.add(b, c)) : Nat}:
  match a:
    case 0n:
      {==}
    case 1n+p:
      %add_assoc(p, b, c) : {1n+Nat.add(Nat.add(p, b), c) == 1n+_ : Nat}
      {==}

def is_le_zero_l(+b: Nat) -> {Nat.is_le(0n, b) == True{} : Bool}:
  match b:
    case 0n:
      {==}
    case 1n+p:
      {==}

def is_le_refl(+a: Nat) -> {Nat.is_le(a, a) == True{} : Bool}:
  match a:
    case 0n:
      {==}
    case 1n+p:
      is_le_refl(p)

def is_le_false_sym(+a: Nat, +b: Nat, h: {Nat.is_le(a, b) == False{} : Bool}) -> {Nat.is_le(b, a) == True{} : Bool}:
  match a b:
    case 0n 0n:
      true_ne_false({Nat.is_le(0n, 0n) == True{} : Bool}, h)
    case 0n 1n+bp:
      true_ne_false({Nat.is_le(1n+bp, 0n) == True{} : Bool}, h)
    case 1n+a1 0n:
      {==}
    case 1n+a1 1n+b1:
      is_le_false_sym(a1, b1, h)

def is_le_trans(+a: Nat, +b: Nat, +c: Nat, ab: {Nat.is_le(a, b) == True{} : Bool}, bc: {Nat.is_le(b, c) == True{} : Bool}) -> {Nat.is_le(a, c) == True{} : Bool}:
  match a b c:
    case 0n b0 c0:
      is_le_zero_l(c0)
    case 1n+a1 0n c0:
      false_ne_true({Nat.is_le(1n+a1, c0) == True{} : Bool}, ab)
    case 1n+a1 1n+b1 0n:
      false_ne_true({Nat.is_le(1n+a1, 0n) == True{} : Bool}, bc)
    case 1n+a1 1n+b1 1n+c1:
      is_le_trans(a1, b1, c1, ab, bc)

def min_le_l.go(+a: Nat, +b: Nat, +f: Bool, ef: {Nat.is_le(a, b) == f : Bool}) -> {Nat.is_le(if_nat(f, a, b), a) == True{} : Bool}:
  match f:
    case True{}:
      is_le_refl(a)
    case False{}:
      is_le_false_sym(a, b, ef)

def min_le_l(+a: Nat, +b: Nat) -> {Nat.is_le(min_nat(a, b), a) == True{} : Bool}:
  min_le_l.go(a, b, Nat.is_le(a, b), {==})

def min_le_r.go(+a: Nat, +b: Nat, +f: Bool, ef: {Nat.is_le(a, b) == f : Bool}) -> {Nat.is_le(if_nat(f, a, b), b) == True{} : Bool}:
  match f:
    case True{}:
      ef
    case False{}:
      is_le_refl(b)

def min_le_r(+a: Nat, +b: Nat) -> {Nat.is_le(min_nat(a, b), b) == True{} : Bool}:
  min_le_r.go(a, b, Nat.is_le(a, b), {==})

def max_ge_l.go(+a: Nat, +b: Nat, +f: Bool, ef: {Nat.is_le(a, b) == f : Bool}) -> {Nat.is_le(a, if_nat(f, b, a)) == True{} : Bool}:
  match f:
    case True{}:
      ef
    case False{}:
      is_le_refl(a)

def max_ge_l(+a: Nat, +b: Nat) -> {Nat.is_le(a, max_nat(a, b)) == True{} : Bool}:
  max_ge_l.go(a, b, Nat.is_le(a, b), {==})

def max_le_bound.go(+a: Nat, +b: Nat, +c: Nat, +f: Bool, ha: {Nat.is_le(a, c) == True{} : Bool}, hb: {Nat.is_le(b, c) == True{} : Bool}) -> {Nat.is_le(if_nat(f, b, a), c) == True{} : Bool}:
  match f:
    case True{}:
      hb
    case False{}:
      ha

def max_le_bound(+a: Nat, +b: Nat, +c: Nat, ha: {Nat.is_le(a, c) == True{} : Bool}, hb: {Nat.is_le(b, c) == True{} : Bool}) -> {Nat.is_le(max_nat(a, b), c) == True{} : Bool}:
  max_le_bound.go(a, b, c, Nat.is_le(a, b), ha, hb)

def add_sub_cancel(+a: Nat, +b: Nat, le_ab: {Nat.is_le(a, b) == True{} : Bool}) -> {Nat.add(a, Nat.sub(b, a)) == b : Nat}:
  match a b:
    case 0n 0n:
      {==}
    case 0n 1n+p:
      {==}
    case 1n+a1 0n:
      false_ne_true({Nat.add(1n+a1, Nat.sub(0n, 1n+a1)) == 0n : Nat}, le_ab)
    case 1n+a1 1n+b1:
      %add_sub_cancel(a1, b1, le_ab) : {1n+Nat.add(a1, Nat.sub(b1, a1)) == 1n+_ : Nat}
      {==}

def sub_zero_when_le(+a: Nat, +b: Nat, le_ab: {Nat.is_le(a, b) == True{} : Bool}) -> {Nat.sub(a, b) == 0n : Nat}:
  match a b:
    case 0n 0n:
      {==}
    case 0n 1n+p:
      {==}
    case 1n+a1 0n:
      false_ne_true({Nat.sub(1n+a1, 0n) == 0n : Nat}, le_ab)
    case 1n+a1 1n+b1:
      sub_zero_when_le(a1, b1, le_ab)

def is_gt_false_is_le(+a: Nat, +b: Nat, h: {Nat.is_gt(a, b) == False{} : Bool}) -> {Nat.is_le(a, b) == True{} : Bool}:
  match a b:
    case 0n 0n:
      {==}
    case 0n 1n+bp:
      {==}
    case 1n+a1 0n:
      true_ne_false({Nat.is_le(1n+a1, 0n) == True{} : Bool}, h)
    case 1n+a1 1n+b1:
      is_gt_false_is_le(a1, b1, h)

def and_true(+a: Bool, +b: Bool, ha: {a == True{} : Bool}, hb: {b == True{} : Bool}) -> {Bool.and(a, b) == True{} : Bool}:
  match a:
    case True{}:
      hb
    case False{}:
      false_ne_true({Bool.and(False{}, b) == True{} : Bool}, ha)

# --- Sizing Kernel Laws (1-17) ---

law cap_zero_uncapped:
  for +x: Nat
  {cap_ceiling(x, 0n) == x : Nat}

def cap_zero_uncapped(x):
  {==}

law cap_never_exceeds_value:
  for +x: Nat
  for +c: Nat
  {Nat.is_le(cap_ceiling(x, c), x) == True{} : Bool}

def cap_never_exceeds_value(x, c):
  match c:
    case 0n:
      is_le_refl(x)
    case 1n+c1:
      min_le_l(x, 1n+c1)

law cap_never_exceeds_ceiling:
  for +x: Nat
  for +c: Nat
  {Nat.is_le(cap_ceiling(x, 1n+c), 1n+c) == True{} : Bool}

def cap_never_exceeds_ceiling(x, c):
  min_le_r(x, 1n+c)

law clamp_always_positive:
  for +x: Nat
  for +c: Nat
  {Nat.is_le(1n, clamp_positive(x, c)) == True{} : Bool}

def clamp_always_positive(x, c):
  max_ge_l(1n, cap_ceiling(x, c))

law combine_zero_left:
  for +b: Nat
  {combine_ceilings(0n, b) == b : Nat}

def combine_zero_left(b):
  {==}

law combine_zero_right:
  for +a: Nat
  {combine_ceilings(a, 0n) == a : Nat}

def combine_zero_right(a):
  match a:
    case 0n:
      {==}
    case 1n+a1:
      {==}

law combine_never_raises_inherited:
  for +a: Nat
  for +b: Nat
  {Nat.is_le(combine_ceilings(1n+a, b), 1n+a) == True{} : Bool}

def combine_never_raises_inherited(a, b):
  match b:
    case 0n:
      is_le_refl(1n+a)
    case 1n+b1:
      min_le_l(1n+a, 1n+b1)

law size_grant_bounded_when_ungated:
  for +want: Nat
  for +grant: Nat
  for +ceiling: Nat
  {Nat.is_le(size_grant(want, grant, ceiling, False{}), grant) == True{} : Bool}

def size_grant_bounded_when_ungated(want, grant, ceiling):
  is_le_trans(
    cap_ceiling(min_nat(want, grant), ceiling),
    min_nat(want, grant),
    grant,
    cap_never_exceeds_value(min_nat(want, grant), ceiling),
    min_le_r(want, grant))

law sample_interval_ge_250:
  for +idle_ms: Nat
  {Nat.is_le(250n, cpu_sample_interval_ms(idle_ms)) == True{} : Bool}

def sample_interval_ge_250(idle_ms):
  max_ge_l(250n, min_nat(15000n, Nat.div(idle_ms, 4n)))

law sample_interval_le_15000:
  for +idle_ms: Nat
  {Nat.is_le(cpu_sample_interval_ms(idle_ms), 15000n) == True{} : Bool}

def sample_interval_le_15000(idle_ms):
  max_le_bound(250n, min_nat(15000n, Nat.div(idle_ms, 4n)), 15000n, {==}, min_le_l(15000n, Nat.div(idle_ms, 4n)))

law progress_threshold_ge_100:
  for +elapsed_ms: Nat
  {Nat.is_le(100n, cpu_progress_threshold_ms(elapsed_ms)) == True{} : Bool}

def progress_threshold_ge_100(elapsed_ms):
  max_ge_l(100n, Nat.div(Nat.add(Nat.mul(elapsed_ms, 5n), 50n), 100n))

law effective_cpu_active_ge_idle:
  for +idle: Nat
  for +cap: OptNat
  {Nat.is_le(idle, opt_or(effective_cpu_active_ms(OptSome{idle}, cap), 0n)) == True{} : Bool}

def effective_cpu_active_ge_idle(idle, cap):
  max_ge_l(idle, opt_or(cap, Nat.mul(idle, 3n)))

law admission_wait_stopped_is_terminal:
  for +ms: Nat
  for +ev: AdmEvent
  {step_admission_wait(AdmStopped{ms}, ev) == AdmStopped{ms} : AdmWait}

def admission_wait_stopped_is_terminal(ms, ev):
  {==}

law admission_wait_stopped_reads_ms:
  for +ms: Nat
  for +at: Nat
  {admission_wait_ms(AdmStopped{ms}, at) == ms : Nat}

def admission_wait_stopped_reads_ms(ms, at):
  {==}

law bounds_fixture_done_clears_fixture:
  for +b: BoundsState
  for +lim: BoundLimits
  {b_fixture(step_bounds(b, lim, EvFixtureDone{})) == OptNone{} : OptNat}

def bounds_fixture_done_clears_fixture(b, lim):
  match b lim:
    case BoundsState{idle, cac, car, ce, fix, tot, q, holds, ir, aw} BoundLimits{im, cm, fm, tm}:
      {==}

law bounds_released_last_hold_pauses_idle:
  for +idle: OptNat
  for +cac: OptNat
  for +car: OptNat
  for +ce: Bool
  for +fix: OptNat
  for +tot: OptNat
  for +q: Bool
  for +ir: OptNat
  for +aw: Bool
  for +lim: BoundLimits
  for +at: Nat
  {b_idle(step_bounds(BoundsState{idle, cac, car, ce, fix, tot, q, OptSome{1n}, ir, aw}, lim, EvReleased{at})) == OptNone{} : OptNat}

def bounds_released_last_hold_pauses_idle(idle, cac, car, ce, fix, tot, q, ir, aw, lim, at):
  match lim:
    case BoundLimits{im, cm, fm, tm}:
      {==}

law bounds_waiting_pauses_idle:
  for +idle: OptNat
  for +cac: OptNat
  for +car: OptNat
  for +ce: Bool
  for +fix: OptNat
  for +tot: OptNat
  for +q: Bool
  for +holds: OptNat
  for +ir: OptNat
  for +lim: BoundLimits
  for +at: Nat
  for +testing: Bool
  {b_idle(step_bounds(BoundsState{idle, cac, car, ce, fix, tot, q, holds, ir, False{}}, lim, EvAdmissionQueue{at, True{}, testing})) == OptNone{} : OptNat}

def bounds_waiting_pauses_idle(idle, cac, car, ce, fix, tot, q, holds, ir, lim, at, testing):
  match lim:
    case BoundLimits{im, cm, fm, tm}:
      {==}

# --- Pool Kernel Laws: Arithmetic & Euclidean Division Lemmas ---

def add_succ_r(+a: Nat, +b: Nat) -> {Nat.add(a, 1n+b) == 1n+Nat.add(a, b) : Nat}:
  match a:
    case 0n:
      {==}
    case 1n+ap:
      %add_succ_r(ap, b) : {1n+Nat.add(ap, 1n+b) == 1n+_ : Nat}
      {==}

def add_comm(+a: Nat, +b: Nat) -> {Nat.add(a, b) == Nat.add(b, a) : Nat}:
  match a:
    case 0n:
      Equal.sym(Nat, Nat.add(b, 0n), b, add_zero_r(b))
    case 1n+ap:
      Equal.trans(Nat,
        1n+Nat.add(ap, b),
        1n+Nat.add(b, ap),
        Nat.add(b, 1n+ap),
        Equal.cong(Nat, Nat, x => 1n+x, Nat.add(ap, b), Nat.add(b, ap), add_comm(ap, b)),
        Equal.sym(Nat, Nat.add(b, 1n+ap), 1n+Nat.add(b, ap), add_succ_r(b, ap)))

def add_le_l(+a: Nat, +b: Nat, +c: Nat, h: {Nat.is_le(a, b) == True{} : Bool}) -> {Nat.is_le(Nat.add(c, a), Nat.add(c, b)) == True{} : Bool}:
  match c:
    case 0n:
      h
    case 1n+cp:
      add_le_l(a, b, cp, h)

def add_le_r(+a: Nat, +b: Nat, +c: Nat, h: {Nat.is_le(a, b) == True{} : Bool}) -> {Nat.is_le(Nat.add(a, c), Nat.add(b, c)) == True{} : Bool}:
  match a b:
    case 0n 0n:
      is_le_refl(c)
    case 0n 1n+bp:
      Equal.trans(Bool,
        Nat.is_le(c, Nat.add(1n+bp, c)),
        Nat.is_le(Nat.add(c, 0n), Nat.add(c, 1n+bp)),
        True{},
        Equal.trans(Bool,
          Nat.is_le(c, Nat.add(1n+bp, c)),
          Nat.is_le(Nat.add(c, 0n), Nat.add(1n+bp, c)),
          Nat.is_le(Nat.add(c, 0n), Nat.add(c, 1n+bp)),
          Equal.cong(Nat, Bool, x => Nat.is_le(x, Nat.add(1n+bp, c)), c, Nat.add(c, 0n), Equal.sym(Nat, Nat.add(c, 0n), c, add_zero_r(c))),
          Equal.cong(Nat, Bool, x => Nat.is_le(Nat.add(c, 0n), x), Nat.add(1n+bp, c), Nat.add(c, 1n+bp), add_comm(1n+bp, c))),
        add_le_l(0n, 1n+bp, c, {==}))
    case 1n+ap 0n:
      false_ne_true({Nat.is_le(Nat.add(1n+ap, c), c) == True{} : Bool}, h)
    case 1n+ap 1n+bp:
      add_le_r(ap, bp, c, h)

def add_le_compat(+a: Nat, +b: Nat, +c: Nat, +d: Nat, hab: {Nat.is_le(a, b) == True{} : Bool}, hcd: {Nat.is_le(c, d) == True{} : Bool}) -> {Nat.is_le(Nat.add(a, c), Nat.add(b, d)) == True{} : Bool}:
  is_le_trans(Nat.add(a, c), Nat.add(b, c), Nat.add(b, d), add_le_r(a, b, c, hab), add_le_l(c, d, b, hcd))

def le_add_r(+a: Nat, +b: Nat) -> {Nat.is_le(a, Nat.add(a, b)) == True{} : Bool}:
  match a:
    case 0n:
      is_le_zero_l(b)
    case 1n+ap:
      le_add_r(ap, b)

def le_add_l(+a: Nat, +b: Nat) -> {Nat.is_le(b, Nat.add(a, b)) == True{} : Bool}:
  Equal.trans(Bool,
    Nat.is_le(b, Nat.add(a, b)),
    Nat.is_le(b, Nat.add(b, a)),
    True{},
    Equal.cong(Nat, Bool, x => Nat.is_le(b, x), Nat.add(a, b), Nat.add(b, a), add_comm(a, b)),
    le_add_r(b, a))

def add_le_cancel_r.absurd(+a: Nat, +c: Nat, h: {Nat.is_le(1n+Nat.add(a, c), c) == True{} : Bool}) -> {False{} == True{} : Bool}:
  match c:
    case 0n:
      h
    case 1n+cp:
      add_le_cancel_r.absurd(a, cp,
        Equal.trans(Bool,
          Nat.is_le(1n+Nat.add(a, cp), cp),
          Nat.is_le(Nat.add(a, 1n+cp), cp),
          True{},
          Equal.cong(Nat, Bool, x => Nat.is_le(x, cp), 1n+Nat.add(a, cp), Nat.add(a, 1n+cp), Equal.sym(Nat, Nat.add(a, 1n+cp), 1n+Nat.add(a, cp), add_succ_r(a, cp))),
          h))

def add_le_cancel_r(+a: Nat, +b: Nat, +c: Nat, h: {Nat.is_le(Nat.add(a, c), Nat.add(b, c)) == True{} : Bool}) -> {Nat.is_le(a, b) == True{} : Bool}:
  match a b:
    case 0n 0n:
      {==}
    case 0n 1n+bp:
      {==}
    case 1n+ap 0n:
      add_le_cancel_r.absurd(ap, c, h)
    case 1n+ap 1n+bp:
      add_le_cancel_r(ap, bp, c, h)

def is_le_succ_absurd(-A: Type, +a: Nat, h: {Nat.is_le(1n+a, a) == True{} : Bool}) -> A:
  match a:
    case 0n:
      false_ne_true(A, h)
    case 1n+ap:
      is_le_succ_absurd(A, ap, h)

def is_le_false_is_succ_le(+a: Nat, +b: Nat, h: {Nat.is_le(a, b) == False{} : Bool}) -> {Nat.is_le(1n+b, a) == True{} : Bool}:
  match a b:
    case 0n 0n:
      true_ne_false({Nat.is_le(1n, 0n) == True{} : Bool}, h)
    case 0n 1n+bp:
      true_ne_false({Nat.is_le(1n+(1n+bp), 0n) == True{} : Bool}, h)
    case 1n+ap 0n:
      is_le_zero_l(ap)
    case 1n+ap 1n+bp:
      is_le_false_is_succ_le(ap, bp, h)

def le_by_contra.go(+a: Nat, +b: Nat, +f: Bool, ef: {Nat.is_le(a, b) == f : Bool}, contra: {Nat.is_le(1n+b, a) == True{} : Bool} -> Empty) -> {f == True{} : Bool}:
  match f:
    case True{}:
      {==}
    case False{}:
      Empty.absurd({False{} == True{} : Bool}, contra(is_le_false_is_succ_le(a, b, ef)))

def le_by_contra(+a: Nat, +b: Nat, contra: {Nat.is_le(1n+b, a) == True{} : Bool} -> Empty) -> {Nat.is_le(a, b) == True{} : Bool}:
  le_by_contra.go(a, b, Nat.is_le(a, b), {==}, contra)

def mul_zero_r(+a: Nat) -> {Nat.mul(a, 0n) == 0n : Nat}:
  match a:
    case 0n:
      {==}
    case 1n+ap:
      mul_zero_r(ap)

def mul_succ_r(+a: Nat, +b: Nat) -> {Nat.mul(a, 1n+b) == Nat.add(a, Nat.mul(a, b)) : Nat}:
  match a:
    case 0n:
      {==}
    case 1n+ap:
      Equal.trans(Nat,
        1n+Nat.add(b, Nat.mul(ap, 1n+b)),
        1n+Nat.add(b, Nat.add(ap, Nat.mul(ap, b))),
        1n+Nat.add(ap, Nat.add(b, Nat.mul(ap, b))),
        Equal.cong(Nat, Nat, x => 1n+Nat.add(b, x), Nat.mul(ap, 1n+b), Nat.add(ap, Nat.mul(ap, b)), mul_succ_r(ap, b)),
        Equal.cong(Nat, Nat, x => 1n+x, Nat.add(b, Nat.add(ap, Nat.mul(ap, b))), Nat.add(ap, Nat.add(b, Nat.mul(ap, b))),
          Equal.trans(Nat,
            Nat.add(b, Nat.add(ap, Nat.mul(ap, b))),
            Nat.add(Nat.add(b, ap), Nat.mul(ap, b)),
            Nat.add(ap, Nat.add(b, Nat.mul(ap, b))),
            Equal.sym(Nat, Nat.add(Nat.add(b, ap), Nat.mul(ap, b)), Nat.add(b, Nat.add(ap, Nat.mul(ap, b))), add_assoc(b, ap, Nat.mul(ap, b))),
            Equal.trans(Nat,
              Nat.add(Nat.add(b, ap), Nat.mul(ap, b)),
              Nat.add(Nat.add(ap, b), Nat.mul(ap, b)),
              Nat.add(ap, Nat.add(b, Nat.mul(ap, b))),
              Equal.cong(Nat, Nat, x => Nat.add(x, Nat.mul(ap, b)), Nat.add(b, ap), Nat.add(ap, b), add_comm(b, ap)),
              add_assoc(ap, b, Nat.mul(ap, b))))))

def mul_comm(+a: Nat, +b: Nat) -> {Nat.mul(a, b) == Nat.mul(b, a) : Nat}:
  match a:
    case 0n:
      Equal.sym(Nat, Nat.mul(b, 0n), 0n, mul_zero_r(b))
    case 1n+ap:
      Equal.trans(Nat,
        Nat.add(b, Nat.mul(ap, b)),
        Nat.add(b, Nat.mul(b, ap)),
        Nat.mul(b, 1n+ap),
        Equal.cong(Nat, Nat, x => Nat.add(b, x), Nat.mul(ap, b), Nat.mul(b, ap), mul_comm(ap, b)),
        Equal.sym(Nat, Nat.mul(b, 1n+ap), Nat.add(b, Nat.mul(b, ap)), mul_succ_r(b, ap)))

def mul_le_l(+a: Nat, +b: Nat, +c: Nat, h: {Nat.is_le(a, b) == True{} : Bool}) -> {Nat.is_le(Nat.mul(a, c), Nat.mul(b, c)) == True{} : Bool}:
  match a b:
    case 0n 0n:
      {==}
    case 0n 1n+bp:
      is_le_zero_l(Nat.mul(1n+bp, c))
    case 1n+ap 0n:
      false_ne_true({Nat.is_le(Nat.mul(1n+ap, c), 0n) == True{} : Bool}, h)
    case 1n+ap 1n+bp:
      add_le_l(Nat.mul(ap, c), Nat.mul(bp, c), c, mul_le_l(ap, bp, c, h))

def mul_le_r(+a: Nat, +b: Nat, +c: Nat, h: {Nat.is_le(b, c) == True{} : Bool}) -> {Nat.is_le(Nat.mul(a, b), Nat.mul(a, c)) == True{} : Bool}:
  Equal.trans(Bool,
    Nat.is_le(Nat.mul(a, b), Nat.mul(a, c)),
    Nat.is_le(Nat.mul(b, a), Nat.mul(c, a)),
    True{},
    Equal.trans(Bool,
      Nat.is_le(Nat.mul(a, b), Nat.mul(a, c)),
      Nat.is_le(Nat.mul(b, a), Nat.mul(a, c)),
      Nat.is_le(Nat.mul(b, a), Nat.mul(c, a)),
      Equal.cong(Nat, Bool, x => Nat.is_le(x, Nat.mul(a, c)), Nat.mul(a, b), Nat.mul(b, a), mul_comm(a, b)),
      Equal.cong(Nat, Bool, x => Nat.is_le(Nat.mul(b, a), x), Nat.mul(a, c), Nat.mul(c, a), mul_comm(a, c))),
    mul_le_l(b, c, a, h))

def max_ge_r.go(+a: Nat, +b: Nat, +f: Bool, ef: {Nat.is_le(a, b) == f : Bool}) -> {Nat.is_le(b, if_nat(f, b, a)) == True{} : Bool}:
  match f:
    case True{}:
      is_le_refl(b)
    case False{}:
      is_le_false_sym(a, b, ef)

def max_ge_r(+a: Nat, +b: Nat) -> {Nat.is_le(b, max_nat(a, b)) == True{} : Bool}:
  max_ge_r.go(a, b, Nat.is_le(a, b), {==})

def max_mono_l(+a: Nat, +b: Nat, +c: Nat, hab: {Nat.is_le(a, b) == True{} : Bool}) -> {Nat.is_le(max_nat(a, c), max_nat(b, c)) == True{} : Bool}:
  max_le_bound(a, c, max_nat(b, c), is_le_trans(a, b, max_nat(b, c), hab, max_ge_l(b, c)), max_ge_r(b, c))

def min_ge_both.go(+a: Nat, +b: Nat, +c: Nat, +f: Bool, ha: {Nat.is_le(c, a) == True{} : Bool}, hb: {Nat.is_le(c, b) == True{} : Bool}) -> {Nat.is_le(c, if_nat(f, a, b)) == True{} : Bool}:
  match f:
    case True{}:
      ha
    case False{}:
      hb

def min_ge_both(+a: Nat, +b: Nat, +c: Nat, ha: {Nat.is_le(c, a) == True{} : Bool}, hb: {Nat.is_le(c, b) == True{} : Bool}) -> {Nat.is_le(c, min_nat(a, b)) == True{} : Bool}:
  min_ge_both.go(a, b, c, Nat.is_le(a, b), ha, hb)

def sub_le_from_add_le(+a: Nat, +b: Nat, +c: Nat, hab: {Nat.is_le(Nat.add(b, a), c) == True{} : Bool}) -> {Nat.is_le(a, Nat.sub(c, b)) == True{} : Bool}:
  match b c:
    case 0n 0n:
      hab
    case 0n 1n+cp:
      hab
    case 1n+bp 0n:
      false_ne_true({Nat.is_le(a, 0n) == True{} : Bool}, hab)
    case 1n+bp 1n+cp:
      sub_le_from_add_le(a, bp, cp, hab)

# Euclidean division spec for `Nat.divmod.go` (structural induction on `n`):
# 1) remainder bound: `Pair.snd(Nat.divmod.go(n, m, d, r)) <= m + r`
# 2) exact reconstruction: `q * (1 + m + r) + rem == n + r + d * (1 + m + r)`
def divmod_go_rem_le(+n: Nat, +m: Nat, +d: Nat, +r: Nat) -> {Nat.is_le(Pair.snd(Nat, Nat, Nat.divmod.go(n, m, d, r)), Nat.add(m, r)) == True{} : Bool}:
  match n:
    case 0n:
      le_add_l(m, r)
    case 1n+np:
      match m:
        case 0n:
          Equal.trans(Bool,
            Nat.is_le(Pair.snd(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n)), r),
            Nat.is_le(Pair.snd(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n)), Nat.add(r, 0n)),
            True{},
            Equal.cong(Nat, Bool, x => Nat.is_le(Pair.snd(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n)), x), r, Nat.add(r, 0n), Equal.sym(Nat, Nat.add(r, 0n), r, add_zero_r(r))),
            divmod_go_rem_le(np, r, 1n+d, 0n))
        case 1n+mp:
          Equal.trans(Bool,
            Nat.is_le(Pair.snd(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r)), 1n+Nat.add(mp, r)),
            Nat.is_le(Pair.snd(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r)), Nat.add(mp, 1n+r)),
            True{},
            Equal.cong(Nat, Bool, x => Nat.is_le(Pair.snd(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r)), x), 1n+Nat.add(mp, r), Nat.add(mp, 1n+r), Equal.sym(Nat, Nat.add(mp, 1n+r), 1n+Nat.add(mp, r), add_succ_r(mp, r))),
            divmod_go_rem_le(np, mp, d, 1n+r))

def divmod_go_eq(+n: Nat, +m: Nat, +d: Nat, +r: Nat)
  -> {Nat.add(Nat.mul(Pair.fst(Nat, Nat, Nat.divmod.go(n, m, d, r)), 1n+Nat.add(m, r)), Pair.snd(Nat, Nat, Nat.divmod.go(n, m, d, r))) == Nat.add(Nat.add(n, r), Nat.mul(d, 1n+Nat.add(m, r))) : Nat}:
  match n:
    case 0n:
      add_comm(Nat.mul(d, 1n+Nat.add(m, r)), r)
    case 1n+np:
      match m:
        case 0n:
          # Goal: fst(go(np, r, 1+d, 0)) * (1+r) + snd(...) == (1+np) + r + d*(1+r)
          +ih = divmod_go_eq(np, r, 1n+d, 0n)
          +mr0 = add_zero_r(r)
          +lhs = Equal.cong(Nat, Nat, x => Nat.add(Nat.mul(Pair.fst(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n)), 1n+x), Pair.snd(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n))), r, Nat.add(r, 0n), Equal.sym(Nat, Nat.add(r, 0n), r, mr0))
          +rhs1 = Equal.cong(Nat, Nat, x => Nat.add(Nat.add(np, 0n), Nat.mul(1n+d, 1n+x)), Nat.add(r, 0n), r, mr0)
          # np + 0 + (1+d)*(1+r) == np + ((1+r) + d*(1+r)) == (np + (1+r)) + d*(1+r) == ((1+np) + r) + d*(1+r)
          +rhs2 = Equal.cong(Nat, Nat, x => Nat.add(x, Nat.add(1n+r, Nat.mul(d, 1n+r))), Nat.add(np, 0n), np, add_zero_r(np))
          +rhs3 = Equal.sym(Nat, Nat.add(Nat.add(np, 1n+r), Nat.mul(d, 1n+r)), Nat.add(np, Nat.add(1n+r, Nat.mul(d, 1n+r))), add_assoc(np, 1n+r, Nat.mul(d, 1n+r)))
          +rhs4 = Equal.cong(Nat, Nat, x => Nat.add(x, Nat.mul(d, 1n+r)), Nat.add(np, 1n+r), 1n+Nat.add(np, r), add_succ_r(np, r))
          Equal.trans(Nat,
            Nat.add(Nat.mul(Pair.fst(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n)), 1n+r), Pair.snd(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n))),
            Nat.add(Nat.mul(Pair.fst(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n)), 1n+Nat.add(r, 0n)), Pair.snd(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n))),
            Nat.add(1n+Nat.add(np, r), Nat.mul(d, 1n+r)),
            lhs,
            Equal.trans(Nat,
              Nat.add(Nat.mul(Pair.fst(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n)), 1n+Nat.add(r, 0n)), Pair.snd(Nat, Nat, Nat.divmod.go(np, r, 1n+d, 0n))),
              Nat.add(Nat.add(np, 0n), Nat.mul(1n+d, 1n+Nat.add(r, 0n))),
              Nat.add(1n+Nat.add(np, r), Nat.mul(d, 1n+r)),
              ih,
              Equal.trans(Nat,
                Nat.add(Nat.add(np, 0n), Nat.mul(1n+d, 1n+Nat.add(r, 0n))),
                Nat.add(Nat.add(np, 0n), Nat.add(1n+r, Nat.mul(d, 1n+r))),
                Nat.add(1n+Nat.add(np, r), Nat.mul(d, 1n+r)),
                rhs1,
                Equal.trans(Nat,
                  Nat.add(Nat.add(np, 0n), Nat.add(1n+r, Nat.mul(d, 1n+r))),
                  Nat.add(np, Nat.add(1n+r, Nat.mul(d, 1n+r))),
                  Nat.add(1n+Nat.add(np, r), Nat.mul(d, 1n+r)),
                  rhs2,
                  Equal.trans(Nat,
                    Nat.add(np, Nat.add(1n+r, Nat.mul(d, 1n+r))),
                    Nat.add(Nat.add(np, 1n+r), Nat.mul(d, 1n+r)),
                    Nat.add(1n+Nat.add(np, r), Nat.mul(d, 1n+r)),
                    rhs3,
                    rhs4)))))
        case 1n+mp:
          # Goal: fst(go(np, mp, d, 1+r)) * (1 + (1+mp+r)) + snd(...) == (1+np) + r + d*(1 + (1+mp+r))
          +ih = divmod_go_eq(np, mp, d, 1n+r)
          +ms = add_succ_r(mp, r)
          +lhs = Equal.cong(Nat, Nat, x => Nat.add(Nat.mul(Pair.fst(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r)), 1n+x), Pair.snd(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r))), 1n+Nat.add(mp, r), Nat.add(mp, 1n+r), Equal.sym(Nat, Nat.add(mp, 1n+r), 1n+Nat.add(mp, r), ms))
          +rhs1 = Equal.cong(Nat, Nat, x => Nat.add(Nat.add(np, 1n+r), Nat.mul(d, 1n+x)), Nat.add(mp, 1n+r), 1n+Nat.add(mp, r), ms)
          +rhs2 = Equal.cong(Nat, Nat, x => Nat.add(x, Nat.mul(d, 1n+(1n+Nat.add(mp, r)))), Nat.add(np, 1n+r), 1n+Nat.add(np, r), add_succ_r(np, r))
          Equal.trans(Nat,
            Nat.add(Nat.mul(Pair.fst(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r)), 1n+(1n+Nat.add(mp, r))), Pair.snd(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r))),
            Nat.add(Nat.mul(Pair.fst(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r)), 1n+Nat.add(mp, 1n+r)), Pair.snd(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r))),
            Nat.add(1n+Nat.add(np, r), Nat.mul(d, 1n+(1n+Nat.add(mp, r)))),
            lhs,
            Equal.trans(Nat,
              Nat.add(Nat.mul(Pair.fst(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r)), 1n+Nat.add(mp, 1n+r)), Pair.snd(Nat, Nat, Nat.divmod.go(np, mp, d, 1n+r))),
              Nat.add(Nat.add(np, 1n+r), Nat.mul(d, 1n+Nat.add(mp, 1n+r))),
              Nat.add(1n+Nat.add(np, r), Nat.mul(d, 1n+(1n+Nat.add(mp, r)))),
              ih,
              Equal.trans(Nat,
                Nat.add(Nat.add(np, 1n+r), Nat.mul(d, 1n+Nat.add(mp, 1n+r))),
                Nat.add(Nat.add(np, 1n+r), Nat.mul(d, 1n+(1n+Nat.add(mp, r)))),
                Nat.add(1n+Nat.add(np, r), Nat.mul(d, 1n+(1n+Nat.add(mp, r)))),
                rhs1,
                rhs2)))

def divmod_reconstruct(+a: Nat, +bp: Nat) -> {Nat.add(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), Nat.mod(a, 1n+bp)) == a : Nat}:
  +e0 = divmod_go_eq(a, bp, 0n, 0n)
  +bp0 = add_zero_r(bp)
  +lhs = Equal.cong(Nat, Nat, x => Nat.add(Nat.mul(Nat.div(a, 1n+bp), 1n+x), Nat.mod(a, 1n+bp)), bp, Nat.add(bp, 0n), Equal.sym(Nat, Nat.add(bp, 0n), bp, bp0))
  +rhs = Equal.trans(Nat,
    Nat.add(Nat.add(a, 0n), 0n),
    Nat.add(a, 0n),
    a,
    add_zero_r(Nat.add(a, 0n)),
    add_zero_r(a))
  Equal.trans(Nat,
    Nat.add(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), Nat.mod(a, 1n+bp)),
    Nat.add(Nat.mul(Nat.div(a, 1n+bp), 1n+Nat.add(bp, 0n)), Nat.mod(a, 1n+bp)),
    a,
    lhs,
    Equal.trans(Nat,
      Nat.add(Nat.mul(Nat.div(a, 1n+bp), 1n+Nat.add(bp, 0n)), Nat.mod(a, 1n+bp)),
      Nat.add(Nat.add(a, 0n), 0n),
      a,
      e0,
      rhs))

def mod_le_pred(+a: Nat, +bp: Nat) -> {Nat.is_le(Nat.mod(a, 1n+bp), bp) == True{} : Bool}:
  Equal.trans(Bool,
    Nat.is_le(Nat.mod(a, 1n+bp), bp),
    Nat.is_le(Nat.mod(a, 1n+bp), Nat.add(bp, 0n)),
    True{},
    Equal.cong(Nat, Bool, x => Nat.is_le(Nat.mod(a, 1n+bp), x), bp, Nat.add(bp, 0n), Equal.sym(Nat, Nat.add(bp, 0n), bp, add_zero_r(bp))),
    divmod_go_rem_le(a, bp, 0n, 0n))

def div_mul_le(+a: Nat, +bp: Nat) -> {Nat.is_le(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), a) == True{} : Bool}:
  Equal.trans(Bool,
    Nat.is_le(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), a),
    Nat.is_le(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), Nat.add(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), Nat.mod(a, 1n+bp))),
    True{},
    Equal.cong(Nat, Bool, x => Nat.is_le(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), x), a, Nat.add(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), Nat.mod(a, 1n+bp)), Equal.sym(Nat, Nat.add(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), Nat.mod(a, 1n+bp)), a, divmod_reconstruct(a, bp))),
    le_add_r(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), Nat.mod(a, 1n+bp)))

# 1 + a <= (1 + div(a, 1+bp)) * (1+bp)
def lt_succ_div_mul(+a: Nat, +bp: Nat) -> {Nat.is_le(1n+a, Nat.mul(1n+Nat.div(a, 1n+bp), 1n+bp)) == True{} : Bool}:
  +q = Nat.div(a, 1n+bp)
  +r = Nat.mod(a, 1n+bp)
  +qb = Nat.mul(q, 1n+bp)
  +h1 = add_le_l(1n+r, 1n+bp, qb, mod_le_pred(a, bp))
  # 1 + (qb + r) == qb + (1 + r) <= qb + (1 + bp) == (1 + bp) + qb == (1 + q) * (1 + bp)
  +e1 = Equal.sym(Nat, Nat.add(qb, 1n+r), 1n+Nat.add(qb, r), add_succ_r(qb, r))
  +e2 = Equal.cong(Nat, Nat, x => 1n+x, a, Nat.add(qb, r), Equal.sym(Nat, Nat.add(qb, r), a, divmod_reconstruct(a, bp)))
  +e3 = add_comm(qb, 1n+bp)
  Equal.trans(Bool,
    Nat.is_le(1n+a, Nat.add(1n+bp, qb)),
    Nat.is_le(Nat.add(qb, 1n+r), Nat.add(qb, 1n+bp)),
    True{},
    Equal.trans(Bool,
      Nat.is_le(1n+a, Nat.add(1n+bp, qb)),
      Nat.is_le(Nat.add(qb, 1n+r), Nat.add(1n+bp, qb)),
      Nat.is_le(Nat.add(qb, 1n+r), Nat.add(qb, 1n+bp)),
      Equal.cong(Nat, Bool, x => Nat.is_le(x, Nat.add(1n+bp, qb)), 1n+a, Nat.add(qb, 1n+r), Equal.trans(Nat, 1n+a, 1n+Nat.add(qb, r), Nat.add(qb, 1n+r), e2, Equal.sym(Nat, Nat.add(qb, 1n+r), 1n+Nat.add(qb, r), add_succ_r(qb, r)))),
      Equal.cong(Nat, Bool, x => Nat.is_le(Nat.add(qb, 1n+r), x), Nat.add(1n+bp, qb), Nat.add(qb, 1n+bp), Equal.sym(Nat, Nat.add(qb, 1n+bp), Nat.add(1n+bp, qb), e3))),
    h1)

def mul_le_of_le_div(+k: Nat, +a: Nat, +bp: Nat, h: {Nat.is_le(k, Nat.div(a, 1n+bp)) == True{} : Bool}) -> {Nat.is_le(Nat.mul(k, 1n+bp), a) == True{} : Bool}:
  is_le_trans(Nat.mul(k, 1n+bp), Nat.mul(Nat.div(a, 1n+bp), 1n+bp), a, mul_le_l(k, Nat.div(a, 1n+bp), 1n+bp, h), div_mul_le(a, bp))

def le_div_of_mul_le(+k: Nat, +a: Nat, +bp: Nat, h: {Nat.is_le(Nat.mul(k, 1n+bp), a) == True{} : Bool}) -> {Nat.is_le(k, Nat.div(a, 1n+bp)) == True{} : Bool}:
  le_by_contra(k, Nat.div(a, 1n+bp), hk =>
    is_le_succ_absurd(Empty, a,
      is_le_trans(1n+a, Nat.mul(1n+Nat.div(a, 1n+bp), 1n+bp), a,
        lt_succ_div_mul(a, bp),
        is_le_trans(Nat.mul(1n+Nat.div(a, 1n+bp), 1n+bp), Nat.mul(k, 1n+bp), a,
          mul_le_l(1n+Nat.div(a, 1n+bp), k, 1n+bp, hk),
          h))))

def div_mono_l(+a: Nat, +b: Nat, +bp: Nat, h: {Nat.is_le(a, b) == True{} : Bool}) -> {Nat.is_le(Nat.div(a, 1n+bp), Nat.div(b, 1n+bp)) == True{} : Bool}:
  le_div_of_mul_le(Nat.div(a, 1n+bp), b, bp, is_le_trans(Nat.mul(Nat.div(a, 1n+bp), 1n+bp), a, b, div_mul_le(a, bp), h))

def ceil_div_mono_l(+a: Nat, +b: Nat, +bp: Nat, h: {Nat.is_le(a, b) == True{} : Bool}) -> {Nat.is_le(ceil_div(a, 1n+bp), ceil_div(b, 1n+bp)) == True{} : Bool}:
  div_mono_l(Nat.add(a, bp), Nat.add(b, bp), bp, add_le_r(a, b, bp, h))

def ceil_div_le_of_mul_le(+a: Nat, +bp: Nat, +r: Nat, h: {Nat.is_le(a, Nat.mul(r, 1n+bp)) == True{} : Bool}) -> {Nat.is_le(ceil_div(a, 1n+bp), r) == True{} : Bool}:
  le_by_contra(Nat.div(Nat.add(a, bp), 1n+bp), r, hk =>
    # 1+r <= div(a+bp, 1+bp) => (1+r)*(1+bp) <= a+bp <= r*(1+bp)+bp
    # (1+r)*(1+bp) == (1+bp) + r*(1+bp) == 1 + (bp + r*(1+bp)) == 1 + (r*(1+bp) + bp)
    +h1 = is_le_trans(Nat.mul(1n+r, 1n+bp), Nat.add(a, bp), Nat.add(Nat.mul(r, 1n+bp), bp),
            mul_le_of_le_div(1n+r, Nat.add(a, bp), bp, hk),
            add_le_r(a, Nat.mul(r, 1n+bp), bp, h))
    +e = Equal.cong(Nat, Bool, x => Nat.is_le(1n+x, Nat.add(Nat.mul(r, 1n+bp), bp)), Nat.add(bp, Nat.mul(r, 1n+bp)), Nat.add(Nat.mul(r, 1n+bp), bp), add_comm(bp, Nat.mul(r, 1n+bp)))
    is_le_succ_absurd(Empty, Nat.add(Nat.mul(r, 1n+bp), bp), Equal.trans(Bool, Nat.is_le(1n+Nat.add(Nat.mul(r, 1n+bp), bp), Nat.add(Nat.mul(r, 1n+bp), bp)), Nat.is_le(1n+Nat.add(bp, Nat.mul(r, 1n+bp)), Nat.add(Nat.mul(r, 1n+bp), bp)), True{}, Equal.sym(Bool, Nat.is_le(1n+Nat.add(bp, Nat.mul(r, 1n+bp)), Nat.add(Nat.mul(r, 1n+bp), bp)), Nat.is_le(1n+Nat.add(Nat.mul(r, 1n+bp), bp), Nat.add(Nat.mul(r, 1n+bp), bp)), e), h1)))

def mul_le_of_ceil_div_le(+a: Nat, +bp: Nat, +r: Nat, h: {Nat.is_le(ceil_div(a, 1n+bp), r) == True{} : Bool}) -> {Nat.is_le(a, Nat.mul(r, 1n+bp)) == True{} : Bool}:
  # 1 + (a + bp) <= (1 + div(a+bp, 1+bp))*(1+bp) <= (1+r)*(1+bp) == 1 + (bp + r*(1+bp)) == 1 + (r*(1+bp) + bp)
  +h1 = is_le_trans(1n+Nat.add(a, bp), Nat.mul(1n+Nat.div(Nat.add(a, bp), 1n+bp), 1n+bp), Nat.mul(1n+r, 1n+bp),
          lt_succ_div_mul(Nat.add(a, bp), bp),
          mul_le_l(1n+Nat.div(Nat.add(a, bp), 1n+bp), 1n+r, 1n+bp, h))
  +h2 = Equal.trans(Bool,
          Nat.is_le(Nat.add(a, bp), Nat.add(Nat.mul(r, 1n+bp), bp)),
          Nat.is_le(Nat.add(a, bp), Nat.add(bp, Nat.mul(r, 1n+bp))),
          True{},
          Equal.cong(Nat, Bool, x => Nat.is_le(Nat.add(a, bp), x), Nat.add(Nat.mul(r, 1n+bp), bp), Nat.add(bp, Nat.mul(r, 1n+bp)), add_comm(Nat.mul(r, 1n+bp), bp)),
          h1)
  add_le_cancel_r(a, Nat.mul(r, 1n+bp), bp, h2)

# --- Pool Kernel Laws: charge_at monotonicity & exactness ---

law charge_flat_exact:
  for +f: Nat
  for +floor_kib: Nat
  for +t: Nat
  {charge_at(MemFlat{f}, floor_kib, 1n+t) == max_nat(f, floor_kib) : Nat}

def charge_flat_exact(f, floor_kib, t):
  {==}

law charge_affine_exact:
  for +b: Nat
  for +s: Nat
  for +floor_kib: Nat
  for +t: Nat
  {charge_at(MemAffine{b, s}, floor_kib, 1n+t) == max_nat(Nat.add(b, Nat.mul(1n+t, s)), floor_kib) : Nat}

def charge_affine_exact(b, s, floor_kib, t):
  {==}

def charge_prop_mono.go(
  +p: Nat,
  +m: Nat,
  +k1: Nat,
  +k2: Nat,
  +w1: Bool,
  +w2: Bool,
  ew1: {Nat.is_le(k1, 1n+m) == w1 : Bool},
  ew2: {Nat.is_le(k2, 1n+m) == w2 : Bool},
  hle: {Nat.is_le(k1, k2) == True{} : Bool},
) -> {Nat.is_le(charge_scaled(p, 1n+m, k1, w1), charge_scaled(p, 1n+m, k2, w2)) == True{} : Bool}:
  match w1 w2:
    case True{} True{}:
      is_le_refl(p)
    case False{} True{}:
      # k1 > 1+m and k2 <= 1+m contradicts k1 <= k2
      is_le_succ_absurd({Nat.is_le(ceil_div(Nat.mul(k1, p), 1n+m), p) == True{} : Bool}, 1n+m,
        is_le_trans(1n+(1n+m), k1, 1n+m, is_le_false_is_succ_le(k1, 1n+m, ew1), is_le_trans(k1, k2, 1n+m, hle, ew2)))
    case True{} False{}:
      # p <= ceil_div(k2 * p, 1+m): since 1+m <= k2, p*(1+m) <= k2*p, and p <= div(k2*p + m, 1+m)
      +hmk = is_le_false_sym(k2, 1n+m, ew2)
      +hpm = Equal.trans(Bool,
               Nat.is_le(Nat.mul(p, 1n+m), Nat.mul(k2, p)),
               Nat.is_le(Nat.mul(1n+m, p), Nat.mul(k2, p)),
               True{},
               Equal.cong(Nat, Bool, x => Nat.is_le(x, Nat.mul(k2, p)), Nat.mul(p, 1n+m), Nat.mul(1n+m, p), mul_comm(p, 1n+m)),
               mul_le_l(1n+m, k2, p, hmk))
      le_div_of_mul_le(p, Nat.add(Nat.mul(k2, p), m), m, is_le_trans(Nat.mul(p, 1n+m), Nat.mul(k2, p), Nat.add(Nat.mul(k2, p), m), hpm, le_add_r(Nat.mul(k2, p), m)))
    case False{} False{}:
      ceil_div_mono_l(Nat.mul(k1, p), Nat.mul(k2, p), m, mul_le_l(k1, k2, p, hle))

def charge_raw_mono(+mem: MemoryModel, +k1: Nat, +k2: Nat, hle: {Nat.is_le(k1, k2) == True{} : Bool}) -> {Nat.is_le(charge_raw(mem, k1), charge_raw(mem, k2)) == True{} : Bool}:
  match mem:
    case MemFlat{f}:
      is_le_refl(f)
    case MemProportional{p, m}:
      match m:
        case 0n:
          is_le_refl(p)
        case 1n+mp:
          charge_prop_mono.go(p, mp, k1, k2, Nat.is_le(k1, 1n+mp), Nat.is_le(k2, 1n+mp), {==}, {==}, hle)
    case MemAffine{b, s}:
      add_le_l(Nat.mul(k1, s), Nat.mul(k2, s), b, mul_le_l(k1, k2, s, hle))

law charge_monotone:
  for +mem: MemoryModel
  for +floor_kib: Nat
  for +k1: Nat
  for +k2: Nat
  for h: {Nat.is_le(k1, k2) == True{} : Bool}
  {Nat.is_le(charge_at(mem, floor_kib, k1), charge_at(mem, floor_kib, k2)) == True{} : Bool}

def charge_monotone(mem, floor_kib, k1, k2, h):
  match k1 k2:
    case 0n k20:
      is_le_zero_l(charge_at(mem, floor_kib, k20))
    case 1n+a 0n:
      false_ne_true({Nat.is_le(charge_at(mem, floor_kib, 1n+a), 0n) == True{} : Bool}, h)
    case 1n+a 1n+b:
      max_mono_l(charge_raw(mem, 1n+a), charge_raw(mem, 1n+b), floor_kib, charge_raw_mono(mem, 1n+a, 1n+b, h))

# --- Pool Kernel Laws: tokens_fitting bounds, affordability & maximality ---

law fitting_zero_under_floor:
  for +mem: MemoryModel
  for +floor_kib: Nat
  for +most: Nat
  for +room_kib: Nat
  for h: {Nat.is_le(floor_kib, room_kib) == False{} : Bool}
  {tokens_fitting(mem, floor_kib, most, room_kib) == 0n : Nat}

def fitting_zero_under_floor(mem, floor_kib, most, room_kib, h):
  match most:
    case 0n:
      {==}
    case 1n+m:
      Equal.cong(Bool, Nat, b => fit_after_floor(mem, 1n+m, room_kib, b), Nat.is_le(floor_kib, room_kib), False{}, h)

def fit_flat_le_most.go(+most: Nat, b: Bool) -> {Nat.is_le(if_nat(b, most, 0n), most) == True{} : Bool}:
  match b:
    case True{}:
      is_le_refl(most)
    case False{}:
      is_le_zero_l(most)

def fit_flat_le_most(+f: Nat, +most: Nat, +room_kib: Nat) -> {Nat.is_le(fit_flat(f, most, room_kib), most) == True{} : Bool}:
  fit_flat_le_most.go(most, Nat.is_le(f, room_kib))

def fit_prop_pos_le_most.go(+p1: Nat, +m1: Nat, +most: Nat, +room_kib: Nat, b: Bool) -> {Nat.is_le(if_nat(b, min_nat(most, Nat.div(Nat.mul(room_kib, 1n+m1), 1n+p1)), 0n), most) == True{} : Bool}:
  match b:
    case True{}:
      min_le_l(most, Nat.div(Nat.mul(room_kib, 1n+m1), 1n+p1))
    case False{}:
      is_le_zero_l(most)

def fit_prop_le_most(+p: Nat, +m: Nat, +most: Nat, +room_kib: Nat) -> {Nat.is_le(fit_prop(p, m, most, room_kib), most) == True{} : Bool}:
  match p m:
    case 0n m0:
      is_le_refl(most)
    case 1n+p1 0n:
      fit_flat_le_most.go(most, Nat.is_le(1n+p1, room_kib))
    case 1n+p1 1n+m1:
      fit_prop_pos_le_most.go(p1, m1, most, room_kib, Nat.is_le(1n+p1, room_kib))

def fit_affine_le_most(ok_b: Bool, +s: Nat, +b: Nat, +most: Nat, +room_kib: Nat) -> {Nat.is_le(fit_affine_room(ok_b, s, b, most, room_kib), most) == True{} : Bool}:
  match ok_b s:
    case False{} s0:
      is_le_zero_l(most)
    case True{} 0n:
      is_le_refl(most)
    case True{} 1n+s1:
      min_le_l(most, Nat.div(Nat.sub(room_kib, b), 1n+s1))

def fit_mem_le_most(+mem: MemoryModel, +most: Nat, +room_kib: Nat) -> {Nat.is_le(fit_mem(mem, most, room_kib), most) == True{} : Bool}:
  match mem:
    case MemFlat{f}:
      fit_flat_le_most(f, most, room_kib)
    case MemProportional{p, m}:
      fit_prop_le_most(p, m, most, room_kib)
    case MemAffine{b, s}:
      fit_affine_le_most(Nat.is_le(b, room_kib), s, b, most, room_kib)

def fit_after_floor_le_most(+mem: MemoryModel, +most: Nat, +room_kib: Nat, ok_floor: Bool) -> {Nat.is_le(fit_after_floor(mem, most, room_kib, ok_floor), most) == True{} : Bool}:
  match ok_floor:
    case False{}:
      is_le_zero_l(most)
    case True{}:
      fit_mem_le_most(mem, most, room_kib)

law fitting_never_exceeds_most:
  for +mem: MemoryModel
  for +floor_kib: Nat
  for +most: Nat
  for +room_kib: Nat
  {Nat.is_le(tokens_fitting(mem, floor_kib, most, room_kib), most) == True{} : Bool}

def fitting_never_exceeds_most(mem, floor_kib, most, room_kib):
  match most:
    case 0n:
      {==}
    case 1n+m:
      fit_after_floor_le_most(mem, 1n+m, room_kib, Nat.is_le(floor_kib, room_kib))

# Affordability: `charge_at(mem, floor_kib, tokens_fitting(mem, floor_kib, most, room_kib)) <= room_kib`
def charge_if_raw_le(+mem: MemoryModel, +floor_kib: Nat, +k: Nat, +room_kib: Nat, hfl: {Nat.is_le(floor_kib, room_kib) == True{} : Bool}, hraw: {Nat.is_le(charge_raw(mem, k), room_kib) == True{} : Bool}) -> {Nat.is_le(charge_at(mem, floor_kib, k), room_kib) == True{} : Bool}:
  match k:
    case 0n:
      is_le_zero_l(room_kib)
    case 1n+kp:
      max_le_bound(charge_raw(mem, 1n+kp), floor_kib, room_kib, hraw, hfl)

def fit_flat_aff.go(+f: Nat, +floor_kib: Nat, +most: Nat, +room_kib: Nat, +ok: Bool, eok: {Nat.is_le(f, room_kib) == ok : Bool}, hfl: {Nat.is_le(floor_kib, room_kib) == True{} : Bool}) -> {Nat.is_le(charge_at(MemFlat{f}, floor_kib, if_nat(ok, most, 0n)), room_kib) == True{} : Bool}:
  match ok:
    case False{}:
      is_le_zero_l(room_kib)
    case True{}:
      charge_if_raw_le(MemFlat{f}, floor_kib, most, room_kib, hfl, eok)

def prop_scaled_aff.go(+p1: Nat, +m1: Nat, +k: Nat, +room_kib: Nat, +w: Bool, hp: {Nat.is_le(1n+p1, room_kib) == True{} : Bool}, hk: {Nat.is_le(k, Nat.div(Nat.mul(room_kib, 1n+m1), 1n+p1)) == True{} : Bool}) -> {Nat.is_le(charge_scaled(1n+p1, 1n+m1, k, w), room_kib) == True{} : Bool}:
  match w:
    case True{}:
      hp
    case False{}:
      ceil_div_le_of_mul_le(Nat.mul(k, 1n+p1), m1, room_kib, mul_le_of_le_div(k, Nat.mul(room_kib, 1n+m1), p1, hk))

def fit_prop_pos_aff.go(+p1: Nat, +m1: Nat, +floor_kib: Nat, +most: Nat, +room_kib: Nat, +ok: Bool, eok: {Nat.is_le(1n+p1, room_kib) == ok : Bool}, hfl: {Nat.is_le(floor_kib, room_kib) == True{} : Bool}) -> {Nat.is_le(charge_at(MemProportional{1n+p1, 1n+m1}, floor_kib, if_nat(ok, min_nat(most, Nat.div(Nat.mul(room_kib, 1n+m1), 1n+p1)), 0n)), room_kib) == True{} : Bool}:
  match ok:
    case False{}:
      is_le_zero_l(room_kib)
    case True{}:
      +k = min_nat(most, Nat.div(Nat.mul(room_kib, 1n+m1), 1n+p1))
      charge_if_raw_le(MemProportional{1n+p1, 1n+m1}, floor_kib, k, room_kib, hfl,
        prop_scaled_aff.go(p1, m1, k, room_kib, Nat.is_le(k, 1n+m1), eok, min_le_r(most, Nat.div(Nat.mul(room_kib, 1n+m1), 1n+p1))))

def fit_prop_zero_m_aff.go(+p1: Nat, +floor_kib: Nat, +most: Nat, +room_kib: Nat, +ok: Bool, eok: {Nat.is_le(1n+p1, room_kib) == ok : Bool}, hfl: {Nat.is_le(floor_kib, room_kib) == True{} : Bool}) -> {Nat.is_le(charge_at(MemProportional{1n+p1, 0n}, floor_kib, if_nat(ok, most, 0n)), room_kib) == True{} : Bool}:
  match ok:
    case False{}:
      is_le_zero_l(room_kib)
    case True{}:
      charge_if_raw_le(MemProportional{1n+p1, 0n}, floor_kib, most, room_kib, hfl, eok)

def fit_prop_zero_p_scaled(+mp: Nat, +k: Nat, +room_kib: Nat, w: Bool) -> {Nat.is_le(charge_scaled(0n, 1n+mp, k, w), room_kib) == True{} : Bool}:
  match w:
    case True{}:
      is_le_zero_l(room_kib)
    case False{}:
      # ceil_div(k * 0, 1+mp) == ceil_div(0, 1+mp) <= 0 <= room_kib
      +kz = mul_zero_r(k)
      +c0 = ceil_div_le_of_mul_le(Nat.mul(k, 0n), mp, 0n, Equal.cong(Nat, Bool, x => Nat.is_le(x, 0n), Nat.mul(k, 0n), 0n, kz))
      is_le_trans(ceil_div(Nat.mul(k, 0n), 1n+mp), 0n, room_kib, c0, is_le_zero_l(room_kib))

def fit_prop_zero_p_raw(+m: Nat, +k: Nat, +room_kib: Nat) -> {Nat.is_le(charge_proportional(0n, m, k), room_kib) == True{} : Bool}:
  match m:
    case 0n:
      is_le_zero_l(room_kib)
    case 1n+mp:
      fit_prop_zero_p_scaled(mp, k, room_kib, Nat.is_le(k, 1n+mp))

def fit_affine_aff.go(+ok_b: Bool, +s: Nat, +b: Nat, +floor_kib: Nat, +most: Nat, +room_kib: Nat, eok: {Nat.is_le(b, room_kib) == ok_b : Bool}, hfl: {Nat.is_le(floor_kib, room_kib) == True{} : Bool}) -> {Nat.is_le(charge_at(MemAffine{b, s}, floor_kib, fit_affine_room(ok_b, s, b, most, room_kib)), room_kib) == True{} : Bool}:
  match ok_b s:
    case False{} s0:
      is_le_zero_l(room_kib)
    case True{} 0n:
      +hraw = Equal.trans(Bool,
        Nat.is_le(Nat.add(b, Nat.mul(most, 0n)), room_kib),
        Nat.is_le(b, room_kib),
        True{},
        Equal.cong(Nat, Bool, x => Nat.is_le(x, room_kib), Nat.add(b, Nat.mul(most, 0n)), b,
          Equal.trans(Nat, Nat.add(b, Nat.mul(most, 0n)), Nat.add(b, 0n), b,
            Equal.cong(Nat, Nat, x => Nat.add(b, x), Nat.mul(most, 0n), 0n, mul_zero_r(most)),
            add_zero_r(b))),
        eok)
      charge_if_raw_le(MemAffine{b, 0n}, floor_kib, most, room_kib, hfl, hraw)
    case True{} 1n+s1:
      +k = min_nat(most, Nat.div(Nat.sub(room_kib, b), 1n+s1))
      +hks = mul_le_of_le_div(k, Nat.sub(room_kib, b), s1, min_le_r(most, Nat.div(Nat.sub(room_kib, b), 1n+s1)))
      +hraw = Equal.trans(Bool,
        Nat.is_le(Nat.add(b, Nat.mul(k, 1n+s1)), room_kib),
        Nat.is_le(Nat.add(b, Nat.mul(k, 1n+s1)), Nat.add(b, Nat.sub(room_kib, b))),
        True{},
        Equal.cong(Nat, Bool, x => Nat.is_le(Nat.add(b, Nat.mul(k, 1n+s1)), x), room_kib, Nat.add(b, Nat.sub(room_kib, b)), Equal.sym(Nat, Nat.add(b, Nat.sub(room_kib, b)), room_kib, add_sub_cancel(b, room_kib, eok))),
        add_le_l(Nat.mul(k, 1n+s1), Nat.sub(room_kib, b), b, hks))
      charge_if_raw_le(MemAffine{b, 1n+s1}, floor_kib, k, room_kib, hfl, hraw)

def fit_after_floor_aff.go(+ok_fl: Bool, +mem: MemoryModel, +floor_kib: Nat, +most: Nat, +room_kib: Nat, eok: {Nat.is_le(floor_kib, room_kib) == ok_fl : Bool}) -> {Nat.is_le(charge_at(mem, floor_kib, fit_after_floor(mem, most, room_kib, ok_fl)), room_kib) == True{} : Bool}:
  match ok_fl:
    case False{}:
      is_le_zero_l(room_kib)
    case True{}:
      match mem:
        case MemFlat{f}:
          fit_flat_aff.go(f, floor_kib, most, room_kib, Nat.is_le(f, room_kib), {==}, eok)
        case MemProportional{p, m}:
          match p m:
            case 0n m0:
              charge_if_raw_le(MemProportional{0n, m0}, floor_kib, most, room_kib, eok, fit_prop_zero_p_raw(m0, most, room_kib))
            case 1n+p1 0n:
              fit_prop_zero_m_aff.go(p1, floor_kib, most, room_kib, Nat.is_le(1n+p1, room_kib), {==}, eok)
            case 1n+p1 1n+m1:
              fit_prop_pos_aff.go(p1, m1, floor_kib, most, room_kib, Nat.is_le(1n+p1, room_kib), {==}, eok)
        case MemAffine{b, s}:
          fit_affine_aff.go(Nat.is_le(b, room_kib), s, b, floor_kib, most, room_kib, {==}, eok)

law fitting_affordable:
  for +mem: MemoryModel
  for +floor_kib: Nat
  for +most: Nat
  for +room_kib: Nat
  {Nat.is_le(charge_at(mem, floor_kib, tokens_fitting(mem, floor_kib, most, room_kib)), room_kib) == True{} : Bool}

def fitting_affordable(mem, floor_kib, most, room_kib):
  match most:
    case 0n:
      is_le_zero_l(room_kib)
    case 1n+m:
      fit_after_floor_aff.go(Nat.is_le(floor_kib, room_kib), mem, floor_kib, 1n+m, room_kib, {==})

# Maximality: if `k <= most` and `charge_at(mem, floor_kib, k) <= room_kib`, then `k <= tokens_fitting(mem, floor_kib, most, room_kib)`
def fit_flat_max.go(+f: Nat, +most: Nat, +room_kib: Nat, +k: Nat, +ok: Bool, eok: {Nat.is_le(f, room_kib) == ok : Bool}, hkm: {Nat.is_le(k, most) == True{} : Bool}, hf: {Nat.is_le(f, room_kib) == True{} : Bool}) -> {Nat.is_le(k, if_nat(ok, most, 0n)) == True{} : Bool}:
  match ok:
    case True{}:
      hkm
    case False{}:
      false_ne_true({Nat.is_le(k, 0n) == True{} : Bool}, Equal.trans(Bool, False{}, Nat.is_le(f, room_kib), True{}, Equal.sym(Bool, Nat.is_le(f, room_kib), False{}, eok), hf))

def prop_raw_implies_mul_le(+p1: Nat, +m1: Nat, +k: Nat, +room_kib: Nat, +w: Bool, ew: {Nat.is_le(k, 1n+m1) == w : Bool}, hraw: {Nat.is_le(charge_scaled(1n+p1, 1n+m1, k, w), room_kib) == True{} : Bool}) -> {Nat.is_le(Nat.mul(k, 1n+p1), Nat.mul(room_kib, 1n+m1)) == True{} : Bool}:
  match w:
    case True{}:
      # k <= 1+m1 and 1+p1 <= room_kib => k*(1+p1) <= (1+m1)*(1+p1) <= (1+m1)*room_kib == room_kib*(1+m1)
      +h1 = mul_le_l(k, 1n+m1, 1n+p1, ew)
      +h2 = mul_le_r(1n+m1, 1n+p1, room_kib, hraw)
      +h3 = is_le_trans(Nat.mul(k, 1n+p1), Nat.mul(1n+m1, 1n+p1), Nat.mul(1n+m1, room_kib), h1, h2)
      Equal.trans(Bool,
        Nat.is_le(Nat.mul(k, 1n+p1), Nat.mul(room_kib, 1n+m1)),
        Nat.is_le(Nat.mul(k, 1n+p1), Nat.mul(1n+m1, room_kib)),
        True{},
        Equal.cong(Nat, Bool, x => Nat.is_le(Nat.mul(k, 1n+p1), x), Nat.mul(room_kib, 1n+m1), Nat.mul(1n+m1, room_kib), mul_comm(room_kib, 1n+m1)),
        h3)
    case False{}:
      mul_le_of_ceil_div_le(Nat.mul(k, 1n+p1), m1, room_kib, hraw)

def prop_raw_implies_p_le(+p1: Nat, +m1: Nat, +kp: Nat, +room_kib: Nat, hraw: {Nat.is_le(charge_proportional(1n+p1, 1n+m1, 1n+kp), room_kib) == True{} : Bool}) -> {Nat.is_le(1n+p1, room_kib) == True{} : Bool}:
  +e1 = Equal.cong(Bool, Nat, b => charge_scaled(1n+p1, 1n+m1, 1n, b), Nat.is_le(0n, m1), True{}, is_le_zero_l(m1))
  +hm = charge_raw_mono(MemProportional{1n+p1, 1n+m1}, 1n, 1n+kp, is_le_zero_l(kp))
  +hp = Equal.trans(Bool,
    Nat.is_le(1n+p1, charge_proportional(1n+p1, 1n+m1, 1n+kp)),
    Nat.is_le(charge_proportional(1n+p1, 1n+m1, 1n), charge_proportional(1n+p1, 1n+m1, 1n+kp)),
    True{},
    Equal.cong(Nat, Bool, x => Nat.is_le(x, charge_proportional(1n+p1, 1n+m1, 1n+kp)), 1n+p1, charge_proportional(1n+p1, 1n+m1, 1n), Equal.sym(Nat, charge_proportional(1n+p1, 1n+m1, 1n), 1n+p1, e1)),
    hm)
  is_le_trans(1n+p1, charge_proportional(1n+p1, 1n+m1, 1n+kp), room_kib, hp, hraw)

def fit_prop_pos_max.go(+p1: Nat, +m1: Nat, +most: Nat, +room_kib: Nat, +kp: Nat, +ok: Bool, eok: {Nat.is_le(1n+p1, room_kib) == ok : Bool}, hkm: {Nat.is_le(1n+kp, most) == True{} : Bool}, hraw: {Nat.is_le(charge_proportional(1n+p1, 1n+m1, 1n+kp), room_kib) == True{} : Bool}) -> {Nat.is_le(1n+kp, if_nat(ok, min_nat(most, Nat.div(Nat.mul(room_kib, 1n+m1), 1n+p1)), 0n)) == True{} : Bool}:
  match ok:
    case False{}:
      false_ne_true({Nat.is_le(1n+kp, 0n) == True{} : Bool}, Equal.trans(Bool, False{}, Nat.is_le(1n+p1, room_kib), True{}, Equal.sym(Bool, Nat.is_le(1n+p1, room_kib), False{}, eok), prop_raw_implies_p_le(p1, m1, kp, room_kib, hraw)))
    case True{}:
      min_ge_both(most, Nat.div(Nat.mul(room_kib, 1n+m1), 1n+p1), 1n+kp, hkm,
        le_div_of_mul_le(1n+kp, Nat.mul(room_kib, 1n+m1), p1, prop_raw_implies_mul_le(p1, m1, 1n+kp, room_kib, Nat.is_le(1n+kp, 1n+m1), {==}, hraw)))

def fit_affine_max.go(+ok_b: Bool, +s: Nat, +b: Nat, +most: Nat, +room_kib: Nat, +k: Nat, eok: {Nat.is_le(b, room_kib) == ok_b : Bool}, hkm: {Nat.is_le(k, most) == True{} : Bool}, hraw: {Nat.is_le(Nat.add(b, Nat.mul(k, s)), room_kib) == True{} : Bool}) -> {Nat.is_le(k, fit_affine_room(ok_b, s, b, most, room_kib)) == True{} : Bool}:
  match ok_b s:
    case False{} s0:
      +hb = is_le_trans(b, Nat.add(b, Nat.mul(k, s0)), room_kib, le_add_r(b, Nat.mul(k, s0)), hraw)
      false_ne_true({Nat.is_le(k, 0n) == True{} : Bool}, Equal.trans(Bool, False{}, Nat.is_le(b, room_kib), True{}, Equal.sym(Bool, Nat.is_le(b, room_kib), False{}, eok), hb))
    case True{} 0n:
      hkm
    case True{} 1n+s1:
      min_ge_both(most, Nat.div(Nat.sub(room_kib, b), 1n+s1), k, hkm,
        le_div_of_mul_le(k, Nat.sub(room_kib, b), s1, sub_le_from_add_le(Nat.mul(k, 1n+s1), b, room_kib, hraw)))

def fit_mem_max(+mem: MemoryModel, +most: Nat, +room_kib: Nat, +kp: Nat, hkm: {Nat.is_le(1n+kp, most) == True{} : Bool}, hraw: {Nat.is_le(charge_raw(mem, 1n+kp), room_kib) == True{} : Bool}) -> {Nat.is_le(1n+kp, fit_mem(mem, most, room_kib)) == True{} : Bool}:
  match mem:
    case MemFlat{f}:
      fit_flat_max.go(f, most, room_kib, 1n+kp, Nat.is_le(f, room_kib), {==}, hkm, hraw)
    case MemProportional{p, m}:
      match p m:
        case 0n m0:
          hkm
        case 1n+p1 0n:
          fit_flat_max.go(1n+p1, most, room_kib, 1n+kp, Nat.is_le(1n+p1, room_kib), {==}, hkm, hraw)
        case 1n+p1 1n+m1:
          fit_prop_pos_max.go(p1, m1, most, room_kib, kp, Nat.is_le(1n+p1, room_kib), {==}, hkm, hraw)
    case MemAffine{b, s}:
      fit_affine_max.go(Nat.is_le(b, room_kib), s, b, most, room_kib, 1n+kp, {==}, hkm, hraw)

def fit_after_floor_max.go(+ok_fl: Bool, +mem: MemoryModel, +floor_kib: Nat, +most: Nat, +room_kib: Nat, +kp: Nat, eok: {Nat.is_le(floor_kib, room_kib) == ok_fl : Bool}, hkm: {Nat.is_le(1n+kp, most) == True{} : Bool}, hchg: {Nat.is_le(max_nat(charge_raw(mem, 1n+kp), floor_kib), room_kib) == True{} : Bool}) -> {Nat.is_le(1n+kp, fit_after_floor(mem, most, room_kib, ok_fl)) == True{} : Bool}:
  match ok_fl:
    case False{}:
      +hfl = is_le_trans(floor_kib, max_nat(charge_raw(mem, 1n+kp), floor_kib), room_kib, max_ge_r(charge_raw(mem, 1n+kp), floor_kib), hchg)
      false_ne_true({Nat.is_le(1n+kp, 0n) == True{} : Bool}, Equal.trans(Bool, False{}, Nat.is_le(floor_kib, room_kib), True{}, Equal.sym(Bool, Nat.is_le(floor_kib, room_kib), False{}, eok), hfl))
    case True{}:
      +hraw = is_le_trans(charge_raw(mem, 1n+kp), max_nat(charge_raw(mem, 1n+kp), floor_kib), room_kib, max_ge_l(charge_raw(mem, 1n+kp), floor_kib), hchg)
      fit_mem_max(mem, most, room_kib, kp, hkm, hraw)

law fitting_maximal:
  for +mem: MemoryModel
  for +floor_kib: Nat
  for +most: Nat
  for +room_kib: Nat
  for +k: Nat
  for hkm: {Nat.is_le(k, most) == True{} : Bool}
  for hchg: {Nat.is_le(charge_at(mem, floor_kib, k), room_kib) == True{} : Bool}
  {Nat.is_le(k, tokens_fitting(mem, floor_kib, most, room_kib)) == True{} : Bool}

def fitting_maximal(mem, floor_kib, most, room_kib, k, hkm, hchg):
  match most k:
    case m0 0n:
      is_le_zero_l(tokens_fitting(mem, floor_kib, m0, room_kib))
    case 0n 1n+kp:
      false_ne_true({Nat.is_le(1n+kp, 0n) == True{} : Bool}, hkm)
    case 1n+mp 1n+kp:
      fit_after_floor_max.go(Nat.is_le(floor_kib, room_kib), mem, floor_kib, 1n+mp, room_kib, kp, {==}, hkm, hchg)

# --- Pool Kernel Laws: admit_queue conservation (CPU & RAM), locks, alone, oversize ---

def sum_granted(gs: +List<Grant>) -> Nat:
  match gs:
    case Nil{}:
      0n
    case Con{Grant{id, tokens, charge_kib, oversized, ls}, t}:
      Nat.add(tokens, sum_granted(t))

def sum_charged(gs: +List<Grant>) -> Nat:
  match gs:
    case Nil{}:
      0n
    case Con{Grant{id, tokens, charge_kib, oversized, ls}, t}:
      Nat.add(charge_kib, sum_charged(t))

def step_tokens(st: Step) -> Nat:
  match st:
    case Stop{reason}:
      0n
    case Skip{reason, is_lend}:
      0n
    case Take{Grant{id, toks, chg, ov, ls}, stop_after, sr}:
      toks

def step_charge(st: Step) -> Nat:
  match st:
    case Stop{reason}:
      0n
    case Skip{reason, is_lend}:
      0n
    case Take{Grant{id, toks, chg, ov, ls}, stop_after, sr}:
      chg

def decide_tokens_le_most(+mem: MemoryModel, +floor_kib: Nat, +most: Nat, +room_kib: Nat, +has_mem: Bool, +oversized: Bool)
  -> {Nat.is_le(decide_tokens(mem, floor_kib, 1n+most, room_kib, has_mem, oversized), 1n+most) == True{} : Bool}:
  match has_mem:
    case False{}:
      is_le_refl(1n+most)
    case True{}:
      match oversized:
        case True{}:
          is_le_zero_l(most)
        case False{}:
          fitting_never_exceeds_most(mem, floor_kib, 1n+most, room_kib)

def step_with_cpu_le(+id: Nat, +mem: MemoryModel, +floor_kib: Nat, +locks: +List<Nat>, +alone: Bool, +has_mem: Bool, +oversized: Bool, +room_kib: Nat, +most: Nat)
  -> {Nat.is_le(step_tokens(step_with_cpu(id, mem, floor_kib, locks, alone, has_mem, oversized, room_kib, most)), most) == True{} : Bool}:
  match most:
    case 0n:
      {==}
    case 1n+m:
      decide_tokens_le_most(mem, floor_kib, m, room_kib, has_mem, oversized)

def step_with_mem_le_bound(+id: Nat, +want: Nat, +mem: MemoryModel, +floor_kib: Nat, +locks: +List<Nat>, +alone: Bool, +free: Nat, +has_mem: Bool, +oversized: Bool, +room_kib: Nat, +mem_blocked: Bool, +bound: Nat,
  le_mb: {Nat.is_le(min_nat(want, free), bound) == True{} : Bool})
  -> {Nat.is_le(step_tokens(step_with_mem(id, want, mem, floor_kib, locks, alone, free, has_mem, oversized, room_kib, mem_blocked)), bound) == True{} : Bool}:
  match mem_blocked:
    case True{}:
      is_le_zero_l(bound)
    case False{}:
      is_le_trans(
        step_tokens(step_with_cpu(id, mem, floor_kib, locks, alone, has_mem, oversized, room_kib, min_nat(want, free))),
        min_nat(want, free),
        bound,
        step_with_cpu_le(id, mem, floor_kib, locks, alone, has_mem, oversized, room_kib, min_nat(want, free)),
        le_mb)

def step_with_settle_le_bound(+id: Nat, +want: Nat, +mem: MemoryModel, +floor_kib: Nat, +locks: +List<Nat>, +alone: Bool, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +holders: Nat, +settle_blocked: Bool, +bound: Nat,
  le_mb: {Nat.is_le(min_nat(want, free), bound) == True{} : Bool})
  -> {Nat.is_le(step_tokens(step_with_settle(id, want, mem, floor_kib, locks, alone, free, has_mem, cap_kib, held_kib, holders, settle_blocked)), bound) == True{} : Bool}:
  match settle_blocked:
    case True{}:
      is_le_zero_l(bound)
    case False{}:
      +min_kib = charge_at(mem, floor_kib, 1n)
      +oversized = Bool.and(has_mem, Nat.is_gt(min_kib, cap_kib))
      +room_kib = Nat.sub(cap_kib, held_kib)
      +mem_blocked = Bool.and(
        has_mem,
        Bool.and(
          Nat.is_gt(Nat.add(min_kib, held_kib), cap_kib),
          Bool.not(Bool.and(oversized, Bool.and(Nat.is_eq(holders, 0n), Nat.is_eq(held_kib, 0n)))),
        ),
      )
      step_with_mem_le_bound(id, want, mem, floor_kib, locks, alone, free, has_mem, oversized, room_kib, mem_blocked, bound, le_mb)

def step_with_lock_le_bound(+id: Nat, +want: Nat, +mem: MemoryModel, +floor_kib: Nat, +locks: +List<Nat>, +alone: Bool, +lend: Bool, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +holders: Nat, +lendable: Bool, +lock_ok: Bool, +bound: Nat,
  le_mb: {Nat.is_le(min_nat(want, free), bound) == True{} : Bool})
  -> {Nat.is_le(step_tokens(step_with_lock(id, want, mem, floor_kib, locks, alone, lend, free, has_mem, cap_kib, held_kib, holders, lendable, lock_ok)), bound) == True{} : Bool}:
  match lock_ok:
    case False{}:
      is_le_zero_l(bound)
    case True{}:
      step_with_settle_le_bound(id, want, mem, floor_kib, locks, alone, free, has_mem, cap_kib, held_kib, holders, Bool.and(lend, Bool.not(lendable)), bound, le_mb)

def step_with_alone_le_bound(+id: Nat, +want: Nat, +mem: MemoryModel, +floor_kib: Nat, +locks: +List<Nat>, +alone: Bool, +lend: Bool, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +holders: Nat, +active_locks: +List<Nat>, +lendable: Bool, +alone_blocked: Bool, +bound: Nat,
  le_mb: {Nat.is_le(min_nat(want, free), bound) == True{} : Bool})
  -> {Nat.is_le(step_tokens(step_with_alone(id, want, mem, floor_kib, locks, alone, lend, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, alone_blocked)), bound) == True{} : Bool}:
  match alone_blocked:
    case True{}:
      is_le_zero_l(bound)
    case False{}:
      step_with_lock_le_bound(id, want, mem, floor_kib, locks, alone, lend, free, has_mem, cap_kib, held_kib, holders, lendable, locks_disjoint(locks, active_locks), bound, le_mb)

def admit_step_le_free(+req: Ask, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +holders: Nat, +active_locks: +List<Nat>, +lendable: Bool)
  -> {Nat.is_le(step_tokens(admit_step(req, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable)), free) == True{} : Bool}:
  match req:
    case Ask{id, want, mem, fl, ls, alone, gated, lend, left}:
      step_with_alone_le_bound(id, want, mem, fl, ls, alone, lend, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, Bool.and(alone, Nat.is_gt(holders, 0n)), free, min_le_r(want, free))

def ar_cons_conserved(+id: Nat, +toks: Nat, +ch: Nat, +ov: Bool, +rls: +List<Nat>, +r: AdmitResult, +free: Nat,
  +le_tf: {Nat.is_le(toks, free) == True{} : Bool},
  ih: {Nat.add(sum_granted(ar_grants(r)), ar_free(r)) == Nat.sub(free, toks) : Nat})
  -> {Nat.add(sum_granted(ar_grants(ar_cons(Grant{id, toks, ch, ov, rls}, r))), ar_free(ar_cons(Grant{id, toks, ch, ov, rls}, r))) == free : Nat}:
  match r:
    case AdmitResult{gs, w, nc, rf, hm}:
      Equal.trans(Nat,
        Nat.add(Nat.add(toks, sum_granted(gs)), rf),
        Nat.add(toks, Nat.add(sum_granted(gs), rf)),
        free,
        add_assoc(toks, sum_granted(gs), rf),
        Equal.trans(Nat,
          Nat.add(toks, Nat.add(sum_granted(gs), rf)),
          Nat.add(toks, Nat.sub(free, toks)),
          free,
          Equal.cong(Nat, Nat, x => Nat.add(toks, x), Nat.add(sum_granted(gs), rf), Nat.sub(free, toks), ih),
          add_sub_cancel(toks, free, le_tf)))

def admit_after_conserved(
  +rest: +List<Ask>,
  +st: Step,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
  +allow_backfill: Bool,
  +wait_acc: WaitReason,
  +le_sf: {Nat.is_le(step_tokens(st), free) == True{} : Bool},
) -> {Nat.add(sum_granted(ar_grants(admit_after(rest, st, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill, wait_acc))), ar_free(admit_after(rest, st, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill, wait_acc))) == free : Nat}:
  match rest:
    case Nil{}:
      match st:
        case Stop{reason}:
          {==}
        case Skip{reason, is_lend}:
          {==}
        case Take{Grant{id, toks, chg, ov, rls}, stop_after, sr}:
          Equal.trans(Nat,
            Nat.add(Nat.add(toks, 0n), Nat.sub(free, toks)),
            Nat.add(toks, Nat.sub(free, toks)),
            free,
            Equal.cong(Nat, Nat, x => Nat.add(x, Nat.sub(free, toks)), Nat.add(toks, 0n), toks, add_zero_r(toks)),
            add_sub_cancel(toks, free, le_sf))
    case Con{next_req, next_rest}:
      match st:
        case Skip{reason, is_lend}:
          admit_after_conserved(
            next_rest,
            admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, Bool.and(lendable, is_lend)),
            free,
            has_mem,
            cap_kib,
            held_kib,
            holders,
            active_locks,
            Bool.and(lendable, is_lend),
            allow_backfill,
            first_wait(wait_acc, reason),
            admit_step_le_free(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, Bool.and(lendable, is_lend)))
        case Stop{reason}:
          match reason allow_backfill:
            case WaitMemory{} True{}:
              admit_after_conserved(
                next_rest,
                admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, False{}),
                free,
                has_mem,
                cap_kib,
                held_kib,
                holders,
                active_locks,
                False{},
                True{},
                first_wait(wait_acc, WaitMemory{}),
                admit_step_le_free(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, False{}))
            case WaitMemory{} False{}:
              {==}
            case WaitNone{} bf0:
              {==}
            case WaitCpu{} bf0:
              {==}
            case WaitAlone{} bf0:
              {==}
            case WaitSettle{} bf0:
              {==}
            case WaitLock{} bf0:
              {==}
        case Take{Grant{id, toks, chg, ov, rls}, stop_after, sr}:
          match stop_after:
            case True{}:
              Equal.trans(Nat,
                Nat.add(Nat.add(toks, 0n), Nat.sub(free, toks)),
                Nat.add(toks, Nat.sub(free, toks)),
                free,
                Equal.cong(Nat, Nat, x => Nat.add(x, Nat.sub(free, toks)), Nat.add(toks, 0n), toks, add_zero_r(toks)),
                add_sub_cancel(toks, free, le_sf))
            case False{}:
              ar_cons_conserved(
                id,
                toks,
                chg,
                ov,
                rls,
                admit_after(
                  next_rest,
                  admit_step(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), locks_union(rls, active_locks), lendable),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
                  locks_union(rls, active_locks),
                  lendable,
                  allow_backfill,
                  wait_acc),
                free,
                le_sf,
                admit_after_conserved(
                  next_rest,
                  admit_step(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), locks_union(rls, active_locks), lendable),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
                  locks_union(rls, active_locks),
                  lendable,
                  allow_backfill,
                  wait_acc,
                  admit_step_le_free(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), locks_union(rls, active_locks), lendable)))

def admit_loop_conserved(
  +queue: +List<Ask>,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
  +allow_backfill: Bool,
) -> {Nat.add(sum_granted(ar_grants(admit_loop(queue, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill))), ar_free(admit_loop(queue, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill))) == free : Nat}:
  match queue:
    case Nil{}:
      {==}
    case Con{req, rest}:
      admit_after_conserved(
        rest,
        admit_step(req, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable),
        free,
        has_mem,
        cap_kib,
        held_kib,
        holders,
        active_locks,
        lendable,
        allow_backfill,
        WaitNone{},
        admit_step_le_free(req, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable))

def admit_when_alone_conserved(+q: +List<Ask>, +free: Nat, +held_kib: Nat) -> {Nat.add(sum_granted(ar_grants(admit_when_alone(q, free, held_kib))), ar_free(admit_when_alone(q, free, held_kib))) == free : Nat}:
  match q:
    case Nil{}:
      {==}
    case Con{h, t}:
      {==}

law admit_conserves_tokens:
  for +q: +List<Ask>
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +holders: Nat
  for +alone_held: Bool
  for +held_locks: +List<Nat>
  for +lendable: Bool
  for +allow_backfill: Bool
  {Nat.add(sum_granted(ar_grants(admit_queue(q, free, has_mem, cap_kib, held_kib, holders, alone_held, held_locks, lendable, allow_backfill))), ar_free(admit_queue(q, free, has_mem, cap_kib, held_kib, holders, alone_held, held_locks, lendable, allow_backfill))) == free : Nat}

def admit_conserves_tokens(q, free, has_mem, cap_kib, held_kib, holders, alone_held, held_locks, lendable, allow_backfill):
  match alone_held:
    case True{}:
      admit_when_alone_conserved(q, free, held_kib)
    case False{}:
      admit_loop_conserved(q, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable, allow_backfill)

# RAM conservation: `held_kib + sum_charged(grants) == ar_held(result)`
def ar_cons_mem_conserved(+id: Nat, +toks: Nat, +chg: Nat, +ov: Bool, +rls: +List<Nat>, +r: AdmitResult, +held_kib: Nat,
  ih: {Nat.add(Nat.add(held_kib, chg), sum_charged(ar_grants(r))) == ar_held(r) : Nat})
  -> {Nat.add(held_kib, sum_charged(ar_grants(ar_cons(Grant{id, toks, chg, ov, rls}, r)))) == ar_held(ar_cons(Grant{id, toks, chg, ov, rls}, r)) : Nat}:
  match r:
    case AdmitResult{gs, w, nc, rf, hm}:
      Equal.trans(Nat,
        Nat.add(held_kib, Nat.add(chg, sum_charged(gs))),
        Nat.add(Nat.add(held_kib, chg), sum_charged(gs)),
        hm,
        Equal.sym(Nat, Nat.add(Nat.add(held_kib, chg), sum_charged(gs)), Nat.add(held_kib, Nat.add(chg, sum_charged(gs))), add_assoc(held_kib, chg, sum_charged(gs))),
        ih)

def admit_after_mem_conserved(
  +rest: +List<Ask>,
  +st: Step,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
  +allow_backfill: Bool,
  +wait_acc: WaitReason,
) -> {Nat.add(held_kib, sum_charged(ar_grants(admit_after(rest, st, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill, wait_acc)))) == ar_held(admit_after(rest, st, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill, wait_acc)) : Nat}:
  match rest:
    case Nil{}:
      match st:
        case Stop{reason}:
          add_zero_r(held_kib)
        case Skip{reason, is_lend}:
          add_zero_r(held_kib)
        case Take{Grant{id, toks, chg, ov, rls}, stop_after, sr}:
          Equal.cong(Nat, Nat, x => Nat.add(held_kib, x), Nat.add(chg, 0n), chg, add_zero_r(chg))
    case Con{next_req, next_rest}:
      match st:
        case Skip{reason, is_lend}:
          admit_after_mem_conserved(next_rest, admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, Bool.and(lendable, is_lend)), free, has_mem, cap_kib, held_kib, holders, active_locks, Bool.and(lendable, is_lend), allow_backfill, first_wait(wait_acc, reason))
        case Stop{reason}:
          match reason allow_backfill:
            case WaitMemory{} True{}:
              admit_after_mem_conserved(next_rest, admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, False{}), free, has_mem, cap_kib, held_kib, holders, active_locks, False{}, True{}, first_wait(wait_acc, WaitMemory{}))
            case WaitMemory{} False{}:
              add_zero_r(held_kib)
            case WaitNone{} bf0:
              add_zero_r(held_kib)
            case WaitCpu{} bf0:
              add_zero_r(held_kib)
            case WaitAlone{} bf0:
              add_zero_r(held_kib)
            case WaitSettle{} bf0:
              add_zero_r(held_kib)
            case WaitLock{} bf0:
              add_zero_r(held_kib)
        case Take{Grant{id, toks, chg, ov, rls}, stop_after, sr}:
          match stop_after:
            case True{}:
              Equal.cong(Nat, Nat, x => Nat.add(held_kib, x), Nat.add(chg, 0n), chg, add_zero_r(chg))
            case False{}:
              ar_cons_mem_conserved(
                id,
                toks,
                chg,
                ov,
                rls,
                admit_after(
                  next_rest,
                  admit_step(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), locks_union(rls, active_locks), lendable),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
                  locks_union(rls, active_locks),
                  lendable,
                  allow_backfill,
                  wait_acc),
                held_kib,
                admit_after_mem_conserved(
                  next_rest,
                  admit_step(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), locks_union(rls, active_locks), lendable),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
                  locks_union(rls, active_locks),
                  lendable,
                  allow_backfill,
                  wait_acc))

def admit_loop_mem_conserved(
  +queue: +List<Ask>,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
  +allow_backfill: Bool,
) -> {Nat.add(held_kib, sum_charged(ar_grants(admit_loop(queue, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill)))) == ar_held(admit_loop(queue, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill)) : Nat}:
  match queue:
    case Nil{}:
      add_zero_r(held_kib)
    case Con{req, rest}:
      admit_after_mem_conserved(rest, admit_step(req, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable), free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill, WaitNone{})

def admit_when_alone_mem_conserved(+q: +List<Ask>, +free: Nat, +held_kib: Nat) -> {Nat.add(held_kib, sum_charged(ar_grants(admit_when_alone(q, free, held_kib)))) == ar_held(admit_when_alone(q, free, held_kib)) : Nat}:
  match q:
    case Nil{}:
      add_zero_r(held_kib)
    case Con{h, t}:
      add_zero_r(held_kib)

law admit_conserves_memory:
  for +q: +List<Ask>
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +holders: Nat
  for +alone_held: Bool
  for +held_locks: +List<Nat>
  for +lendable: Bool
  for +allow_backfill: Bool
  {Nat.add(held_kib, sum_charged(ar_grants(admit_queue(q, free, has_mem, cap_kib, held_kib, holders, alone_held, held_locks, lendable, allow_backfill)))) == ar_held(admit_queue(q, free, has_mem, cap_kib, held_kib, holders, alone_held, held_locks, lendable, allow_backfill)) : Nat}

def admit_conserves_memory(q, free, has_mem, cap_kib, held_kib, holders, alone_held, held_locks, lendable, allow_backfill):
  match alone_held:
    case True{}:
      admit_when_alone_mem_conserved(q, free, held_kib)
    case False{}:
      admit_loop_mem_conserved(q, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable, allow_backfill)

law admit_blocks_when_alone_held:
  for +q: +List<Ask>
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +holders: Nat
  for +held_locks: +List<Nat>
  for +lendable: Bool
  for +allow_backfill: Bool
  {ar_grants(admit_queue(q, free, has_mem, cap_kib, held_kib, holders, True{}, held_locks, lendable, allow_backfill)) == [] : +List<Grant>}

def admit_blocks_when_alone_held(q, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable, allow_backfill):
  match q:
    case Nil{}:
      {==}
    case Con{h, t}:
      {==}

law admit_alone_head_blocks_backfill:
  for +id: Nat
  for +want: Nat
  for +mem: MemoryModel
  for +fl: Nat
  for +ls: +List<Nat>
  for +gated: Bool
  for +lend: Bool
  for +left: Nat
  for +rest: +List<Ask>
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +hp: Nat
  for +held_locks: +List<Nat>
  for +lendable: Bool
  for +allow_backfill: Bool
  {ar_grants(admit_queue(Ask{id, want, mem, fl, ls, True{}, gated, lend, left} <> rest, free, has_mem, cap_kib, held_kib, 1n+hp, False{}, held_locks, lendable, allow_backfill)) == [] : +List<Grant>}

def admit_alone_head_blocks_backfill(id, want, mem, fl, ls, gated, lend, left, rest, free, has_mem, cap_kib, held_kib, hp, held_locks, lendable, allow_backfill):
  match rest allow_backfill:
    case Nil{} bf0:
      {==}
    case Con{nr, nrest} False{}:
      {==}
    case Con{nr, nrest} True{}:
      {==}

# Lock-set exclusivity laws:
# 1) A single waiter whose lock_set intersects active_locks is never granted (0 CPU, 0 RAM).
law admit_step_blocks_conflicting_lock:
  for +id: Nat
  for +want: Nat
  for +mem: MemoryModel
  for +fl: Nat
  for +ls: +List<Nat>
  for +gated: Bool
  for +lend: Bool
  for +left: Nat
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +holders: Nat
  for +active_locks: +List<Nat>
  for +lendable: Bool
  for hconflict: {locks_disjoint(ls, active_locks) == False{} : Bool}
  {admit_step(Ask{id, want, mem, fl, ls, False{}, gated, lend, left}, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable) == Skip{WaitLock{}, lend} : Step}

def admit_step_blocks_conflicting_lock(id, want, mem, fl, ls, gated, lend, left, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, hconflict):
  Equal.cong(Bool, Step, b => step_with_lock(id, want, mem, fl, ls, False{}, lend, free, has_mem, cap_kib, held_kib, holders, lendable, b), locks_disjoint(ls, active_locks), False{}, hconflict)

# 2) Batch lock disjointness: every grant in a batch has locks disjoint from `held_locks`
#    and pairwise disjoint from every earlier grant in the same admission batch.
def step_locks_ok(st: Step, +active_locks: +List<Nat>) -> Bool:
  match st:
    case Stop{reason}:
      True{}
    case Skip{reason, is_lend}:
      True{}
    case Take{Grant{id, toks, chg, ov, ls}, sa, sr}:
      locks_disjoint(ls, active_locks)

def step_with_cpu_disjoint(+id: Nat, +mem: MemoryModel, +fl: Nat, +ls: +List<Nat>, +alone: Bool, +has_mem: Bool, +ov: Bool, +rk: Nat, +most: Nat, +active_locks: +List<Nat>, hok: {locks_disjoint(ls, active_locks) == True{} : Bool}) -> {step_locks_ok(step_with_cpu(id, mem, fl, ls, alone, has_mem, ov, rk, most), active_locks) == True{} : Bool}:
  match most:
    case 0n:
      {==}
    case 1n+m:
      hok

def step_with_mem_disjoint(+id: Nat, +want: Nat, +mem: MemoryModel, +fl: Nat, +ls: +List<Nat>, +alone: Bool, +free: Nat, +has_mem: Bool, +ov: Bool, +rk: Nat, +active_locks: +List<Nat>, +mb: Bool, hok: {locks_disjoint(ls, active_locks) == True{} : Bool}) -> {step_locks_ok(step_with_mem(id, want, mem, fl, ls, alone, free, has_mem, ov, rk, mb), active_locks) == True{} : Bool}:
  match mb:
    case True{}:
      {==}
    case False{}:
      step_with_cpu_disjoint(id, mem, fl, ls, alone, has_mem, ov, rk, min_nat(want, free), active_locks, hok)

def step_with_settle_disjoint(+id: Nat, +want: Nat, +mem: MemoryModel, +fl: Nat, +ls: +List<Nat>, +alone: Bool, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +holders: Nat, +active_locks: +List<Nat>, +sb: Bool, hok: {locks_disjoint(ls, active_locks) == True{} : Bool}) -> {step_locks_ok(step_with_settle(id, want, mem, fl, ls, alone, free, has_mem, cap_kib, held_kib, holders, sb), active_locks) == True{} : Bool}:
  match sb:
    case True{}:
      {==}
    case False{}:
      +min_kib = charge_at(mem, fl, 1n)
      +ov = Bool.and(has_mem, Nat.is_gt(min_kib, cap_kib))
      +mb = Bool.and(has_mem, Bool.and(Nat.is_gt(Nat.add(min_kib, held_kib), cap_kib), Bool.not(Bool.and(ov, Bool.and(Nat.is_eq(holders, 0n), Nat.is_eq(held_kib, 0n))))))
      step_with_mem_disjoint(id, want, mem, fl, ls, alone, free, has_mem, ov, Nat.sub(cap_kib, held_kib), active_locks, mb, hok)

def step_with_lock_disjoint(+id: Nat, +want: Nat, +mem: MemoryModel, +fl: Nat, +ls: +List<Nat>, +alone: Bool, +lend: Bool, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +holders: Nat, +active_locks: +List<Nat>, +lendable: Bool, +ok: Bool, eok: {locks_disjoint(ls, active_locks) == ok : Bool}) -> {step_locks_ok(step_with_lock(id, want, mem, fl, ls, alone, lend, free, has_mem, cap_kib, held_kib, holders, lendable, ok), active_locks) == True{} : Bool}:
  match ok:
    case False{}:
      {==}
    case True{}:
      step_with_settle_disjoint(id, want, mem, fl, ls, alone, free, has_mem, cap_kib, held_kib, holders, active_locks, Bool.and(lend, Bool.not(lendable)), eok)

def step_with_alone_disjoint(+id: Nat, +want: Nat, +mem: MemoryModel, +fl: Nat, +ls: +List<Nat>, +alone: Bool, +lend: Bool, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +holders: Nat, +active_locks: +List<Nat>, +lendable: Bool, +ab: Bool) -> {step_locks_ok(step_with_alone(id, want, mem, fl, ls, alone, lend, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, ab), active_locks) == True{} : Bool}:
  match ab:
    case True{}:
      {==}
    case False{}:
      step_with_lock_disjoint(id, want, mem, fl, ls, alone, lend, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, locks_disjoint(ls, active_locks), {==})

law admit_step_locks_disjoint:
  for +req: Ask
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +holders: Nat
  for +active_locks: +List<Nat>
  for +lendable: Bool
  {step_locks_ok(admit_step(req, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable), active_locks) == True{} : Bool}

def admit_step_locks_disjoint(req, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable):
  match req:
    case Ask{id, want, mem, fl, ls, alone, gated, lend, left}:
      step_with_alone_disjoint(id, want, mem, fl, ls, alone, lend, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, Bool.and(alone, Nat.is_gt(holders, 0n)))

def batch_locks_disjoint(gs: +List<Grant>, +active_locks: +List<Nat>) -> Bool:
  match gs:
    case Nil{}:
      True{}
    case Con{Grant{id, toks, chg, ov, +ls}, rest}:
      Bool.and(locks_disjoint(ls, active_locks), batch_locks_disjoint(rest, locks_union(ls, active_locks)))

def ar_cons_locks_disjoint(
  +id: Nat,
  +toks: Nat,
  +chg: Nat,
  +ov: Bool,
  +ls: +List<Nat>,
  +r: AdmitResult,
  +active_locks: +List<Nat>,
  hhead: {locks_disjoint(ls, active_locks) == True{} : Bool},
  htail: {batch_locks_disjoint(ar_grants(r), locks_union(ls, active_locks)) == True{} : Bool},
) -> {batch_locks_disjoint(ar_grants(ar_cons(Grant{id, toks, chg, ov, ls}, r)), active_locks) == True{} : Bool}:
  match r:
    case AdmitResult{gs, w, nc, rf, hm}:
      Equal.trans(
        Bool,
        Bool.and(locks_disjoint(ls, active_locks), batch_locks_disjoint(gs, locks_union(ls, active_locks))),
        Bool.and(True{}, batch_locks_disjoint(gs, locks_union(ls, active_locks))),
        True{},
        Equal.cong(Bool, Bool, b => Bool.and(b, batch_locks_disjoint(gs, locks_union(ls, active_locks))), locks_disjoint(ls, active_locks), True{}, hhead),
        htail)

def admit_after_locks_disjoint(
  +rest: +List<Ask>,
  +st: Step,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
  +allow_backfill: Bool,
  +wait_acc: WaitReason,
  +hst: {step_locks_ok(st, active_locks) == True{} : Bool},
) -> {batch_locks_disjoint(ar_grants(admit_after(rest, st, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill, wait_acc)), active_locks) == True{} : Bool}:
  match rest:
    case Nil{}:
      match st:
        case Stop{reason}:
          {==}
        case Skip{reason, is_lend}:
          {==}
        case Take{Grant{id, toks, chg, ov, ls}, sa, sr}:
          Equal.trans(
            Bool,
            Bool.and(locks_disjoint(ls, active_locks), True{}),
            Bool.and(True{}, True{}),
            True{},
            Equal.cong(Bool, Bool, b => Bool.and(b, True{}), locks_disjoint(ls, active_locks), True{}, hst),
            {==})
    case Con{next_req, next_rest}:
      match st:
        case Skip{reason, is_lend}:
          admit_after_locks_disjoint(
            next_rest,
            admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, Bool.and(lendable, is_lend)),
            free,
            has_mem,
            cap_kib,
            held_kib,
            holders,
            active_locks,
            Bool.and(lendable, is_lend),
            allow_backfill,
            first_wait(wait_acc, reason),
            admit_step_locks_disjoint(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, Bool.and(lendable, is_lend)))
        case Stop{reason}:
          match reason allow_backfill:
            case WaitMemory{} True{}:
              admit_after_locks_disjoint(
                next_rest,
                admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, False{}),
                free,
                has_mem,
                cap_kib,
                held_kib,
                holders,
                active_locks,
                False{},
                True{},
                first_wait(wait_acc, WaitMemory{}),
                admit_step_locks_disjoint(next_req, free, has_mem, cap_kib, held_kib, holders, active_locks, False{}))
            case WaitMemory{} False{}:
              {==}
            case WaitNone{} bf0:
              {==}
            case WaitCpu{} bf0:
              {==}
            case WaitAlone{} bf0:
              {==}
            case WaitSettle{} bf0:
              {==}
            case WaitLock{} bf0:
              {==}
        case Take{Grant{id, toks, chg, ov, ls}, sa, sr}:
          match sa:
            case True{}:
              Equal.trans(
                Bool,
                Bool.and(locks_disjoint(ls, active_locks), True{}),
                Bool.and(True{}, True{}),
                True{},
                Equal.cong(Bool, Bool, b => Bool.and(b, True{}), locks_disjoint(ls, active_locks), True{}, hst),
                {==})
            case False{}:
              ar_cons_locks_disjoint(
                id,
                toks,
                chg,
                ov,
                ls,
                admit_after(
                  next_rest,
                  admit_step(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), locks_union(ls, active_locks), lendable),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
                  locks_union(ls, active_locks),
                  lendable,
                  allow_backfill,
                  wait_acc),
                active_locks,
                hst,
                admit_after_locks_disjoint(
                  next_rest,
                  admit_step(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), locks_union(ls, active_locks), lendable),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
                  locks_union(ls, active_locks),
                  lendable,
                  allow_backfill,
                  wait_acc,
                  admit_step_locks_disjoint(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), locks_union(ls, active_locks), lendable)))

def admit_loop_locks_disjoint(
  +queue: +List<Ask>,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +active_locks: +List<Nat>,
  +lendable: Bool,
  +allow_backfill: Bool,
) -> {batch_locks_disjoint(ar_grants(admit_loop(queue, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable, allow_backfill)), active_locks) == True{} : Bool}:
  match queue:
    case Nil{}:
      {==}
    case Con{req, rest}:
      admit_after_locks_disjoint(
        rest,
        admit_step(req, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable),
        free,
        has_mem,
        cap_kib,
        held_kib,
        holders,
        active_locks,
        lendable,
        allow_backfill,
        WaitNone{},
        admit_step_locks_disjoint(req, free, has_mem, cap_kib, held_kib, holders, active_locks, lendable))

def admit_when_alone_locks_disjoint(+q: +List<Ask>, +free: Nat, +held_kib: Nat, +active_locks: +List<Nat>) -> {batch_locks_disjoint(ar_grants(admit_when_alone(q, free, held_kib)), active_locks) == True{} : Bool}:
  match q:
    case Nil{}:
      {==}
    case Con{h, t}:
      {==}

law admit_queue_locks_disjoint:
  for +q: +List<Ask>
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +holders: Nat
  for +alone_held: Bool
  for +held_locks: +List<Nat>
  for +lendable: Bool
  for +allow_backfill: Bool
  {batch_locks_disjoint(ar_grants(admit_queue(q, free, has_mem, cap_kib, held_kib, holders, alone_held, held_locks, lendable, allow_backfill)), held_locks) == True{} : Bool}

def admit_queue_locks_disjoint(q, free, has_mem, cap_kib, held_kib, holders, alone_held, held_locks, lendable, allow_backfill):
  match alone_held:
    case True{}:
      admit_when_alone_locks_disjoint(q, free, held_kib, held_locks)
    case False{}:
      admit_loop_locks_disjoint(q, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable, allow_backfill)

# 3) A lock-skipped waiter never masks a runnable CPU-starved peer's FIFO wakeup (`needs_cpu`).
def min_zero_r(a: Nat) -> {min_nat(a, 0n) == 0n : Nat}:
  match a:
    case 0n:
      {==}
    case 1n+ap:
      {==}

law admit_lock_skip_keeps_cpu_wake:
  for +id1: Nat
  for +w1: Nat
  for +m1: MemoryModel
  for +f1: Nat
  for +ls1: +List<Nat>
  for +id2: Nat
  for +w2: Nat
  for +m2: MemoryModel
  for +f2: Nat
  for +ls2: +List<Nat>
  for +held_locks: +List<Nat>
  for +holders: Nat
  for +lendable: Bool
  for +bf: Bool
  for h1: {locks_disjoint(ls1, held_locks) == False{} : Bool}
  for h2: {locks_disjoint(ls2, held_locks) == True{} : Bool}
  {ar_needs_cpu(admit_queue([Ask{id1, w1, m1, f1, ls1, False{}, False{}, False{}, 0n}, Ask{id2, w2, m2, f2, ls2, False{}, False{}, False{}, 0n}], 0n, False{}, 0n, 0n, holders, False{}, held_locks, lendable, bf)) == True{} : Bool}

def admit_lock_skip_keeps_cpu_wake(id1, w1, m1, f1, ls1, id2, w2, m2, f2, ls2, held_locks, holders, lendable, bf, h1, h2):
  +req2 : Ask = Ask{id2, w2, m2, f2, ls2, False{}, False{}, False{}, 0n}
  +e1 = Equal.cong(Bool, Step, b => step_with_lock(id1, w1, m1, f1, ls1, False{}, False{}, 0n, False{}, 0n, 0n, holders, lendable, b), locks_disjoint(ls1, held_locks), False{}, h1)
  +e2a = Equal.cong(Bool, Step, b => step_with_lock(id2, w2, m2, f2, ls2, False{}, False{}, 0n, False{}, 0n, 0n, holders, Bool.and(lendable, False{}), b), locks_disjoint(ls2, held_locks), True{}, h2)
  +e2b = Equal.cong(Nat, Step, m => step_with_cpu(id2, m2, f2, ls2, False{}, False{}, False{}, 0n, m), min_nat(w2, 0n), 0n, min_zero_r(w2))
  +e2 = Equal.trans(Step, admit_step(req2, 0n, False{}, 0n, 0n, holders, held_locks, Bool.and(lendable, False{})), step_with_cpu(id2, m2, f2, ls2, False{}, False{}, False{}, 0n, min_nat(w2, 0n)), Stop{WaitCpu{}}, e2a, e2b)
  Equal.trans(
    Bool,
    ar_needs_cpu(admit_after([req2], admit_step(Ask{id1, w1, m1, f1, ls1, False{}, False{}, False{}, 0n}, 0n, False{}, 0n, 0n, holders, held_locks, lendable), 0n, False{}, 0n, 0n, holders, held_locks, lendable, bf, WaitNone{})),
    ar_needs_cpu(admit_after([req2], Skip{WaitLock{}, False{}}, 0n, False{}, 0n, 0n, holders, held_locks, lendable, bf, WaitNone{})),
    True{},
    Equal.cong(Step, Bool, st => ar_needs_cpu(admit_after([req2], st, 0n, False{}, 0n, 0n, holders, held_locks, lendable, bf, WaitNone{})), admit_step(Ask{id1, w1, m1, f1, ls1, False{}, False{}, False{}, 0n}, 0n, False{}, 0n, 0n, holders, held_locks, lendable), Skip{WaitLock{}, False{}}, e1),
    Equal.cong(Step, Bool, st => ar_needs_cpu(admit_after([], st, 0n, False{}, 0n, 0n, holders, held_locks, Bool.and(lendable, False{}), bf, WaitLock{})), admit_step(req2, 0n, False{}, 0n, 0n, holders, held_locks, Bool.and(lendable, False{})), Stop{WaitCpu{}}, e2))

# 4) A lock-skipped ordinary leaf preserves the lending barrier: no lent case behind it is granted.
def and_false_r_early(b: Bool) -> {Bool.and(b, False{}) == False{} : Bool}:
  match b:
    case True{}:
      {==}
    case False{}:
      {==}

law admit_lock_skip_blocks_lend:
  for +id1: Nat
  for +w1: Nat
  for +m1: MemoryModel
  for +f1: Nat
  for +ls1: +List<Nat>
  for +id2: Nat
  for +left2: Nat
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +holders: Nat
  for +held_locks: +List<Nat>
  for +lendable: Bool
  for +bf: Bool
  for h1: {locks_disjoint(ls1, held_locks) == False{} : Bool}
  {ar_grants(admit_queue([Ask{id1, w1, m1, f1, ls1, False{}, False{}, False{}, 0n}, Ask{id2, 1n, MemFlat{0n}, 0n, [], False{}, False{}, True{}, left2}], free, has_mem, cap_kib, held_kib, holders, False{}, held_locks, lendable, bf)) == [] : +List<Grant>}

def admit_lock_skip_blocks_lend(id1, w1, m1, f1, ls1, id2, left2, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable, bf, h1):
  +req2 : Ask = Ask{id2, 1n, MemFlat{0n}, 0n, [], False{}, False{}, True{}, left2}
  +e1 = Equal.cong(Bool, Step, b => step_with_lock(id1, w1, m1, f1, ls1, False{}, False{}, free, has_mem, cap_kib, held_kib, holders, lendable, b), locks_disjoint(ls1, held_locks), False{}, h1)
  +e2 = Equal.cong(Bool, Step, b => step_with_settle(id2, 1n, MemFlat{0n}, 0n, [], False{}, free, has_mem, cap_kib, held_kib, holders, Bool.not(b)), Bool.and(lendable, False{}), False{}, and_false_r_early(lendable))
  Equal.trans(
    +List<Grant>,
    ar_grants(admit_after([req2], admit_step(Ask{id1, w1, m1, f1, ls1, False{}, False{}, False{}, 0n}, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable), free, has_mem, cap_kib, held_kib, holders, held_locks, lendable, bf, WaitNone{})),
    ar_grants(admit_after([req2], Skip{WaitLock{}, False{}}, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable, bf, WaitNone{})),
    [],
    Equal.cong(Step, +List<Grant>, st => ar_grants(admit_after([req2], st, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable, bf, WaitNone{})), admit_step(Ask{id1, w1, m1, f1, ls1, False{}, False{}, False{}, 0n}, free, has_mem, cap_kib, held_kib, holders, held_locks, lendable), Skip{WaitLock{}, False{}}, e1),
    Equal.cong(Step, +List<Grant>, st => ar_grants(admit_after([], st, free, has_mem, cap_kib, held_kib, holders, held_locks, Bool.and(lendable, False{}), bf, WaitLock{})), admit_step(req2, free, has_mem, cap_kib, held_kib, holders, held_locks, Bool.and(lendable, False{})), Stop{WaitSettle{}}, e2))

# Exclusive oversize laws:
# 1) When `C(1) > cap_kib` and `holders >= 1` (non-empty holder set), `admit_step` grants 0 tokens.
def gt_add_right(+a: Nat, +b: Nat, +c: Nat, h: {Nat.is_gt(a, c) == True{} : Bool}) -> {Nat.is_gt(Nat.add(a, b), c) == True{} : Bool}:
  match a c:
    case 0n 0n:
      false_ne_true({Nat.is_gt(b, 0n) == True{} : Bool}, h)
    case 0n 1n+cp:
      false_ne_true({Nat.is_gt(b, 1n+cp) == True{} : Bool}, h)
    case 1n+ap 0n:
      {==}
    case 1n+ap 1n+cp:
      gt_add_right(ap, b, cp, h)

def and_false_r(b: Bool) -> {Bool.and(b, False{}) == False{} : Bool}:
  match b:
    case True{}:
      {==}
    case False{}:
      {==}

def or_true_r(b: Bool) -> {Bool.or(b, True{}) == True{} : Bool}:
  match b:
    case True{}:
      {==}
    case False{}:
      {==}

def step_with_settle_ov_nonempty(+id: Nat, +want: Nat, +mem: MemoryModel, +fl: Nat, +ls: +List<Nat>, +alone: Bool, +free: Nat, +cap_kib: Nat, +held_kib: Nat, +hp: Nat, +sb: Bool, hov: {Nat.is_gt(charge_at(mem, fl, 1n), cap_kib) == True{} : Bool}) -> {step_tokens(step_with_settle(id, want, mem, fl, ls, alone, free, True{}, cap_kib, held_kib, 1n+hp, sb)) == 0n : Nat}:
  match sb:
    case True{}:
      {==}
    case False{}:
      +min_kib = charge_at(mem, fl, 1n)
      +hgt = gt_add_right(min_kib, held_kib, cap_kib, hov)
      +e_af = and_false_r(Nat.is_gt(min_kib, cap_kib))
      +e1 = Equal.cong(Bool, Nat, b => step_tokens(step_with_mem(id, want, mem, fl, ls, alone, free, True{}, Nat.is_gt(min_kib, cap_kib), Nat.sub(cap_kib, held_kib), Bool.and(Nat.is_gt(Nat.add(min_kib, held_kib), cap_kib), Bool.not(b)))), Bool.and(Nat.is_gt(min_kib, cap_kib), False{}), False{}, e_af)
      +e2 = Equal.cong(Bool, Nat, b => step_tokens(step_with_mem(id, want, mem, fl, ls, alone, free, True{}, Nat.is_gt(min_kib, cap_kib), Nat.sub(cap_kib, held_kib), Bool.and(b, True{}))), Nat.is_gt(Nat.add(min_kib, held_kib), cap_kib), True{}, hgt)
      Equal.trans(Nat,
        step_tokens(step_with_mem(id, want, mem, fl, ls, alone, free, True{}, Nat.is_gt(min_kib, cap_kib), Nat.sub(cap_kib, held_kib), Bool.and(Nat.is_gt(Nat.add(min_kib, held_kib), cap_kib), Bool.not(Bool.and(Nat.is_gt(min_kib, cap_kib), False{}))))),
        step_tokens(step_with_mem(id, want, mem, fl, ls, alone, free, True{}, Nat.is_gt(min_kib, cap_kib), Nat.sub(cap_kib, held_kib), Bool.and(Nat.is_gt(Nat.add(min_kib, held_kib), cap_kib), True{}))),
        0n,
        e1,
        e2)

def step_with_lock_ov_nonempty(+id: Nat, +want: Nat, +mem: MemoryModel, +fl: Nat, +ls: +List<Nat>, +alone: Bool, +lend: Bool, +free: Nat, +cap_kib: Nat, +held_kib: Nat, +hp: Nat, +lendable: Bool, +lok: Bool, hov: {Nat.is_gt(charge_at(mem, fl, 1n), cap_kib) == True{} : Bool}) -> {step_tokens(step_with_lock(id, want, mem, fl, ls, alone, lend, free, True{}, cap_kib, held_kib, 1n+hp, lendable, lok)) == 0n : Nat}:
  match lok:
    case False{}:
      {==}
    case True{}:
      step_with_settle_ov_nonempty(id, want, mem, fl, ls, alone, free, cap_kib, held_kib, hp, Bool.and(lend, Bool.not(lendable)), hov)

def step_with_alone_ov_nonempty(+id: Nat, +want: Nat, +mem: MemoryModel, +fl: Nat, +ls: +List<Nat>, +alone: Bool, +lend: Bool, +free: Nat, +cap_kib: Nat, +held_kib: Nat, +hp: Nat, +active_locks: +List<Nat>, +lendable: Bool, +ab: Bool, hov: {Nat.is_gt(charge_at(mem, fl, 1n), cap_kib) == True{} : Bool}) -> {step_tokens(step_with_alone(id, want, mem, fl, ls, alone, lend, free, True{}, cap_kib, held_kib, 1n+hp, active_locks, lendable, ab)) == 0n : Nat}:
  match ab:
    case True{}:
      {==}
    case False{}:
      step_with_lock_ov_nonempty(id, want, mem, fl, ls, alone, lend, free, cap_kib, held_kib, hp, lendable, locks_disjoint(ls, active_locks), hov)

law admit_oversized_requires_empty:
  for +id: Nat
  for +want: Nat
  for +mem: MemoryModel
  for +fl: Nat
  for +ls: +List<Nat>
  for +alone: Bool
  for +gated: Bool
  for +lend: Bool
  for +left: Nat
  for +free: Nat
  for +cap_kib: Nat
  for +held_kib: Nat
  for +hp: Nat
  for +active_locks: +List<Nat>
  for +lendable: Bool
  for hov: {Nat.is_gt(charge_at(mem, fl, 1n), cap_kib) == True{} : Bool}
  {step_tokens(admit_step(Ask{id, want, mem, fl, ls, alone, gated, lend, left}, free, True{}, cap_kib, held_kib, 1n+hp, active_locks, lendable)) == 0n : Nat}

def admit_oversized_requires_empty(id, want, mem, fl, ls, alone, gated, lend, left, free, cap_kib, held_kib, hp, active_locks, lendable, hov):
  step_with_alone_ov_nonempty(id, want, mem, fl, ls, alone, lend, free, cap_kib, held_kib, hp, active_locks, lendable, Bool.and(alone, True{}), hov)

# 2) On empty holder set (`holders == 0`, `held_kib == 0`), an oversized request gets exactly 1 job
#    and stops admission of every neighbor behind it.
def min_pos_is_succ.go(+a: Nat, +b: Nat, f: Bool) -> {if_nat(f, 1n+a, 1n+b) == 1n+if_nat(f, a, b) : Nat}:
  match f:
    case True{}:
      {==}
    case False{}:
      {==}

def min_pos_is_succ(+a: Nat, +b: Nat) -> {min_nat(1n+a, 1n+b) == 1n+min_nat(a, b) : Nat}:
  min_pos_is_succ.go(a, b, Nat.is_le(a, b))

def admit_after_take_stop(+rest: +List<Ask>, +g: Grant, +sr: WaitReason, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +holders: Nat, +al: +List<Nat>, +lendable: Bool, +bf: Bool, +wa: WaitReason) -> {ar_grants(admit_after(rest, Take{g, True{}, sr}, free, has_mem, cap_kib, held_kib, holders, al, lendable, bf, wa)) == [g] : +List<Grant>}:
  match rest:
    case Nil{}:
      match g:
        case Grant{id, t, c, o, l}:
          {==}
    case Con{nr, nrest}:
      match g:
        case Grant{id, t, c, o, l}:
          {==}

def step_ov_empty_take(+id: Nat, +w1: Nat, +mem: MemoryModel, +fl: Nat, +ls: +List<Nat>, +alone: Bool, +f1: Nat, +cap_kib: Nat, +al: +List<Nat>, +lendable: Bool, hlock: {locks_disjoint(ls, al) == True{} : Bool}, hov: {Nat.is_gt(charge_at(mem, fl, 1n), cap_kib) == True{} : Bool}) -> {admit_step(Ask{id, 1n+w1, mem, fl, ls, alone, False{}, False{}, 0n}, 1n+f1, True{}, cap_kib, 0n, 0n, al, lendable) == Take{Grant{id, 1n, charge_at(mem, fl, 1n), True{}, ls}, True{}, stop_wait_for(alone)} : Step}:
  +min_kib = charge_at(mem, fl, 1n)
  +e0 = Equal.cong(Bool, Step, b => step_with_alone(id, 1n+w1, mem, fl, ls, alone, False{}, 1n+f1, True{}, cap_kib, 0n, 0n, al, lendable, b), Bool.and(alone, False{}), False{}, and_false_r(alone))
  +e1 = Equal.cong(Bool, Step, b => step_with_lock(id, 1n+w1, mem, fl, ls, alone, False{}, 1n+f1, True{}, cap_kib, 0n, 0n, lendable, b), locks_disjoint(ls, al), True{}, hlock)
  +e2 = Equal.cong(Bool, Step, b => step_with_mem(id, 1n+w1, mem, fl, ls, alone, 1n+f1, True{}, b, Nat.sub(cap_kib, 0n), Bool.and(Nat.is_gt(Nat.add(min_kib, 0n), cap_kib), Bool.not(Bool.and(b, True{})))), Nat.is_gt(min_kib, cap_kib), True{}, hov)
  +e3 = Equal.cong(Bool, Step, b => step_with_mem(id, 1n+w1, mem, fl, ls, alone, 1n+f1, True{}, True{}, Nat.sub(cap_kib, 0n), b), Bool.and(Nat.is_gt(Nat.add(min_kib, 0n), cap_kib), False{}), False{}, and_false_r(Nat.is_gt(Nat.add(min_kib, 0n), cap_kib)))
  +e4 = Equal.cong(Nat, Step, m => step_with_cpu(id, mem, fl, ls, alone, True{}, True{}, Nat.sub(cap_kib, 0n), m), min_nat(1n+w1, 1n+f1), 1n+min_nat(w1, f1), min_pos_is_succ(w1, f1))
  +e5 = Equal.cong(Bool, Step, b => Take{Grant{id, 1n, min_kib, True{}, ls}, b, stop_wait_for(alone)}, Bool.or(alone, True{}), True{}, or_true_r(alone))
  Equal.trans(Step,
    admit_step(Ask{id, 1n+w1, mem, fl, ls, alone, False{}, False{}, 0n}, 1n+f1, True{}, cap_kib, 0n, 0n, al, lendable),
    step_with_lock(id, 1n+w1, mem, fl, ls, alone, False{}, 1n+f1, True{}, cap_kib, 0n, 0n, lendable, locks_disjoint(ls, al)),
    Take{Grant{id, 1n, min_kib, True{}, ls}, True{}, stop_wait_for(alone)},
    e0,
    Equal.trans(Step,
      step_with_lock(id, 1n+w1, mem, fl, ls, alone, False{}, 1n+f1, True{}, cap_kib, 0n, 0n, lendable, locks_disjoint(ls, al)),
      step_with_mem(id, 1n+w1, mem, fl, ls, alone, 1n+f1, True{}, Nat.is_gt(min_kib, cap_kib), Nat.sub(cap_kib, 0n), Bool.and(Nat.is_gt(Nat.add(min_kib, 0n), cap_kib), Bool.not(Bool.and(Nat.is_gt(min_kib, cap_kib), True{})))),
      Take{Grant{id, 1n, min_kib, True{}, ls}, True{}, stop_wait_for(alone)},
      e1,
      Equal.trans(Step,
        step_with_mem(id, 1n+w1, mem, fl, ls, alone, 1n+f1, True{}, Nat.is_gt(min_kib, cap_kib), Nat.sub(cap_kib, 0n), Bool.and(Nat.is_gt(Nat.add(min_kib, 0n), cap_kib), Bool.not(Bool.and(Nat.is_gt(min_kib, cap_kib), True{})))),
        step_with_mem(id, 1n+w1, mem, fl, ls, alone, 1n+f1, True{}, True{}, Nat.sub(cap_kib, 0n), Bool.and(Nat.is_gt(Nat.add(min_kib, 0n), cap_kib), False{})),
        Take{Grant{id, 1n, min_kib, True{}, ls}, True{}, stop_wait_for(alone)},
        e2,
        Equal.trans(Step,
          step_with_mem(id, 1n+w1, mem, fl, ls, alone, 1n+f1, True{}, True{}, Nat.sub(cap_kib, 0n), Bool.and(Nat.is_gt(Nat.add(min_kib, 0n), cap_kib), False{})),
          step_with_cpu(id, mem, fl, ls, alone, True{}, True{}, Nat.sub(cap_kib, 0n), min_nat(1n+w1, 1n+f1)),
          Take{Grant{id, 1n, min_kib, True{}, ls}, True{}, stop_wait_for(alone)},
          e3,
          Equal.trans(Step,
            step_with_cpu(id, mem, fl, ls, alone, True{}, True{}, Nat.sub(cap_kib, 0n), min_nat(1n+w1, 1n+f1)),
            Take{Grant{id, 1n, min_kib, True{}, ls}, Bool.or(alone, True{}), stop_wait_for(alone)},
            Take{Grant{id, 1n, min_kib, True{}, ls}, True{}, stop_wait_for(alone)},
            e4,
            e5)))))

law admit_oversized_grants_one_alone:
  for +id: Nat
  for +w1: Nat
  for +mem: MemoryModel
  for +fl: Nat
  for +ls: +List<Nat>
  for +alone: Bool
  for +rest: +List<Ask>
  for +f1: Nat
  for +cap_kib: Nat
  for +al: +List<Nat>
  for +lendable: Bool
  for +bf: Bool
  for hlock: {locks_disjoint(ls, al) == True{} : Bool}
  for hov: {Nat.is_gt(charge_at(mem, fl, 1n), cap_kib) == True{} : Bool}
  {ar_grants(admit_queue(Ask{id, 1n+w1, mem, fl, ls, alone, False{}, False{}, 0n} <> rest, 1n+f1, True{}, cap_kib, 0n, 0n, False{}, al, lendable, bf)) == [Grant{id, 1n, charge_at(mem, fl, 1n), True{}, ls}] : +List<Grant>}

def admit_oversized_grants_one_alone(id, w1, mem, fl, ls, alone, rest, f1, cap_kib, al, lendable, bf, hlock, hov):
  +st_eq = step_ov_empty_take(id, w1, mem, fl, ls, alone, f1, cap_kib, al, lendable, hlock, hov)
  Equal.trans(+List<Grant>,
    ar_grants(admit_after(rest, admit_step(Ask{id, 1n+w1, mem, fl, ls, alone, False{}, False{}, 0n}, 1n+f1, True{}, cap_kib, 0n, 0n, al, lendable), 1n+f1, True{}, cap_kib, 0n, 0n, al, lendable, bf, WaitNone{})),
    ar_grants(admit_after(rest, Take{Grant{id, 1n, charge_at(mem, fl, 1n), True{}, ls}, True{}, stop_wait_for(alone)}, 1n+f1, True{}, cap_kib, 0n, 0n, al, lendable, bf, WaitNone{})),
    [Grant{id, 1n, charge_at(mem, fl, 1n), True{}, ls}],
    Equal.cong(Step, +List<Grant>, st => ar_grants(admit_after(rest, st, 1n+f1, True{}, cap_kib, 0n, 0n, al, lendable, bf, WaitNone{})),
      admit_step(Ask{id, 1n+w1, mem, fl, ls, alone, False{}, False{}, 0n}, 1n+f1, True{}, cap_kib, 0n, 0n, al, lendable),
      Take{Grant{id, 1n, charge_at(mem, fl, 1n), True{}, ls}, True{}, stop_wait_for(alone)},
      st_eq),
    admit_after_take_stop(rest, Grant{id, 1n, charge_at(mem, fl, 1n), True{}, ls}, stop_wait_for(alone), 1n+f1, True{}, cap_kib, 0n, 0n, al, lendable, bf, WaitNone{}))

# --- Pool Kernel Laws: release-once holder accounting ---

def has_holder(+id: Nat, hs: +List<Holder>) -> Bool:
  match hs:
    case Nil{}:
      False{}
    case Con{Holder{hid, toks, chg, ex}, t}:
      Bool.or(Nat.is_eq(id, hid), has_holder(id, t))

def unique_holders(hs: +List<Holder>) -> Bool:
  match hs:
    case Nil{}:
      True{}
    case Con{Holder{hid, toks, chg, ex}, +t}:
      Bool.and(Bool.not(has_holder(hid, t)), unique_holders(t))

def sum_holder_tokens(hs: +List<Holder>) -> Nat:
  match hs:
    case Nil{}:
      0n
    case Con{Holder{hid, toks, chg, ex}, t}:
      Nat.add(toks, sum_holder_tokens(t))

def or_false_l(+a: Bool, +b: Bool, h: {Bool.or(a, b) == False{} : Bool}) -> {a == False{} : Bool}:
  match a:
    case False{}:
      {==}
    case True{}:
      true_ne_false({True{} == False{} : Bool}, h)

def or_false_r(+a: Bool, +b: Bool, h: {Bool.or(a, b) == False{} : Bool}) -> {b == False{} : Bool}:
  match a:
    case False{}:
      h
    case True{}:
      true_ne_false({b == False{} : Bool}, h)

def and_true_l(+a: Bool, +b: Bool, h: {Bool.and(a, b) == True{} : Bool}) -> {a == True{} : Bool}:
  match a:
    case True{}:
      {==}
    case False{}:
      false_ne_true({False{} == True{} : Bool}, h)

def and_true_r(+a: Bool, +b: Bool, h: {Bool.and(a, b) == True{} : Bool}) -> {b == True{} : Bool}:
  match a:
    case True{}:
      h
    case False{}:
      false_ne_true({b == True{} : Bool}, h)

def not_true_is_false(+a: Bool, h: {Bool.not(a) == True{} : Bool}) -> {a == False{} : Bool}:
  match a:
    case False{}:
      {==}
    case True{}:
      false_ne_true({True{} == False{} : Bool}, h)

def is_eq_true_eq(+a: Nat, +b: Nat, h: {Nat.is_eq(a, b) == True{} : Bool}) -> {a == b : Nat}:
  match a b:
    case 0n 0n:
      {==}
    case 0n 1n+bp:
      false_ne_true({0n == 1n+bp : Nat}, h)
    case 1n+ap 0n:
      false_ne_true({1n+ap == 0n : Nat}, h)
    case 1n+ap 1n+bp:
      Equal.cong(Nat, Nat, x => 1n+x, ap, bp, is_eq_true_eq(ap, bp, h))

law release_absent_noop:
  for +id: Nat
  for +free: Nat
  for +held_kib: Nat
  for +hs: +List<Holder>
  for +habs: {has_holder(id, hs) == False{} : Bool}
  {release_holder(id, free, held_kib, hs) == ReleaseResult{False{}, free, held_kib, hs} : ReleaseResult}

def release_absent_noop(id, free, held_kib, hs, habs):
  match hs:
    case Nil{}:
      {==}
    case Con{Holder{hid, toks, chg, ex}, t}:
      +hne = or_false_l(Nat.is_eq(id, hid), has_holder(id, t), habs)
      +ht = or_false_r(Nat.is_eq(id, hid), has_holder(id, t), habs)
      Equal.trans(ReleaseResult,
        release_holder_if(Nat.is_eq(id, hid), Holder{hid, toks, chg, ex}, toks, chg, t, free, held_kib, release_holder(id, free, held_kib, t)),
        rr_cons(Holder{hid, toks, chg, ex}, release_holder(id, free, held_kib, t)),
        ReleaseResult{False{}, free, held_kib, Holder{hid, toks, chg, ex} <> t},
        Equal.cong(Bool, ReleaseResult, b => release_holder_if(b, Holder{hid, toks, chg, ex}, toks, chg, t, free, held_kib, release_holder(id, free, held_kib, t)), Nat.is_eq(id, hid), False{}, hne),
        Equal.cong(ReleaseResult, ReleaseResult, r => rr_cons(Holder{hid, toks, chg, ex}, r), release_holder(id, free, held_kib, t), ReleaseResult{False{}, free, held_kib, t}, release_absent_noop(id, free, held_kib, t, ht)))

def holder_id(h: Holder) -> Nat:
  match h:
    case Holder{hid, toks, chg, ex}:
      hid

def release_rr_cons_has(+id: Nat, +h: Holder, +r: ReleaseResult) -> {has_holder(id, rr_holders(rr_cons(h, r))) == Bool.or(Nat.is_eq(id, holder_id(h)), has_holder(id, rr_holders(r))) : Bool}:
  match h r:
    case Holder{hid, toks, chg, ex} ReleaseResult{rel, f, hk, hs}:
      {==}

def release_removes_id.go(+eq: Bool, +id: Nat, +hid: Nat, +toks: Nat, +chg: Nat, +ex: Bool, +t: +List<Holder>, +free: Nat, +held_kib: Nat, +rest_res: ReleaseResult, eeq: {Nat.is_eq(id, hid) == eq : Bool}, hno: {has_holder(hid, t) == False{} : Bool}, ih: {has_holder(id, rr_holders(rest_res)) == False{} : Bool}) -> {has_holder(id, rr_holders(release_holder_if(eq, Holder{hid, toks, chg, ex}, toks, chg, t, free, held_kib, rest_res))) == False{} : Bool}:
  match eq:
    case True{}:
      +eh = Equal.cong(Nat, Bool, x => has_holder(x, t), id, hid, is_eq_true_eq(id, hid, eeq))
      Equal.trans(Bool, has_holder(id, t), has_holder(hid, t), False{}, eh, hno)
    case False{}:
      +hcons = release_rr_cons_has(id, Holder{hid, toks, chg, ex}, rest_res)
      Equal.trans(Bool,
        has_holder(id, rr_holders(rr_cons(Holder{hid, toks, chg, ex}, rest_res))),
        Bool.or(Nat.is_eq(id, hid), has_holder(id, rr_holders(rest_res))),
        False{},
        hcons,
        Equal.trans(Bool,
          Bool.or(Nat.is_eq(id, hid), has_holder(id, rr_holders(rest_res))),
          Bool.or(False{}, has_holder(id, rr_holders(rest_res))),
          False{},
          Equal.cong(Bool, Bool, b => Bool.or(b, has_holder(id, rr_holders(rest_res))), Nat.is_eq(id, hid), False{}, eeq),
          ih))

def release_removes_id(+id: Nat, +free: Nat, +held_kib: Nat, +hs: +List<Holder>, +hu: {unique_holders(hs) == True{} : Bool}) -> {has_holder(id, rr_holders(release_holder(id, free, held_kib, hs))) == False{} : Bool}:
  match hs:
    case Nil{}:
      {==}
    case Con{Holder{hid, toks, chg, ex}, t}:
      +hno = not_true_is_false(has_holder(hid, t), and_true_l(Bool.not(has_holder(hid, t)), unique_holders(t), hu))
      +hut = and_true_r(Bool.not(has_holder(hid, t)), unique_holders(t), hu)
      release_removes_id.go(Nat.is_eq(id, hid), id, hid, toks, chg, ex, t, free, held_kib, release_holder(id, free, held_kib, t), {==}, hno, release_removes_id(id, free, held_kib, t, hut))

law release_once_idempotent:
  for +id: Nat
  for +free: Nat
  for +held_kib: Nat
  for +hs: +List<Holder>
  for +hu: {unique_holders(hs) == True{} : Bool}
  {release_holder(id, rr_free(release_holder(id, free, held_kib, hs)), rr_held(release_holder(id, free, held_kib, hs)), rr_holders(release_holder(id, free, held_kib, hs))) == ReleaseResult{False{}, rr_free(release_holder(id, free, held_kib, hs)), rr_held(release_holder(id, free, held_kib, hs)), rr_holders(release_holder(id, free, held_kib, hs))} : ReleaseResult}

def release_once_idempotent(id, free, held_kib, hs, hu):
  +r1 = release_holder(id, free, held_kib, hs)
  release_absent_noop(id, rr_free(r1), rr_held(r1), rr_holders(r1), release_removes_id(id, free, held_kib, hs, hu))

def release_rr_cons_conserved(+hid: Nat, +toks: Nat, +chg: Nat, +ex: Bool, +r: ReleaseResult, +free: Nat, +t: +List<Holder>, ih: {Nat.add(rr_free(r), sum_holder_tokens(rr_holders(r))) == Nat.add(free, sum_holder_tokens(t)) : Nat}) -> {Nat.add(rr_free(rr_cons(Holder{hid, toks, chg, ex}, r)), sum_holder_tokens(rr_holders(rr_cons(Holder{hid, toks, chg, ex}, r)))) == Nat.add(free, Nat.add(toks, sum_holder_tokens(t))) : Nat}:
  match r:
    case ReleaseResult{rel, rf, hk, rhs}:
      Equal.trans(Nat,
        Nat.add(rf, Nat.add(toks, sum_holder_tokens(rhs))),
        Nat.add(toks, Nat.add(rf, sum_holder_tokens(rhs))),
        Nat.add(free, Nat.add(toks, sum_holder_tokens(t))),
        Equal.trans(Nat,
          Nat.add(rf, Nat.add(toks, sum_holder_tokens(rhs))),
          Nat.add(Nat.add(rf, toks), sum_holder_tokens(rhs)),
          Nat.add(toks, Nat.add(rf, sum_holder_tokens(rhs))),
          Equal.sym(Nat, Nat.add(Nat.add(rf, toks), sum_holder_tokens(rhs)), Nat.add(rf, Nat.add(toks, sum_holder_tokens(rhs))), add_assoc(rf, toks, sum_holder_tokens(rhs))),
          Equal.trans(Nat,
            Nat.add(Nat.add(rf, toks), sum_holder_tokens(rhs)),
            Nat.add(Nat.add(toks, rf), sum_holder_tokens(rhs)),
            Nat.add(toks, Nat.add(rf, sum_holder_tokens(rhs))),
            Equal.cong(Nat, Nat, x => Nat.add(x, sum_holder_tokens(rhs)), Nat.add(rf, toks), Nat.add(toks, rf), add_comm(rf, toks)),
            add_assoc(toks, rf, sum_holder_tokens(rhs)))),
        Equal.trans(Nat,
          Nat.add(toks, Nat.add(rf, sum_holder_tokens(rhs))),
          Nat.add(toks, Nat.add(free, sum_holder_tokens(t))),
          Nat.add(free, Nat.add(toks, sum_holder_tokens(t))),
          Equal.cong(Nat, Nat, x => Nat.add(toks, x), Nat.add(rf, sum_holder_tokens(rhs)), Nat.add(free, sum_holder_tokens(t)), ih),
          Equal.trans(Nat,
            Nat.add(toks, Nat.add(free, sum_holder_tokens(t))),
            Nat.add(Nat.add(toks, free), sum_holder_tokens(t)),
            Nat.add(free, Nat.add(toks, sum_holder_tokens(t))),
            Equal.sym(Nat, Nat.add(Nat.add(toks, free), sum_holder_tokens(t)), Nat.add(toks, Nat.add(free, sum_holder_tokens(t))), add_assoc(toks, free, sum_holder_tokens(t))),
            Equal.trans(Nat,
              Nat.add(Nat.add(toks, free), sum_holder_tokens(t)),
              Nat.add(Nat.add(free, toks), sum_holder_tokens(t)),
              Nat.add(free, Nat.add(toks, sum_holder_tokens(t))),
              Equal.cong(Nat, Nat, x => Nat.add(x, sum_holder_tokens(t)), Nat.add(toks, free), Nat.add(free, toks), add_comm(toks, free)),
              add_assoc(free, toks, sum_holder_tokens(t))))))

def release_if_conserved(+eq: Bool, +hid: Nat, +toks: Nat, +chg: Nat, +ex: Bool, +t: +List<Holder>, +free: Nat, +held_kib: Nat, +rest_res: ReleaseResult, ih: {Nat.add(rr_free(rest_res), sum_holder_tokens(rr_holders(rest_res))) == Nat.add(free, sum_holder_tokens(t)) : Nat}) -> {Nat.add(rr_free(release_holder_if(eq, Holder{hid, toks, chg, ex}, toks, chg, t, free, held_kib, rest_res)), sum_holder_tokens(rr_holders(release_holder_if(eq, Holder{hid, toks, chg, ex}, toks, chg, t, free, held_kib, rest_res)))) == Nat.add(free, Nat.add(toks, sum_holder_tokens(t))) : Nat}:
  match eq:
    case True{}:
      add_assoc(free, toks, sum_holder_tokens(t))
    case False{}:
      release_rr_cons_conserved(hid, toks, chg, ex, rest_res, free, t, ih)

law release_conserves_tokens:
  for +id: Nat
  for +free: Nat
  for +held_kib: Nat
  for +hs: +List<Holder>
  {Nat.add(rr_free(release_holder(id, free, held_kib, hs)), sum_holder_tokens(rr_holders(release_holder(id, free, held_kib, hs)))) == Nat.add(free, sum_holder_tokens(hs)) : Nat}

def release_conserves_tokens(id, free, held_kib, hs):
  match hs:
    case Nil{}:
      {==}
    case Con{Holder{hid, toks, chg, ex}, t}:
      release_if_conserved(Nat.is_eq(id, hid), hid, toks, chg, ex, t, free, held_kib, release_holder(id, free, held_kib, t), release_conserves_tokens(id, free, held_kib, t))

# --- Pool Kernel Laws: staging_slots_grant conservation ---

def sum_stage_slots(gs: +List<StageGrant>) -> Nat:
  match gs:
    case Nil{}:
      0n
    case Con{StageGrant{id, slots, mk}, t}:
      Nat.add(slots, sum_stage_slots(t))

def stage_step_slots_used(st: StageStep) -> Nat:
  match st:
    case StageStop{r}:
      0n
    case StageTake{StageGrant{id, slots, mk}}:
      slots

def stage_step_slots_le.go(+id: Nat, +slots: Nat, +mk: Nat, +hm: Bool, +fs: Nat, +b: Bool, eq: {Nat.is_gt(slots, fs) == b : Bool})
  -> {Nat.is_le(stage_step_slots_used(stage_step_slots(id, slots, mk, hm, b)), fs) == True{} : Bool}:
  match b:
    case True{}:
      is_le_zero_l(fs)
    case False{}:
      is_gt_false_is_le(slots, fs, eq)

def stage_step_mem_le(+id: Nat, +slots: Nat, +mk: Nat, +fs: Nat, +hm: Bool, +mb: Bool)
  -> {Nat.is_le(stage_step_slots_used(stage_step_mem(id, slots, mk, fs, hm, mb)), fs) == True{} : Bool}:
  match mb:
    case True{}:
      is_le_zero_l(fs)
    case False{}:
      stage_step_slots_le.go(id, slots, mk, hm, fs, Nat.is_gt(slots, fs), {==})

def stage_step_le_free(+req: StageAsk, +fs: Nat, +hm: Bool, +ck: Nat, +hk: Nat)
  -> {Nat.is_le(stage_step_slots_used(stage_step(req, fs, hm, ck, hk)), fs) == True{} : Bool}:
  match req:
    case StageAsk{id, slots, mk}:
      stage_step_mem_le(
        id,
        slots,
        mk,
        fs,
        hm,
        Bool.and(hm, Bool.and(Nat.is_gt(Nat.add(mk, hk), ck), Bool.not(Bool.and(Nat.is_gt(mk, ck), Nat.is_eq(hk, 0n))))))

def sr_cons_conserved(+id: Nat, +slots: Nat, +mk: Nat, +r: StageResult, +fs: Nat,
  +le_sf: {Nat.is_le(slots, fs) == True{} : Bool},
  ih: {Nat.add(sum_stage_slots(sr_grants(r)), sr_free(r)) == Nat.sub(fs, slots) : Nat})
  -> {Nat.add(sum_stage_slots(sr_grants(sr_cons(StageGrant{id, slots, mk}, r))), sr_free(sr_cons(StageGrant{id, slots, mk}, r))) == fs : Nat}:
  match r:
    case StageResult{gs, w, rfs, hk}:
      Equal.trans(Nat,
        Nat.add(Nat.add(slots, sum_stage_slots(gs)), rfs),
        Nat.add(slots, Nat.add(sum_stage_slots(gs), rfs)),
        fs,
        add_assoc(slots, sum_stage_slots(gs), rfs),
        Equal.trans(Nat,
          Nat.add(slots, Nat.add(sum_stage_slots(gs), rfs)),
          Nat.add(slots, Nat.sub(fs, slots)),
          fs,
          Equal.cong(Nat, Nat, x => Nat.add(slots, x), Nat.add(sum_stage_slots(gs), rfs), Nat.sub(fs, slots), ih),
          add_sub_cancel(slots, fs, le_sf)))

def stage_after_conserved(
  +rest: +List<StageAsk>,
  +st: StageStep,
  +fs: Nat,
  +hm: Bool,
  +ck: Nat,
  +hk: Nat,
  +le_sf: {Nat.is_le(stage_step_slots_used(st), fs) == True{} : Bool},
) -> {Nat.add(sum_stage_slots(sr_grants(stage_after(rest, st, fs, hm, ck, hk))), sr_free(stage_after(rest, st, fs, hm, ck, hk))) == fs : Nat}:
  match rest:
    case Nil{}:
      match st:
        case StageStop{reason}:
          {==}
        case StageTake{StageGrant{id, slots, mk}}:
          Equal.trans(Nat,
            Nat.add(Nat.add(slots, 0n), Nat.sub(fs, slots)),
            Nat.add(slots, Nat.sub(fs, slots)),
            fs,
            Equal.cong(Nat, Nat, x => Nat.add(x, Nat.sub(fs, slots)), Nat.add(slots, 0n), slots, add_zero_r(slots)),
            add_sub_cancel(slots, fs, le_sf))
    case Con{next_req, next_rest}:
      match st:
        case StageStop{reason}:
          {==}
        case StageTake{StageGrant{id, slots, mk}}:
          sr_cons_conserved(
            id,
            slots,
            mk,
            stage_after(
              next_rest,
              stage_step(next_req, Nat.sub(fs, slots), hm, ck, Nat.add(hk, mk)),
              Nat.sub(fs, slots),
              hm,
              ck,
              Nat.add(hk, mk)),
            fs,
            le_sf,
            stage_after_conserved(
              next_rest,
              stage_step(next_req, Nat.sub(fs, slots), hm, ck, Nat.add(hk, mk)),
              Nat.sub(fs, slots),
              hm,
              ck,
              Nat.add(hk, mk),
              stage_step_le_free(next_req, Nat.sub(fs, slots), hm, ck, Nat.add(hk, mk))))

law staging_conserves_slots:
  for +q: +List<StageAsk>
  for +fs: Nat
  for +hm: Bool
  for +ck: Nat
  for +hk: Nat
  {Nat.add(sum_stage_slots(sr_grants(staging_slots_grant(q, fs, hm, ck, hk))), sr_free(staging_slots_grant(q, fs, hm, ck, hk))) == fs : Nat}

def staging_conserves_slots(q, fs, hm, ck, hk):
  match q:
    case Nil{}:
      {==}
    case Con{req, rest}:
      stage_after_conserved(rest, stage_step(req, fs, hm, ck, hk), fs, hm, ck, hk, stage_step_le_free(req, fs, hm, ck, hk))

# --- Pool Kernel Laws: place_index, compile_budget, killed_from_outside, lease_wait ---

def ask_len(xs: +List<Ask>) -> Nat:
  match xs:
    case Nil{}:
      0n
    case Con{h, t}:
      Nat.add(1n, ask_len(t))

def place_match_le(+hit: Bool, +r: Nat, +n: Nat, ih: {Nat.is_le(r, n) == True{} : Bool}) -> {Nat.is_le(place_match(hit, r), Nat.add(1n, n)) == True{} : Bool}:
  match hit:
    case True{}:
      {==}
    case False{}:
      ih

def place_alone_le(+q: +List<Ask>) -> {Nat.is_le(place_alone(q), ask_len(q)) == True{} : Bool}:
  match q:
    case Nil{}:
      {==}
    case Con{Ask{id, want, mem, fl, ls, alone, gated, lend, left}, t}:
      place_match_le(Bool.not(alone), place_alone(t), ask_len(t), place_alone_le(t))

def place_leaf_le(+q: +List<Ask>) -> {Nat.is_le(place_leaf(q), ask_len(q)) == True{} : Bool}:
  match q:
    case Nil{}:
      {==}
    case Con{Ask{id, want, mem, fl, ls, alone, gated, lend, left}, t}:
      place_match_le(lend, place_leaf(t), ask_len(t), place_leaf_le(t))

def place_lend_le(+q: +List<Ask>, +nl: Nat) -> {Nat.is_le(place_lend(q, nl), ask_len(q)) == True{} : Bool}:
  match q:
    case Nil{}:
      {==}
    case Con{Ask{id, want, mem, fl, ls, alone, gated, lend, left}, t}:
      place_match_le(Bool.and(lend, Nat.is_lt(left, nl)), place_lend(t, nl), ask_len(t), place_lend_le(t, nl))

law place_within_bounds:
  for +q: +List<Ask>
  for +alone: Bool
  for +lend: Bool
  for +left: Nat
  {Nat.is_le(place_index(q, alone, lend, left), ask_len(q)) == True{} : Bool}

def place_within_bounds(q, alone, lend, left):
  match alone:
    case True{}:
      place_alone_le(q)
    case False{}:
      match lend:
        case False{}:
          place_leaf_le(q)
        case True{}:
          place_lend_le(q, left)

def clamp_le_pos.go(+x: Nat, +c: Nat, +f: Bool, hx: {Nat.is_le(x, 1n+c) == True{} : Bool}) -> {Nat.is_le(if_nat(f, x, 1n), 1n+c) == True{} : Bool}:
  match f:
    case True{}:
      hx
    case False{}:
      is_le_zero_l(c)

def clamp_le_pos(+v: Nat, +c: Nat) -> {Nat.is_le(clamp_positive(v, 1n+c), 1n+c) == True{} : Bool}:
  +h = cap_never_exceeds_ceiling(v, c)
  clamp_le_pos.go(cap_ceiling(v, 1n+c), c, Nat.is_le(1n, cap_ceiling(v, 1n+c)), h)

law compile_budget_bounded_by_cores:
  for +c: Nat
  for +m: Nat
  {Nat.is_le(cb_want(compile_budget(1n+c, m)), 1n+c) == True{} : Bool}

def compile_budget_bounded_by_cores(c, m):
  match m:
    case 0n:
      clamp_le_pos(4n, c)
    case 1n+m1:
      clamp_le_pos(Nat.div(1n+m1, 4096n), c)

law compile_budget_at_least_one:
  for +c: Nat
  for +m: Nat
  {Nat.is_le(1n, cb_want(compile_budget(c, m))) == True{} : Bool}

def compile_budget_at_least_one(c, m):
  match m:
    case 0n:
      clamp_always_positive(4n, pos_nat(c))
    case 1n+m1:
      clamp_always_positive(Nat.div(1n+m1, 4096n), pos_nat(c))

law killed_self_signal_never_outside:
  for +bounded: Bool
  for +is_sigkill: Bool
  for +code: Nat
  {killed_from_outside(True{}, bounded, is_sigkill, code) == False{} : Bool}

def killed_self_signal_never_outside(bounded, is_sigkill, code):
  {==}

law killed_bounded_never_outside:
  for +sent_signal: Bool
  for +is_sigkill: Bool
  for +code: Nat
  {killed_from_outside(sent_signal, True{}, is_sigkill, code) == False{} : Bool}

def killed_bounded_never_outside(sent_signal, is_sigkill, code):
  match sent_signal:
    case True{}:
      {==}
    case False{}:
      {==}

def lease_look_mono.go(+at: Nat, +alt: Nat, +cond: Bool) -> {Nat.is_le(at, if_nat(cond, max_nat(at, alt), at)) == True{} : Bool}:
  match cond:
    case True{}:
      max_ge_l(at, alt)
    case False{}:
      is_le_refl(at)

law lease_look_monotone:
  for +at: Nat
  for +now: Nat
  for +looked: Nat
  {Nat.is_le(at, lease_look_at(at, now, looked)) == True{} : Bool}

def lease_look_monotone(at, now, looked):
  lease_look_mono.go(at, Nat.sub(now, 10000n), Nat.is_gt(Nat.sub(now, looked), 20000n))

law lease_remaining_zero_past_due:
  for +due: Nat
  for +now: Nat
  for h: {Nat.is_le(due, now) == True{} : Bool}
  {lease_remaining_ms(due, now) == 0n : Nat}

def lease_remaining_zero_past_due(due, now, h):
  sub_zero_when_le(due, now, h)

# --- Pool Kernel Laws: Suite minimum bounds ---

def add_one_ge_self(+cur: Nat) -> {Nat.is_le(cur, Nat.add(cur, 1n)) == True{} : Bool}:
  match cur:
    case 0n:
      {==}
    case 1n+p:
      add_one_ge_self(p)

def find_liveness_go_ge_cur(+rem: Nat, +done: Bool, +walls: +List<Nat>, +idle: Nat, +cur: Nat)
  -> {Nat.is_le(cur, find_liveness_go(rem, done, walls, idle, cur)) == True{} : Bool}:
  match rem done:
    case r0 True{}:
      is_le_refl(cur)
    case 0n False{}:
      is_le_refl(cur)
    case 1n+r False{}:
      is_le_trans(
        cur,
        Nat.add(cur, 1n),
        find_liveness_go(
          r,
          keeps_finishing_desc(lpt_ends_desc(walls, replicate_zero(pos_nat(Nat.add(cur, 1n))), []), idle),
          walls,
          idle,
          Nat.add(cur, 1n),
        ),
        add_one_ge_self(cur),
        find_liveness_go_ge_cur(
          r,
          keeps_finishing_desc(lpt_ends_desc(walls, replicate_zero(pos_nat(Nat.add(cur, 1n))), []), idle),
          walls,
          idle,
          Nat.add(cur, 1n),
        ),
      )

law suite_minimum_at_least_one:
  for +walls: +List<Nat>
  for +want: Nat
  for +idle: Nat
  {Nat.is_le(1n, suite_minimum(walls, want, idle)) == True{} : Bool}

def suite_minimum_at_least_one(walls, want, idle):
  match walls:
    case Nil{}:
      {==}
    case Con{h, t}:
      find_liveness_go_ge_cur(
        Nat.sub(min_nat(pos_nat(want), nat_list_len(h <> t)), 1n),
        keeps_finishing_desc(lpt_ends_desc(h <> t, replicate_zero(1n), []), idle),
        h <> t,
        idle,
        1n,
      )

def add_one_ge_one(+x: Nat) -> {Nat.is_le(1n, Nat.add(x, 1n)) == True{} : Bool}:
  match x:
    case 0n:
      {==}
    case 1n+p:
      is_le_zero_l(Nat.add(p, 1n))

def if_nat_ge_one_both(+cond: Bool, +a: Nat, +b: Nat, +ha: {Nat.is_le(1n, a) == True{} : Bool}, +hb: {Nat.is_le(1n, b) == True{} : Bool}) -> {Nat.is_le(1n, if_nat(cond, a, b)) == True{} : Bool}:
  match cond:
    case True{}:
      ha
    case False{}:
      hb

def find_within_go_ge_one(
  +steps: Nat,
  +phase: Bool,
  +hit: Bool,
  +walls: +List<Nat>,
  +target: Nat,
  +cur: Nat,
  +wall: Nat,
  +bt: Nat,
  +bw: Nat,
  +hb: Bool,
  +hc: {Nat.is_le(1n, cur) == True{} : Bool},
  +hb_t: {Nat.is_le(1n, bt) == True{} : Bool},
) -> {Nat.is_le(1n, find_within_go(steps, phase, hit, walls, target, cur, wall, bt, bw, hb)) == True{} : Bool}:
  match steps phase hit:
    case s0 False{} True{}:
      hc
    case 0n True{} h0:
      hb_t
    case 0n False{} False{}:
      hb_t
    case 1n+s True{} h0:
      find_within_go_ge_one(
        s,
        False{},
        False{},
        walls,
        target,
        cur,
        lpt_makespan(walls, cur),
        bt,
        bw,
        hb,
        hc,
        hb_t,
      )
    case 1n+s False{} False{}:
      find_within_go_ge_one(
        s,
        Nat.is_gt(wall, target),
        Nat.is_le(wall, target),
        walls,
        target,
        if_nat(Nat.is_le(wall, target), cur, Nat.add(cur, 1n)),
        wall,
        find_within_next_t(Bool.or(Bool.not(hb), Nat.is_lt(wall, bw)), cur, bt),
        find_within_next_w(Bool.or(Bool.not(hb), Nat.is_lt(wall, bw)), wall, bw),
        True{},
        if_nat_ge_one_both(Nat.is_le(wall, target), cur, Nat.add(cur, 1n), hc, add_one_ge_one(cur)),
        if_nat_ge_one_both(Bool.or(Bool.not(hb), Nat.is_lt(wall, bw)), cur, bt, hc, hb_t),
      )

law fewest_threads_at_least_one:
  for +walls: +List<Nat>
  for +want: Nat
  for +target: Nat
  {Nat.is_le(1n, fewest_threads_within(walls, want, target)) == True{} : Bool}

def fewest_threads_at_least_one(walls, want, target):
  match walls:
    case Nil{}:
      {==}
    case Con{h, t}:
      find_within_go_ge_one(
        Nat.add(Nat.mul(min_nat(pos_nat(want), nat_list_len(h <> t)), 2n), 1n),
        True{},
        False{},
        h <> t,
        target,
        1n,
        0n,
        1n,
        0n,
        False{},
        {==},
        {==},
      )

def opt_liveness_ge_one(+has_idle: Bool, +ws: +List<Nat>, +cap: Nat, +idle_ms: Nat) -> {Nat.is_le(1n, opt_liveness(has_idle, ws, cap, idle_ms)) == True{} : Bool}:
  match has_idle:
    case False{}:
      {==}
    case True{}:
      suite_minimum_at_least_one(ws, cap, idle_ms)

def whole_suite_small_ge_one(
  +small: Bool,
  +ws: +List<Nat>,
  +want: Nat,
  +has_idle: Bool,
  +idle_ms: Nat,
  +has_aging: Bool,
  +aging_ms: Nat,
) -> {Nat.is_le(1n, whole_suite_small(small, ws, want, has_idle, idle_ms, has_aging, aging_ms)) == True{} : Bool}:
  match small:
    case True{}:
      {==}
    case False{}:
      is_le_trans(
        1n,
        opt_liveness(has_idle, ws, min_nat(want, nat_list_len(ws)), idle_ms),
        max_nat(
          opt_liveness(has_idle, ws, min_nat(want, nat_list_len(ws)), idle_ms),
          opt_floor(has_aging, ws, min_nat(want, nat_list_len(ws)), aging_ms),
        ),
        opt_liveness_ge_one(has_idle, ws, min_nat(want, nat_list_len(ws)), idle_ms),
        max_ge_l(
          opt_liveness(has_idle, ws, min_nat(want, nat_list_len(ws)), idle_ms),
          opt_floor(has_aging, ws, min_nat(want, nat_list_len(ws)), aging_ms),
        ),
      )

law whole_suite_min_at_least_one:
  for +walls: +List<Nat>
  for +want: Nat
  for +has_idle: Bool
  for +idle_ms: Nat
  for +has_aging: Bool
  for +aging_ms: Nat
  {Nat.is_le(1n, whole_suite_minimum(walls, want, has_idle, idle_ms, has_aging, aging_ms)) == True{} : Bool}

def whole_suite_min_at_least_one(walls, want, has_idle, idle_ms, has_aging, aging_ms):
  match walls:
    case Nil{}:
      {==}
    case Con{h, t}:
      whole_suite_small_ge_one(Nat.is_le(want, 1n), h <> t, want, has_idle, idle_ms, has_aging, aging_ms)

law suite_wall_empty_is_zero:
  for +threads: Nat
  {suite_wall([], threads) == 0n : Nat}

def suite_wall_empty_is_zero(threads):
  {==}
