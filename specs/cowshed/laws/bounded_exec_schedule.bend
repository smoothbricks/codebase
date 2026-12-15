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
# 2. `pool-kernel.ts` (outputNeutral — pool admission, memory scaling, staging, retry, LPT):
#    charge_at, tokens_fitting, admit_queue, place_index, staging_slots_grant,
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

# --- 2. KiB-normalized proportional & affine memory scaling (pool-kernel) ---------------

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
      ceil_div(Nat.mul(peak_kib, tokens), measured)

def charge_proportional(+peak_kib: Nat, +measured: Nat, +tokens: Nat) -> Nat:
  match measured:
    case 0n:
      peak_kib
    case 1n+m:
      charge_scaled(peak_kib, 1n+m, tokens, Nat.is_le(tokens, 1n+m))

# KiB charged for `tokens` workers:
# - When `per_token_kib > 0` (affine model): `base_kib + per_token_kib * tokens`.
# - When `per_token_kib == 0` (proportional/flat model): `peak_kib` when `measured == 0` or
#   `tokens <= measured`, else `ceil(peak_kib * tokens / measured)`.
def charge_at(+peak_kib: Nat, +measured: Nat, +base_kib: Nat, +per_token_kib: Nat, +tokens: Nat) -> Nat:
  match per_token_kib:
    case 0n:
      charge_proportional(peak_kib, measured, tokens)
    case 1n+pt:
      Nat.add(base_kib, Nat.mul(1n+pt, tokens))

# Minimum single-token KiB charge required to admit a request.
def ask_min_kib(+peak_kib: Nat, +base_kib: Nat, +per_token_kib: Nat) -> Nat:
  match per_token_kib:
    case 0n:
      peak_kib
    case 1n+pt:
      Nat.add(base_kib, 1n+pt)

def fit_scaled(+peak_kib: Nat, +measured: Nat, +most: Nat, +room_kib: Nat, flat: Bool) -> Nat:
  match flat:
    case True{}:
      most
    case False{}:
      min_nat(most, Nat.div(Nat.mul(room_kib, measured), peak_kib))

def fit_in_room(+peak_kib: Nat, +measured: Nat, +most: Nat, +room_kib: Nat, fits: Bool) -> Nat:
  match fits:
    case False{}:
      0n
    case True{}:
      fit_scaled(
        peak_kib,
        measured,
        most,
        room_kib,
        Bool.or(
          Bool.or(Nat.is_eq(measured, 0n), Nat.is_eq(peak_kib, 0n)),
          Nat.is_le(most, measured),
        ),
      )

def fit_affine(+base_kib: Nat, +pt: Nat, +most: Nat, +room_kib: Nat, fits: Bool) -> Nat:
  match fits:
    case False{}:
      0n
    case True{}:
      min_nat(most, Nat.div(Nat.sub(room_kib, base_kib), 1n+pt))

# Maximum tokens up to `most` whose KiB charge fits within `room_kib`; 0 if 1 token exceeds `room_kib`.
def tokens_fitting(
  +peak_kib: Nat,
  +measured: Nat,
  +base_kib: Nat,
  +per_token_kib: Nat,
  +most: Nat,
  +room_kib: Nat,
) -> Nat:
  match per_token_kib:
    case 0n:
      fit_in_room(peak_kib, measured, most, room_kib, Nat.is_le(peak_kib, room_kib))
    case 1n+pt:
      fit_affine(base_kib, pt, most, room_kib, Nat.is_le(Nat.add(base_kib, 1n+pt), room_kib))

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

# --- 4. Unified CPU + KiB Memory pool admission with optional WaitMemory backfill -------

type Ask is Data:
  Ask{
    id: Nat,
    want: Nat,
    peak_kib: Nat,
    measured: Nat,
    base_kib: Nat,
    per_token_kib: Nat,
    alone: Bool,
    lend: Bool,
    left: Nat,
  }

type Grant is Data:
  Grant{id: Nat, tokens: Nat, charge_kib: Nat, oversized: Bool}

type WaitReason is Data:
  WaitNone{}
  WaitCpu{}
  WaitMemory{}
  WaitAlone{}
  WaitSettle{}

type AdmitResult is Data:
  AdmitResult{grants: +List<Grant>, waiting: WaitReason, free: Nat, held_kib: Nat}

type Step is Data:
  Stop{reason: WaitReason}
  Take{grant: Grant, stop_after: Bool}

def ar_grants(r: AdmitResult) -> +List<Grant>:
  match r:
    case AdmitResult{g, w, f, hm}:
      g

def ar_free(r: AdmitResult) -> Nat:
  match r:
    case AdmitResult{g, w, f, hm}:
      f

def ar_cons(+g: Grant, r: AdmitResult) -> AdmitResult:
  match r:
    case AdmitResult{gs, w, f, hm}:
      AdmitResult{g <> gs, w, f, hm}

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

def oversized_tokens(+most: Nat, +measured: Nat, +per_token_kib: Nat) -> Nat:
  match measured per_token_kib:
    case 0n 0n:
      most
    case 0n 1n+pt:
      1n
    case 1n+m ptk:
      1n

def decide_tokens(
  +peak_kib: Nat,
  +measured: Nat,
  +base_kib: Nat,
  +per_token_kib: Nat,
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
          oversized_tokens(most, measured, per_token_kib)
        case False{}:
          tokens_fitting(peak_kib, measured, base_kib, per_token_kib, most, room_kib)

def decide_charge(
  +peak_kib: Nat,
  +measured: Nat,
  +base_kib: Nat,
  +per_token_kib: Nat,
  +tokens: Nat,
  has_mem: Bool,
) -> Nat:
  match has_mem:
    case False{}:
      0n
    case True{}:
      charge_at(peak_kib, measured, base_kib, per_token_kib, tokens)

def make_take(
  +id: Nat,
  +peak_kib: Nat,
  +measured: Nat,
  +base_kib: Nat,
  +per_token_kib: Nat,
  +alone: Bool,
  +has_mem: Bool,
  +oversized: Bool,
  +toks: Nat,
) -> Step:
  Take{Grant{id, toks, decide_charge(peak_kib, measured, base_kib, per_token_kib, toks, has_mem), oversized}, alone}

def step_with_cpu(
  +id: Nat,
  +peak_kib: Nat,
  +measured: Nat,
  +base_kib: Nat,
  +per_token_kib: Nat,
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
        peak_kib,
        measured,
        base_kib,
        per_token_kib,
        alone,
        has_mem,
        oversized,
        decide_tokens(peak_kib, measured, base_kib, per_token_kib, 1n+m, room_kib, has_mem, oversized),
      )

def step_with_mem(
  +id: Nat,
  +want: Nat,
  +peak_kib: Nat,
  +measured: Nat,
  +base_kib: Nat,
  +per_token_kib: Nat,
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
      step_with_cpu(id, peak_kib, measured, base_kib, per_token_kib, alone, has_mem, oversized, room_kib, min_nat(want, free))

def step_check_mem(
  +id: Nat,
  +want: Nat,
  +peak_kib: Nat,
  +measured: Nat,
  +base_kib: Nat,
  +per_token_kib: Nat,
  +alone: Bool,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +min_kib: Nat,
  +oversized: Bool,
  +room_kib: Nat,
) -> Step:
  step_with_mem(
    id,
    want,
    peak_kib,
    measured,
    base_kib,
    per_token_kib,
    alone,
    free,
    has_mem,
    oversized,
    room_kib,
    Bool.and(
      has_mem,
      Bool.and(Nat.is_gt(Nat.add(min_kib, held_kib), cap_kib), Bool.not(Bool.and(oversized, Nat.is_eq(held_kib, 0n)))),
    ),
  )

def step_with_settle(
  +id: Nat,
  +want: Nat,
  +peak_kib: Nat,
  +measured: Nat,
  +base_kib: Nat,
  +per_token_kib: Nat,
  +alone: Bool,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  settle_blocked: Bool,
) -> Step:
  match settle_blocked:
    case True{}:
      Stop{WaitSettle{}}
    case False{}:
      step_check_mem(
        id,
        want,
        peak_kib,
        measured,
        base_kib,
        per_token_kib,
        alone,
        free,
        has_mem,
        cap_kib,
        held_kib,
        ask_min_kib(peak_kib, base_kib, per_token_kib),
        Bool.and(has_mem, Nat.is_gt(ask_min_kib(peak_kib, base_kib, per_token_kib), cap_kib)),
        Nat.sub(cap_kib, held_kib),
      )

def step_with_alone(
  +id: Nat,
  +want: Nat,
  +peak_kib: Nat,
  +measured: Nat,
  +base_kib: Nat,
  +per_token_kib: Nat,
  +alone: Bool,
  +lend: Bool,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +lendable: Bool,
  alone_blocked: Bool,
) -> Step:
  match alone_blocked:
    case True{}:
      Stop{WaitAlone{}}
    case False{}:
      step_with_settle(
        id,
        want,
        peak_kib,
        measured,
        base_kib,
        per_token_kib,
        alone,
        free,
        has_mem,
        cap_kib,
        held_kib,
        Bool.and(lend, Bool.not(lendable)),
      )

def admit_step(
  req: Ask,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +lendable: Bool,
) -> Step:
  match req:
    case Ask{+id, +want, +peak_kib, +measured, +base_kib, +per_token_kib, +alone, +lend, +left}:
      step_with_alone(
        id,
        want,
        peak_kib,
        measured,
        base_kib,
        per_token_kib,
        alone,
        lend,
        free,
        has_mem,
        cap_kib,
        held_kib,
        lendable,
        Bool.and(alone, Nat.is_gt(holders, 0n)),
      )

def is_wait_memory(w: WaitReason) -> Bool:
  match w:
    case WaitMemory{}:
      True{}
    case WaitNone{}:
      False{}
    case WaitCpu{}:
      False{}
    case WaitAlone{}:
      False{}
    case WaitSettle{}:
      False{}

def can_backfill_stop(+allow_backfill: Bool, +reason: WaitReason) -> Bool:
  Bool.and(allow_backfill, is_wait_memory(reason))

def admit_after(
  +rest: +List<Ask>,
  st: Step,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +lendable: Bool,
  +allow_backfill: Bool,
  +wait_acc: WaitReason,
) -> AdmitResult:
  match rest:
    case Nil{}:
      match st:
        case Stop{reason}:
          AdmitResult{[], first_wait(wait_acc, reason), free, held_kib}
        case Take{Grant{+id, +toks, +chg, +ov}, stop_after}:
          AdmitResult{[Grant{id, toks, chg, ov}], wait_acc, Nat.sub(free, toks), Nat.add(held_kib, chg)}
    case Con{+next_req, +next_rest}:
      match st:
        case Stop{+reason}:
          match reason allow_backfill:
            case WaitMemory{} True{}:
              admit_after(
                next_rest,
                admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, lendable),
                free,
                has_mem,
                cap_kib,
                held_kib,
                holders,
                lendable,
                True{},
                first_wait(wait_acc, WaitMemory{}),
              )
            case WaitMemory{} False{}:
              AdmitResult{[], first_wait(wait_acc, WaitMemory{}), free, held_kib}
            case WaitNone{} bf0:
              AdmitResult{[], first_wait(wait_acc, WaitNone{}), free, held_kib}
            case WaitCpu{} bf0:
              AdmitResult{[], first_wait(wait_acc, WaitCpu{}), free, held_kib}
            case WaitAlone{} bf0:
              AdmitResult{[], first_wait(wait_acc, WaitAlone{}), free, held_kib}
            case WaitSettle{} bf0:
              AdmitResult{[], first_wait(wait_acc, WaitSettle{}), free, held_kib}
        case Take{Grant{+id, +toks, +chg, +ov}, stop_after}:
          match stop_after:
            case True{}:
              AdmitResult{[Grant{id, toks, chg, ov}], first_wait(wait_acc, WaitAlone{}), Nat.sub(free, toks), Nat.add(held_kib, chg)}
            case False{}:
              ar_cons(
                Grant{id, toks, chg, ov},
                admit_after(
                  next_rest,
                  admit_step(
                    next_req,
                    Nat.sub(free, toks),
                    has_mem,
                    cap_kib,
                    Nat.add(held_kib, chg),
                    Nat.add(holders, 1n),
                    lendable,
                  ),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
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
  +lendable: Bool,
  +allow_backfill: Bool,
) -> AdmitResult:
  match queue:
    case Nil{}:
      AdmitResult{[], WaitNone{}, free, held_kib}
    case Con{+req, +rest}:
      admit_after(
        rest,
        admit_step(req, free, has_mem, cap_kib, held_kib, holders, lendable),
        free,
        has_mem,
        cap_kib,
        held_kib,
        holders,
        lendable,
        allow_backfill,
        WaitNone{},
      )

def admit_when_alone(queue: +List<Ask>, +free: Nat, +held_kib: Nat) -> AdmitResult:
  match queue:
    case Nil{}:
      AdmitResult{[], WaitNone{}, free, held_kib}
    case Con{h, t}:
      AdmitResult{[], WaitAlone{}, free, held_kib}

def admit_queue(
  +queue: +List<Ask>,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  alone_held: Bool,
  +lendable: Bool,
  +allow_backfill: Bool,
) -> AdmitResult:
  match alone_held:
    case True{}:
      admit_when_alone(queue, free, held_kib)
    case False{}:
      admit_loop(queue, free, has_mem, cap_kib, held_kib, holders, lendable, allow_backfill)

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
    case Con{Ask{id, want, pk, m, bk, ptk, alone, lend, left}, t}:
      place_match(Bool.not(alone), place_alone(t))

def place_leaf(queue: +List<Ask>) -> Nat:
  match queue:
    case Nil{}:
      0n
    case Con{Ask{id, want, pk, m, bk, ptk, alone, lend, left}, t}:
      place_match(lend, place_leaf(t))

def place_lend(queue: +List<Ask>, +new_left: Nat) -> Nat:
  match queue:
    case Nil{}:
      0n
    case Con{Ask{id, want, pk, m, bk, ptk, alone, lend, left}, t}:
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

# --- Pool Kernel Laws: charge_at & tokens_fitting ---

law charge_flat_unmeasured:
  for +peak_kib: Nat
  for +base_kib: Nat
  for +tokens: Nat
  {charge_at(peak_kib, 0n, base_kib, 0n, tokens) == peak_kib : Nat}

def charge_flat_unmeasured(peak_kib, base_kib, tokens):
  {==}

law charge_affine_exact:
  for +peak_kib: Nat
  for +measured: Nat
  for +base_kib: Nat
  for +pt: Nat
  for +tokens: Nat
  {charge_at(peak_kib, measured, base_kib, 1n+pt, tokens) == Nat.add(base_kib, Nat.mul(1n+pt, tokens)) : Nat}

def charge_affine_exact(peak_kib, measured, base_kib, pt, tokens):
  {==}

law fitting_zero_over_room:
  for +peak_kib: Nat
  for +measured: Nat
  for +base_kib: Nat
  for +most: Nat
  for +room_kib: Nat
  for h: {Nat.is_le(peak_kib, room_kib) == False{} : Bool}
  {tokens_fitting(peak_kib, measured, base_kib, 0n, most, room_kib) == 0n : Nat}

def fitting_zero_over_room(peak_kib, measured, base_kib, most, room_kib, h):
  Equal.cong(Bool, Nat, b => fit_in_room(peak_kib, measured, most, room_kib, b), Nat.is_le(peak_kib, room_kib), False{}, h)

def fit_scaled_le_most(+peak_kib: Nat, +measured: Nat, +most: Nat, +room_kib: Nat, +flat: Bool) -> {Nat.is_le(fit_scaled(peak_kib, measured, most, room_kib, flat), most) == True{} : Bool}:
  match flat:
    case True{}:
      is_le_refl(most)
    case False{}:
      min_le_l(most, Nat.div(Nat.mul(room_kib, measured), peak_kib))

def fit_in_room_le_most(+peak_kib: Nat, +measured: Nat, +most: Nat, +room_kib: Nat, +fits: Bool) -> {Nat.is_le(fit_in_room(peak_kib, measured, most, room_kib, fits), most) == True{} : Bool}:
  match fits:
    case False{}:
      is_le_zero_l(most)
    case True{}:
      fit_scaled_le_most(
        peak_kib,
        measured,
        most,
        room_kib,
        Bool.or(
          Bool.or(Nat.is_eq(measured, 0n), Nat.is_eq(peak_kib, 0n)),
          Nat.is_le(most, measured),
        ),
      )

def fit_affine_le_most(+base_kib: Nat, +pt: Nat, +most: Nat, +room_kib: Nat, +fits: Bool) -> {Nat.is_le(fit_affine(base_kib, pt, most, room_kib, fits), most) == True{} : Bool}:
  match fits:
    case False{}:
      is_le_zero_l(most)
    case True{}:
      min_le_l(most, Nat.div(Nat.sub(room_kib, base_kib), 1n+pt))

law fitting_never_exceeds_most:
  for +peak_kib: Nat
  for +measured: Nat
  for +base_kib: Nat
  for +per_token_kib: Nat
  for +most: Nat
  for +room_kib: Nat
  {Nat.is_le(tokens_fitting(peak_kib, measured, base_kib, per_token_kib, most, room_kib), most) == True{} : Bool}

def fitting_never_exceeds_most(peak_kib, measured, base_kib, per_token_kib, most, room_kib):
  match per_token_kib:
    case 0n:
      fit_in_room_le_most(peak_kib, measured, most, room_kib, Nat.is_le(peak_kib, room_kib))
    case 1n+pt:
      fit_affine_le_most(base_kib, pt, most, room_kib, Nat.is_le(Nat.add(base_kib, 1n+pt), room_kib))

# --- Pool Kernel Laws: admit_queue conservation, alone exclusivity, want bound ---

def sum_granted(gs: +List<Grant>) -> Nat:
  match gs:
    case Nil{}:
      0n
    case Con{Grant{id, tokens, charge_kib, oversized}, t}:
      Nat.add(tokens, sum_granted(t))

def step_tokens(st: Step) -> Nat:
  match st:
    case Stop{reason}:
      0n
    case Take{Grant{id, toks, chg, ov}, stop_after}:
      toks

def oversized_tokens_le_most(+most: Nat, +measured: Nat, +per_token_kib: Nat) -> {Nat.is_le(oversized_tokens(1n+most, measured, per_token_kib), 1n+most) == True{} : Bool}:
  match measured per_token_kib:
    case 0n 0n:
      is_le_refl(1n+most)
    case 0n 1n+pt:
      is_le_zero_l(most)
    case 1n+m ptk:
      is_le_zero_l(most)

def decide_tokens_le_most(+peak_kib: Nat, +measured: Nat, +base_kib: Nat, +per_token_kib: Nat, +most: Nat, +room_kib: Nat, +has_mem: Bool, +oversized: Bool)
  -> {Nat.is_le(decide_tokens(peak_kib, measured, base_kib, per_token_kib, 1n+most, room_kib, has_mem, oversized), 1n+most) == True{} : Bool}:
  match has_mem:
    case False{}:
      is_le_refl(1n+most)
    case True{}:
      match oversized:
        case True{}:
          oversized_tokens_le_most(most, measured, per_token_kib)
        case False{}:
          fitting_never_exceeds_most(peak_kib, measured, base_kib, per_token_kib, 1n+most, room_kib)

def step_with_cpu_le(+id: Nat, +peak_kib: Nat, +measured: Nat, +base_kib: Nat, +per_token_kib: Nat, +alone: Bool, +has_mem: Bool, +oversized: Bool, +room_kib: Nat, +most: Nat)
  -> {Nat.is_le(step_tokens(step_with_cpu(id, peak_kib, measured, base_kib, per_token_kib, alone, has_mem, oversized, room_kib, most)), most) == True{} : Bool}:
  match most:
    case 0n:
      {==}
    case 1n+m:
      decide_tokens_le_most(peak_kib, measured, base_kib, per_token_kib, m, room_kib, has_mem, oversized)

def step_with_mem_le_bound(+id: Nat, +want: Nat, +peak_kib: Nat, +measured: Nat, +base_kib: Nat, +per_token_kib: Nat, +alone: Bool, +free: Nat, +has_mem: Bool, +oversized: Bool, +room_kib: Nat, +mem_blocked: Bool, +bound: Nat,
  le_mb: {Nat.is_le(min_nat(want, free), bound) == True{} : Bool})
  -> {Nat.is_le(step_tokens(step_with_mem(id, want, peak_kib, measured, base_kib, per_token_kib, alone, free, has_mem, oversized, room_kib, mem_blocked)), bound) == True{} : Bool}:
  match mem_blocked:
    case True{}:
      is_le_zero_l(bound)
    case False{}:
      is_le_trans(
        step_tokens(step_with_cpu(id, peak_kib, measured, base_kib, per_token_kib, alone, has_mem, oversized, room_kib, min_nat(want, free))),
        min_nat(want, free),
        bound,
        step_with_cpu_le(id, peak_kib, measured, base_kib, per_token_kib, alone, has_mem, oversized, room_kib, min_nat(want, free)),
        le_mb)

def step_with_settle_le_bound(+id: Nat, +want: Nat, +peak_kib: Nat, +measured: Nat, +base_kib: Nat, +per_token_kib: Nat, +alone: Bool, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +settle_blocked: Bool, +bound: Nat,
  le_mb: {Nat.is_le(min_nat(want, free), bound) == True{} : Bool})
  -> {Nat.is_le(step_tokens(step_with_settle(id, want, peak_kib, measured, base_kib, per_token_kib, alone, free, has_mem, cap_kib, held_kib, settle_blocked)), bound) == True{} : Bool}:
  match settle_blocked:
    case True{}:
      is_le_zero_l(bound)
    case False{}:
      +min_kib = ask_min_kib(peak_kib, base_kib, per_token_kib)
      +oversized = Bool.and(has_mem, Nat.is_gt(min_kib, cap_kib))
      +room_kib = Nat.sub(cap_kib, held_kib)
      +mem_blocked = Bool.and(
        has_mem,
        Bool.and(Nat.is_gt(Nat.add(min_kib, held_kib), cap_kib), Bool.not(Bool.and(oversized, Nat.is_eq(held_kib, 0n)))),
      )
      step_with_mem_le_bound(id, want, peak_kib, measured, base_kib, per_token_kib, alone, free, has_mem, oversized, room_kib, mem_blocked, bound, le_mb)

def step_with_alone_le_bound(+id: Nat, +want: Nat, +peak_kib: Nat, +measured: Nat, +base_kib: Nat, +per_token_kib: Nat, +alone: Bool, +lend: Bool, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +lendable: Bool, +alone_blocked: Bool, +bound: Nat,
  le_mb: {Nat.is_le(min_nat(want, free), bound) == True{} : Bool})
  -> {Nat.is_le(step_tokens(step_with_alone(id, want, peak_kib, measured, base_kib, per_token_kib, alone, lend, free, has_mem, cap_kib, held_kib, lendable, alone_blocked)), bound) == True{} : Bool}:
  match alone_blocked:
    case True{}:
      is_le_zero_l(bound)
    case False{}:
      step_with_settle_le_bound(id, want, peak_kib, measured, base_kib, per_token_kib, alone, free, has_mem, cap_kib, held_kib, Bool.and(lend, Bool.not(lendable)), bound, le_mb)

def admit_step_le_free(+req: Ask, +free: Nat, +has_mem: Bool, +cap_kib: Nat, +held_kib: Nat, +holders: Nat, +lendable: Bool)
  -> {Nat.is_le(step_tokens(admit_step(req, free, has_mem, cap_kib, held_kib, holders, lendable)), free) == True{} : Bool}:
  match req:
    case Ask{id, want, pk, m, bk, ptk, alone, lend, left}:
      step_with_alone_le_bound(id, want, pk, m, bk, ptk, alone, lend, free, has_mem, cap_kib, held_kib, lendable, Bool.and(alone, Nat.is_gt(holders, 0n)), free, min_le_r(want, free))

def ar_cons_conserved(+id: Nat, +toks: Nat, +ch: Nat, +ov: Bool, +r: AdmitResult, +free: Nat,
  +le_tf: {Nat.is_le(toks, free) == True{} : Bool},
  ih: {Nat.add(sum_granted(ar_grants(r)), ar_free(r)) == Nat.sub(free, toks) : Nat})
  -> {Nat.add(sum_granted(ar_grants(ar_cons(Grant{id, toks, ch, ov}, r))), ar_free(ar_cons(Grant{id, toks, ch, ov}, r))) == free : Nat}:
  match r:
    case AdmitResult{gs, w, rf, hm}:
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
  +lendable: Bool,
  +allow_backfill: Bool,
  +wait_acc: WaitReason,
  +le_sf: {Nat.is_le(step_tokens(st), free) == True{} : Bool},
) -> {Nat.add(sum_granted(ar_grants(admit_after(rest, st, free, has_mem, cap_kib, held_kib, holders, lendable, allow_backfill, wait_acc))), ar_free(admit_after(rest, st, free, has_mem, cap_kib, held_kib, holders, lendable, allow_backfill, wait_acc))) == free : Nat}:
  match rest:
    case Nil{}:
      match st:
        case Stop{reason}:
          {==}
        case Take{Grant{id, toks, chg, ov}, stop_after}:
          Equal.trans(Nat,
            Nat.add(Nat.add(toks, 0n), Nat.sub(free, toks)),
            Nat.add(toks, Nat.sub(free, toks)),
            free,
            Equal.cong(Nat, Nat, x => Nat.add(x, Nat.sub(free, toks)), Nat.add(toks, 0n), toks, add_zero_r(toks)),
            add_sub_cancel(toks, free, le_sf))
    case Con{next_req, next_rest}:
      match st:
        case Stop{reason}:
          match reason allow_backfill:
            case WaitMemory{} True{}:
              admit_after_conserved(
                next_rest,
                admit_step(next_req, free, has_mem, cap_kib, held_kib, holders, lendable),
                free,
                has_mem,
                cap_kib,
                held_kib,
                holders,
                lendable,
                True{},
                first_wait(wait_acc, WaitMemory{}),
                admit_step_le_free(next_req, free, has_mem, cap_kib, held_kib, holders, lendable))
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
        case Take{Grant{id, toks, chg, ov}, stop_after}:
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
                admit_after(
                  next_rest,
                  admit_step(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), lendable),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
                  lendable,
                  allow_backfill,
                  wait_acc),
                free,
                le_sf,
                admit_after_conserved(
                  next_rest,
                  admit_step(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), lendable),
                  Nat.sub(free, toks),
                  has_mem,
                  cap_kib,
                  Nat.add(held_kib, chg),
                  Nat.add(holders, 1n),
                  lendable,
                  allow_backfill,
                  wait_acc,
                  admit_step_le_free(next_req, Nat.sub(free, toks), has_mem, cap_kib, Nat.add(held_kib, chg), Nat.add(holders, 1n), lendable)))

def admit_loop_conserved(
  +queue: +List<Ask>,
  +free: Nat,
  +has_mem: Bool,
  +cap_kib: Nat,
  +held_kib: Nat,
  +holders: Nat,
  +lendable: Bool,
  +allow_backfill: Bool,
) -> {Nat.add(sum_granted(ar_grants(admit_loop(queue, free, has_mem, cap_kib, held_kib, holders, lendable, allow_backfill))), ar_free(admit_loop(queue, free, has_mem, cap_kib, held_kib, holders, lendable, allow_backfill))) == free : Nat}:
  match queue:
    case Nil{}:
      {==}
    case Con{req, rest}:
      admit_after_conserved(
        rest,
        admit_step(req, free, has_mem, cap_kib, held_kib, holders, lendable),
        free,
        has_mem,
        cap_kib,
        held_kib,
        holders,
        lendable,
        allow_backfill,
        WaitNone{},
        admit_step_le_free(req, free, has_mem, cap_kib, held_kib, holders, lendable))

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
  for +lendable: Bool
  for +allow_backfill: Bool
  {Nat.add(sum_granted(ar_grants(admit_queue(q, free, has_mem, cap_kib, held_kib, holders, alone_held, lendable, allow_backfill))), ar_free(admit_queue(q, free, has_mem, cap_kib, held_kib, holders, alone_held, lendable, allow_backfill))) == free : Nat}

def admit_conserves_tokens(q, free, has_mem, cap_kib, held_kib, holders, alone_held, lendable, allow_backfill):
  match alone_held:
    case True{}:
      admit_when_alone_conserved(q, free, held_kib)
    case False{}:
      admit_loop_conserved(q, free, has_mem, cap_kib, held_kib, holders, lendable, allow_backfill)

law admit_blocks_when_alone_held:
  for +q: +List<Ask>
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +holders: Nat
  for +lendable: Bool
  for +allow_backfill: Bool
  {ar_grants(admit_queue(q, free, has_mem, cap_kib, held_kib, holders, True{}, lendable, allow_backfill)) == [] : +List<Grant>}

def admit_blocks_when_alone_held(q, free, has_mem, cap_kib, held_kib, holders, lendable, allow_backfill):
  match q:
    case Nil{}:
      {==}
    case Con{h, t}:
      {==}

law admit_alone_head_blocks_backfill:
  for +id: Nat
  for +want: Nat
  for +pk: Nat
  for +m: Nat
  for +bk: Nat
  for +ptk: Nat
  for +lend: Bool
  for +left: Nat
  for +rest: +List<Ask>
  for +free: Nat
  for +has_mem: Bool
  for +cap_kib: Nat
  for +held_kib: Nat
  for +hp: Nat
  for +lendable: Bool
  for +allow_backfill: Bool
  {ar_grants(admit_queue(Ask{id, want, pk, m, bk, ptk, True{}, lend, left} <> rest, free, has_mem, cap_kib, held_kib, 1n+hp, False{}, lendable, allow_backfill)) == [] : +List<Grant>}

def admit_alone_head_blocks_backfill(id, want, pk, m, bk, ptk, lend, left, rest, free, has_mem, cap_kib, held_kib, hp, lendable, allow_backfill):
  match rest allow_backfill:
    case Nil{} bf0:
      {==}
    case Con{nr, nrest} False{}:
      {==}
    case Con{nr, nrest} True{}:
      {==}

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
    case Con{Ask{id, want, pk, m, bk, ptk, alone, lend, left}, t}:
      place_match_le(Bool.not(alone), place_alone(t), ask_len(t), place_alone_le(t))

def place_leaf_le(+q: +List<Ask>) -> {Nat.is_le(place_leaf(q), ask_len(q)) == True{} : Bool}:
  match q:
    case Nil{}:
      {==}
    case Con{Ask{id, want, pk, m, bk, ptk, alone, lend, left}, t}:
      place_match_le(lend, place_leaf(t), ask_len(t), place_leaf_le(t))

def place_lend_le(+q: +List<Ask>, +nl: Nat) -> {Nat.is_le(place_lend(q, nl), ask_len(q)) == True{} : Bool}:
  match q:
    case Nil{}:
      {==}
    case Con{Ask{id, want, pk, m, bk, ptk, alone, lend, left}, t}:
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
