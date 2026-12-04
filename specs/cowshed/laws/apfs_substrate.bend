# The APFS substrate's three pure decision cores (specs/cowshed/01a_apfs.md,
# 02_workspaces.md "Re-adoption: space reclamation" & "Missing main image", and
# 16_build_volumes.md "Substrate" & "Targets and seeds"):
#
# 1. Unmount & detach grace escalation (`cowshed-apfs` src/detach_policy.rs):
#    how `MacOsApfsBackend::unmount_volume_unlocked` and `detach_device_checked` respond
#    to a failed attempt given `DetachIntent`, `UnmountMode`, whether the failure is a
#    busy/dissent refusal, and whether the grace window has expired. `WhenIdle` never
#    sleeps or forces; `WithinGrace` sleeps until grace expires and never forces;
#    non-dissent failures and failures already in `ForceAfterGrace` return immediately;
#    `Release` forces at most once after grace expires.
#
# 2. Re-adoption entry, missing-main build resolution, and build publication convergence
#    (`cowshed-core` src/storage/recovery/re_adopt_plan.rs):
#    - An unfinished `ReAdopt` intent always resumes its recorded replacement instead of
#      starting a second one.
#    - Missing-main recovery keeps the sole surviving `Linked main` build volume (never
#      minting under a dead recorded id), refuses multiple `Linked main` records as
#      integrity, refuses lingering recorded paths as conflict, and publishes empty only
#      when no surviving build exists and no recorded path lingers.
#    - Retained build publication requires a matching claim, converges on `PublishReplacement`
#      once published even if the retained build image is later lost, and discards any
#      unverifiable staged copy to publish empty when the retained build is lost before
#      publication.
#    - Empty-build slot publication never overwrites an unowned image, a foreign owner
#      record, or a published record whose image is missing.
#
# 3. Build volume adoption & resize capacity policy
#    (`cowshed-core` src/runtime/build_volumes/capacity_policy.rs):
#    - Adoption never shrinks either the landing volume or the target: the resulting
#      capacity is always `max(landing, target)`, growing only when `landing < target`.
#    - Resize checks `requested > current` before busy refusal and grows only when
#      strictly growing and idle.
#
# Check: bun bend2/main.ts apfs_substrate.bend --verdict
# Bound to the code by:
# - cowshed-apfs src/detach_policy/laws.rs
# - cowshed-core src/storage/recovery/re_adopt_plan/laws.rs
# - cowshed-core src/runtime/build_volumes/capacity_policy/laws.rs
import Base

# --- Core 1: Unmount & detach grace escalation -----------------------------------------

type Intent is Data:
  WhenIdle{}
  WithinGrace{}
  Release{}

type Mode is Data:
  Normal{}
  ForceAfterGrace{}

type DissentAction is Data:
  ReturnError{}
  SleepAndRetry{}
  ForceOnce{}

# --- Core 2: Re-adoption convergence & recovery ----------------------------------------

type IntentState is Data:
  NoIntent{}
  UnfinishedReAdopt{}
  CompletedReAdopt{}
  OtherIntent{}

type EntryAction is Data:
  ResumeRecorded{}
  StartFresh{}

type LinkedCount is Data:
  ZeroLinked{}
  OneLinked{}
  ManyLinked{}

type MissingBuildPlan is Data:
  NoBuild{}
  KeepSurviving{}
  PublishEmpty{}
  RefuseConflict{}
  RefuseIntegrity{}

type MainKind is Data:
  RetainedMain{}
  MissingMain{}

type MissingBuildKind is Data:
  MissingNone{}
  MissingEmpty{}
  MissingKept{}

type PublishPlan is Data:
  NothingToPublish{}
  PublishMissingEmpty{}
  SeedMissingKept{}
  PublishReplacement{}
  DiscardAndPublishEmpty{}
  RefuseClaimMismatch{}

type RecordState is Data:
  RecAbsent{}
  RecRegisteredOurs{}
  RecPublishedOurs{}
  RecForeign{}

type EmptySlotPlan is Data:
  CreateEmpty{}
  MountExisting{}
  RefuseUnownedImage{}
  RefuseForeignRecord{}
  RefuseMissingImage{}

type SwapPlan is Data:
  SwapPublish{}
  SwapAlreadyPublished{}
  SwapRefuseOccupied{}
  SwapRefuseMissing{}

# --- Core 3: Build volume capacity & resize policy -------------------------------------

type CapacityPlan is Data:
  KeepCurrent{}
  GrowToTarget{target: Nat}

type ResizeDecision is Data:
  RefuseNotGrowing{}
  RefuseBusy{}
  ResizeGrow{target: Nat}

# --- Bool & Nat helpers ----------------------------------------------------------------

def and(a: Bool, b: Bool) -> Bool:
  match a:
    case True{}:
      b
    case False{}:
      False{}

def or(a: Bool, b: Bool) -> Bool:
  match a:
    case True{}:
      True{}
    case False{}:
      b

def not(a: Bool) -> Bool:
  match a:
    case True{}:
      False{}
    case False{}:
      True{}

def IsTrue(b: Bool) -> Data:
  match b:
    case True{}:
      Unit
    case False{}:
      Empty

# a >= b
def ge(a: Nat, b: Nat) -> Bool:
  match a b:
    case 0n 0n:
      True{}
    case 0n 1n+q:
      False{}
    case 1n+p 0n:
      True{}
    case 1n+p 1n+q:
      ge(p, q)

# a < b (strictly less)
def lt(a: Nat, b: Nat) -> Bool:
  not(ge(a, b))

def max_nat(a: Nat, b: Nat) -> Nat:
  match a b:
    case 0n q:
      q
    case 1n+p 0n:
      1n+p
    case 1n+p 1n+q:
      1n+max_nat(p, q)

# --- Core 1 functions ------------------------------------------------------------------

def grace_expired(polled: Nat, elapsed: Nat, total: Nat) -> Bool:
  ge(max_nat(polled, elapsed), total)

def decide_dissent_normal(intent: Intent, expired: Bool) -> DissentAction:
  match intent expired:
    case WhenIdle{} e:
      ReturnError{}
    case WithinGrace{} True{}:
      ReturnError{}
    case WithinGrace{} False{}:
      SleepAndRetry{}
    case Release{} True{}:
      ForceOnce{}
    case Release{} False{}:
      SleepAndRetry{}

def decide_dissent_mode(intent: Intent, mode: Mode, expired: Bool) -> DissentAction:
  match mode:
    case Normal{}:
      decide_dissent_normal(intent, expired)
    case ForceAfterGrace{}:
      ReturnError{}

def decide_dissent(intent: Intent, mode: Mode, dissented: Bool, expired: Bool) -> DissentAction:
  match dissented:
    case True{}:
      decide_dissent_mode(intent, mode, expired)
    case False{}:
      ReturnError{}

def is_release(intent: Intent) -> Bool:
  match intent:
    case Release{}:
      True{}
    case _:
      False{}

def is_normal(mode: Mode) -> Bool:
  match mode:
    case Normal{}:
      True{}
    case ForceAfterGrace{}:
      False{}

def forces(a: DissentAction) -> Bool:
  match a:
    case ForceOnce{}:
      True{}
    case _:
      False{}

def sleeps(a: DissentAction) -> Bool:
  match a:
    case SleepAndRetry{}:
      True{}
    case _:
      False{}

def is_return_error(a: DissentAction) -> Bool:
  match a:
    case ReturnError{}:
      True{}
    case _:
      False{}

def eq_bool(a: Bool, b: Bool) -> Bool:
  match a b:
    case True{} True{}:
      True{}
    case False{} False{}:
      True{}
    case _ _:
      False{}

def is_when_idle(intent: Intent) -> Bool:
  match intent:
    case WhenIdle{}:
      True{}
    case _:
      False{}

def is_within_grace(intent: Intent) -> Bool:
  match intent:
    case WithinGrace{}:
      True{}
    case _:
      False{}

def detach_policy_ok(+intent: Intent, +mode: Mode, +dissented: Bool, +expired: Bool) -> Bool:
  and(
    eq_bool(
      forces(decide_dissent(intent, mode, dissented, expired)),
      and(is_release(intent), and(is_normal(mode), and(dissented, expired)))
    ),
    and(
      or(not(is_when_idle(intent)), is_return_error(decide_dissent(intent, mode, dissented, expired))),
      or(not(is_within_grace(intent)), not(forces(decide_dissent(intent, mode, dissented, expired))))
    )
  )

# --- Core 2 functions ------------------------------------------------------------------

def re_adopt_entry(state: IntentState) -> EntryAction:
  match state:
    case UnfinishedReAdopt{}:
      ResumeRecorded{}
    case _:
      StartFresh{}

def missing_build_zero(recorded_build: Bool, path_lingers: Bool) -> MissingBuildPlan:
  match recorded_build path_lingers:
    case False{} p:
      NoBuild{}
    case True{} True{}:
      RefuseConflict{}
    case True{} False{}:
      PublishEmpty{}

def missing_main_build_plan(linked: LinkedCount, recorded_build: Bool, path_lingers: Bool) -> MissingBuildPlan:
  match linked:
    case ZeroLinked{}:
      missing_build_zero(recorded_build, path_lingers)
    case OneLinked{}:
      KeepSurviving{}
    case ManyLinked{}:
      RefuseIntegrity{}

def publish_missing_build(missing_build: MissingBuildKind) -> PublishPlan:
  match missing_build:
    case MissingNone{}:
      NothingToPublish{}
    case MissingEmpty{}:
      PublishMissingEmpty{}
    case MissingKept{}:
      SeedMissingKept{}

def publish_retained_with_build.if(available: Bool) -> PublishPlan:
  match available:
    case True{}:
      PublishReplacement{}
    case False{}:
      DiscardAndPublishEmpty{}

def publish_retained_with_build(retained_present: Bool, replacement_published: Bool) -> PublishPlan:
  publish_retained_with_build.if(or(retained_present, replacement_published))

def publish_retained_claim(claim_matches: Bool, retained_present: Bool, replacement_published: Bool) -> PublishPlan:
  match claim_matches:
    case True{}:
      publish_retained_with_build(retained_present, replacement_published)
    case False{}:
      RefuseClaimMismatch{}

def publish_retained(has_recorded_build: Bool, has_claim: Bool, claim_matches: Bool, retained_present: Bool, replacement_published: Bool) -> PublishPlan:
  match has_recorded_build has_claim:
    case False{} False{}:
      NothingToPublish{}
    case True{} True{}:
      publish_retained_claim(claim_matches, retained_present, replacement_published)
    case _ _:
      RefuseClaimMismatch{}

def publish_missing(missing_build: MissingBuildKind, has_recorded_build: Bool, has_claim: Bool) -> PublishPlan:
  match has_recorded_build has_claim:
    case False{} False{}:
      publish_missing_build(missing_build)
    case _ _:
      RefuseClaimMismatch{}

def retained_build_publication_plan(
  main: MainKind,
  missing_build: MissingBuildKind,
  has_recorded_build: Bool,
  has_claim: Bool,
  claim_matches: Bool,
  retained_present: Bool,
  replacement_published: Bool
) -> PublishPlan:
  match main:
    case MissingMain{}:
      publish_missing(missing_build, has_recorded_build, has_claim)
    case RetainedMain{}:
      publish_retained(has_recorded_build, has_claim, claim_matches, retained_present, replacement_published)

def empty_build_slot_plan(image_exists: Bool, record: RecordState) -> EmptySlotPlan:
  match image_exists record:
    case False{} RecAbsent{}:
      CreateEmpty{}
    case False{} RecRegisteredOurs{}:
      CreateEmpty{}
    case False{} RecPublishedOurs{}:
      RefuseMissingImage{}
    case False{} RecForeign{}:
      RefuseMissingImage{}
    case True{} RecRegisteredOurs{}:
      MountExisting{}
    case True{} RecPublishedOurs{}:
      MountExisting{}
    case True{} RecAbsent{}:
      RefuseUnownedImage{}
    case True{} RecForeign{}:
      RefuseForeignRecord{}

def build_swap_plan(staged_exists: Bool, published_exists: Bool) -> SwapPlan:
  match staged_exists published_exists:
    case True{} True{}:
      SwapRefuseOccupied{}
    case True{} False{}:
      SwapPublish{}
    case False{} True{}:
      SwapAlreadyPublished{}
    case False{} False{}:
      SwapRefuseMissing{}

def is_create_or_mount(p: EmptySlotPlan) -> Bool:
  match p:
    case CreateEmpty{}:
      True{}
    case MountExisting{}:
      True{}
    case _:
      False{}

def is_foreign_or_unowned(image_exists: Bool, record: RecordState) -> Bool:
  match image_exists record:
    case True{} RecAbsent{}:
      True{}
    case True{} RecForeign{}:
      True{}
    case False{} RecForeign{}:
      True{}
    case False{} RecPublishedOurs{}:
      True{}
    case _ _:
      False{}

# --- Core 3 functions ------------------------------------------------------------------

def adoption_capacity_plan.if(grow: Bool, target: Nat) -> CapacityPlan:
  match grow:
    case True{}:
      GrowToTarget{target}
    case False{}:
      KeepCurrent{}

def adoption_capacity_plan(+landing: Nat, +target: Nat) -> CapacityPlan:
  adoption_capacity_plan.if(lt(landing, target), target)

def adopted_capacity.of(landing: Nat, plan: CapacityPlan) -> Nat:
  match plan:
    case KeepCurrent{}:
      landing
    case GrowToTarget{t}:
      t

def adopted_capacity(+landing: Nat, +target: Nat) -> Nat:
  adopted_capacity.of(landing, adoption_capacity_plan(landing, target))

def resize_plan.if(grow: Bool, busy: Bool, requested: Nat) -> ResizeDecision:
  match grow busy:
    case False{} b:
      RefuseNotGrowing{}
    case True{} True{}:
      RefuseBusy{}
    case True{} False{}:
      ResizeGrow{requested}

def resize_plan(+current: Nat, +requested: Nat, busy: Bool) -> ResizeDecision:
  resize_plan.if(lt(current, requested), busy, requested)

def is_resize_grow(d: ResizeDecision) -> Bool:
  match d:
    case ResizeGrow{t}:
      True{}
    case _:
      False{}

# --- Lemmas ----------------------------------------------------------------------------

def ge_refl(+n: Nat) -> {ge(n, n) == True{} : Bool}:
  match n:
    case 0n:
      {==}
    case 1n+p:
      ge_refl(p)

def ge_max_left(+a: Nat, +b: Nat) -> {ge(max_nat(a, b), a) == True{} : Bool}:
  match a b:
    case 0n q:
      match q:
        case 0n:
          {==}
        case 1n+r:
          {==}
    case 1n+p 0n:
      ge_refl(p)
    case 1n+p 1n+q:
      ge_max_left(p, q)

def ge_max_right(+a: Nat, +b: Nat) -> {ge(max_nat(a, b), b) == True{} : Bool}:
  match a b:
    case 0n q:
      ge_refl(q)
    case 1n+p 0n:
      {==}
    case 1n+p 1n+q:
      ge_max_right(p, q)

def false_true(h: {False{} == True{} : Bool}) -> Empty:
  %Equal.sym(Bool, False{}, True{}, h) : IsTrue(_)
  Unit{}

def true_false(h: {True{} == False{} : Bool}) -> Empty:
  %h : IsTrue(_)
  Unit{}

def ge_trans(+a: Nat, +b: Nat, +c: Nat) -> {ge(a, b) == True{} : Bool} -> {ge(b, c) == True{} : Bool} -> {ge(a, c) == True{} : Bool}:
  match a b c:
    case 0n 0n 0n:
      h1 => h2 => {==}
    case 0n 0n 1n+r:
      h1 => h2 => h2
    case 0n 1n+q c0:
      h1 => h2 => Empty.absurd({ge(0n, c0) == True{} : Bool}, false_true(h1))
    case 1n+p b0 0n:
      h1 => h2 => {==}
    case 1n+p 0n 1n+r:
      h1 => h2 => Empty.absurd({ge(1n+p, 1n+r) == True{} : Bool}, false_true(h2))
    case 1n+p 1n+q 1n+r:
      h1 => h2 => ge_trans(p, q, r, h1, h2)

def max_eq_ge(+a: Nat, +b: Nat) -> {ge(a, b) == True{} : Bool} -> {max_nat(a, b) == a : Nat}:
  match a b:
    case 0n 0n:
      h => {==}
    case 0n 1n+q:
      h => Empty.absurd({max_nat(0n, 1n+q) == 0n : Nat}, false_true(h))
    case 1n+p 0n:
      h => {==}
    case 1n+p 1n+q:
      h => Equal.cong(Nat, Nat, x => 1n+x, max_nat(p, q), p, max_eq_ge(p, q, h))

def max_eq_lt(+a: Nat, +b: Nat) -> {ge(a, b) == False{} : Bool} -> {max_nat(a, b) == b : Nat}:
  match a b:
    case 0n 0n:
      h => Empty.absurd({max_nat(0n, 0n) == 0n : Nat}, true_false(h))
    case 0n 1n+q:
      h => {==}
    case 1n+p 0n:
      h => Empty.absurd({max_nat(1n+p, 0n) == 0n : Nat}, true_false(h))
    case 1n+p 1n+q:
      h => Equal.cong(Nat, Nat, x => 1n+x, max_nat(p, q), q, max_eq_lt(p, q, h))

def adopted_eq_max_cases(+landing: Nat, +target: Nat, +g: Bool)
  -> {ge(landing, target) == g : Bool}
  -> {adopted_capacity.of(landing, adoption_capacity_plan.if(not(g), target)) == max_nat(landing, target) : Nat}:
  match g:
    case True{}:
      h => Equal.sym(Nat, max_nat(landing, target), landing, max_eq_ge(landing, target, h))
    case False{}:
      h => Equal.sym(Nat, max_nat(landing, target), target, max_eq_lt(landing, target, h))

# --- Core 1 Laws: Unmount & detach grace escalation ------------------------------------

law when_idle_never_waits_or_forces:
  for +mode: Mode
  for +dissented: Bool
  for +expired: Bool
  {decide_dissent(WhenIdle{}, mode, dissented, expired) == ReturnError{} : DissentAction}

def when_idle_never_waits_or_forces(mode, dissented, expired):
  match mode dissented:
    case Normal{} True{}:
      {==}
    case Normal{} False{}:
      {==}
    case ForceAfterGrace{} True{}:
      {==}
    case ForceAfterGrace{} False{}:
      {==}

law within_grace_never_forces:
  for +mode: Mode
  for +dissented: Bool
  for +expired: Bool
  {forces(decide_dissent(WithinGrace{}, mode, dissented, expired)) == False{} : Bool}

def within_grace_never_forces(mode, dissented, expired):
  match mode dissented expired:
    case Normal{} True{} True{}:
      {==}
    case Normal{} True{} False{}:
      {==}
    case Normal{} False{} e:
      {==}
    case ForceAfterGrace{} True{} e:
      {==}
    case ForceAfterGrace{} False{} e:
      {==}

law non_dissent_always_returns_error:
  for +intent: Intent
  for +mode: Mode
  for +expired: Bool
  {decide_dissent(intent, mode, False{}, expired) == ReturnError{} : DissentAction}

def non_dissent_always_returns_error(intent, mode, expired):
  {==}

law force_mode_never_retries_or_forces_again:
  for +intent: Intent
  for +dissented: Bool
  for +expired: Bool
  {decide_dissent(intent, ForceAfterGrace{}, dissented, expired) == ReturnError{} : DissentAction}

def force_mode_never_retries_or_forces_again(intent, dissented, expired):
  match dissented:
    case False{}:
      {==}
    case True{}:
      {==}

law release_forces_iff_normal_dissented_and_expired:
  for +intent: Intent
  for +mode: Mode
  for +dissented: Bool
  for +expired: Bool
  {forces(decide_dissent(intent, mode, dissented, expired)) == and(is_release(intent), and(is_normal(mode), and(dissented, expired))) : Bool}

def release_forces_iff_normal_dissented_and_expired(intent, mode, dissented, expired):
  match intent mode dissented expired:
    case WhenIdle{} Normal{} True{} True{}:
      {==}
    case WhenIdle{} Normal{} True{} False{}:
      {==}
    case WhenIdle{} Normal{} False{} e:
      {==}
    case WhenIdle{} ForceAfterGrace{} d e:
      match d:
        case True{}:
          {==}
        case False{}:
          {==}
    case WithinGrace{} Normal{} True{} True{}:
      {==}
    case WithinGrace{} Normal{} True{} False{}:
      {==}
    case WithinGrace{} Normal{} False{} e:
      {==}
    case WithinGrace{} ForceAfterGrace{} d e:
      match d:
        case True{}:
          {==}
        case False{}:
          {==}
    case Release{} Normal{} True{} True{}:
      {==}
    case Release{} Normal{} True{} False{}:
      {==}
    case Release{} Normal{} False{} e:
      {==}
    case Release{} ForceAfterGrace{} d e:
      match d:
        case True{}:
          {==}
        case False{}:
          {==}

law grace_expired_when_polled_reaches_total:
  for +polled: Nat
  for +elapsed: Nat
  for +total: Nat
  for +h: {ge(polled, total) == True{} : Bool}
  {grace_expired(polled, elapsed, total) == True{} : Bool}

def grace_expired_when_polled_reaches_total(polled, elapsed, total, h):
  ge_trans(max_nat(polled, elapsed), polled, total, ge_max_left(polled, elapsed), h)

law grace_expired_when_elapsed_reaches_total:
  for +polled: Nat
  for +elapsed: Nat
  for +total: Nat
  for +h: {ge(elapsed, total) == True{} : Bool}
  {grace_expired(polled, elapsed, total) == True{} : Bool}

def grace_expired_when_elapsed_reaches_total(polled, elapsed, total, h):
  ge_trans(max_nat(polled, elapsed), elapsed, total, ge_max_right(polled, elapsed), h)

law detach_policy_check:
  for +intent: Intent
  for +mode: Mode
  for +dissented: Bool
  for +expired: Bool
  {detach_policy_ok(intent, mode, dissented, expired) == True{} : Bool}

def detach_policy_check(intent, mode, dissented, expired):
  match intent mode dissented expired:
    case WhenIdle{} Normal{} True{} True{}:
      {==}
    case WhenIdle{} Normal{} True{} False{}:
      {==}
    case WhenIdle{} Normal{} False{} e:
      {==}
    case WhenIdle{} ForceAfterGrace{} True{} e:
      {==}
    case WhenIdle{} ForceAfterGrace{} False{} e:
      {==}
    case WithinGrace{} Normal{} True{} True{}:
      {==}
    case WithinGrace{} Normal{} True{} False{}:
      {==}
    case WithinGrace{} Normal{} False{} e:
      {==}
    case WithinGrace{} ForceAfterGrace{} True{} e:
      {==}
    case WithinGrace{} ForceAfterGrace{} False{} e:
      {==}
    case Release{} Normal{} True{} True{}:
      {==}
    case Release{} Normal{} True{} False{}:
      {==}
    case Release{} Normal{} False{} e:
      {==}
    case Release{} ForceAfterGrace{} True{} e:
      {==}
    case Release{} ForceAfterGrace{} False{} e:
      {==}

# --- Core 2 Laws: Re-adoption convergence & recovery -----------------------------------

law unfinished_re_adopt_always_resumes:
  {re_adopt_entry(UnfinishedReAdopt{}) == ResumeRecorded{} : EntryAction}

def unfinished_re_adopt_always_resumes():
  {==}

law completed_re_adopt_starts_fresh:
  {re_adopt_entry(CompletedReAdopt{}) == StartFresh{} : EntryAction}

def completed_re_adopt_starts_fresh():
  {==}

law missing_main_keeps_sole_surviving_build:
  for +recorded_build: Bool
  for +path_lingers: Bool
  {missing_main_build_plan(OneLinked{}, recorded_build, path_lingers) == KeepSurviving{} : MissingBuildPlan}

def missing_main_keeps_sole_surviving_build(recorded_build, path_lingers):
  {==}

law missing_main_refuses_multiple_linked_builds:
  for +recorded_build: Bool
  for +path_lingers: Bool
  {missing_main_build_plan(ManyLinked{}, recorded_build, path_lingers) == RefuseIntegrity{} : MissingBuildPlan}

def missing_main_refuses_multiple_linked_builds(recorded_build, path_lingers):
  {==}

law missing_main_lingering_path_refuses_conflict:
  {missing_main_build_plan(ZeroLinked{}, True{}, True{}) == RefuseConflict{} : MissingBuildPlan}

def missing_main_lingering_path_refuses_conflict():
  {==}

law retained_build_without_claim_refuses:
  for +mb: MissingBuildKind
  for +cm: Bool
  for +rp: Bool
  for +pub: Bool
  {retained_build_publication_plan(RetainedMain{}, mb, True{}, False{}, cm, rp, pub) == RefuseClaimMismatch{} : PublishPlan}

def retained_build_without_claim_refuses(mb, cm, rp, pub):
  {==}

law retained_build_with_mismatched_claim_refuses:
  for +mb: MissingBuildKind
  for +rp: Bool
  for +pub: Bool
  {retained_build_publication_plan(RetainedMain{}, mb, True{}, True{}, False{}, rp, pub) == RefuseClaimMismatch{} : PublishPlan}

def retained_build_with_mismatched_claim_refuses(mb, rp, pub):
  {==}

law published_build_converges_even_if_retained_is_lost:
  for +mb: MissingBuildKind
  for +rp: Bool
  {retained_build_publication_plan(RetainedMain{}, mb, True{}, True{}, True{}, rp, True{}) == PublishReplacement{} : PublishPlan}

def published_build_converges_even_if_retained_is_lost(mb, rp):
  match rp:
    case True{}:
      {==}
    case False{}:
      {==}

law lost_retained_before_publication_discards_and_publishes_empty:
  for +mb: MissingBuildKind
  {retained_build_publication_plan(RetainedMain{}, mb, True{}, True{}, True{}, False{}, False{}) == DiscardAndPublishEmpty{} : PublishPlan}

def lost_retained_before_publication_discards_and_publishes_empty(mb):
  {==}

law empty_slot_never_overwrites_foreign_or_unowned:
  for +image_exists: Bool
  for +record: RecordState
  {and(is_foreign_or_unowned(image_exists, record), is_create_or_mount(empty_build_slot_plan(image_exists, record))) == False{} : Bool}

def empty_slot_never_overwrites_foreign_or_unowned(image_exists, record):
  match image_exists record:
    case False{} RecAbsent{}:
      {==}
    case False{} RecRegisteredOurs{}:
      {==}
    case False{} RecPublishedOurs{}:
      {==}
    case False{} RecForeign{}:
      {==}
    case True{} RecAbsent{}:
      {==}
    case True{} RecRegisteredOurs{}:
      {==}
    case True{} RecPublishedOurs{}:
      {==}
    case True{} RecForeign{}:
      {==}

law re_adopt_check:
  for +image_exists: Bool
  for +record: RecordState
  {and(is_foreign_or_unowned(image_exists, record), is_create_or_mount(empty_build_slot_plan(image_exists, record))) == False{} : Bool}

def re_adopt_check(image_exists, record):
  empty_slot_never_overwrites_foreign_or_unowned(image_exists, record)

# --- Core 3 Laws: Build volume capacity & resize policy --------------------------------

law adoption_equals_max:
  for +landing: Nat
  for +target: Nat
  {adopted_capacity(landing, target) == max_nat(landing, target) : Nat}

def adoption_equals_max(landing, target):
  adopted_eq_max_cases(landing, target, ge(landing, target), {==})

law adoption_never_shrinks_landing:
  for +landing: Nat
  for +target: Nat
  {ge(adopted_capacity(landing, target), landing) == True{} : Bool}

def adoption_never_shrinks_landing(landing, target):
  Equal.trans(
    Bool,
    ge(adopted_capacity(landing, target), landing),
    ge(max_nat(landing, target), landing),
    True{},
    Equal.cong(Nat, Bool, x => ge(x, landing), adopted_capacity(landing, target), max_nat(landing, target), adoption_equals_max(landing, target)),
    ge_max_left(landing, target)
  )

law adoption_never_shrinks_target:
  for +landing: Nat
  for +target: Nat
  {ge(adopted_capacity(landing, target), target) == True{} : Bool}

def adoption_never_shrinks_target(landing, target):
  Equal.trans(
    Bool,
    ge(adopted_capacity(landing, target), target),
    ge(max_nat(landing, target), target),
    True{},
    Equal.cong(Nat, Bool, x => ge(x, target), adopted_capacity(landing, target), max_nat(landing, target), adoption_equals_max(landing, target)),
    ge_max_right(landing, target)
  )

law resize_non_growing_always_refuses_usage:
  for +current: Nat
  for +requested: Nat
  for +busy: Bool
  for +h: {ge(current, requested) == True{} : Bool}
  {resize_plan(current, requested, busy) == RefuseNotGrowing{} : ResizeDecision}

def resize_non_growing_always_refuses_usage(current, requested, busy, h):
  Equal.cong(
    Bool,
    ResizeDecision,
    g => resize_plan.if(not(g), busy, requested),
    ge(current, requested),
    True{},
    h
  )

def resize_busy_cases(+g: Bool, +requested: Nat) -> {is_resize_grow(resize_plan.if(not(g), True{}, requested)) == False{} : Bool}:
  match g:
    case True{}:
      {==}
    case False{}:
      {==}

law resize_busy_never_grows:
  for +current: Nat
  for +requested: Nat
  {is_resize_grow(resize_plan(current, requested, True{})) == False{} : Bool}

def resize_busy_never_grows(current, requested):
  resize_busy_cases(ge(current, requested), requested)

law capacity_policy_check:
  for +landing: Nat
  for +target: Nat
  {and(ge(adopted_capacity(landing, target), landing), ge(adopted_capacity(landing, target), target)) == True{} : Bool}

def capacity_policy_check(landing, target):
  Equal.trans(
    Bool,
    and(ge(adopted_capacity(landing, target), landing), ge(adopted_capacity(landing, target), target)),
    and(True{}, ge(adopted_capacity(landing, target), target)),
    True{},
    Equal.cong(Bool, Bool, x => and(x, ge(adopted_capacity(landing, target), target)), ge(adopted_capacity(landing, target), landing), True{}, adoption_never_shrinks_landing(landing, target)),
    adoption_never_shrinks_target(landing, target)
  )
