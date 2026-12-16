# Proven PID-birth fenced process ownership and lock retirement kernel for
# `@smoothbricks/exec-schedule`.
#
# Emitted via `@smoothbricks/bend-emit --proven-kernel --ts-module` into:
#   packages/4-devtools/exec-schedule/src/retirement-kernel.ts
#
# Every invariant below is machine-checked by Bend2 and verified by negative
# counterexample falsification before emission.
import Base

type ParentBirthStatus is Data:
  BirthUnchanged{}
  BirthRecycled{}
  BirthDisappeared{}

type ChildExpansionDecision is Data:
  AdmitChildren{}
  DiscardRecycled{}
  RecordUnresolvedGap{}

type RetirementVerdict is Data:
  ClearOwner{}
  TaintLocks{}

# Decide whether children discovered under a parent PID may be admitted into the owned member set:
# - invalid pre-birth or recycled post-birth: discard (PID reuse cannot expand into an unrelated process tree);
# - unchanged birth before & after snapshot: admit discovered children;
# - parent disappeared during snapshot with children observed: record an unresolved observation gap
#   (never admit unverified children, and never allow an unproved gap to clear locks).
def evaluate_parent_expansion(
  preBirthOk: Bool,
  postBirth: ParentBirthStatus,
  hasChildren: Bool,
) -> ChildExpansionDecision:
  match preBirthOk:
    case False{}:
      DiscardRecycled{}
    case True{}:
      match postBirth:
        case BirthRecycled{}:
          DiscardRecycled{}
        case BirthUnchanged{}:
          AdmitChildren{}
        case BirthDisappeared{}:
          match hasChildren:
            case True{}:
              RecordUnresolvedGap{}
            case False{}:
              DiscardRecycled{}

def decision_is_gap(stepDecision: ChildExpansionDecision) -> Bool:
  match stepDecision:
    case RecordUnresolvedGap{}:
      True{}
    case AdmitChildren{}:
      False{}
    case DiscardRecycled{}:
      False{}

# Monotone observation-gap accumulator: once a gap or probe failure has occurred, no later empty
# or successful probe may clear it.
def merge_observation_gap(priorGap: Bool, stepDecision: ChildExpansionDecision, probeFailed: Bool) -> Bool:
  match priorGap:
    case True{}:
      True{}
    case False{}:
      match probeFailed:
        case True{}:
          True{}
        case False{}:
          decision_is_gap(stepDecision)

# Decide whether held locks may be cleared or must be tainted on shutdown/retirement:
# ClearOwner ONLY when:
# - both in-group and outside-group survivors are 0, AND
# - either an authoritative supervisor proved full descendant retirement, OR
#   (the attached owner guard affirmatively acknowledged retirement AND no observation gap occurred).
def decide_lock_retirement(
  inGroupSurvivors: Nat,
  outsideGroupSurvivors: Nat,
  observationGap: Bool,
  supervisorProved: Bool,
  guardAcknowledged: Bool,
) -> RetirementVerdict:
  match inGroupSurvivors:
    case 1n+i:
      TaintLocks{}
    case 0n:
      match outsideGroupSurvivors:
        case 1n+o:
          TaintLocks{}
        case 0n:
          match observationGap:
            case True{}:
              match supervisorProved:
                case True{}:
                  ClearOwner{}
                case False{}:
                  TaintLocks{}
            case False{}:
              match supervisorProved:
                case True{}:
                  ClearOwner{}
                case False{}:
                  match guardAcknowledged:
                    case True{}:
                      ClearOwner{}
                    case False{}:
                      TaintLocks{}

# --- Machine-checked laws ---------------------------------------------------------------

law recycled_parent_never_admits:
  for +preBirthOk: Bool
  for +hasChildren: Bool
  {evaluate_parent_expansion(preBirthOk, BirthRecycled{}, hasChildren) == DiscardRecycled{} : ChildExpansionDecision}

def recycled_parent_never_admits(preBirthOk, hasChildren):
  match preBirthOk:
    case False{}:
      {==}
    case True{}:
      {==}

law invalid_prebirth_never_admits:
  for +postBirth: ParentBirthStatus
  for +hasChildren: Bool
  {evaluate_parent_expansion(False{}, postBirth, hasChildren) == DiscardRecycled{} : ChildExpansionDecision}

def invalid_prebirth_never_admits(postBirth, hasChildren):
  {==}

law disappeared_parent_with_children_records_gap:
  for +unused: Bool
  {evaluate_parent_expansion(True{}, BirthDisappeared{}, True{}) == RecordUnresolvedGap{} : ChildExpansionDecision}

def disappeared_parent_with_children_records_gap(unused):
  {==}

law gap_is_monotone:
  for +stepDecision: ChildExpansionDecision
  for +probeFailed: Bool
  {merge_observation_gap(True{}, stepDecision, probeFailed) == True{} : Bool}

def gap_is_monotone(stepDecision, probeFailed):
  {==}

law probe_failure_introduces_gap:
  for +priorGap: Bool
  for +stepDecision: ChildExpansionDecision
  {merge_observation_gap(priorGap, stepDecision, True{}) == True{} : Bool}

def probe_failure_introduces_gap(priorGap, stepDecision):
  match priorGap:
    case True{}:
      {==}
    case False{}:
      {==}

law unresolved_expansion_introduces_gap:
  for +priorGap: Bool
  for +probeFailed: Bool
  {merge_observation_gap(priorGap, RecordUnresolvedGap{}, probeFailed) == True{} : Bool}

def unresolved_expansion_introduces_gap(priorGap, probeFailed):
  match priorGap:
    case True{}:
      {==}
    case False{}:
      match probeFailed:
        case True{}:
          {==}
        case False{}:
          {==}

law outside_survivor_always_taints:
  for +inGroup: Nat
  for +k: Nat
  for +gap: Bool
  for +proved: Bool
  for +guardAck: Bool
  {decide_lock_retirement(inGroup, 1n+k, gap, proved, guardAck) == TaintLocks{} : RetirementVerdict}

def outside_survivor_always_taints(inGroup, k, gap, proved, guardAck):
  match inGroup:
    case 0n:
      {==}
    case 1n+i:
      {==}

law in_group_survivor_always_taints:
  for +k: Nat
  for +outGroup: Nat
  for +gap: Bool
  for +proved: Bool
  for +guardAck: Bool
  {decide_lock_retirement(1n+k, outGroup, gap, proved, guardAck) == TaintLocks{} : RetirementVerdict}

def in_group_survivor_always_taints(k, outGroup, gap, proved, guardAck):
  {==}

law unproved_gap_always_taints:
  for +inGroup: Nat
  for +outGroup: Nat
  for +guardAck: Bool
  {decide_lock_retirement(inGroup, outGroup, True{}, False{}, guardAck) == TaintLocks{} : RetirementVerdict}

def unproved_gap_always_taints(inGroup, outGroup, guardAck):
  match inGroup:
    case 0n:
      match outGroup:
        case 0n:
          {==}
        case 1n+o:
          {==}
    case 1n+i:
      {==}

law missing_guard_ack_always_taints:
  for +inGroup: Nat
  for +outGroup: Nat
  for +gap: Bool
  {decide_lock_retirement(inGroup, outGroup, gap, False{}, False{}) == TaintLocks{} : RetirementVerdict}

def missing_guard_ack_always_taints(inGroup, outGroup, gap):
  match inGroup:
    case 0n:
      match outGroup:
        case 0n:
          match gap:
            case True{}:
              {==}
            case False{}:
              {==}
        case 1n+o:
          {==}
    case 1n+i:
      {==}

law clean_retirement_clears_owner:
  for +proved: Bool
  {decide_lock_retirement(0n, 0n, False{}, proved, True{}) == ClearOwner{} : RetirementVerdict}

def clean_retirement_clears_owner(proved):
  match proved:
    case True{}:
      {==}
    case False{}:
      {==}
