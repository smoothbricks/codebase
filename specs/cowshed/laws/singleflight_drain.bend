# Proven pool singleflight, reader-lease, and orderly shutdown drain kernel for
# `@smoothbricks/exec-schedule`.
#
# Emitted via `@smoothbricks/bend-emit --proven-kernel --ts-module` into:
#   packages/4-devtools/exec-schedule/src/flight-kernel.ts
#
# Every invariant below is machine-checked by Bend2 and verified by negative
# counterexample falsification before emission.
import Base

type FlightPhase is Data:
  FlightAbsent{}
  FlightRunning{}
  FlightSucceeded{}
  FlightFailed{}

type PoolLifecycleState is Data:
  PoolLifecycleState{closing: Bool, runningFlights: Nat, activeReaders: Nat}

type FlightJoinAction is Data:
  JoinRejectClosing{}
  JoinAsLeader{}
  JoinAsFollower{}
  JoinCacheHitReader{}
  JoinCacheHitFailed{}

def pred_nat(n: Nat) -> Nat:
  match n:
    case 0n:
      0n
    case 1n+p:
      p

def state_active_readers(state: PoolLifecycleState) -> Nat:
  match state:
    case PoolLifecycleState{closing, runningFlights, activeReaders}:
      activeReaders

# Decide how a new caller joins a singleflight key given shutdown state and current flight phase.
def flight_join_action(closing: Bool, phase: FlightPhase) -> FlightJoinAction:
  match closing:
    case True{}:
      JoinRejectClosing{}
    case False{}:
      match phase:
        case FlightAbsent{}:
          JoinAsLeader{}
        case FlightRunning{}:
          JoinAsFollower{}
        case FlightSucceeded{}:
          JoinCacheHitReader{}
        case FlightFailed{}:
          JoinCacheHitFailed{}

# Complete an in-flight leader:
# - on success, reserve `1 + followerCount` active reader leases BEFORE releasing the running flight slot
#   so shutdown can never observe `(runningFlights == 0, activeReaders == 0)` while leader/followers copy;
# - on failure, add zero reader leases and decrement `runningFlights` by 1.
def flight_complete_step(state: PoolLifecycleState, succeeded: Bool, +followerCount: Nat) -> PoolLifecycleState:
  match state:
    case PoolLifecycleState{closing, runningFlights, activeReaders}:
      match succeeded:
        case True{}:
          PoolLifecycleState{closing, pred_nat(runningFlights), Nat.add(1n+followerCount, activeReaders)}
        case False{}:
          PoolLifecycleState{closing, pred_nat(runningFlights), activeReaders}

# Release one active reader lease (saturating at 0).
def flight_release_reader_step(state: PoolLifecycleState) -> PoolLifecycleState:
  match state:
    case PoolLifecycleState{closing, runningFlights, activeReaders}:
      PoolLifecycleState{closing, runningFlights, pred_nat(activeReaders)}

# Mark the pool as closing while preserving all in-flight and active-reader counts.
def pool_begin_shutdown(state: PoolLifecycleState) -> PoolLifecycleState:
  match state:
    case PoolLifecycleState{closing, runningFlights, activeReaders}:
      PoolLifecycleState{True{}, runningFlights, activeReaders}

# The pool's owned directory may be deleted ONLY once shutdown has begun and both
# runningFlights and activeReaders have drained to 0.
def pool_can_delete_dir(state: PoolLifecycleState) -> Bool:
  match state:
    case PoolLifecycleState{closing, runningFlights, activeReaders}:
      match closing:
        case False{}:
          False{}
        case True{}:
          match runningFlights:
            case 1n+r:
              False{}
            case 0n:
              match activeReaders:
                case 1n+a:
                  False{}
                case 0n:
                  True{}

# --- Machine-checked laws ---------------------------------------------------------------

law closing_rejects_all_new_joins:
  for +phase: FlightPhase
  {flight_join_action(True{}, phase) == JoinRejectClosing{} : FlightJoinAction}

def closing_rejects_all_new_joins(phase):
  {==}

law running_flight_never_spawns_second_leader:
  for +state: PoolLifecycleState
  {flight_join_action(False{}, FlightRunning{}) == JoinAsFollower{} : FlightJoinAction}

def running_flight_never_spawns_second_leader(state):
  {==}

law no_delete_while_running:
  for +closing: Bool
  for +k: Nat
  for +readers: Nat
  {pool_can_delete_dir(PoolLifecycleState{closing, 1n+k, readers}) == False{} : Bool}

def no_delete_while_running(closing, k, readers):
  match closing:
    case False{}:
      {==}
    case True{}:
      {==}

law no_delete_while_readers_active:
  for +closing: Bool
  for +running: Nat
  for +k: Nat
  {pool_can_delete_dir(PoolLifecycleState{closing, running, 1n+k}) == False{} : Bool}

def no_delete_while_readers_active(closing, running, k):
  match closing:
    case False{}:
      {==}
    case True{}:
      match running:
        case 0n:
          {==}
        case 1n+r:
          {==}

law no_delete_before_shutdown:
  for +running: Nat
  for +readers: Nat
  {pool_can_delete_dir(PoolLifecycleState{False{}, running, readers}) == False{} : Bool}

def no_delete_before_shutdown(running, readers):
  {==}

law success_completion_blocks_delete:
  for +closing: Bool
  for +r: Nat
  for +readers: Nat
  for +followers: Nat
  {pool_can_delete_dir(flight_complete_step(PoolLifecycleState{closing, 1n+r, readers}, True{}, followers)) == False{} : Bool}

def success_completion_blocks_delete(closing, r, readers, followers):
  match closing:
    case False{}:
      {==}
    case True{}:
      match r:
        case 0n:
          {==}
        case 1n+r2:
          {==}

law failure_adds_zero_readers:
  for +closing: Bool
  for +running: Nat
  for +readers: Nat
  for +followers: Nat
  {state_active_readers(flight_complete_step(PoolLifecycleState{closing, running, readers}, False{}, followers)) == readers : Nat}

def failure_adds_zero_readers(closing, running, readers, followers):
  {==}

law shutdown_preserves_inflight_counts:
  for +closing: Bool
  for +running: Nat
  for +readers: Nat
  {pool_begin_shutdown(PoolLifecycleState{closing, running, readers}) == PoolLifecycleState{True{}, running, readers} : PoolLifecycleState}

def shutdown_preserves_inflight_counts(closing, running, readers):
  {==}

law release_reader_saturates_at_zero:
  for +closing: Bool
  for +running: Nat
  {flight_release_reader_step(PoolLifecycleState{closing, running, 0n}) == PoolLifecycleState{closing, running, 0n} : PoolLifecycleState}

def release_reader_saturates_at_zero(closing, running):
  {==}

law release_reader_decrements_active:
  for +closing: Bool
  for +running: Nat
  for +k: Nat
  {flight_release_reader_step(PoolLifecycleState{closing, running, 1n+k}) == PoolLifecycleState{closing, running, k} : PoolLifecycleState}

def release_reader_decrements_active(closing, running, k):
  {==}
