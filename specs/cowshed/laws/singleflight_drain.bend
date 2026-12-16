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

type FlightJoinResult is Data:
  FlightJoinResult{state: PoolLifecycleState, action: FlightJoinAction}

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

# Atomically decide how a new caller joins a singleflight key AND update pool lifecycle counts
# inside the proven kernel (zero external counter increments in callers).
def flight_join_step(state: PoolLifecycleState, phase: FlightPhase) -> FlightJoinResult:
  match state:
    case PoolLifecycleState{closing, runningFlights, activeReaders}:
      match closing:
        case True{}:
          FlightJoinResult{PoolLifecycleState{True{}, runningFlights, activeReaders}, JoinRejectClosing{}}
        case False{}:
          match phase:
            case FlightAbsent{}:
              FlightJoinResult{PoolLifecycleState{False{}, 1n+runningFlights, activeReaders}, JoinAsLeader{}}
            case FlightRunning{}:
              FlightJoinResult{PoolLifecycleState{False{}, runningFlights, activeReaders}, JoinAsFollower{}}
            case FlightSucceeded{}:
              FlightJoinResult{PoolLifecycleState{False{}, runningFlights, 1n+activeReaders}, JoinCacheHitReader{}}
            case FlightFailed{}:
              FlightJoinResult{PoolLifecycleState{False{}, runningFlights, activeReaders}, JoinCacheHitFailed{}}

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
  for +running: Nat
  for +readers: Nat
  for +phase: FlightPhase
  {flight_join_step(PoolLifecycleState{True{}, running, readers}, phase) == FlightJoinResult{PoolLifecycleState{True{}, running, readers}, JoinRejectClosing{}} : FlightJoinResult}

def closing_rejects_all_new_joins(running, readers, phase):
  {==}

law running_flight_never_spawns_second_leader:
  for +running: Nat
  for +readers: Nat
  {flight_join_step(PoolLifecycleState{False{}, running, readers}, FlightRunning{}) == FlightJoinResult{PoolLifecycleState{False{}, running, readers}, JoinAsFollower{}} : FlightJoinResult}

def running_flight_never_spawns_second_leader(running, readers):
  {==}

law join_leader_increments_running_by_one:
  for +running: Nat
  for +readers: Nat
  {flight_join_step(PoolLifecycleState{False{}, running, readers}, FlightAbsent{}) == FlightJoinResult{PoolLifecycleState{False{}, 1n+running, readers}, JoinAsLeader{}} : FlightJoinResult}

def join_leader_increments_running_by_one(running, readers):
  {==}

law join_cache_hit_increments_readers_by_one:
  for +running: Nat
  for +readers: Nat
  {flight_join_step(PoolLifecycleState{False{}, running, readers}, FlightSucceeded{}) == FlightJoinResult{PoolLifecycleState{False{}, running, 1n+readers}, JoinCacheHitReader{}} : FlightJoinResult}

def join_cache_hit_increments_readers_by_one(running, readers):
  {==}

law complete_success_adds_all_readers_and_decrements_running:
  for +closing: Bool
  for +r: Nat
  for +readers: Nat
  for +followers: Nat
  {flight_complete_step(PoolLifecycleState{closing, 1n+r, readers}, True{}, followers) == PoolLifecycleState{closing, r, Nat.add(1n+followers, readers)} : PoolLifecycleState}

def complete_success_adds_all_readers_and_decrements_running(closing, r, readers, followers):
  {==}

law complete_failure_decrements_running_and_preserves_readers:
  for +closing: Bool
  for +r: Nat
  for +readers: Nat
  for +followers: Nat
  {flight_complete_step(PoolLifecycleState{closing, 1n+r, readers}, False{}, followers) == PoolLifecycleState{closing, r, readers} : PoolLifecycleState}

def complete_failure_decrements_running_and_preserves_readers(closing, r, readers, followers):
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
