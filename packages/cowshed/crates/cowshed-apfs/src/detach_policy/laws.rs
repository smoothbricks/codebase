//! `detach_policy` bound to its proven model, `specs/cowshed/laws/apfs_substrate.bend`.
//!
//! Runs the emitted Bend2 model and [`super::decide_dissent`] / [`super::grace_expired`] on the
//! model's enumerated corpus, its seeded draws, and `proptest!` strategies (including multi-step
//! unmount/detach state-machine traces with an injected logical clock — zero real sleeps).

use std::time::Duration;

use proptest::prelude::*;

use super::{DissentAction, decide_dissent, grace_expired};
use crate::DetachIntent;
use crate::mounts::UnmountMode;

// Regenerate with bun run --filter @smoothbricks/cowshed emit-apfs-substrate-law.
#[rustfmt::skip]
mod model;

fn to_code_intent(intent: &model::Intent) -> DetachIntent {
    match intent {
        model::Intent::WhenIdle => DetachIntent::WhenIdle,
        model::Intent::WithinGrace => DetachIntent::WithinGrace,
        model::Intent::Release => DetachIntent::Release,
    }
}

fn to_code_mode(mode: &model::Mode) -> UnmountMode {
    match mode {
        model::Mode::Normal => UnmountMode::Normal,
        model::Mode::ForceAfterGrace => UnmountMode::ForceAfterGrace,
    }
}

fn to_code_action(action: &model::DissentAction) -> DissentAction {
    match action {
        model::DissentAction::ReturnError => DissentAction::ReturnError,
        model::DissentAction::SleepAndRetry => DissentAction::SleepAndRetry,
        model::DissentAction::ForceOnce => DissentAction::ForceOnce,
    }
}

fn to_model_intent(intent: DetachIntent) -> model::Intent {
    match intent {
        DetachIntent::WhenIdle => model::Intent::WhenIdle,
        DetachIntent::WithinGrace => model::Intent::WithinGrace,
        DetachIntent::Release => model::Intent::Release,
    }
}

fn to_model_mode(mode: UnmountMode) -> model::Mode {
    match mode {
        UnmountMode::Normal => model::Mode::Normal,
        UnmountMode::ForceAfterGrace => model::Mode::ForceAfterGrace,
    }
}

#[test]
fn detach_policy_matches_model_on_corpus_and_seeded_draws() {
    let stats = model::check_detach_policy_check_definedness();
    assert!(stats.passed(), "model self-check failed: {stats:?}");

    for (intent, mode, dissented, expired) in model::corpus_detach_policy_check() {
        let expected = to_code_action(&model::decide_dissent(
            intent.clone(),
            mode.clone(),
            dissented,
            expired,
        ));
        let actual = decide_dissent(
            to_code_intent(&intent),
            to_code_mode(&mode),
            dissented,
            expired,
        );
        assert_eq!(actual, expected);
    }

    let mut rng = model::Rng(model::SEED_DETACH_POLICY_CHECK);
    for _ in 0..model::PROPS_DETACH_POLICY_CHECK {
        let intent = model::gen_Intent(&mut rng, model::PROP_LEN_DETACH_POLICY_CHECK);
        let mode = model::gen_Mode(&mut rng, model::PROP_LEN_DETACH_POLICY_CHECK);
        let dissented = model::gen_Bool(&mut rng, model::PROP_LEN_DETACH_POLICY_CHECK);
        let expired = model::gen_Bool(&mut rng, model::PROP_LEN_DETACH_POLICY_CHECK);
        let expected = to_code_action(&model::decide_dissent(
            intent.clone(),
            mode.clone(),
            dissented,
            expired,
        ));
        let actual = decide_dissent(
            to_code_intent(&intent),
            to_code_mode(&mode),
            dissented,
            expired,
        );
        assert_eq!(actual, expected);
    }
}

fn arb_intent() -> impl Strategy<Value = DetachIntent> {
    prop_oneof![
        Just(DetachIntent::WhenIdle),
        Just(DetachIntent::WithinGrace),
        Just(DetachIntent::Release),
    ]
}

fn arb_mode() -> impl Strategy<Value = UnmountMode> {
    prop_oneof![
        Just(UnmountMode::Normal),
        Just(UnmountMode::ForceAfterGrace),
    ]
}

#[derive(Clone, Copy, Debug)]
enum AttemptOutcome {
    Succeeded,
    Dissented,
    Fatal,
}

fn arb_outcome() -> impl Strategy<Value = AttemptOutcome> {
    prop_oneof![
        Just(AttemptOutcome::Succeeded),
        Just(AttemptOutcome::Dissented),
        Just(AttemptOutcome::Fatal),
    ]
}

proptest! {
    #[test]
    fn proptest_decide_dissent_agrees_with_bend_model(
        intent in arb_intent(),
        mode in arb_mode(),
        dissented in any::<bool>(),
        expired in any::<bool>(),
    ) {
        let expected = to_code_action(&model::decide_dissent(
            to_model_intent(intent),
            to_model_mode(mode),
            dissented,
            expired,
        ));
        let actual = decide_dissent(intent, mode, dissented, expired);
        prop_assert_eq!(actual, expected);
    }

    #[test]
    fn proptest_grace_expired_agrees_with_bend_model(
        polled in 0u64..=20_000,
        elapsed in 0u64..=20_000,
        total in 0u64..=20_000,
    ) {
        let expected = model::grace_expired(polled, elapsed, total);
        let actual = grace_expired(
            Duration::from_millis(polled),
            Duration::from_millis(elapsed),
            Duration::from_millis(total),
        );
        prop_assert_eq!(actual, expected);
    }

    /// Multi-step escalation trace over an injected logical clock: verifies bounded termination,
    /// exact force count (at most once, only for Release after grace), and zero waits for WhenIdle.
    #[test]
    fn proptest_escalation_loop_invariants_without_wall_clock(
        intent in arb_intent(),
        total_ms in 0u64..=2_000,
        poll_ms in 1u64..=500,
        extra_elapsed_per_step_ms in 0u64..=200,
        outcomes in prop::collection::vec(arb_outcome(), 1..=64),
    ) {
        let total = Duration::from_millis(total_ms);
        let poll = Duration::from_millis(poll_ms);
        let mut waited = Duration::ZERO;
        let mut elapsed = Duration::ZERO;
        let mut mode = UnmountMode::Normal;
        let mut sleeps = 0usize;
        let mut forces = 0usize;

        for outcome in outcomes {
            if mode == UnmountMode::ForceAfterGrace {
                forces += 1;
            }
            match outcome {
                AttemptOutcome::Succeeded => break,
                AttemptOutcome::Fatal => {
                    let action = decide_dissent(intent, mode, false, grace_expired(waited, elapsed, total));
                    prop_assert_eq!(action, DissentAction::ReturnError);
                    break;
                }
                AttemptOutcome::Dissented => {
                    let expired = grace_expired(waited, elapsed, total);
                    match decide_dissent(intent, mode, true, expired) {
                        DissentAction::ReturnError => break,
                        DissentAction::ForceOnce => {
                            prop_assert_eq!(intent, DetachIntent::Release);
                            prop_assert_eq!(mode, UnmountMode::Normal);
                            prop_assert!(expired);
                            mode = UnmountMode::ForceAfterGrace;
                        }
                        DissentAction::SleepAndRetry => {
                            prop_assert!(!expired);
                            prop_assert_ne!(intent, DetachIntent::WhenIdle);
                            sleeps += 1;
                            waited = waited.saturating_add(poll);
                            elapsed = elapsed.saturating_add(poll + Duration::from_millis(extra_elapsed_per_step_ms));
                        }
                    }
                }
            }
        }

        if intent == DetachIntent::WhenIdle {
            prop_assert_eq!(sleeps, 0);
            prop_assert_eq!(forces, 0);
        }
        if intent == DetachIntent::WithinGrace {
            prop_assert_eq!(forces, 0);
        }
        prop_assert!(forces <= 1, "at most one forced attempt per unmount/detach");
    }
}
