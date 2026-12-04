//! `capacity_policy` bound to its proven model, `specs/cowshed/laws/apfs_substrate.bend`.
//!
//! Runs the emitted Bend2 model and [`super::adoption_capacity_plan`] / [`super::resize_plan`] on
//! the model's enumerated corpus, its seeded draws, and `proptest!` strategies.

use cowshed_apfs::image::ImageCapacity;
use proptest::prelude::*;

use super::{CapacityPlan, ResizeDecision, adoption_capacity_plan, resize_plan};

// Regenerate with bun run --filter @smoothbricks/cowshed emit-apfs-substrate-law.
#[rustfmt::skip]
mod model;

fn to_code_capacity_plan(plan: &model::CapacityPlan) -> CapacityPlan {
    match plan {
        model::CapacityPlan::KeepCurrent => CapacityPlan::KeepCurrent,
        model::CapacityPlan::GrowToTarget(bytes) => {
            CapacityPlan::GrowToTarget(ImageCapacity::from_bytes(*bytes))
        }
    }
}

fn to_code_resize_decision(decision: &model::ResizeDecision) -> ResizeDecision {
    match decision {
        model::ResizeDecision::RefuseNotGrowing => ResizeDecision::RefuseNotGrowing,
        model::ResizeDecision::RefuseBusy => ResizeDecision::RefuseBusy,
        model::ResizeDecision::ResizeGrow(bytes) => {
            ResizeDecision::Grow(ImageCapacity::from_bytes(*bytes))
        }
    }
}

fn applied_capacity(landing: ImageCapacity, plan: CapacityPlan) -> ImageCapacity {
    match plan {
        CapacityPlan::KeepCurrent => landing,
        CapacityPlan::GrowToTarget(target) => target,
    }
}

#[test]
fn capacity_policy_matches_model_on_corpus_and_seeded_draws() {
    let stats = model::check_capacity_policy_check_definedness();
    assert!(stats.passed(), "model self-check failed: {stats:?}");

    for (landing, target) in model::corpus_capacity_policy_check() {
        let expected = to_code_capacity_plan(&model::adoption_capacity_plan(landing, target));
        let actual = adoption_capacity_plan(
            ImageCapacity::from_bytes(landing),
            ImageCapacity::from_bytes(target),
        );
        assert_eq!(actual, expected);
        assert_eq!(
            applied_capacity(ImageCapacity::from_bytes(landing), actual).bytes(),
            model::adopted_capacity(landing, target)
        );
    }

    let mut rng = model::Rng(model::SEED_CAPACITY_POLICY_CHECK);
    for _ in 0..model::PROPS_CAPACITY_POLICY_CHECK {
        let landing = model::gen_Nat(&mut rng, model::PROP_LEN_CAPACITY_POLICY_CHECK);
        let target = model::gen_Nat(&mut rng, model::PROP_LEN_CAPACITY_POLICY_CHECK);
        let expected = to_code_capacity_plan(&model::adoption_capacity_plan(landing, target));
        let actual = adoption_capacity_plan(
            ImageCapacity::from_bytes(landing),
            ImageCapacity::from_bytes(target),
        );
        assert_eq!(actual, expected);
    }
}

proptest! {
    #[test]
    fn proptest_adoption_capacity_plan_matches_bend_model(
        landing in 0u64..=100_000,
        target in 0u64..=100_000,
    ) {
        let expected = to_code_capacity_plan(&model::adoption_capacity_plan(landing, target));
        let actual = adoption_capacity_plan(
            ImageCapacity::from_bytes(landing),
            ImageCapacity::from_bytes(target),
        );
        prop_assert_eq!(actual, expected);
        let final_bytes = applied_capacity(ImageCapacity::from_bytes(landing), actual).bytes();
        prop_assert_eq!(final_bytes, landing.max(target));
        prop_assert_eq!(final_bytes, model::adopted_capacity(landing, target));
    }

    #[test]
    fn proptest_resize_plan_matches_bend_model(
        current in 0u64..=100_000,
        requested in 0u64..=100_000,
        busy in any::<bool>(),
    ) {
        let expected = to_code_resize_decision(&model::resize_plan(current, requested, busy));
        let actual = resize_plan(
            ImageCapacity::from_bytes(current),
            ImageCapacity::from_bytes(requested),
            busy,
        );
        prop_assert_eq!(actual, expected);
    }
}
