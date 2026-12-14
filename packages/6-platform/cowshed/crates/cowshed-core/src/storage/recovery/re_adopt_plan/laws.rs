//! `re_adopt_plan` bound to its proven model, `specs/cowshed/laws/apfs_substrate.bend`.
//!
//! Runs the emitted Bend2 model and the Rust production planners on the model's corpus, seeded
//! draws, and `proptest!` strategies across all re-adoption decision surfaces.

use proptest::prelude::*;

use super::{
    EmptySlotPlan, EntryAction, IntentState, LinkedCount, MainKind, MissingBuildKind,
    MissingBuildPlan, PublishPlan, RecordState, SwapPlan, build_swap_plan, empty_build_slot_plan,
    missing_main_build_plan, re_adopt_entry, retained_build_publication_plan,
};

// Regenerate with bun run --filter @smoothbricks/cowshed emit-apfs-substrate-law.
#[rustfmt::skip]
mod model;

fn to_model_intent_state(state: IntentState) -> model::IntentState {
    match state {
        IntentState::None => model::IntentState::NoIntent,
        IntentState::UnfinishedReAdopt => model::IntentState::UnfinishedReAdopt,
        IntentState::CompletedReAdopt => model::IntentState::CompletedReAdopt,
        IntentState::Other => model::IntentState::OtherIntent,
    }
}

fn to_code_entry_action(action: &model::EntryAction) -> EntryAction {
    match action {
        model::EntryAction::ResumeRecorded => EntryAction::ResumeRecorded,
        model::EntryAction::StartFresh => EntryAction::StartFresh,
    }
}

fn to_model_linked(linked: LinkedCount) -> model::LinkedCount {
    match linked {
        LinkedCount::Zero => model::LinkedCount::ZeroLinked,
        LinkedCount::One => model::LinkedCount::OneLinked,
        LinkedCount::Many => model::LinkedCount::ManyLinked,
    }
}

fn to_code_missing_build_plan(plan: &model::MissingBuildPlan) -> MissingBuildPlan {
    match plan {
        model::MissingBuildPlan::NoBuild => MissingBuildPlan::NoBuild,
        model::MissingBuildPlan::KeepSurviving => MissingBuildPlan::KeepSurviving,
        model::MissingBuildPlan::PublishEmpty => MissingBuildPlan::PublishEmpty,
        model::MissingBuildPlan::RefuseConflict => MissingBuildPlan::RefuseConflict,
        model::MissingBuildPlan::RefuseIntegrity => MissingBuildPlan::RefuseIntegrity,
    }
}

fn to_model_main(main: MainKind) -> model::MainKind {
    match main {
        MainKind::Retained => model::MainKind::RetainedMain,
        MainKind::Missing => model::MainKind::MissingMain,
    }
}

fn to_model_missing_build_kind(kind: MissingBuildKind) -> model::MissingBuildKind {
    match kind {
        MissingBuildKind::None => model::MissingBuildKind::MissingNone,
        MissingBuildKind::Empty => model::MissingBuildKind::MissingEmpty,
        MissingBuildKind::Kept => model::MissingBuildKind::MissingKept,
    }
}

fn to_code_publish_plan(plan: &model::PublishPlan) -> PublishPlan {
    match plan {
        model::PublishPlan::NothingToPublish => PublishPlan::NothingToPublish,
        model::PublishPlan::PublishMissingEmpty => PublishPlan::PublishMissingEmpty,
        model::PublishPlan::SeedMissingKept => PublishPlan::SeedMissingKept,
        model::PublishPlan::PublishReplacement => PublishPlan::PublishReplacement,
        model::PublishPlan::DiscardAndPublishEmpty => PublishPlan::DiscardAndPublishEmpty,
        model::PublishPlan::RefuseClaimMismatch => PublishPlan::RefuseClaimMismatch,
    }
}

fn to_code_record_state(record: &model::RecordState) -> RecordState {
    match record {
        model::RecordState::RecAbsent => RecordState::Absent,
        model::RecordState::RecRegisteredOurs => RecordState::RegisteredOurs,
        model::RecordState::RecPublishedOurs => RecordState::PublishedOurs,
        model::RecordState::RecForeign => RecordState::Foreign,
    }
}

fn to_model_record_state(record: RecordState) -> model::RecordState {
    match record {
        RecordState::Absent => model::RecordState::RecAbsent,
        RecordState::RegisteredOurs => model::RecordState::RecRegisteredOurs,
        RecordState::PublishedOurs => model::RecordState::RecPublishedOurs,
        RecordState::Foreign => model::RecordState::RecForeign,
    }
}

fn to_code_empty_slot(plan: &model::EmptySlotPlan) -> EmptySlotPlan {
    match plan {
        model::EmptySlotPlan::CreateEmpty => EmptySlotPlan::CreateEmpty,
        model::EmptySlotPlan::MountExisting => EmptySlotPlan::MountExisting,
        model::EmptySlotPlan::RefuseUnownedImage => EmptySlotPlan::RefuseUnownedImage,
        model::EmptySlotPlan::RefuseForeignRecord => EmptySlotPlan::RefuseForeignRecord,
        model::EmptySlotPlan::RefuseMissingImage => EmptySlotPlan::RefuseMissingImage,
    }
}

fn to_code_swap(plan: &model::SwapPlan) -> SwapPlan {
    match plan {
        model::SwapPlan::SwapPublish => SwapPlan::Publish,
        model::SwapPlan::SwapAlreadyPublished => SwapPlan::AlreadyPublished,
        model::SwapPlan::SwapRefuseOccupied => SwapPlan::RefuseOccupied,
        model::SwapPlan::SwapRefuseMissing => SwapPlan::RefuseMissing,
    }
}

#[test]
fn re_adopt_plan_matches_model_on_corpus_and_seeded_draws() {
    let stats = model::check_re_adopt_check_definedness();
    assert!(stats.passed(), "model self-check failed: {stats:?}");

    for (image_exists, record) in model::corpus_re_adopt_check() {
        let expected =
            to_code_empty_slot(&model::empty_build_slot_plan(image_exists, record.clone()));
        let actual = empty_build_slot_plan(image_exists, to_code_record_state(&record));
        assert_eq!(actual, expected);
    }

    let mut rng = model::Rng(model::SEED_RE_ADOPT_CHECK);
    for _ in 0..model::PROPS_RE_ADOPT_CHECK {
        let image_exists = model::gen_Bool(&mut rng, model::PROP_LEN_RE_ADOPT_CHECK);
        let record = model::gen_RecordState(&mut rng, model::PROP_LEN_RE_ADOPT_CHECK);
        let expected =
            to_code_empty_slot(&model::empty_build_slot_plan(image_exists, record.clone()));
        let actual = empty_build_slot_plan(image_exists, to_code_record_state(&record));
        assert_eq!(actual, expected);
    }
}

fn arb_intent_state() -> impl Strategy<Value = IntentState> {
    prop_oneof![
        Just(IntentState::None),
        Just(IntentState::UnfinishedReAdopt),
        Just(IntentState::CompletedReAdopt),
        Just(IntentState::Other),
    ]
}

fn arb_linked_count() -> impl Strategy<Value = LinkedCount> {
    prop_oneof![
        Just(LinkedCount::Zero),
        Just(LinkedCount::One),
        Just(LinkedCount::Many),
    ]
}

fn arb_main_kind() -> impl Strategy<Value = MainKind> {
    prop_oneof![Just(MainKind::Retained), Just(MainKind::Missing)]
}

fn arb_missing_build_kind() -> impl Strategy<Value = MissingBuildKind> {
    prop_oneof![
        Just(MissingBuildKind::None),
        Just(MissingBuildKind::Empty),
        Just(MissingBuildKind::Kept),
    ]
}

fn arb_record_state() -> impl Strategy<Value = RecordState> {
    prop_oneof![
        Just(RecordState::Absent),
        Just(RecordState::RegisteredOurs),
        Just(RecordState::PublishedOurs),
        Just(RecordState::Foreign),
    ]
}

proptest! {
    #[test]
    fn proptest_re_adopt_entry_matches_bend_model(state in arb_intent_state()) {
        let expected = to_code_entry_action(&model::re_adopt_entry(to_model_intent_state(state)));
        prop_assert_eq!(re_adopt_entry(state), expected);
    }

    #[test]
    fn proptest_missing_main_build_plan_matches_bend_model(
        linked in arb_linked_count(),
        recorded_build in any::<bool>(),
        path_lingers in any::<bool>(),
    ) {
        let expected = to_code_missing_build_plan(&model::missing_main_build_plan(
            to_model_linked(linked),
            recorded_build,
            path_lingers,
        ));
        prop_assert_eq!(
            missing_main_build_plan(linked, recorded_build, path_lingers),
            expected
        );
    }

    #[test]
    fn proptest_retained_build_publication_plan_matches_bend_model(
        main in arb_main_kind(),
        missing_build in arb_missing_build_kind(),
        has_recorded_build in any::<bool>(),
        has_claim in any::<bool>(),
        claim_matches in any::<bool>(),
        retained_present in any::<bool>(),
        replacement_published in any::<bool>(),
    ) {
        let expected = to_code_publish_plan(&model::retained_build_publication_plan(
            to_model_main(main),
            to_model_missing_build_kind(missing_build),
            has_recorded_build,
            has_claim,
            claim_matches,
            retained_present,
            replacement_published,
        ));
        let actual = retained_build_publication_plan(
            main,
            missing_build,
            has_recorded_build,
            has_claim,
            claim_matches,
            retained_present,
            replacement_published,
        );
        prop_assert_eq!(actual, expected);
    }

    #[test]
    fn proptest_empty_build_slot_and_swap_match_bend_model(
        image_exists in any::<bool>(),
        record in arb_record_state(),
        staged_exists in any::<bool>(),
        published_exists in any::<bool>(),
    ) {
        let expected_slot = to_code_empty_slot(&model::empty_build_slot_plan(
            image_exists,
            to_model_record_state(record),
        ));
        prop_assert_eq!(empty_build_slot_plan(image_exists, record), expected_slot);

        let expected_swap = to_code_swap(&model::build_swap_plan(staged_exists, published_exists));
        prop_assert_eq!(build_swap_plan(staged_exists, published_exists), expected_swap);
    }
}
