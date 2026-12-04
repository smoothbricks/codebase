//! Pure build-volume adoption and resize capacity decisions (16_build_volumes.md, "Substrate").
//!
//! `specs/cowshed/laws/apfs_substrate.bend` proves that adoption never shrinks either the landing
//! volume or its target (`adopted_capacity(landing, target) == max(landing, target)`), and that
//! resize checks non-growing capacities before busy refusals and grows only when strictly growing
//! and idle. `laws.rs` binds this module directly to the emitted model and `proptest!`.

use cowshed_apfs::image::ImageCapacity;

#[cfg(test)]
mod laws;

/// Whether a volume must grow to reach `target` or already meets it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CapacityPlan {
    KeepCurrent,
    GrowToTarget(ImageCapacity),
}

/// Pure adoption capacity decision: grow `landing` only when it is strictly smaller than `target`,
/// so adoption ends at `max(landing, target)`.
pub(crate) fn adoption_capacity_plan(
    landing: ImageCapacity,
    target: ImageCapacity,
) -> CapacityPlan {
    if landing.bytes() < target.bytes() {
        CapacityPlan::GrowToTarget(target)
    } else {
        CapacityPlan::KeepCurrent
    }
}

/// Pure build-volume resize decision: non-growing capacities always refuse as usage before busy
/// checks, busy volumes refuse as conflict, and only strictly larger idle requests grow.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResizeDecision {
    RefuseNotGrowing,
    RefuseBusy,
    Grow(ImageCapacity),
}

pub(crate) fn resize_plan(
    current: ImageCapacity,
    requested: ImageCapacity,
    busy: bool,
) -> ResizeDecision {
    if requested.bytes() <= current.bytes() {
        ResizeDecision::RefuseNotGrowing
    } else if busy {
        ResizeDecision::RefuseBusy
    } else {
        ResizeDecision::Grow(requested)
    }
}
