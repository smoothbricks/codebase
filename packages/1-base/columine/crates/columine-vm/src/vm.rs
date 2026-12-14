//! Reducer VM dispatch loop, runtime undo/delta machinery, TTL eviction, and
//! read/iteration operations.
//!
//! [`Vm`] owns [`UndoState`] and [`bitmap_ops::BitmapEnv`]. Bindings keep one
//! long-lived instance per module instance.
//!
//! Mutations reserve bounded physical before-byte records before writing.
//! Overflow snapshots use exact-size allocations for every state size, so
//! mutations remain recoverable after overflow without a wasm-specific size
//! cap: the first write past the record budget copies the image into the
//! VM's one retained image buffer, and rollback restores it before replaying
//! the records in reverse.
//!
//! The allocator handles temporary bitmap storage; no separate scratch reset
//! step is observable at entrypoint boundaries.

use crate::aggregates::{self, AggKind, TypeMask};
use crate::bitmap_ops::{
    self, BitmapAlgebraOp, BitmapEnv, BitmapSource, batch_bitmap_add, batch_bitmap_algebra_in,
    batch_bitmap_remove, get_bitmap_storage,
};
use crate::bytes;
use crate::capacity::{Admission, CapacityCounts, CapacityScratch};
use crate::change_feed::{Change, ChangeFeed, FeedWork, Source};
use crate::hash_table;
use crate::hashmap_ops::{self, CmpType, Strategy};
use crate::hashset_ops;
use crate::hooks::{ByteCapture, CaptureFrame, EraseScratch, VmHooks};
use crate::key_index::{
    HashIndex, INDEX_WRITES_MAX, IndexWrites, InsertPlan, InternBytes, Key, KeyCx, KeyIndex,
    KeyScratch, NoStrings, RemovePlan,
};
use crate::meta::{SlotMetaView, mark_meta, mark_ranges, slot_meta_base};
use crate::nested;
use crate::removal_cut::{self, CutKey, RemovalCuts, SlotCuts};
use crate::row_exprs::{LiveColumns, StoredBinding, StoredRow};
use crate::scratch::ScratchDemand;
use crate::state_init::{self, EVICTION_ENTRY_SIZE, GrowthRoom};
use crate::struct_map::{
    ArenaRegion, ColumnValidity, StructMap2Slot, StructMapSlot, StructRows, Validity,
    scalar_cell_encoded, scalar_cell_order_key, scalar_order_key,
};
use crate::temporal::{NO_COMPANION, Temporal};
use crate::ttl_plan::{TtlBatchPlan, TtlBatchScratch, consume_ttl_batch, prepare_ttl_batch};
use crate::undo_log::{FLAT_UNDO_ENTRY_SIZE, FlatUndoEntry, FlatUndoOp};
use crate::watch_log::{NetAnswer, NetChanges, Prior, Recorders, WatchLog, scalar_prior};
use bitmosaic::BitmosaicView;
use columine_types::DEFAULT_ACCEPTED_PROGRAM_MAGICS;
use columine_types::operand::Operands;

use crate::element_body::{
    BodyPlan, OperandRead, Skip, WideOperands, plan_element_body, walk_operands, widen_element_body,
};
use columine_types::types::{
    AggType, ChangeFlag, EMPTY_KEY, ErrorCode, MAX_GUARD_COMPONENTS, MAX_SCATTER_ROUTES,
    NO_PARENT_TS_COL, Opcode, ProgramHeader, SCATTER_SKIP, SLOT_META_SIZE, SlotMetaOffset,
    SlotType, StateFlags, StateHeaderOffset, StructFieldType, TOMBSTONE, align8, arena_elem_size,
    is_arena_field_type, state_num_slots, struct_field_size,
};
use core::sync::atomic::Ordering;

/// Read one operand of an instruction [`body_op_len`] has already measured,
/// or refuse the program: a `None` here is a malformed operand.
macro_rules! operand {
    ($read:expr) => {
        match $read {
            Some(value) => value,
            None => return INVALID_PROGRAM,
        }
    };
}

// =============================================================================
// Input columns — bounded typed views
// =============================================================================

/// The VM's state, program, and column bytes are little-endian. Typed views
/// therefore require aligned input and are only available on little-endian
/// targets.
#[cfg(target_endian = "big")]
compile_error!("columine-vm input-column views require a little-endian target");

/// View a batch column as u32 cells.
///
/// Section columns (FOR_EACH/scatter sources) may be shorter than `batch_len`;
/// each operation reads the extent its semantics require. The view clamps to
/// complete cells and exposes the shorter extent. An operation that
/// over-indexes then panics at the access, making the boundary error visible.
pub fn col_u32(col: &[u8], batch_len: u32) -> &[u32] {
    let usable = (col.len() & !3).min(batch_len as usize * 4);
    // SAFETY: length within `col`; alignment checked via the `prefix`
    // assert below; u32 has no invalid bit patterns; the returned slice
    // borrows `col`, so no lifetime extension happens.
    let (prefix, cells, _) = unsafe { col[..usable].align_to::<u32>() };
    columine_types::check!(prefix.is_empty(), "u32 column misaligned");
    cells
}

/// View a batch column as f64 cells; see [`col_u32`] for extent rules.
pub fn col_f64(col: &[u8], batch_len: u32) -> &[f64] {
    let usable = (col.len() & !7).min(batch_len as usize * 8);
    // SAFETY: as in `col_u32`; every bit pattern is a valid f64.
    let (prefix, cells, _) = unsafe { col[..usable].align_to::<f64>() };
    columine_types::check!(prefix.is_empty(), "f64 column misaligned");
    cells
}

/// Reverse views (typed slice → LE bytes) for callers that own typed
/// columns (tests, bindings). Always sound: u8 alignment is 1 and every byte
/// of the source is initialized.
pub fn u32s_as_bytes(v: &[u32]) -> &[u8] {
    // SAFETY: see above — alignment 1, length exact, lifetime tied to `v`.
    unsafe { core::slice::from_raw_parts(v.as_ptr().cast(), v.len() * 4) }
}

pub fn f64s_as_bytes(v: &[f64]) -> &[u8] {
    // SAFETY: as in `u32s_as_bytes`.
    unsafe { core::slice::from_raw_parts(v.as_ptr().cast(), v.len() * 8) }
}

pub fn i64s_as_bytes(v: &[i64]) -> &[u8] {
    // SAFETY: as in `u32s_as_bytes`.
    unsafe { core::slice::from_raw_parts(v.as_ptr().cast(), v.len() * 8) }
}

pub(crate) fn u64s_as_bytes(v: &[u64]) -> &[u8] {
    // SAFETY: as in `u32s_as_bytes`.
    unsafe { core::slice::from_raw_parts(v.as_ptr().cast(), v.len() * 8) }
}

/// View a batch column as i64 cells; see [`col_u32`] for extent rules.
pub fn col_i64(col: &[u8], batch_len: u32) -> &[i64] {
    let usable = (col.len() & !7).min(batch_len as usize * 8);
    // SAFETY: as in `col_u32`.
    let (prefix, cells, _) = unsafe { col[..usable].align_to::<i64>() };
    columine_types::check!(prefix.is_empty(), "i64 column misaligned");
    cells
}

/// Batch-extent views: the op indexes rows `0..batch_len`, so the column MUST
/// cover the whole batch. `None` is a malformed batch — the caller answers
/// with `ErrorCode::ColumnUnderrun` instead of the clamped view's panic. The
/// clamped `col_*` views above stay for section columns, whose extent is the
/// op's own (`ForEach` array offsets, scatter sources); the two contracts are
/// separate functions so a call site names which one it means.
pub fn col_u32_exact(col: &[u8], batch_len: u32) -> Option<&[u32]> {
    let cells = col_u32(col, batch_len);
    (cells.len() >= batch_len as usize).then_some(cells)
}

pub fn col_f64_exact(col: &[u8], batch_len: u32) -> Option<&[f64]> {
    let cells = col_f64(col, batch_len);
    (cells.len() >= batch_len as usize).then_some(cells)
}

pub fn col_i64_exact(col: &[u8], batch_len: u32) -> Option<&[i64]> {
    let cells = col_i64(col, batch_len);
    (cells.len() >= batch_len as usize).then_some(cells)
}

/// Take a batch-extent view inside a `-> u32` VM dispatch body, refusing the
/// batch with `ColumnUnderrun` when the column cannot cover it.
macro_rules! batch_col {
    ($view:expr) => {
        match $view {
            Some(cells) => cells,
            None => return ErrorCode::ColumnUnderrun as u32,
        }
    };
}

/// A raw comparison/timestamp column checked to cover `batch_len` values at
/// `cmp_type`'s stride, so `read_cmp_value` stays in bounds by construction.
fn cmp_col_exact(col: &[u8], batch_len: u32, cmp_type: CmpType) -> Option<&[u8]> {
    (col.len() >= batch_len as usize * cmp_type.stride()).then_some(col)
}

/// Return bounded column views. Empty batches may provide fewer pointers than
/// the program references because no column is dereferenced; out-of-range
/// entries therefore resolve to an empty column. With a non-empty batch, a
/// missing pointer is an FFI-boundary bug and the typed-view length assertion
/// reports it.
#[inline(always)]
pub fn col_at<'a>(cols: &[&'a [u8]], idx: usize) -> &'a [u8] {
    cols.get(idx).copied().unwrap_or(&[])
}

// =============================================================================
// Eviction entries — 16-byte little-endian records

/// `EvictionEntry` layout: `timestamp:f64 @0, key_or_idx:u32 @8, value:u32 @12`
/// (layout pinned in columine-types; byte size is `state_init::EVICTION_ENTRY_SIZE`).
/// Accessors below address entry `i` of the index/buffer starting at `base`.
fn evict_ts(state: &[u8], base: u32, i: u32) -> f64 {
    bytes::read_f64(state, base + i * EVICTION_ENTRY_SIZE)
}

fn evict_key(state: &[u8], base: u32, i: u32) -> u32 {
    bytes::read_u32(state, base + i * EVICTION_ENTRY_SIZE + 8)
}

fn evict_value(state: &[u8], base: u32, i: u32) -> u32 {
    bytes::read_u32(state, base + i * EVICTION_ENTRY_SIZE + 12)
}

fn evict_write(state: &mut [u8], base: u32, i: u32, ts: f64, key: u32, value: u32) {
    let off = base + i * EVICTION_ENTRY_SIZE;
    bytes::write_f64(state, off, ts);
    bytes::write_u32(state, off + 8, key);
    bytes::write_u32(state, off + 12, value);
}

fn evict_copy(state: &mut [u8], base: u32, dst: u32, src: u32) {
    let (ts, key, value) = (
        evict_ts(state, base, src),
        evict_key(state, base, src),
        evict_value(state, base, src),
    );
    evict_write(state, base, dst, ts, key, value);
}

// =============================================================================
// TTL eviction operations
// =============================================================================

/// Shift eviction entries left after removing an item.
fn shift_eviction_left(state: &mut [u8], base: u32, count: u32, size: u32) {
    if count >= size {
        return;
    }
    for i in 0..size - count {
        evict_copy(state, base, i, i + count);
    }
}

/// Find the latest eviction timestamp for a key, if present.
pub fn find_latest_eviction_timestamp_for_key(
    state: &[u8],
    meta: &SlotMetaView,
    key: u32,
) -> Option<f64> {
    let base = meta.eviction_index_offset(state);
    let size = meta.eviction_index_size(state);
    (0..size)
        .rev()
        .find(|&i| evict_key(state, base, i) == key)
        .map(|i| evict_ts(state, base, i))
}

/// Return whether an eviction entry is current (no newer entry for its key).
fn is_eviction_entry_current(state: &[u8], base: u32, size: u32, entry_idx: u32, key: u32) -> bool {
    ((entry_idx + 1)..size).all(|i| evict_key(state, base, i) != key)
}

/// Remove only primary payload bytes. Metadata and TTL have one enclosing
/// owner; each paid probe/patch plan is consumed once within that authority.
/// Answers the eviction the change feed records, with a hash map's prior
/// value, or `None` when the key was not held.
fn remove_entry_by_key(
    delta_mode: bool,
    undo: &mut UndoState,
    env: &mut BitmapEnv,
    state: &mut [u8],
    meta: &SlotMetaView,
    key: u32,
) -> Result<Option<Change>, ErrorCode> {
    let EraseScratch {
        mut ranges,
        mut payload_ranges,
    } = core::mem::take(&mut undo.erase_scratch);
    ranges.clear();
    payload_ranges.clear();
    let result = (|| match meta.slot_type() {
        SlotType::HashMap | SlotType::HashSet => {
            let table = if meta.slot_type() == SlotType::HashMap {
                hashmap_ops::bind_slot_map(meta)
            } else {
                hashset_ops::bind_slot_set(meta)
            };
            let Some(position) = table.find(state, key) else {
                return Ok(None);
            };
            let erase = table.plan_erase_at(state, position);
            let capture = undo.begin_capture(state, || {
                table.erase_ranges(&erase, &mut ranges);
                if meta.has_hashmap_timestamp_storage() {
                    erase.for_each_destination_run(|start, len| {
                        ranges.push((hashmap_ops::cmp_lane_off(meta) + start * 8, len * 8));
                    });
                }
                ranges.as_slice()
            })?;
            let evicted = if meta.slot_type() == SlotType::HashMap {
                let old = table.entry_u32_at(state, position);
                hashmap_ops::erase_slot_map_planned(state, meta, &table, &erase);
                Change::Evicted(Some(u64::from(old)))
            } else {
                table.erase_planned(state, &erase, |_, _, _| {});
                Change::Evicted(None)
            };
            undo.finish_capture(delta_mode, state, capture);
            Ok(Some(evicted))
        }
        SlotType::Bitmap => {
            let storage = get_bitmap_storage(meta);
            let removes = [key];
            let prepared = bitmap_ops::prepare_bitmap_patch(env, state, storage, &[], &removes)?;
            let mut tail = prepared.cleared_tail_range();
            for &(offset, len) in prepared.mutation_ranges() {
                if let Some((tail_offset, tail_len)) = tail
                    && tail_offset <= offset
                {
                    bitmap_ops::push_payload_capture_range(
                        &mut payload_ranges,
                        storage.payload_offset(),
                        tail_offset,
                        tail_len,
                    )?;
                    tail = None;
                }
                bitmap_ops::push_payload_capture_range(
                    &mut payload_ranges,
                    storage.payload_offset(),
                    offset,
                    len,
                )?;
            }
            if let Some((offset, len)) = tail {
                bitmap_ops::push_payload_capture_range(
                    &mut payload_ranges,
                    storage.payload_offset(),
                    offset,
                    len,
                )?;
            }
            let capture = undo.begin_capture(prepared.state(), || &payload_ranges)?;
            let (report, state) = prepared.apply_with_cleared_tail();
            undo.finish_capture(delta_mode, state, capture);
            Ok((report.removed == 1).then_some(Change::Evicted(None)))
        }
        SlotType::Array => {
            if key >= meta.capacity {
                return Ok(None);
            }
            let offset = meta
                .offset
                .checked_add(key.checked_mul(4).ok_or(ErrorCode::InvalidState)?)
                .ok_or(ErrorCode::InvalidState)?;
            if offset
                .checked_add(4)
                .is_none_or(|end| end as usize > state.len())
            {
                return Err(ErrorCode::InvalidState);
            }
            let current = bytes::read_u32(state, offset);
            if current == EMPTY_KEY || current == TOMBSTONE {
                return Ok(None);
            }
            let capture = undo.begin_capture(state, || [(offset, 4)])?;
            bytes::write_u32(state, offset, TOMBSTONE);
            undo.finish_capture(delta_mode, state, capture);
            Ok(Some(Change::Evicted(None)))
        }
        SlotType::ConditionTree => {
            let capture = undo.begin_capture(state, || [(meta.offset, 8)])?;
            let generation = bytes::read_u32(state, meta.offset).wrapping_add(1);
            bytes::write_u32(state, meta.offset, generation);
            bytes::write_u32(state, meta.offset + 4, key);
            undo.finish_capture(delta_mode, state, capture);
            Ok(Some(Change::Evicted(None)))
        }
        SlotType::Aggregate
        | SlotType::StructMap
        | SlotType::StructMap2
        | SlotType::OrderedList
        | SlotType::Scalar
        | SlotType::Nested => Ok(None),
    })();
    undo.erase_scratch = EraseScratch {
        ranges,
        payload_ranges,
    };
    result
}

/// TTL metadata, index shifts and trigger destinations have one outer owner.
/// A refusing payload write is never applied; this owner still closes the
/// exact accepted prefix, including its processed-index compaction.
pub(crate) fn evict_expired(
    delta_mode: bool,
    undo: &mut UndoState,
    rec: &mut Recorders,
    env: &mut BitmapEnv,
    state: &mut [u8],
    meta: &SlotMetaView,
    now: f64,
) -> Result<u32, ErrorCode> {
    if !meta.has_ttl() {
        return Ok(0);
    }
    if !matches!(
        meta.slot_type(),
        SlotType::HashMap | SlotType::HashSet | SlotType::Bitmap
    ) {
        return Err(ErrorCode::InvalidState);
    }
    crate::hooks::ttl_capture_ranges(state, meta, 0)?;
    let cutoff = meta.cutoff(state, now);
    let base = meta.eviction_index_offset(state);
    let initial = meta.eviction_index_size(state);
    let mut expired = 0u32;
    while expired < initial
        && !matches!(
            evict_ts(state, base, expired).partial_cmp(&cutoff),
            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal),
        )
    {
        expired += 1;
    }
    // An OutOfMemory refusal may end this operation at any processed prefix. The
    // maximum actual left-shift destination is the live prefix minus one,
    // never allocated capacity or the already-dead tail.
    let shift_len = if expired == 0 {
        0
    } else {
        (initial - 1)
            .checked_mul(EVICTION_ENTRY_SIZE)
            .ok_or(ErrorCode::InvalidState)?
    };
    let buffer_start = if meta.has_evict_trigger() {
        meta.evicted_count(state)
    } else {
        0
    };
    if buffer_start > state_init::EVICTED_BUFFER_CAP {
        return Err(ErrorCode::InvalidState);
    }
    let buffer_len = if meta.has_evict_trigger() {
        expired
            .min(state_init::EVICTED_BUFFER_CAP - buffer_start)
            .checked_mul(EVICTION_ENTRY_SIZE)
            .ok_or(ErrorCode::InvalidState)?
    } else {
        0
    };
    // A stale-only eviction marks nothing; an eviction that removes marks once.
    let [flag, seq] = mark_ranges(meta.meta_base)
        .map(|(offset, len)| (offset, if expired == 0 { 0 } else { len }));
    let ranges = || {
        [
            (
                meta.meta_base + SlotMetaOffset::SIZE,
                if expired == 0 { 0 } else { 4 },
            ),
            flag,
            seq,
            (
                meta.meta_base + SlotMetaOffset::EVICTION_INDEX_SIZE,
                if expired == 0 { 0 } else { 4 },
            ),
            (meta.meta_base + SlotMetaOffset::EVICTED_COUNT, 4),
            (base, shift_len),
            (
                if buffer_len == 0 {
                    0
                } else {
                    meta.evicted_buffer_offset(state) + buffer_start * EVICTION_ENTRY_SIZE
                },
                buffer_len,
            ),
        ]
    };
    undo.prepare_redo(delta_mode)?;
    let capture = undo.begin_capture(state, ranges)?;
    let mut processed = 0u32;
    let mut removed = 0u32;
    let mut error = None;
    // Whether the watch log takes this call's keys: decided once, at the
    // mark the first removal makes.
    let mut logged = false;
    while processed < expired {
        let key = evict_key(state, base, processed);
        if !is_eviction_entry_current(state, base, initial, processed, key) {
            processed += 1;
            continue;
        }
        if meta.has_evict_trigger() && buffer_start + removed == state_init::EVICTED_BUFFER_CAP {
            error = Some(ErrorCode::CapacityExceeded);
            break;
        }
        match remove_entry_by_key(delta_mode, undo, env, state, meta, key) {
            Ok(Some(change)) => {
                if removed == 0 {
                    meta.mark(state, ChangeFlag::EVICTED);
                    logged = rec.watch.admits(state, meta.slot());
                }
                rec.feed.record_slot(meta.slot(), Key::one(key), change);
                if logged {
                    rec.watch
                        .append_change(state, meta.slot(), Key::one(key), change);
                }
                if meta.has_evict_trigger() {
                    let buffer = meta.evicted_buffer_offset(state);
                    let timestamp = evict_ts(state, base, processed);
                    let value = evict_value(state, base, processed);
                    evict_write(state, buffer, buffer_start + removed, timestamp, key, value);
                    meta.set_evicted_count(state, buffer_start + removed + 1);
                }
                removed += 1;
            }
            Ok(None) => {}
            Err(failure) => {
                error = Some(failure);
                break;
            }
        }
        processed += 1;
    }
    if processed != 0 {
        shift_eviction_left(state, base, processed, initial);
        meta.set_eviction_index_size(state, initial - processed);
    }
    if removed != 0 {
        if let Some(size) = meta.size(state).checked_sub(removed) {
            meta.set_size(state, size);
        } else {
            error = Some(ErrorCode::InvalidState);
        }
    }
    undo.finish_capture(delta_mode, state, capture);
    match error {
        Some(error) => Err(error),
        None => Ok(removed),
    }
}
//#endregion vm-architecture-ttl.evict

// =============================================================================
// Derived-facts header access

pub fn get_derived_facts_offset(state: &[u8]) -> u32 {
    bytes::read_u32(state, StateHeaderOffset::DERIVED_FACTS_OFFSET)
}

/// The CONDITION_TREE slot that owns the derived-facts table, or `None` when
/// the state has no table or names a slot its metadata table does not hold.
pub fn get_derived_facts_slot(state: &[u8]) -> Option<u32> {
    if state[StateHeaderOffset::FLAGS as usize] & StateFlags::HAS_RETE == 0 {
        return None;
    }
    let slot = bytes::read_u32(state, StateHeaderOffset::DERIVED_FACTS_SLOT);
    let meta_end = u64::from(slot_meta_base(slot)) + u64::from(SLOT_META_SIZE);
    (slot < state_num_slots(state) && meta_end <= state.len() as u64).then_some(slot)
}

/// The derived-facts table's cell count: its slot's `u32` capacity, 0 when
/// the state has no table.
pub fn get_derived_facts_capacity(state: &[u8]) -> u32 {
    get_derived_facts_slot(state).map_or(0, |slot| {
        bytes::read_u32(state, slot_meta_base(slot) + SlotMetaOffset::CAPACITY)
    })
}

/// Where the table's occupied-cell count (live facts plus tombstones) lives:
/// its slot's `SIZE` field, or `None` when the state has no table.
pub fn get_derived_facts_occupied_at(state: &[u8]) -> Option<u32> {
    get_derived_facts_slot(state).map(|slot| slot_meta_base(slot) + SlotMetaOffset::SIZE)
}

pub fn get_num_derived_fact_schemas(state: &[u8]) -> u8 {
    state[StateHeaderOffset::NUM_DERIVED_FACT_SCHEMAS as usize]
}

pub fn get_derived_facts_change_flag(state: &[u8]) -> u8 {
    state[StateHeaderOffset::DERIVED_FACTS_CHANGE_FLAG as usize]
}

pub fn set_derived_facts_change_flag(state: &mut [u8], flag: u8) {
    state[StateHeaderOffset::DERIVED_FACTS_CHANGE_FLAG as usize] |= flag;
}

pub fn clear_derived_facts_change_flag(state: &mut [u8]) {
    state[StateHeaderOffset::DERIVED_FACTS_CHANGE_FLAG as usize] = 0;
}

// =============================================================================
// Undo/delta runtime state
// =============================================================================

/// Records one window journals before it overflows. The first write the
/// journal would have to record past it overflows the window instead of
/// being refused: the image is copied, once, into a shadow sized to the
/// state, and from then on the window records nothing new. Journal and
/// shadow storage grow to actual demand and are admitted before any write.
pub const UNDO_CAPACITY: u32 = 16384;

/// What [`Vm::undo_checkpoint`] answers while the window is overflowed.
/// Unrecorded writes may precede such a savepoint, so no rollback can restore
/// it: rolling back to it is `InvalidState`. A savepoint taken before the
/// overflow stays exact.
pub const UNDO_POSITION_OVERFLOWED: u32 = u32::MAX;

/// Source of window generations, unique across every journal in the process,
/// so a capture frame names exactly one window of exactly one journal.
static NEXT_GENERATION: core::sync::atomic::AtomicU64 = core::sync::atomic::AtomicU64::new(1);

fn next_generation() -> u64 {
    NEXT_GENERATION.fetch_add(1, Ordering::Relaxed)
}

/// Read-only lifecycle witness for the scenario lane, not record authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RedoLaneStatus {
    pub active: bool,
    pub entries: usize,
    pub capacity: usize,
}

/// Read-only journal facts. Mutation authority remains with the owning VM.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UndoStatus {
    pub enabled: bool,
    /// The window passed its record budget: the writes since are covered by
    /// the shadow taken before the first of them, not by records. A rollback
    /// to any earlier savepoint restores the shadow, replays the records in
    /// reverse and ends the overflow.
    pub overflow: bool,
    /// The memory could not back the journal or its shadow (`OutOfMemory`):
    /// the refused write and every later one in the window wrote nothing.
    pub refused: bool,
    pub checkpoint: u32,
    pub delta_count: u32,
}

/// Owned, bounded physical undo/delta state for one VM instance.
#[derive(Debug, Default)]
pub(crate) struct UndoState {
    entries: Vec<FlatUndoEntry>,
    redo: Vec<Option<FlatUndoEntry>>,
    redo_active: bool,
    delta_count: u32,
    /// The window passed `UNDO_CAPACITY`: `image` holds the state as it stood
    /// before the first write the journal did not record.
    overflowed: bool,
    /// The VM's one state-sized image buffer: the overflow shadow while
    /// `overflowed`, otherwise the one copy a capacity dry run takes where the
    /// journal could not undo it without one. Kept between windows, so an overflow adds no resident
    /// memory beyond the largest image the VM has already held.
    image: Vec<u8>,
    /// The window's sticky refusal: the memory could not back the journal's
    /// storage or its shadow. Every later write in the window answers
    /// `OutOfMemory` until the window ends.
    out_of_memory: bool,
    enabled: bool,
    state_size: u32,
    /// The open change-flag boundary's snapshot: each slot's change flag and
    /// write sequence (`specs/columine/07-change-feed.md` §6) as it found
    /// them, then the derived-facts flag, whose sequence is unused. Empty
    /// while no boundary is open.
    saved_marks: Vec<SavedMark>,
    /// The change flags and write sequences a capacity dry run found, as
    /// [`Self::saved_marks`] holds them, written back after its rollback:
    /// an open change-flag boundary journals them only when it closes.
    dry_marks: Vec<SavedMark>,
    /// Whole images the journal and capacity admission copied since the VM
    /// was made: an overflow's shadow, its rollback's restore, a dry run on a
    /// copy.
    image_copies: u64,
    reserved_entries: u32,
    capture_depth: u32,
    generation: u64,
    export_start: u32,
    export_count: u32,
    /// The exported range's undo and redo lanes, serialized when it was
    /// exported; storage is kept for the next export.
    export_undo: Vec<u8>,
    export_redo: Vec<u8>,
    capture_scratch: Vec<u8>,
    capture_ranges: Vec<(u32, u32)>,
    ttl_batch_scratch: TtlBatchScratch,
    erase_scratch: EraseScratch,
}

impl UndoState {
    pub fn count(&self) -> u32 {
        self.entries.len() as u32
    }

    pub fn delta_count(&self) -> u32 {
        self.delta_count
    }

    /// Refuse every later write in the window, and answer it now.
    fn refuse(&mut self) -> Result<(), ErrorCode> {
        self.out_of_memory = true;
        Err(ErrorCode::OutOfMemory)
    }

    /// Whether `count` more records stay within the record budget.
    fn within_budget(&self, count: u32) -> bool {
        self.count()
            .checked_add(self.reserved_entries)
            .and_then(|total| total.checked_add(count))
            .is_some_and(|total| total <= UNDO_CAPACITY)
    }

    /// Overflow the window: copy `state` into the shadow before the first
    /// write the journal will not record. A capture open at that moment keeps
    /// its reservation and records on close every chunk whose opening bytes
    /// differ from its closing bytes or from the shadow's, so replaying the
    /// records in reverse over the restored shadow is exact.
    /// Memory that cannot back the shadow refuses as `OutOfMemory`, before
    /// the write.
    fn overflow(&mut self, state: &[u8]) -> Result<(), ErrorCode> {
        debug_assert!(!self.overflowed);
        self.image.clear();
        if self.image.try_reserve(state.len()).is_err() {
            return self.refuse();
        }
        self.image.extend_from_slice(state);
        self.image_copies += 1;
        self.overflowed = true;
        Ok(())
    }

    fn reserve_entries(&mut self, count: u32) -> Result<(), ErrorCode> {
        debug_assert!(self.within_budget(count));
        // Back the admitted entries with storage now, grown geometrically to
        // actual demand, so no later push allocates. Storage that cannot be
        // had refuses as `OutOfMemory`: before any write, and sticky, so the
        // host is told to raise its memory, not to shrink the batch.
        let total = self.entries.len() + (self.reserved_entries + count) as usize;
        if self
            .entries
            .try_reserve(total - self.entries.len())
            .is_err()
            || (self.redo_active && self.redo.try_reserve(total - self.redo.len()).is_err())
        {
            return self.refuse();
        }
        self.reserved_entries += count;
        Ok(())
    }

    /// Admit scenario storage before its first writer, and before any entry
    /// reservation that must cover it. Pure production windows allocate and
    /// write no redo buffer, and neither does an overflowed window: it
    /// records nothing new.
    fn prepare_redo(&mut self, delta_mode: bool) -> Result<(), ErrorCode> {
        if !self.enabled || !delta_mode || self.redo_active || self.overflowed {
            return Ok(());
        }
        if self.out_of_memory {
            return Err(ErrorCode::OutOfMemory);
        }
        debug_assert!(self.redo.is_empty());
        let total = self.entries.len() + self.reserved_entries as usize;
        if self.redo.try_reserve(total).is_err() {
            return self.refuse();
        }
        self.redo.resize(self.entries.len(), None);
        self.redo_active = true;
        Ok(())
    }

    fn push_reserved(&mut self, undo: FlatUndoEntry, redo: Option<FlatUndoEntry>) {
        assert!(
            self.entries.len() < UNDO_CAPACITY as usize,
            "physical journal reservation lost"
        );
        debug_assert!(
            redo.is_none() || self.redo_active,
            "paired lane must be admitted before writing"
        );
        debug_assert!(
            self.entries.len() < self.entries.capacity(),
            "undo entry storage must be admitted before writing"
        );
        self.entries.push(undo);
        if self.redo_active {
            debug_assert_eq!(self.redo.len() + 1, self.entries.len());
            debug_assert!(
                self.redo.len() < self.redo.capacity(),
                "redo storage must be admitted before writing"
            );
            self.redo.push(redo);
        }
        if redo.is_some() {
            self.delta_count = self.count();
        }
    }

    /// How many bytes from `offset` the open change-flag boundary owns: one
    /// at a flag byte, the rest of a slot's write sequence inside one, zero
    /// elsewhere. A capture skips them; the boundary journals them at close.
    fn boundary_owned(&self, offset: u32) -> u32 {
        let Some(slots) = (self.saved_marks.len() as u32).checked_sub(1) else {
            return 0;
        };
        if offset == StateHeaderOffset::DERIVED_FACTS_CHANGE_FLAG {
            return 1;
        }
        let Some(relative) = offset.checked_sub(columine_types::types::STATE_HEADER_SIZE) else {
            return 0;
        };
        if relative / SLOT_META_SIZE >= slots {
            return 0;
        }
        match relative % SLOT_META_SIZE {
            SlotMetaOffset::CHANGE_FLAGS => 1,
            within if within >= SlotMetaOffset::WRITE_SEQ => SLOT_META_SIZE - within,
            _ => 0,
        }
    }

    fn chunk_len(&self, offset: u32, remaining: u32) -> u32 {
        let max = remaining.min(8);
        (1..max)
            .find(|relative| self.boundary_owned(offset + relative) != 0)
            .unwrap_or(max)
    }

    /// Check that `ranges` lie within the image and overlap neither each other
    /// nor an open capture frame's ranges; answers how many chunks a recording
    /// journal must reserve for them.
    fn validate_ranges(&self, state: &[u8], ranges: &[(u32, u32)]) -> Result<u32, ErrorCode> {
        let state_size = u32::try_from(state.len()).map_err(|_| ErrorCode::InvalidState)?;
        let mut count = 0u32;
        for (index, &(offset, len)) in ranges.iter().enumerate() {
            let end = offset.checked_add(len).ok_or(ErrorCode::InvalidState)?;
            if end > state_size {
                return Err(ErrorCode::InvalidState);
            }
            if len == 0 {
                continue;
            }
            for &(other, size) in &ranges[..index] {
                let other_end = other.checked_add(size).ok_or(ErrorCode::InvalidState)?;
                if size != 0 && offset < other_end && other < end {
                    return Err(ErrorCode::InvalidState);
                }
            }
            for &(other, size) in &self.capture_ranges {
                if offset < other + size && other < end {
                    return Err(ErrorCode::InvalidState);
                }
            }
            let mut cursor = offset;
            while cursor < end {
                match self.boundary_owned(cursor) {
                    0 => {
                        count = count.checked_add(1).ok_or(ErrorCode::InvalidState)?;
                        cursor += self.chunk_len(cursor, end - cursor);
                    }
                    owned => cursor += owned,
                }
            }
        }
        Ok(count)
    }

    /// Reserve all possible changed chunks before copying any before-bytes.
    /// Frames are disjoint and LIFO; a child cannot overwrite a parent's scratch.
    ///
    /// A journal that is not recording does no capture work at all: no frame,
    /// no range check. The VM derives every range it captures from geometry it
    /// already checked, and a recording window checks them; an external
    /// writer's ranges are checked by [`Vm::capture_mutation`] in either mode.
    /// The check is inlined into every kernel and `plan` runs only while
    /// recording, so an unjournaled write pays one branch and never builds
    /// its range plan.
    #[inline(always)]
    pub(crate) fn begin_capture<P: AsRef<[(u32, u32)]>>(
        &mut self,
        state: &[u8],
        plan: impl FnOnce() -> P,
    ) -> Result<ByteCapture, ErrorCode> {
        if !self.enabled || self.overflowed {
            return Ok(ByteCapture::UNRECORDED);
        }
        self.begin_recording(state, plan().as_ref())
    }

    /// [`Self::begin_capture`] while the journal records. A capture the
    /// record budget cannot cover overflows the window and goes unrecorded.
    #[inline(never)]
    fn begin_recording(
        &mut self,
        state: &[u8],
        ranges: &[(u32, u32)],
    ) -> Result<ByteCapture, ErrorCode> {
        if self.out_of_memory {
            return Err(ErrorCode::OutOfMemory);
        }
        if u32::try_from(state.len()).ok() != Some(self.state_size) {
            return Err(ErrorCode::InvalidState);
        }
        let count = self.validate_ranges(state, ranges)?;
        if !self.within_budget(count) {
            self.overflow(state)?;
            return Ok(ByteCapture::UNRECORDED);
        }
        // Before-bytes and their ranges never exceed the declared bytes and
        // the reserved chunks; both are backed before the entries are.
        let bytes: usize = ranges.iter().map(|&(_, len)| len as usize).sum();
        if self.capture_scratch.try_reserve(bytes).is_err()
            || self.capture_ranges.try_reserve(count as usize).is_err()
        {
            self.refuse()?;
        }
        self.reserve_entries(count)?;
        let frame = CaptureFrame {
            generation: self.generation,
            image: state.as_ptr() as usize,
            depth: self.capture_depth,
            scratch_start: self.capture_scratch.len(),
            ranges_start: self.capture_ranges.len(),
            entries: count,
        };
        self.capture_depth += 1;
        for &(offset, len) in ranges {
            let end = offset + len;
            let mut cursor = offset;
            while cursor < end {
                let owned = self.boundary_owned(cursor);
                if owned != 0 {
                    cursor += owned;
                } else {
                    let size = self.chunk_len(cursor, end - cursor);
                    debug_assert!(
                        self.capture_ranges.len() < self.capture_ranges.capacity()
                            && usize::try_from(size).is_ok_and(|size| {
                                self.capture_scratch.capacity() - self.capture_scratch.len() >= size
                            }),
                        "capture storage must be admitted before copying"
                    );
                    self.capture_ranges.push((cursor, size));
                    self.capture_scratch
                        .extend_from_slice(&state[cursor as usize..(cursor + size) as usize]);
                    cursor += size;
                }
            }
        }
        Ok(ByteCapture { frame: Some(frame) })
    }

    /// Consume one physical authority. No budget decision is possible after write.
    /// The frame owns the chunks its plan reserved, so finishing needs no plan.
    /// An unrecorded capture is no frame: inlined, it costs one branch.
    #[inline(always)]
    pub(crate) fn finish_capture(&mut self, delta_mode: bool, state: &[u8], capture: ByteCapture) {
        if let Some(frame) = capture.frame {
            self.finish_recording(delta_mode, state, frame);
        }
    }

    /// [`Self::finish_capture`] for a recorded frame.
    #[inline(never)]
    fn finish_recording(&mut self, delta_mode: bool, state: &[u8], frame: CaptureFrame) {
        assert_eq!(
            frame.generation, self.generation,
            "capture belongs to another undo window"
        );
        assert_eq!(
            frame.image,
            state.as_ptr() as usize,
            "capture belongs to another state image"
        );
        assert_eq!(
            frame.depth + 1,
            self.capture_depth,
            "capture must finish in LIFO order"
        );
        assert_eq!(
            state.len(),
            self.state_size as usize,
            "captured image changed layout"
        );
        // A frame open across the overflow saw its ranges change after the
        // shadow was taken, possibly back to their opening bytes. Rollback
        // restores the shadow first, so a chunk whose opening bytes differ
        // from the shadow's needs its record even when it ends unchanged.
        let mut scratch = frame.scratch_start;
        for index in frame.ranges_start..self.capture_ranges.len() {
            let (offset, len) = self.capture_ranges[index];
            let range = offset as usize..(offset + len) as usize;
            let before = &self.capture_scratch[scratch..scratch + len as usize];
            let after = &state[range.clone()];
            if before != after || (self.overflowed && before != &self.image[range]) {
                let undo = state_bytes_entry(offset, len as u8, before);
                let redo = delta_mode.then(|| state_bytes_entry(offset, len as u8, after));
                self.push_reserved(undo, redo);
            }
            scratch += len as usize;
        }
        self.capture_scratch.truncate(frame.scratch_start);
        self.capture_ranges.truncate(frame.ranges_start);
        self.reserved_entries -= frame.entries;
        self.capture_depth -= 1;
    }

    fn open_change_flags(&mut self, state: &[u8]) -> Result<bool, ErrorCode> {
        if !self.enabled || self.overflowed {
            return Ok(false);
        }
        if self.out_of_memory {
            return Err(ErrorCode::OutOfMemory);
        }
        if state.len() != self.state_size as usize
            || state.len() < columine_types::types::STATE_HEADER_SIZE as usize
        {
            return Err(ErrorCode::InvalidState);
        }
        if !self.saved_marks.is_empty() {
            return Ok(false);
        }
        let slots = state_num_slots(state);
        let end = slots
            .checked_mul(SLOT_META_SIZE)
            .and_then(|len| len.checked_add(columine_types::types::STATE_HEADER_SIZE))
            .ok_or(ErrorCode::InvalidState)?;
        if end as usize > state.len() {
            return Err(ErrorCode::InvalidState);
        }
        // Each slot's flag and sequence, then the derived-facts flag.
        let count = slots
            .checked_mul(2)
            .and_then(|count| count.checked_add(1))
            .ok_or(ErrorCode::InvalidState)?;
        if !self.within_budget(count) {
            // The shadow holds the flags as they stand: an overflowed window
            // owns no flag boundary.
            self.overflow(state)?;
            return Ok(false);
        }
        self.reserve_entries(count)?;
        self.saved_marks.extend((0..slots).map(|slot| {
            let meta = slot_meta_base(slot);
            SavedMark {
                flag: state[(meta + SlotMetaOffset::CHANGE_FLAGS) as usize],
                seq: bytes::read_u64(state, meta + SlotMetaOffset::WRITE_SEQ),
            }
        }));
        self.saved_marks.push(SavedMark {
            flag: state[StateHeaderOffset::DERIVED_FACTS_CHANGE_FLAG as usize],
            seq: 0,
        });
        Ok(true)
    }

    fn finish_change_flags(&mut self, delta_mode: bool, state: &[u8]) {
        let slots = self.saved_marks.len() - 1;
        for index in 0..self.saved_marks.len() {
            let saved = self.saved_marks[index];
            let offset = if index == slots {
                StateHeaderOffset::DERIVED_FACTS_CHANGE_FLAG
            } else {
                slot_meta_base(index as u32) + SlotMetaOffset::CHANGE_FLAGS
            };
            let after = state[offset as usize];
            // As in `finish_recording`: the shadow may hold a flag the
            // boundary moved after opening, even if it moved back.
            if saved.flag != after || (self.overflowed && saved.flag != self.image[offset as usize])
            {
                self.push_reserved(
                    state_bytes_entry(offset, 1, &[saved.flag]),
                    delta_mode.then(|| state_bytes_entry(offset, 1, &[after])),
                );
            }
            if index == slots {
                continue;
            }
            let offset = slot_meta_base(index as u32) + SlotMetaOffset::WRITE_SEQ;
            let after = bytes::read_u64(state, offset);
            if saved.seq != after
                || (self.overflowed && saved.seq != bytes::read_u64(&self.image, offset))
            {
                self.push_reserved(
                    state_bytes_entry(offset, 8, &saved.seq.to_le_bytes()),
                    delta_mode.then(|| state_bytes_entry(offset, 8, &after.to_le_bytes())),
                );
            }
        }
        self.reserved_entries -= (2 * slots + 1) as u32;
        self.saved_marks.clear();
    }

    /// Keep each slot's change flag and write sequence, then the derived-facts
    /// flag, as `state` holds them, for [`Self::restore_marks`]. Memory that
    /// cannot back them refuses before any write.
    fn keep_marks(&mut self, state: &[u8]) -> Result<(), ErrorCode> {
        let slots = state_num_slots(state);
        self.dry_marks.clear();
        if self.dry_marks.try_reserve(slots as usize + 1).is_err() {
            return Err(ErrorCode::OutOfMemory);
        }
        self.dry_marks.extend((0..slots).map(|slot| {
            let meta = slot_meta_base(slot);
            SavedMark {
                flag: state[(meta + SlotMetaOffset::CHANGE_FLAGS) as usize],
                seq: bytes::read_u64(state, meta + SlotMetaOffset::WRITE_SEQ),
            }
        }));
        self.dry_marks.push(SavedMark {
            flag: state[StateHeaderOffset::DERIVED_FACTS_CHANGE_FLAG as usize],
            seq: 0,
        });
        Ok(())
    }

    /// Write back the marks [`Self::keep_marks`] kept.
    fn restore_marks(&self, state: &mut [u8]) {
        let Some((facts, slots)) = self.dry_marks.split_last() else {
            return;
        };
        for (slot, mark) in (0u32..).zip(slots) {
            let meta = slot_meta_base(slot);
            state[(meta + SlotMetaOffset::CHANGE_FLAGS) as usize] = mark.flag;
            bytes::write_u64(state, meta + SlotMetaOffset::WRITE_SEQ, mark.seq);
        }
        state[StateHeaderOffset::DERIVED_FACTS_CHANGE_FLAG as usize] = facts.flag;
    }

    /// Roll back to a checkpoint, restoring the state: an overflowed window
    /// first restores its shadow, then every record past the checkpoint is
    /// replayed in reverse. The watch log is the caller's to settle.
    fn rollback_to(&mut self, state: &mut [u8], checkpoint_pos: u32) -> Result<u32, ErrorCode> {
        let size = u32::try_from(state.len()).map_err(|_| ErrorCode::InvalidState)?;
        if checkpoint_pos > self.count() || (self.enabled && self.state_size != size) {
            return Err(ErrorCode::InvalidState);
        }
        if self.overflowed {
            debug_assert_eq!(self.image.len(), state.len());
            state.copy_from_slice(&self.image);
            self.image_copies += 1;
            self.overflowed = false;
        }
        let mut i = self.count();
        while i > checkpoint_pos {
            i -= 1;
            let entry = self.entries[i as usize];
            rollback_entry(state, &entry)?;
        }
        self.entries.truncate(checkpoint_pos as usize);
        self.redo.truncate(checkpoint_pos as usize);
        if self.delta_count > self.count() {
            self.delta_count = self.count();
        }
        self.export_start = self.export_start.min(self.count());
        self.export_count = self.export_count.min(self.count() - self.export_start);
        // The rolled-back records were never before the export's end, so
        // what stays exported is a prefix of what was serialized.
        let exported = (self.export_count * FLAT_UNDO_ENTRY_SIZE) as usize;
        self.export_undo.truncate(exported);
        self.export_redo.truncate(exported);
        Ok(size)
    }
}

/// One slot's mark bytes as an open change-flag boundary found them.
#[derive(Clone, Copy, Debug)]
struct SavedMark {
    flag: u8,
    seq: u64,
}

fn state_bytes_entry(offset: u32, len: u8, value: &[u8]) -> FlatUndoEntry {
    debug_assert!((1..=8).contains(&len));
    debug_assert_eq!(usize::from(len), value.len());
    let mut cell = [0u8; 8];
    cell[..value.len()].copy_from_slice(value);
    FlatUndoEntry {
        op: FlatUndoOp::StateBytes,
        slot: 0,
        pad1: len,
        pad2: 0,
        key: offset,
        prev_value: 0,
        aux: u64::from_le_bytes(cell),
    }
}

/// One long-lived reducer VM instance over images of key-index family `I`.
/// [`Vm::new`] and [`Vm::default`] build the [`HashIndex`] VM; [`Vm::new_in`]
/// builds any family's.
#[derive(Debug)]
pub struct Vm<I: KeyIndex = HashIndex> {
    pub(crate) undo: UndoState,
    pub bitmap_env: BitmapEnv,
    accepted_program_magics: &'static [u32],
    /// The current program's init declarations, decoded once and compared
    /// with each batch's image.
    declarations: state_init::Declarations,
    /// The plan of the FOR_EACH body being run (`element_body`), made once
    /// per batch; kept so a batch reuses its allocations.
    element_plan: BodyPlan,
    /// Decode targets of the per-element instructions that carry fixed
    /// operand arrays: an element decodes into these instead of building
    /// (zeroing and copying) the arrays per row.
    element_struct_map: StructMapUpsertOperands,
    element_struct_map_guarded: StructMapGuardedUpsertOperands,
    /// The last reduce section whose whole-program invariants validated:
    /// companion pairing and removal order. A new program revalidates
    /// before its first batch folds.
    validated: Vec<u8>,
    element_struct_map2: StructMap2UpsertOperands,
    element_struct_map2_tuple: StructMap2TupleOperands,
    element_list_vals: ScalarOperands,
    nested_scratch: nested::NestedScratch,
    /// The key-scoped kernels' recorders: the changed-key feed of the
    /// running RETE pass (`change_feed`), bound once per program, and the
    /// watch log (`watch_log`), whose rings a host reserves per slot.
    rec: Recorders,
    /// The running batch's removal cuts (`removal_cut`), retained across
    /// batches.
    removal_cuts: RemovalCuts,
    /// Key-index working memory: the family's scratch and the seal space.
    keys: KeyScratch<I>,
    /// Batch capacity admission (`capacity`), retained across batches.
    capacity: CapacityScratch,
    /// Whether the batch now running reserved and sealed its scratch: a
    /// container call it makes runs inside that reservation.
    scratch_sealed: bool,
    /// The slot whose capacity refused the last batch with `NEEDS_GROWTH`, and
    /// the room it lacked, or `None` when it did not ask for growth. Each VM
    /// owns its register, so VMs that run on different threads never read each
    /// other's refusals.
    needs_growth: Option<(u32, GrowthRoom)>,
    /// The slot whose i64 sum refused the last batch with `SUM_OVERFLOW`, or
    /// `None` when no sum refused it.
    sum_overflow: Option<u32>,
    row_code: Vec<u8>,
}

impl Vm {
    /// Construct a [`HashIndex`] VM that admits exactly the supplied program
    /// magic values.
    ///
    /// The slice is `'static` so `Vm` does not carry a viral lifetime parameter;
    /// embedders with a runtime-computed set can provide a leaked boxed slice.
    pub fn new(accepted_program_magics: &'static [u32]) -> Self {
        Self::new_in(accepted_program_magics)
    }
}

impl<I: KeyIndex> Vm<I> {
    /// [`Vm::new`] for images of key-index family `I`.
    pub fn new_in(accepted_program_magics: &'static [u32]) -> Self {
        Self {
            undo: UndoState::default(),
            bitmap_env: BitmapEnv::default(),
            accepted_program_magics,
            declarations: state_init::Declarations::default(),
            element_plan: BodyPlan::default(),
            element_struct_map: StructMapUpsertOperands::EMPTY,
            element_struct_map_guarded: StructMapGuardedUpsertOperands::EMPTY,
            validated: Vec::new(),
            element_struct_map2: StructMap2UpsertOperands::EMPTY,
            element_struct_map2_tuple: StructMap2TupleOperands::EMPTY,
            element_list_vals: ScalarOperands::EMPTY,
            nested_scratch: nested::NestedScratch::default(),
            rec: Recorders::default(),
            removal_cuts: RemovalCuts::default(),
            keys: KeyScratch::default(),
            capacity: CapacityScratch::default(),
            scratch_sealed: false,
            needs_growth: None,
            sum_overflow: None,
            row_code: Vec::new(),
        }
    }
}

impl Default for Vm {
    fn default() -> Self {
        Self::new(DEFAULT_ACCEPTED_PROGRAM_MAGICS)
    }
}

/// The VM's undo lane and recorders (change feed and watch log) as the container-ops hook boundary. It
/// borrows only those, so a bitmap operation can take `&mut self.bitmap_env`
/// alongside it as a split borrow instead of a throwaway environment.
pub(crate) struct VmCtx<'a> {
    pub(crate) undo: &'a mut UndoState,
    pub(crate) rec: &'a mut Recorders,
}

impl<I: KeyIndex> Vm<I> {
    /// Container operations capture their flags physically unless an enclosing
    /// [`Vm::change_flag_boundary`] has reserved their exclusive flag owner.
    pub(crate) fn ctx(&mut self) -> VmCtx<'_> {
        VmCtx {
            undo: &mut self.undo,
            rec: &mut self.rec,
        }
    }

    /// The slot that asked for growth when the last batch returned
    /// `NEEDS_GROWTH`, or `None` when it did not.
    pub fn needs_growth_slot(&self) -> Option<u32> {
        self.needs_growth.map(|(slot, _)| slot)
    }

    /// The room the slot that asked for growth lacked: its rows, or a struct
    /// map's arena. A host grows the slot for exactly this room.
    pub fn needs_growth_room(&self) -> Option<GrowthRoom> {
        self.needs_growth.map(|(_, room)| room)
    }

    /// The slot whose i64 sum's running total left `i64` when the last batch
    /// returned `SUM_OVERFLOW`, or `None` when it did not.
    pub fn sum_overflow_slot(&self) -> Option<u32> {
        self.sum_overflow
    }

    /// Map an aggregate kernel's refusal to its status word, naming the slot
    /// of an i64 sum that overflowed, or the slot that asked for growth.
    fn refuse_aggregate(&mut self, slot: u32, result: ErrorCode) -> u32 {
        if result == ErrorCode::SumOverflow {
            self.sum_overflow = Some(slot);
            return result as u32;
        }
        self.signal_growth(slot, result)
    }

    /// Record that `slot` refused for capacity. A layer that writes this VM's
    /// state outside its kernels (a RETE derived-facts table) and answers
    /// `NEEDS_GROWTH` names its slot here, as the kernels do.
    pub fn signal_needs_growth(&mut self, slot: u32) {
        self.needs_growth = Some((slot, GrowthRoom::Rows));
    }

    /// Map a capacity failure to `NEEDS_GROWTH` and record its slot.
    /// Record `slot` and the room it lacks when a kernel answered
    /// `CapacityExceeded` (its rows) or `ArenaOverflow` (its arena), either of
    /// which becomes `NEEDS_GROWTH` here.
    fn signal_growth(&mut self, slot: u32, result: ErrorCode) -> u32 {
        let room = match result {
            ErrorCode::CapacityExceeded => GrowthRoom::Rows,
            ErrorCode::ArenaOverflow => GrowthRoom::Arena,
            _ => return result as u32,
        };
        self.needs_growth = Some((slot, room));
        NEEDS_GROWTH
    }

    /// Record `slot` when a kernel answered `NEEDS_GROWTH` for it, or its
    /// arena when a struct-map kernel answered `ArenaOverflow`, which becomes
    /// `NEEDS_GROWTH` here.
    fn growth_of(&mut self, slot: u32, result: u32) -> u32 {
        if result == NEEDS_GROWTH {
            self.needs_growth = Some((slot, GrowthRoom::Rows));
        } else if result == ErrorCode::ArenaOverflow as u32 {
            self.needs_growth = Some((slot, GrowthRoom::Arena));
            return NEEDS_GROWTH;
        }
        result
    }

    /// Reserve the declared physical ranges before calling the writer and
    /// journal every changed byte on every normal return, including an error
    /// value or an early-stop value returned as `T`.
    ///
    /// The writer MUST mutate only the declared ranges. It cannot access the
    /// VM's journal, cancel this capture, or publish an unjournaled prefix.
    ///
    /// Outside a batch, no internal flag boundary is open: a writer that
    /// changes slot or derived-fact flags MUST include those actual flag bytes
    /// in `ranges`, and a writer that marks a slot its
    /// [`crate::meta::mark_ranges`] (flag and write sequence). Those bytes are
    /// filtered from a capture only when an internal boundary already owns and
    /// has reserved their journal records.
    /// Returning an error stops the writer; it does not discard prior writes.
    /// Those writes are always captured on normal callback return.
    pub fn capture_mutation<T>(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        ranges: &[(u32, u32)],
        mutate: impl FnOnce(&mut [u8]) -> T,
    ) -> Result<T, ErrorCode> {
        // An external writer's ranges are checked whether or not the journal
        // records them: the VM did not derive them.
        self.undo.validate_ranges(state, ranges)?;
        self.undo.prepare_redo(delta_mode)?;
        let capture = self.undo.begin_capture(state, || ranges)?;
        let result = mutate(state);
        self.undo.finish_capture(delta_mode, state, capture);
        Ok(result)
    }

    /// Run `mutate` as one change-flag boundary. The slot change flags, the
    /// slot write sequences and the derived-facts flag it leaves different
    /// from how it found them are
    /// journaled at its close as exact before-bytes (and, on the delta lane,
    /// after-bytes), so a rollback to a checkpoint taken before it restores
    /// them and a rollback to one taken after leaves them. The outermost
    /// boundary owns the journal: one opened inside it only runs `mutate`, so
    /// a flag is never journaled twice.
    ///
    /// Every mutating entrypoint is one: the `execute_batch` family,
    /// [`Vm::set_insert`], [`Vm::set_remove`] and [`Vm::evict_all_expired`].
    /// A reservation refusal returns before `mutate` runs. Raw extension
    /// writers acquire their own bounded physical capture before writing.
    pub(crate) fn change_flag_boundary<T>(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        mutate: impl FnOnce(&mut Self, &mut [u8]) -> T,
    ) -> Result<T, ErrorCode> {
        self.undo.prepare_redo(delta_mode)?;
        let owner = self.undo.open_change_flags(state)?;
        let result = mutate(self, state);
        if owner {
            self.undo.finish_change_flags(delta_mode, state);
        }
        Ok(result)
    }

    /// Reserve the working memory `demand` names before any write.
    fn reserve_scratch(&mut self, demand: &ScratchDemand) -> Result<(), ErrorCode> {
        self.removal_cuts.reserve_for(demand.removal_cuts)?;
        self.undo.ttl_batch_scratch.reserve_for(demand.ttl)?;
        if let Some(nested) = demand.nested {
            self.nested_scratch.reserve_for(nested)?;
        }
        match demand.bitmap {
            Some(bitmap) => self.bitmap_env.reserve_for(bitmap),
            None => Ok(()),
        }
    }

    /// From here until [`Self::unseal_scratch`] no scratch may grow: debug
    /// builds assert every plan fits what the batch reserved.
    fn seal_scratch(&mut self) {
        self.scratch_sealed = true;
        self.removal_cuts.seal();
        self.undo.ttl_batch_scratch.seal();
        self.nested_scratch.seal();
        self.bitmap_env.seal();
    }

    fn unseal_scratch(&mut self) {
        self.scratch_sealed = false;
        self.removal_cuts.unseal();
        self.undo.ttl_batch_scratch.unseal();
        self.nested_scratch.unseal();
        self.bitmap_env.unseal();
    }

    /// The working memory `rows` operations of one call on `meta`'s slot
    /// can need.
    fn call_demand(state: &[u8], meta: &SlotMetaView, rows: usize) -> ScratchDemand {
        ScratchDemand {
            ttl: crate::ttl_plan::plan_demand(state, meta, u64::try_from(rows).unwrap_or(u64::MAX)),
            nested: None,
            removal_cuts: 0,
            // A slot whose image cannot be read refuses in the call itself.
            bitmap: (meta.slot_type() == SlotType::Bitmap)
                .then(|| {
                    let rows = u64::try_from(rows).unwrap_or(u64::MAX);
                    crate::bitmap_ops::patch_demand(state, meta, rows, rows).ok()
                })
                .flatten(),
        }
    }

    /// Run one direct call with the working memory `demand` names reserved
    /// first: memory that cannot back the call refuses it with nothing
    /// written.
    fn with_scratch(
        &mut self,
        demand: ScratchDemand,
        run: impl FnOnce(&mut Self) -> ErrorCode,
    ) -> ErrorCode {
        // Inside a batch, the batch reserved and sealed this call's memory.
        if self.scratch_sealed {
            return run(self);
        }
        if let Err(error) = self.reserve_scratch(&demand) {
            return error;
        }
        self.seal_scratch();
        let result = run(self);
        self.unseal_scratch();
        result
    }

    /// Upsert a parallel key/value batch into an authoritatively bound map.
    /// Comparison and TTL columns use the supplied comparison encoding.
    #[allow(clippy::too_many_arguments)]
    pub fn map_upsert(
        &mut self,
        strategy: Strategy,
        delta_mode: bool,
        state: &mut [u8],
        slot: u32,
        keys: &[u32],
        vals: &[u32],
        cmp_col: Option<&[u8]>,
        cmp_type: CmpType,
    ) -> ErrorCode {
        let meta = match state_init::bind_slot_in::<I>(state, slot) {
            Ok(meta) => meta,
            Err(error) => return error,
        };
        if meta.slot_type() != SlotType::HashMap {
            return ErrorCode::InvalidSlot;
        }
        if keys.len() != vals.len() || u32::try_from(keys.len()).is_err() {
            return ErrorCode::ColumnUnderrun;
        }
        if strategy.needs_timestamps() || meta.has_ttl() {
            let Some(required) = keys.len().checked_mul(cmp_type.stride()) else {
                return ErrorCode::ColumnUnderrun;
            };
            if cmp_col.is_none_or(|column| column.len() < required) {
                return ErrorCode::ColumnUnderrun;
            }
        }
        let demand = Self::call_demand(state, &meta, keys.len());
        self.with_scratch(demand, |vm| {
            vm.change_flag_boundary(delta_mode, state, |vm, state| {
                hashmap_ops::batch_map_upsert(
                    strategy,
                    delta_mode,
                    state,
                    &meta,
                    slot,
                    SlotCuts::NONE,
                    keys,
                    vals,
                    cmp_col,
                    cmp_type,
                    &mut vm.ctx(),
                )
            })
            .unwrap_or_else(|error| error)
        })
    }

    /// Remove keys through the same checked map and flag/capture authority.
    pub fn map_remove(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        slot: u32,
        keys: &[u32],
    ) -> ErrorCode {
        let meta = match state_init::bind_slot_in::<I>(state, slot) {
            Ok(meta) => meta,
            Err(error) => return error,
        };
        if meta.slot_type() != SlotType::HashMap {
            return ErrorCode::InvalidSlot;
        }
        let demand = Self::call_demand(state, &meta, keys.len());
        self.with_scratch(demand, |vm| {
            vm.change_flag_boundary(delta_mode, state, |vm, state| {
                hashmap_ops::batch_map_remove(delta_mode, state, &meta, slot, keys, &mut vm.ctx())
            })
            .unwrap_or_else(|error| error)
        })
    }

    /// Set insertion routed by slot type: BITMAP slots run in `bitmap_env`,
    /// flat sets in the hash table. A TTL slot requires one timestamp per
    /// element. A change-flag boundary of its own: a direct call journals the
    /// flags it sets, and inside a batch the batch's boundary already owns
    /// them. An OutOfMemory refusal is returned before any unbacked write.
    pub fn set_insert(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        slot_idx: u32,
        elems: &[u32],
        ts_col: Option<&[f64]>,
    ) -> ErrorCode {
        let meta = match state_init::bind_slot_in::<I>(state, slot_idx) {
            Ok(meta) => meta,
            Err(error) => return error,
        };
        if !matches!(meta.slot_type(), SlotType::HashSet | SlotType::Bitmap) {
            return ErrorCode::InvalidSlot;
        }
        if u32::try_from(elems.len()).is_err()
            || (meta.has_ttl() && ts_col.is_none_or(|timestamps| timestamps.len() < elems.len()))
        {
            return ErrorCode::ColumnUnderrun;
        }
        let demand = Self::call_demand(state, &meta, elems.len());
        self.with_scratch(demand, |vm| {
            vm.change_flag_boundary(delta_mode, state, |vm, state| {
                vm.route_set_insert(delta_mode, state, &meta, slot_idx, elems, ts_col)
            })
            .unwrap_or_else(|error| error)
        })
    }

    /// [`Vm::set_insert`] inside its boundary.
    fn route_set_insert(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        meta: &SlotMetaView,
        slot_idx: u32,
        elems: &[u32],
        ts_col: Option<&[f64]>,
    ) -> ErrorCode {
        if meta.slot_type() == SlotType::Bitmap {
            let hooks = &mut VmCtx {
                undo: &mut self.undo,
                rec: &mut self.rec,
            };
            return batch_bitmap_add(
                &mut self.bitmap_env,
                hooks,
                delta_mode,
                state,
                meta,
                elems,
                ts_col,
            );
        }
        hashset_ops::batch_set_insert(
            delta_mode,
            state,
            meta,
            slot_idx,
            elems,
            ts_col,
            &mut self.ctx(),
        )
    }

    /// Set removal routed by slot type; see [`Vm::set_insert`].
    pub fn set_remove(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        slot_idx: u32,
        elems: &[u32],
    ) -> ErrorCode {
        let meta = match state_init::bind_slot_in::<I>(state, slot_idx) {
            Ok(meta) => meta,
            Err(error) => return error,
        };
        if !matches!(meta.slot_type(), SlotType::HashSet | SlotType::Bitmap) {
            return ErrorCode::InvalidSlot;
        }
        let demand = Self::call_demand(state, &meta, elems.len());
        self.with_scratch(demand, |vm| {
            vm.change_flag_boundary(delta_mode, state, |vm, state| {
                vm.route_set_remove(delta_mode, state, &meta, slot_idx, elems)
            })
            .unwrap_or_else(|error| error)
        })
    }

    /// [`Vm::set_remove`] inside its boundary.
    fn route_set_remove(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        meta: &SlotMetaView,
        slot_idx: u32,
        elems: &[u32],
    ) -> ErrorCode {
        if meta.slot_type() == SlotType::Bitmap {
            let hooks = &mut VmCtx {
                undo: &mut self.undo,
                rec: &mut self.rec,
            };
            return batch_bitmap_remove(
                &mut self.bitmap_env,
                hooks,
                delta_mode,
                state,
                meta,
                elems,
            );
        }
        hashset_ops::batch_set_remove(delta_mode, state, meta, slot_idx, elems, &mut self.ctx())
    }

    /// Apply bitmap algebra with authoritative target/source slot ownership.
    /// TTL merging is admitted before either payload or expiry state changes.
    pub fn bitmap_algebra(
        &mut self,
        delta_mode: bool,
        op: BitmapAlgebraOp,
        state: &mut [u8],
        target_slot: u32,
        source: BitmapSource<'_>,
    ) -> ErrorCode {
        let target_meta = match state_init::bind_slot_in::<I>(state, target_slot) {
            Ok(meta) => meta,
            Err(error) => return error,
        };
        if target_meta.slot_type() != SlotType::Bitmap {
            return ErrorCode::InvalidSlot;
        }
        self.change_flag_boundary(delta_mode, state, |vm, state| {
            batch_bitmap_algebra_in::<I>(
                &mut vm.bitmap_env,
                &mut VmCtx {
                    undo: &mut vm.undo,
                    rec: &mut vm.rec,
                },
                delta_mode,
                op,
                state,
                &target_meta,
                source,
            )
        })
        .unwrap_or_else(|error| error)
    }

    /// Replace bitmap slot `slot`'s members with `input`, an image that
    /// crossed a trust boundary ([`bitmap_ops::bitmap_import`]), on an
    /// authoritatively bound slot. Like that import it sets no change flag
    /// and records no undo; an armed change feed tracking the slot treats it
    /// as changed whole.
    pub fn bitmap_import(&mut self, state: &mut [u8], slot: u32, input: &[u8]) -> ErrorCode {
        let meta = match state_init::bind_slot_in::<I>(state, slot) {
            Ok(meta) => meta,
            Err(error) => return error,
        };
        if meta.slot_type() != SlotType::Bitmap {
            return ErrorCode::InvalidSlot;
        }
        let hooks = &mut VmCtx {
            undo: &mut self.undo,
            rec: &mut self.rec,
        };
        bitmap_ops::bitmap_import(&mut self.bitmap_env, hooks, state, &meta, input)
    }
}

impl VmHooks for VmCtx<'_> {
    fn undo_enabled(&self) -> bool {
        self.undo.enabled
    }

    #[inline(always)]
    fn records(&self, slot: u32) -> bool {
        self.rec.records(slot)
    }

    fn record(&mut self, state: &[u8], slot: u32, key: Key, change: Change) {
        self.rec.record_container(state, slot, key, change);
    }

    fn record_members(
        &mut self,
        state: &[u8],
        slot: u32,
        members: &[u32],
        changed: &[u64],
        change: Change,
    ) {
        self.rec
            .record_members(state, slot, members, changed, change);
    }

    fn changed_whole(&mut self, state: &[u8], slot: u32) {
        self.rec.changed_whole(state, slot);
    }

    fn take_erase_scratch(&mut self) -> EraseScratch {
        core::mem::take(&mut self.undo.erase_scratch)
    }

    fn restore_erase_scratch(&mut self, scratch: EraseScratch) {
        self.undo.erase_scratch = scratch;
    }

    #[inline(always)]
    fn begin_capture<P: AsRef<[(u32, u32)]>>(
        &mut self,
        state: &[u8],
        plan: impl FnOnce() -> P,
    ) -> Result<ByteCapture, ErrorCode> {
        self.undo.begin_capture(state, plan)
    }

    #[inline(always)]
    fn finish_capture(&mut self, delta_mode: bool, state: &[u8], capture: ByteCapture) {
        self.undo.finish_capture(delta_mode, state, capture);
    }

    fn plan_ttl_batch(
        &mut self,
        state: &[u8],
        meta: &SlotMetaView,
        mutations: impl IntoIterator<Item = crate::hooks::TtlMutation>,
    ) -> Result<TtlBatchPlan, ErrorCode> {
        prepare_ttl_batch(state, meta, mutations, &mut self.undo.ttl_batch_scratch)
    }

    fn consume_ttl_batch_plan(
        &mut self,
        state: &mut [u8],
        meta: &SlotMetaView,
        plan: TtlBatchPlan,
    ) {
        consume_ttl_batch(state, meta, plan, &mut self.undo.ttl_batch_scratch);
        self.rec.feed.note_ttl_write();
    }
}

// =============================================================================
// Rollback
// =============================================================================

/// Apply one validated physical record without probing, resizing or rewriting
/// any other allocated byte.
pub fn rollback_entry(state: &mut [u8], entry: &FlatUndoEntry) -> Result<(), ErrorCode> {
    let len = u32::from(entry.pad1);
    if !(1..=8).contains(&len) {
        return Err(ErrorCode::InvalidState);
    }
    let end = entry.key.checked_add(len).ok_or(ErrorCode::InvalidState)?;
    let destination = state
        .get_mut(entry.key as usize..end as usize)
        .ok_or(ErrorCode::InvalidState)?;
    destination.copy_from_slice(&entry.aux.to_le_bytes()[..len as usize]);
    Ok(())
}

// =============================================================================
// Struct-map row writes: one physical capture per row mutation
// =============================================================================

/// One batch's input columns, each column's validity and its row count, as
/// the reduce section reads them.
#[derive(Clone, Copy)]
struct BatchColumns<'c> {
    cols: &'c [&'c [u8]],
    validity: Validity<'c>,
    len: u32,
}
/// Most ranges one struct-map capture names besides its index plan's writes.
const ROW_CAPTURE_FIXED: usize = 8;

/// One struct-map capture frame's ranges, held inline: the writer's own
/// ranges, with its index plan's writes in the place its key cells hold.
#[derive(Clone, Copy)]
struct CaptureRanges {
    ranges: [(u32, u32); INDEX_WRITES_MAX + ROW_CAPTURE_FIXED],
    len: usize,
}

impl CaptureRanges {
    const fn new() -> Self {
        Self {
            ranges: [(0, 0); INDEX_WRITES_MAX + ROW_CAPTURE_FIXED],
            len: 0,
        }
    }

    /// Append one range. A writer names at most [`ROW_CAPTURE_FIXED`] of
    /// its own; more is a VM bug.
    fn push(mut self, range: (u32, u32)) -> Self {
        self.ranges[self.len] = range;
        self.len += 1;
        self
    }

    /// Append an index plan's writes.
    /// Append the slot's mark ranges ([`mark_ranges`]).
    fn marks(self, meta_base: u32) -> Self {
        let [flag, seq] = mark_ranges(meta_base);
        self.push(flag).push(seq)
    }
    fn writes(mut self, writes: &IndexWrites) -> Self {
        for &range in writes.as_slice() {
            self = self.push(range);
        }
        self
    }
}

impl AsRef<[(u32, u32)]> for CaptureRanges {
    fn as_ref(&self) -> &[(u32, u32)] {
        &self.ranges[..self.len]
    }
}

/// The row one struct-map write lands on: a present key's ordinal, or the
/// index plan that admits a new key.
#[derive(Clone, Copy, Debug)]
enum RowTarget<P> {
    Present(u32),
    New(InsertPlan<P>),
}

impl<P: Copy> RowTarget<P> {
    fn of(plan: InsertPlan<P>) -> Self {
        if plan.is_new {
            Self::New(plan)
        } else {
            Self::Present(plan.ordinal)
        }
    }

    fn pos(&self) -> u32 {
        match self {
            Self::Present(pos) => *pos,
            Self::New(plan) => plan.ordinal,
        }
    }

    /// The change a landed write to this row makes, as the change feed
    /// names it. A one-key struct map's row binds no prior value.
    fn change(&self) -> Change {
        if self.is_new() {
            Change::Inserted
        } else {
            Change::Updated(None)
        }
    }

    /// The row's ordinal when its key is present before the write.
    fn held(&self) -> Option<u32> {
        match self {
            Self::Present(pos) => Some(*pos),
            Self::New(_) => None,
        }
    }

    /// The change-flag bit a landed write to this row makes.
    fn kind(&self) -> u8 {
        if self.is_new() {
            ChangeFlag::INSERTED
        } else {
            ChangeFlag::UPDATED
        }
    }

    fn is_new(&self) -> bool {
        matches!(self, Self::New(_))
    }

    /// The index bytes a new key's apply changes; none for a present key.
    fn writes(&self) -> IndexWrites {
        match self {
            Self::Present(_) => IndexWrites::NONE,
            Self::New(plan) => plan.writes,
        }
    }
}

/// Run `write` as one physical mutation of row `target` in struct map `map`
/// (slot `slot`, key `key`). The capture is taken before any byte moves: the
/// size cell and the index plan's writes when the key is new, the slot's
/// change-flag byte, and the whole row with its bitset and every field cell,
/// stale bytes included. A new key is applied and its bitset cleared before
/// `write` runs. The capture is finished even when `write` refuses partway,
/// so the accepted prefix is journaled exactly as it now stands.
#[allow(clippy::too_many_arguments)]
fn journal_row_write<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    map: &StructMapSlot<I>,
    slot: u32,
    key: u32,
    target: RowTarget<I::InsertPlan>,
    cx: &mut KeyCx<'_, I, S>,
    write: impl FnOnce(&mut [u8]) -> ErrorCode,
) -> ErrorCode {
    let prior = rec
        .watch
        .row_prior(state, slot, &map.rows(), target.held(), cx.strings);
    let capture = match undo.begin_capture(state, || row_capture_ranges(map, slot, &target)) {
        Ok(capture) => capture,
        Err(error) => return error,
    };
    let result = match apply_planned_row(map, state, key, &target, cx) {
        Ok(()) => write(&mut *state),
        Err(error) => error,
    };
    undo.finish_capture(delta_mode, state, capture);
    if result == ErrorCode::Ok {
        rec.feed.record_slot(slot, Key::one(key), target.change());
        rec.watch
            .record(state, slot, Key::one(key), target.kind(), prior);
    }
    result
}

/// The bytes one row mutation may touch, shared by every capture of that row:
/// the size cell and the index plan's writes when the key is new, the slot's
/// change-flag byte, and the whole row with its bitset and field cells, stale
/// bytes included.
fn row_capture_ranges<I: KeyIndex>(
    map: &StructMapSlot<I>,
    slot: u32,
    target: &RowTarget<I::InsertPlan>,
) -> CaptureRanges {
    let size_cell = if target.is_new() { 4 } else { 0 };
    CaptureRanges::new()
        .push((map.size_off, size_cell))
        .marks(slot_meta_base(slot))
        .writes(&target.writes())
        .push((map.row_off(target.pos()), map.row_size))
}

/// Apply a planned new key and clear its row's bitset, so stale bits never count as
/// present. An existing row is left as it stands.
fn apply_planned_row<I: KeyIndex, S: InternBytes + ?Sized>(
    map: &StructMapSlot<I>,
    state: &mut [u8],
    key: u32,
    target: &RowTarget<I::InsertPlan>,
    cx: &mut KeyCx<'_, I, S>,
) -> Result<(), ErrorCode> {
    if let RowTarget::New(plan) = target {
        map.apply_upsert(state, key, plan, cx)?;
        map.clear_bitset(state, map.row_off(plan.ordinal));
    }
    Ok(())
}

/// Whether row `pos` holds `cell` as the live value of card-one `field`.
fn card_one_held<I: KeyIndex>(
    state: &[u8],
    map: &StructMapSlot<I>,
    pos: u32,
    field: u8,
    cell: &[u8; 8],
    cell_size: u32,
) -> bool {
    let row = map.row_off(pos);
    let dst = (row + map.field_offset(state, field)) as usize;
    let size = cell_size as usize;
    StructMapSlot::is_field_set(state, row, field) && state[dst..dst + size] == cell[..size]
}

/// Whether a card-one element changes `target`'s row as it stands: an assert
/// changes a value that is not held, a retract changes one that is. A new row's
/// bytes are stale until cleared, so they never hold the value.
fn card_one_changes<I: KeyIndex>(
    state: &[u8],
    map: &StructMapSlot<I>,
    target: &RowTarget<I::InsertPlan>,
    field: u8,
    cell: &[u8; 8],
    cell_size: u32,
    is_retract: bool,
) -> bool {
    let held = !target.is_new() && card_one_held(state, map, target.pos(), field, cell, cell_size);
    held == is_retract
}

/// The card-one write of one row, under the caller's capture. An assert stores
/// `cell` and sets the presence bit, answering INSERTED or UPDATED from the bit
/// as it stood. A retract clears the bit and the cell only while the stored
/// cell still equals `cell`, answering REMOVED. A retract of an absent value
/// and an assert of a held one write nothing and answer 0. The caller marks
/// the slot with the answer, once per row write.
fn write_card_one<I: KeyIndex>(
    state: &mut [u8],
    map: &StructMapSlot<I>,
    pos: u32,
    field: u8,
    cell: &[u8; 8],
    cell_size: u32,
    is_retract: bool,
) -> u8 {
    let row = map.row_off(pos);
    let dst_off = row + map.field_offset(state, field);
    let held = card_one_held(state, map, pos, field, cell, cell_size);
    match (held, is_retract) {
        (true, true) => {
            StructMapSlot::clear_scalar_field(state, row, field);
            bytes::zero(state, dst_off, cell_size);
            ChangeFlag::REMOVED
        }
        (false, false) => {
            let prior_bit = StructMapSlot::is_field_set(state, row, field);
            StructMapSlot::set_field_bit(state, row, field);
            state[dst_off as usize..(dst_off + cell_size) as usize]
                .copy_from_slice(&cell[..cell_size as usize]);
            if prior_bit {
                ChangeFlag::UPDATED
            } else {
                ChangeFlag::INSERTED
            }
        }
        _ => 0,
    }
}

/// One card-one scatter element on struct map `map` (slot `slot`): an assert
/// stores `cell` in `field` of `key`'s row, a retract clears it while the stored
/// cell still equals `cell`. The key is planned once, and an element that changes
/// nothing reserves and journals nothing.
#[allow(clippy::too_many_arguments)]
fn scatter_card_one<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    map: &StructMapSlot<I>,
    slot: u32,
    key: u32,
    field: u8,
    cell: &[u8; 8],
    cell_size: u32,
    is_retract: bool,
    cx: &mut KeyCx<'_, I, S>,
) -> ErrorCode {
    // A sentinel output key names no row: no growth could place it.
    if key == EMPTY_KEY || key == TOMBSTONE {
        return ErrorCode::InvalidKey;
    }
    let target = if is_retract {
        match map.lookup(state, key, cx) {
            Ok(found) => found.map(RowTarget::Present),
            Err(error) => return error,
        }
    } else {
        match map.plan_upsert(state, key, cx) {
            Ok(plan) => Some(RowTarget::of(plan)),
            Err(error) => return error,
        }
    };
    let Some(target) = target else {
        return ErrorCode::Ok;
    };
    if !card_one_changes(state, map, &target, field, cell, cell_size, is_retract) {
        return ErrorCode::Ok;
    }
    let pos = target.pos();
    journal_row_write(
        undo,
        rec,
        delta_mode,
        state,
        map,
        slot,
        key,
        target,
        cx,
        |state: &mut [u8]| {
            let flag = write_card_one(state, map, pos, field, cell, cell_size, is_retract);
            mark_meta(state, slot_meta_base(slot), flag);
            ErrorCode::Ok
        },
    )
}

// =============================================================================
// Guarded-scatter guards
// =============================================================================

/// The guard of a `BATCH_STRUCT_MAP_SCATTER_GUARDED` instruction: which
/// batch columns carry the element's guard components and which fields of
/// the guarded row remember them. Decoded once per element from the body,
/// like the route table beside it, and held in fixed arrays so an element
/// costs no allocation.
///
/// A guard is compared as `[u64; _]`, most significant component first,
/// through [`scalar_order_key`] — one image for the element's cell and the
/// stored field, so the two sides cannot drift into different orders.
#[derive(Clone, Copy)]
struct GuardTuple {
    cols: [u32; MAX_GUARD_COMPONENTS],
    fields: [u8; MAX_GUARD_COMPONENTS],
    len: usize,
}

/// A guard as compared: only the leading `len` lanes are meaningful, and
/// both sides zero the rest, so a slice compare over `len` is the order.
type GuardKey = [u64; MAX_GUARD_COMPONENTS];

impl GuardTuple {
    /// Read `len` `(guard_col:index, guard_field_idx:u8)` pairs.
    /// `None` for a width the compare array cannot hold, and for a width of
    /// zero: an unguarded scatter is `0x3e`, not a degenerate `0x3f`.
    fn decode<'a, R: OperandRead<'a>>(operands: &mut R, len: usize) -> Option<Self> {
        if len == 0 || len > MAX_GUARD_COMPONENTS {
            return None;
        }
        let mut tuple = Self {
            cols: [0; MAX_GUARD_COMPONENTS],
            fields: [0; MAX_GUARD_COMPONENTS],
            len,
        };
        for gi in 0..len {
            tuple.cols[gi] = operands.index()?;
            tuple.fields[gi] = operands.byte()?;
        }
        Some(tuple)
    }

    /// The element's guard, imaged through the guarded row's own field
    /// types. `None` when a component names an array field, which has no
    /// column-cell form to order.
    fn incoming<I: KeyIndex>(
        &self,
        state: &[u8],
        smap: &StructMapSlot<I>,
        cols: &[&[u8]],
        element_idx: u32,
    ) -> Option<GuardKey> {
        let mut key = [0u64; MAX_GUARD_COMPONENTS];
        for gi in 0..self.len {
            let ft = smap.field_type(state, self.fields[gi]);
            key[gi] = scalar_cell_order_key(ft, col_at(cols, self.cols[gi] as usize), element_idx)?;
        }
        Some(key)
    }

    /// The guard `row` remembers, or `None` when it remembers none — a row
    /// missing any component has claimed nothing and loses to every
    /// element, which is also what an absent row does.
    fn stored<I: KeyIndex>(
        &self,
        state: &[u8],
        smap: &StructMapSlot<I>,
        row: u32,
    ) -> Option<GuardKey> {
        let mut key = [0u64; MAX_GUARD_COMPONENTS];
        for gi in 0..self.len {
            let fi = self.fields[gi];
            if !StructMapSlot::is_field_set(state, row, fi) {
                return None;
            }
            let ft = smap.field_type(state, fi);
            let off = (row + smap.field_offset(state, fi)) as usize;
            let size = struct_field_size(ft) as usize;
            key[gi] = scalar_order_key(ft, &state[off..off + size])?;
        }
        Some(key)
    }

    /// Whether `incoming` loses to what the row remembers. Strictly less
    /// loses; EQUAL WINS, because one transaction is many elements sharing
    /// one guard and all of them have to land.
    fn loses(&self, incoming: &GuardKey, stored: Option<GuardKey>) -> bool {
        stored.is_some_and(|s| incoming[..self.len] < s[..self.len])
    }

    /// Whether the row already remembers exactly this guard, so the stamp
    /// would rewrite identical bytes.
    fn already_stamped(&self, incoming: &GuardKey, stored: Option<GuardKey>) -> bool {
        stored.is_some_and(|s| s[..self.len] == incoming[..self.len])
    }

    /// Write the element's guard into row `pos`: a pure writer under the
    /// caller's row capture (see [`journal_row_write`]). Every component's cell
    /// is encoded before the first byte moves, so a refused guard writes nothing.
    fn stamp<I: KeyIndex>(
        &self,
        state: &mut [u8],
        smap: &StructMapSlot<I>,
        pos: u32,
        cols: &[&[u8]],
        element_idx: u32,
    ) -> ErrorCode {
        let mut cells = [([0u8; 8], 0u32); MAX_GUARD_COMPONENTS];
        for gi in 0..self.len {
            let ft = smap.field_type(state, self.fields[gi]);
            let Some(cell) =
                scalar_cell_encoded(ft, col_at(cols, self.cols[gi] as usize), element_idx)
            else {
                return ErrorCode::InvalidProgram;
            };
            cells[gi] = cell;
        }
        let row = smap.row_off(pos);
        for gi in 0..self.len {
            let fi = self.fields[gi];
            let (cell, cell_size) = cells[gi];
            let f_off = row + smap.field_offset(state, fi);
            StructMapSlot::set_field_bit(state, row, fi);
            state[f_off as usize..(f_off + cell_size) as usize]
                .copy_from_slice(&cell[..cell_size as usize]);
        }
        ErrorCode::Ok
    }
}

// =============================================================================
// Single-element struct-map operations

pub(crate) const MAX_STRUCT_SCALAR_OPERANDS: usize = 32;
pub(crate) const MAX_STRUCT_ARRAY_OPERANDS: usize = 16;

/// A struct-map instruction's `(val_col:index, field_idx:u8)` pairs, decoded
/// into fixed arrays. The array width is part of the accepted-program
/// contract: a program declaring more pairs is refused at decode.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ScalarOperands {
    cols: [u32; MAX_STRUCT_SCALAR_OPERANDS],
    fields: [u8; MAX_STRUCT_SCALAR_OPERANDS],
    len: usize,
}

impl ScalarOperands {
    const EMPTY: Self = Self {
        cols: [0; MAX_STRUCT_SCALAR_OPERANDS],
        fields: [0; MAX_STRUCT_SCALAR_OPERANDS],
        len: 0,
    };

    /// Read `len` pairs over this value, writing only those pairs; room for
    /// `reserve` more is kept for the caller.
    fn decode_into<'a, R: OperandRead<'a>>(
        &mut self,
        operands: &mut R,
        len: usize,
        reserve: usize,
    ) -> Option<()> {
        if len + reserve > MAX_STRUCT_SCALAR_OPERANDS {
            return None;
        }
        self.len = 0;
        for i in 0..len {
            self.cols[i] = operands.index()?;
            self.fields[i] = operands.byte()?;
        }
        self.len = len;
        Some(())
    }

    pub(crate) fn cols(&self) -> &[u32] {
        &self.cols[..self.len]
    }

    pub(crate) fn fields(&self) -> &[u8] {
        &self.fields[..self.len]
    }

    /// Each pair's source column validity, resolved once for the
    /// instruction rather than per cell.
    pub(crate) fn validity<'a>(&self, batch: Validity<'a>) -> FieldValidity<'a> {
        let mut valid = FieldValidity {
            cols: [ColumnValidity::ALL_VALID; MAX_STRUCT_SCALAR_OPERANDS],
            len: self.len,
        };
        for (slot, &col) in valid.cols.iter_mut().zip(self.cols()) {
            *slot = batch.column(col);
        }
        valid
    }

    /// Append one pair past the decoded ones (room was reserved at decode).
    fn push(&mut self, col: u32, field: u8) {
        self.cols[self.len] = col;
        self.fields[self.len] = field;
        self.len += 1;
    }
}

/// The source validity of each pair of a [`ScalarOperands`], in pair order.
#[derive(Clone, Copy)]
pub(crate) struct FieldValidity<'a> {
    cols: [ColumnValidity<'a>; MAX_STRUCT_SCALAR_OPERANDS],
    len: usize,
}

impl<'a> FieldValidity<'a> {
    pub(crate) fn as_slice(&self) -> &[ColumnValidity<'a>] {
        &self.cols[..self.len]
    }
}

/// One CSR array field of a struct-map upsert: the offsets and values
/// columns that carry the element arrays, and the field they fill.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ArrayField {
    pub(crate) offsets_col: u32,
    pub(crate) values_col: u32,
    pub(crate) field_idx: u8,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct StructMapUpsertOperands {
    pub(crate) slot: u32,
    pub(crate) key_col: u32,
    pub(crate) vals: ScalarOperands,
    arrays: [ArrayField; MAX_STRUCT_ARRAY_OPERANDS],
    num_arrays: usize,
    pub(crate) pick: StructMapPick,
    pub(crate) end: usize,
}

/// Which row a unary struct-map upsert keeps per key, as its opcode and
/// trailing operand encode it. Every pick folds rows in input order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StructMapPick {
    /// 0x80: every row replaces.
    Last,
    /// 0x81: a row writes only when its key is absent.
    First,
    /// 0x82: a row replaces when its comparison field is strictly greater.
    Max { comparison_field_idx: u8 },
    /// 0x8b: a row replaces when its key is absent, the stored reset field is
    /// true, or its own reset field is true.
    FirstSinceReset { reset_field_idx: u8 },
    /// 0x8f: a row writes when its predicate cell is nonzero, read at the
    /// element after the rows before it landed. A live predicate sees the
    /// destination's stored row for the element's key.
    LastIf { pred_col: u32 },
}

impl StructMapUpsertOperands {
    const EMPTY: Self = Self {
        slot: 0,
        key_col: 0,
        vals: ScalarOperands::EMPTY,
        arrays: [ArrayField {
            offsets_col: 0,
            values_col: 0,
            field_idx: 0,
        }; MAX_STRUCT_ARRAY_OPERANDS],
        num_arrays: 0,
        pick: StructMapPick::Last,
        end: 0,
    };

    pub(crate) fn array_fields(&self) -> &[ArrayField] {
        &self.arrays[..self.num_arrays]
    }

    /// Decode over this value, writing only what the instruction carries.
    fn decode_from<'a, R: OperandRead<'a>>(&mut self, operands: &mut R, op: Opcode) -> Option<()> {
        self.num_arrays = 0;
        self.slot = operands.index()?;
        self.key_col = operands.index()?;
        self.decode_tail_from(operands, op)
    }

    /// The shared value/array tail after slot and key column: num_vals:u8,
    /// (val_col, field_idx) × num_vals, num_arrays:u8, (offsets_col,
    /// values_col, field_idx) × num_arrays [, comparison_field_idx:u8 |
    /// reset_field_idx:u8 | pred_col:index].
    fn decode_tail_from<'a, R: OperandRead<'a>>(
        &mut self,
        operands: &mut R,
        op: Opcode,
    ) -> Option<()> {
        let num_vals = usize::from(operands.byte()?);
        self.vals.decode_into(operands, num_vals, 0)?;
        self.num_arrays = decode_array_tail(operands, &mut self.arrays)?;
        self.pick = match op {
            Opcode::BatchStructMapUpsertLast => StructMapPick::Last,
            Opcode::BatchStructMapUpsertFirst => StructMapPick::First,
            Opcode::BatchStructMapUpsertMax => StructMapPick::Max {
                comparison_field_idx: operands.byte()?,
            },
            Opcode::BatchStructMapUpsertFirstSinceReset => StructMapPick::FirstSinceReset {
                reset_field_idx: operands.byte()?,
            },
            Opcode::BatchStructMapUpsertLastIf => StructMapPick::LastIf {
                pred_col: operands.index()?,
            },
            _ => return None,
        };
        self.end = operands.pos();
        Some(())
    }
}

/// Decode the shared 0x80/0x81 row operands and the trailing operand of 0x82
/// (comparison ordinal), 0x8b (reset ordinal) or 0x8f (predicate column)
/// without mutating state: `slot:index, key_col:index, num_vals:u8,
/// (val_col:index, field_idx:u8) × num_vals, num_arrays:u8, (offsets_col:index,
/// values_col:index, field_idx:u8) × num_arrays [, pick_field_idx:u8 |
/// pred_col:index]`. Any other opcode decodes to `None`.
/// Fixed operand arrays in both dispatch paths make their encoded maxima part
/// of the accepted-program contract.
pub(crate) fn decode_struct_map_upsert_operands(
    code: &[u8],
    start: usize,
    op: Opcode,
) -> Option<StructMapUpsertOperands> {
    let mut operands = StructMapUpsertOperands::EMPTY;
    operands.decode_from(&mut Operands::at(code, start), op)?;
    Some(operands)
}

/// The 0x8d guarded upsert operands: a 0x80 row whose write is gated on the
/// companion struct map holding the row key with an exact guard-key cell.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StructMapGuardedUpsertOperands {
    pub(crate) row: StructMapUpsertOperands,
    pub(crate) companion_slot: u32,
    pub(crate) guard_key_col: u32,
    pub(crate) guard_field_idx: u8,
    pub(crate) end: usize,
}

impl StructMapGuardedUpsertOperands {
    const EMPTY: Self = Self {
        row: StructMapUpsertOperands::EMPTY,
        companion_slot: 0,
        guard_key_col: 0,
        guard_field_idx: 0,
        end: 0,
    };

    /// slot, companion_slot, key_col, guard_key_col, guard_field_idx:u8,
    /// then the shared upsert tail.
    fn decode_from<'a, R: OperandRead<'a>>(&mut self, operands: &mut R) -> Option<()> {
        self.row = StructMapUpsertOperands::EMPTY;
        self.row.slot = operands.index()?;
        self.companion_slot = operands.index()?;
        self.row.key_col = operands.index()?;
        self.guard_key_col = operands.index()?;
        self.guard_field_idx = operands.byte()?;
        self.row
            .decode_tail_from(operands, Opcode::BatchStructMapUpsertLast)?;
        self.end = self.row.end;
        Some(())
    }
}

pub(crate) fn decode_struct_map_guarded_upsert_operands(
    code: &[u8],
    start: usize,
) -> Option<StructMapGuardedUpsertOperands> {
    let mut operands = StructMapGuardedUpsertOperands::EMPTY;
    operands.decode_from(&mut Operands::at(code, start))?;
    Some(operands)
}

/// `num_arrays:u8, (offsets_col:index, values_col:index, field_idx:u8) ×
/// num_arrays` into `arrays`, answering `num_arrays`: the array tail 0x80
/// and 0xa0 share. More than [`MAX_STRUCT_ARRAY_OPERANDS`] is no instruction.
fn decode_array_tail<'a, R: OperandRead<'a>>(
    operands: &mut R,
    arrays: &mut [ArrayField; MAX_STRUCT_ARRAY_OPERANDS],
) -> Option<usize> {
    let num_arrays = usize::from(operands.byte()?);
    if num_arrays > MAX_STRUCT_ARRAY_OPERANDS {
        return None;
    }
    for array in &mut arrays[..num_arrays] {
        *array = ArrayField {
            offsets_col: operands.index()?,
            values_col: operands.index()?,
            field_idx: operands.byte()?,
        };
    }
    Some(num_arrays)
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct StructMap2UpsertOperands {
    pub(crate) slot: u32,
    pub(crate) key1_col: u32,
    pub(crate) key2_col: u32,
    pub(crate) vals: ScalarOperands,
    arrays: [ArrayField; MAX_STRUCT_ARRAY_OPERANDS],
    num_arrays: usize,
    pub(crate) end: usize,
}

impl StructMap2UpsertOperands {
    const EMPTY: Self = Self {
        slot: 0,
        key1_col: 0,
        key2_col: 0,
        vals: ScalarOperands::EMPTY,
        arrays: [ArrayField {
            offsets_col: 0,
            values_col: 0,
            field_idx: 0,
        }; MAX_STRUCT_ARRAY_OPERANDS],
        num_arrays: 0,
        end: 0,
    };

    /// The array operands 0xa0 carries; empty for 0x83 and the tuple picks.
    pub(crate) fn array_fields(&self) -> &[ArrayField] {
        &self.arrays[..self.num_arrays]
    }

    /// Decode `slot:index, key1_col:index, key2_col:index, num_vals:u8,
    /// (val_col:index, field_idx:u8) × num_vals` over this value, writing only
    /// what the instruction carries; `reserve` pairs of room stay free for
    /// operands an extension appends.
    fn decode_from<'a, R: OperandRead<'a>>(
        &mut self,
        operands: &mut R,
        reserve: usize,
    ) -> Option<()> {
        self.num_arrays = 0;
        self.slot = operands.index()?;
        self.key1_col = operands.index()?;
        self.key2_col = operands.index()?;
        let num_vals = usize::from(operands.byte()?);
        self.vals.decode_into(operands, num_vals, reserve)?;
        self.end = operands.pos();
        Some(())
    }

    /// Decode the pair upsert `op` names: 0x83's row, or 0xa0's, which is
    /// 0x83's row followed by 0x80's array tail. Any other opcode is `None`.
    fn decode_op_from<'a, R: OperandRead<'a>>(
        &mut self,
        operands: &mut R,
        op: Opcode,
    ) -> Option<()> {
        self.decode_from(operands, 0)?;
        match op {
            Opcode::BatchStructMap2UpsertLast => {}
            Opcode::BatchStructMap2UpsertLastArrays => {
                self.num_arrays = decode_array_tail(operands, &mut self.arrays)?;
                self.end = operands.pos();
            }
            _ => return None,
        }
        Some(())
    }
}

/// Decode a 0x83 or 0xa0 pair upsert without mutating state.
pub(crate) fn decode_struct_map2_upsert_operands(
    code: &[u8],
    start: usize,
    op: Opcode,
) -> Option<StructMap2UpsertOperands> {
    let mut row = StructMap2UpsertOperands::EMPTY;
    row.decode_op_from(&mut Operands::at(code, start), op)?;
    Some(row)
}

/// Which row a 0x87/0x89 tuple pick keeps: the strictly greatest or the
/// strictly least signed-i64 lexicographic `(cmp1, cmp2)`. An equal tuple never
/// replaces the kept row; the selected tuple is independent of arrival order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TupleKeep {
    Greatest,
    Least,
}

impl TupleKeep {
    /// The pick a tuple opcode names; `None` for every other opcode.
    pub(crate) fn of(op: Opcode) -> Option<Self> {
        match op {
            Opcode::BatchStructMap2UpsertMaxI64x2 => Some(Self::Greatest),
            Opcode::BatchStructMap2UpsertMinI64x2 => Some(Self::Least),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct StructMap2TupleOperands {
    pub(crate) row: StructMap2UpsertOperands,
    pub(crate) cmp1_col: u32,
    pub(crate) cmp1_field: u8,
    pub(crate) cmp2_col: u32,
    pub(crate) cmp2_field: u8,
    pub(crate) keep: TupleKeep,
    pub(crate) end: usize,
}

/// 0x83's row operands followed by `cmp1_col:index, cmp1_field:u8,
/// cmp2_col:index, cmp2_field:u8`. The two comparison lanes are written with
/// the row, so they take two of its pair slots.
/// The opcode names which tuple the pick keeps.
pub(crate) fn decode_struct_map2_tuple_operands(
    code: &[u8],
    start: usize,
    op: Opcode,
) -> Option<StructMap2TupleOperands> {
    let mut operands = StructMap2TupleOperands::EMPTY;
    operands.decode_from(&mut Operands::at(code, start), op)?;
    Some(operands)
}

impl StructMap2TupleOperands {
    const EMPTY: Self = Self {
        row: StructMap2UpsertOperands::EMPTY,
        cmp1_col: 0,
        cmp1_field: 0,
        cmp2_col: 0,
        cmp2_field: 0,
        keep: TupleKeep::Greatest,
        end: 0,
    };

    /// Decode over this value, writing only what the instruction carries.
    fn decode_from<'a, R: OperandRead<'a>>(&mut self, operands: &mut R, op: Opcode) -> Option<()> {
        self.keep = TupleKeep::of(op)?;
        self.row.decode_from(operands, 2)?;
        self.cmp1_col = operands.index()?;
        self.cmp1_field = operands.byte()?;
        self.cmp2_col = operands.index()?;
        self.cmp2_field = operands.byte()?;
        self.end = operands.pos();
        Some(())
    }

    /// The row's pairs and its two comparison lanes, which the row writes
    /// too; room for the lanes was reserved at decode.
    fn vals(&self) -> ScalarOperands {
        let mut vals = self.row.vals;
        vals.push(self.cmp1_col, self.cmp1_field);
        vals.push(self.cmp2_col, self.cmp2_field);
        vals
    }
}

fn validate_struct_map2_tuple<I: KeyIndex>(
    state: &[u8],
    smap: &StructMap2Slot<I>,
    operands: &StructMap2TupleOperands,
) -> bool {
    if operands.cmp1_field == operands.cmp2_field
        || operands.cmp1_field >= smap.num_fields
        || operands.cmp2_field >= smap.num_fields
        || smap.field_type(state, operands.cmp1_field) != StructFieldType::Int64
        || smap.field_type(state, operands.cmp2_field) != StructFieldType::Int64
    {
        return false;
    }
    operands.row.vals.fields().iter().all(|&field| {
        field < smap.num_fields && field != operands.cmp1_field && field != operands.cmp2_field
    })
}

fn should_upsert_struct_map2_tuple<I: KeyIndex, S: InternBytes + ?Sized>(
    state: &[u8],
    smap: &StructMap2Slot<I>,
    key: Key,
    operands: &StructMap2TupleOperands,
    cols: &[&[u8]],
    element_idx: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> Result<bool, ErrorCode> {
    let Some(pos) = smap.lookup(state, key.k1, key.k2, cx)? else {
        return Ok(true);
    };
    let row = smap.row_off(pos);
    if !StructMapSlot::is_field_set(state, row, operands.cmp1_field)
        || !StructMapSlot::is_field_set(state, row, operands.cmp2_field)
    {
        return Ok(true);
    }
    let existing = (
        bytes::read_i64(state, row + smap.field_offset(state, operands.cmp1_field)),
        bytes::read_i64(state, row + smap.field_offset(state, operands.cmp2_field)),
    );
    let comparison_offset = element_idx * 8;
    let candidate = (
        bytes::read_i64(col_at(cols, operands.cmp1_col as usize), comparison_offset),
        bytes::read_i64(col_at(cols, operands.cmp2_col as usize), comparison_offset),
    );
    Ok(match operands.keep {
        TupleKeep::Greatest => candidate > existing,
        TupleKeep::Least => candidate < existing,
    })
}

#[derive(Clone, Copy)]
struct StructMapMaxComparison {
    field_idx: u8,
    col: u32,
    field_type: StructFieldType,
    cmp_type: CmpType,
}

/// Resolve and validate 0x82's comparison lane before processing any rows.
/// The comparison ordinal must name a mapped scalar field.
fn resolve_struct_map_max_comparison<I: KeyIndex>(
    state: &[u8],
    smap: &StructMapSlot<I>,
    vals: &ScalarOperands,
    comparison_field_idx: u8,
) -> Option<StructMapMaxComparison> {
    if comparison_field_idx >= smap.num_fields {
        return None;
    }
    let field_type = StructFieldType::from_u8(smap.field_type_byte(state, comparison_field_idx))?;
    let cmp_type = match field_type {
        StructFieldType::UInt32 | StructFieldType::String | StructFieldType::Bool => CmpType::U32,
        StructFieldType::Int64 => CmpType::I64,
        StructFieldType::Float64 => CmpType::F64,
        StructFieldType::ArrayU32
        | StructFieldType::ArrayI64
        | StructFieldType::ArrayF64
        | StructFieldType::ArrayString
        | StructFieldType::ArrayBool
        | StructFieldType::Vo => return None,
    };
    let col = vals
        .fields()
        .iter()
        .position(|&field| field == comparison_field_idx)
        .map(|at| vals.cols()[at])?;
    Some(StructMapMaxComparison {
        field_idx: comparison_field_idx,
        col,
        field_type,
        cmp_type,
    })
}

/// A struct-map pick with its field lane bound to the instruction's mapped
/// column, resolved once before any row is decided.
#[derive(Clone, Copy)]
enum ResolvedStructMapPick {
    Last,
    First,
    Max(StructMapMaxComparison),
    FirstSinceReset(StructMapResetLane),
    LastIf { pred_col: u32 },
}

/// 0x8b's reset lane: a mapped BOOL field and the column that carries it.
#[derive(Clone, Copy)]
struct StructMapResetLane {
    field_idx: u8,
    col: u32,
}

/// Bind the instruction's pick to its mapped field lane. A comparison or reset
/// ordinal that names no mapped field of the admitted kind is `None`.
fn resolve_struct_map_pick<I: KeyIndex>(
    state: &[u8],
    smap: &StructMapSlot<I>,
    operands: &StructMapUpsertOperands,
) -> Option<ResolvedStructMapPick> {
    Some(match operands.pick {
        StructMapPick::Last => ResolvedStructMapPick::Last,
        StructMapPick::First => ResolvedStructMapPick::First,
        StructMapPick::LastIf { pred_col } => ResolvedStructMapPick::LastIf { pred_col },
        StructMapPick::Max {
            comparison_field_idx,
        } => ResolvedStructMapPick::Max(resolve_struct_map_max_comparison(
            state,
            smap,
            &operands.vals,
            comparison_field_idx,
        )?),
        StructMapPick::FirstSinceReset { reset_field_idx } => {
            if reset_field_idx >= smap.num_fields
                || smap.field_type(state, reset_field_idx) != StructFieldType::Bool
            {
                return None;
            }
            let at = operands
                .vals
                .fields()
                .iter()
                .position(|&field| field == reset_field_idx)?;
            ResolvedStructMapPick::FirstSinceReset(StructMapResetLane {
                field_idx: reset_field_idx,
                col: operands.vals.cols()[at],
            })
        }
    })
}

/// Decide whether row `element_idx` writes its key, before bitset clearing,
/// journaling, row or array writes, or change flags: a skipped row mutates
/// nothing. `live` evaluates a 0x8f predicate the bind deferred.
#[allow(clippy::too_many_arguments)]
fn should_write_struct_map_row<I: KeyIndex, S: InternBytes + ?Sized>(
    state: &[u8],
    smap: &StructMapSlot<I>,
    key: u32,
    pick: ResolvedStructMapPick,
    cols: &[&[u8]],
    element_idx: u32,
    live: Option<&mut LiveColumns<'_, '_>>,
    cx: &mut KeyCx<'_, I, S>,
) -> Result<bool, ErrorCode> {
    match pick {
        ResolvedStructMapPick::Last => Ok(true),
        ResolvedStructMapPick::First => Ok(smap.lookup(state, key, cx)?.is_none()),
        ResolvedStructMapPick::Max(comparison) => {
            should_upsert_struct_map_max(state, smap, key, comparison, cols, element_idx, cx)
        }
        ResolvedStructMapPick::FirstSinceReset(lane) => {
            should_upsert_struct_map_since_reset(state, smap, key, lane, cols, element_idx, cx)
        }
        ResolvedStructMapPick::LastIf { pred_col } => {
            should_upsert_struct_map_if(state, smap, key, pred_col, cols, element_idx, live, cx)
        }
    }
}

/// The u32 cell of `col` at `element_idx`; a column that does not cover
/// the element is `ColumnUnderrun`.
fn element_u32_cell(cols: &[&[u8]], col: u32, element_idx: u32) -> Result<u32, ErrorCode> {
    let start = (element_idx as usize)
        .checked_mul(4)
        .ok_or(ErrorCode::ColumnUnderrun)?;
    let end = start.checked_add(4).ok_or(ErrorCode::ColumnUnderrun)?;
    let cell = cols
        .get(col as usize)
        .and_then(|col| col.get(start..end))
        .ok_or(ErrorCode::ColumnUnderrun)?;
    Ok(bytes::read_u32(cell, 0))
}

/// 0x8f: the predicate cell at the element decides, read after the rows
/// before it landed. A live predicate evaluates now, with `_` bound to the
/// row `key` holds or to `StoredBinding::Absent` when it holds none; a
/// bound one is the cell the batch carries. Zero writes nothing, so an
/// absent key stays absent.
#[allow(clippy::too_many_arguments)]
fn should_upsert_struct_map_if<I: KeyIndex, S: InternBytes + ?Sized>(
    state: &[u8],
    smap: &StructMapSlot<I>,
    key: u32,
    pred_col: u32,
    cols: &[&[u8]],
    element_idx: u32,
    live: Option<&mut LiveColumns<'_, '_>>,
    cx: &mut KeyCx<'_, I, S>,
) -> Result<bool, ErrorCode> {
    let evaluated = match live {
        Some(live) if live.defers(pred_col) => {
            let stored = match smap.lookup(state, key, cx)? {
                Some(position) => {
                    StoredBinding::Row(StoredRow::new(state, smap.rows(), position, key, None))
                }
                None => StoredBinding::Absent,
            };
            live.stored_cell(pred_col, element_idx, state, cols, stored)
        }
        _ => None,
    };
    let cell = match evaluated {
        Some(result) => result?,
        None => element_u32_cell(cols, pred_col, element_idx)?,
    };
    Ok(cell != 0)
}

/// 0x8b: an incoming reset, an absent key or a stored reset accepts. An absent
/// stored reset field is false. A BOOL cell travels as a u32 lane.
fn should_upsert_struct_map_since_reset<I: KeyIndex, S: InternBytes + ?Sized>(
    state: &[u8],
    smap: &StructMapSlot<I>,
    key: u32,
    lane: StructMapResetLane,
    cols: &[&[u8]],
    element_idx: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> Result<bool, ErrorCode> {
    if element_u32_cell(cols, lane.col, element_idx)? != 0 {
        return Ok(true);
    }
    let Some(position) = smap.lookup(state, key, cx)? else {
        return Ok(true);
    };
    let row = smap.row_off(position);
    Ok(StructMapSlot::is_field_set(state, row, lane.field_idx)
        && state[(row + smap.field_offset(state, lane.field_idx)) as usize] != 0)
}

/// Operand kinds are a program property, admitted before FIRST/MAX can skip
/// a row. Skipping execution must not make an invalid mapping valid. Each
/// field is mapped at most once: a comparison or reset lane binds one column,
/// and that column must be the one the row writer stores.
fn validate_struct_map_operands<I: KeyIndex>(
    state: &[u8],
    map: &StructMapSlot<I>,
    operands: &StructMapUpsertOperands,
) -> Result<(), ErrorCode> {
    for &field in operands.vals.fields() {
        if field >= map.num_fields {
            return Err(ErrorCode::InvalidProgram);
        }
        if is_arena_field_type(map.field_type(state, field)) {
            return Err(ErrorCode::InvalidProgram);
        }
    }
    for field in operands.array_fields() {
        if field.field_idx >= map.num_fields
            || !is_arena_field_type(map.field_type(state, field.field_idx))
        {
            return Err(ErrorCode::InvalidProgram);
        }
    }
    let mut mapped = [0u64; 4];
    let fields = operands.vals.fields().iter().copied();
    for field in fields.chain(operands.array_fields().iter().map(|array| array.field_idx)) {
        let (word, bit) = (usize::from(field / 64), 1u64 << (field % 64));
        if mapped[word] & bit != 0 {
            return Err(ErrorCode::InvalidProgram);
        }
        mapped[word] |= bit;
    }
    Ok(())
}

/// Decide a struct-map arg-max before bitset clearing, journaling, row writes,
/// or change flags. Missing keys or missing stored comparison fields accept;
/// equal and lower values are true no-ops.
fn should_upsert_struct_map_max<I: KeyIndex, S: InternBytes + ?Sized>(
    state: &[u8],
    smap: &StructMapSlot<I>,
    key: u32,
    comparison: StructMapMaxComparison,
    cols: &[&[u8]],
    element_idx: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> Result<bool, ErrorCode> {
    let width = comparison.cmp_type.stride();
    let start = (element_idx as usize)
        .checked_mul(width)
        .ok_or(ErrorCode::ColumnUnderrun)?;
    let end = start.checked_add(width).ok_or(ErrorCode::ColumnUnderrun)?;
    let cell = cols
        .get(comparison.col as usize)
        .and_then(|col| col.get(start..end))
        .ok_or(ErrorCode::ColumnUnderrun)?;
    let incoming = hashmap_ops::read_cmp_value(cell, 0, comparison.cmp_type);
    let Some(position) = smap.lookup(state, key, cx)? else {
        return Ok(true);
    };
    let row = smap.row_off(position);
    if !StructMapSlot::is_field_set(state, row, comparison.field_idx) {
        return Ok(true);
    }

    let field_offset = row + smap.field_offset(state, comparison.field_idx);
    let existing = match comparison.field_type {
        StructFieldType::UInt32 | StructFieldType::String => {
            u64::from(bytes::read_u32(state, field_offset))
        }
        StructFieldType::Bool => u64::from(state[field_offset as usize]),
        StructFieldType::Int64 | StructFieldType::Float64 => bytes::read_u64(state, field_offset),
        StructFieldType::ArrayU32
        | StructFieldType::ArrayI64
        | StructFieldType::ArrayF64
        | StructFieldType::ArrayString
        | StructFieldType::ArrayBool
        | StructFieldType::Vo => unreachable!("comparison kind validated as scalar"),
    };
    Ok(hashmap_ops::cmp_gt(incoming, existing, comparison.cmp_type))
}

/// A checked row mutation. Planning and scalar source admission leave the
/// row and borrowed sources the writer actually consumes.
struct PreparedRow<'a, I: KeyIndex> {
    map: StructMapSlot<I>,
    slot: u32,
    key: u32,
    target: RowTarget<I::InsertPlan>,
    arena: Option<ArenaRegion>,
    val_cols: &'a [u32],
    field_idxs: &'a [u8],
    cols: &'a [&'a [u8]],
    valid: &'a [ColumnValidity<'a>],
    element_idx: u32,
}

impl<'a, I: KeyIndex> PreparedRow<'a, I> {
    #[allow(clippy::too_many_arguments)]
    fn prepare<S: InternBytes + ?Sized>(
        state: &[u8],
        map: StructMapSlot<I>,
        slot: u32,
        key: u32,
        val_cols: &'a [u32],
        field_idxs: &'a [u8],
        cols: &'a [&'a [u8]],
        valid: &'a [ColumnValidity<'a>],
        element_idx: u32,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Result<Self, ErrorCode> {
        if val_cols.len() != field_idxs.len() {
            return Err(ErrorCode::InvalidProgram);
        }
        validate_scalar_fields(
            state,
            map.field_types_off,
            map.num_fields,
            val_cols,
            field_idxs,
            cols,
            valid,
            element_idx,
        )?;
        let target = RowTarget::of(map.plan_upsert(state, key, cx)?);
        let arena = bind_row_arena(
            state,
            &map.rows(),
            (!target.is_new()).then_some(target.pos()),
        )?;
        Ok(Self {
            map,
            slot,
            key,
            target,
            arena,
            val_cols,
            field_idxs,
            cols,
            valid,
            element_idx,
        })
    }

    fn write<S: InternBytes + ?Sized>(
        &self,
        state: &mut [u8],
        cx: &mut KeyCx<'_, I, S>,
    ) -> Result<(), ErrorCode> {
        if let RowTarget::New(plan) = &self.target {
            self.map.apply_upsert(state, self.key, plan, cx)?;
        }
        let pos = self.target.pos();
        self.map.clear_bitset(state, self.map.row_off(pos));
        let pairs = self.val_cols.iter().zip(self.field_idxs).zip(self.valid);
        for ((&val_col, &field_idx), &valid) in pairs {
            self.map.write_scalar_field(
                state,
                pos,
                field_idx,
                self.cols,
                valid,
                val_col,
                self.element_idx,
            );
        }
        mark_meta(
            state,
            slot_meta_base(self.slot),
            if self.target.is_new() {
                ChangeFlag::INSERTED
            } else {
                ChangeFlag::UPDATED
            },
        );
        Ok(())
    }

    /// One journal owner per mutation. An arena slot captures only the
    /// affected index/row/metadata and append destination, never the whole arena.
    fn apply<S: InternBytes + ?Sized>(
        &self,
        undo: &mut UndoState,
        rec: &mut Recorders,
        delta_mode: bool,
        state: &mut [u8],
        arrays: Option<&ArenaWrites>,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Result<(), ErrorCode> {
        let meta = slot_meta_base(self.slot);
        let [header, append] = arrays.map_or([(0, 0); 2], ArenaWrites::ranges);
        let pos = self.target.pos();
        let ranges = || {
            CaptureRanges::new()
                .push((
                    meta + SlotMetaOffset::SIZE,
                    if self.target.is_new() { 4 } else { 0 },
                ))
                .marks(meta)
                .writes(&self.target.writes())
                .push((self.map.row_off(pos), self.map.row_size))
                .push(header)
                .push(append)
        };
        let prior = rec.watch.row_prior(
            state,
            self.slot,
            &self.map.rows(),
            self.target.held(),
            cx.strings,
        );
        let capture = undo.begin_capture(state, ranges)?;
        let written = self.write(state, cx);
        if written.is_ok()
            && let Some(arrays) = arrays
        {
            arrays.write(state, &self.map.rows(), pos, self.cols);
        }
        undo.finish_capture(delta_mode, state, capture);
        if written.is_ok() {
            rec.feed
                .record_slot(self.slot, Key::one(self.key), self.target.change());
            rec.watch.record(
                state,
                self.slot,
                Key::one(self.key),
                self.target.kind(),
                prior,
            );
        }
        written
    }
}

/// One exact-pair upsert-last row on two-key map `smap` (slot `slot`): the
/// pair is planned once and its array operands' arena appends are planned
/// before any byte moves, then its index writes, size, change flag, row, the
/// arena's used word and the appended bytes are captured together.
#[allow(clippy::too_many_arguments)]
fn single_struct_map2_upsert_last<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    smap: &StructMap2Slot<I>,
    slot: u32,
    key1: u32,
    key2: u32,
    val_cols: &[u32],
    field_idxs: &[u8],
    array_fields: &[ArrayField],
    cols: &[&[u8]],
    valid: &[ColumnValidity<'_>],
    element_idx: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> ErrorCode {
    if key1 == EMPTY_KEY || key1 == TOMBSTONE {
        return ErrorCode::InvalidKey;
    }
    if let Err(err) = validate_scalar_fields(
        state,
        smap.field_types_off,
        smap.num_fields,
        val_cols,
        field_idxs,
        cols,
        valid,
        element_idx,
    ) {
        return err;
    }
    let target = match smap.plan_upsert(state, key1, key2, cx) {
        Ok(plan) => RowTarget::of(plan),
        Err(error) => return error,
    };
    let pos = target.pos();
    let row = smap.row_off(pos);
    let arrays = if array_fields.is_empty() {
        None
    } else {
        let rows = smap.rows();
        let planned = bind_row_arena(state, &rows, (!target.is_new()).then_some(pos))
            .and_then(|arena| arena.ok_or(ErrorCode::InvalidState))
            .and_then(|arena| {
                ArenaWrites::prepare(state, &rows, arena, cols, element_idx, array_fields)
            });
        match planned {
            Ok(plan) => Some(plan),
            Err(error) => return error,
        }
    };
    let [header, append] = arrays.as_ref().map_or([(0, 0); 2], ArenaWrites::ranges);
    let meta = slot_meta_base(slot);
    let feeds = rec.feed.records(slot);
    let prior = if feeds && !target.is_new() {
        struct_map2_value(state, smap, row)
    } else {
        None
    };
    let watched = rec
        .watch
        .row_prior(state, slot, &smap.rows(), target.held(), cx.strings);
    let ranges = || {
        CaptureRanges::new()
            .push((smap.size_off, if target.is_new() { 4 } else { 0 }))
            .marks(meta)
            .writes(&target.writes())
            .push((row, smap.row_size))
            .push(header)
            .push(append)
    };
    let capture = match undo.begin_capture(state, ranges) {
        Ok(capture) => capture,
        Err(error) => return error,
    };
    if let RowTarget::New(plan) = &target
        && let Err(error) = smap.apply_upsert(state, key1, key2, plan, cx)
    {
        undo.finish_capture(delta_mode, state, capture);
        return error;
    }
    smap.clear_bitset(state, row);
    for (index, &val_col) in val_cols.iter().enumerate() {
        smap.write_scalar_field(
            state,
            pos,
            field_idxs[index],
            cols,
            valid[index],
            val_col,
            element_idx,
        );
    }
    if let Some(arrays) = &arrays {
        arrays.write(state, &smap.rows(), pos, cols);
    }
    mark_meta(
        state,
        meta,
        if target.is_new() {
            ChangeFlag::INSERTED
        } else {
            ChangeFlag::UPDATED
        },
    );
    undo.finish_capture(delta_mode, state, capture);
    if feeds {
        let change = if target.is_new() {
            Change::Inserted
        } else {
            Change::Updated(prior)
        };
        rec.feed.record_slot(slot, Key::two(key1, key2), change);
    }
    rec.watch
        .record(state, slot, Key::two(key1, key2), target.kind(), watched);
    ErrorCode::Ok
}

/// The value a rule binds from two-key row `row`, `field0 | field1 << 32`, or
/// `None` unless both fields are set lanes: the prior value the change feed
/// names for a two-key row. A value-object or array field's cell is an arena
/// reference, not a lane, so a row whose field 0 or 1 is one binds none, as a
/// one-key struct map binds none; the watch log keeps its typed image.
fn struct_map2_value<I: KeyIndex>(state: &[u8], smap: &StructMap2Slot<I>, row: u32) -> Option<u64> {
    if smap.num_fields < 2
        || !StructMapSlot::is_field_set(state, row, 0)
        || !StructMapSlot::is_field_set(state, row, 1)
        || is_arena_field_type(smap.field_type(state, 0))
        || is_arena_field_type(smap.field_type(state, 1))
    {
        return None;
    }
    let lo = bytes::read_u32(state, row + smap.field_offset(state, 0));
    let hi = bytes::read_u32(state, row + smap.field_offset(state, 1));
    Some(u64::from(lo) | (u64::from(hi) << 32))
}

#[allow(clippy::too_many_arguments)]
fn single_struct_map2_upsert_tuple<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    smap: &StructMap2Slot<I>,
    operands: &StructMap2TupleOperands,
    key1: u32,
    key2: u32,
    cols: &[&[u8]],
    valid: &[ColumnValidity<'_>],
    element_idx: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> ErrorCode {
    if key1 == EMPTY_KEY || key1 == TOMBSTONE {
        return ErrorCode::InvalidKey;
    }
    match should_upsert_struct_map2_tuple(
        state,
        smap,
        Key::two(key1, key2),
        operands,
        cols,
        element_idx,
        cx,
    ) {
        Ok(true) => {}
        Ok(false) => return ErrorCode::Ok,
        Err(error) => return error,
    }

    let vals = operands.vals();
    single_struct_map2_upsert_last(
        undo,
        rec,
        delta_mode,
        state,
        smap,
        operands.row.slot,
        key1,
        key2,
        vals.cols(),
        vals.fields(),
        &[],
        cols,
        valid,
        element_idx,
        cx,
    )
}

/// Remove one planned two-key row: its index entry and the size, its
/// presence bitset and the slot's change flag, in one capture.
#[allow(clippy::too_many_arguments)]
fn remove_struct_map2_row<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    smap: &StructMap2Slot<I>,
    slot: u32,
    key: Key,
    plan: &RemovePlan<I::RemovePlan>,
    cx: &mut KeyCx<'_, I, S>,
) -> ErrorCode {
    let row = smap.row_off(plan.ordinal);
    let meta = slot_meta_base(slot);
    let prior = rec
        .feed
        .records(slot)
        .then(|| struct_map2_value(state, smap, row));
    let watched = rec
        .watch
        .row_prior(state, slot, &smap.rows(), Some(plan.ordinal), cx.strings);
    let ranges = || {
        CaptureRanges::new()
            .push((smap.size_off, 4))
            .marks(meta)
            .writes(&plan.writes)
            .push((row, smap.bitset_bytes))
    };
    let capture = match undo.begin_capture(state, ranges) {
        Ok(capture) => capture,
        Err(error) => return error,
    };
    let result = match smap.apply_remove(state, plan, cx) {
        Ok(()) => {
            smap.clear_bitset(state, row);
            mark_meta(state, meta, ChangeFlag::REMOVED);
            if let Some(old) = prior {
                rec.feed.record_slot(slot, key, Change::Removed(old));
            }
            rec.watch
                .record(state, slot, key, ChangeFlag::REMOVED, watched);
            ErrorCode::Ok
        }
        Err(error) => error,
    };
    undo.finish_capture(delta_mode, state, capture);
    result
}

#[allow(clippy::too_many_arguments)]
fn single_struct_map2_remove<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    smap: &StructMap2Slot<I>,
    slot: u32,
    key: Key,
    cx: &mut KeyCx<'_, I, S>,
) -> ErrorCode {
    if key.k1 == EMPTY_KEY || key.k1 == TOMBSTONE {
        return ErrorCode::InvalidKey;
    }
    match smap.plan_remove(state, key.k1, key.k2, cx) {
        Ok(Some(plan)) => {
            remove_struct_map2_row(undo, rec, delta_mode, state, smap, slot, key, &plan, cx)
        }
        Ok(None) => ErrorCode::Ok,
        Err(error) => error,
    }
}

/// Remove every row of two-key map `smap` whose key lane 1 holds `key1`, in
/// the slot's index order, one capture per row. Each row's follower is found
/// before the row goes: ordinals never move under a remove, so the walk needs
/// no second search. A sentinel `key1` is `InvalidKey`, as for the exact-pair
/// remove; a `key1` no row holds removes nothing.
#[allow(clippy::too_many_arguments)]
fn remove_struct_map2_prefix<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    smap: &StructMap2Slot<I>,
    slot: u32,
    key1: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> ErrorCode {
    if key1 == EMPTY_KEY || key1 == TOMBSTONE {
        return ErrorCode::InvalidKey;
    }
    let mut cursor = match smap.first_with_key1(state, key1, cx) {
        Ok(cursor) => cursor,
        Err(error) => return error,
    };
    while let Some(ordinal) = cursor {
        let following = match smap.next_with_key1(state, ordinal, key1, cx) {
            Ok(following) => following,
            Err(error) => return error,
        };
        let Some((k1, k2)) = smap.key_at(state, ordinal) else {
            return ErrorCode::InvalidState;
        };
        let plan = match smap.plan_remove(state, k1, k2, cx) {
            Ok(Some(plan)) => plan,
            Ok(None) => return ErrorCode::InvalidState,
            Err(error) => return error,
        };
        let removed = remove_struct_map2_row(
            undo,
            rec,
            delta_mode,
            state,
            smap,
            slot,
            Key::two(k1, k2),
            &plan,
            cx,
        );
        if removed != ErrorCode::Ok {
            return removed;
        }
        cursor = following;
    }
    ErrorCode::Ok
}

/// Remove one struct-map row by key, journaled exactly like the two-key
/// remove. Sentinel and absent keys are no-ops: the instruction composes
/// unconditionally after a write keyed by the same column (a companion
/// clear), including rows whose key cell is the absent sentinel.
fn single_struct_map_remove<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    slot: u32,
    key: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> ErrorCode {
    if key == EMPTY_KEY || key == TOMBSTONE {
        return ErrorCode::Ok;
    }
    let smap = match state_init::bind_struct_map_in::<I>(state, slot) {
        Ok(map) => map,
        Err(error) => return error,
    };
    let plan = match smap.plan_remove(state, key, cx) {
        Ok(Some(plan)) => plan,
        Ok(None) => return ErrorCode::Ok,
        Err(error) => return error,
    };
    let row = smap.row_off(plan.ordinal);
    let meta = slot_meta_base(slot);
    let prior = rec
        .watch
        .row_prior(state, slot, &smap.rows(), Some(plan.ordinal), cx.strings);
    let ranges = || {
        CaptureRanges::new()
            .push((smap.size_off, 4))
            .marks(meta)
            .writes(&plan.writes)
            .push((row, smap.bitset_bytes))
    };
    let capture = match undo.begin_capture(state, ranges) {
        Ok(capture) => capture,
        Err(error) => return error,
    };
    let result = match smap.apply_remove(state, &plan, cx) {
        Ok(()) => {
            smap.clear_bitset(state, row);
            mark_meta(state, meta, ChangeFlag::REMOVED);
            rec.feed
                .record_slot(slot, Key::one(key), Change::Removed(None));
            rec.watch
                .record(state, slot, Key::one(key), ChangeFlag::REMOVED, prior);
            ErrorCode::Ok
        }
        Err(error) => error,
    };
    undo.finish_capture(delta_mode, state, capture);
    result
}

/// The companion field a companion guard compares must exist and hold one
/// interned STRING or UINT32 cell: the only layouts whose 4-byte cell the
/// guard compares against the terminal key column.
fn validate_guard_companion<I: KeyIndex>(
    state: &[u8],
    companion: &StructMapSlot<I>,
    guard_field_idx: u8,
) -> Result<(), ErrorCode> {
    if guard_field_idx >= companion.num_fields {
        return Err(ErrorCode::InvalidProgram);
    }
    match companion.field_type(state, guard_field_idx) {
        StructFieldType::String | StructFieldType::UInt32 => Ok(()),
        _ => Err(ErrorCode::InvalidProgram),
    }
}

/// Whether the companion currently holds the key with the exact guard-key
/// cell: the revision guard. Anything else — no companion row, the field
/// unset, a different key cell — admits nothing.
fn guard_admits<I: KeyIndex, S: InternBytes + ?Sized>(
    state: &[u8],
    companion: &StructMapSlot<I>,
    guard_field_idx: u8,
    key: u32,
    guard_key: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> Result<bool, ErrorCode> {
    let Some(pos) = companion.lookup(state, key, cx)? else {
        return Ok(false);
    };
    let row = companion.row_off(pos);
    Ok(StructMapSlot::is_field_set(state, row, guard_field_idx)
        && bytes::read_u32(state, row + companion.field_offset(state, guard_field_idx))
            == guard_key)
}

/// One companion-guarded row: write through the ordinary upsert-last path only
/// while the companion admits the key, then remove the companion row that
/// admitted it. The remove runs only after a successful write, and a growth
/// refusal leaves both slots as the batch found them for its retry.
#[allow(clippy::too_many_arguments)]
fn single_struct_map_guarded_upsert_last<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    operands: &StructMapGuardedUpsertOperands,
    smap: &StructMapSlot<I>,
    companion: &StructMapSlot<I>,
    key: u32,
    guard_key: u32,
    cols: &[&[u8]],
    valid: &[ColumnValidity<'_>],
    element_idx: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> u32 {
    // The destination row must still be absent: any write since the
    // companion row was seeded — guarded or not — supersedes the claim, so
    // a rewrite the producer forgot to pair with a companion clear still
    // cannot be overwritten by the later guarded write.
    match smap.lookup(state, key, cx) {
        Ok(None) => {}
        Ok(Some(_)) => return OK,
        Err(error) => return error as u32,
    }
    match guard_admits(
        state,
        companion,
        operands.guard_field_idx,
        key,
        guard_key,
        cx,
    ) {
        Ok(true) => {}
        Ok(false) => return OK,
        Err(error) => return error as u32,
    }
    let result = upsert_struct_map_row(
        undo,
        rec,
        delta_mode,
        state,
        smap,
        operands.row.slot,
        key,
        operands.row.vals.cols(),
        operands.row.vals.fields(),
        operands.row.array_fields(),
        cols,
        valid,
        element_idx,
        cx,
    );
    if result != OK {
        return result;
    }
    single_struct_map_remove(
        undo,
        rec,
        delta_mode,
        state,
        operands.companion_slot,
        key,
        cx,
    ) as u32
}

/// One instruction of a sequence, as the pairing validation reads it.
#[derive(Clone, Copy)]
enum GuardInst {
    /// A write or delete of a struct-map row (slot, key column).
    Write {
        slot: u32,
        key_col: u32,
    },
    /// A struct-map remove (slot, key column): the pairing clear itself.
    Remove {
        slot: u32,
        key_col: u32,
    },
    /// The guarded upsert (destination, companion).
    Guarded {
        dest: u32,
        companion: u32,
    },
    Other,
}

/// The body slice and total length of the container instruction at pc.
fn guard_envelope(code: &[u8], pc: usize, op: Opcode) -> Option<(&[u8], usize)> {
    let mut r = Operands::at(code, pc.checked_add(1)?);
    if op == Opcode::ForEach {
        r.index()?;
        let count = usize::try_from(r.index()?).ok()?;
        r.bytes(count.checked_mul(4)?)?;
    } else {
        r.index()?;
        r.index()?;
    }
    let len = usize::from(r.u16()?);
    let body = r.bytes(len)?;
    Some((body, r.pos().checked_sub(pc)?))
}

fn guard_inst(code: &[u8], pc: usize, op: Opcode) -> Option<GuardInst> {
    let at = pc.checked_add(1)?;
    Some(match op {
        Opcode::BatchStructMapUpsertLast
        | Opcode::BatchStructMapUpsertFirstSinceReset
        | Opcode::BatchStructMapUpsertFirst
        | Opcode::BatchStructMapUpsertMax
        | Opcode::BatchStructMapUpsertLastIf => {
            let operands = decode_struct_map_upsert_operands(code, at, op)?;
            GuardInst::Write {
                slot: operands.slot,
                key_col: operands.key_col,
            }
        }
        Opcode::BatchStructMapRemove | Opcode::BatchMapRemove | Opcode::BatchMapRemoveIf => {
            let mut r = Operands::at(code, at);
            GuardInst::Remove {
                slot: r.index()?,
                key_col: r.index()?,
            }
        }
        Opcode::BatchStructMapGuardedUpsertLast => {
            let operands = decode_struct_map_guarded_upsert_operands(code, at)?;
            GuardInst::Guarded {
                dest: operands.row.slot,
                companion: operands.companion_slot,
            }
        }
        Opcode::BatchStructMapProbe => {
            let mut r = Operands::at(code, at);
            r.index()?;
            r.index()?;
            r.byte()?;
            let out_slot = r.index()?;
            let fields = usize::from(r.byte()?);
            r.bytes(fields.checked_mul(2)?)?;
            GuardInst::Write {
                slot: out_slot,
                key_col: r.index()?,
            }
        }
        Opcode::BatchStructMapCountsFold => {
            let mut r = Operands::at(code, at);
            GuardInst::Write {
                slot: r.index()?,
                key_col: r.index()?,
            }
        }
        _ => GuardInst::Other,
    })
}

/// Collect one sequence's instructions, recursing into containers, and the
/// guarded (destination, companion) pairs of the whole program.
fn collect_guard_insts(
    code: &[u8],
    pairs: &mut Vec<(u32, u32)>,
    sequences: &mut Vec<Vec<GuardInst>>,
) -> Option<()> {
    let mut sequence = Vec::new();
    let mut pc = 0usize;
    while pc < code.len() {
        let op = Opcode::from_u8(code[pc])?;
        if op == Opcode::Halt {
            break;
        }
        match op {
            Opcode::ForEach | Opcode::FlatMap => {
                let (body, len) = guard_envelope(code, pc, op)?;
                collect_guard_insts(body, pairs, sequences)?;
                pc = pc.checked_add(len)?;
            }
            _ => {
                let inst = guard_inst(code, pc, op)?;
                if let GuardInst::Guarded { dest, companion } = inst {
                    if dest == companion {
                        return None;
                    }
                    if !pairs.contains(&(dest, companion)) {
                        pairs.push((dest, companion));
                    }
                }
                sequence.push(inst);
                pc = pc.checked_add(body_op_len(code, pc)?)?;
            }
        }
    }
    sequences.push(sequence);
    Some(())
}

/// The pairing invariant of the companion-guarded upsert, over the whole
/// reduce section: every write or delete of a guarded destination row —
/// other than the guarded upsert itself — is immediately followed, in the
/// same instruction sequence, by a struct-map remove of the companion row
/// under the same key column. Without it a producer could rewrite or delete
/// the destination row and leave a live companion claim whose later guarded
/// write resurrects it; execution's absent-destination guard already stops
/// the overwrite, and this refusal stops the delete case at the door.
/// Scatter writes are covered only by the absent-destination guard: their
/// destination is chosen per element by a route table, so no key column
/// names the row a clear would have to use.
fn validate_guard_pairing(code: &[u8]) -> Option<()> {
    let mut pairs: Vec<(u32, u32)> = Vec::new();
    let mut sequences: Vec<Vec<GuardInst>> = Vec::new();
    collect_guard_insts(code, &mut pairs, &mut sequences)?;
    if pairs.is_empty() {
        return Some(());
    }
    for sequence in &sequences {
        for (index, inst) in sequence.iter().enumerate() {
            let (slot, key_col) = match *inst {
                GuardInst::Write { slot, key_col } | GuardInst::Remove { slot, key_col } => {
                    (slot, key_col)
                }
                _ => continue,
            };
            let Some(&(_, companion)) = pairs.iter().find(|&&(dest, _)| dest == slot) else {
                continue;
            };
            match sequence.get(index + 1) {
                Some(GuardInst::Remove {
                    slot: cleared,
                    key_col: cleared_key,
                }) if *cleared == companion && *cleared_key == key_col => {}
                _ => return None,
            }
        }
    }
    Some(())
}

//#region reduce-typed-state.probe-upsert
/// Copy remapped fields from a probed source row into the output slot.
#[allow(clippy::too_many_arguments)]
fn single_struct_map_upsert_from_probe<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    out_slot: u32,
    out_key: u32,
    probe: &StructMapSlot<I>,
    probe_row: u32,
    probe_field_idxs: &[u8],
    out_field_idxs: &[u8],
    cx: &mut KeyCx<'_, I, S>,
) -> ErrorCode {
    if out_key == EMPTY_KEY || out_key == TOMBSTONE {
        return ErrorCode::Ok;
    }

    let out = match state_init::bind_struct_map_in::<I>(state, out_slot) {
        Ok(out) => out,
        Err(err) => return err,
    };
    for (&source, &destination) in probe_field_idxs.iter().zip(out_field_idxs) {
        if source >= probe.num_fields || destination >= out.num_fields {
            return ErrorCode::InvalidProgram;
        }
        let source_type = probe.field_type(state, source);
        if source_type != out.field_type(state, destination) || is_arena_field_type(source_type) {
            return ErrorCode::InvalidProgram;
        }
    }
    let target = match out.plan_upsert(state, out_key, cx) {
        Ok(plan) => RowTarget::of(plan),
        Err(error) => return error,
    };

    let out_row = out.row_off(target.pos());
    let meta = slot_meta_base(out_slot);

    let prior = rec
        .watch
        .row_prior(state, out_slot, &out.rows(), target.held(), cx.strings);
    let ranges = || {
        CaptureRanges::new()
            .push((out.size_off, if target.is_new() { 4 } else { 0 }))
            .marks(meta)
            .writes(&target.writes())
            .push((out_row, out.row_size))
    };
    let capture = match undo.begin_capture(state, ranges) {
        Ok(capture) => capture,
        Err(error) => return error,
    };
    if let RowTarget::New(plan) = &target
        && let Err(error) = out.apply_upsert(state, out_key, plan, cx)
    {
        undo.finish_capture(delta_mode, state, capture);
        return error;
    }

    out.clear_bitset(state, out_row);

    for (i, &probe_fi) in probe_field_idxs.iter().enumerate() {
        let out_fi = out_field_idxs[i];
        let out_ft = out.field_type(state, out_fi);
        let fsize = struct_field_size(out_ft);
        let src_off = probe_row + probe.field_offset(state, probe_fi);
        let dst_off = out_row + out.field_offset(state, out_fi);

        StructMapSlot::set_field_bit(state, out_row, out_fi);
        bytes::copy_within(state, src_off, dst_off, fsize);
    }

    mark_meta(
        state,
        meta,
        if target.is_new() {
            ChangeFlag::INSERTED
        } else {
            ChangeFlag::UPDATED
        },
    );
    undo.finish_capture(delta_mode, state, capture);
    rec.feed
        .record_slot(out_slot, Key::one(out_key), target.change());
    rec.watch
        .record(state, out_slot, Key::one(out_key), target.kind(), prior);
    ErrorCode::Ok
}
//#endregion reduce-typed-state.probe-upsert

/// Validate scalar source geometry without writing or allocating: each value
/// cell, and each validity bitmap the batch carries for a value column, covers
/// the element. Arena-backed logical scalars must enter through CSR operands,
/// never through scalar cells.
#[allow(clippy::too_many_arguments)]
fn validate_scalar_fields(
    state: &[u8],
    descriptor_off: u32,
    num_fields: u8,
    val_cols: &[u32],
    field_idxs: &[u8],
    cols: &[&[u8]],
    valid: &[ColumnValidity<'_>],
    element_idx: u32,
) -> Result<(), ErrorCode> {
    let pairs = val_cols.iter().zip(field_idxs).zip(valid);
    for ((&col_idx, &field_idx), &valid) in pairs {
        if field_idx >= num_fields {
            return Err(ErrorCode::InvalidProgram);
        }
        let field_type =
            StructFieldType::from_u8(state[(descriptor_off + u32::from(field_idx)) as usize])
                .ok_or(ErrorCode::InvalidState)?;
        if is_arena_field_type(field_type) {
            return Err(ErrorCode::InvalidProgram);
        }
        let width = if field_type == StructFieldType::Bool {
            4
        } else {
            struct_field_size(field_type)
        };
        let end = element_idx
            .checked_add(1)
            .and_then(|n| n.checked_mul(width))
            .ok_or(ErrorCode::ColumnUnderrun)?;
        if cols
            .get(col_idx as usize)
            .is_none_or(|col| end as usize > col.len())
        {
            return Err(ErrorCode::ColumnUnderrun);
        }
        if !valid.covers(element_idx) {
            return Err(ErrorCode::ColumnUnderrun);
        }
    }
    Ok(())
}

/// Write a validated struct-list row's scalar fields at `row_off`: zeroes the
/// full `row_size` bytes first so unset fields and alignment padding are
/// deterministic zeros, then sets each valid provided field's bit and cell.
/// Caller must have validated every operand with [`validate_scalar_fields`].
#[allow(clippy::too_many_arguments)]
fn write_struct_list_row(
    state: &mut [u8],
    descriptor_off: u32,
    num_fields: u8,
    row_off: u32,
    row_size: u32,
    val_cols: &[u32],
    field_idxs: &[u8],
    cols: &[&[u8]],
    valid: &[ColumnValidity<'_>],
    element_idx: u32,
) {
    bytes::zero(state, row_off, row_size);

    for vi in 0..val_cols.len() {
        let field_idx = field_idxs[vi];
        let field_type_byte = state[(descriptor_off + u32::from(field_idx)) as usize];
        let Some(field_type) = StructFieldType::from_u8(field_type_byte) else {
            columine_types::die!(
                "invariant: ordered-list descriptor contains an invalid field type"
            );
        };
        if !valid[vi].holds(element_idx) {
            continue;
        }
        let f_offset = row_off + {
            let descriptor =
                &state[descriptor_off as usize..(descriptor_off + u32::from(num_fields)) as usize];
            state_init::struct_field_offset(num_fields, descriptor, field_idx)
        };
        state[(row_off + u32::from(field_idx) / 8) as usize] |= 1 << (field_idx % 8);

        match field_type {
            StructFieldType::UInt32 | StructFieldType::String => {
                bytes::write_u32(
                    state,
                    f_offset,
                    bytes::read_u32(cols[val_cols[vi] as usize], element_idx * 4),
                );
            }
            StructFieldType::Int64 | StructFieldType::Float64 => {
                let v = bytes::read_u64(cols[val_cols[vi] as usize], element_idx * 8);
                bytes::write_u64(state, f_offset, v);
            }
            StructFieldType::Bool => {
                let v = bytes::read_u32(cols[val_cols[vi] as usize], element_idx * 4);
                state[f_offset as usize] = u8::from(v != 0);
            }
            StructFieldType::ArrayU32
            | StructFieldType::ArrayI64
            | StructFieldType::ArrayF64
            | StructFieldType::ArrayString
            | StructFieldType::ArrayBool
            | StructFieldType::Vo => {
                columine_types::die!("invariant: validate_scalar_fields refused arena field types");
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
struct ArenaWrite {
    field_idx: u8,
    field_offset: u32,
    values_col: u32,
    source_offset: u32,
    byte_len: u32,
    len: u32,
    arena_offset: u32,
}

/// An instruction's array operands, admitted once before any row: each names
/// an arena field of the slot, and no field twice. Otherwise `InvalidProgram`.
fn validate_array_operands(
    state: &[u8],
    rows: &StructRows,
    fields: &[ArrayField],
) -> Result<(), ErrorCode> {
    for (index, field) in fields.iter().enumerate() {
        if field.field_idx >= rows.num_fields
            || !is_arena_field_type(rows.field_type(state, field.field_idx))
            || fields[..index]
                .iter()
                .any(|prior| prior.field_idx == field.field_idx)
        {
            return Err(ErrorCode::InvalidProgram);
        }
    }
    Ok(())
}
/// The arena of a struct-map slot, `None` when it has none. When the write
/// replaces the existing row at `held`, each arena reference that row stores
/// is checked against the arena first: a reference outside it is
/// `InvalidState` before any byte moves.
fn bind_row_arena(
    state: &[u8],
    rows: &StructRows,
    held: Option<u32>,
) -> Result<Option<ArenaRegion>, ErrorCode> {
    if rows.arena_header_off == 0 {
        return Ok(None);
    }
    let arena = ArenaRegion::bind(state, rows.arena_header_off)?;
    if let Some(pos) = held {
        let row = rows.row_off(pos);
        let mut offset = rows.bitset_bytes;
        for field_idx in 0..rows.num_fields {
            let kind = rows.field_type(state, field_idx);
            if is_arena_field_type(kind) && StructMapSlot::is_field_set(state, row, field_idx) {
                arena.bytes(
                    state,
                    bytes::read_u32(state, row + offset),
                    bytes::read_u32(state, row + offset + 4),
                    arena_elem_size(kind),
                )?;
            }
            offset += struct_field_size(kind);
        }
    }
    Ok(Some(arena))
}

/// The arena appends of one row's array operands, planned against the arena
/// before any byte moves. Both struct-map kinds write through it.
struct ArenaWrites {
    arena: ArenaRegion,
    fields: [ArenaWrite; MAX_STRUCT_ARRAY_OPERANDS],
    len: usize,
    used: u32,
}

impl ArenaWrites {
    /// Plan each array operand's CSR cell at `element_idx` into `arena`. A
    /// field past the descriptor or of a scalar kind is
    /// `InvalidProgram`; a malformed cell is `ColumnUnderrun` or
    /// `InvalidCellValue`; appends past the arena's capacity are
    /// `ArenaOverflow`.
    fn prepare(
        state: &[u8],
        rows: &StructRows,
        arena: ArenaRegion,
        cols: &[&[u8]],
        element_idx: u32,
        fields: &[ArrayField],
    ) -> Result<Self, ErrorCode> {
        if fields.len() > MAX_STRUCT_ARRAY_OPERANDS {
            return Err(ErrorCode::InvalidProgram);
        }
        let mut plan = Self {
            arena,
            fields: [ArenaWrite::default(); MAX_STRUCT_ARRAY_OPERANDS],
            len: fields.len(),
            used: arena.used,
        };
        for (write, field) in plan.fields.iter_mut().zip(fields) {
            if field.field_idx >= rows.num_fields {
                return Err(ErrorCode::InvalidProgram);
            }
            let field_type = StructFieldType::from_u8(rows.field_type_byte(state, field.field_idx))
                .ok_or(ErrorCode::InvalidState)?;
            if !is_arena_field_type(field_type) {
                return Err(ErrorCode::InvalidProgram);
            }
            let elem_size = arena_elem_size(field_type);
            let offsets = cols
                .get(field.offsets_col as usize)
                .ok_or(ErrorCode::ColumnUnderrun)?;
            let offset_pos = element_idx
                .checked_mul(4)
                .ok_or(ErrorCode::ColumnUnderrun)?;
            let offset_end = offset_pos.checked_add(8).ok_or(ErrorCode::ColumnUnderrun)?;
            let pair = offsets
                .get(offset_pos as usize..offset_end as usize)
                .ok_or(ErrorCode::ColumnUnderrun)?;
            let start = bytes::read_u32(pair, 0);
            let end = bytes::read_u32(pair, 4);
            let len = end.checked_sub(start).ok_or(ErrorCode::InvalidCellValue)?;
            let source_offset = start
                .checked_mul(elem_size)
                .ok_or(ErrorCode::InvalidCellValue)?;
            let source_end = end
                .checked_mul(elem_size)
                .ok_or(ErrorCode::InvalidCellValue)?;
            let byte_len = source_end - source_offset;
            let values = cols
                .get(field.values_col as usize)
                .ok_or(ErrorCode::ColumnUnderrun)?;
            if source_end as usize > values.len() {
                return Err(ErrorCode::ColumnUnderrun);
            }
            let next_used = plan
                .used
                .checked_add(byte_len)
                .ok_or(ErrorCode::ArenaOverflow)?;
            if next_used > arena.capacity {
                return Err(ErrorCode::ArenaOverflow);
            }
            *write = ArenaWrite {
                field_idx: field.field_idx,
                field_offset: rows.field_offset(state, field.field_idx),
                values_col: field.values_col,
                source_offset,
                byte_len,
                len,
                arena_offset: plan.used,
            };
            plan.used = next_used;
        }
        Ok(plan)
    }

    /// The bytes the appends change: the arena's used word and the appended
    /// range, which a writer's capture holds beside the row.
    fn ranges(&self) -> [(u32, u32); 2] {
        [
            (self.arena.header + 4, 4),
            (
                self.arena.data + self.arena.used,
                self.used - self.arena.used,
            ),
        ]
    }

    /// Point each planned field of row `pos` at its append and copy the cell's
    /// bytes there. Unjournaled: the caller captured [`Self::ranges`].
    fn write(&self, state: &mut [u8], rows: &StructRows, pos: u32, cols: &[&[u8]]) {
        let arena = self.arena;
        let row = rows.row_off(pos);
        for field in &self.fields[..self.len] {
            StructMapSlot::set_field_bit(state, row, field.field_idx);
            bytes::write_u32(state, row + field.field_offset, field.arena_offset);
            bytes::write_u32(state, row + field.field_offset + 4, field.len);
            bytes::copy(
                state,
                arena.data + field.arena_offset,
                cols[field.values_col as usize],
                field.source_offset,
                field.byte_len,
            );
        }
        bytes::write_u32(state, arena.header + 4, self.used);
    }
}

/// Both batch and nested execution apply the same row replacement and arena journal.
/// `NEEDS_GROWTH` names `slot_idx`; the calling VM records it.
#[allow(clippy::too_many_arguments)]
fn upsert_struct_map_row<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    smap: &StructMapSlot<I>,
    slot_idx: u32,
    key: u32,
    val_cols: &[u32],
    field_idxs: &[u8],
    array_fields: &[ArrayField],
    cols: &[&[u8]],
    valid: &[ColumnValidity<'_>],
    element_idx: u32,
    cx: &mut KeyCx<'_, I, S>,
) -> u32 {
    if key == EMPTY_KEY || key == TOMBSTONE {
        return OK;
    }
    let row = match PreparedRow::prepare(
        state,
        *smap,
        slot_idx,
        key,
        val_cols,
        field_idxs,
        cols,
        valid,
        element_idx,
        cx,
    ) {
        Ok(row) => row,
        Err(ErrorCode::CapacityExceeded) => return NEEDS_GROWTH,
        Err(error) => return error as u32,
    };
    let arrays = if array_fields.is_empty() {
        None
    } else {
        let planned = row
            .arena
            .ok_or(ErrorCode::InvalidProgram)
            .and_then(|arena| {
                ArenaWrites::prepare(
                    state,
                    &row.map.rows(),
                    arena,
                    row.cols,
                    row.element_idx,
                    array_fields,
                )
            });
        match planned {
            Ok(plan) => Some(plan),
            Err(error) => return error as u32,
        }
    };
    match row.apply(undo, rec, delta_mode, state, arrays.as_ref(), cx) {
        Ok(()) => OK,
        Err(error) => error as u32,
    }
}

fn counts_error(error: crate::counts_fold::CountsFoldError) -> ErrorCode {
    use crate::counts_fold::CountsFoldError;
    match error {
        CountsFoldError::InvalidProgram => ErrorCode::InvalidProgram,
        CountsFoldError::ColumnUnderrun => ErrorCode::ColumnUnderrun,
        CountsFoldError::InvalidCellValue => ErrorCode::InvalidCellValue,
        CountsFoldError::FrameMismatch => ErrorCode::InvalidState,
        CountsFoldError::MetadataConflict => ErrorCode::MetadataConflict,
        CountsFoldError::CountOverflow => ErrorCode::CountOverflow,
    }
}

/// Apply one physically planned fold. Schema-role certification belongs to
/// the admitted program; this mutation owns its exact physical journal.
/// `NEEDS_GROWTH` names `op.slot`; the calling VM records it. An element at
/// or before a removal of its key in the batch (`cuts`, at log position
/// `row`) folds nothing.
#[allow(clippy::too_many_arguments)]
fn fold_counts_row<I: KeyIndex, S: InternBytes + ?Sized>(
    undo: &mut UndoState,
    rec: &mut Recorders,
    delta_mode: bool,
    state: &mut [u8],
    op: &crate::counts_fold::CountsFoldOp<'_>,
    cols: &[&[u8]],
    element: u32,
    row: u32,
    cuts: SlotCuts<'_>,
    cx: &mut KeyCx<'_, I, S>,
) -> u32 {
    use crate::counts_fold::{CountsFoldTarget, MAX_COUNTS_HISTOGRAMS, MAX_COUNTS_MASKS};
    let map = match state_init::bind_struct_map_in::<I>(state, op.slot) {
        Ok(map) => map,
        Err(error) => return error as u32,
    };
    if op.field_idx >= map.num_fields || map.field_type(state, op.field_idx) != StructFieldType::Vo
    {
        return INVALID_PROGRAM;
    }
    let key = match op.read_key(cols, element) {
        Ok(key) => key,
        Err(error) => return counts_error(error) as u32,
    };
    if key == EMPTY_KEY || key == TOMBSTONE || cuts.covers(CutKey::Unary(key), row) {
        return OK;
    }
    let sample = match op.read_sample(cols, element) {
        Ok(sample) => sample,
        Err(error) => return counts_error(error) as u32,
    };
    let target = match map.plan_upsert(state, key, cx) {
        Ok(plan) => RowTarget::of(plan),
        Err(ErrorCode::CapacityExceeded) => return NEEDS_GROWTH,
        Err(error) => return error as u32,
    };
    let stored = if target.is_new() {
        None
    } else {
        match map.arena_field(state, target.pos(), op.field_idx) {
            Ok(frame) => frame,
            Err(error) => return error as u32,
        }
    };
    let plan = match op.prepare(stored, &sample) {
        Ok(plan) => plan,
        Err(error) => return counts_error(error) as u32,
    };
    let arena = match ArenaRegion::bind(state, map.arena_header_off) {
        Ok(arena) => arena,
        Err(error) => return error as u32,
    };
    let row = map.row_off(target.pos());
    let cell = row + map.field_offset(state, op.field_idx);
    let (frame_offset, frame_len, next_used) = match plan.target() {
        CountsFoldTarget::Insert => {
            let Ok(len) = u32::try_from(sample.init().len()) else {
                return ErrorCode::InvalidCellValue as u32;
            };
            // The arena, not the rows, lacks room: growth_of names it so.
            let Some(next_used) = arena.used.checked_add(len) else {
                return ErrorCode::ArenaOverflow as u32;
            };
            if next_used > arena.capacity {
                return ErrorCode::ArenaOverflow as u32;
            }
            (arena.data + arena.used, len, next_used)
        }
        CountsFoldTarget::Stored => (
            arena.data + bytes::read_u32(state, cell),
            bytes::read_u32(state, cell + 4),
            arena.used,
        ),
    };
    // An insert names the size cell, its index writes, the row, the arena
    // used word and the frame; a stored fold names its frame's ranges. Both
    // then name the slot's mark ranges.
    const MAX_RANGES: usize = {
        let stored = 3 + MAX_COUNTS_HISTOGRAMS + MAX_COUNTS_MASKS;
        let insert = 6 + INDEX_WRITES_MAX;
        if stored > insert { stored } else { insert }
    };
    let meta = slot_meta_base(op.slot);
    let prior = rec
        .watch
        .row_prior(state, op.slot, &map.rows(), target.held(), cx.strings);
    let capture = match undo.begin_capture(state, || {
        // Entries past the change flag stay empty; an empty range plans nothing.
        let mut ranges = [(0, 0); MAX_RANGES];
        let range_count = match plan.target() {
            CountsFoldTarget::Insert => {
                ranges[0] = (
                    meta + SlotMetaOffset::SIZE,
                    if target.is_new() { 4 } else { 0 },
                );
                let mut len = 1;
                for &range in target.writes().as_slice() {
                    ranges[len] = range;
                    len += 1;
                }
                ranges[len] = (row, map.row_size);
                ranges[len + 1] = (arena.header + 4, 4);
                ranges[len + 2] = (frame_offset, frame_len);
                len + 3
            }
            CountsFoldTarget::Stored => op.journal_ranges(&plan, frame_offset, &mut ranges),
        };
        let [flag, seq] = mark_ranges(meta);
        ranges[range_count] = flag;
        ranges[range_count + 1] = seq;
        ranges
    }) {
        Ok(capture) => capture,
        Err(error) => return error as u32,
    };
    if plan.target() == CountsFoldTarget::Insert {
        if let RowTarget::New(new) = &target {
            if let Err(error) = map.apply_upsert(state, key, new, cx) {
                undo.finish_capture(delta_mode, state, capture);
                return error as u32;
            }
            map.clear_bitset(state, row);
        }
        StructMapSlot::set_field_bit(state, row, op.field_idx);
        bytes::write_u32(state, cell, arena.used);
        bytes::write_u32(state, cell + 4, frame_len);
        bytes::copy(state, frame_offset, sample.init(), 0, frame_len);
        bytes::write_u32(state, arena.header + 4, next_used);
    }
    op.apply(
        &plan,
        &mut state[frame_offset as usize..(frame_offset + frame_len) as usize],
    );
    mark_meta(
        state,
        meta,
        if target.is_new() {
            ChangeFlag::INSERTED
        } else {
            ChangeFlag::UPDATED
        },
    );
    undo.finish_capture(delta_mode, state, capture);
    rec.feed
        .record_slot(op.slot, Key::one(key), target.change());
    rec.watch
        .record(state, op.slot, Key::one(key), target.kind(), prior);
    OK
}

// =============================================================================
// Aggregate execution
// =============================================================================

/// Reduce the aggregate value, capturing only its actual value lane and flag.
/// The adjacent allocated count lane remains byte-identical.
#[allow(clippy::too_many_arguments)]
fn exec_agg_f64(
    undo: &mut UndoState,
    delta_mode: bool,
    state: &mut [u8],
    slot: u32,
    kind: AggKind,
    vals: &[f64],
    type_mask: Option<TypeMask<'_>>,
    pred_col: Option<&[u32]>,
    watch: &mut WatchLog,
) -> ErrorCode {
    let meta = SlotMetaView::read(state, slot);
    let old_val = bytes::read_f64(state, meta.offset);
    let new_val = aggregates::reduce_col_f64(kind, vals, old_val, type_mask, pred_col);
    #[allow(clippy::float_cmp)]
    if new_val != old_val {
        let prior = watch
            .watches(slot)
            .then(|| Prior::value_cell(state, meta.offset));
        let ranges = || {
            let [flag, seq] = mark_ranges(meta.meta_base);
            [(meta.offset, 8), flag, seq]
        };
        let capture = match undo.begin_capture(state, ranges) {
            Ok(capture) => capture,
            Err(error) => return error,
        };
        bytes::write_f64(state, meta.offset, new_val);
        meta.mark(state, ChangeFlag::SIZE_CHANGED);
        undo.finish_capture(delta_mode, state, capture);
        if let Some(prior) = prior {
            watch.record(state, slot, Key::one(0), ChangeFlag::SIZE_CHANGED, prior);
        }
    }
    ErrorCode::Ok
}

/// Execute an aggregate on i64 slots. A sum whose running total leaves `i64`
/// refuses with `SumOverflow` before it writes the slot.
#[allow(clippy::too_many_arguments)]
fn exec_agg_i64(
    undo: &mut UndoState,
    delta_mode: bool,
    state: &mut [u8],
    slot: u32,
    kind: AggKind,
    vals: &[i64],
    type_mask: Option<TypeMask<'_>>,
    watch: &mut WatchLog,
) -> ErrorCode {
    let meta = SlotMetaView::read(state, slot);
    let old_val = bytes::read_i64(state, meta.offset);
    let Some(new_val) = aggregates::reduce_col_i64(kind, vals, old_val, type_mask) else {
        return ErrorCode::SumOverflow;
    };
    if new_val != old_val {
        let prior = watch
            .watches(slot)
            .then(|| Prior::value_cell(state, meta.offset));
        let ranges = || {
            let [flag, seq] = mark_ranges(meta.meta_base);
            [(meta.offset, 8), flag, seq]
        };
        let capture = match undo.begin_capture(state, ranges) {
            Ok(capture) => capture,
            Err(error) => return error,
        };
        bytes::write_i64(state, meta.offset, new_val);
        meta.mark(state, ChangeFlag::SIZE_CHANGED);
        undo.finish_capture(delta_mode, state, capture);
        if let Some(prior) = prior {
            watch.record(state, slot, Key::one(0), ChangeFlag::SIZE_CHANGED, prior);
        }
    }
    ErrorCode::Ok
}

/// Bump a COUNT slot.
fn exec_agg_count(
    undo: &mut UndoState,
    delta_mode: bool,
    state: &mut [u8],
    slot: u32,
    matched: u64,
    watch: &mut WatchLog,
) -> ErrorCode {
    let meta = SlotMetaView::read(state, slot);
    if matched == 0 {
        return ErrorCode::Ok;
    }
    let previous = bytes::read_u64(state, meta.offset);
    let Some(next) = previous.checked_add(matched) else {
        return ErrorCode::CountOverflow;
    };
    let prior = watch
        .watches(slot)
        .then(|| Prior::value_cell(state, meta.offset));
    let ranges = || {
        let [flag, seq] = mark_ranges(meta.meta_base);
        [(meta.offset, 8), flag, seq]
    };
    let capture = match undo.begin_capture(state, ranges) {
        Ok(capture) => capture,
        Err(error) => return error,
    };
    bytes::write_u64(state, meta.offset, next);
    meta.mark(state, ChangeFlag::SIZE_CHANGED);
    undo.finish_capture(delta_mode, state, capture);
    if let Some(prior) = prior {
        watch.record(state, slot, Key::one(0), ChangeFlag::SIZE_CHANGED, prior);
    }
    ErrorCode::Ok
}

/// Select a scalar latest value without writes, then capture and publish its
/// actual value width, timestamp and change flag once.
#[allow(clippy::too_many_arguments)]
fn exec_scalar_latest(
    undo: &mut UndoState,
    delta_mode: bool,
    state: &mut [u8],
    slot: u32,
    val_col: &[u8],
    cmp_vals: &[f64],
    batch_len: u32,
    type_mask: Option<(&[u32], u32)>,
    watch: &mut WatchLog,
) -> ErrorCode {
    let meta = SlotMetaView::read(state, slot);
    let data = meta.offset;
    let scalar_type = meta.agg_type_byte(state);
    let Some(kind) = AggType::from_u8(scalar_type) else {
        return ErrorCode::InvalidProgram;
    };
    if meta.slot_type() != SlotType::Scalar
        || !matches!(
            kind,
            AggType::ScalarU32 | AggType::ScalarF64 | AggType::ScalarI64
        )
    {
        return ErrorCode::InvalidProgram;
    }
    // Every arm indexes val/cmp/type data with row indices up to batch_len;
    // a column that cannot cover the batch is a malformed batch, refused
    // here rather than a panic mid-loop.
    if cmp_vals.len() < batch_len as usize {
        return ErrorCode::ColumnUnderrun;
    }
    if let Some((td, _)) = type_mask
        && td.len() < batch_len as usize
    {
        return ErrorCode::ColumnUnderrun;
    }
    let mut latest = bytes::read_f64(state, data + 8);
    let mut selected = None;
    let matches = |i: usize| type_mask.is_none_or(|(td, id)| td[i] == id);
    match kind {
        AggType::ScalarU32 => {
            let Some(vals) = col_u32_exact(val_col, batch_len) else {
                return ErrorCode::ColumnUnderrun;
            };
            // A scalar cell stores a value: every u32, 0xffffffff included, is
            // stored on a matching row. A reader decodes wrapped absence from
            // the field's declared wrapper, not the kernel.
            for i in 0..batch_len as usize {
                if matches(i) && cmp_vals[i] > latest {
                    latest = cmp_vals[i];
                    selected = Some(u64::from(vals[i]));
                }
            }
        }
        AggType::ScalarF64 => {
            let Some(vals) = col_f64_exact(val_col, batch_len) else {
                return ErrorCode::ColumnUnderrun;
            };
            for i in 0..batch_len as usize {
                if matches(i) && cmp_vals[i] > latest {
                    latest = cmp_vals[i];
                    selected = Some(vals[i].to_bits());
                }
            }
        }
        AggType::ScalarI64 => {
            let Some(vals) = col_i64_exact(val_col, batch_len) else {
                return ErrorCode::ColumnUnderrun;
            };
            for i in 0..batch_len as usize {
                if matches(i) && cmp_vals[i] > latest {
                    latest = cmp_vals[i];
                    selected = Some(u64::from_le_bytes(vals[i].to_le_bytes()));
                }
            }
        }
        _ => return ErrorCode::InvalidProgram,
    }
    let Some(value) = selected else {
        return ErrorCode::Ok;
    };
    let width = if kind == AggType::ScalarU32 { 4 } else { 8 };
    let prior = watch.watches(slot).then(|| scalar_prior(state, data));
    let ranges = || {
        let [flag, seq] = mark_ranges(meta.meta_base);
        [(data, width), (data + 8, 8), flag, seq]
    };
    let capture = match undo.begin_capture(state, ranges) {
        Ok(capture) => capture,
        Err(error) => return error,
    };
    let encoded = value.to_le_bytes();
    state[data as usize..(data + width) as usize].copy_from_slice(&encoded[..width as usize]);
    bytes::write_f64(state, data + 8, latest);
    meta.mark(state, ChangeFlag::UPDATED);
    undo.finish_capture(delta_mode, state, capture);
    if let Some(prior) = prior {
        let kind = if matches!(prior, Prior::Absent) {
            ChangeFlag::INSERTED
        } else {
            ChangeFlag::UPDATED
        };
        watch.record(state, slot, Key::one(0), kind, prior);
    }
    ErrorCode::Ok
}

// =============================================================================
// Block-based execution tables
// =============================================================================

pub(crate) const fn is_aggregate_op(op: Opcode) -> bool {
    matches!(
        op,
        Opcode::BatchAggSum
            | Opcode::BatchAggCount
            | Opcode::BatchAggMin
            | Opcode::BatchAggMax
            | Opcode::BatchAggSumIf
            | Opcode::BatchAggCountIf
            | Opcode::BatchAggMinIf
            | Opcode::BatchAggMaxIf
            | Opcode::BatchScalarLatest
            | Opcode::BatchAggSumI64
            | Opcode::BatchAggMinI64
            | Opcode::BatchAggMaxI64
    )
}

/// Length of the body instruction at `pc` (opcode included). `None` for an
/// opcode with no body layout, or operands short of their layout.
pub(crate) fn body_op_len(code: &[u8], pc: usize) -> Option<usize> {
    let op = Opcode::from_u8(*code.get(pc)?)?;
    let mut operands = Operands::at(code, pc.checked_add(1)?);
    walk_operands(op, &mut operands, &mut Skip)?;
    operands.pos().checked_sub(pc)
}

/// Whether `slot` is a scalar a `BATCH_SCALAR_LATEST` can fold into: the
/// state check a FOR_EACH body plan leaves to its caller.
fn is_scalar_latest_slot(state: &[u8], slot: u32) -> bool {
    if slot >= state_num_slots(state) {
        return false;
    }
    let meta = SlotMetaView::read(state, slot);
    meta.slot_type() == SlotType::Scalar
        && matches!(
            AggType::from_u8(meta.agg_type_byte(state)),
            Some(AggType::ScalarU32 | AggType::ScalarF64 | AggType::ScalarI64)
        )
}

// =============================================================================
// VM dispatch
// =============================================================================

const OK: u32 = ErrorCode::Ok as u32;
const INVALID_STATE: u32 = ErrorCode::InvalidState as u32;
const INVALID_PROGRAM: u32 = ErrorCode::InvalidProgram as u32;
const NEEDS_GROWTH: u32 = ErrorCode::NeedsGrowth as u32;
const OUT_OF_MEMORY: u32 = ErrorCode::OutOfMemory as u32;

/// The [`HashIndex`] VM's batch entry points: its key lanes are `u32`s, so
/// no resolver is passed.
impl Vm {
    /// Execute one batch using the VM's normal mutation lane, over a batch
    /// with no live derived columns (`row_exprs`) and no null cell.
    pub fn execute_batch(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        batch_len: u32,
    ) -> u32 {
        self.execute_batch_in(
            state,
            program,
            cols,
            Validity::ALL_VALID,
            batch_len,
            &NoStrings,
        )
    }

    /// Execute one batch using the VM's delta mutation lane, over a batch
    /// with no live derived columns (`row_exprs`) and no null cell.
    pub fn execute_batch_delta(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        batch_len: u32,
    ) -> u32 {
        self.execute_batch_delta_in(
            state,
            program,
            cols,
            Validity::ALL_VALID,
            batch_len,
            &NoStrings,
        )
    }

    /// Execute one batch with no null cell using the VM's normal mutation lane;
    /// the conditional per-element opcodes read `live` columns at their row,
    /// against the state the rows before it left.
    pub fn execute_batch_live(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        batch_len: u32,
        live: &mut LiveColumns<'_, '_>,
    ) -> u32 {
        self.execute_batch_live_in(
            state,
            program,
            cols,
            Validity::ALL_VALID,
            batch_len,
            live,
            &NoStrings,
        )
    }

    /// [`Self::execute_batch_live`] on the delta mutation lane.
    pub fn execute_batch_delta_live(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        batch_len: u32,
        live: &mut LiveColumns<'_, '_>,
    ) -> u32 {
        self.execute_batch_delta_live_in(
            state,
            program,
            cols,
            Validity::ALL_VALID,
            batch_len,
            live,
            &NoStrings,
        )
    }
}

impl<I: KeyIndex> Vm<I> {
    /// Execute an explicit non-row mutation program without advancing an event clock or running expiry.
    /// RETE relation programs use this entry; event reducers use `execute_batch_in` with their clock binding.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_mutations_in<S: InternBytes + ?Sized>(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        validity: Validity<'_>,
        batch_len: u32,
        live: Option<&mut LiveColumns<'_, '_>>,
        strings: &S,
    ) -> u32 {
        self.execute_impl(
            false, false, state, program, cols, validity, batch_len, live, strings,
        )
    }

    /// The paired-recording counterpart of [`Self::execute_mutations_in`], without advancing an event clock.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_mutations_delta_in<S: InternBytes + ?Sized>(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        validity: Validity<'_>,
        batch_len: u32,
        live: Option<&mut LiveColumns<'_, '_>>,
        strings: &S,
    ) -> u32 {
        self.execute_impl(
            true, false, state, program, cols, validity, batch_len, live, strings,
        )
    }

    /// [`Vm::execute_batch`] for key-index family `I`, resolving interned key
    /// lanes through `strings`.
    pub fn execute_batch_in<S: InternBytes + ?Sized>(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        validity: Validity<'_>,
        batch_len: u32,
        strings: &S,
    ) -> u32 {
        self.execute_impl(
            false, true, state, program, cols, validity, batch_len, None, strings,
        )
    }

    /// [`Vm::execute_batch_delta`] for key-index family `I`.
    pub fn execute_batch_delta_in<S: InternBytes + ?Sized>(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        validity: Validity<'_>,
        batch_len: u32,
        strings: &S,
    ) -> u32 {
        self.execute_impl(
            true, true, state, program, cols, validity, batch_len, None, strings,
        )
    }

    /// [`Vm::execute_batch_live`] for key-index family `I`.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_batch_live_in<S: InternBytes + ?Sized>(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        validity: Validity<'_>,
        batch_len: u32,
        live: &mut LiveColumns<'_, '_>,
        strings: &S,
    ) -> u32 {
        self.execute_impl(
            false,
            true,
            state,
            program,
            cols,
            validity,
            batch_len,
            Some(live),
            strings,
        )
    }

    /// [`Vm::execute_batch_delta_live`] for key-index family `I`.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_batch_delta_live_in<S: InternBytes + ?Sized>(
        &mut self,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        validity: Validity<'_>,
        batch_len: u32,
        live: &mut LiveColumns<'_, '_>,
        strings: &S,
    ) -> u32 {
        self.execute_impl(
            true,
            true,
            state,
            program,
            cols,
            validity,
            batch_len,
            Some(live),
            strings,
        )
    }
    fn clear_evicted_buffers(&mut self, delta: bool, state: &mut [u8]) -> Result<(), ErrorCode> {
        for slot in 0..state_num_slots(state) {
            let meta = SlotMetaView::read(state, slot);
            if !meta.has_ttl() || !meta.has_evict_trigger() || meta.evicted_count(state) == 0 {
                continue;
            }
            let capture = self.undo.begin_capture(state, || {
                [(meta.meta_base + SlotMetaOffset::EVICTED_COUNT, 4)]
            })?;
            meta.set_evicted_count(state, 0);
            self.undo.finish_capture(delta, state, capture);
        }
        Ok(())
    }
    /// Evict expired entries on the selected lane. A delta operation retains
    /// complete paired physical redo; an undo-only operation does not.
    pub fn evict_all_expired(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        now: f64,
    ) -> Result<u32, ErrorCode> {
        if state.len() < columine_types::types::STATE_HEADER_SIZE as usize
            || bytes::read_u32(state, 0) != I::STATE_MAGIC
            || state[StateHeaderOffset::FORMAT_VERSION as usize] != I::FORMAT_VERSION
        {
            return Err(ErrorCode::InvalidState);
        }
        // The image is the host's, as at batch entry: check its layout
        // before eviction trusts the slot metadata it reads.
        state_init::validate_layout::<I>(state)?;
        let slots = state_num_slots(state);
        if (0..slots).any(|slot| {
            SlotMetaView::read(state, slot)
                .type_flags
                .integer_deadline()
        }) {
            return Err(ErrorCode::InvalidCellValue);
        }
        self.change_flag_boundary(delta_mode, state, |vm, state| {
            vm.clear_evicted_buffers(delta_mode, state)?;
            let mut total = 0u32;
            for slot in 0..slots {
                let meta = SlotMetaView::read(state, slot);
                if meta.has_ttl() {
                    total = total
                        .checked_add(evict_expired(
                            delta_mode,
                            &mut vm.undo,
                            &mut vm.rec,
                            &mut vm.bitmap_env,
                            state,
                            &meta,
                            now,
                        )?)
                        .ok_or(ErrorCode::InvalidState)?;
                }
            }
            Ok(total)
        })?
    }

    /// Execute the core batch implementation for normal or delta mode, with
    /// the family's scratch lent to the batch's key-index calls.
    #[allow(clippy::too_many_arguments)]
    fn execute_impl<S: InternBytes + ?Sized>(
        &mut self,
        delta_mode: bool,
        clock_required: bool,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        validity: Validity<'_>,
        batch_len: u32,
        live: Option<&mut LiveColumns<'_, '_>>,
        strings: &S,
    ) -> u32 {
        let mut scratch = core::mem::take(&mut self.keys.index);
        let result = self.execute_checked(
            delta_mode,
            clock_required,
            state,
            program,
            cols,
            validity,
            batch_len,
            live,
            &mut KeyCx::new(strings, &mut scratch),
        );
        self.keys.index = scratch;
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_checked<S: InternBytes + ?Sized>(
        &mut self,
        delta_mode: bool,
        clock_required: bool,
        state: &mut [u8],
        program: &[u8],
        cols: &[&[u8]],
        validity: Validity<'_>,
        batch_len: u32,
        live: Option<&mut LiveColumns<'_, '_>>,
        cx: &mut KeyCx<'_, I, S>,
    ) -> u32 {
        self.needs_growth = None;
        self.sum_overflow = None;
        if state.len() < columine_types::types::STATE_HEADER_SIZE as usize
            || bytes::read_u32(state, 0) != I::STATE_MAGIC
            || state[StateHeaderOffset::FORMAT_VERSION as usize] != I::FORMAT_VERSION
        {
            return INVALID_STATE;
        }
        let Some(sections) = ProgramHeader::sections(program) else {
            return INVALID_PROGRAM;
        };
        if !self
            .accepted_program_magics
            .contains(&sections.header.magic)
        {
            return INVALID_PROGRAM;
        }
        // The image is the host's: check every slot's geometry before any
        // kernel trusts the metadata it reads. Nested outer pointers are
        // checked where a kernel follows one, not walked per batch.
        if let Err(error) = state_init::validate_layout::<I>(state) {
            return error as u32;
        }
        // A FOR_EACH body's plan is drawn from the reduce section: backed
        // here, before any write, so planning a body never allocates.
        if self.element_plan.reserve_for(sections.reduce_code).is_err() {
            return OUT_OF_MEMORY;
        }
        // Companion pairing and removal order are whole-program invariants
        // checked once per program, before any batch of it folds: see
        // validate_guard_pairing and removal_cut::validate_order.
        if self.validated != sections.reduce_code {
            let code = sections.reduce_code;
            if code.contains(&(Opcode::BatchStructMapGuardedUpsertLast as u8))
                && validate_guard_pairing(code).is_none()
            {
                return INVALID_PROGRAM;
            }
            if let Err(error) = removal_cut::validate_order(code) {
                return error as u32;
            }
            if self.validated.try_reserve(code.len()).is_err() {
                return OUT_OF_MEMORY;
            }
            self.row_code.clear();
            self.validated.clear();
            self.validated.extend_from_slice(code);
        }
        match self
            .declarations
            .matches::<I>(sections.init_code, sections.header.num_slots, state)
        {
            Ok(true) => {}
            Ok(false) => return INVALID_PROGRAM,
            Err(error) => return error as u32,
        }
        let temporal = match Temporal::parse(&sections) {
            Ok(table) => table,
            Err(error) => return error as u32,
        };
        if !clock_required && temporal.is_some() {
            return INVALID_PROGRAM;
        }
        if clock_required
            && temporal.is_none()
            && (0..state_num_slots(state)).any(|slot| SlotMetaView::read(state, slot).has_ttl())
        {
            return INVALID_PROGRAM;
        }
        if temporal.is_none() {
            let mut pc = 0;
            while pc < sections.reduce_code.len() {
                if Opcode::from_u8(sections.reduce_code[pc]) == Some(Opcode::StructMapSweep) {
                    return INVALID_PROGRAM;
                }
                let Some(len) = body_op_len(sections.reduce_code, pc) else {
                    return INVALID_PROGRAM;
                };
                pc += len;
            }
        }
        if let Some(table) = temporal {
            if col_i64_exact(col_at(cols, table.clock as usize), batch_len).is_none() {
                return ErrorCode::ColumnUnderrun as u32;
            }
            if self.row_code.is_empty() {
                if self
                    .row_code
                    .try_reserve(sections.reduce_code.len().saturating_mul(4))
                    .is_err()
                {
                    return OUT_OF_MEMORY;
                }
                if crate::element_body::widen_row_body(sections.reduce_code, &mut self.row_code)
                    .is_none()
                {
                    return INVALID_PROGRAM;
                }
            }
            for expiry in table.iter() {
                if state_init::bind_struct_map_in::<I>(state, expiry.slot).is_err() {
                    return INVALID_PROGRAM;
                }
                if expiry.companion != NO_COMPANION {
                    let Ok(meta) = state_init::bind_slot_in::<I>(state, expiry.companion) else {
                        return INVALID_PROGRAM;
                    };
                    if meta.slot_type() != SlotType::HashMap
                        || !meta.has_ttl()
                        || !meta.type_flags.integer_deadline()
                    {
                        return INVALID_PROGRAM;
                    }
                    let owner = SlotMetaView::read(state, expiry.slot);
                    if meta.capacity < owner.capacity.saturating_mul(2) {
                        return self.signal_growth(expiry.companion, ErrorCode::CapacityExceeded);
                    }
                }
            }
        }
        self.change_flag_boundary(delta_mode, state, |vm, state| {
            let mut live = live;
            let mut admission = vm.capacity.admit(
                state,
                sections.reduce_code,
                cols,
                batch_len,
                &vm.bitmap_env,
                cx,
            );
            if admission != Admission::OutOfMemory && temporal.is_some() {
                let writes = vm
                    .capacity
                    .row_change_bound(cols, batch_len)
                    .unwrap_or(usize::MAX);
                if (0..state_num_slots(state)).any(|slot| {
                    let meta = SlotMetaView::read(state, slot);
                    meta.has_ttl()
                        && meta.has_evict_trigger()
                        && (meta.eviction_index_size(state) as usize).saturating_add(writes)
                            > state_init::EVICTED_BUFFER_CAP as usize
                }) {
                    admission = Admission::DryRun;
                }
            }
            if admission == Admission::OutOfMemory {
                return OUT_OF_MEMORY;
            }
            if let Some(table) = temporal {
                let Some(count) = vm.capacity.row_change_bound(cols, batch_len) else {
                    return OUT_OF_MEMORY;
                };
                if let Err(error) = vm
                    .rec
                    .feed
                    .reserve_row_keys(table.iter().map(|expiry| expiry.slot), count)
                {
                    return error as u32;
                }
                // A companion may be updated even when no bytecode instruction addresses it directly.
                for expiry in table
                    .iter()
                    .filter(|expiry| expiry.companion != NO_COMPANION)
                {
                    let meta = SlotMetaView::read(state, expiry.companion);
                    if let Err(error) = vm.reserve_scratch(&Self::call_demand(state, &meta, count))
                    {
                        return error as u32;
                    }
                }
            }
            if admission == Admission::Fits {
                let demand = vm.capacity.scratch;
                if let Err(error) = vm.reserve_scratch(&demand) {
                    return error as u32;
                }
            }
            if admission == Admission::DryRun {
                let result = vm.dry_run(
                    state,
                    sections.reduce_code,
                    BatchColumns {
                        cols,
                        validity,
                        len: batch_len,
                    },
                    live.as_deref_mut(),
                    temporal,
                    cx,
                );
                if result != OK {
                    if result == NEEDS_GROWTH {
                        vm.capacity.counts.refused += 1;
                    }
                    return result;
                }
                vm.capacity.counts.dry_run_fit += 1;
            }
            // Tiers 1 and 2 reserved the batch's working memory; a dry run
            // grew it running the same batch. Execution grows none.
            vm.seal_scratch();
            let batch = BatchColumns {
                cols,
                validity,
                len: batch_len,
            };
            let result = if let Some(table) = temporal {
                vm.execute_temporal(delta_mode, state, table, batch, live, cx)
            } else {
                vm.execute_ops(delta_mode, state, sections.reduce_code, batch, live, cx)
            };
            vm.unseal_scratch();
            debug_assert!(
                result != NEEDS_GROWTH && result != ErrorCode::CapacityExceeded as u32,
                "capacity admission cleared a batch that ran out of capacity: {result}"
            );
            result
        })
        .unwrap_or_else(|error| error as u32)
    }

    /// Tier 3 of capacity admission (`specs/columine/12-capacity-dry-run.md`
    /// §2): run the batch in place under a savepoint of the VM's journal, with
    /// the change feed and the watch log suspended, roll `state` back to that
    /// savepoint and answer what the run answered. Execution is deterministic,
    /// so a batch this run admits runs the same way for real, and one it
    /// refuses has written nothing to `state`. The journal records the bytes
    /// the batch changed; no image is copied. A VM with no window open opens
    /// one for the run. Where no savepoint taken now can be rolled back to
    /// without a copy (an overflowed window, or a batch whose row writes can
    /// outrun the journal's remaining record budget, whose overflow would copy
    /// the image into the shadow and its rollback copy it back) the batch runs
    /// on a copy instead ([`Self::dry_run_on_copy`]), so a dry run copies the
    /// image at most once.
    fn dry_run<S: InternBytes + ?Sized>(
        &mut self,
        state: &mut [u8],
        code: &[u8],
        batch: BatchColumns<'_>,
        live: Option<&mut LiveColumns<'_, '_>>,
        temporal: Option<Temporal<'_>>,
        cx: &mut KeyCx<'_, I, S>,
    ) -> u32 {
        let remaining = if self.undo.enabled {
            UNDO_CAPACITY
                .saturating_sub(self.undo.count())
                .saturating_sub(self.undo.reserved_entries)
        } else {
            UNDO_CAPACITY
        };
        let outruns = self
            .capacity
            .row_change_bound(batch.cols, batch.len)
            .is_none_or(|bound| bound > remaining as usize);
        if self.undo.overflowed || outruns {
            return self.dry_run_on_copy(state, code, batch, live, temporal, cx);
        }
        if let Err(error) = self.undo.keep_marks(state) {
            return error as u32;
        }
        let private = !self.undo.enabled;
        if private && let Err(error) = self.undo_enable(state) {
            return error as u32;
        }
        let savepoint = self.undo.count();
        // A refusal the run's own records meet ends with its rollback: the
        // window keeps the refusal it held before.
        let refused = self.undo.out_of_memory;
        let armed = self.rec.suspend();
        let result = if let Some(table) = temporal {
            self.execute_temporal(false, state, table, batch, live, cx)
        } else {
            self.execute_ops(false, state, code, batch, live, cx)
        };
        self.rec.resume(armed);
        let rolled_back = self.undo.rollback_to(state, savepoint);
        self.undo.restore_marks(state);
        self.undo.out_of_memory = refused;
        if private {
            self.undo_commit();
        }
        match rolled_back {
            Ok(_) => result,
            Err(error) => error as u32,
        }
    }

    /// [`Self::dry_run`] where the journal cannot undo it without a copy: the
    /// batch runs on one copy of `state` with the journal off. The copy takes
    /// the VM's image buffer, or storage of its own while that buffer holds
    /// an overflowed window's shadow. Memory that cannot back the copy refuses
    /// with `OutOfMemory` before any write.
    fn dry_run_on_copy<S: InternBytes + ?Sized>(
        &mut self,
        state: &[u8],
        code: &[u8],
        batch: BatchColumns<'_>,
        live: Option<&mut LiveColumns<'_, '_>>,
        temporal: Option<Temporal<'_>>,
        cx: &mut KeyCx<'_, I, S>,
    ) -> u32 {
        let shadowed = self.undo.overflowed;
        let mut image = if shadowed {
            Vec::new()
        } else {
            core::mem::take(&mut self.undo.image)
        };
        image.clear();
        if image.try_reserve(state.len()).is_err() {
            if !shadowed {
                self.undo.image = image;
            }
            return OUT_OF_MEMORY;
        }
        image.extend_from_slice(state);
        self.undo.image_copies += 1;
        let enabled = core::mem::replace(&mut self.undo.enabled, false);
        let armed = self.rec.suspend();
        let result = if let Some(table) = temporal {
            self.execute_temporal(false, &mut image, table, batch, live, cx)
        } else {
            self.execute_ops(false, &mut image, code, batch, live, cx)
        };
        self.undo.enabled = enabled;
        self.rec.resume(armed);
        if !shadowed {
            self.undo.image = image;
        }
        result
    }

    /// How this VM has admitted batches so far.
    pub fn capacity_counts(&self) -> CapacityCounts {
        self.capacity.counts
    }

    /// Bind the change feed (`change_feed`) to the sources `tracked` names in
    /// the change-plane layout (bit 0 the derived-facts table, bit `s + 1`
    /// slot `s`), with chains for fact indices below `facts` and room for
    /// `cap` entries per pass. Run once per program; the only allocation the
    /// feed makes, refused as `OutOfMemory`. A fact index at or past `facts`
    /// overflows the derived-facts table, and a slot past the `u16` an entry
    /// names is `InvalidProgram`.
    pub fn feed_bind(&mut self, tracked: &[u64], facts: u16, cap: u32) -> Result<(), ErrorCode> {
        self.rec.feed.bind(tracked, facts, cap)
    }

    /// Start a RETE pass over `state`, before its evictions: forget the last
    /// pass's entries, overflow each tracked source whose change flag is
    /// already set (a write the feed did not see) or whose slot kind records
    /// no keys, and arm.
    pub fn feed_begin_pass(&mut self, state: &[u8]) {
        self.rec.feed.begin_pass(state);
    }

    /// End the pass at its final flag clear or early return: nothing records
    /// until the next begin.
    pub fn feed_end_pass(&mut self) {
        self.rec.feed.end_pass();
    }

    /// The running or last pass's entries, chains and overflow.
    pub fn feed(&self) -> &ChangeFeed {
        &self.rec.feed
    }

    /// Record a landed change of derived fact `(fact_idx, key)`, with the
    /// fact's prior value image where it had one.
    pub fn feed_record_fact(&mut self, fact_idx: u16, key: u32, change: Change) {
        self.rec
            .feed
            .record(Source::Fact(fact_idx), Key::one(key), change);
    }

    /// What the feed recorded, dropped and overflowed since it was bound.
    pub fn feed_work(&self) -> FeedWork {
        self.rec.feed.work()
    }

    /// Start logging `slot` in the watch log
    /// (`specs/columine/07-change-feed.md` §7) with a ring of `entries`
    /// entries and `image_bytes` bytes of prior values, reserved here, or
    /// keep its existing log. Answers the slot's coverage: the sequence above
    /// which its log is complete, its current write sequence when logging
    /// starts. Storage that cannot be had is `OutOfMemory` and changes
    /// nothing; a slot past the state's slots is `InvalidSlot`; a ring of no
    /// entries is `CapacityExceeded`. Recording never allocates.
    pub fn watch(
        &mut self,
        state: &[u8],
        slot: u32,
        entries: u32,
        image_bytes: u32,
    ) -> Result<u64, ErrorCode> {
        self.rec.watch.watch(state, slot, entries, image_bytes)
    }

    /// Release `slot`'s log.
    pub fn unwatch(&mut self, slot: u32) {
        self.rec.watch.unwatch(slot);
    }

    /// Whether `slot` is watched.
    pub fn watched(&self, slot: u32) -> bool {
        self.rec.watch.watched(slot)
    }

    /// The sequence above which `slot`'s log is complete, or `None` when
    /// the slot is not watched.
    pub fn coverage(&self, slot: u32) -> Option<u64> {
        self.rec.watch.coverage(slot)
    }

    /// `state` replaced the state the log followed with a different
    /// future: drop every entry stamped above its slot's sequence in
    /// `state` and clamp coverage to it. An undo rollback settles by itself.
    pub fn log_settle(&mut self, state: &[u8]) {
        self.rec.watch.settle(state);
    }

    /// Replace this VM's watch log with `other`'s rings, images and
    /// coverage: a host that continues `other`'s history in this VM (a
    /// replay fork) carries the log with the state. A cold path; it may
    /// allocate, and storage that cannot be had is `OutOfMemory` with this
    /// VM's log unchanged.
    pub fn log_clone_from(&mut self, other: &Self) -> Result<(), ErrorCode> {
        self.rec.watch.clone_from_log(&other.rec.watch)
    }

    /// Append \`slot\`'s watch log as of \`state\` to \`out\` as one checkpoint
    /// record (\`specs/columine/07-change-feed.md\` §7 Checkpoints): its ring
    /// sizes, its coverage raised to \`above\`, and its entries stamped in
    /// \`(above, seq]\`, \`seq\` the slot's sequence in \`state\`. A slot this VM
    /// does not watch is \`InvalidSlot\`; a log whose coverage lies above
    /// \`seq\` is \`InvalidState\`; \`out\` that cannot grow is \`OutOfMemory\`.
    pub fn log_export(
        &self,
        state: &[u8],
        slot: u32,
        above: u64,
        out: &mut Vec<u8>,
    ) -> Result<(), ErrorCode> {
        self.rec.watch.export(state, slot, above, out)
    }

    /// Watch \`slot\` with a checkpoint record's ring sizes, entries and
    /// coverage, in place of any log it had, and answer the coverage: over
    /// the image the record was exported with, \`net_changes\` then answers as
    /// the exporting VM did for every \`since\` at or above its \`above\`. A
    /// malformed record, or one naming a coverage or stamp above the slot's
    /// sequence in \`state\`, is \`InvalidState\`; storage that cannot be had is
    /// \`OutOfMemory\`. A refusal changes nothing.
    pub fn log_import(&mut self, state: &[u8], slot: u32, bytes: &[u8]) -> Result<u64, ErrorCode> {
        self.rec.watch.import(state, slot, bytes)
    }
    /// Every `u32` lane prior `slot`'s ring holds, oldest first: a hash
    /// map's values and a u32 scalar's value lanes. A host whose lanes hold
    /// interned ids counts them as references of those ids while the log
    /// holds them.
    pub fn log_priors(&self, slot: u32) -> impl Iterator<Item = u32> + '_ {
        self.rec.watch.priors(slot)
    }

    /// `slot`'s net change from `since` to its sequence in `state`, its
    /// struct-map keys and row images resolved through `strings`. See
    /// [`NetAnswer`] and [`NetChanges`]. A slot this VM does not watch
    /// answers `Overflowed`; a slot past the state's slots is `InvalidSlot`.
    pub fn net_changes<S: InternBytes + ?Sized>(
        &self,
        state: &[u8],
        slot: u32,
        since: u64,
        strings: &S,
        out: &mut NetChanges<I>,
    ) -> Result<NetAnswer, ErrorCode> {
        self.rec.watch.net_changes(state, slot, since, strings, out)
    }

    /// The row clock's nanoseconds in one second of a floating age lane.
    const NANOS_PER_SECOND: f64 = 1_000_000_000.0;
    fn temporal_minimum(&self, state: &[u8], table: Temporal<'_>) -> Option<i64> {
        let mut next = None;
        for slot in 0..state_num_slots(state) {
            let meta = SlotMetaView::read(state, slot);
            if !meta.has_ttl() || meta.eviction_index_size(state) == 0 {
                continue;
            }
            let base = meta.eviction_index_offset(state);
            let deadline = if meta.type_flags.integer_deadline() {
                if !table.iter().any(|expiry| expiry.companion == slot) {
                    continue;
                }
                Some(bytes::read_i64(state, base))
            } else {
                // Explicit legacy f64 age lanes retain their strict cutoff. Only the row clock is i64.
                let threshold = (evict_ts(state, base, 0)
                    + f64::from(bytes::read_f32(
                        state,
                        meta.meta_base + SlotMetaOffset::TTL_SECONDS,
                    ))
                    + f64::from(bytes::read_f32(
                        state,
                        meta.meta_base + SlotMetaOffset::GRACE_SECONDS,
                    )))
                    * Self::NANOS_PER_SECOND;
                if threshold.is_nan() || threshold < i64::MIN as f64 {
                    Some(i64::MIN)
                } else if threshold >= 9_223_372_036_854_775_808.0 {
                    None
                } else {
                    (threshold.floor() as i64).checked_add(1)
                }
            };
            if let Some(deadline) = deadline {
                next = Some(next.map_or(deadline, |held: i64| held.min(deadline)));
            }
        }
        next
    }

    fn stored_deadline(
        stored: &StoredRow<'_>,
        expiry: crate::temporal::Expiry,
    ) -> Result<Option<i64>, ErrorCode> {
        let Some(cell) = stored.field(expiry.field)? else {
            return Ok(None);
        };
        let scale = expiry.nanos_per_unit;
        let value = match stored.field_type(expiry.field)? {
            StructFieldType::Int64 => bytes::read_i64(cell, 0).checked_mul(scale),
            StructFieldType::UInt32 => i64::from(bytes::read_u32(cell, 0)).checked_mul(scale),
            StructFieldType::Float64 => {
                let value = bytes::read_f64(cell, 0);
                let scaled = value * scale as f64;
                if !scaled.is_finite()
                    || scaled.fract() != 0.0
                    || scaled < i64::MIN as f64
                    || scaled >= 9_223_372_036_854_775_808.0
                    || scaled / scale as f64 != value
                {
                    return Err(ErrorCode::InvalidCellValue);
                }
                Some(scaled as i64)
            }
            _ => return Err(ErrorCode::InvalidProgram),
        }
        .ok_or(ErrorCode::InvalidCellValue)?;
        value
            .checked_add(expiry.age)
            .map(Some)
            .ok_or(ErrorCode::InvalidCellValue)
    }

    #[allow(clippy::too_many_arguments)]
    fn refresh_expiry<S: InternBytes + ?Sized>(
        &mut self,
        delta: bool,
        state: &mut [u8],
        expiry: crate::temporal::Expiry,
        key: u32,
        row: u32,
        cols: &[&[u8]],
        live: Option<&mut LiveColumns<'_, '_>>,
        cx: &mut KeyCx<'_, I, S>,
    ) -> u32 {
        let verdict = {
            let stored = match StoredRow::lookup_in::<I, S>(state, expiry.slot, key, None, cx) {
                Ok(value) => value,
                Err(error) => return error as u32,
            };
            match stored {
                None => None,
                Some(stored) => {
                    let pred = match live.and_then(|live| {
                        live.stored_cell(
                            expiry.predicate,
                            row,
                            state,
                            cols,
                            StoredBinding::Row(stored),
                        )
                    }) {
                        Some(Ok(value)) => value,
                        Some(Err(error)) => return error as u32,
                        None => {
                            let Some(pred) =
                                col_u32_exact(col_at(cols, expiry.predicate as usize), row + 1)
                            else {
                                return ErrorCode::ColumnUnderrun as u32;
                            };
                            pred[row as usize]
                        }
                    };
                    if pred == 0 {
                        None
                    } else if expiry.companion == NO_COMPANION {
                        Some(None)
                    } else {
                        let stored =
                            match StoredRow::lookup_in::<I, S>(state, expiry.slot, key, None, cx) {
                                Ok(Some(value)) => value,
                                Ok(None) => return INVALID_STATE,
                                Err(error) => return error as u32,
                            };
                        match Self::stored_deadline(&stored, expiry) {
                            Ok(Some(deadline)) => Some(Some(deadline)),
                            Ok(None) => None,
                            Err(error) => return error as u32,
                        }
                    }
                }
            }
        };
        if expiry.companion == NO_COMPANION {
            if verdict.is_some() {
                let result = single_struct_map_remove(
                    &mut self.undo,
                    &mut self.rec,
                    delta,
                    state,
                    expiry.slot,
                    key,
                    cx,
                );
                if result != ErrorCode::Ok {
                    return result as u32;
                }
            }
            return OK;
        }
        let meta = SlotMetaView::read(state, expiry.companion);
        let result = match verdict.flatten() {
            Some(deadline) => hashmap_ops::single_map_upsert(
                Strategy::Last,
                delta,
                state,
                &meta,
                expiry.companion,
                key,
                0,
                u64::from_le_bytes(deadline.to_le_bytes()),
                CmpType::I64,
                &mut self.ctx(),
            ),
            None => hashmap_ops::single_map_remove(
                delta,
                state,
                &meta,
                expiry.companion,
                key,
                &mut self.ctx(),
            ),
        };
        if result == ErrorCode::Ok {
            OK
        } else {
            self.signal_growth(expiry.companion, result)
        }
    }

    fn drain_expiry<S: InternBytes + ?Sized>(
        &mut self,
        delta: bool,
        state: &mut [u8],
        table: Temporal<'_>,
        now: i64,
        cx: &mut KeyCx<'_, I, S>,
    ) -> u32 {
        for expiry in table
            .iter()
            .filter(|expiry| expiry.companion != NO_COMPANION)
        {
            let meta = SlotMetaView::read(state, expiry.companion);
            while meta.eviction_index_size(state) != 0 {
                let base = meta.eviction_index_offset(state);
                if bytes::read_i64(state, base) > now {
                    break;
                }
                let key = evict_key(state, base, 0);
                let result = hashmap_ops::single_map_remove(
                    delta,
                    state,
                    &meta,
                    expiry.companion,
                    key,
                    &mut self.ctx(),
                );
                if result != ErrorCode::Ok {
                    return result as u32;
                }
                let result = single_struct_map_remove(
                    &mut self.undo,
                    &mut self.rec,
                    delta,
                    state,
                    expiry.slot,
                    key,
                    cx,
                );
                if result != ErrorCode::Ok {
                    return result as u32;
                }
            }
        }
        OK
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_temporal<S: InternBytes + ?Sized>(
        &mut self,
        delta: bool,
        state: &mut [u8],
        table: Temporal<'_>,
        batch: BatchColumns<'_>,
        mut live: Option<&mut LiveColumns<'_, '_>>,
        cx: &mut KeyCx<'_, I, S>,
    ) -> u32 {
        let code = core::mem::take(&mut self.row_code);
        let result = (|| {
            let Some(clocks) = col_i64_exact(col_at(batch.cols, table.clock as usize), batch.len)
            else {
                return ErrorCode::ColumnUnderrun as u32;
            };
            if batch.len != 0
                && let Err(error) = self.clear_evicted_buffers(delta, state)
            {
                return error as u32;
            }
            self.removal_cuts.clear();
            let mut next = self.temporal_minimum(state, table);
            for (row, &now) in (0..batch.len).zip(clocks) {
                let due = next.is_some_and(|deadline| now >= deadline);
                if due {
                    for slot in 0..state_num_slots(state) {
                        let meta = SlotMetaView::read(state, slot);
                        if meta.has_ttl()
                            && !meta.type_flags.integer_deadline()
                            && let Err(error) = evict_expired(
                                delta,
                                &mut self.undo,
                                &mut self.rec,
                                &mut self.bitmap_env,
                                state,
                                &meta,
                                now as f64 / Self::NANOS_PER_SECOND,
                            )
                        {
                            return error as u32;
                        }
                    }
                }
                self.rec.feed.begin_row();
                let folded = self.execute_element_opcodes(
                    delta,
                    state,
                    &code,
                    batch.cols,
                    batch.validity,
                    row,
                    row,
                    row,
                    NO_PARENT_TS_COL,
                    live.as_deref_mut(),
                    cx,
                );
                let changed = self.rec.feed.finish_row();
                let schedule_changed = self.rec.feed.row_ttl_written();
                if folded != OK {
                    return folded;
                }
                for index in 0..changed {
                    let (slot, key) = self.rec.feed.row_key(index);
                    let Some(expiry) = table.get(slot) else {
                        return INVALID_PROGRAM;
                    };
                    let result = self.refresh_expiry(
                        delta,
                        state,
                        expiry,
                        key,
                        row,
                        batch.cols,
                        live.as_deref_mut(),
                        cx,
                    );
                    if result != OK {
                        return result;
                    }
                }
                if due || changed != 0 || schedule_changed {
                    let result = self.drain_expiry(delta, state, table, now, cx);
                    if result != OK {
                        return result;
                    }
                    next = self.temporal_minimum(state, table);
                }
            }
            OK
        })();
        self.row_code = code;
        result
    }
    fn execute_ops<S: InternBytes + ?Sized>(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        code: &[u8],
        batch: BatchColumns<'_>,
        mut live: Option<&mut LiveColumns<'_, '_>>,
        cx: &mut KeyCx<'_, I, S>,
    ) -> u32 {
        let BatchColumns {
            cols,
            validity,
            len: batch_len,
        } = batch;
        // The batch's cuts are its own: a dry run and the run after it each
        // record theirs from the first instruction.
        self.removal_cuts.clear();
        let mut pc = 0usize;
        while pc < code.len() {
            let Some(_) = body_op_len(code, pc) else {
                return INVALID_PROGRAM;
            };
            let Some(op) = Opcode::from_u8(code[pc]) else {
                return INVALID_PROGRAM;
            };
            pc += 1;
            let mut r = Operands::at(code, pc);

            match op {
                Opcode::Halt => break,

                Opcode::StructMapSweep => return INVALID_PROGRAM,

                Opcode::BatchMapUpsertLatest | Opcode::BatchMapUpsertLatestTtl => {
                    let (slot, key_col, val_col, ts_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    let Some(cmp_type) = CmpType::from_u8(operand!(r.byte())) else {
                        return INVALID_PROGRAM;
                    };
                    pc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let result = hashmap_ops::batch_map_upsert(
                        Strategy::Latest,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        self.removal_cuts.of(slot),
                        batch_col!(col_u32_exact(col_at(cols, key_col as usize), batch_len)),
                        batch_col!(col_u32_exact(col_at(cols, val_col as usize), batch_len)),
                        Some(batch_col!(cmp_col_exact(
                            col_at(cols, ts_col as usize),
                            batch_len,
                            cmp_type
                        ))),
                        cmp_type,
                        &mut VmCtx {
                            undo: &mut self.undo,
                            rec: &mut self.rec,
                        },
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchMapUpsertFirst => {
                    let (slot, key_col, val_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    pc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let result = hashmap_ops::batch_map_upsert(
                        Strategy::First,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        self.removal_cuts.of(slot),
                        batch_col!(col_u32_exact(col_at(cols, key_col as usize), batch_len)),
                        batch_col!(col_u32_exact(col_at(cols, val_col as usize), batch_len)),
                        None,
                        CmpType::F64,
                        &mut VmCtx {
                            undo: &mut self.undo,
                            rec: &mut self.rec,
                        },
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchMapUpsertLast => {
                    let (slot, key_col, val_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    pc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let ts = if meta.has_ttl() {
                        Some(batch_col!(cmp_col_exact(
                            col_at(cols, meta.timestamp_col(state) as usize),
                            batch_len,
                            CmpType::F64
                        )))
                    } else {
                        None
                    };
                    let result = hashmap_ops::batch_map_upsert(
                        Strategy::Last,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        self.removal_cuts.of(slot),
                        batch_col!(col_u32_exact(col_at(cols, key_col as usize), batch_len)),
                        batch_col!(col_u32_exact(col_at(cols, val_col as usize), batch_len)),
                        ts,
                        CmpType::F64,
                        &mut VmCtx {
                            undo: &mut self.undo,
                            rec: &mut self.rec,
                        },
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchMapUpsertLastTtl => {
                    let (slot, key_col, val_col, ts_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    pc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let result = hashmap_ops::batch_map_upsert(
                        Strategy::Last,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        self.removal_cuts.of(slot),
                        batch_col!(col_u32_exact(col_at(cols, key_col as usize), batch_len)),
                        batch_col!(col_u32_exact(col_at(cols, val_col as usize), batch_len)),
                        Some(batch_col!(cmp_col_exact(
                            col_at(cols, ts_col as usize),
                            batch_len,
                            CmpType::F64
                        ))),
                        CmpType::F64,
                        &mut VmCtx {
                            undo: &mut self.undo,
                            rec: &mut self.rec,
                        },
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchMapRemove => {
                    let (slot, key_col) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let keys = batch_col!(col_u32_exact(col_at(cols, key_col as usize), batch_len));
                    let result = hashmap_ops::batch_map_remove(
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        keys,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                    for (row, &key) in (0..batch_len).zip(keys) {
                        if let Err(error) = self.removal_cuts.record(slot, CutKey::Unary(key), row)
                        {
                            return error as u32;
                        }
                    }
                }

                Opcode::BatchMapUpsertMax | Opcode::BatchMapUpsertMin => {
                    let (slot, key_col, val_col, cmp_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    let Some(cmp_type) = CmpType::from_u8(operand!(r.byte())) else {
                        return INVALID_PROGRAM;
                    };
                    pc = r.pos();
                    let strategy = if op == Opcode::BatchMapUpsertMax {
                        Strategy::Max
                    } else {
                        Strategy::Min
                    };
                    let meta = SlotMetaView::read(state, slot);
                    let result = hashmap_ops::batch_map_upsert(
                        strategy,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        self.removal_cuts.of(slot),
                        batch_col!(col_u32_exact(col_at(cols, key_col as usize), batch_len)),
                        batch_col!(col_u32_exact(col_at(cols, val_col as usize), batch_len)),
                        Some(batch_col!(cmp_col_exact(
                            col_at(cols, cmp_col as usize),
                            batch_len,
                            cmp_type
                        ))),
                        cmp_type,
                        &mut VmCtx {
                            undo: &mut self.undo,
                            rec: &mut self.rec,
                        },
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchSetInsert => {
                    let (slot, elem_col) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let ts = if meta.has_ttl() {
                        Some(batch_col!(col_f64_exact(
                            col_at(cols, meta.timestamp_col(state) as usize),
                            batch_len
                        )))
                    } else {
                        None
                    };
                    let result = self.set_insert(
                        delta_mode,
                        state,
                        slot,
                        batch_col!(col_u32_exact(col_at(cols, elem_col as usize), batch_len)),
                        ts,
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchSetInsertTtl => {
                    let (slot, elem_col, ts_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    pc = r.pos();
                    let result = self.set_insert(
                        delta_mode,
                        state,
                        slot,
                        batch_col!(col_u32_exact(col_at(cols, elem_col as usize), batch_len)),
                        Some(batch_col!(col_f64_exact(
                            col_at(cols, ts_col as usize),
                            batch_len
                        ))),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchSetRemove => {
                    let (slot, elem_col) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let result = self.set_remove(
                        delta_mode,
                        state,
                        slot,
                        batch_col!(col_u32_exact(col_at(cols, elem_col as usize), batch_len)),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchBitmapAdd => {
                    let (slot, elem_col) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let ts = if meta.has_ttl() {
                        Some(batch_col!(col_f64_exact(
                            col_at(cols, meta.timestamp_col(state) as usize),
                            batch_len
                        )))
                    } else {
                        None
                    };
                    let result = self.set_insert(
                        delta_mode,
                        state,
                        slot,
                        batch_col!(col_u32_exact(col_at(cols, elem_col as usize), batch_len)),
                        ts,
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchBitmapRemove => {
                    let (slot, elem_col) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let result = self.set_remove(
                        delta_mode,
                        state,
                        slot,
                        batch_col!(col_u32_exact(col_at(cols, elem_col as usize), batch_len)),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                Opcode::BatchBitmapAnd
                | Opcode::BatchBitmapOr
                | Opcode::BatchBitmapAndNot
                | Opcode::BatchBitmapXor => {
                    let (target_slot, source_slot) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let alg_op = match op {
                        Opcode::BatchBitmapAnd => BitmapAlgebraOp::And,
                        Opcode::BatchBitmapOr => BitmapAlgebraOp::Or,
                        Opcode::BatchBitmapAndNot => BitmapAlgebraOp::AndNot,
                        _ => BitmapAlgebraOp::Xor,
                    };
                    let result = self.bitmap_algebra(
                        delta_mode,
                        alg_op,
                        state,
                        target_slot,
                        BitmapSource::Slot(source_slot),
                    );
                    if result == ErrorCode::CapacityExceeded {
                        return self.signal_growth(target_slot, result);
                    }
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }

                Opcode::BatchBitmapAndScratch
                | Opcode::BatchBitmapOrScratch
                | Opcode::BatchBitmapAndNotScratch
                | Opcode::BatchBitmapXorScratch => {
                    let target_slot = operand!(r.index());
                    pc = r.pos();
                    let alg_op = match op {
                        Opcode::BatchBitmapAndScratch => BitmapAlgebraOp::And,
                        Opcode::BatchBitmapOrScratch => BitmapAlgebraOp::Or,
                        Opcode::BatchBitmapAndNotScratch => BitmapAlgebraOp::AndNot,
                        _ => BitmapAlgebraOp::Xor,
                    };
                    let result = self.bitmap_algebra(
                        delta_mode,
                        alg_op,
                        state,
                        target_slot,
                        BitmapSource::Scratch,
                    );
                    if result == ErrorCode::CapacityExceeded {
                        return self.signal_growth(target_slot, result);
                    }
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }

                Opcode::BatchAggSum | Opcode::BatchAggMin | Opcode::BatchAggMax => {
                    let (slot, val_col) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let kind = match op {
                        Opcode::BatchAggSum => AggKind::Sum,
                        Opcode::BatchAggMin => AggKind::Min,
                        _ => AggKind::Max,
                    };
                    let result = exec_agg_f64(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        kind,
                        batch_col!(col_f64_exact(col_at(cols, val_col as usize), batch_len)),
                        None,
                        None,
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }

                Opcode::BatchAggCount => {
                    let slot = operand!(r.index());
                    pc = r.pos();
                    let result = exec_agg_count(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        u64::from(batch_len),
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }

                Opcode::BatchAggSumI64 | Opcode::BatchAggMinI64 | Opcode::BatchAggMaxI64 => {
                    let (slot, val_col) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let kind = match op {
                        Opcode::BatchAggSumI64 => AggKind::Sum,
                        Opcode::BatchAggMinI64 => AggKind::Min,
                        _ => AggKind::Max,
                    };
                    let result = exec_agg_i64(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        kind,
                        batch_col!(col_i64_exact(col_at(cols, val_col as usize), batch_len)),
                        None,
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return self.refuse_aggregate(slot, result);
                    }
                }

                Opcode::BatchScalarLatest => {
                    let (slot, val_col, cmp_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    pc = r.pos();
                    let cmp_vals =
                        batch_col!(col_f64_exact(col_at(cols, cmp_col as usize), batch_len));
                    let result = exec_scalar_latest(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        col_at(cols, val_col as usize),
                        cmp_vals,
                        batch_len,
                        None,
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }

                Opcode::BatchStructMapUpsertLast
                | Opcode::BatchStructMapUpsertFirst
                | Opcode::BatchStructMapUpsertMax
                | Opcode::BatchStructMapUpsertFirstSinceReset => {
                    let Some(operands) = decode_struct_map_upsert_operands(code, pc, op) else {
                        return INVALID_PROGRAM;
                    };
                    pc = operands.end;

                    let smap = match state_init::bind_struct_map_in::<I>(state, operands.slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    if let Err(error) = validate_struct_map_operands(state, &smap, &operands) {
                        return error as u32;
                    }
                    let Some(pick) = resolve_struct_map_pick(state, &smap, &operands) else {
                        return INVALID_PROGRAM;
                    };

                    let keys = batch_col!(col_u32_exact(
                        col_at(cols, operands.key_col as usize),
                        batch_len
                    ));
                    let cuts = self.removal_cuts.of(operands.slot);
                    let valid = operands.vals.validity(validity);
                    for i in 0..batch_len {
                        let key = keys[i as usize];
                        if cuts.covers(CutKey::Unary(key), i) {
                            continue;
                        }
                        match should_write_struct_map_row(
                            state,
                            &smap,
                            key,
                            pick,
                            cols,
                            i,
                            live.as_deref_mut(),
                            cx,
                        ) {
                            Ok(true) => {}
                            Ok(false) => continue,
                            Err(error) => return error as u32,
                        }

                        let result = upsert_struct_map_row(
                            &mut self.undo,
                            &mut self.rec,
                            delta_mode,
                            state,
                            &smap,
                            operands.slot,
                            key,
                            operands.vals.cols(),
                            operands.vals.fields(),
                            operands.array_fields(),
                            cols,
                            valid.as_slice(),
                            i,
                            cx,
                        );
                        if result != OK {
                            return self.growth_of(operands.slot, result);
                        }
                    }
                }

                Opcode::BatchStructMapCountsFold => {
                    let operands = match crate::counts_fold::CountsFoldOp::decode(code, pc) {
                        Ok(operands) => operands,
                        Err(error) => return counts_error(error) as u32,
                    };
                    pc = operands.end;
                    let cuts = self.removal_cuts.of(operands.slot);
                    for row in 0..batch_len {
                        let result = fold_counts_row(
                            &mut self.undo,
                            &mut self.rec,
                            delta_mode,
                            state,
                            &operands,
                            cols,
                            row,
                            row,
                            cuts,
                            cx,
                        );
                        if result != OK {
                            return self.growth_of(operands.slot, result);
                        }
                    }
                }

                Opcode::BatchStructMap2UpsertLast | Opcode::BatchStructMap2UpsertLastArrays => {
                    let Some(operands) = decode_struct_map2_upsert_operands(code, pc, op) else {
                        return INVALID_PROGRAM;
                    };
                    pc = operands.end;
                    let smap = match state_init::bind_struct_map2_in::<I>(state, operands.slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    if let Err(error) =
                        validate_array_operands(state, &smap.rows(), operands.array_fields())
                    {
                        return error as u32;
                    }
                    let keys1 = batch_col!(col_u32_exact(
                        col_at(cols, operands.key1_col as usize),
                        batch_len
                    ));
                    let keys2 = batch_col!(col_u32_exact(
                        col_at(cols, operands.key2_col as usize),
                        batch_len
                    ));
                    let cuts = self.removal_cuts.of(operands.slot);
                    let valid = operands.vals.validity(validity);
                    for i in 0..batch_len {
                        let index = i as usize;
                        if cuts.covers_pair(keys1[index], keys2[index], i) {
                            continue;
                        }
                        let result = single_struct_map2_upsert_last(
                            &mut self.undo,
                            &mut self.rec,
                            delta_mode,
                            state,
                            &smap,
                            operands.slot,
                            keys1[index],
                            keys2[index],
                            operands.vals.cols(),
                            operands.vals.fields(),
                            operands.array_fields(),
                            cols,
                            valid.as_slice(),
                            i,
                            cx,
                        );
                        if result != ErrorCode::Ok {
                            return self.signal_growth(operands.slot, result);
                        }
                    }
                }

                Opcode::BatchStructMap2UpsertMaxI64x2 | Opcode::BatchStructMap2UpsertMinI64x2 => {
                    let Some(operands) = decode_struct_map2_tuple_operands(code, pc, op) else {
                        return INVALID_PROGRAM;
                    };
                    pc = operands.end;
                    let smap = match state_init::bind_struct_map2_in::<I>(state, operands.row.slot)
                    {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    if !validate_struct_map2_tuple(state, &smap, &operands) {
                        return INVALID_PROGRAM;
                    }
                    let keys1 = batch_col!(col_u32_exact(
                        col_at(cols, operands.row.key1_col as usize),
                        batch_len
                    ));
                    let keys2 = batch_col!(col_u32_exact(
                        col_at(cols, operands.row.key2_col as usize),
                        batch_len
                    ));
                    let cuts = self.removal_cuts.of(operands.row.slot);
                    let valid = operands.vals().validity(validity);
                    for i in 0..batch_len {
                        let index = i as usize;
                        if cuts.covers_pair(keys1[index], keys2[index], i) {
                            continue;
                        }
                        let result = single_struct_map2_upsert_tuple(
                            &mut self.undo,
                            &mut self.rec,
                            delta_mode,
                            state,
                            &smap,
                            &operands,
                            keys1[index],
                            keys2[index],
                            cols,
                            valid.as_slice(),
                            i,
                            cx,
                        );
                        if result != ErrorCode::Ok {
                            return self.signal_growth(operands.row.slot, result);
                        }
                    }
                }

                Opcode::BatchStructMap2Remove => {
                    let (slot, key1_col, key2_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    pc = r.pos();
                    let smap = match state_init::bind_struct_map2_in::<I>(state, slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    let keys1 =
                        batch_col!(col_u32_exact(col_at(cols, key1_col as usize), batch_len));
                    let keys2 =
                        batch_col!(col_u32_exact(col_at(cols, key2_col as usize), batch_len));
                    for (row, (&key1, &key2)) in (0..batch_len).zip(keys1.iter().zip(keys2)) {
                        let result = single_struct_map2_remove(
                            &mut self.undo,
                            &mut self.rec,
                            delta_mode,
                            state,
                            &smap,
                            slot,
                            Key::two(key1, key2),
                            cx,
                        );
                        if result != ErrorCode::Ok {
                            return result as u32;
                        }
                        if let Err(error) =
                            self.removal_cuts
                                .record(slot, CutKey::Pair(key1, key2), row)
                        {
                            return error as u32;
                        }
                    }
                }

                Opcode::BatchStructMap2RemovePrefix => {
                    let (slot, key1_col) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let smap = match state_init::bind_struct_map2_in::<I>(state, slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    let keys1 =
                        batch_col!(col_u32_exact(col_at(cols, key1_col as usize), batch_len));
                    for (row, &key1) in (0..batch_len).zip(keys1) {
                        let result = remove_struct_map2_prefix(
                            &mut self.undo,
                            &mut self.rec,
                            delta_mode,
                            state,
                            &smap,
                            slot,
                            key1,
                            cx,
                        );
                        if result != ErrorCode::Ok {
                            return result as u32;
                        }
                        if let Err(error) =
                            self.removal_cuts.record(slot, CutKey::Prefix(key1), row)
                        {
                            return error as u32;
                        }
                    }
                }

                Opcode::BatchStructMapRemove => {
                    let (slot, key_col) = (operand!(r.index()), operand!(r.index()));
                    pc = r.pos();
                    let keys = batch_col!(col_u32_exact(col_at(cols, key_col as usize), batch_len));
                    for (row, &key) in (0..batch_len).zip(keys) {
                        let result = single_struct_map_remove(
                            &mut self.undo,
                            &mut self.rec,
                            delta_mode,
                            state,
                            slot,
                            key,
                            cx,
                        );
                        if result != ErrorCode::Ok {
                            return result as u32;
                        }
                        if let Err(error) = self.removal_cuts.record(slot, CutKey::Unary(key), row)
                        {
                            return error as u32;
                        }
                    }
                }

                Opcode::BatchStructMapGuardedUpsertLast => {
                    let Some(operands) = decode_struct_map_guarded_upsert_operands(code, pc) else {
                        return INVALID_PROGRAM;
                    };
                    pc = operands.end;
                    let smap = match state_init::bind_struct_map_in::<I>(state, operands.row.slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    if let Err(error) = validate_struct_map_operands(state, &smap, &operands.row) {
                        return error as u32;
                    }
                    if operands.companion_slot == operands.row.slot {
                        return INVALID_PROGRAM;
                    }
                    let companion =
                        match state_init::bind_struct_map_in::<I>(state, operands.companion_slot) {
                            Ok(map) => map,
                            Err(error) => return error as u32,
                        };
                    if let Err(error) =
                        validate_guard_companion(state, &companion, operands.guard_field_idx)
                    {
                        return error as u32;
                    }
                    let keys = batch_col!(col_u32_exact(
                        col_at(cols, operands.row.key_col as usize),
                        batch_len
                    ));
                    let guard_keys = batch_col!(col_u32_exact(
                        col_at(cols, operands.guard_key_col as usize),
                        batch_len
                    ));
                    let cuts = self.removal_cuts.of(operands.row.slot);
                    let valid = operands.row.vals.validity(validity);
                    for i in 0..batch_len {
                        if cuts.covers(CutKey::Unary(keys[i as usize]), i) {
                            continue;
                        }
                        let result = single_struct_map_guarded_upsert_last(
                            &mut self.undo,
                            &mut self.rec,
                            delta_mode,
                            state,
                            &operands,
                            &smap,
                            &companion,
                            keys[i as usize],
                            guard_keys[i as usize],
                            cols,
                            valid.as_slice(),
                            i,
                            cx,
                        );
                        if result != OK {
                            return self.growth_of(operands.row.slot, result);
                        }
                    }
                }

                Opcode::ForEach => {
                    // type_col:index, match_count:index, match_ids:u32le[N],
                    // body_len:u16le, body.
                    let col_idx = operand!(r.index());
                    let Ok(match_count) = usize::try_from(operand!(r.index())) else {
                        return INVALID_PROGRAM;
                    };
                    let match_ids = operand!(r.bytes(match_count * 4));
                    let body_len = usize::from(operand!(r.u16()));
                    let body = operand!(r.bytes(body_len));
                    pc = r.pos();

                    // One scan plans the body for the batch and validates it
                    // before either pass mutates anything: every instruction
                    // decodes and every BATCH_SCALAR_LATEST names a scalar.
                    let mut plan = core::mem::take(&mut self.element_plan);
                    let result = if plan_element_body(body, &mut plan).is_none()
                        || !plan
                            .scalar_latest_slots
                            .iter()
                            .all(|&slot| is_scalar_latest_slot(state, slot))
                    {
                        INVALID_PROGRAM
                    } else {
                        self.run_for_each(
                            delta_mode,
                            state,
                            body,
                            &mut plan,
                            cols,
                            validity,
                            batch_len,
                            col_at(cols, col_idx as usize),
                            match_ids,
                            live.as_deref_mut(),
                            cx,
                        )
                    };
                    self.element_plan = plan;
                    if result != OK {
                        return result;
                    }
                }

                // Registry-only and init-section opcodes are invalid here.
                _ => return INVALID_PROGRAM,
            }
        }

        OK
    }

    /// Run one planned FOR_EACH. Pass one folds the body's aggregates once
    /// per match id; pass two widens the body at the first row whose type
    /// matches and runs that form over every such row. A body with no
    /// aggregates skips pass one, and one with nothing but aggregates widens
    /// to nothing and runs no row.
    #[allow(clippy::too_many_arguments)]
    fn run_for_each<S: InternBytes + ?Sized>(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        body: &[u8],
        plan: &mut BodyPlan,
        cols: &[&[u8]],
        validity: Validity<'_>,
        batch_len: u32,
        type_col: &[u8],
        match_ids: &[u8],
        mut live: Option<&mut LiveColumns<'_, '_>>,
        cx: &mut KeyCx<'_, I, S>,
    ) -> u32 {
        // Both passes index the type column with row indices up to
        // batch_len; a short column is a malformed batch.
        let type_data = batch_col!(col_u32_exact(type_col, batch_len));
        let match_ids = match_ids.as_chunks::<4>().0;
        if !plan.aggregates.is_empty() {
            for id in match_ids {
                let result = self.execute_batch_aggregates(
                    delta_mode,
                    state,
                    body,
                    &plan.aggregates,
                    cols,
                    batch_len,
                    type_data,
                    u32::from_le_bytes(*id),
                );
                if result != OK {
                    return result;
                }
            }
        }
        let mut widened = false;
        for (ei, &val) in (0..batch_len).zip(type_data) {
            if !match_ids.iter().any(|id| val == u32::from_le_bytes(*id)) {
                continue;
            }
            if !widened {
                widened = true;
                // The scan accepted every instruction this decodes.
                if widen_element_body(body, plan).is_none() {
                    return INVALID_PROGRAM;
                }
            }
            if plan.wide.is_empty() {
                return OK;
            }
            let result = self.execute_element_opcodes(
                delta_mode,
                state,
                &plan.wide,
                cols,
                validity,
                ei,
                ei,
                ei,
                NO_PARENT_TS_COL,
                live.as_deref_mut(),
                cx,
            );
            if result != OK {
                return result;
            }
        }
        OK
    }

    /// Execute pass one of FOR_EACH for one match id: the aggregates at
    /// `aggregates` (offsets into `body`), in order.
    #[allow(clippy::too_many_arguments)]
    fn execute_batch_aggregates(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        body: &[u8],
        aggregates: &[usize],
        cols: &[&[u8]],
        batch_len: u32,
        type_data: &[u32],
        type_id: u32,
    ) -> u32 {
        for &at in aggregates {
            let Some(op) = body.get(at).copied().and_then(Opcode::from_u8) else {
                return INVALID_PROGRAM;
            };
            let mut r = Operands::at(body, at + 1);
            match op {
                Opcode::BatchAggSum | Opcode::BatchAggMin | Opcode::BatchAggMax => {
                    let (slot, val_col) = (operand!(r.index()), operand!(r.index()));
                    let kind = match op {
                        Opcode::BatchAggSum => AggKind::Sum,
                        Opcode::BatchAggMin => AggKind::Min,
                        _ => AggKind::Max,
                    };
                    let result = exec_agg_f64(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        kind,
                        batch_col!(col_f64_exact(col_at(cols, val_col as usize), batch_len)),
                        Some(TypeMask {
                            data: type_data,
                            id: type_id,
                        }),
                        None,
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }
                Opcode::BatchAggCount => {
                    let slot = operand!(r.index());
                    let matched = aggregates::masked_agg_count(type_data, type_id);
                    let result = exec_agg_count(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        u64::from(matched),
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }
                Opcode::BatchAggSumIf | Opcode::BatchAggMinIf | Opcode::BatchAggMaxIf => {
                    let (slot, val_col, pred_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    let kind = match op {
                        Opcode::BatchAggSumIf => AggKind::Sum,
                        Opcode::BatchAggMinIf => AggKind::Min,
                        _ => AggKind::Max,
                    };
                    let result = exec_agg_f64(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        kind,
                        batch_col!(col_f64_exact(col_at(cols, val_col as usize), batch_len)),
                        Some(TypeMask {
                            data: type_data,
                            id: type_id,
                        }),
                        Some(batch_col!(col_u32_exact(
                            col_at(cols, pred_col as usize),
                            batch_len
                        ))),
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }
                Opcode::BatchAggCountIf => {
                    let (slot, pred_col) = (operand!(r.index()), operand!(r.index()));
                    let preds =
                        batch_col!(col_u32_exact(col_at(cols, pred_col as usize), batch_len));
                    let mut matched = 0u64;
                    for i in 0..batch_len as usize {
                        if type_data[i] == type_id && preds[i] != 0 {
                            matched += 1;
                        }
                    }
                    let result = exec_agg_count(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        matched,
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }
                Opcode::BatchScalarLatest => {
                    let (slot, val_col, cmp_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    let cmp_vals =
                        batch_col!(col_f64_exact(col_at(cols, cmp_col as usize), batch_len));
                    let result = exec_scalar_latest(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        col_at(cols, val_col as usize),
                        cmp_vals,
                        batch_len,
                        Some((type_data, type_id)),
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }
                Opcode::BatchAggSumI64 | Opcode::BatchAggMinI64 | Opcode::BatchAggMaxI64 => {
                    let (slot, val_col) = (operand!(r.index()), operand!(r.index()));
                    let kind = match op {
                        Opcode::BatchAggSumI64 => AggKind::Sum,
                        Opcode::BatchAggMinI64 => AggKind::Min,
                        _ => AggKind::Max,
                    };
                    let result = exec_agg_i64(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        kind,
                        batch_col!(col_i64_exact(col_at(cols, val_col as usize), batch_len)),
                        Some(TypeMask {
                            data: type_data,
                            id: type_id,
                        }),
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return self.refuse_aggregate(slot, result);
                    }
                }
                _ => return INVALID_PROGRAM,
            }
        }
        OK
    }

    /// Execute element opcodes one at a time, recursing through FLAT_MAP.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn execute_element_opcodes<S: InternBytes + ?Sized>(
        &mut self,
        delta_mode: bool,
        state: &mut [u8],
        body: &[u8],
        cols: &[&[u8]],
        validity: Validity<'_>,
        child_idx: u32,
        parent_idx: u32,
        // The batch row the element belongs to: its log position, which a
        // FLAT_MAP element shares with its parent row.
        row: u32,
        parent_ts_col: u32,
        mut live: Option<&mut LiveColumns<'_, '_>>,
        cx: &mut KeyCx<'_, I, S>,
    ) -> u32 {
        // Column cell reads at an element index. Bounds are the column's own
        // length (child columns can be longer than batch_len under FLAT_MAP).
        let cell_u32 =
            |cols: &[&[u8]], idx: u32, i: u32| bytes::read_u32(col_at(cols, idx as usize), i * 4);
        let cell_f64 =
            |cols: &[&[u8]], idx: u32, i: u32| bytes::read_f64(col_at(cols, idx as usize), i * 8);
        // A conditional opcode's predicate cell: a live derived column is
        // evaluated here, against the state the rows before this one left,
        // so the answer does not depend on where the host cut the batch.
        macro_rules! predicate {
            ($pred_col:expr) => {{
                let pred = match live.as_deref_mut() {
                    Some(live) => match live.cell($pred_col, child_idx, state, cols) {
                        Some(Ok(cell)) => cell,
                        Some(Err(code)) => return code as u32,
                        None => cell_u32(cols, $pred_col, child_idx),
                    },
                    None => cell_u32(cols, $pred_col, child_idx),
                };
                if pred == 0 {
                    continue;
                }
            }};
        }

        // `body` is a widened body (`element_body`): no aggregates, every
        // index a `u32`, so each instruction is read once and advances past
        // what it read.
        let mut bpc = 0usize;
        while bpc < body.len() {
            let Some(op) = Opcode::from_u8(body[bpc]) else {
                return INVALID_PROGRAM;
            };
            let mut r = WideOperands::at(body, bpc + 1);

            match op {
                Opcode::Halt => break,
                Opcode::StructMapSweep => {
                    operand!(r.index());
                    operand!(r.index());
                    bpc = r.pos();
                }
                Opcode::ForEach => {
                    let col = operand!(r.index());
                    let count = operand!(r.index()) as usize;
                    let ids = operand!(r.bytes(count * 4));
                    let len = operand!(r.u32()) as usize;
                    let inner = operand!(r.bytes(len));
                    bpc = r.pos();
                    let value = cell_u32(cols, col, child_idx);
                    if ids
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .any(|id| u32::from_le_bytes(*id) == value)
                    {
                        let result = self.execute_element_opcodes(
                            delta_mode,
                            state,
                            inner,
                            cols,
                            validity,
                            child_idx,
                            parent_idx,
                            row,
                            parent_ts_col,
                            live.as_deref_mut(),
                            cx,
                        );
                        if result != OK {
                            return result;
                        }
                    }
                }
                Opcode::BatchAggCount | Opcode::BatchAggCountIf => {
                    let slot = operand!(r.index());
                    let pred = if op == Opcode::BatchAggCountIf {
                        Some(operand!(r.index()))
                    } else {
                        None
                    };
                    bpc = r.pos();
                    if let Some(pred) = pred {
                        predicate!(pred);
                    }
                    let result = exec_agg_count(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        1,
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }
                Opcode::BatchAggSum
                | Opcode::BatchAggMin
                | Opcode::BatchAggMax
                | Opcode::BatchAggSumIf
                | Opcode::BatchAggMinIf
                | Opcode::BatchAggMaxIf => {
                    let slot = operand!(r.index());
                    let col = operand!(r.index());
                    let pred = if matches!(
                        op,
                        Opcode::BatchAggSumIf | Opcode::BatchAggMinIf | Opcode::BatchAggMaxIf
                    ) {
                        Some(operand!(r.index()))
                    } else {
                        None
                    };
                    bpc = r.pos();
                    if let Some(pred) = pred {
                        predicate!(pred);
                    }
                    let kind = match op {
                        Opcode::BatchAggSum | Opcode::BatchAggSumIf => AggKind::Sum,
                        Opcode::BatchAggMin | Opcode::BatchAggMinIf => AggKind::Min,
                        _ => AggKind::Max,
                    };
                    let result = exec_agg_f64(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        kind,
                        &[cell_f64(cols, col, child_idx)],
                        None,
                        None,
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }
                Opcode::BatchAggSumI64 | Opcode::BatchAggMinI64 | Opcode::BatchAggMaxI64 => {
                    let slot = operand!(r.index());
                    let col = operand!(r.index());
                    bpc = r.pos();
                    let kind = match op {
                        Opcode::BatchAggSumI64 => AggKind::Sum,
                        Opcode::BatchAggMinI64 => AggKind::Min,
                        _ => AggKind::Max,
                    };
                    let result = exec_agg_i64(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        kind,
                        &[bytes::read_i64(col_at(cols, col as usize), child_idx * 8)],
                        None,
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return self.refuse_aggregate(slot, result);
                    }
                }
                Opcode::BatchScalarLatest => {
                    let slot = operand!(r.index());
                    let val = operand!(r.index());
                    let cmp = operand!(r.index());
                    bpc = r.pos();
                    if !is_scalar_latest_slot(state, slot) {
                        return INVALID_PROGRAM;
                    }
                    let meta = SlotMetaView::read(state, slot);
                    let width = if meta.agg_type_byte(state) == AggType::ScalarU32 as u8 {
                        4
                    } else {
                        8
                    };
                    let start = child_idx as usize * width;
                    let Some(value) = col_at(cols, val as usize).get(start..start + width) else {
                        return ErrorCode::ColumnUnderrun as u32;
                    };
                    let result = exec_scalar_latest(
                        &mut self.undo,
                        delta_mode,
                        state,
                        slot,
                        value,
                        &[cell_f64(cols, cmp, child_idx)],
                        1,
                        None,
                        &mut self.rec.watch,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                }
                Opcode::BatchBitmapAnd
                | Opcode::BatchBitmapOr
                | Opcode::BatchBitmapAndNot
                | Opcode::BatchBitmapXor
                | Opcode::BatchBitmapAndScratch
                | Opcode::BatchBitmapOrScratch
                | Opcode::BatchBitmapAndNotScratch
                | Opcode::BatchBitmapXorScratch => {
                    let target = operand!(r.index());
                    let scratch = matches!(
                        op,
                        Opcode::BatchBitmapAndScratch
                            | Opcode::BatchBitmapOrScratch
                            | Opcode::BatchBitmapAndNotScratch
                            | Opcode::BatchBitmapXorScratch
                    );
                    let source = if scratch {
                        BitmapSource::Scratch
                    } else {
                        BitmapSource::Slot(operand!(r.index()))
                    };
                    bpc = r.pos();
                    let kind = match op {
                        Opcode::BatchBitmapAnd | Opcode::BatchBitmapAndScratch => {
                            BitmapAlgebraOp::And
                        }
                        Opcode::BatchBitmapOr | Opcode::BatchBitmapOrScratch => BitmapAlgebraOp::Or,
                        Opcode::BatchBitmapAndNot | Opcode::BatchBitmapAndNotScratch => {
                            BitmapAlgebraOp::AndNot
                        }
                        _ => BitmapAlgebraOp::Xor,
                    };
                    let result = self.bitmap_algebra(delta_mode, kind, state, target, source);
                    if result != ErrorCode::Ok {
                        return self.signal_growth(target, result);
                    }
                }
                Opcode::BatchMapUpsertLatest | Opcode::BatchMapUpsertLatestTtl => {
                    let (slot, key_col, val_col, ts_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    let Some(cmp_type) = CmpType::from_u8(operand!(r.byte())) else {
                        return INVALID_PROGRAM;
                    };
                    bpc = r.pos();
                    if self
                        .removal_cuts
                        .of(slot)
                        .covers(CutKey::Unary(cell_u32(cols, key_col, child_idx)), row)
                    {
                        continue;
                    }

                    let (cmp_raw, cmp_idx) = if parent_ts_col != NO_PARENT_TS_COL {
                        (col_at(cols, parent_ts_col as usize), parent_idx)
                    } else {
                        (col_at(cols, ts_col as usize), child_idx)
                    };
                    let cmp_val = hashmap_ops::read_cmp_value(cmp_raw, cmp_idx, cmp_type);

                    let meta = SlotMetaView::read(state, slot);
                    let result = hashmap_ops::single_map_upsert(
                        Strategy::Latest,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        cell_u32(cols, key_col, child_idx),
                        cell_u32(cols, val_col, child_idx),
                        cmp_val,
                        cmp_type,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // MAP_UPSERT_FIRST (0x21)
                Opcode::BatchMapUpsertFirst => {
                    let (slot, key_col, val_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    if self
                        .removal_cuts
                        .of(slot)
                        .covers(CutKey::Unary(cell_u32(cols, key_col, child_idx)), row)
                    {
                        continue;
                    }
                    let meta = SlotMetaView::read(state, slot);
                    let result = hashmap_ops::single_map_upsert(
                        Strategy::First,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        cell_u32(cols, key_col, child_idx),
                        cell_u32(cols, val_col, child_idx),
                        0,
                        CmpType::F64,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // MAP_UPSERT_LAST (0x22)
                Opcode::BatchMapUpsertLast => {
                    let (slot, key_col, val_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    if self
                        .removal_cuts
                        .of(slot)
                        .covers(CutKey::Unary(cell_u32(cols, key_col, child_idx)), row)
                    {
                        continue;
                    }
                    let meta = SlotMetaView::read(state, slot);
                    let ttl_cmp = if meta.has_ttl() {
                        cell_f64(cols, meta.timestamp_col(state), child_idx).to_bits()
                    } else {
                        0
                    };
                    let result = hashmap_ops::single_map_upsert(
                        Strategy::Last,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        cell_u32(cols, key_col, child_idx),
                        cell_u32(cols, val_col, child_idx),
                        ttl_cmp,
                        CmpType::F64,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // MAP_UPSERT_LAST_TTL (0x25)
                Opcode::BatchMapUpsertLastTtl => {
                    let (slot, key_col, val_col, ts_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    if self
                        .removal_cuts
                        .of(slot)
                        .covers(CutKey::Unary(cell_u32(cols, key_col, child_idx)), row)
                    {
                        continue;
                    }
                    let (ts_raw, ts_idx) = if parent_ts_col != NO_PARENT_TS_COL {
                        (col_at(cols, parent_ts_col as usize), parent_idx)
                    } else {
                        (col_at(cols, ts_col as usize), child_idx)
                    };
                    let ts_val = hashmap_ops::read_cmp_value(ts_raw, ts_idx, CmpType::F64);

                    let meta = SlotMetaView::read(state, slot);
                    let result = hashmap_ops::single_map_upsert(
                        Strategy::Last,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        cell_u32(cols, key_col, child_idx),
                        cell_u32(cols, val_col, child_idx),
                        ts_val,
                        CmpType::F64,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // MAP_REMOVE (0x23)
                Opcode::BatchMapRemove => {
                    let (slot, key_col) = (operand!(r.index()), operand!(r.index()));
                    bpc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let key = cell_u32(cols, key_col, child_idx);
                    let result = hashmap_ops::single_map_remove(
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        key,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                    if let Err(error) = self.removal_cuts.record(slot, CutKey::Unary(key), row) {
                        return error as u32;
                    }
                }

                // MAP_UPSERT_MAX (0x26) / MIN (0x27)
                Opcode::BatchMapUpsertMax | Opcode::BatchMapUpsertMin => {
                    let (slot, key_col, val_col, cmp_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    let Some(cmp_type) = CmpType::from_u8(operand!(r.byte())) else {
                        return INVALID_PROGRAM;
                    };
                    bpc = r.pos();
                    if self
                        .removal_cuts
                        .of(slot)
                        .covers(CutKey::Unary(cell_u32(cols, key_col, child_idx)), row)
                    {
                        continue;
                    }
                    let strategy = if op == Opcode::BatchMapUpsertMax {
                        Strategy::Max
                    } else {
                        Strategy::Min
                    };
                    let meta = SlotMetaView::read(state, slot);
                    let cmp_val = hashmap_ops::read_cmp_value(
                        col_at(cols, cmp_col as usize),
                        child_idx,
                        cmp_type,
                    );
                    let result = hashmap_ops::single_map_upsert(
                        strategy,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        cell_u32(cols, key_col, child_idx),
                        cell_u32(cols, val_col, child_idx),
                        cmp_val,
                        cmp_type,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // MAP_UPSERT_LATEST_IF (0x28)
                Opcode::BatchMapUpsertLatestIf => {
                    let (slot, key_col, val_col, ts_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    let Some(cmp_type) = CmpType::from_u8(operand!(r.byte())) else {
                        return INVALID_PROGRAM;
                    };
                    let pred_col = operand!(r.index());
                    bpc = r.pos();

                    predicate!(pred_col);
                    if self
                        .removal_cuts
                        .of(slot)
                        .covers(CutKey::Unary(cell_u32(cols, key_col, child_idx)), row)
                    {
                        continue;
                    }

                    let (cmp_raw, cmp_idx) = if parent_ts_col != NO_PARENT_TS_COL {
                        (col_at(cols, parent_ts_col as usize), parent_idx)
                    } else {
                        (col_at(cols, ts_col as usize), child_idx)
                    };
                    let cmp_val = hashmap_ops::read_cmp_value(cmp_raw, cmp_idx, cmp_type);

                    let meta = SlotMetaView::read(state, slot);
                    let result = hashmap_ops::single_map_upsert(
                        Strategy::Latest,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        cell_u32(cols, key_col, child_idx),
                        cell_u32(cols, val_col, child_idx),
                        cmp_val,
                        cmp_type,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // MAP_UPSERT_FIRST_IF (0x29) / LAST_IF (0x2A)
                Opcode::BatchMapUpsertFirstIf | Opcode::BatchMapUpsertLastIf => {
                    let (slot, key_col, val_col, pred_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();

                    predicate!(pred_col);
                    if self
                        .removal_cuts
                        .of(slot)
                        .covers(CutKey::Unary(cell_u32(cols, key_col, child_idx)), row)
                    {
                        continue;
                    }

                    let meta = SlotMetaView::read(state, slot);
                    let (strategy, cmp) = if op == Opcode::BatchMapUpsertFirstIf {
                        (Strategy::First, 0u64)
                    } else {
                        let ttl_cmp = if meta.has_ttl() {
                            cell_f64(cols, meta.timestamp_col(state), child_idx).to_bits()
                        } else {
                            0
                        };
                        (Strategy::Last, ttl_cmp)
                    };
                    let result = hashmap_ops::single_map_upsert(
                        strategy,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        cell_u32(cols, key_col, child_idx),
                        cell_u32(cols, val_col, child_idx),
                        cmp,
                        CmpType::F64,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // MAP_REMOVE_IF (0x2B)
                Opcode::BatchMapRemoveIf => {
                    let (slot, key_col, pred_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    predicate!(pred_col);
                    let meta = SlotMetaView::read(state, slot);
                    let key = cell_u32(cols, key_col, child_idx);
                    let result = hashmap_ops::single_map_remove(
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        key,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                    if let Err(error) = self.removal_cuts.record(slot, CutKey::Unary(key), row) {
                        return error as u32;
                    }
                }

                // MAP_UPSERT_MAX_IF (0x2C) / MIN_IF (0x2D)
                Opcode::BatchMapUpsertMaxIf | Opcode::BatchMapUpsertMinIf => {
                    let (slot, key_col, val_col, cmp_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    let Some(cmp_type) = CmpType::from_u8(operand!(r.byte())) else {
                        return INVALID_PROGRAM;
                    };
                    let pred_col = operand!(r.index());
                    bpc = r.pos();

                    predicate!(pred_col);
                    if self
                        .removal_cuts
                        .of(slot)
                        .covers(CutKey::Unary(cell_u32(cols, key_col, child_idx)), row)
                    {
                        continue;
                    }

                    let strategy = if op == Opcode::BatchMapUpsertMaxIf {
                        Strategy::Max
                    } else {
                        Strategy::Min
                    };
                    let meta = SlotMetaView::read(state, slot);
                    let cmp_val = hashmap_ops::read_cmp_value(
                        col_at(cols, cmp_col as usize),
                        child_idx,
                        cmp_type,
                    );
                    let result = hashmap_ops::single_map_upsert(
                        strategy,
                        delta_mode,
                        state,
                        &meta,
                        slot,
                        cell_u32(cols, key_col, child_idx),
                        cell_u32(cols, val_col, child_idx),
                        cmp_val,
                        cmp_type,
                        &mut self.ctx(),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // SET_INSERT and BITMAP_ADD share the single-element set path.
                Opcode::BatchSetInsert | Opcode::BatchBitmapAdd => {
                    let (slot, elem_col) = (operand!(r.index()), operand!(r.index()));
                    bpc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let ts = if meta.has_ttl() {
                        cell_f64(cols, meta.timestamp_col(state), child_idx)
                    } else {
                        0.0
                    };
                    let result = self.set_insert(
                        delta_mode,
                        state,
                        slot,
                        &[cell_u32(cols, elem_col, child_idx)],
                        meta.has_ttl().then_some(&[ts][..]),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // SET_INSERT_TTL (0x32)
                Opcode::BatchSetInsertTtl => {
                    let (slot, elem_col, ts_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    let ts = if parent_ts_col != NO_PARENT_TS_COL {
                        cell_f64(cols, parent_ts_col, parent_idx)
                    } else {
                        cell_f64(cols, ts_col, child_idx)
                    };
                    let meta = SlotMetaView::read(state, slot);
                    let result = self.set_insert(
                        delta_mode,
                        state,
                        slot,
                        &[cell_u32(cols, elem_col, child_idx)],
                        meta.has_ttl().then_some(&[ts][..]),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // SET_INSERT_IF (0x33)
                Opcode::BatchSetInsertIf => {
                    let (slot, elem_col, pred_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    predicate!(pred_col);
                    let meta = SlotMetaView::read(state, slot);
                    let ts = if meta.has_ttl() {
                        cell_f64(cols, meta.timestamp_col(state), child_idx)
                    } else {
                        0.0
                    };
                    let result = self.set_insert(
                        delta_mode,
                        state,
                        slot,
                        &[cell_u32(cols, elem_col, child_idx)],
                        meta.has_ttl().then_some(&[ts][..]),
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // SET_REMOVE (0x31) / BITMAP_REMOVE (0x35)
                Opcode::BatchSetRemove | Opcode::BatchBitmapRemove => {
                    let (slot, elem_col) = (operand!(r.index()), operand!(r.index()));
                    bpc = r.pos();
                    let result = self.set_remove(
                        delta_mode,
                        state,
                        slot,
                        &[cell_u32(cols, elem_col, child_idx)],
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(slot, result);
                    }
                }

                // STRUCT_MAP_UPSERT_LAST/FIRST/MAX/FIRST_SINCE_RESET/LAST_IF
                // (0x80/0x81/0x82/0x8b/0x8f); 0x8f is a body instruction only.
                Opcode::BatchStructMapUpsertLast
                | Opcode::BatchStructMapUpsertFirst
                | Opcode::BatchStructMapUpsertMax
                | Opcode::BatchStructMapUpsertFirstSinceReset
                | Opcode::BatchStructMapUpsertLastIf => {
                    let operands = &mut self.element_struct_map;
                    if operands.decode_from(&mut r, op).is_none() {
                        return INVALID_PROGRAM;
                    }
                    bpc = operands.end;

                    let smap = match state_init::bind_struct_map_in::<I>(state, operands.slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    if let Err(error) = validate_struct_map_operands(state, &smap, operands) {
                        return error as u32;
                    }
                    let Some(pick) = resolve_struct_map_pick(state, &smap, operands) else {
                        return INVALID_PROGRAM;
                    };
                    let key = cell_u32(cols, operands.key_col, child_idx);
                    if self
                        .removal_cuts
                        .of(operands.slot)
                        .covers(CutKey::Unary(key), row)
                    {
                        continue;
                    }
                    let should_write = match should_write_struct_map_row(
                        state,
                        &smap,
                        key,
                        pick,
                        cols,
                        child_idx,
                        live.as_deref_mut(),
                        cx,
                    ) {
                        Ok(should_write) => should_write,
                        Err(error) => return error as u32,
                    };
                    if should_write {
                        let result = upsert_struct_map_row(
                            &mut self.undo,
                            &mut self.rec,
                            delta_mode,
                            state,
                            &smap,
                            operands.slot,
                            key,
                            operands.vals.cols(),
                            operands.vals.fields(),
                            operands.array_fields(),
                            cols,
                            operands.vals.validity(validity).as_slice(),
                            child_idx,
                            cx,
                        );
                        if result != OK {
                            let slot = operands.slot;
                            return self.growth_of(slot, result);
                        }
                    }
                }

                Opcode::BatchStructMapCountsFold => {
                    let Some(operands) = crate::counts_fold::CountsFoldOp::decode_from(&mut r)
                    else {
                        return INVALID_PROGRAM;
                    };
                    bpc = operands.end;
                    let result = fold_counts_row(
                        &mut self.undo,
                        &mut self.rec,
                        delta_mode,
                        state,
                        &operands,
                        cols,
                        child_idx,
                        row,
                        self.removal_cuts.of(operands.slot),
                        cx,
                    );
                    if result != OK {
                        return self.growth_of(operands.slot, result);
                    }
                }

                // Exact two-lane struct map upsert/remove.
                Opcode::BatchStructMap2UpsertLast | Opcode::BatchStructMap2UpsertLastArrays => {
                    let operands = &mut self.element_struct_map2;
                    if operands.decode_op_from(&mut r, op).is_none() {
                        return INVALID_PROGRAM;
                    }
                    bpc = operands.end;
                    let smap = match state_init::bind_struct_map2_in::<I>(state, operands.slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    if let Err(error) =
                        validate_array_operands(state, &smap.rows(), operands.array_fields())
                    {
                        return error as u32;
                    }
                    if self.removal_cuts.of(operands.slot).covers_pair(
                        cell_u32(cols, operands.key1_col, child_idx),
                        cell_u32(cols, operands.key2_col, child_idx),
                        row,
                    ) {
                        continue;
                    }
                    let result = single_struct_map2_upsert_last(
                        &mut self.undo,
                        &mut self.rec,
                        delta_mode,
                        state,
                        &smap,
                        operands.slot,
                        cell_u32(cols, operands.key1_col, child_idx),
                        cell_u32(cols, operands.key2_col, child_idx),
                        operands.vals.cols(),
                        operands.vals.fields(),
                        operands.array_fields(),
                        cols,
                        operands.vals.validity(validity).as_slice(),
                        child_idx,
                        cx,
                    );
                    if result != ErrorCode::Ok {
                        let slot = operands.slot;
                        return self.signal_growth(slot, result);
                    }
                }
                Opcode::BatchStructMap2UpsertMaxI64x2 | Opcode::BatchStructMap2UpsertMinI64x2 => {
                    let operands = &mut self.element_struct_map2_tuple;
                    if operands.decode_from(&mut r, op).is_none() {
                        return INVALID_PROGRAM;
                    }
                    bpc = operands.end;
                    let smap = match state_init::bind_struct_map2_in::<I>(state, operands.row.slot)
                    {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    if !validate_struct_map2_tuple(state, &smap, operands) {
                        return INVALID_PROGRAM;
                    }
                    if self.removal_cuts.of(operands.row.slot).covers_pair(
                        cell_u32(cols, operands.row.key1_col, child_idx),
                        cell_u32(cols, operands.row.key2_col, child_idx),
                        row,
                    ) {
                        continue;
                    }
                    let result = single_struct_map2_upsert_tuple(
                        &mut self.undo,
                        &mut self.rec,
                        delta_mode,
                        state,
                        &smap,
                        operands,
                        cell_u32(cols, operands.row.key1_col, child_idx),
                        cell_u32(cols, operands.row.key2_col, child_idx),
                        cols,
                        operands.vals().validity(validity).as_slice(),
                        child_idx,
                        cx,
                    );
                    if result != ErrorCode::Ok {
                        let slot = operands.row.slot;
                        return self.signal_growth(slot, result);
                    }
                }
                Opcode::BatchStructMap2Remove => {
                    let (slot, key1_col, key2_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    let smap = match state_init::bind_struct_map2_in::<I>(state, slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    let (key1, key2) = (
                        cell_u32(cols, key1_col, child_idx),
                        cell_u32(cols, key2_col, child_idx),
                    );
                    let result = single_struct_map2_remove(
                        &mut self.undo,
                        &mut self.rec,
                        delta_mode,
                        state,
                        &smap,
                        slot,
                        Key::two(key1, key2),
                        cx,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                    if let Err(error) =
                        self.removal_cuts
                            .record(slot, CutKey::Pair(key1, key2), row)
                    {
                        return error as u32;
                    }
                }
                Opcode::BatchStructMap2RemovePrefix => {
                    let (slot, key1_col) = (operand!(r.index()), operand!(r.index()));
                    bpc = r.pos();
                    let smap = match state_init::bind_struct_map2_in::<I>(state, slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    let key1 = cell_u32(cols, key1_col, child_idx);
                    let result = remove_struct_map2_prefix(
                        &mut self.undo,
                        &mut self.rec,
                        delta_mode,
                        state,
                        &smap,
                        slot,
                        key1,
                        cx,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                    if let Err(error) = self.removal_cuts.record(slot, CutKey::Prefix(key1), row) {
                        return error as u32;
                    }
                }

                Opcode::BatchStructMapRemove => {
                    let (slot, key_col) = (operand!(r.index()), operand!(r.index()));
                    bpc = r.pos();
                    let key = cell_u32(cols, key_col, child_idx);
                    let result = single_struct_map_remove(
                        &mut self.undo,
                        &mut self.rec,
                        delta_mode,
                        state,
                        slot,
                        key,
                        cx,
                    );
                    if result != ErrorCode::Ok {
                        return result as u32;
                    }
                    if let Err(error) = self.removal_cuts.record(slot, CutKey::Unary(key), row) {
                        return error as u32;
                    }
                }
                Opcode::BatchStructMapGuardedUpsertLast => {
                    let operands = &mut self.element_struct_map_guarded;
                    if operands.decode_from(&mut r).is_none() {
                        return INVALID_PROGRAM;
                    }
                    bpc = operands.end;
                    let smap = match state_init::bind_struct_map_in::<I>(state, operands.row.slot) {
                        Ok(map) => map,
                        Err(error) => return error as u32,
                    };
                    if let Err(error) = validate_struct_map_operands(state, &smap, &operands.row) {
                        return error as u32;
                    }
                    if operands.companion_slot == operands.row.slot {
                        return INVALID_PROGRAM;
                    }
                    let companion =
                        match state_init::bind_struct_map_in::<I>(state, operands.companion_slot) {
                            Ok(map) => map,
                            Err(error) => return error as u32,
                        };
                    if let Err(error) =
                        validate_guard_companion(state, &companion, operands.guard_field_idx)
                    {
                        return error as u32;
                    }
                    if self.removal_cuts.of(operands.row.slot).covers(
                        CutKey::Unary(cell_u32(cols, operands.row.key_col, child_idx)),
                        row,
                    ) {
                        continue;
                    }
                    let result = single_struct_map_guarded_upsert_last(
                        &mut self.undo,
                        &mut self.rec,
                        delta_mode,
                        state,
                        operands,
                        &smap,
                        &companion,
                        cell_u32(cols, operands.row.key_col, child_idx),
                        cell_u32(cols, operands.guard_key_col, child_idx),
                        cols,
                        operands.row.vals.validity(validity).as_slice(),
                        child_idx,
                        cx,
                    );
                    if result != OK {
                        let slot = operands.row.slot;
                        return self.growth_of(slot, result);
                    }
                }

                //#region reduce-typed-state.probe-exec
                // STRUCT_MAP_PROBE (0x2e)
                Opcode::BatchStructMapProbe => {
                    let probe_slot = operand!(r.index());
                    let key_col = operand!(r.index());
                    let _miss_mode = operand!(r.byte());
                    let out_slot = operand!(r.index());
                    let num_fields = usize::from(operand!(r.byte()));
                    if num_fields > 32 {
                        return INVALID_PROGRAM;
                    }

                    let mut probe_fis = [0u8; 32];
                    let mut out_fis = [0u8; 32];
                    for f in 0..num_fields {
                        probe_fis[f] = operand!(r.byte());
                        out_fis[f] = operand!(r.byte());
                    }
                    let out_key_col = operand!(r.index());
                    bpc = r.pos();

                    let key = cell_u32(cols, key_col, child_idx);
                    let probe = match state_init::bind_struct_map_in::<I>(state, probe_slot) {
                        Ok(probe) => probe,
                        Err(error) => return error as u32,
                    };
                    let probe_pos = match probe.lookup(state, key, cx) {
                        Ok(found) => found,
                        Err(error) => return error as u32,
                    };
                    let Some(probe_pos) = probe_pos else {
                        // Miss: skip (inner join); 'null' (left join) is
                        // compiler-rejected — treat defensively as skip.
                        continue;
                    };

                    let probe_row = probe.row_off(probe_pos);
                    let out_key = cell_u32(cols, out_key_col, child_idx);
                    if self
                        .removal_cuts
                        .of(out_slot)
                        .covers(CutKey::Unary(out_key), row)
                    {
                        continue;
                    }
                    let result = single_struct_map_upsert_from_probe(
                        &mut self.undo,
                        &mut self.rec,
                        delta_mode,
                        state,
                        out_slot,
                        out_key,
                        &probe,
                        probe_row,
                        &probe_fis[..num_fields],
                        &out_fis[..num_fields],
                        cx,
                    );
                    if result != ErrorCode::Ok {
                        return self.signal_growth(out_slot, result);
                    }
                }
                //#endregion reduce-typed-state.probe-exec

                //#region reduce-typed-state.scatter-exec
                // STRUCT_MAP_PROBE_SCATTER (0x2f)
                Opcode::BatchStructMapProbeScatter => {
                    let probe_slot = operand!(r.index());
                    let key_col = operand!(r.index());
                    let _miss_mode = operand!(r.byte());
                    let route_field_idx = operand!(r.byte());
                    let op_field_idx = operand!(r.byte());
                    let num_routes = usize::from(operand!(r.byte()));
                    if num_routes > MAX_SCATTER_ROUTES {
                        return INVALID_PROGRAM;
                    }

                    let mut route_kinds = [0u8; MAX_SCATTER_ROUTES];
                    let mut route_dest_slots = [0u32; MAX_SCATTER_ROUTES];
                    let mut route_dest_fields = [0u8; MAX_SCATTER_ROUTES];
                    let mut route_out_key_fields = [0u8; MAX_SCATTER_ROUTES];
                    let mut route_v_src_fields = [0u8; MAX_SCATTER_ROUTES];
                    for ri in 0..num_routes {
                        route_kinds[ri] = operand!(r.byte());
                        route_dest_slots[ri] = operand!(r.index());
                        route_dest_fields[ri] = operand!(r.byte());
                        route_out_key_fields[ri] = operand!(r.byte());
                        route_v_src_fields[ri] = operand!(r.byte());
                    }
                    bpc = r.pos();

                    let key = cell_u32(cols, key_col, child_idx);
                    let probe = match state_init::bind_struct_map_in::<I>(state, probe_slot) {
                        Ok(probe) => probe,
                        Err(error) => return error as u32,
                    };
                    for field in [route_field_idx, op_field_idx] {
                        if field >= probe.num_fields
                            || !matches!(
                                probe.field_type(state, field),
                                StructFieldType::UInt32 | StructFieldType::String
                            )
                        {
                            return INVALID_PROGRAM;
                        }
                    }
                    let probe_pos = match probe.lookup(state, key, cx) {
                        Ok(found) => found,
                        Err(error) => return error as u32,
                    };
                    let Some(probe_pos) = probe_pos else {
                        continue;
                    };
                    let probe_row = probe.row_off(probe_pos);

                    let route_off = probe_row + probe.field_offset(state, route_field_idx);
                    let route_ord = bytes::read_u32(state, route_off);
                    if route_ord == SCATTER_SKIP || route_ord as usize >= num_routes {
                        continue; // SKIP / out-of-range → SKIP
                    }

                    let op_off = probe_row + probe.field_offset(state, op_field_idx);
                    let is_retract = bytes::read_u32(state, op_off) != 0;
                    let ri = route_ord as usize;
                    let route_kind = route_kinds[ri];
                    let dest_slot = route_dest_slots[ri];
                    if dest_slot == SCATTER_SKIP && matches!(route_kind, 0 | 1) {
                        continue;
                    }
                    let dest_field_idx = route_dest_fields[ri];
                    let v_src_field_idx = route_v_src_fields[ri];
                    let out_key_field = route_out_key_fields[ri];
                    if out_key_field >= probe.num_fields
                        || !matches!(
                            probe.field_type(state, out_key_field),
                            StructFieldType::UInt32 | StructFieldType::String
                        )
                        || v_src_field_idx >= probe.num_fields
                    {
                        return INVALID_PROGRAM;
                    }
                    let out_key_off = probe_row + probe.field_offset(state, out_key_field);
                    let out_key = bytes::read_u32(state, out_key_off);

                    match route_kind {
                        // kind 0: card-one struct field on the `nodes` map.
                        0 => {
                            let out = match state_init::bind_struct_map_in::<I>(state, dest_slot) {
                                Ok(out) => out,
                                Err(error) => return error as u32,
                            };
                            if dest_field_idx >= out.num_fields
                                || v_src_field_idx >= probe.num_fields
                            {
                                return INVALID_PROGRAM;
                            }
                            let dst_ft = out.field_type(state, dest_field_idx);
                            if dst_ft != probe.field_type(state, v_src_field_idx)
                                || is_arena_field_type(dst_ft)
                            {
                                return INVALID_PROGRAM;
                            }
                            // The source cell is copied out of the probed row before
                            // the output row is touched, so no write reads its own
                            // stale bytes.
                            let fsize = struct_field_size(dst_ft);
                            let src_off = probe_row + probe.field_offset(state, v_src_field_idx);
                            let mut cell = [0u8; 8];
                            cell[..fsize as usize].copy_from_slice(
                                &state[src_off as usize..(src_off + fsize) as usize],
                            );
                            if self
                                .removal_cuts
                                .of(dest_slot)
                                .covers(CutKey::Unary(out_key), row)
                            {
                                continue;
                            }
                            let code = scatter_card_one(
                                &mut self.undo,
                                &mut self.rec,
                                delta_mode,
                                state,
                                &out,
                                dest_slot,
                                out_key,
                                dest_field_idx,
                                &cell,
                                fsize,
                                is_retract,
                                cx,
                            );
                            if code != ErrorCode::Ok {
                                return self.signal_growth(dest_slot, code);
                            }
                        }
                        // kind 1: card-many set — element is the precomputed
                        // interned composite (e, v) read off the probed row.
                        1 => {
                            if dest_slot >= state_num_slots(state)
                                || is_arena_field_type(probe.field_type(state, v_src_field_idx))
                            {
                                return INVALID_PROGRAM;
                            }
                            let meta = SlotMetaView::read(state, dest_slot);
                            if !matches!(meta.slot_type(), SlotType::HashSet | SlotType::Bitmap) {
                                return INVALID_PROGRAM;
                            }
                            let src_off = probe_row + probe.field_offset(state, v_src_field_idx);
                            let v = bytes::read_u32(state, src_off);
                            if is_retract {
                                let result = self.set_remove(delta_mode, state, dest_slot, &[v]);
                                if result != ErrorCode::Ok {
                                    return self.signal_growth(dest_slot, result);
                                }
                            } else {
                                let set_result = self.set_insert(
                                    delta_mode,
                                    state,
                                    dest_slot,
                                    &[v],
                                    meta.has_ttl().then_some(&[0.0][..]),
                                );
                                if set_result != ErrorCode::Ok {
                                    return self.signal_growth(dest_slot, set_result);
                                }
                            }
                        }
                        // kind 2: deferred to Phase 2 — never emitted.
                        _ => return INVALID_PROGRAM,
                    }
                }
                //#endregion reduce-typed-state.scatter-exec

                //#region reduce-typed-state.scatter-element-exec
                // STRUCT_MAP_SCATTER (0x3e) — probe-free attribute-routed
                // dispatch. The FLAT_MAP element already carries the resolved
                // route/op/destination-key/value as columns (the producer
                // resolved them before building the batch), so they are read
                // directly and no intermediate row is staged in a slot. Kind
                // arms, the identical-assert no-op, and the retract-iff-current
                // rule are byte-identical to 0x2f minus the probe.
                Opcode::BatchStructMapScatter => {
                    let route_col = operand!(r.index());
                    let op_col = operand!(r.index());
                    let key_col = operand!(r.index());
                    let num_routes = usize::from(operand!(r.byte()));
                    if num_routes > MAX_SCATTER_ROUTES {
                        return INVALID_PROGRAM;
                    }

                    let mut route_kinds = [0u8; MAX_SCATTER_ROUTES];
                    let mut route_dest_slots = [0u32; MAX_SCATTER_ROUTES];
                    let mut route_dest_fields = [0u8; MAX_SCATTER_ROUTES];
                    let mut route_v_cols = [0u32; MAX_SCATTER_ROUTES];
                    for ri in 0..num_routes {
                        route_kinds[ri] = operand!(r.byte());
                        route_dest_slots[ri] = operand!(r.index());
                        route_dest_fields[ri] = operand!(r.byte());
                        route_v_cols[ri] = operand!(r.index());
                    }
                    bpc = r.pos();

                    let key = cell_u32(cols, key_col, child_idx);
                    if key == EMPTY_KEY || key == TOMBSTONE {
                        continue;
                    }
                    let route_ord = cell_u32(cols, route_col, child_idx);
                    if route_ord == SCATTER_SKIP || route_ord as usize >= num_routes {
                        continue; // SKIP / out-of-range → SKIP
                    }
                    let is_retract = cell_u32(cols, op_col, child_idx) != 0;
                    let ri = route_ord as usize;
                    let route_kind = route_kinds[ri];
                    let dest_slot = route_dest_slots[ri];
                    if dest_slot == SCATTER_SKIP && matches!(route_kind, 0 | 1) {
                        continue;
                    }
                    let dest_field_idx = route_dest_fields[ri];
                    let v_col = route_v_cols[ri];

                    match route_kind {
                        // kind 0: card-one struct field on the `nodes` map.
                        0 => {
                            let out = match state_init::bind_struct_map_in::<I>(state, dest_slot) {
                                Ok(out) => out,
                                Err(error) => return error as u32,
                            };
                            if dest_field_idx >= out.num_fields {
                                return INVALID_PROGRAM;
                            }
                            let dst_ft = out.field_type(state, dest_field_idx);
                            let Some((cell, cell_size)) = scalar_cell_encoded(
                                dst_ft,
                                col_at(cols, v_col as usize),
                                child_idx,
                            ) else {
                                // Array destinations have no column-cell value
                                // form; refuse by name instead of comparing
                                // field bytes against garbage.
                                return INVALID_PROGRAM;
                            };
                            if self
                                .removal_cuts
                                .of(dest_slot)
                                .covers(CutKey::Unary(key), row)
                            {
                                continue;
                            }
                            let code = scatter_card_one(
                                &mut self.undo,
                                &mut self.rec,
                                delta_mode,
                                state,
                                &out,
                                dest_slot,
                                key,
                                dest_field_idx,
                                &cell,
                                cell_size,
                                is_retract,
                                cx,
                            );
                            if code != ErrorCode::Ok {
                                return self.signal_growth(dest_slot, code);
                            }
                        }
                        // kind 1: card-many set — element is the precomputed
                        // interned composite (e, v) read from its column.
                        1 => {
                            if dest_slot >= state_num_slots(state) {
                                return INVALID_PROGRAM;
                            }
                            let meta = SlotMetaView::read(state, dest_slot);
                            if !matches!(meta.slot_type(), SlotType::HashSet | SlotType::Bitmap) {
                                return INVALID_PROGRAM;
                            }
                            let v = cell_u32(cols, v_col, child_idx);
                            if is_retract {
                                let result = self.set_remove(delta_mode, state, dest_slot, &[v]);
                                if result != ErrorCode::Ok {
                                    return self.signal_growth(dest_slot, result);
                                }
                            } else {
                                let set_result = self.set_insert(
                                    delta_mode,
                                    state,
                                    dest_slot,
                                    &[v],
                                    meta.has_ttl().then_some(&[0.0][..]),
                                );
                                if set_result != ErrorCode::Ok {
                                    return self.signal_growth(dest_slot, set_result);
                                }
                            }
                        }
                        // kind 2: deferred to Phase 2 — never emitted.
                        _ => return INVALID_PROGRAM,
                    }
                }
                //#endregion reduce-typed-state.scatter-element-exec

                //#region reduce-typed-state.scatter-element-guarded-exec
                // STRUCT_MAP_SCATTER_GUARDED (0x3f) — 0x3e's routing and
                // write arms behind a per-row transaction guard. The
                // semantics are stated once, on the opcode's declaration;
                // what is here is how they run in one pass.
                //
                // Order of work per element, and why: one probe resolves the
                // guarded row, the guard decides whether the element may act,
                // and the stamp and the kind-0 card write then land in one
                // physical capture of that row. The stamp precedes the card
                // write because an identical assert skips the card write but
                // must still land the guard, or a transaction between the two
                // would write over it.
                Opcode::BatchStructMapScatterGuarded => {
                    let route_col = operand!(r.index());
                    let op_col = operand!(r.index());
                    let key_col = operand!(r.index());
                    let guard_slot = operand!(r.index());
                    let num_guards = usize::from(operand!(r.byte()));
                    let Some(guard) = GuardTuple::decode(&mut r, num_guards) else {
                        return INVALID_PROGRAM;
                    };

                    let num_routes = usize::from(operand!(r.byte()));
                    if num_routes > MAX_SCATTER_ROUTES {
                        return INVALID_PROGRAM;
                    }

                    let mut route_kinds = [0u8; MAX_SCATTER_ROUTES];
                    let mut route_dest_slots = [0u32; MAX_SCATTER_ROUTES];
                    let mut route_dest_fields = [0u8; MAX_SCATTER_ROUTES];
                    let mut route_v_cols = [0u32; MAX_SCATTER_ROUTES];
                    for ri in 0..num_routes {
                        route_kinds[ri] = operand!(r.byte());
                        route_dest_slots[ri] = operand!(r.index());
                        route_dest_fields[ri] = operand!(r.byte());
                        route_v_cols[ri] = operand!(r.index());
                        // The guarded row IS the destination row. A kind-0 route
                        // pointing elsewhere would be a card-one write gated by a
                        // guard no row of its own slot keeps — refused by name
                        // rather than left silently unguarded.
                        if route_kinds[ri] == 0
                            && route_dest_slots[ri] != SCATTER_SKIP
                            && route_dest_slots[ri] != guard_slot
                        {
                            return INVALID_PROGRAM;
                        }
                    }
                    bpc = r.pos();

                    let key = cell_u32(cols, key_col, child_idx);
                    if key == EMPTY_KEY || key == TOMBSTONE {
                        continue;
                    }
                    let route_ord = cell_u32(cols, route_col, child_idx);
                    if route_ord == SCATTER_SKIP || route_ord as usize >= num_routes {
                        continue; // SKIP / out-of-range → SKIP
                    }
                    let is_retract = cell_u32(cols, op_col, child_idx) != 0;
                    let ri = route_ord as usize;
                    let route_kind = route_kinds[ri];
                    let dest_slot = route_dest_slots[ri];
                    if dest_slot == SCATTER_SKIP && matches!(route_kind, 0 | 1) {
                        continue;
                    }
                    let dest_field_idx = route_dest_fields[ri];
                    let v_col = route_v_cols[ri];

                    let guarded = match state_init::bind_struct_map_in::<I>(state, guard_slot) {
                        Ok(guarded) => guarded,
                        Err(error) => return error as u32,
                    };
                    let selected_cell = match route_kind {
                        0 => {
                            if dest_field_idx >= guarded.num_fields {
                                return INVALID_PROGRAM;
                            }
                            let kind = guarded.field_type(state, dest_field_idx);
                            if is_arena_field_type(kind) {
                                return INVALID_PROGRAM;
                            }
                            if let Err(error) = validate_scalar_fields(
                                state,
                                guarded.field_types_off,
                                guarded.num_fields,
                                &[v_col],
                                &[dest_field_idx],
                                cols,
                                &[validity.column(v_col)],
                                child_idx,
                            ) {
                                return error as u32;
                            }
                            let Some(cell) =
                                scalar_cell_encoded(kind, col_at(cols, v_col as usize), child_idx)
                            else {
                                return INVALID_PROGRAM;
                            };
                            Some(cell)
                        }
                        1 => {
                            if dest_slot >= state_num_slots(state)
                                || !matches!(
                                    SlotMetaView::read(state, dest_slot).slot_type(),
                                    SlotType::HashSet | SlotType::Bitmap
                                )
                            {
                                return INVALID_PROGRAM;
                            }
                            None
                        }
                        _ => return INVALID_PROGRAM,
                    };
                    let Some(incoming) = guard.incoming(state, &guarded, cols, child_idx) else {
                        return INVALID_PROGRAM;
                    };
                    // One probe per element. An assert plans its guarded row, found
                    // or new; a retract only looks it up, because removing a value
                    // never creates a row.
                    // An element at or before a removal of its key in this
                    // batch writes nothing to the guarded row that removal
                    // erases: the row reads as absent, so no stamp or card
                    // write lands, and a kind-1 set write is gated as for an
                    // absent row.
                    let target = if self
                        .removal_cuts
                        .of(guard_slot)
                        .covers(CutKey::Unary(key), row)
                    {
                        None
                    } else if is_retract {
                        match guarded.lookup(state, key, cx) {
                            Ok(found) => found.map(RowTarget::Present),
                            Err(error) => return error as u32,
                        }
                    } else {
                        match guarded.plan_upsert(state, key, cx) {
                            Ok(plan) => Some(RowTarget::of(plan)),
                            Err(error) => return self.signal_growth(guard_slot, error),
                        }
                    };
                    let stored = target.filter(|target| !target.is_new()).and_then(|target| {
                        guard.stored(state, &guarded, guarded.row_off(target.pos()))
                    });
                    if guard.loses(&incoming, stored) {
                        continue; // an older transaction writes nothing, by any route
                    }
                    // A retract of an absent row has no row to stamp, and creating
                    // one to remember it would grow the map from keys nothing ever
                    // asserted.
                    let stamp_needed =
                        target.is_some() && !guard.already_stamped(&incoming, stored);
                    let card_changes = match (&target, selected_cell) {
                        (Some(target), Some((cell, cell_size))) => card_one_changes(
                            state,
                            &guarded,
                            target,
                            dest_field_idx,
                            &cell,
                            cell_size,
                            is_retract,
                        ),
                        _ => false,
                    };
                    // Kind 0's stamp and card write share one row capture. Kind 1's
                    // set writes other rows, so the guard's capture is reserved before
                    // the set and the stamp lands only once the set is accepted: a
                    // refused set leaves the guard unstamped.
                    let guard_meta = slot_meta_base(guard_slot);
                    if route_kind == 0 {
                        if let Some(target) = target.filter(|_| stamp_needed || card_changes) {
                            let pos = target.pos();
                            let is_new = target.is_new();
                            let written = journal_row_write(
                                &mut self.undo,
                                &mut self.rec,
                                delta_mode,
                                state,
                                &guarded,
                                guard_slot,
                                key,
                                target,
                                cx,
                                |state: &mut [u8]| {
                                    // The stamp and the card write are one row write:
                                    // they mark the slot once.
                                    let mut flag = 0;
                                    if stamp_needed {
                                        let stamped =
                                            guard.stamp(state, &guarded, pos, cols, child_idx);
                                        if stamped != ErrorCode::Ok {
                                            return stamped;
                                        }
                                        flag |= if is_new {
                                            ChangeFlag::INSERTED
                                        } else {
                                            ChangeFlag::UPDATED
                                        };
                                    }
                                    if let Some((cell, cell_size)) = selected_cell {
                                        flag |= write_card_one(
                                            state,
                                            &guarded,
                                            pos,
                                            dest_field_idx,
                                            &cell,
                                            cell_size,
                                            is_retract,
                                        );
                                    }
                                    if flag != 0 {
                                        mark_meta(state, guard_meta, flag);
                                    }
                                    ErrorCode::Ok
                                },
                            );
                            if written != ErrorCode::Ok {
                                return written as u32;
                            }
                        }
                    } else {
                        // kind 1: card-many set — the element carries the precomputed
                        // interned composite in its column. The set keeps no guard of
                        // its own; the guarded row's guard gates this write too, which
                        // is what makes a stale transaction lose the whole group.
                        // Kind 0 was written above, and the route selection refused
                        // every other kind.
                        let meta = SlotMetaView::read(state, dest_slot);
                        let v = cell_u32(cols, v_col, child_idx);
                        let guard_prior = self.rec.watch.row_prior(
                            state,
                            guard_slot,
                            &guarded.rows(),
                            target
                                .filter(|_| stamp_needed)
                                .and_then(|target| target.held()),
                            cx.strings,
                        );
                        let guard_frame = match target.filter(|_| stamp_needed) {
                            Some(target) => {
                                match self.undo.begin_capture(state, || {
                                    row_capture_ranges(&guarded, guard_slot, &target)
                                }) {
                                    Ok(capture) => Some((target, capture)),
                                    Err(error) => return error as u32,
                                }
                            }
                            None => None,
                        };
                        let set_result = if is_retract {
                            self.set_remove(delta_mode, state, dest_slot, &[v])
                        } else {
                            self.set_insert(
                                delta_mode,
                                state,
                                dest_slot,
                                &[v],
                                meta.has_ttl().then_some(&[0.0][..]),
                            )
                        };
                        let mut guard_result = ErrorCode::Ok;
                        if let Some((target, capture)) = guard_frame {
                            if set_result == ErrorCode::Ok {
                                guard_result =
                                    match apply_planned_row(&guarded, state, key, &target, cx) {
                                        Ok(()) => guard.stamp(
                                            state,
                                            &guarded,
                                            target.pos(),
                                            cols,
                                            child_idx,
                                        ),
                                        Err(error) => error,
                                    };
                                if guard_result == ErrorCode::Ok {
                                    mark_meta(
                                        state,
                                        guard_meta,
                                        if target.is_new() {
                                            ChangeFlag::INSERTED
                                        } else {
                                            ChangeFlag::UPDATED
                                        },
                                    );
                                    self.rec.feed.record_slot(
                                        guard_slot,
                                        Key::one(key),
                                        target.change(),
                                    );
                                    self.rec.watch.record(
                                        state,
                                        guard_slot,
                                        Key::one(key),
                                        target.kind(),
                                        guard_prior,
                                    );
                                }
                            }
                            // Finished even when the set refused: nothing of the guard
                            // changed, so the frame journals nothing.
                            self.undo.finish_capture(delta_mode, state, capture);
                        }
                        if set_result != ErrorCode::Ok {
                            return self.signal_growth(dest_slot, set_result);
                        }
                        if guard_result != ErrorCode::Ok {
                            return guard_result as u32;
                        }
                    }
                }
                //#endregion reduce-typed-state.scatter-element-guarded-exec

                // LIST_APPEND (0x84)
                Opcode::ListAppend => {
                    let (slot, val_col) = (operand!(r.index()), operand!(r.index()));
                    bpc = r.pos();
                    if slot >= state_num_slots(state)
                        || SlotMetaView::read(state, slot).slot_type() != SlotType::OrderedList
                    {
                        return INVALID_PROGRAM;
                    }

                    // Read the repurposed ORDERED_LIST metadata fields directly.
                    let meta_base = slot_meta_base(slot);
                    let slot_offset = bytes::read_u32(state, meta_base + SlotMetaOffset::OFFSET);
                    let capacity = bytes::read_u32(state, meta_base + SlotMetaOffset::CAPACITY);
                    let mut count = bytes::read_u32(state, meta_base + SlotMetaOffset::SIZE);
                    let elem_size = u32::from(bytes::read_u16(
                        state,
                        meta_base + SlotMetaOffset::TTL_SECONDS,
                    ));

                    if count >= capacity {
                        self.needs_growth = Some((slot, GrowthRoom::Rows));
                        return NEEDS_GROWTH;
                    }

                    if !matches!(elem_size, 1 | 4 | 8) {
                        return INVALID_STATE;
                    }
                    let source_width = if elem_size == 8 { 8usize } else { 4usize };
                    let Some(source_offset) = (child_idx as usize).checked_mul(source_width) else {
                        return ErrorCode::ColumnUnderrun as u32;
                    };
                    let Some(source) = col_at(cols, val_col as usize)
                        .get(source_offset..)
                        .and_then(|cells| cells.get(..source_width))
                    else {
                        return ErrorCode::ColumnUnderrun as u32;
                    };
                    let mut cell = [0u8; 8];
                    cell[..source_width].copy_from_slice(source);
                    let Some(write_off) = count
                        .checked_mul(elem_size)
                        .and_then(|offset| slot_offset.checked_add(offset))
                    else {
                        return INVALID_STATE;
                    };
                    let payload_ranges = || {
                        let [flag, seq] = mark_ranges(meta_base);
                        [
                            (write_off, elem_size),
                            (meta_base + SlotMetaOffset::SIZE, 4),
                            flag,
                            seq,
                        ]
                    };
                    let capture = match self.undo.begin_capture(state, payload_ranges) {
                        Ok(capture) => capture,
                        Err(error) => return error as u32,
                    };
                    if elem_size == 1 {
                        state[write_off as usize] = u8::from(
                            u32::from_le_bytes(cell[..4].try_into().expect("four-byte cell")) != 0,
                        );
                    } else {
                        state[write_off as usize..(write_off + elem_size) as usize]
                            .copy_from_slice(&cell[..elem_size as usize]);
                    }

                    count += 1;
                    bytes::write_u32(state, meta_base + SlotMetaOffset::SIZE, count);
                    mark_meta(state, meta_base, ChangeFlag::INSERTED);
                    self.undo.finish_capture(delta_mode, state, capture);
                    // A member is keyed by its position.
                    self.rec.watch.record(
                        state,
                        slot,
                        Key::one(count - 1),
                        ChangeFlag::INSERTED,
                        Prior::Absent,
                    );
                }

                // LIST_APPEND_STRUCT (0x85)
                Opcode::ListAppendStruct => {
                    let slot = operand!(r.index());
                    let num_vals = usize::from(operand!(r.byte()));
                    let vals = &mut self.element_list_vals;
                    if vals.decode_into(&mut r, num_vals, 0).is_none() {
                        return INVALID_PROGRAM;
                    }
                    bpc = r.pos();
                    let (vc, fi) = (vals.cols(), vals.fields());
                    let valid = vals.validity(validity);
                    if slot >= state_num_slots(state)
                        || SlotMetaView::read(state, slot).slot_type() != SlotType::OrderedList
                    {
                        return INVALID_PROGRAM;
                    }

                    let meta_base = slot_meta_base(slot);
                    let slot_offset = bytes::read_u32(state, meta_base + SlotMetaOffset::OFFSET);
                    let capacity = bytes::read_u32(state, meta_base + SlotMetaOffset::CAPACITY);
                    let mut count = bytes::read_u32(state, meta_base + SlotMetaOffset::SIZE);
                    let num_fields = state[(meta_base + SlotMetaOffset::AGG_TYPE) as usize];
                    let row_size = u32::from(bytes::read_u16(
                        state,
                        meta_base + SlotMetaOffset::TTL_SECONDS,
                    ));
                    if let Err(error) = validate_scalar_fields(
                        state,
                        slot_offset,
                        num_fields,
                        vc,
                        fi,
                        cols,
                        valid.as_slice(),
                        child_idx,
                    ) {
                        return error as u32;
                    }

                    if count >= capacity {
                        self.needs_growth = Some((slot, GrowthRoom::Rows));
                        return NEEDS_GROWTH;
                    }

                    let descriptor_size = align8(u32::from(num_fields));
                    let rows_base = slot_offset + descriptor_size;
                    let Some(row_off) = count
                        .checked_mul(row_size)
                        .and_then(|offset| rows_base.checked_add(offset))
                    else {
                        return INVALID_STATE;
                    };
                    let payload_ranges = || {
                        let [flag, seq] = mark_ranges(meta_base);
                        [
                            (row_off, row_size),
                            (meta_base + SlotMetaOffset::SIZE, 4),
                            flag,
                            seq,
                        ]
                    };
                    let capture = match self.undo.begin_capture(state, payload_ranges) {
                        Ok(capture) => capture,
                        Err(error) => return error as u32,
                    };

                    write_struct_list_row(
                        state,
                        slot_offset,
                        num_fields,
                        row_off,
                        row_size,
                        vc,
                        fi,
                        cols,
                        valid.as_slice(),
                        child_idx,
                    );

                    count += 1;
                    bytes::write_u32(state, meta_base + SlotMetaOffset::SIZE, count);
                    mark_meta(state, meta_base, ChangeFlag::INSERTED);
                    self.undo.finish_capture(delta_mode, state, capture);
                    self.rec.watch.record(
                        state,
                        slot,
                        Key::one(count - 1),
                        ChangeFlag::INSERTED,
                        Prior::Absent,
                    );
                }

                // FLAT_MAP (0xE1)
                Opcode::FlatMap => {
                    let offsets_col = operand!(r.index());
                    let inner_parent_ts_col = operand!(r.index());
                    // A widened FLAT_MAP carries its widened inner body
                    // behind a u32 length.
                    let Ok(inner_body_len) = usize::try_from(operand!(r.u32())) else {
                        return INVALID_PROGRAM;
                    };
                    let inner_body = operand!(r.bytes(inner_body_len));
                    bpc = r.pos();

                    let start = cell_u32(cols, offsets_col, child_idx);
                    let end = cell_u32(cols, offsets_col, child_idx + 1);

                    for j in start..end {
                        let result = self.execute_element_opcodes(
                            delta_mode,
                            state,
                            inner_body,
                            cols,
                            validity,
                            j,
                            child_idx,
                            row,
                            inner_parent_ts_col,
                            live.as_deref_mut(),
                            cx,
                        );
                        if result != OK {
                            return result;
                        }
                    }
                }

                // NESTED_SET_INSERT (0x90)
                Opcode::NestedSetInsert => {
                    let (slot, outer_key_col, elem_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let plan = match nested::prepare_nested_set_insert(
                        state,
                        &meta,
                        cell_u32(cols, outer_key_col, child_idx),
                        cell_u32(cols, elem_col, child_idx),
                        &mut self.nested_scratch,
                    ) {
                        Ok(plan) => plan,
                        Err(error) => return self.signal_growth(slot, error),
                    };
                    let capture = match self.undo.begin_capture(plan.state(), || plan.ranges()) {
                        Ok(capture) => capture,
                        Err(error) => return error as u32,
                    };
                    let marks = plan.marks();
                    let (state, _) = plan.apply();
                    self.undo.finish_capture(delta_mode, state, capture);
                    // An inner container write names no key of the slot; one
                    // that changed nothing marked and logs nothing.
                    if marks {
                        self.rec.changed_whole(state, slot);
                    }
                }

                // NESTED_MAP_UPSERT_LAST (0x92)
                Opcode::NestedMapUpsertLast => {
                    let (slot, outer_key_col, inner_key_col, val_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let plan = match nested::prepare_nested_map_upsert_last(
                        state,
                        &meta,
                        cell_u32(cols, outer_key_col, child_idx),
                        cell_u32(cols, inner_key_col, child_idx),
                        cell_u32(cols, val_col, child_idx),
                        &mut self.nested_scratch,
                    ) {
                        Ok(plan) => plan,
                        Err(error) => return self.signal_growth(slot, error),
                    };
                    let capture = match self.undo.begin_capture(plan.state(), || plan.ranges()) {
                        Ok(capture) => capture,
                        Err(error) => return error as u32,
                    };
                    let marks = plan.marks();
                    let (state, _) = plan.apply();
                    self.undo.finish_capture(delta_mode, state, capture);
                    // An inner container write names no key of the slot; one
                    // that changed nothing marked and logs nothing.
                    if marks {
                        self.rec.changed_whole(state, slot);
                    }
                }

                // NESTED_LIST_APPEND_STRUCT (0x93)
                Opcode::NestedListAppendStruct => {
                    let slot = operand!(r.index());
                    let outer_key_col = operand!(r.index());
                    let num_vals = usize::from(operand!(r.byte()));
                    let vals = &mut self.element_list_vals;
                    if vals.decode_into(&mut r, num_vals, 0).is_none() {
                        return INVALID_PROGRAM;
                    }
                    bpc = r.pos();
                    let (vc, fi) = (vals.cols(), vals.fields());
                    let valid = vals.validity(validity);
                    if slot >= state_num_slots(state) {
                        return INVALID_PROGRAM;
                    }
                    let meta = SlotMetaView::read(state, slot);
                    if meta.slot_type() != SlotType::Nested {
                        return INVALID_PROGRAM;
                    }
                    let prefix = nested::read_nested_prefix(state, meta.offset);
                    if prefix.inner_type != SlotType::OrderedList {
                        return INVALID_PROGRAM;
                    }
                    let Some(key_end) = child_idx.checked_add(1).and_then(|n| n.checked_mul(4))
                    else {
                        return ErrorCode::ColumnUnderrun as u32;
                    };
                    let key_bytes = col_at(cols, outer_key_col as usize);
                    if key_end as usize > key_bytes.len() {
                        return ErrorCode::ColumnUnderrun as u32;
                    }
                    let outer_key = bytes::read_u32(key_bytes, child_idx * 4);
                    let desc_off = nested::NestedPrefix::descriptor_offset(meta.offset);
                    if let Err(error) = validate_scalar_fields(
                        state,
                        desc_off,
                        prefix.num_fields,
                        vc,
                        fi,
                        cols,
                        valid.as_slice(),
                        child_idx,
                    ) {
                        return error as u32;
                    }
                    let plan = match nested::prepare_nested_list_append_struct(
                        state,
                        &meta,
                        outer_key,
                        &mut self.nested_scratch,
                    ) {
                        Ok(plan) => plan,
                        Err(error) => return self.signal_growth(slot, error),
                    };
                    let capture = match self.undo.begin_capture(plan.state(), || plan.ranges()) {
                        Ok(capture) => capture,
                        Err(error) => return error as u32,
                    };
                    let marks = plan.marks();
                    let row_off = plan.list_row_offset().unwrap_or_else(|| {
                        columine_types::die!("invariant: list append plan carries row offset")
                    });
                    let (state, _) = plan.apply();
                    write_struct_list_row(
                        state,
                        desc_off,
                        prefix.num_fields,
                        row_off,
                        u32::from(prefix.row_size),
                        vc,
                        fi,
                        cols,
                        valid.as_slice(),
                        child_idx,
                    );
                    self.undo.finish_capture(delta_mode, state, capture);
                    // An inner container write names no key of the slot; one
                    // that changed nothing marked and logs nothing.
                    if marks {
                        self.rec.changed_whole(state, slot);
                    }
                }

                // NESTED_AGG_UPDATE (0x95)
                Opcode::NestedAggUpdate => {
                    let (slot, outer_key_col, val_col) = (
                        operand!(r.index()),
                        operand!(r.index()),
                        operand!(r.index()),
                    );
                    bpc = r.pos();
                    let meta = SlotMetaView::read(state, slot);
                    let plan = match nested::prepare_nested_agg_update(
                        state,
                        &meta,
                        cell_u32(cols, outer_key_col, child_idx),
                        // The value's eight bytes, at the inner aggregate's lane.
                        bytes::read_u64(col_at(cols, val_col as usize), child_idx * 8),
                        &mut self.nested_scratch,
                    ) {
                        Ok(plan) => plan,
                        Err(error) => return self.refuse_aggregate(slot, error),
                    };
                    let capture = match self.undo.begin_capture(plan.state(), || plan.ranges()) {
                        Ok(capture) => capture,
                        Err(error) => return error as u32,
                    };
                    let marks = plan.marks();
                    let (state, _) = plan.apply();
                    self.undo.finish_capture(delta_mode, state, capture);
                    // An inner container write names no key of the slot; one
                    // that changed nothing marked and logs nothing.
                    if marks {
                        self.rec.changed_whole(state, slot);
                    }
                }

                _ => return INVALID_PROGRAM,
            }
        }
        OK
    }

    // =========================================================================
    // Undo-log surface

    /// Grow only a committed image, for the room its refusal lacked
    /// ([`Self::needs_growth_room`]). The owner of a speculative window must
    /// roll back and end that window, grow, then retry the full window.
    pub fn grow_state(
        &mut self,
        old_state: &[u8],
        new_state: &mut [u8],
        slot: u32,
        room: GrowthRoom,
    ) -> Result<(), ErrorCode> {
        if self.undo.enabled {
            return Err(ErrorCode::NeedsGrowth);
        }
        state_init::grow_state_in::<I>(old_state, new_state, slot, room)
    }

    /// Seal a committed image ([`crate::seal::seal_state`]): every struct map's
    /// bytes become a function of its keys, rows and capacity alone, and a TTL
    /// slot's eviction index a function of its live entries. Like
    /// growth, sealing has no journal, so it is refused while a speculative
    /// window is open.
    pub fn seal_state<S: InternBytes + ?Sized>(
        &mut self,
        state: &mut [u8],
        strings: &S,
    ) -> Result<(), ErrorCode> {
        if self.undo.enabled {
            return Err(ErrorCode::SpeculationActive);
        }
        crate::seal::seal_state(state, strings, &mut self.keys)
    }

    /// Begin an inactive speculation window over an admitted image span.
    /// An active window must be ended first; refusal changes no journal state.
    ///
    /// The window's change-flag savepoint is backed here. A memory that cannot
    /// back it does not refuse the opening: the window opens already refused
    /// with `OutOfMemory`, so its first write answers that refusal before it
    /// writes, as any refused window does, and ending it clears the refusal.
    /// Opening a window therefore fails only on its arguments.
    ///
    /// ```
    /// use columine_types::types::ErrorCode;
    /// let mut vm = columine_vm::vm::Vm::default();
    /// let before = vm.undo_status();
    /// assert_eq!(vm.undo_enable(&[]), Err(ErrorCode::InvalidState));
    /// assert_eq!(vm.undo_status(), before);
    /// ```
    pub fn undo_enable(&mut self, state: &[u8]) -> Result<(), ErrorCode> {
        if self.undo.enabled {
            return Err(ErrorCode::SpeculationActive);
        }
        let state_size = u32::try_from(state.len()).map_err(|_| ErrorCode::InvalidState)?;
        let (slots, _) = state_init::state_geometry::<I>(state)?;
        let u = &mut self.undo;
        debug_assert!(u.saved_marks.is_empty());
        let backed = u.saved_marks.try_reserve(slots as usize + 1).is_ok();
        u.enabled = true;
        u.entries.clear();
        u.redo.clear();
        u.redo_active = false;
        u.delta_count = 0;
        u.out_of_memory = !backed;
        u.overflowed = false;
        u.export_start = 0;
        u.export_count = 0;
        u.export_undo.clear();
        u.export_redo.clear();
        u.generation = next_generation();
        u.capture_depth = 0;
        u.reserved_entries = 0;
        u.capture_scratch.clear();
        u.capture_ranges.clear();
        u.ttl_batch_scratch.reset();
        u.erase_scratch.ranges.clear();
        u.erase_scratch.payload_ranges.clear();
        u.saved_marks.clear();
        u.state_size = state_size;
        Ok(())
    }

    /// Return the current undo checkpoint position, or
    /// [`UNDO_POSITION_OVERFLOWED`] while the window is overflowed.
    pub fn undo_checkpoint(&self) -> u32 {
        if self.undo.overflowed {
            UNDO_POSITION_OVERFLOWED
        } else {
            self.undo.count()
        }
    }

    /// Roll back to a checkpoint, restoring the state and change flags.
    ///
    /// An overflowed window first restores its shadow, which undoes every
    /// write it did not record, then replays its records in reverse; the
    /// state is then exactly the savepoint's image, so the overflow ends and
    /// the window records again.
    pub fn undo_rollback(
        &mut self,
        state: &mut [u8],
        checkpoint_pos: u32,
    ) -> Result<u32, ErrorCode> {
        let size = self.undo.rollback_to(state, checkpoint_pos)?;
        self.rec.watch.settle(state);
        Ok(size)
    }

    /// End the speculative window and retain only reusable journal storage.
    pub fn undo_commit(&mut self) {
        let u = &mut self.undo;
        u.capture_depth = 0;
        u.reserved_entries = 0;
        u.capture_scratch.clear();
        u.capture_ranges.clear();
        u.ttl_batch_scratch.reset();
        u.generation = next_generation();
        u.entries.clear();
        u.redo.clear();
        u.redo_active = false;
        u.delta_count = 0;
        u.out_of_memory = false;
        u.overflowed = false;
        u.export_start = 0;
        u.export_count = 0;
        u.export_undo.clear();
        u.export_redo.clear();
        u.saved_marks.clear();
        u.enabled = false;
    }

    /// Whether the window passed its record budget and holds a shadow: some of
    /// its writes are covered by the shadow, not by records.
    pub fn undo_has_overflow(&self) -> bool {
        self.undo.overflowed
    }

    /// How many whole state images this VM has copied since it was made: an
    /// overflow's shadow, the restore of a shadow on rollback, and a capacity
    /// dry run on a copy (`specs/columine/12-capacity-dry-run.md` §2).
    pub fn image_copies(&self) -> u64 {
        self.undo.image_copies
    }

    /// The open window's records in write order, each the bytes one write
    /// replaced at its absolute offset: undoing them in reverse
    /// ([`rollback_entry`]) over the written image restores the image the
    /// window opened on, so they name every byte the window changed. A host
    /// that keeps a fact derived from the image current reads them before it
    /// ends the window, instead of rescanning the image. `None` while no
    /// window is open, or once it overflowed: its writes since are covered by
    /// the shadow, not by records.
    pub fn undo_records(&self) -> Option<&[FlatUndoEntry]> {
        (self.undo.enabled && !self.undo.overflowed).then_some(self.undo.entries.as_slice())
    }

    /// The refusal the window holds, if the memory could not back its journal
    /// or shadow: `OutOfMemory`. A host names the operator's next move from it.
    pub fn undo_refusal(&self) -> Option<ErrorCode> {
        self.undo.out_of_memory.then_some(ErrorCode::OutOfMemory)
    }

    /// Observe a journal without being able to reset its live window or refusal.
    ///
    /// External consumers cannot disable logging:
    /// ```compile_fail,E0616
    /// let mut vm = columine_vm::vm::Vm::default();
    /// vm.undo.enabled = false;
    /// ```
    ///
    /// They cannot clear a refusal:
    /// ```compile_fail,E0616
    /// let mut vm = columine_vm::vm::Vm::default();
    /// vm.undo.out_of_memory = false;
    /// ```
    ///
    /// They cannot change the journal's image extent:
    /// ```compile_fail,E0616
    /// let mut vm = columine_vm::vm::Vm::default();
    /// vm.undo.state_size = 0;
    /// ```
    pub fn undo_status(&self) -> UndoStatus {
        UndoStatus {
            enabled: self.undo.enabled,
            overflow: self.undo.overflowed,
            refused: self.undo.out_of_memory,
            checkpoint: self.undo_checkpoint(),
            delta_count: self.undo.delta_count(),
        }
    }

    /// Observe lazy redo admission without exposing mutable journal storage.
    pub fn undo_redo_lane_status(&self) -> RedoLaneStatus {
        RedoLaneStatus {
            active: self.undo.redo_active,
            entries: self.undo.redo.len(),
            capacity: self.undo.redo.capacity(),
        }
    }

    // =========================================================================
    // Delta export and apply
    // =========================================================================

    /// Export exactly the requested complete paired range, serializing both
    /// lanes. Refuse an invalid range, any undo-only record, or storage that
    /// cannot be backed (`OutOfMemory`) before changing the previous export.
    pub fn delta_export_segment(&mut self, from_pos: u32, to_pos: u32) -> Result<u32, ErrorCode> {
        let u = &mut self.undo;
        if from_pos > to_pos || to_pos > u.count() {
            return Err(ErrorCode::InvalidState);
        }
        if from_pos != to_pos {
            if !u.redo_active {
                return Err(ErrorCode::DeltaLaneMismatch);
            }
            let redo = u
                .redo
                .get(from_pos as usize..to_pos as usize)
                .ok_or(ErrorCode::InvalidState)?;
            if redo.iter().any(Option::is_none) {
                return Err(ErrorCode::DeltaLaneMismatch);
            }
        }
        let count = to_pos - from_pos;
        let len = (count * FLAT_UNDO_ENTRY_SIZE) as usize;
        back_export(&mut u.export_undo, len)?;
        back_export(&mut u.export_redo, len)?;
        // An empty range reads no lane: a window without a redo lane exports
        // it as empty, as the lane checks above let it.
        let range = from_pos as usize..to_pos as usize;
        let (undo, redo) = if range.is_empty() {
            (&[][..], &[][..])
        } else {
            (
                u.entries
                    .get(range.clone())
                    .ok_or(ErrorCode::InvalidState)?,
                u.redo.get(range).ok_or(ErrorCode::InvalidState)?,
            )
        };
        serialize_entries(&mut u.export_undo, undo.iter().copied().map(Some));
        serialize_entries(&mut u.export_redo, redo.iter().copied());
        u.export_start = from_pos;
        u.export_count = count;
        Ok(count)
    }

    /// The exported undo lane as serialized 24-byte entries.
    pub fn delta_export_undo(&self) -> &[u8] {
        &self.undo.export_undo
    }

    /// The exported redo lane as serialized 24-byte entries.
    pub fn delta_export_redo(&self) -> &[u8] {
        &self.undo.export_redo
    }

    /// Return the byte length of the exported delta segment.
    pub fn delta_export_len_bytes(&self) -> u32 {
        self.undo.export_count * FLAT_UNDO_ENTRY_SIZE
    }

    /// Reverse-apply an undo segment only after its complete preflight.
    pub fn delta_apply_rollback_segment(
        &mut self,
        state: &mut [u8],
        undo_segment: &[u8],
        entry_size: u32,
    ) -> Result<u32, ErrorCode> {
        let size = u32::try_from(state.len()).map_err(|_| ErrorCode::InvalidState)?;
        Vm::delta_required_state_size(undo_segment, entry_size, size)?;
        let count = undo_segment.len() / FLAT_UNDO_ENTRY_SIZE as usize;
        for i in (0..count).rev() {
            let row = &undo_segment
                [i * FLAT_UNDO_ENTRY_SIZE as usize..(i + 1) * FLAT_UNDO_ENTRY_SIZE as usize];
            if row.iter().all(|byte| *byte == 0) {
                continue;
            }
            let entry = parse_entry(undo_segment, i)?;
            rollback_entry(state, &entry)?;
        }
        // A rollback restores an earlier state of this history: the log
        // settles as for an undo rollback.
        self.rec.watch.settle(state);
        Ok(size)
    }

    /// Forward-apply a redo segment; entries move the state toward the target.
    pub fn delta_apply_rollforward_segment(
        &mut self,
        state: &mut [u8],
        redo_segment: &[u8],
        entry_size: u32,
    ) -> Result<u32, ErrorCode> {
        let size = u32::try_from(state.len()).map_err(|_| ErrorCode::InvalidState)?;
        Vm::delta_required_state_size(redo_segment, entry_size, size)?;
        let count = redo_segment.len() / FLAT_UNDO_ENTRY_SIZE as usize;
        for i in 0..count {
            let row = &redo_segment
                [i * FLAT_UNDO_ENTRY_SIZE as usize..(i + 1) * FLAT_UNDO_ENTRY_SIZE as usize];
            if row.iter().all(|byte| *byte == 0) {
                continue;
            }
            let entry = parse_entry(redo_segment, i)?;
            rollback_entry(state, &entry)?;
        }
        // These writes reached no recording site: each watched slot they
        // moved logs one whole-slot entry.
        self.rec.watch.record_unseen(state);
        Ok(size)
    }
}

/// The delta helpers that read no VM: family-independent, they live on the
/// default `Vm` so `Vm::delta_export_entry_size` and
/// `Vm::delta_required_state_size` name them.
impl Vm {
    /// Return the serialized size of one delta entry.
    pub const fn delta_export_entry_size() -> u32 {
        FLAT_UNDO_ENTRY_SIZE
    }

    /// Validate a serialized delta before mutation. Physical entries cannot
    /// address outside the image that owns this stable-layout segment.
    pub fn delta_required_state_size(
        segment: &[u8],
        entry_size: u32,
        initial_size: u32,
    ) -> Result<u32, ErrorCode> {
        if entry_size != FLAT_UNDO_ENTRY_SIZE
            || !segment.len().is_multiple_of(FLAT_UNDO_ENTRY_SIZE as usize)
        {
            return Err(ErrorCode::InvalidState);
        }
        for row in segment.as_chunks::<{ FLAT_UNDO_ENTRY_SIZE as usize }>().0 {
            if row.iter().all(|byte| *byte == 0) {
                continue;
            }
            let entry = FlatUndoEntry::read_from(row).ok_or(ErrorCode::InvalidState)?;
            if entry.op == FlatUndoOp::StateBytes
                && (!(1..=8).contains(&entry.pad1)
                    || entry
                        .key
                        .checked_add(u32::from(entry.pad1))
                        .is_none_or(|end| end > initial_size))
            {
                return Err(ErrorCode::InvalidState);
            }
        }
        Ok(initial_size)
    }
}

/// Back `len` bytes of an export lane without touching its contents: a
/// refusal leaves the previous export whole.
fn back_export(lane: &mut Vec<u8>, len: usize) -> Result<(), ErrorCode> {
    match len.checked_sub(lane.len()) {
        Some(more) if lane.capacity() < len => lane
            .try_reserve_exact(more)
            .map_err(|_| ErrorCode::OutOfMemory),
        _ => Ok(()),
    }
}

/// Serialize `entries` into `lane`, whose storage is already backed; an
/// absent redo record is written as zeroes.
fn serialize_entries(lane: &mut Vec<u8>, entries: impl Iterator<Item = Option<FlatUndoEntry>>) {
    lane.clear();
    for entry in entries {
        let mut encoded = [0u8; FLAT_UNDO_ENTRY_SIZE as usize];
        if let Some(entry) = entry {
            entry.write_to(&mut encoded);
        }
        debug_assert!(
            lane.capacity() - lane.len() >= encoded.len(),
            "export storage must be backed before serializing"
        );
        lane.extend_from_slice(&encoded);
    }
}

fn parse_entry(segment: &[u8], i: usize) -> Result<FlatUndoEntry, ErrorCode> {
    let start = i
        .checked_mul(FLAT_UNDO_ENTRY_SIZE as usize)
        .ok_or(ErrorCode::InvalidState)?;
    let encoded = segment
        .get(start..)
        .and_then(|row| row.first_chunk::<{ FLAT_UNDO_ENTRY_SIZE as usize }>())
        .ok_or(ErrorCode::InvalidState)?;
    FlatUndoEntry::read_from(encoded).ok_or(ErrorCode::InvalidState)
}

// =============================================================================
// Read and iteration exports
// =============================================================================

/// The ascending cursor rule shared by every reader iterator. `current` lies in
/// `0..=capacity`; `capacity` itself is the terminal end and is returned as a
/// success. A position past it is a corrupted cursor, refused as
/// [`ErrorCode::InvalidState`]. `step` yields the successor of a cursor that is
/// still below the end, from `current + 1`.
fn cursor_step(
    current: u32,
    capacity: u32,
    step: impl FnOnce(u32) -> u32,
) -> Result<u32, ErrorCode> {
    if current > capacity {
        return Err(ErrorCode::InvalidState);
    }
    if current == capacity {
        return Ok(capacity);
    }
    Ok(step(current + 1))
}

/// Whether a key cell holds data; `EMPTY_KEY` and `TOMBSTONE` mark dead cells.
fn is_live_key(key: u32) -> bool {
    key != EMPTY_KEY && key != TOMBSTONE
}

/// The key of live cell `pos` in a `capacity`-cell key lane. The iteration end,
/// any position past it, and a dead cell are [`ErrorCode::InvalidState`].
fn live_key_at(state: &[u8], lane: u32, capacity: u32, pos: u32) -> Result<u32, ErrorCode> {
    if pos >= capacity {
        return Err(ErrorCode::InvalidState);
    }
    let key = bytes::read_u32(state, lane + pos * 4);
    if is_live_key(key) {
        Ok(key)
    } else {
        Err(ErrorCode::InvalidState)
    }
}

/// A bound HASHMAP slot. It borrows the state image immutably for its whole life.
///
/// [`CheckedMap::bind`] validates the image geometry once through
/// [`state_init::bind_slot`]. Every method then reuses the bound table's probe and
/// live-cell walk on those same bytes, so nothing is copied or decoded.
#[derive(Clone, Copy, Debug)]
pub struct CheckedMap<'a> {
    state: &'a [u8],
    keys: u32,
    values: u32,
    capacity: u32,
}

impl<'a> CheckedMap<'a> {
    /// Bind HASHMAP `slot`. A slot index past the state's slot count, or a slot of
    /// another kind, is [`ErrorCode::InvalidSlot`]. Malformed geometry is
    /// [`ErrorCode::InvalidState`]. Absence is an `Ok` answer from [`Self::get`].
    pub fn bind(state: &'a [u8], slot: u32) -> Result<Self, ErrorCode> {
        Self::bind_in::<HashIndex>(state, slot)
    }

    /// [`Self::bind`] in an image of key-index family `I`.
    pub fn bind_in<I: KeyIndex>(state: &'a [u8], slot: u32) -> Result<Self, ErrorCode> {
        let meta = state_init::bind_slot_in::<I>(state, slot)?;
        if meta.slot_type() != SlotType::HashMap {
            return Err(ErrorCode::InvalidSlot);
        }
        Ok(Self {
            state,
            keys: meta.offset,
            values: meta.offset + meta.capacity * 4,
            capacity: meta.capacity,
        })
    }

    /// The element capacity, which is also the ascending iteration end.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// The value mapped to `key`, or `None` when absent. A mapped `u32::MAX` is
    /// `Some(u32::MAX)`, never absence. Sentinel keys are never present.
    pub fn get(&self, key: u32) -> Option<u32> {
        hash_table::find_key(self.state, self.keys, self.capacity, key)
            .map(|pos| bytes::read_u32(self.state, self.values + pos * 4))
    }

    /// The first live cell, or [`Self::capacity`] when the map is empty.
    pub fn iter_start(&self) -> u32 {
        hash_table::next_live_key(self.state, self.keys, self.capacity, 0)
    }

    /// The next live cell after `current`; `capacity` is the terminal value.
    /// `current > capacity` is [`ErrorCode::InvalidState`].
    pub fn iter_next(&self, current: u32) -> Result<u32, ErrorCode> {
        cursor_step(current, self.capacity, |from| {
            hash_table::next_live_key(self.state, self.keys, self.capacity, from)
        })
    }

    /// The key and value of live cell `pos`, packed as `(value << 32) | key`.
    /// A dead cell or `pos >= capacity` is [`ErrorCode::InvalidState`].
    pub fn iter_get(&self, pos: u32) -> Result<u64, ErrorCode> {
        let key = live_key_at(self.state, self.keys, self.capacity, pos)?;
        let value = bytes::read_u32(self.state, self.values + pos * 4);
        Ok((u64::from(value) << 32) | u64::from(key))
    }
}

/// A bound HASHSET or BITMAP slot. It borrows the state image immutably for its
/// whole life.
///
/// `capacity` is the slot's element capacity and the ascending iteration end. A
/// HASHSET walks its live key cells. A BITMAP walks ranks `0..cardinality` over
/// the borrowed native image: `bind` validates that image once, so membership and
/// rank reads never meet a malformed payload, and `false` always means absence.
#[derive(Clone, Copy, Debug)]
pub struct CheckedSet<'a> {
    state: &'a [u8],
    capacity: u32,
    members: SetMembers<'a>,
}

#[derive(Clone, Copy, Debug)]
enum SetMembers<'a> {
    /// HASHSET: the key lane at the slot offset.
    Keys { lane: u32 },
    /// BITMAP: the borrowed image (`None` is the empty set) and the cardinality
    /// the slot records, which `bind` has checked against that image.
    Ranks {
        image: Option<BitmosaicView<'a>>,
        cardinality: u32,
    },
}

impl<'a> CheckedSet<'a> {
    /// Bind HASHSET or BITMAP `slot`. A slot index past the slot count, or a slot
    /// of another kind, is [`ErrorCode::InvalidSlot`]. For a BITMAP, a malformed
    /// image, a payload cardinality that differs from the slot size, or a
    /// cardinality above the element capacity is [`ErrorCode::InvalidState`],
    /// never an empty set.
    pub fn bind(state: &'a [u8], slot: u32) -> Result<Self, ErrorCode> {
        Self::bind_in::<HashIndex>(state, slot)
    }

    /// [`Self::bind`] in an image of key-index family `I`.
    pub fn bind_in<I: KeyIndex>(state: &'a [u8], slot: u32) -> Result<Self, ErrorCode> {
        let meta = state_init::bind_slot_in::<I>(state, slot)?;
        let members = match meta.slot_type() {
            SlotType::HashSet => SetMembers::Keys { lane: meta.offset },
            SlotType::Bitmap => {
                let bytes = get_bitmap_storage(&meta).serialized_data(state)?;
                let image =
                    BitmosaicView::open_verified(bytes).map_err(|_| ErrorCode::InvalidState)?;
                let cardinality = meta.size(state);
                if image.len() != u64::from(cardinality) || cardinality > meta.capacity {
                    return Err(ErrorCode::InvalidState);
                }
                SetMembers::Ranks {
                    image: Some(image),
                    cardinality,
                }
            }
            _ => return Err(ErrorCode::InvalidSlot),
        };
        Ok(Self {
            state,
            capacity: meta.capacity,
            members,
        })
    }

    /// The element capacity, which is also the ascending iteration end.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Whether `elem` is a member. A malformed BITMAP was refused at [`Self::bind`],
    /// so `false` is always a genuine absence.
    pub fn contains(&self, elem: u32) -> bool {
        match self.members {
            SetMembers::Keys { lane } => {
                hash_table::find_key(self.state, lane, self.capacity, elem).is_some()
            }
            SetMembers::Ranks { image, .. } => image.is_some_and(|view| view.contains(elem)),
        }
    }

    /// Rank `0` when the set is non-empty, otherwise [`Self::capacity`]. For a
    /// HASHSET this is the first live cell.
    pub fn iter_start(&self) -> u32 {
        match self.members {
            SetMembers::Keys { lane } => {
                hash_table::next_live_key(self.state, lane, self.capacity, 0)
            }
            SetMembers::Ranks { cardinality, .. } => {
                if cardinality == 0 {
                    self.capacity
                } else {
                    0
                }
            }
        }
    }

    /// The next position after `current`; `capacity` is the terminal value. For a
    /// BITMAP, a rank in `cardinality..capacity` is [`ErrorCode::InvalidState`], as
    /// is any position past `capacity`.
    pub fn iter_next(&self, current: u32) -> Result<u32, ErrorCode> {
        match self.members {
            SetMembers::Keys { lane } => cursor_step(current, self.capacity, |from| {
                hash_table::next_live_key(self.state, lane, self.capacity, from)
            }),
            SetMembers::Ranks { cardinality, .. } => {
                if current >= cardinality && current < self.capacity {
                    return Err(ErrorCode::InvalidState);
                }
                cursor_step(current, self.capacity, |next| {
                    if next < cardinality {
                        next
                    } else {
                        self.capacity
                    }
                })
            }
        }
    }

    /// The element of live HASHSET cell or BITMAP rank `pos`. A dead cell, a rank
    /// at or past the cardinality, or a HASHSET position at or past `capacity` is
    /// [`ErrorCode::InvalidState`].
    pub fn iter_get(&self, pos: u32) -> Result<u32, ErrorCode> {
        match self.members {
            SetMembers::Keys { lane } => live_key_at(self.state, lane, self.capacity, pos),
            SetMembers::Ranks { image, cardinality } => {
                if pos >= cardinality {
                    return Err(ErrorCode::InvalidState);
                }
                image
                    .and_then(|view| view.select(u64::from(pos)))
                    .ok_or(ErrorCode::InvalidState)
            }
        }
    }
}

/// The answer of a [`HashIndex`] read, which never refuses.
fn hash_read<T>(read: Result<T, ErrorCode>) -> T {
    read.unwrap_or_else(|_| columine_types::die!("invariant: a HashIndex read never refuses"))
}

/// A bound unary STRUCT_MAP slot of key-index family `I`. It borrows the
/// state image immutably for its whole life.
///
/// [`CheckedStructMap::bind`] validates the slot geometry and row layout once
/// through [`state_init::bind_slot`]. `row` and the iterators read the same keys
/// and rows through the bound [`StructMapSlot`]. Row offsets are absolute.
/// Iteration follows the family's order: ascending cells for [`HashIndex`].
#[derive(Clone, Copy, Debug)]
pub struct CheckedStructMap<'a, I: KeyIndex = HashIndex> {
    state: &'a [u8],
    view: StructMapSlot<I>,
}

impl<'a, I: KeyIndex> CheckedStructMap<'a, I> {
    /// Bind STRUCT_MAP `slot` of an image of family `I`. A slot index past the
    /// slot count, or a slot of another kind, is [`ErrorCode::InvalidSlot`].
    /// Malformed geometry, a row layout that disagrees with the field
    /// descriptor, or another family's header is [`ErrorCode::InvalidState`].
    pub fn bind_in(state: &'a [u8], slot: u32) -> Result<Self, ErrorCode> {
        if state_init::bind_slot_in::<I>(state, slot)?.slot_type() != SlotType::StructMap {
            return Err(ErrorCode::InvalidSlot);
        }
        Ok(Self {
            state,
            view: StructMapSlot::bind_in(state, slot),
        })
    }

    /// The element capacity, which is also the iteration end.
    pub fn capacity(&self) -> u32 {
        self.view.capacity
    }

    /// The absolute offset of the row stored under `key`, or `None` when absent.
    pub fn row_in<S: InternBytes + ?Sized>(
        &self,
        key: u32,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Result<Option<u32>, ErrorCode> {
        Ok(self
            .view
            .lookup(self.state, key, cx)?
            .map(|pos| self.view.row_off(pos)))
    }

    /// The first live row in the family's order, or [`Self::capacity`] when
    /// the map is empty.
    pub fn iter_start_in<S: InternBytes + ?Sized>(
        &self,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Result<u32, ErrorCode> {
        Ok(I::first(self.state, self.view.index(), cx)?.unwrap_or(self.view.capacity))
    }

    /// The live row after `current` in the family's order; `capacity` is the
    /// terminal value. `current > capacity` is [`ErrorCode::InvalidState`].
    pub fn iter_next_in<S: InternBytes + ?Sized>(
        &self,
        current: u32,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Result<u32, ErrorCode> {
        let capacity = self.view.capacity;
        if current > capacity {
            return Err(ErrorCode::InvalidState);
        }
        if current == capacity {
            return Ok(capacity);
        }
        Ok(I::next(self.state, self.view.index(), current, cx)?.unwrap_or(capacity))
    }

    /// The key of live row `pos`. A dead row or `pos >= capacity` is
    /// [`ErrorCode::InvalidState`].
    pub fn iter_key(&self, pos: u32) -> Result<u32, ErrorCode> {
        self.view
            .key_at(self.state, pos)
            .ok_or(ErrorCode::InvalidState)
    }
}

/// The [`HashIndex`] reader's entry points, which take no resolver.
impl<'a> CheckedStructMap<'a> {
    /// Bind STRUCT_MAP `slot`; see [`Self::bind_in`].
    pub fn bind(state: &'a [u8], slot: u32) -> Result<Self, ErrorCode> {
        Self::bind_in(state, slot)
    }

    /// The absolute offset of the row stored under `key`, or `None` when absent.
    pub fn row(&self, key: u32) -> Option<u32> {
        hash_read(crate::struct_map::hash_call(|cx| self.row_in(key, cx)))
    }

    /// The first live cell, or [`Self::capacity`] when the map is empty.
    pub fn iter_start(&self) -> u32 {
        hash_read(crate::struct_map::hash_call(|cx| self.iter_start_in(cx)))
    }

    /// The next live cell after `current`; `capacity` is the terminal value.
    /// `current > capacity` is [`ErrorCode::InvalidState`].
    pub fn iter_next(&self, current: u32) -> Result<u32, ErrorCode> {
        crate::struct_map::hash_call(|cx| self.iter_next_in(current, cx))
    }
}

/// A bound exact-pair STRUCT_MAP2 slot of key-index family `I`. It borrows
/// the state image immutably for its whole life.
#[derive(Clone, Copy, Debug)]
pub struct CheckedStructMap2<'a, I: KeyIndex = HashIndex> {
    state: &'a [u8],
    view: StructMap2Slot<I>,
}

impl<'a, I: KeyIndex> CheckedStructMap2<'a, I> {
    /// Bind STRUCT_MAP2 `slot` of an image of family `I`, with the same
    /// refusals as [`CheckedStructMap::bind_in`].
    pub fn bind_in(state: &'a [u8], slot: u32) -> Result<Self, ErrorCode> {
        if state_init::bind_slot_in::<I>(state, slot)?.slot_type() != SlotType::StructMap2 {
            return Err(ErrorCode::InvalidSlot);
        }
        Ok(Self {
            state,
            view: StructMap2Slot::bind_in(state, slot),
        })
    }

    /// The element capacity, which is also the iteration end.
    pub fn capacity(&self) -> u32 {
        self.view.capacity
    }

    /// The absolute offset of the row stored under the exact pair, or `None`.
    pub fn row_in<S: InternBytes + ?Sized>(
        &self,
        key1: u32,
        key2: u32,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Result<Option<u32>, ErrorCode> {
        Ok(self
            .view
            .lookup(self.state, key1, key2, cx)?
            .map(|pos| self.view.row_off(pos)))
    }

    /// The first live row in the family's order, or [`Self::capacity`].
    pub fn iter_start_in<S: InternBytes + ?Sized>(
        &self,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Result<u32, ErrorCode> {
        Ok(I::first(self.state, self.view.index(), cx)?.unwrap_or(self.view.capacity))
    }

    /// The live row after `current` in the family's order; `capacity` is the
    /// terminal value. `current > capacity` is [`ErrorCode::InvalidState`].
    pub fn iter_next_in<S: InternBytes + ?Sized>(
        &self,
        current: u32,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Result<u32, ErrorCode> {
        let capacity = self.view.capacity;
        if current > capacity {
            return Err(ErrorCode::InvalidState);
        }
        if current == capacity {
            return Ok(capacity);
        }
        Ok(I::next(self.state, self.view.index(), current, cx)?.unwrap_or(capacity))
    }

    /// The first key of live row `pos`. A dead row or `pos >= capacity` is
    /// [`ErrorCode::InvalidState`].
    pub fn iter_key1(&self, pos: u32) -> Result<u32, ErrorCode> {
        self.view
            .key_at(self.state, pos)
            .map(|(key1, _)| key1)
            .ok_or(ErrorCode::InvalidState)
    }

    /// The second key of live row `pos`, with the same refusals.
    pub fn iter_key2(&self, pos: u32) -> Result<u32, ErrorCode> {
        self.view
            .key_at(self.state, pos)
            .map(|(_, key2)| key2)
            .ok_or(ErrorCode::InvalidState)
    }

    /// The authoritative row offset for one live iterator position.
    pub fn iter_row(&self, pos: u32) -> Result<u32, ErrorCode> {
        self.view
            .key_at(self.state, pos)
            .map(|_| self.view.row_off(pos))
            .ok_or(ErrorCode::InvalidState)
    }
}

/// The [`HashIndex`] reader's entry points, which take no resolver.
impl<'a> CheckedStructMap2<'a> {
    /// Bind STRUCT_MAP2 `slot`; see [`Self::bind_in`].
    pub fn bind(state: &'a [u8], slot: u32) -> Result<Self, ErrorCode> {
        Self::bind_in(state, slot)
    }

    /// The absolute offset of the row stored under the exact pair, or `None`.
    pub fn row(&self, key1: u32, key2: u32) -> Option<u32> {
        hash_read(crate::struct_map::hash_call(|cx| {
            self.row_in(key1, key2, cx)
        }))
    }

    /// The first live cell, or [`Self::capacity`] when the map is empty.
    pub fn iter_start(&self) -> u32 {
        hash_read(crate::struct_map::hash_call(|cx| self.iter_start_in(cx)))
    }

    /// The next live cell after `current`; `capacity` is the terminal value.
    /// `current > capacity` is [`ErrorCode::InvalidState`].
    pub fn iter_next(&self, current: u32) -> Result<u32, ErrorCode> {
        crate::struct_map::hash_call(|cx| self.iter_next_in(current, cx))
    }
}

#[cfg(test)]
mod tests {
    use super::Vm;
    use crate::state_init::{DEFAULT_ACCEPTED_PROGRAM_MAGICS, calculate_state_size, init_state};
    use columine_types::PROGRAM_MAGIC;
    use columine_types::types::ErrorCode;
    use columine_types::types::{AggType, Opcode, SlotType};

    /// A state holding one COUNT aggregate slot.
    fn count_state() -> Vec<u8> {
        let init = [
            Opcode::SlotDef as u8,
            0,
            SlotType::Aggregate as u8,
            AggType::Count as u8,
            0,
            Opcode::Halt as u8,
        ];
        let reduce = [Opcode::Halt as u8];
        let mut prog = vec![0u8; 32];
        prog.extend(PROGRAM_MAGIC.to_le_bytes());
        prog.extend([2, 0, 0, 0]);
        prog.extend(1u32.to_le_bytes());
        prog.extend(0u32.to_le_bytes());
        prog.extend(6u32.to_le_bytes());
        prog.extend(1u32.to_le_bytes());
        prog.extend(init);
        prog.extend(reduce);
        let size = calculate_state_size(&prog, DEFAULT_ACCEPTED_PROGRAM_MAGICS).expect("admitted");
        let mut state = vec![0u8; usize::try_from(size).expect("size fits usize")];
        init_state(&mut state, &prog, DEFAULT_ACCEPTED_PROGRAM_MAGICS).expect("init_state");
        state
    }

    /// A journal that is not recording does no capture work: its range plan
    /// is never built, and ranges a recording window would refuse (past the
    /// image, overlapping) open no frame and are not even checked, so an
    /// unjournaled batch pays one branch per capture. An external writer's
    /// ranges are still checked.
    #[test]
    fn an_unrecorded_capture_does_no_work() {
        let mut state = count_state();
        let len = u32::try_from(state.len()).unwrap();
        let unchecked = [(0, 8), (4, 8), (len, 1)];
        let planned = core::cell::Cell::new(0u32);
        let plan = || {
            planned.set(planned.get() + 1);
            unchecked
        };
        let mut vm = Vm::default();
        let capture = vm
            .undo
            .begin_capture(&state, plan)
            .expect("no work, no refusal");
        assert!(capture.frame.is_none());
        assert_eq!(planned.get(), 0, "an unrecorded capture builds no plan");
        vm.undo.finish_capture(false, &state, capture);
        assert_eq!(
            vm.capture_mutation(false, &mut state, &unchecked, |_| ()),
            Err(ErrorCode::InvalidState),
            "an external writer's ranges are checked even unrecorded"
        );

        vm.undo_enable(&state).expect("window opens");
        assert_eq!(
            vm.undo.begin_capture(&state, plan).err(),
            Some(ErrorCode::InvalidState),
            "a recording window checks every range"
        );
        assert_eq!(planned.get(), 1, "a recording window builds its plan once");
    }

    /// Generations are unique across journals: a frame begun in one VM's
    /// window cannot be finished by another VM's window over the same image,
    /// even though both windows opened at the same point.
    #[test]
    #[should_panic(expected = "another undo window")]
    fn a_capture_cannot_finish_in_another_journal() {
        let state = count_state();
        let mut a = Vm::default();
        let mut b = Vm::default();
        a.undo_enable(&state).expect("window a opens");
        b.undo_enable(&state).expect("window b opens");
        let ranges = [(0, 4)];
        let capture = a
            .undo
            .begin_capture(&state, || &ranges)
            .expect("capture begins");
        // B's own open frame gives it the depth A's frame carries, so only the
        // generation tells the two windows apart.
        let _open_in_b = b
            .undo
            .begin_capture(&state, || &[])
            .expect("b opens a frame");
        b.undo.finish_capture(false, &state, capture);
    }
}
