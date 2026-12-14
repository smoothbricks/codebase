//! Batch capacity admission: before a batch's first write, decide whether it
//! can run out of slot capacity, so a host without a journal never replays a
//! batch over its own partial mutations. A batch the admission cannot clear
//! answers `NEEDS_GROWTH` with the state exactly as it was.
//!
//! Three tiers, each paid only when the one before cannot clear a slot:
//!
//! 1. A bound from the program and the batch's row count, in O(instructions):
//!    every keyed insert can add at most one new key per execution, a list
//!    append one entry per execution, and a bitmap's image is bounded by
//!    [`bitmosaic::patched_len_bound`] over the members it can add or touch.
//!    No row is read.
//! 2. For the slots tier 1 cannot clear, the same walk reading the rows,
//!    in O(rows): a keyed insert counts only rows whose key the slot does not
//!    already hold, so a batch of updates costs nothing; struct-map array
//!    arenas and list appends count their exact executions, and nested
//!    containers their exact arena demand ([`crate::nested::batch_demand`]).
//! 3. For anything still open (bitmap algebra past its bound, counts folds,
//!    scatters routed by stored rows), the batch runs once in place under a
//!    savepoint of the VM's journal and is rolled back
//!    (`specs/columine/12-capacity-dry-run.md` §2); only where the journal
//!    could not undo it without a copy does it run on one copy of the image.
//!    The VM is deterministic, so that run answers exactly; there is no
//!    second model of any opcode's capacity rule.
//!
//! Every bound is an upper bound on what execution can admit: removals and
//! updates are never credited, and a key absent before the batch is counted
//! once per row that names it.

use crate::bitmap_ops::{BitmapEnv, get_bitmap_storage};
use crate::element_body::{OperandSink, envelope_body, walk_operands};
use crate::hashmap_ops::bind_slot_map;
use crate::hashset_ops::bind_slot_set;
use crate::key_index::{InternBytes, KeyCx, KeyIndex};
use crate::meta::SlotMetaView;
use crate::scratch::ScratchDemand;
use crate::state_init;
use crate::struct_map::{ArenaRegion, StructMap2Slot, StructMapSlot};
use bitmosaic::{BitmosaicView, patched_len_bound};
use columine_types::operand::Operands;
use columine_types::types::{
    EMPTY_KEY, Opcode, SCATTER_SKIP, SlotType, StructFieldType, TOMBSTONE, arena_elem_size,
    state_num_slots,
};

/// Container nesting a reduce section may reach; the input planner and the
/// source walker keep the same bound.
const MAX_DEPTH: usize = 64;

/// How each batch was admitted, counted for the life of the VM.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CapacityCounts {
    /// Cleared by the row-count bound.
    pub bound: u64,
    /// Cleared by reading the rows.
    pub probed: u64,
    /// Decided by a dry run that fit.
    pub dry_run_fit: u64,
    /// Refused with `NEEDS_GROWTH` before any write.
    pub refused: u64,
    /// Walks over a reduce program's instructions: one per program
    /// admission decoded, however many batches and slots read it.
    pub program_walks: u64,
}

/// What admission decided without running the batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Admission {
    /// No slot can run out of capacity.
    Fits,
    /// Only a dry run can decide.
    DryRun,
    /// Admission's own working memory could not be backed; the batch is
    /// refused before any write.
    OutOfMemory,
}

/// Retained admission storage: no allocation after its high-water mark.
#[derive(Debug, Default)]
pub(crate) struct CapacityScratch {
    demand: Vec<Demand>,
    touched: Vec<u32>,
    operands: Vec<u32>,
    /// The reduce code `effects` was decoded from. A batch over the same
    /// code replays them: one comparison instead of decoding every
    /// instruction again.
    program: Vec<u8>,
    /// Tier 1's capacity effects of `program` in program order, each with
    /// whether it runs over the whole batch (outside every `FLAT_MAP`).
    effects: Vec<(Effect, bool)>,
    /// Tier 2's reading of `program`: each effect with the domain and
    /// operands it runs over, in program order.
    sites: Vec<Site>,
    /// The `FOR_EACH` match ids the sites' domains name, end to end.
    site_ids: Vec<u8>,
    /// The `FLAT_MAP` offsets columns the sites' domains name, end to end.
    site_flats: Vec<u32>,
    /// Each site's instruction operands, end to end.
    site_operands: Vec<u32>,
    /// Tier 2's `(outer, inner)` keys of one nested slot.
    pairs: Vec<(u32, u32)>,
    pub(crate) counts: CapacityCounts,
    /// The working memory the last batch admitted by tiers 1 and 2 needs;
    /// a dry run grows scratch itself.
    pub(crate) scratch: ScratchDemand,
    /// Set when admission could not back its own storage.
    out_of_memory: bool,
}

/// One slot's demand. `units` are new keys, members or entries; `touches`
/// bitmap members a batch can add or remove; `bytes` arena bytes.
#[derive(Clone, Copy, Debug, Default)]
struct Demand {
    units: u64,
    touches: u64,
    bytes: u64,
    /// The part of `units`/`touches` bitmap algebra contributes: it reads
    /// slot cardinalities, not rows, so tier 2 carries it over.
    algebra_units: u64,
    algebra_touches: u64,
    touched: bool,
    /// A nested slot's verdict, which only tier 2 reaches.
    nested: Option<bool>,
    /// Tier 1 has no bound; tier 2 reads the rows.
    rows: bool,
    /// Neither bound applies; only a dry run decides.
    opaque: bool,
}

/// Collects one instruction's operands in wire order; raw spans are skipped.
struct Collect<'a>(&'a mut Vec<u32>);

impl OperandSink for Collect<'_> {
    fn index(&mut self, value: u32) {
        self.0.push(value);
    }

    fn byte(&mut self, value: u8) {
        self.0.push(u32::from(value));
    }

    fn raw(&mut self, _: &[u8]) {}
}

/// The rows one instruction runs over.
#[derive(Clone, Copy)]
struct Domain<'p> {
    /// `FOR_EACH`'s type column and match ids, or the whole batch.
    for_each: Option<(u32, &'p [u8])>,
    /// Offsets columns of the enclosing `FLAT_MAP`s, outermost first.
    flat: &'p [u32],
}

impl Domain<'_> {
    const TOP: Domain<'static> = Domain {
        for_each: None,
        flat: &[],
    };

    fn flat_maps(&self) -> &[u32] {
        self.flat
    }
}

/// One capacity effect of a decoded program with what tier 2 reads it over:
/// its domain's \`FOR_EACH\` type column and match ids, its \`FLAT_MAP\` offsets
/// columns and its instruction's operands, as ranges of the scratch's pools.
#[derive(Clone, Debug)]
struct Site {
    effect: Effect,
    for_each: Option<(u32, core::ops::Range<usize>)>,
    flat: core::ops::Range<usize>,
    operands: core::ops::Range<usize>,
}

/// A capacity effect of one instruction, as admission reads it.
#[derive(Clone, Copy, Debug)]
enum Effect {
    /// One new key per execution whose key cell the slot lacks.
    Key { slot: u32, col: u32 },
    /// One new pair per execution.
    Pair { slot: u32, col1: u32, col2: u32 },
    /// One bitmap member per execution leaves (no growth for a hash set).
    Remove { slot: u32, col: u32 },
    /// One list entry per execution.
    Entry { slot: u32 },
    /// One struct-map row per execution plus its array bytes.
    Arena { slot: u32, col: u32 },
    /// One new pair per execution plus its array bytes.
    PairArena { slot: u32, col1: u32, col2: u32 },
    /// A counts fold: one struct-map row per execution whose key the slot
    /// lacks, and a copy of that execution's init frame (its
    /// `init_offsets` cell span) for every row whose `field` holds no
    /// frame yet; a held frame folds in place.
    Counts {
        slot: u32,
        col: u32,
        field: u32,
        init_offsets: u32,
    },
    /// Slot-to-slot bitmap algebra: `source` is `None` for the scratch image.
    Algebra {
        target: u32,
        source: Option<u32>,
        adds: bool,
        removes: bool,
    },
    /// Keyed by a route column: route `route` of the instruction names
    /// `slot`, and its key is `col` (a kind-1 route's value column).
    Routed {
        slot: u32,
        route_col: u32,
        route: u32,
        key_col: u32,
        col: u32,
    },
    /// One nested container mutation per execution: `inner_col` is unused
    /// for aggregates.
    Nested {
        slot: u32,
        outer_col: u32,
        inner_col: u32,
        inner: SlotType,
    },
    /// Only a dry run decides this slot.
    Opaque { slot: u32 },
    /// Remove predicate-selected stored rows without admitting new keys.
    Sweep { slot: u32 },
    /// A removal keyed by `col` (key1 for a pair or prefix): its slot only
    /// shrinks, and each execution records one cut (`removal_cut`).
    Cut { slot: u32, col: u32 },
}

impl Effect {
    fn slot(self) -> u32 {
        match self {
            Effect::Key { slot, .. }
            | Effect::Pair { slot, .. }
            | Effect::PairArena { slot, .. }
            | Effect::Remove { slot, .. }
            | Effect::Entry { slot }
            | Effect::Arena { slot, .. }
            | Effect::Counts { slot, .. }
            | Effect::Routed { slot, .. }
            | Effect::Nested { slot, .. }
            | Effect::Sweep { slot }
            | Effect::Cut { slot, .. }
            | Effect::Opaque { slot } => slot,
            Effect::Algebra { target, .. } => target,
        }
    }

    /// The write this effect makes, as the removal order reads it: a
    /// production folds rows into its slot, a cut removes keys from it. A
    /// set or bitmap removal, a stored-row sweep and a removing algebra
    /// record no cut and fold no row.
    fn write(self) -> Option<SlotWrite> {
        match self {
            Effect::Cut { slot, .. } => Some(SlotWrite::Cut(slot)),
            Effect::Key { slot, .. }
            | Effect::Pair { slot, .. }
            | Effect::PairArena { slot, .. }
            | Effect::Entry { slot }
            | Effect::Arena { slot, .. }
            | Effect::Counts { slot, .. }
            | Effect::Routed { slot, .. }
            | Effect::Nested { slot, .. }
            | Effect::Opaque { slot } => Some(SlotWrite::Produce(slot)),
            Effect::Algebra {
                target, adds: true, ..
            } => Some(SlotWrite::Produce(target)),
            Effect::Remove { .. } | Effect::Sweep { .. } | Effect::Algebra { .. } => None,
        }
    }
}

/// What one instruction does to one slot, as the removal order reads it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SlotWrite {
    /// The instruction can insert or rewrite rows of the slot.
    Produce(u32),
    /// The instruction removes keys of the slot and records their cuts.
    Cut(u32),
}

fn cell(cols: &[&[u8]], col: u32, row: u32) -> Option<u32> {
    let at = usize::try_from(row).ok()?.checked_mul(4)?;
    let bytes = cols
        .get(usize::try_from(col).ok()?)?
        .get(at..at.checked_add(4)?)?;
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}

fn cells(cols: &[&[u8]], col: u32) -> u64 {
    usize::try_from(col)
        .ok()
        .and_then(|col| cols.get(col))
        .and_then(|col| u64::try_from(col.len() / 4).ok())
        .unwrap_or(0)
}

fn is_sentinel(key: u32) -> bool {
    key == EMPTY_KEY || key == TOMBSTONE
}

/// Decode the capacity effects of one instruction into `out`.
fn effects(op: Opcode, o: &[u32], out: &mut impl FnMut(Effect)) -> Option<()> {
    let at = |i: usize| o.get(i).copied();
    match op {
        Opcode::BatchMapUpsertLatest
        | Opcode::BatchMapUpsertLatestTtl
        | Opcode::BatchMapUpsertFirst
        | Opcode::BatchMapUpsertLast
        | Opcode::BatchMapUpsertLastTtl
        | Opcode::BatchMapUpsertMax
        | Opcode::BatchMapUpsertMin
        | Opcode::BatchMapUpsertLatestIf
        | Opcode::BatchMapUpsertFirstIf
        | Opcode::BatchMapUpsertLastIf
        | Opcode::BatchMapUpsertMaxIf
        | Opcode::BatchMapUpsertMinIf
        | Opcode::BatchSetInsert
        | Opcode::BatchSetInsertTtl
        | Opcode::BatchSetInsertIf
        | Opcode::BatchBitmapAdd => out(Effect::Key {
            slot: at(0)?,
            col: at(1)?,
        }),
        Opcode::BatchSetRemove | Opcode::BatchBitmapRemove => out(Effect::Remove {
            slot: at(0)?,
            col: at(1)?,
        }),
        Opcode::BatchBitmapAnd
        | Opcode::BatchBitmapOr
        | Opcode::BatchBitmapAndNot
        | Opcode::BatchBitmapXor => out(Effect::Algebra {
            target: at(0)?,
            source: Some(at(1)?),
            adds: matches!(op, Opcode::BatchBitmapOr | Opcode::BatchBitmapXor),
            removes: !matches!(op, Opcode::BatchBitmapOr),
        }),
        Opcode::BatchBitmapAndScratch
        | Opcode::BatchBitmapOrScratch
        | Opcode::BatchBitmapAndNotScratch
        | Opcode::BatchBitmapXorScratch => out(Effect::Algebra {
            target: at(0)?,
            source: None,
            adds: matches!(
                op,
                Opcode::BatchBitmapOrScratch | Opcode::BatchBitmapXorScratch
            ),
            removes: !matches!(op, Opcode::BatchBitmapOrScratch),
        }),
        Opcode::BatchStructMapUpsertLast
        | Opcode::BatchStructMapUpsertFirst
        | Opcode::BatchStructMapUpsertMax
        | Opcode::BatchStructMapUpsertFirstSinceReset
        | Opcode::BatchStructMapUpsertLastIf => {
            // slot, key, num_vals, (col, field) × num_vals, num_arrays, ...
            let (slot, col) = (at(0)?, at(1)?);
            let num_vals = usize::try_from(at(2)?).ok()?;
            let num_arrays = at(3 + 2 * num_vals)?;
            if num_arrays == 0 {
                out(Effect::Key { slot, col });
            } else {
                out(Effect::Arena { slot, col });
            }
        }
        // Init frames charged for absent rows and clear fields alike.
        // slot, key column, VO field, init offsets, init bytes, ...
        Opcode::BatchStructMapCountsFold => out(Effect::Counts {
            slot: at(0)?,
            col: at(1)?,
            field: at(2)?,
            init_offsets: at(3)?,
        }),
        Opcode::StructMapSweep => out(Effect::Sweep { slot: at(0)? }),
        // A removal only shrinks its slot: slot, key (key1) column. Each
        // execution records one cut.
        Opcode::BatchStructMapRemove
        | Opcode::BatchStructMap2Remove
        | Opcode::BatchStructMap2RemovePrefix
        | Opcode::BatchMapRemove
        | Opcode::BatchMapRemoveIf => out(Effect::Cut {
            slot: at(0)?,
            col: at(1)?,
        }),
        Opcode::BatchStructMapGuardedUpsertLast => {
            // slot, companion, key, guard_key, guard_field, num_vals,
            // (col, field) × num_vals, num_arrays, ... The companion only
            // shrinks; admission charges the destination like an upsert, an
            // upper bound the guard can only lower.
            let (slot, col) = (at(0)?, at(2)?);
            let num_vals = usize::try_from(at(5)?).ok()?;
            let num_arrays = at(6 + 2 * num_vals)?;
            if num_arrays == 0 {
                out(Effect::Key { slot, col });
            } else {
                out(Effect::Arena { slot, col });
            }
        }
        Opcode::BatchStructMap2UpsertLast
        | Opcode::BatchStructMap2UpsertMaxI64x2
        | Opcode::BatchStructMap2UpsertMinI64x2 => {
            out(Effect::Pair {
                slot: at(0)?,
                col1: at(1)?,
                col2: at(2)?,
            });
        }
        Opcode::BatchStructMap2UpsertLastArrays => {
            // slot, key1, key2, num_vals, (col, field) × num_vals, num_arrays, ...
            let (slot, col1, col2) = (at(0)?, at(1)?, at(2)?);
            let num_vals = usize::try_from(at(3)?).ok()?;
            if at(4 + 2 * num_vals)? == 0 {
                out(Effect::Pair { slot, col1, col2 });
            } else {
                out(Effect::PairArena { slot, col1, col2 });
            }
        }
        // probe_slot, key, miss_mode, out_slot, num_fields, out_key.
        Opcode::BatchStructMapProbe => out(Effect::Key {
            slot: at(3)?,
            col: at(5)?,
        }),
        // Routes and keys come from the probed row: state, not columns.
        Opcode::BatchStructMapProbeScatter => {
            let routes = usize::try_from(at(2)?).ok()?;
            for route in 0..routes {
                let slot = at(4 + 2 * route)?;
                if slot != SCATTER_SKIP {
                    out(Effect::Opaque { slot });
                }
            }
        }
        // route_col, op_col, key_col, num_routes, (kind, dest, field, v_col) ×.
        Opcode::BatchStructMapScatter => {
            routed(o, 3, at(0)?, at(2)?, out)?;
        }
        // route_col, op_col, key_col, guard_slot, num_guards, (col, width) ×,
        // num_routes, routes. Every assert plans its guard row.
        Opcode::BatchStructMapScatterGuarded => {
            let guards = usize::try_from(at(4)?).ok()?;
            out(Effect::Key {
                slot: at(3)?,
                col: at(2)?,
            });
            routed(o, 5 + 2 * guards, at(0)?, at(2)?, out)?;
        }
        Opcode::ListAppend | Opcode::ListAppendStruct => out(Effect::Entry { slot: at(0)? }),
        Opcode::NestedSetInsert
        | Opcode::NestedMapUpsertLast
        | Opcode::NestedListAppendStruct
        | Opcode::NestedAggUpdate => {
            out(Effect::Nested {
                slot: at(0)?,
                outer_col: at(1)?,
                inner_col: match op {
                    Opcode::NestedSetInsert | Opcode::NestedMapUpsertLast => at(2)?,
                    Opcode::NestedListAppendStruct | Opcode::NestedAggUpdate => 0,
                    _ => unreachable!(),
                },
                inner: match op {
                    Opcode::NestedSetInsert => SlotType::HashSet,
                    Opcode::NestedMapUpsertLast => SlotType::HashMap,
                    Opcode::NestedListAppendStruct => SlotType::OrderedList,
                    Opcode::NestedAggUpdate => SlotType::Aggregate,
                    _ => unreachable!(),
                },
            });
        }
        _ => {}
    }
    Some(())
}

/// The routes of a scatter table starting at operand `at`.
fn routed(
    o: &[u32],
    at: usize,
    route_col: u32,
    key_col: u32,
    out: &mut impl FnMut(Effect),
) -> Option<()> {
    let routes = usize::try_from(*o.get(at)?).ok()?;
    for route in 0..routes {
        let base = at + 1 + 4 * route;
        let kind = *o.get(base)?;
        let slot = *o.get(base + 1)?;
        if slot == SCATTER_SKIP {
            continue;
        }
        let v_col = *o.get(base + 3)?;
        out(Effect::Routed {
            slot,
            route_col,
            route: u32::try_from(route).ok()?,
            key_col,
            col: if kind == 0 { key_col } else { v_col },
        });
    }
    Some(())
}

/// Visit, in program order through every `FOR_EACH` and `FLAT_MAP` body,
/// the slot writes of each instruction of `code`, classified from its
/// capacity [`effects`]: admission and the removal order read one table.
/// `None` when the code does not decode or `visit` refuses.
pub(crate) fn slot_writes(
    code: &[u8],
    operands: &mut Vec<u32>,
    visit: &mut impl FnMut(SlotWrite) -> Option<()>,
) -> Option<()> {
    walk(code, Domain::TOP, operands, &mut |op, o, _| {
        let mut ok = Some(());
        effects(op, o, &mut |effect| {
            if let (Some(()), Some(write)) = (ok, effect.write()) {
                ok = visit(write);
            }
        })?;
        ok
    })
}

/// Visit every instruction of `code` with the domain it runs over.
fn walk(
    code: &[u8],
    domain: Domain<'_>,
    operands: &mut Vec<u32>,
    visit: &mut impl FnMut(Opcode, &[u32], &Domain<'_>) -> Option<()>,
) -> Option<()> {
    let mut pc = 0;
    while pc < code.len() {
        let op = Opcode::from_u8(code[pc])?;
        if op == Opcode::Halt {
            return Some(());
        }
        match op {
            Opcode::ForEach | Opcode::FlatMap => {
                let mut inner = domain;
                let mut flat = [0u32; MAX_DEPTH];
                let mut header = Operands::at(code, pc + 1);
                if op == Opcode::ForEach {
                    let type_col = header.index()?;
                    let count = usize::try_from(header.index()?).ok()?;
                    let ids = header.bytes(count.checked_mul(4)?)?;
                    inner.for_each = Some((type_col, ids));
                } else {
                    let depth = domain.flat.len();
                    if depth == MAX_DEPTH {
                        return None;
                    }
                    flat[..depth].copy_from_slice(domain.flat);
                    flat[depth] = header.index()?;
                    inner.flat = &flat[..=depth];
                }
                let (body_at, body) = envelope_body(op, code, pc + 1)?;
                walk(body, inner, operands, visit)?;
                pc = body_at.checked_add(body.len())?;
            }
            _ => {
                let mut r = Operands::at(code, pc + 1);
                operands.clear();
                walk_operands(op, &mut r, &mut Collect(operands))?;
                visit(op, operands, &domain)?;
                pc = r.pos();
            }
        }
    }
    Some(())
}

/// Call `f` for every element `domain` runs an instruction over, as
/// execution enumerates them.
fn for_rows(
    domain: &Domain<'_>,
    cols: &[&[u8]],
    batch_len: u32,
    f: &mut impl FnMut(u32) -> Option<()>,
) -> Option<()> {
    for row in 0..batch_len {
        if let Some((type_col, ids)) = domain.for_each {
            let value = cell(cols, type_col, row)?;
            if !ids
                .as_chunks::<4>()
                .0
                .iter()
                .any(|id| u32::from_le_bytes(*id) == value)
            {
                continue;
            }
        }
        descend(domain.flat_maps(), cols, row, f)?;
    }
    Some(())
}

fn descend(
    flat: &[u32],
    cols: &[&[u8]],
    element: u32,
    f: &mut impl FnMut(u32) -> Option<()>,
) -> Option<()> {
    let Some((&offsets, inner)) = flat.split_first() else {
        return f(element);
    };
    let start = cell(cols, offsets, element)?;
    let end = cell(cols, offsets, element.checked_add(1)?)?;
    for child in start..end {
        descend(inner, cols, child, f)?;
    }
    Some(())
}

impl CapacityScratch {
    /// Tiers 1 and 2. A program or state admission cannot read is left to a
    /// dry run, which reports whatever execution would.
    pub(crate) fn admit<I: KeyIndex, S: InternBytes + ?Sized>(
        &mut self,
        state: &[u8],
        code: &[u8],
        cols: &[&[u8]],
        batch_len: u32,
        env: &BitmapEnv,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Admission {
        self.out_of_memory = false;
        match self.admit_inner(state, code, cols, batch_len, env, cx) {
            Some(admission) => admission,
            None if self.out_of_memory => Admission::OutOfMemory,
            None => Admission::DryRun,
        }
    }

    /// Bound keyed writes from the effects already decoded for capacity admission. This reserves once for the
    /// whole batch; the row collector retains and reuses it, including for a capacity dry run.
    pub(crate) fn row_change_bound(&self, cols: &[&[u8]], batch_len: u32) -> Option<usize> {
        let largest = cols.iter().map(|col| col.len() / 4).max().unwrap_or(0);
        let mut total = 0usize;
        for &(effect, whole) in &self.effects {
            let col = match effect {
                Effect::Key { col, .. }
                | Effect::Arena { col, .. }
                | Effect::Cut { col, .. }
                | Effect::Counts { col, .. }
                | Effect::Routed { col, .. } => Some(col),
                Effect::Pair { col1, .. } | Effect::PairArena { col1, .. } => Some(col1),
                Effect::Opaque { .. } => None,
                _ => continue,
            };
            let rows = if whole {
                usize::try_from(batch_len).ok()?
            } else if let Some(col) = col {
                usize::try_from(cells(cols, col)).ok()?
            } else {
                largest
            };
            total = total.checked_add(rows)?;
        }
        Some(total)
    }

    /// Back `additional` more elements of `buf`; a failure is remembered so
    /// the batch is refused as out of memory, not left to a dry run.
    fn room<T>(out_of_memory: &mut bool, buf: &mut Vec<T>, additional: usize) -> Option<()> {
        if buf.try_reserve(additional).is_err() {
            *out_of_memory = true;
            return None;
        }
        Some(())
    }

    fn admit_inner<I: KeyIndex, S: InternBytes + ?Sized>(
        &mut self,
        state: &[u8],
        code: &[u8],
        cols: &[&[u8]],
        batch_len: u32,
        env: &BitmapEnv,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Option<Admission> {
        let slots = state_num_slots(state);
        for &slot in &self.touched {
            self.demand[usize::try_from(slot).ok()?] = Demand::default();
        }
        self.touched.clear();
        let slot_count = usize::try_from(slots).ok()?;
        if self.demand.len() < slot_count {
            let have = self.demand.len();
            Self::room(&mut self.out_of_memory, &mut self.demand, slot_count - have)?;
            self.demand.resize(slot_count, Demand::default());
        }
        // Every slot is touched at most once, and one instruction has fewer
        // operands than the program has bytes.
        Self::room(&mut self.out_of_memory, &mut self.touched, slot_count)?;
        let operands_len = self.operands.len();
        Self::room(
            &mut self.out_of_memory,
            &mut self.operands,
            code.len().saturating_sub(operands_len),
        )?;

        // Tier 1: the row-count bound, in program order. A removal adds no
        // slot demand; its executions bound the cuts the batch records.
        if self.program != code {
            self.decode(code)?;
        }
        let tier1 = Tier1 {
            state,
            cols,
            batch_len,
            slots,
            scratch_card: scratch_members(env),
        };
        let mut cuts = 0u64;
        for &(effect, whole_batch) in &self.effects {
            if let Effect::Cut { col, .. } = effect {
                cuts = cuts.saturating_add(tier1.executions(whole_batch, Some(col))?);
            } else {
                tier1.account::<I>(effect, whole_batch, &mut self.demand, &mut self.touched)?;
            }
        }

        // Working memory: a TTL slot's planner storage follows its rows. A
        // TTL slot whose rows have no row-free bound is left to the dry run,
        // which grows that storage before the batch's first write. The same
        // pass checks the bound: every early answer is a dry run, so the
        // order of the two decisions cannot change the admission.
        self.scratch = ScratchDemand {
            removal_cuts: usize::try_from(cuts).ok()?,
            ..ScratchDemand::default()
        };
        let mut cleared = true;
        for index in 0..self.touched.len() {
            let slot = self.touched[index];
            let d = self.demand[usize::try_from(slot).ok()?];
            if d.opaque {
                return Some(Admission::DryRun);
            }
            let meta = slot_meta(state, slot)?;
            if meta.slot_type() == SlotType::Bitmap {
                if d.rows {
                    return Some(Admission::DryRun);
                }
                let mut patch =
                    crate::bitmap_ops::patch_demand(state, &meta, d.units, d.touches).ok()?;
                if meta.has_ttl() && (d.algebra_units != 0 || d.algebra_touches != 0) {
                    patch.ttl = crate::bitmap_ttl::TtlAlgebraDemand {
                        target_rows: expiry_rows(state, slot, d.units),
                        source_rows: (0..slots)
                            .map(|source| {
                                let units = usize::try_from(source)
                                    .ok()
                                    .and_then(|index| self.demand.get(index))
                                    .map_or(0, |demand| demand.units);
                                expiry_rows(state, source, units)
                            })
                            .max()
                            .unwrap_or(0),
                    };
                }
                self.scratch.bitmap.get_or_insert_default().widen(patch);
            }
            if meta.has_ttl() {
                if d.rows {
                    return Some(Admission::DryRun);
                }
                self.scratch.ttl.widen(crate::ttl_plan::plan_demand(
                    state,
                    &meta,
                    d.units.max(d.touches),
                ));
            }
            if d.rows || !fits::<I>(state, slot, &meta, &d)? {
                cleared = false;
            }
        }
        if cleared {
            self.counts.bound += 1;
            return Some(Admission::Fits);
        }

        // Tier 2: read the rows for every slot tier 1 left open.
        for index in 0..self.touched.len() {
            let slot = self.touched[index];
            let d = self.demand[usize::try_from(slot).ok()?];
            let meta = slot_meta(state, slot)?;
            if !d.rows && fits::<I>(state, slot, &meta, &d)? {
                continue;
            }
            let probed = self.probe(state, cols, batch_len, slot, d, cx)?;
            if probed.opaque || !fits::<I>(state, slot, &meta, &probed)? {
                return Some(Admission::DryRun);
            }
        }
        self.counts.probed += 1;
        Some(Admission::Fits)
    }

    /// Decode \`code\`'s effects once and remember \`code\`: tier 1's effects
    /// and tier 2's sites. An undecodable program caches nothing, so every
    /// batch over it is left to the dry run, which reports what execution
    /// would.
    fn decode(&mut self, code: &[u8]) -> Option<()> {
        self.program.clear();
        self.effects.clear();
        self.sites.clear();
        self.site_ids.clear();
        self.site_flats.clear();
        self.site_operands.clear();
        // The copy is backed first: a cache whose effects outlive a failed
        // copy would match an empty reduce section.
        Self::room(&mut self.out_of_memory, &mut self.program, code.len())?;
        self.counts.program_walks += 1;
        let mut operands = core::mem::take(&mut self.operands);
        let Self {
            out_of_memory,
            effects: decoded,
            sites,
            site_ids,
            site_flats,
            site_operands,
            ..
        } = self;
        let walked = walk(code, Domain::TOP, &mut operands, &mut |op, o, domain| {
            let mut ok = Some(());
            effects(op, o, &mut |effect| {
                ok = ok.and_then(|()| {
                    Self::room(out_of_memory, decoded, 1)?;
                    decoded.push((effect, domain.flat.is_empty()));
                    let for_each = match domain.for_each {
                        Some((type_col, ids)) => {
                            let at = site_ids.len();
                            Self::room(out_of_memory, site_ids, ids.len())?;
                            site_ids.extend_from_slice(ids);
                            Some((type_col, at..site_ids.len()))
                        }
                        None => None,
                    };
                    let flat_at = site_flats.len();
                    Self::room(out_of_memory, site_flats, domain.flat.len())?;
                    site_flats.extend_from_slice(domain.flat);
                    let operands_at = site_operands.len();
                    Self::room(out_of_memory, site_operands, o.len())?;
                    site_operands.extend_from_slice(o);
                    Self::room(out_of_memory, sites, 1)?;
                    sites.push(Site {
                        effect,
                        for_each,
                        flat: flat_at..site_flats.len(),
                        operands: operands_at..site_operands.len(),
                    });
                    Some(())
                });
            });
            ok
        });
        self.operands = operands;
        if walked.is_none() {
            self.effects.clear();
            self.sites.clear();
            return None;
        }
        self.program.extend_from_slice(code);
        Some(())
    }

    fn probe<I: KeyIndex, S: InternBytes + ?Sized>(
        &mut self,
        state: &[u8],
        cols: &[&[u8]],
        batch_len: u32,
        target: u32,
        tier1: Demand,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Option<Demand> {
        let meta = slot_meta(state, target)?;
        let lookup = Lookup::<I>::bind(state, target, &meta)?;
        let mut d = Demand {
            touched: true,
            ..Demand::default()
        };
        let mut pairs = core::mem::take(&mut self.pairs);
        pairs.clear();
        let mut out_of_memory = false;
        let mut nested_type = None;
        let mut walked = Some(());
        for site in self
            .sites
            .iter()
            .filter(|site| site.effect.slot() == target)
        {
            let for_each = site
                .for_each
                .as_ref()
                .map(|(type_col, ids)| (*type_col, &self.site_ids[ids.clone()]));
            let domain = &Domain {
                for_each,
                flat: &self.site_flats[site.flat.clone()],
            };
            let o = &self.site_operands[site.operands.clone()];
            let read = match site.effect {
                Effect::Key { col, .. } => for_rows(domain, cols, batch_len, &mut |row| {
                    let key = cell(cols, col, row)?;
                    if !is_sentinel(key) && !lookup.contains(state, key, cx)? {
                        d.units += 1;
                        d.touches += 1;
                    }
                    Some(())
                }),
                Effect::Pair { col1, col2, .. } => for_rows(domain, cols, batch_len, &mut |row| {
                    let (k1, k2) = (cell(cols, col1, row)?, cell(cols, col2, row)?);
                    if !lookup.contains_pair(state, k1, k2, cx)? {
                        d.units += 1;
                    }
                    Some(())
                }),
                // Present members only: the same deliberate touch margin as
                // tier 1.
                Effect::Remove { col, .. } => for_rows(domain, cols, batch_len, &mut |row| {
                    if lookup.contains(state, cell(cols, col, row)?, cx)? {
                        d.touches += 1;
                    }
                    Some(())
                }),
                Effect::Entry { .. } => for_rows(domain, cols, batch_len, &mut |_| {
                    d.units += 1;
                    Some(())
                }),
                Effect::Arena { col, .. } => arena_demand(
                    state,
                    &lookup,
                    o,
                    domain,
                    cols,
                    batch_len,
                    ArenaKey::One(col),
                    &mut d,
                    cx,
                ),
                Effect::Counts {
                    col,
                    field,
                    init_offsets,
                    ..
                } => counts_demand(
                    state,
                    &lookup,
                    domain,
                    cols,
                    batch_len,
                    CountsCols {
                        key: col,
                        field,
                        init_offsets,
                    },
                    &mut d,
                    cx,
                ),
                Effect::PairArena { col1, col2, .. } => arena_demand(
                    state,
                    &lookup,
                    o,
                    domain,
                    cols,
                    batch_len,
                    ArenaKey::Pair(col1, col2),
                    &mut d,
                    cx,
                ),
                Effect::Routed {
                    route_col,
                    route,
                    key_col,
                    col,
                    ..
                } => for_rows(domain, cols, batch_len, &mut |row| {
                    // Execution skips sentinel keys and SKIP or out-of-range
                    // routes before choosing a slot.
                    if is_sentinel(cell(cols, key_col, row)?)
                        || cell(cols, route_col, row)? != route
                    {
                        return Some(());
                    }
                    let key = cell(cols, col, row)?;
                    if !is_sentinel(key) && !lookup.contains(state, key, cx)? {
                        d.units += 1;
                        d.touches += 1;
                    }
                    Some(())
                }),
                Effect::Nested {
                    outer_col,
                    inner_col,
                    inner,
                    ..
                } => {
                    if nested_type.is_some_and(|ty| ty != inner) {
                        d.opaque = true;
                    }
                    nested_type = Some(inner);
                    for_rows(domain, cols, batch_len, &mut |row| {
                        let outer = cell(cols, outer_col, row)?;
                        let key = if matches!(inner, SlotType::Aggregate | SlotType::OrderedList) {
                            0
                        } else {
                            cell(cols, inner_col, row)?
                        };
                        Self::room(&mut out_of_memory, &mut pairs, 1)?;
                        pairs.push((outer, key));
                        Some(())
                    })
                }
                Effect::Opaque { .. } => {
                    d.opaque = true;
                    Some(())
                }
                Effect::Algebra { .. } | Effect::Sweep { .. } | Effect::Cut { .. } => Some(()),
            };
            if read.is_none() {
                walked = None;
                break;
            }
        }
        let nested = match (walked, nested_type) {
            (Some(()), Some(inner)) if !d.opaque => {
                crate::nested::batch_demand(state, &meta, inner, &mut pairs)
            }
            _ => None,
        };
        self.pairs = pairs;
        if out_of_memory {
            self.out_of_memory = true;
            return None;
        }
        walked?;
        if nested_type.is_some() {
            match nested {
                Some(nested) => {
                    self.scratch
                        .nested
                        .get_or_insert_default()
                        .widen(nested.rehash);
                    d.units = nested.outer_keys;
                    d.bytes = nested.arena_bytes;
                    d.nested = Some(nested.fits);
                }
                None => d.opaque = true,
            }
        }
        d.units = d.units.saturating_add(tier1.algebra_units);
        d.touches = d.touches.saturating_add(tier1.algebra_touches);
        Some(d)
    }
}

fn mark(touched: &mut Vec<u32>, d: &mut Demand, slot: u32) {
    if !d.touched {
        d.touched = true;
        touched.push(slot);
    }
}

/// Members of the decision-side scratch image a scratch algebra reads.
fn scratch_members(env: &BitmapEnv) -> Option<u64> {
    let image = env.algebra_result();
    if image.is_empty() {
        return Some(0);
    }
    BitmosaicView::open(image).map(|view| view.len())
}

/// The most live expiry rows a TTL bitmap slot can hold during a batch that
/// adds at most `units` new members to it: one row per new member, up to
/// the index's capacity. Zero for any other slot.
fn expiry_rows(state: &[u8], slot: u32, units: u64) -> usize {
    slot_meta(state, slot)
        .filter(|meta| meta.slot_type() == SlotType::Bitmap && meta.has_ttl())
        .map(|meta| {
            u64::from(meta.eviction_index_size(state))
                .saturating_add(units)
                .min(u64::from(meta.eviction_index_capacity(state)))
        })
        .and_then(|rows| usize::try_from(rows).ok())
        .unwrap_or(0)
}

/// `slot`'s metadata as execution reads it. The state's geometry was
/// checked when it was bound; `state_init::bind_slot` would re-check it, and
/// for a nested slot that walks the whole outer table on every batch.
fn slot_meta(state: &[u8], slot: u32) -> Option<SlotMetaView> {
    (slot < state_num_slots(state)).then(|| SlotMetaView::read(state, slot))
}

/// Whether `d` fits `slot` as the slot is now. A TTL slot's eviction index
/// holds one entry per live key, so its new keys must fit there too.
fn fits<I: KeyIndex>(state: &[u8], slot: u32, meta: &SlotMetaView, d: &Demand) -> Option<bool> {
    if meta.has_ttl()
        && u64::from(meta.eviction_index_size(state)) + d.units
            > u64::from(meta.eviction_index_capacity(state))
    {
        return Some(false);
    }
    Some(match meta.slot_type() {
        SlotType::HashMap => {
            let table = bind_slot_map(meta);
            u64::from(table.size(state)) + d.units <= u64::from(table.max_load())
        }
        SlotType::HashSet => {
            let table = bind_slot_set(meta);
            u64::from(table.size(state)) + d.units <= u64::from(table.max_load())
        }
        SlotType::StructMap => {
            let map = state_init::bind_struct_map_in::<I>(state, slot).ok()?;
            let rows = u64::from(map.size(state)) + d.units <= u64::from(I::max_rows(map.capacity));
            let arena = if d.bytes == 0 {
                true
            } else {
                let arena = ArenaRegion::bind(state, map.arena_header_off).ok()?;
                u64::from(arena.used) + d.bytes <= u64::from(arena.capacity)
            };
            rows && arena
        }
        SlotType::StructMap2 => {
            let map = state_init::bind_struct_map2_in::<I>(state, slot).ok()?;
            let rows = u64::from(map.size(state)) + d.units <= u64::from(I::max_rows(map.capacity));
            let arena = if d.bytes == 0 {
                true
            } else {
                let arena = ArenaRegion::bind(state, map.arena_header_off).ok()?;
                u64::from(arena.used) + d.bytes <= u64::from(arena.capacity)
            };
            rows && arena
        }
        SlotType::Bitmap => {
            let storage = get_bitmap_storage(meta);
            let image = storage.serialized_data(state).ok()?;
            u64::from(meta.size(state)) + d.units <= u64::from(meta.capacity)
                && patched_len_bound(image, d.units, d.touches)?
                    <= u64::from(storage.payload_capacity)
        }
        SlotType::Nested => d.nested == Some(true),
        SlotType::OrderedList => u64::from(meta.size(state)) + d.units <= u64::from(meta.capacity),
        // A capacity effect on any other slot kind refuses at execution as
        // a program error, never as growth.
        _ => true,
    })
}

/// Read-only membership of the slot tier 2 counts against. A struct map's
/// membership is its key-index family's; a family read that refuses leaves
/// the batch to the dry run, which reports what execution would.
enum Lookup<'s, I: KeyIndex> {
    Table(crate::hash_table::FlatTable),
    Rows(StructMapSlot<I>),
    Pairs(StructMap2Slot<I>),
    Bitmap(Option<BitmosaicView<'s>>),
    /// Membership is irrelevant (lists count executions).
    None,
}

impl<'s, I: KeyIndex> Lookup<'s, I> {
    fn bind(state: &'s [u8], slot: u32, meta: &SlotMetaView) -> Option<Self> {
        Some(match meta.slot_type() {
            SlotType::HashMap => Lookup::Table(bind_slot_map(meta)),
            SlotType::HashSet => Lookup::Table(bind_slot_set(meta)),
            SlotType::StructMap => {
                Lookup::Rows(state_init::bind_struct_map_in::<I>(state, slot).ok()?)
            }
            SlotType::StructMap2 => {
                Lookup::Pairs(state_init::bind_struct_map2_in::<I>(state, slot).ok()?)
            }
            SlotType::Bitmap => Lookup::Bitmap(get_bitmap_storage(meta).view(state).ok()?),
            _ => Lookup::None,
        })
    }

    fn contains<S: InternBytes + ?Sized>(
        &self,
        state: &[u8],
        key: u32,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Option<bool> {
        Some(match self {
            Lookup::Table(table) => table.contains(state, key),
            Lookup::Rows(map) => map.lookup(state, key, cx).ok()?.is_some(),
            Lookup::Bitmap(view) => view.as_ref().is_some_and(|view| view.contains(key)),
            Lookup::Pairs(_) | Lookup::None => false,
        })
    }

    fn contains_pair<S: InternBytes + ?Sized>(
        &self,
        state: &[u8],
        key1: u32,
        key2: u32,
        cx: &mut KeyCx<'_, I, S>,
    ) -> Option<bool> {
        Some(match self {
            Lookup::Pairs(map) => map.lookup(state, key1, key2, cx).ok()?.is_some(),
            _ => false,
        })
    }
}

/// Rows and exact array bytes of one struct-map upsert. Bytes are charged on
/// every execution with a non-sentinel key, update or insert, unaligned.
/// A two-key row charges every execution: a sentinel key1 refuses there.
#[allow(clippy::too_many_arguments)]
fn arena_demand<I: KeyIndex, S: InternBytes + ?Sized>(
    state: &[u8],
    lookup: &Lookup<'_, I>,
    o: &[u32],
    domain: &Domain<'_>,
    cols: &[&[u8]],
    batch_len: u32,
    key: ArenaKey,
    d: &mut Demand,
    cx: &mut KeyCx<'_, I, S>,
) -> Option<()> {
    // slot, the key column(s), num_vals, (col, field) × num_vals, num_arrays,
    // (offsets, values, field) × num_arrays.
    let (rows, vals_at) = match (lookup, key) {
        (Lookup::Rows(map), ArenaKey::One(_)) => (map.rows(), 2),
        (Lookup::Pairs(map), ArenaKey::Pair(..)) => (map.rows(), 3),
        _ => return None,
    };
    let num_vals = usize::try_from(*o.get(vals_at)?).ok()?;
    let arrays_at = vals_at + 1 + 2 * num_vals;
    let num_arrays = usize::try_from(*o.get(arrays_at)?).ok()?;
    for_rows(domain, cols, batch_len, &mut |row| {
        let is_new = match (lookup, key) {
            (Lookup::Rows(map), ArenaKey::One(col)) => {
                let key = cell(cols, col, row)?;
                if is_sentinel(key) {
                    return Some(());
                }
                map.lookup(state, key, cx).ok()?.is_none()
            }
            (Lookup::Pairs(map), ArenaKey::Pair(col1, col2)) => {
                let (key1, key2) = (cell(cols, col1, row)?, cell(cols, col2, row)?);
                map.lookup(state, key1, key2, cx).ok()?.is_none()
            }
            _ => return None,
        };
        if is_new {
            d.units += 1;
        }
        for array in 0..num_arrays {
            let base = arrays_at + 1 + 3 * array;
            let (offsets, field) = (*o.get(base)?, *o.get(base + 2)?);
            let kind =
                StructFieldType::from_u8(rows.field_type_byte(state, u8::try_from(field).ok()?))?;
            let start = cell(cols, offsets, row)?;
            let end = cell(cols, offsets, row.checked_add(1)?)?;
            let len = end.checked_sub(start)?;
            d.bytes = d
                .bytes
                .saturating_add(u64::from(len) * u64::from(arena_elem_size(kind)));
        }
        Some(())
    })
}

/// The operands of a counts fold its tier-2 demand reads.
#[derive(Clone, Copy)]
struct CountsCols {
    key: u32,
    field: u32,
    init_offsets: u32,
}

/// A counts fold's rows and arena bytes from the rows: a row for each key the
/// slot lacks, and its init frame for each row whose field holds no frame yet
/// (execution copies the init frame there; a held frame folds in place). A
/// key absent before the batch is charged once per row naming it, as every
/// other row-read bound.
#[allow(clippy::too_many_arguments)]
fn counts_demand<I: KeyIndex, S: InternBytes + ?Sized>(
    state: &[u8],
    lookup: &Lookup<'_, I>,
    domain: &Domain<'_>,
    cols: &[&[u8]],
    batch_len: u32,
    op: CountsCols,
    d: &mut Demand,
    cx: &mut KeyCx<'_, I, S>,
) -> Option<()> {
    // Execution refuses a counts fold over another slot kind; the dry run
    // reports it.
    let Lookup::Rows(map) = lookup else {
        d.opaque = true;
        return Some(());
    };
    let field = u8::try_from(op.field).ok()?;
    for_rows(domain, cols, batch_len, &mut |row| {
        let key = cell(cols, op.key, row)?;
        if is_sentinel(key) {
            return Some(());
        }
        let held = match map.lookup(state, key, cx).ok()? {
            Some(pos) => map.arena_field(state, pos, field).ok()?.is_some(),
            None => {
                d.units += 1;
                false
            }
        };
        if !held {
            let start = cell(cols, op.init_offsets, row)?;
            let end = cell(cols, op.init_offsets, row.checked_add(1)?)?;
            d.bytes = d.bytes.saturating_add(u64::from(end.checked_sub(start)?));
        }
        Some(())
    })
}
/// The key columns of an arena-writing upsert: a one-key map's, or a
/// two-key map's pair.
#[derive(Clone, Copy)]
enum ArenaKey {
    One(u32),
    Pair(u32, u32),
}

/// The inputs of the row-count bound.
struct Tier1<'a> {
    state: &'a [u8],
    cols: &'a [&'a [u8]],
    batch_len: u32,
    slots: u32,
    scratch_card: Option<u64>,
}

impl Tier1<'_> {
    /// Executions an instruction keyed by `col` can run: every batch row, or
    /// under `FLAT_MAP` the cells of its key column (distinct keys are bounded
    /// by the cells naming them; executions are not). `None` when no
    /// row-free bound exists.
    fn executions(&self, whole_batch: bool, col: Option<u32>) -> Option<u64> {
        if whole_batch {
            Some(u64::from(self.batch_len))
        } else {
            col.map(|col| cells(self.cols, col))
        }
    }

    /// A bitmap slot's member bound so far in program order; `None` when the
    /// slot is no bitmap or an earlier instruction's adds have no row-free
    /// bound (algebra over it then needs a dry run).
    fn card<I: KeyIndex>(&self, demand: &[Demand], slot: u32) -> Option<u64> {
        let meta = state_init::bind_slot_in::<I>(self.state, slot).ok()?;
        let d = &demand[usize::try_from(slot).ok()?];
        (meta.slot_type() == SlotType::Bitmap && !d.rows && !d.opaque)
            .then(|| u64::from(meta.size(self.state)) + d.units)
    }

    fn account<I: KeyIndex>(
        &self,
        effect: Effect,
        whole_batch: bool,
        demand: &mut [Demand],
        touched: &mut Vec<u32>,
    ) -> Option<()> {
        let slot = effect.slot();
        if slot >= self.slots {
            return None;
        }
        if let Effect::Algebra {
            target,
            source,
            adds,
            removes,
        } = effect
        {
            let source_card = match source {
                Some(source) => self.card::<I>(demand, source),
                None => self.scratch_card,
            };
            let target_card = self.card::<I>(demand, target);
            let d = &mut demand[usize::try_from(target).ok()?];
            mark(touched, d, target);
            let (Some(source_card), Some(target_card)) = (source_card, target_card) else {
                // Algebra over a slot that is not a bitmap refuses at
                // execution; the dry run reports it.
                d.opaque = true;
                return Some(());
            };
            let add = if adds { source_card } else { 0 };
            let touch = add.saturating_add(if removes { target_card } else { 0 });
            d.algebra_units = d.algebra_units.saturating_add(add);
            d.algebra_touches = d.algebra_touches.saturating_add(touch);
            d.units = d.units.saturating_add(add);
            d.touches = d.touches.saturating_add(touch);
            return Some(());
        }
        let bound = match effect {
            Effect::Key { col, .. } | Effect::Routed { col, .. } => {
                self.executions(whole_batch, Some(col))
            }
            Effect::Pair { col1, .. } | Effect::PairArena { col1, .. } => {
                self.executions(whole_batch, Some(col1))
            }
            _ => self.executions(whole_batch, None),
        };
        let d = &mut demand[usize::try_from(slot).ok()?];
        mark(touched, d, slot);
        match (effect, bound) {
            (Effect::Sweep { .. }, _) => {}
            (Effect::Opaque { .. }, _) => d.opaque = true,
            // Rehash allocations depend on each container's capacity.
            (Effect::Nested { .. }, _) => d.rows = true,
            // A removal re-encodes its chunk: charged per `patched_len_bound`'s
            // touched-chunk term. Deliberate margin: no test can isolate it,
            // because the bound's two bytes per member already cover every
            // shape tried, but the bound's soundness argument is per term.
            (Effect::Remove { .. }, Some(n)) => d.touches = d.touches.saturating_add(n),
            (
                Effect::Arena { col: key, .. }
                | Effect::PairArena { col1: key, .. }
                | Effect::Counts { col: key, .. },
                _,
            ) => {
                // Rows are bounded like any key; the array bytes need rows.
                d.rows = true;
                if let Some(n) = self.executions(whole_batch, Some(key)) {
                    d.units = d.units.saturating_add(n);
                }
            }
            (_, Some(n)) => {
                d.units = d.units.saturating_add(n);
                d.touches = d.touches.saturating_add(n);
            }
            (_, None) => d.rows = true,
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vm::u32s_as_bytes;
    use columine_types::PROGRAM_MAGIC;
    use columine_types::types::ProgramHeader;

    fn bitmap_pair(reduce: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let mut init = Vec::new();
        for slot in 0..2u8 {
            init.extend([Opcode::SlotDef as u8, slot, SlotType::Bitmap as u8, 64, 0]);
        }
        init.push(Opcode::Halt as u8);
        let mut prog = vec![0u8; 32];
        prog.extend(PROGRAM_MAGIC.to_le_bytes());
        prog.extend([2, 0, 0, 0]);
        prog.extend(2u32.to_le_bytes());
        prog.extend(1u32.to_le_bytes());
        prog.extend((init.len() as u32).to_le_bytes());
        prog.extend((reduce.len() as u32).to_le_bytes());
        prog.extend(init);
        prog.extend_from_slice(reduce);
        let size =
            state_init::calculate_state_size(&prog, state_init::DEFAULT_ACCEPTED_PROGRAM_MAGICS)
                .expect("valid program admission");
        let mut state = vec![0u8; size as usize];
        state_init::init_state(
            &mut state,
            &prog,
            state_init::DEFAULT_ACCEPTED_PROGRAM_MAGICS,
        )
        .expect("init");
        (prog, state)
    }

    /// Algebra reads its source's member bound as of its position in the
    /// program: the source's members plus every add an earlier instruction
    /// may make, never the pre-batch cardinality alone.
    #[test]
    fn algebra_source_bound_includes_earlier_adds_in_the_batch() {
        let reduce = [
            Opcode::BatchBitmapAdd as u8,
            1,
            0,
            Opcode::BatchBitmapOr as u8,
            0,
            1,
            Opcode::BatchBitmapXor as u8,
            1,
            0,
        ];
        let (prog, state) = bitmap_pair(&reduce);
        let code = ProgramHeader::sections(&prog).unwrap().reduce_code;
        let values = [5u32, 6, 7];
        let cols = [u32s_as_bytes(&values)];
        let mut scratch = CapacityScratch::default();
        assert_eq!(
            Admission::Fits,
            scratch.admit(
                &state,
                code,
                &cols,
                3,
                &BitmapEnv::default(),
                &mut KeyCx::<crate::key_index::HashIndex, _>::new(
                    &crate::key_index::NoStrings,
                    &mut crate::key_index::HashScratch::default()
                ),
            )
        );
        // Slot 1: three adds. Slot 0: OR adds slot 1's bound (3). Slot 1:
        // XOR adds slot 0's bound (3) and touches both bounds.
        assert_eq!(3, scratch.demand[0].units);
        assert_eq!(3 + 3, scratch.demand[1].units);
        assert_eq!(3 + 3 + 3, scratch.demand[1].touches);
    }
}
