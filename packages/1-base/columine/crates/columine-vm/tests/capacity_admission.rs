//! Batch capacity admission: a batch that can run out of slot capacity
//! answers `NEEDS_GROWTH` before its first write, so a host without a journal
//! grows and replays over the exact image it had. Tier 1 clears batches from
//! the row count, tier 2 from the rows the slot lacks, tier 3 by a dry run.
//! Debug builds also assert inside the VM that a cleared batch never runs out.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use bitmosaic::{BitmosaicView, EMPTY_U32_IMAGE, patched_len_bound};
use columine_types::PROGRAM_MAGIC;
use columine_types::types::{
    ErrorCode, Opcode, SLOT_META_SIZE, STATE_FORMAT_VERSION, STATE_HEADER_SIZE, STATE_MAGIC,
    SlotMetaOffset, SlotType, StateHeaderOffset, StructFieldType,
};
use columine_vm::bitmap_ops::{
    BitmapEnv, batch_bitmap_add, batch_bitmap_remove, get_bitmap_storage,
};
use columine_vm::capacity::CapacityCounts;
use columine_vm::hashmap_ops::{CmpType, Strategy as MapStrategy};
use columine_vm::hooks::NoVm;
use columine_vm::meta::SlotMetaView;
use columine_vm::nested::{outer_keys_offset, outer_ptrs_offset};
use columine_vm::state_init::{
    DEFAULT_ACCEPTED_PROGRAM_MAGICS, GrowthRoom, calculate_grown_state_size, calculate_state_size,
    init_state, validate_state,
};
use columine_vm::temporal::TEMPORAL_MAGIC;
use columine_vm::vm::{CheckedMap, Vm, f64s_as_bytes, i64s_as_bytes, u32s_as_bytes};
use proptest::prelude::*;

const OK: u32 = ErrorCode::Ok as u32;
const NEEDS_GROWTH: u32 = ErrorCode::NeedsGrowth as u32;
const TYPE: u32 = 7;

// ---------------------------------------------------------------------------
// An allocator that refuses this thread's allocations on demand, forwarding
// every other call to the system allocator unchanged.
// ---------------------------------------------------------------------------

struct RefusingAllocator;

thread_local! {
    static ALLOCATION_REFUSED: Cell<bool> = const { Cell::new(false) };
    /// The largest allocation this thread made while watched; `None` while
    /// unwatched.
    static LARGEST_ALLOCATION: Cell<Option<usize>> = const { Cell::new(None) };
}

fn allocation_refused() -> bool {
    ALLOCATION_REFUSED.try_with(Cell::get).unwrap_or(false)
}

fn observe(size: usize) {
    let _ = LARGEST_ALLOCATION.try_with(|largest| {
        if let Some(seen) = largest.get() {
            largest.set(Some(seen.max(size)));
        }
    });
}

/// Run `run` and answer the largest allocation it made on this thread.
fn largest_allocation<T>(run: impl FnOnce() -> T) -> (T, usize) {
    LARGEST_ALLOCATION.with(|largest| largest.set(Some(0)));
    let result = run();
    let largest = LARGEST_ALLOCATION.with(|largest| largest.replace(None));
    (result, largest.unwrap_or(0))
}

// SAFETY: every call forwards the original pointer and layout to System; a
// refused allocation returns null, which GlobalAlloc permits for any call.
unsafe impl GlobalAlloc for RefusingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        observe(layout.size());
        if allocation_refused() {
            return core::ptr::null_mut();
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        observe(layout.size());
        if allocation_refused() {
            return core::ptr::null_mut();
        }
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        observe(new_size);
        if allocation_refused() {
            return core::ptr::null_mut();
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: RefusingAllocator = RefusingAllocator;

struct RefusalScope;

impl Drop for RefusalScope {
    fn drop(&mut self) {
        ALLOCATION_REFUSED.with(|refused| refused.set(false));
    }
}

/// Run `run` while every allocation on this thread fails.
fn without_memory<T>(run: impl FnOnce() -> T) -> T {
    ALLOCATION_REFUSED.with(|refused| refused.set(true));
    let scope = RefusalScope;
    let result = run();
    drop(scope);
    result
}

fn program(num_slots: u8, num_inputs: u8, init: &[u8], reduce: &[u8]) -> Vec<u8> {
    let mut init = init.to_vec();
    init.push(Opcode::Halt as u8);
    let mut prog = vec![0u8; 32];
    prog.extend(PROGRAM_MAGIC.to_le_bytes());
    prog.extend([2, 0, 0, 0]);
    prog.extend(u32::from(num_slots).to_le_bytes());
    prog.extend(u32::from(num_inputs).to_le_bytes());
    prog.extend(u32::try_from(init.len()).unwrap().to_le_bytes());
    prog.extend(u32::try_from(reduce.len()).unwrap().to_le_bytes());
    prog.extend(init);
    prog.extend_from_slice(reduce);
    prog
}

fn init(prog: &[u8]) -> Vec<u8> {
    let size = calculate_state_size(prog, DEFAULT_ACCEPTED_PROGRAM_MAGICS)
        .expect("valid program admission");
    let mut state = vec![0u8; size as usize];
    init_state(&mut state, prog, DEFAULT_ACCEPTED_PROGRAM_MAGICS).expect("init");
    state
}

fn for_each(body: &[u8]) -> Vec<u8> {
    let mut out = vec![Opcode::ForEach as u8, 2, 1];
    out.extend(TYPE.to_le_bytes());
    out.extend(u16::try_from(body.len()).unwrap().to_le_bytes());
    out.extend_from_slice(body);
    out
}

fn grow(vm: &mut Vm, state: &[u8], slot: u32, room: GrowthRoom) -> Vec<u8> {
    let size = calculate_grown_state_size(state, slot, room).expect("grown size");
    let mut next = vec![0u8; size as usize];
    vm.grow_state(state, &mut next, slot, room).expect("grow");
    next
}

/// Run one batch the way a host without a journal does: on `NEEDS_GROWTH`
/// the image must be exactly as it was, then grow and replay.
fn run_growing(vm: &mut Vm, state: &mut Vec<u8>, prog: &[u8], cols: &[&[u8]], rows: u32) {
    for _ in 0..32 {
        let before = state.clone();
        match vm.execute_batch(state, prog, cols, rows) {
            OK => return,
            NEEDS_GROWTH => {
                assert_eq!(&before, state, "a refused batch wrote state");
                let slot = vm.needs_growth_slot().expect("NEEDS_GROWTH names its slot");
                let room = vm.needs_growth_room().expect("NEEDS_GROWTH names its room");
                *state = grow(vm, state, slot, room);
            }
            other => panic!("batch refused with {other}"),
        }
    }
    panic!("growth did not converge");
}

// ---------------------------------------------------------------------------
// Tier accounting on one hash map.
// ---------------------------------------------------------------------------

/// One HashMap of declared capacity 16: physical 32, admits 22 keys.
fn map_program() -> Vec<u8> {
    program(
        1,
        2,
        &[Opcode::SlotDef as u8, 0, SlotType::HashMap as u8, 16, 0],
        &[Opcode::BatchMapUpsertLast as u8, 0, 0, 1],
    )
}

fn upsert(vm: &mut Vm, state: &mut [u8], prog: &[u8], keys: &[u32]) -> u32 {
    let vals: Vec<u32> = keys.iter().map(|k| k * 10).collect();
    vm.execute_batch(
        state,
        prog,
        &[u32s_as_bytes(keys), u32s_as_bytes(&vals)],
        keys.len() as u32,
    )
}

#[test]
fn each_tier_answers_only_what_the_tier_before_cannot() {
    let prog = map_program();
    let mut state = init(&prog);
    let mut vm = Vm::default();
    let counts = |vm: &Vm| vm.capacity_counts();

    // Room for every row: the row count clears it.
    assert_eq!(
        OK,
        upsert(&mut vm, &mut state, &prog, &(1..=20).collect::<Vec<_>>())
    );
    assert_eq!(
        CapacityCounts {
            bound: 1,
            program_walks: 1,
            ..CapacityCounts::default()
        },
        counts(&vm)
    );

    // 20 live keys, room for 2 more: ten updates pass the bound only by
    // reading the rows, which name no absent key.
    let updates: Vec<u32> = (1..=10).collect();
    assert_eq!(OK, upsert(&mut vm, &mut state, &prog, &updates));
    assert_eq!(1, counts(&vm).probed);

    // Two new keys named five times each: ten absent rows exceed the room,
    // so only a dry run can tell the two keys fit. Without memory for the
    // dry run's image the batch is refused by name with nothing written, and
    // with memory back the same batch runs.
    let repeated: Vec<u32> = [100, 101].repeat(5);
    let before = state.clone();
    let values: Vec<u32> = repeated.iter().map(|k| k * 10).collect();
    let cols = [u32s_as_bytes(&repeated), u32s_as_bytes(&values)];
    assert_eq!(
        ErrorCode::OutOfMemory as u32,
        without_memory(|| vm.execute_batch(&mut state, &prog, &cols, 10))
    );
    assert_eq!(before, state);
    assert_eq!(OK, upsert(&mut vm, &mut state, &prog, &repeated));
    assert_eq!(1, counts(&vm).dry_run_fit);
    let map = CheckedMap::bind(&state, 0).unwrap();
    assert_eq!(Some(1000), map.get(100));
    assert_eq!(Some(1010), map.get(101));

    // Full: one more key refuses before any write, journal or not.
    let before = state.clone();
    assert_eq!(
        NEEDS_GROWTH,
        upsert(&mut vm, &mut state, &prog, &[1, 2, 200])
    );
    assert_eq!(before, state);
    assert_eq!(Some(0), vm.needs_growth_slot());
    assert_eq!(1, counts(&vm).refused);

    vm.undo_enable(&state).expect("window");
    let checkpoint = vm.undo_checkpoint();
    assert_eq!(
        NEEDS_GROWTH,
        upsert(&mut vm, &mut state, &prog, &[1, 2, 200])
    );
    assert_eq!(before, state);
    assert_eq!(
        checkpoint,
        vm.undo_checkpoint(),
        "a refused batch journals nothing"
    );
    vm.undo_commit();

    let room = vm.needs_growth_room().expect("NEEDS_GROWTH names its room");
    let mut grown = grow(&mut vm, &state, 0, room);
    assert_eq!(OK, upsert(&mut vm, &mut grown, &prog, &[1, 2, 200]));
    assert_eq!(Some(2000), CheckedMap::bind(&grown, 0).unwrap().get(200));

    // An erase needs no working memory of its own: a VM that has never
    // erased removes several keys, whatever their probe clusters, while every
    // allocation fails, so a removal batch cannot stop after its first key.
    let mut fresh = Vm::default();
    let removed: Vec<u32> = (1..=20).chain([200]).collect();
    assert_eq!(
        ErrorCode::Ok,
        without_memory(|| fresh.map_remove(false, &mut grown, 0, &removed))
    );
    let map = CheckedMap::bind(&grown, 0).unwrap();
    for key in removed {
        assert_eq!(None, map.get(key), "key {key}");
    }
    assert_eq!(Some(1000), map.get(100));

    // Bitmap patches reserve their working memory per batch too. A batch
    // adds one value to bitmap 0, then 300 to bitmap 1; on a VM whose patch
    // scratch only served one-value patches, every allocation refused, the
    // batch is refused as a whole with nothing written rather than after its
    // first patch. A VM that never ran a batch, adding, removing or running
    // algebra, is refused the same way.
    let bitmaps = |reduce: &[u8]| {
        program(
            2,
            2,
            &[
                vec![Opcode::SlotDef as u8, 0, SlotType::Bitmap as u8, 0, 2],
                vec![Opcode::SlotDef as u8, 1, SlotType::Bitmap as u8, 0, 2],
            ]
            .concat(),
            reduce,
        )
    };
    let adds = bitmaps(&[
        Opcode::BatchBitmapAdd as u8,
        0,
        0,
        Opcode::BatchBitmapAdd as u8,
        1,
        1,
    ]);
    let mut state = init(&adds);
    let mut vm = Vm::default();
    let one = [7u32];
    assert_eq!(
        OK,
        vm.execute_batch(
            &mut state,
            &adds,
            &[u32s_as_bytes(&one), u32s_as_bytes(&one)],
            1
        )
    );
    let small = vec![9u32; 300];
    let large: Vec<u32> = (0..300).map(|i| i * 977).collect();
    let cols = [u32s_as_bytes(&small), u32s_as_bytes(&large)];
    let before = state.clone();
    assert_eq!(
        ErrorCode::OutOfMemory as u32,
        without_memory(|| vm.execute_batch(&mut state, &adds, &cols, 300))
    );
    assert_eq!(before, state, "a refused batch writes nothing");
    assert_eq!(OK, vm.execute_batch(&mut state, &adds, &cols, 300));
    for reduce in [
        vec![Opcode::BatchBitmapAdd as u8, 0, 0],
        vec![Opcode::BatchBitmapRemove as u8, 0, 0],
        vec![Opcode::BatchBitmapOr as u8, 0, 1],
    ] {
        let prog = bitmaps(&reduce);
        let mut fresh = Vm::default();
        let before = state.clone();
        assert_eq!(
            ErrorCode::OutOfMemory as u32,
            without_memory(|| fresh.execute_batch(&mut state, &prog, &cols, 300)),
            "{reduce:?}"
        );
        assert_eq!(before, state);
    }

    // A FOR_EACH body's per-element form is drawn from the reduce section
    // and backed before the batch writes. A VM that has admitted this
    // program, but never widened its body because no row matched, widens it
    // while every allocation fails: the batch runs whole, its upsert and
    // every body upsert, rather than stopping after the first.
    let body = [Opcode::BatchMapUpsertLast as u8, 1, 0, 1].repeat(400);
    let prog = program(
        2,
        3,
        &[
            vec![Opcode::SlotDef as u8, 0, SlotType::HashMap as u8, 16, 0],
            // Room for every body row, so tier 1 clears the batch without a
            // dry run, whose image copy would need memory of its own.
            vec![Opcode::SlotDef as u8, 1, SlotType::HashMap as u8, 0, 4],
        ]
        .concat(),
        &[
            vec![Opcode::BatchMapUpsertLast as u8, 0, 0, 1],
            for_each(&body),
        ]
        .concat(),
    );
    let mut state = init(&prog);
    let mut vm = Vm::default();
    let (keys, values) = ([3u32], [30u32]);
    let unmatched = [TYPE + 1];
    assert_eq!(
        OK,
        vm.execute_batch(
            &mut state,
            &prog,
            &[
                u32s_as_bytes(&keys),
                u32s_as_bytes(&values),
                u32s_as_bytes(&unmatched)
            ],
            1
        )
    );
    let matched = [TYPE];
    let cols = [
        u32s_as_bytes(&keys),
        u32s_as_bytes(&values),
        u32s_as_bytes(&matched),
    ];
    assert_eq!(
        OK,
        without_memory(|| vm.execute_batch(&mut state, &prog, &cols, 1))
    );
    assert_eq!(Some(30), CheckedMap::bind(&state, 1).unwrap().get(3));

    // One VM admits each program by its own instructions: two programs of
    // the same shape and length that upsert different maps are not mistaken
    // for each other, so a batch into the full map is refused unwritten
    // after one into the empty map was cleared.
    let two_maps = [
        vec![Opcode::SlotDef as u8, 0, SlotType::HashMap as u8, 16, 0],
        vec![Opcode::SlotDef as u8, 1, SlotType::HashMap as u8, 16, 0],
    ]
    .concat();
    let into_empty = program(
        2,
        2,
        &two_maps,
        &[Opcode::BatchMapUpsertLast as u8, 0, 0, 1],
    );
    let into_full = program(
        2,
        2,
        &two_maps,
        &[Opcode::BatchMapUpsertLast as u8, 1, 0, 1],
    );
    let mut state = init(&into_full);
    let mut key = 1;
    let mut filler = Vm::default();
    while upsert(&mut filler, &mut state, &into_full, &[key]) == OK {
        key += 1;
    }
    let mut vm = Vm::default();
    assert_eq!(OK, upsert(&mut vm, &mut state, &into_empty, &[key]));
    let before = state.clone();
    assert_eq!(
        NEEDS_GROWTH,
        upsert(&mut vm, &mut state, &into_full, &[key + 1])
    );
    assert_eq!(before, state);
    assert_eq!(Some(1), vm.needs_growth_slot());
}

/// A state a host supplies (a restored checkpoint, an uploaded image) is
/// checked whole where it enters the VM. One cut short inside a map's value
/// lane is refused as `InvalidState` with or without a journal and never
/// traps, whichever key a batch writes; the same image is refused by
/// `validate_state` before any batch.
#[test]
fn a_corrupt_host_state_is_refused_at_entry_in_both_modes() {
    let prog = map_program();
    let mut whole = init(&prog);
    let mut vm = Vm::default();
    assert_eq!(OK, upsert(&mut vm, &mut whole, &prog, &[1, 2, 3]));
    assert_eq!(Ok(()), validate_state(&whole));
    let cut = whole[..whole.len() - 32].to_vec();
    assert_eq!(Err(ErrorCode::InvalidState), validate_state(&cut));
    for recording in [false, true] {
        for key in 100..140u32 {
            let mut state = cut.clone();
            let mut vm = Vm::default();
            if recording {
                vm.undo_enable(&state)
                    .expect("window opens over the cut image");
            }
            assert_eq!(
                ErrorCode::InvalidState as u32,
                upsert(&mut vm, &mut state, &prog, &[key]),
                "key {key}, recording {recording}"
            );
            assert_eq!(cut, state, "a refused state is not written");
        }
    }

    // A nested slot whose outer pointer leaves its arena: a batch checks the
    // image's layout, not every pointer, and the kernel that follows this one
    // refuses it. validate_state, which entry calls, walks every pointer.
    let prog = program(
        1,
        3,
        &[
            Opcode::SlotNested as u8,
            0,
            SlotType::Nested as u8,
            4,
            0,
            SlotType::HashSet as u8,
            2,
            0,
            0,
        ],
        &for_each(&[Opcode::NestedSetInsert as u8, 0, 0, 1]),
    );
    let mut whole = init(&prog);
    let types = [TYPE];
    let (keys, values) = ([5u32], [50u32]);
    let cols = [
        u32s_as_bytes(&keys),
        u32s_as_bytes(&values),
        u32s_as_bytes(&types),
    ];
    assert_eq!(OK, Vm::default().execute_batch(&mut whole, &prog, &cols, 1));
    assert_eq!(Ok(()), validate_state(&whole));
    let meta = SlotMetaView::read(&whole, 0);
    let keys_at = outer_keys_offset(meta.offset, 0);
    let ptrs_at = outer_ptrs_offset(meta.offset, 0, meta.capacity);
    let live = (0..meta.capacity)
        .find(|&pos| columine_vm::bytes::read_u32(&whole, keys_at + pos * 4) == 5)
        .expect("outer key 5 is live");
    let mut bad = whole.clone();
    let past_arena = u32::try_from(bad.len()).unwrap() - 4;
    columine_vm::bytes::write_u32(&mut bad, ptrs_at + live * 4, past_arena);
    assert_eq!(Err(ErrorCode::InvalidState), validate_state(&bad));
    let (keys, values) = ([5u32], [51u32]);
    let cols = [
        u32s_as_bytes(&keys),
        u32s_as_bytes(&values),
        u32s_as_bytes(&types),
    ];
    for recording in [false, true] {
        let mut state = bad.clone();
        let mut vm = Vm::default();
        if recording {
            vm.undo_enable(&state).expect("window opens");
        }
        assert_eq!(
            ErrorCode::InvalidState as u32,
            vm.execute_batch(&mut state, &prog, &cols, 1),
            "recording {recording}"
        );
        assert_eq!(bad, state, "a refused state is not written");
    }

    // A valid pointer to an inner set whose capacity reaches past its
    // arena: an insert would probe and write another slot's storage. The
    // kernel checks the whole container it follows and refuses.
    let prog = program(
        2,
        3,
        &[
            vec![
                Opcode::SlotNested as u8,
                0,
                SlotType::Nested as u8,
                4,
                0,
                SlotType::HashSet as u8,
                2,
                0,
                0,
            ],
            vec![Opcode::SlotDef as u8, 1, SlotType::HashMap as u8, 4, 0],
        ]
        .concat(),
        &for_each(&[Opcode::NestedSetInsert as u8, 0, 0, 1]),
    );
    let mut whole = init(&prog);
    let (keys, values) = ([5u32], [50u32]);
    let cols = [
        u32s_as_bytes(&keys),
        u32s_as_bytes(&values),
        u32s_as_bytes(&types),
    ];
    assert_eq!(OK, Vm::default().execute_batch(&mut whole, &prog, &cols, 1));
    let meta = SlotMetaView::read(&whole, 0);
    let keys_at = outer_keys_offset(meta.offset, 0);
    let ptrs_at = outer_ptrs_offset(meta.offset, 0, meta.capacity);
    let live = (0..meta.capacity)
        .find(|&pos| columine_vm::bytes::read_u32(&whole, keys_at + pos * 4) == 5)
        .expect("outer key 5 is live");
    let inner = columine_vm::bytes::read_u32(&whole, ptrs_at + live * 4);
    let mut wide = whole.clone();
    columine_vm::bytes::write_u32(&mut wide, inner, 1 << 10);
    assert_eq!(Err(ErrorCode::InvalidState), validate_state(&wide));
    for recording in [false, true] {
        for value in 1000..1064u32 {
            let mut state = wide.clone();
            let mut vm = Vm::default();
            if recording {
                vm.undo_enable(&state).expect("window opens");
            }
            let (keys, values) = ([5u32], [value]);
            let cols = [
                u32s_as_bytes(&keys),
                u32s_as_bytes(&values),
                u32s_as_bytes(&types),
            ];
            assert_eq!(
                ErrorCode::InvalidState as u32,
                vm.execute_batch(&mut state, &prog, &cols, 1),
                "value {value}, recording {recording}"
            );
            assert_eq!(wide, state, "neither slot is written");
        }
    }

    // Ownership follows offsets, not slot order. Two equal sets whose
    // regions trade places are still a valid image; a set that starts
    // inside the one before it is not, though its offsets still ascend.
    let prog = program(
        2,
        1,
        &[
            vec![Opcode::SlotDef as u8, 0, SlotType::HashSet as u8, 16, 0],
            vec![Opcode::SlotDef as u8, 1, SlotType::HashSet as u8, 16, 0],
        ]
        .concat(),
        &[Opcode::Halt as u8],
    );
    let whole = init(&prog);
    let offset_at = |slot| SlotMetaView::read(&whole, slot).meta_base + SlotMetaOffset::OFFSET;
    let (first, second) = (
        SlotMetaView::read(&whole, 0).offset,
        SlotMetaView::read(&whole, 1).offset,
    );
    assert!(first < second, "init lays slots out in index order");
    let mut traded = whole.clone();
    columine_vm::bytes::write_u32(&mut traded, offset_at(0), second);
    columine_vm::bytes::write_u32(&mut traded, offset_at(1), first);
    assert_eq!(Ok(()), validate_state(&traded));
    let mut inside = whole.clone();
    columine_vm::bytes::write_u32(&mut inside, offset_at(1), first + 8);
    assert_eq!(Err(ErrorCode::InvalidState), validate_state(&inside));
}

// ---------------------------------------------------------------------------
// Every family, through grow-and-replay with no journal.
// ---------------------------------------------------------------------------

/// Slot 0 HashMap, 1 Bitmap, 2 OrderedList (u32), 3 Nested (outer map of
/// inner sets), 4 StructMap (u32 + u32 array). Inputs: 0 key, 1 value,
/// 2 type, 3 array offsets, 4 array values.
fn mixed_program() -> Vec<u8> {
    let init = [
        vec![Opcode::SlotDef as u8, 0, SlotType::HashMap as u8, 4, 0],
        vec![Opcode::SlotDef as u8, 1, SlotType::Bitmap as u8, 4, 0],
        vec![
            Opcode::SlotOrderedList as u8,
            2,
            SlotType::OrderedList as u8,
            4,
            0,
            0,
        ],
        vec![
            Opcode::SlotNested as u8,
            3,
            SlotType::Nested as u8,
            4,
            0,
            SlotType::HashSet as u8,
            2,
            0,
            0,
        ],
        vec![
            Opcode::SlotStructMap as u8,
            4,
            SlotType::StructMap as u8,
            4,
            0,
            2,
            StructFieldType::UInt32 as u8,
            StructFieldType::ArrayU32 as u8,
        ],
    ]
    .concat();
    let body = [
        vec![Opcode::ListAppend as u8, 2, 1],
        vec![Opcode::NestedSetInsert as u8, 3, 0, 1],
    ]
    .concat();
    let reduce = [
        vec![Opcode::BatchMapUpsertLast as u8, 0, 0, 1],
        vec![Opcode::BatchBitmapAdd as u8, 1, 1],
        // slot 4, key 0, one (val 1 → field 0), one array (3, 4 → field 1).
        vec![
            Opcode::BatchStructMapUpsertLast as u8,
            4,
            0,
            1,
            1,
            0,
            1,
            3,
            4,
            1,
        ],
        for_each(&body),
    ]
    .concat();
    program(5, 5, &init, &reduce)
}

#[derive(Debug, Clone)]
struct Row {
    key: u32,
    value: u32,
    typed: bool,
    array: Vec<u32>,
}

fn row() -> impl Strategy<Value = Row> {
    (
        0u32..40,
        0u32..4000,
        any::<bool>(),
        prop::collection::vec(0u32..9, 0..5),
    )
        .prop_map(|(key, value, typed, array)| Row {
            key,
            // Spread over chunks, so bitmap images pay per-chunk bytes.
            value: ((value % 997) << 16) | (value * 7 + 1),
            typed,
            array,
        })
}

/// The batch's columns, owned.
struct Batch {
    keys: Vec<u32>,
    values: Vec<u32>,
    types: Vec<u32>,
    offsets: Vec<u32>,
    array: Vec<u32>,
    reals: Vec<f64>,
}

impl Batch {
    fn of(rows: &[Row]) -> Self {
        let mut offsets = vec![0];
        let mut array = Vec::new();
        for row in rows {
            array.extend_from_slice(&row.array);
            offsets.push(array.len() as u32);
        }
        Self {
            keys: rows.iter().map(|r| r.key).collect(),
            values: rows.iter().map(|r| r.value).collect(),
            types: rows
                .iter()
                .map(|r| if r.typed { TYPE } else { 0 })
                .collect(),
            offsets,
            array,
            reals: rows.iter().map(|r| f64::from(r.value)).collect(),
        }
    }

    fn cols(&self) -> [&[u8]; 6] {
        [
            u32s_as_bytes(&self.keys),
            u32s_as_bytes(&self.values),
            u32s_as_bytes(&self.types),
            u32s_as_bytes(&self.offsets),
            u32s_as_bytes(&self.array),
            f64s_as_bytes(&self.reals),
        ]
    }
}

fn map_contents(state: &[u8]) -> BTreeMap<u32, u32> {
    let map = CheckedMap::bind(state, 0).unwrap();
    (0..40).filter_map(|k| map.get(k).map(|v| (k, v))).collect()
}

fn bitmap_contents(state: &[u8]) -> BTreeSet<u32> {
    let storage = get_bitmap_storage(&SlotMetaView::read(state, 1));
    match storage.view(state).unwrap() {
        Some(view) => view.range().collect(),
        None => BTreeSet::new(),
    }
}

fn list_len(state: &[u8]) -> u32 {
    SlotMetaView::read(state, 2).size(state)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Growth and replay converge, a refusal leaves the image byte-equal,
    /// and the result matches the same batches on a VM that never grows.
    #[test]
    fn grow_and_replay_never_runs_over_a_partial_write(
        batches in prop::collection::vec(prop::collection::vec(row(), 1..24), 1..10),
    ) {
        let prog = mixed_program();
        let mut state = init(&prog);
        let mut vm = Vm::default();
        let mut model_map = BTreeMap::new();
        let mut model_bits = BTreeSet::new();
        let mut model_list = 0u32;
        for rows in &batches {
            let batch = Batch::of(rows);
            run_growing(&mut vm, &mut state, &prog, &batch.cols(), rows.len() as u32);
            for row in rows {
                model_map.insert(row.key, row.value);
                model_bits.insert(row.value);
                model_list += u32::from(row.typed);
            }
        }
        prop_assert_eq!(map_contents(&state), model_map);
        prop_assert_eq!(bitmap_contents(&state), model_bits);
        prop_assert_eq!(list_len(&state), model_list);
    }
}

fn nested(inner: SlotType, inner_cap: u8, inner_agg: u8) -> Vec<u8> {
    vec![
        Opcode::SlotNested as u8,
        0,
        SlotType::Nested as u8,
        8,
        0,
        inner as u8,
        inner_cap,
        0,
        inner_agg,
    ]
}

/// Single-family programs. A tier that clears a batch which then runs out
/// trips the VM's debug assertion; a refusal that wrote trips
/// [`run_growing`].
fn family_programs() -> Vec<(&'static str, Vec<u8>, u8)> {
    let map2 = [
        Opcode::SlotStructMap2 as u8,
        0,
        SlotType::StructMap2 as u8,
        4,
        0,
        1,
        StructFieldType::UInt32 as u8,
    ];
    vec![
        ("map", map_program(), 2),
        (
            "set",
            program(
                1,
                2,
                &[Opcode::SlotDef as u8, 0, SlotType::HashSet as u8, 4, 0],
                &[Opcode::BatchSetInsert as u8, 0, 1],
            ),
            2,
        ),
        (
            "bitmap",
            program(
                1,
                2,
                &[Opcode::SlotDef as u8, 0, SlotType::Bitmap as u8, 64, 0],
                &[
                    Opcode::BatchBitmapAdd as u8,
                    0,
                    1,
                    Opcode::BatchBitmapRemove as u8,
                    0,
                    0,
                ],
            ),
            2,
        ),
        (
            "bitmap algebra",
            program(
                2,
                2,
                &[
                    Opcode::SlotDef as u8,
                    0,
                    SlotType::Bitmap as u8,
                    64,
                    0,
                    Opcode::SlotDef as u8,
                    1,
                    SlotType::Bitmap as u8,
                    64,
                    0,
                ],
                &[
                    Opcode::BatchBitmapAdd as u8,
                    1,
                    1,
                    Opcode::BatchBitmapOr as u8,
                    0,
                    1,
                    Opcode::BatchBitmapAdd as u8,
                    0,
                    0,
                    Opcode::BatchBitmapXor as u8,
                    1,
                    0,
                ],
            ),
            2,
        ),
        (
            "nested sets",
            program(
                1,
                3,
                &nested(SlotType::HashSet, 1, 0),
                // One outer key (the type) gathers every value: its inner set
                // rehashes repeatedly and the arena, not the outer table, binds.
                &for_each(&[Opcode::NestedSetInsert as u8, 0, 2, 1]),
            ),
            3,
        ),
        (
            "nested sets by key",
            program(
                1,
                3,
                &nested(SlotType::HashSet, 1, 0),
                // Many outer keys, each opening a container in an arena
                // that inner rehashes have already spent.
                &for_each(&[Opcode::NestedSetInsert as u8, 0, 0, 1]),
            ),
            3,
        ),
        (
            "nested maps",
            program(
                1,
                3,
                &nested(SlotType::HashMap, 2, 0),
                &for_each(&[Opcode::NestedMapUpsertLast as u8, 0, 2, 1, 0]),
            ),
            3,
        ),
        (
            "nested aggregates",
            program(
                1,
                6,
                &nested(SlotType::Aggregate, 0, 1),
                &for_each(&[Opcode::NestedAggUpdate as u8, 0, 0, 5]),
            ),
            6,
        ),
        (
            "bitmap in a body",
            program(
                1,
                3,
                &[Opcode::SlotDef as u8, 0, SlotType::Bitmap as u8, 4, 0],
                &for_each(&[Opcode::BatchBitmapAdd as u8, 0, 1]),
            ),
            3,
        ),
        (
            "list",
            program(
                1,
                3,
                &[
                    Opcode::SlotOrderedList as u8,
                    0,
                    SlotType::OrderedList as u8,
                    4,
                    0,
                    0,
                ],
                &for_each(&[Opcode::ListAppend as u8, 0, 1]),
            ),
            3,
        ),
        (
            "struct-map arena",
            program(
                1,
                5,
                &[
                    Opcode::SlotStructMap as u8,
                    0,
                    SlotType::StructMap as u8,
                    4,
                    0,
                    2,
                    StructFieldType::UInt32 as u8,
                    StructFieldType::ArrayU32 as u8,
                ],
                &[
                    Opcode::BatchStructMapUpsertLast as u8,
                    0,
                    0,
                    1,
                    1,
                    0,
                    1,
                    3,
                    4,
                    1,
                ],
            ),
            5,
        ),
        (
            "pairs",
            program(
                1,
                3,
                &map2,
                &[Opcode::BatchStructMap2UpsertLast as u8, 0, 0, 1, 1, 2, 0],
            ),
            3,
        ),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn row_count_and_row_tiers_never_clear_a_batch_that_runs_out(
        batches in prop::collection::vec(prop::collection::vec(row(), 1..40), 1..12),
    ) {
        for (name, prog, inputs) in family_programs() {
            let mut state = init(&prog);
            let mut vm = Vm::default();
            for rows in &batches {
                let batch = Batch::of(rows);
                let cols = batch.cols();
                run_growing(&mut vm, &mut state, &prog, &cols[..usize::from(inputs)], rows.len() as u32);
            }
            let counts = vm.capacity_counts();
            prop_assert!(counts.bound + counts.probed + counts.dry_run_fit > 0, "{}: no batch ran", name);
        }
    }
}

/// A new outer key needs its initial container in an arena that inner
/// rehashes may already have spent down to a few bytes: interleaving the two
/// walks the arena through every remainder.
#[test]
fn nested_initial_containers_are_admitted_against_the_spent_arena() {
    let prog = program(
        1,
        3,
        &[
            Opcode::SlotNested as u8,
            0,
            SlotType::Nested as u8,
            4,
            0,
            SlotType::HashSet as u8,
            1,
            0,
            0,
        ],
        &for_each(&[Opcode::NestedSetInsert as u8, 0, 0, 1]),
    );
    let mut state = init(&prog);
    let mut vm = Vm::default();
    let types = [TYPE];
    for i in 0..600u32 {
        for (outer, inner) in [(1, i), (10_000 + i, 0)] {
            let (keys, values) = ([outer], [inner]);
            let cols = [
                u32s_as_bytes(&keys),
                u32s_as_bytes(&values),
                u32s_as_bytes(&types),
            ];
            run_growing(&mut vm, &mut state, &prog, &cols, 1);
        }
    }

    // A sentinel outer or inner key is no key growth could place: refused
    // by name with nothing written, never a request to grow.
    for (outer, inner) in [
        (u32::MAX, 3),
        (u32::MAX - 1, 3),
        (2, u32::MAX),
        (2, u32::MAX - 1),
    ] {
        let (keys, values) = ([outer], [inner]);
        let cols = [
            u32s_as_bytes(&keys),
            u32s_as_bytes(&values),
            u32s_as_bytes(&types),
        ];
        let before = state.clone();
        assert_eq!(
            ErrorCode::InvalidKey as u32,
            vm.execute_batch(&mut state, &prog, &cols, 1),
            "outer {outer:#x}, inner {inner:#x}"
        );
        assert_eq!(before, state);
    }

    // One batch grows outer key 1's inner set past its load factor partway:
    // the rows before the rehash insert plainly, the rehash needs a plan as
    // large as the set. A VM whose scratch only ever planned small rehashes
    // is refused as a whole while every allocation fails, with nothing
    // written, rather than after its plain rows. The arena is grown first so
    // that only memory, not capacity, can refuse the batch.
    let keys = [1u32; 160];
    let values: Vec<u32> = (1000..1160).collect();
    let row_types = [TYPE; 160];
    let cols = [
        u32s_as_bytes(&keys),
        u32s_as_bytes(&values),
        u32s_as_bytes(&row_types),
    ];
    loop {
        let mut trial = state.clone();
        let mut trial_vm = Vm::default();
        match trial_vm.execute_batch(&mut trial, &prog, &cols, 160) {
            OK => break,
            NEEDS_GROWTH => {
                let slot = trial_vm
                    .needs_growth_slot()
                    .expect("NEEDS_GROWTH names its slot");
                let room = trial_vm
                    .needs_growth_room()
                    .expect("NEEDS_GROWTH names its room");
                state = grow(&mut vm, &state, slot, room);
            }
            other => panic!("trial batch refused with {other}"),
        }
    }
    // A VM that has never run a batch cannot back its declaration check,
    // and one that has only admitted a one-row batch cannot back admission's
    // per-row storage for 160 rows, while every allocation fails: both are
    // refused by name with nothing written, never aborted.
    let mut fresh = Vm::default();
    let before = state.clone();
    assert_eq!(
        ErrorCode::OutOfMemory as u32,
        without_memory(|| fresh.execute_batch(&mut state, &prog, &cols, 160))
    );
    assert_eq!(before, state, "a refused batch writes nothing");
    let mut one_row_state = state.clone();
    run_growing(
        &mut fresh,
        &mut one_row_state,
        &prog,
        &[
            u32s_as_bytes(&[3u32]),
            u32s_as_bytes(&[5u32]),
            u32s_as_bytes(&types),
        ],
        1,
    );
    assert_eq!(
        ErrorCode::OutOfMemory as u32,
        without_memory(|| fresh.execute_batch(&mut state, &prog, &cols, 160))
    );
    assert_eq!(before, state, "admission refuses before any write");

    // Warm a fresh VM on a copy: 160 rows of new outer keys, so admission
    // and plain nested plans have run at this batch size, and only tiny
    // inner tables have rehashed.
    let mut cold = Vm::default();
    let warm_keys: Vec<u32> = (50_000..50_160).collect();
    let warm_values = [0u32; 160];
    let warm_cols = [
        u32s_as_bytes(&warm_keys),
        u32s_as_bytes(&warm_values),
        u32s_as_bytes(&row_types),
    ];
    let mut warm_state = state.clone();
    run_growing(&mut cold, &mut warm_state, &prog, &warm_cols, 160);
    let before = state.clone();
    assert_eq!(
        ErrorCode::OutOfMemory as u32,
        without_memory(|| cold.execute_batch(&mut state, &prog, &cols, 160))
    );
    assert_eq!(before, state, "a refused batch writes nothing");
    assert_eq!(OK, cold.execute_batch(&mut state, &prog, &cols, 160));
}

// ---------------------------------------------------------------------------
// The bitmap image bound against real slot patches, in sequence.
// ---------------------------------------------------------------------------

fn bitmap_slot(capacity: u32) -> (Vec<u8>, SlotMetaView) {
    let data = STATE_HEADER_SIZE + SLOT_META_SIZE;
    let mut state = vec![0u8; (data + capacity * 4 + 4) as usize];
    state[..4].copy_from_slice(&STATE_MAGIC.to_le_bytes());
    state[StateHeaderOffset::FORMAT_VERSION as usize] = STATE_FORMAT_VERSION;
    state[StateHeaderOffset::NUM_SLOTS as usize] = 1;
    let base = STATE_HEADER_SIZE;
    state[(base + SlotMetaOffset::OFFSET) as usize..][..4].copy_from_slice(&data.to_le_bytes());
    state[(base + SlotMetaOffset::CAPACITY) as usize..][..4]
        .copy_from_slice(&capacity.to_le_bytes());
    state[(base + SlotMetaOffset::TYPE_FLAGS) as usize] = SlotType::Bitmap as u8;
    state[data as usize..][..4].copy_from_slice(&EMPTY_U32_IMAGE);
    let meta = SlotMetaView::read(&state, 0);
    (state, meta)
}

/// Members shaped to stress the arms: strides, runs, dense chunks, isolated
/// values one per chunk, scattered values.
fn shaped() -> impl Strategy<Value = Vec<u32>> {
    let chunk = 0u32..12;
    prop::collection::vec(
        prop_oneof![
            (chunk.clone(), 0u32..60_000, 1u32..64, 1u32..400).prop_map(|(c, s, step, n)| {
                (0..n)
                    .map(|i| (c << 16) | ((s + i * step) & 0xffff))
                    .collect::<Vec<_>>()
            }),
            (chunk.clone(), 0u32..60_000, 1u32..5000).prop_map(|(c, s, n)| {
                (0..n)
                    .map(|i| (c << 16) | ((s + i) & 0xffff))
                    .collect::<Vec<_>>()
            }),
            (chunk, 0u32..65_536).prop_map(|(c, v)| vec![(c << 16) | v]),
            (0u32..65_536, 0u32..65_536).prop_map(|(a, b)| vec![a << 16 | b]),
            // Scattered members, most of them alone in their chunk.
            prop::collection::vec(any::<u32>(), 1..300),
        ],
        0..8,
    )
    .prop_map(|parts| parts.concat())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Every image reachable during a sequence of patches stays within the
    /// bound computed from the starting image and the members the whole
    /// sequence adds or touches.
    #[test]
    fn bitmap_image_never_exceeds_its_admission_bound(
        initial in shaped(),
        ops in prop::collection::vec((any::<bool>(), shaped()), 1..5),
    ) {
        let (mut state, meta) = bitmap_slot(1 << 17);
        let storage = get_bitmap_storage(&meta);
        let mut env = BitmapEnv::default();
        let mut hooks = NoVm::default();
        let mut sorted = initial.clone();
        sorted.sort_unstable();
        sorted.dedup();
        prop_assert_eq!(ErrorCode::Ok, batch_bitmap_add(&mut env, &mut hooks, false, &mut state, &meta, &sorted, None));
        let start = state.clone();
        let mut set: BTreeSet<u32> = sorted.iter().copied().collect();
        let (mut adds, mut touches) = (0u64, 0u64);
        for (add, values) in ops {
            for &v in &values {
                if add && !set.contains(&v) { adds += 1; touches += 1; }
                if !add && set.contains(&v) { touches += 1; }
            }
            let code = if add {
                batch_bitmap_add(&mut env, &mut hooks, false, &mut state, &meta, &values, None)
            } else {
                batch_bitmap_remove(&mut env, &mut hooks, false, &mut state, &meta, &values)
            };
            prop_assert_eq!(ErrorCode::Ok, code);
            for &v in &values {
                if add { set.insert(v); } else { set.remove(&v); }
            }
            let now = u64::from(storage.serialized_len(&state).unwrap());
            let bound = patched_len_bound(storage.serialized_data(&start).unwrap(), adds, touches).unwrap();
            prop_assert!(now <= bound, "image {} > bound {} (adds {}, touches {})", now, bound, adds, touches);
        }
        let view = BitmosaicView::open(storage.serialized_data(&state).unwrap()).unwrap();
        prop_assert_eq!(view.len(), set.len() as u64);
    }
}

// ---------------------------------------------------------------------------
// A counts fold is cleared from its rows.
// ---------------------------------------------------------------------------

/// A fresh counts frame: prefix `P`, a zero count, the ref word naming the
/// histogram region and that region: one bin, zero.
const COUNTS_INIT: [u8; 15] = [b'P', 0, 0, 0, 0, 8, 0, 0, 0, 1, 0, 0, 0, 0, 0];

/// One struct map of declared capacity 16 whose one field is a counts frame,
/// folded from the key, init offsets, init bytes and bucket columns.
fn counts_program() -> Vec<u8> {
    program(
        1,
        4,
        &[
            Opcode::SlotStructMap as u8,
            0,
            SlotType::StructMap as u8,
            16,
            0,
            1,
            StructFieldType::Vo as u8,
        ],
        &[
            Opcode::BatchStructMapCountsFold as u8,
            0,
            0,
            0,
            1,
            2,
            0,
            1,
            4,
            4,
            1,
            3,
            0,
            1,
            b'P',
        ],
    )
}

fn fold_counts(vm: &mut Vm, state: &mut [u8], prog: &[u8], keys: &[u32]) -> u32 {
    let offsets: Vec<u32> = (0..=keys.len())
        .map(|row| u32::try_from(row * COUNTS_INIT.len()).unwrap())
        .collect();
    let buckets = vec![0u32; keys.len()];
    let frames = COUNTS_INIT.repeat(keys.len());
    vm.execute_batch(
        state,
        prog,
        &[
            u32s_as_bytes(keys),
            u32s_as_bytes(&offsets),
            &frames,
            u32s_as_bytes(&buckets),
        ],
        u32::try_from(keys.len()).unwrap(),
    )
}

/// The rows a counts fold adds and the init frames it copies into the arena
/// are read from the batch, so a fold with room runs on the image without a
/// copy of it: new keys and held frames alike.
#[test]
fn a_counts_fold_whose_rows_fit_is_cleared_without_a_dry_run() {
    let prog = counts_program();
    let mut state = init(&prog);
    let mut vm = Vm::default();
    // Two new rows, one of them named twice.
    assert_eq!(OK, fold_counts(&mut vm, &mut state, &prog, &[5, 6, 5]));
    // Held frames fold in place and take no arena.
    assert_eq!(OK, fold_counts(&mut vm, &mut state, &prog, &[6, 5]));
    assert_eq!(
        CapacityCounts {
            probed: 2,
            program_walks: 1,
            ..CapacityCounts::default()
        },
        vm.capacity_counts()
    );
    let map = columine_vm::vm::CheckedStructMap::bind(&state, 0).unwrap();
    assert!(map.row(5).is_some() && map.row(6).is_some());
}

/// Tier 2 probes every open slot against the program its first batch
/// decoded: a later batch, and a second slot, walk the program no more.
#[test]
fn tier_two_reads_the_program_it_decoded_once() {
    let counts_into = |slot: u8| {
        [
            Opcode::BatchStructMapCountsFold as u8,
            slot,
            0,
            0,
            1,
            2,
            0,
            1,
            4,
            4,
            1,
            3,
            0,
            1,
            b'P',
        ]
    };
    let map = |slot: u8| {
        [
            Opcode::SlotStructMap as u8,
            slot,
            SlotType::StructMap as u8,
            16,
            0,
            1,
            StructFieldType::Vo as u8,
        ]
    };
    let prog = program(
        2,
        4,
        &[map(0), map(1)].concat(),
        &[counts_into(0), counts_into(1)].concat(),
    );
    let mut state = init(&prog);
    let mut vm = Vm::default();
    for batch in 0..4u32 {
        let keys = [10 * batch + 1, 10 * batch + 2, 10 * batch + 1];
        assert_eq!(OK, fold_counts(&mut vm, &mut state, &prog, &keys));
    }
    assert_eq!(
        CapacityCounts {
            probed: 4,
            program_walks: 1,
            ..CapacityCounts::default()
        },
        vm.capacity_counts()
    );
}

//#region smoo/columine!n/dry-run-copies-no-state
// Tier 3 over an image far larger than its batch: slot 0 is
// `map_program`'s map, slot 1 a map of declared capacity 32768 no batch
// here touches.
fn wide_map_program() -> Vec<u8> {
    program(
        2,
        2,
        &[
            Opcode::SlotDef as u8,
            0,
            SlotType::HashMap as u8,
            16,
            0,
            Opcode::SlotDef as u8,
            1,
            SlotType::HashMap as u8,
            0,
            0x80,
        ],
        &[Opcode::BatchMapUpsertLast as u8, 0, 0, 1],
    )
}

/// `wide_map_program`'s image with 20 live keys in slot 0: room for 2 more,
/// so a batch naming new keys more often than that is tier 3's to decide.
fn wide_state(vm: &mut Vm, prog: &[u8]) -> Vec<u8> {
    let mut state = init(prog);
    assert_eq!(
        OK,
        upsert(vm, &mut state, prog, &(1..=20).collect::<Vec<_>>())
    );
    state
}

#[test]
fn a_dry_run_copies_no_state_image() {
    let prog = wide_map_program();
    let fits: Vec<u32> = [100, 101].repeat(5);
    let refused: Vec<u32> = [100, 101, 102].repeat(4);
    for window in [false, true] {
        for (keys, answer) in [(&fits, OK), (&refused, NEEDS_GROWTH)] {
            let mut vm = Vm::default();
            let mut state = wide_state(&mut vm, &prog);
            let before = state.clone();
            let tier3 = vm.capacity_counts().dry_run_fit + vm.capacity_counts().refused;
            if window {
                vm.undo_enable(&state).expect("window");
            }
            let (code, largest) = largest_allocation(|| upsert(&mut vm, &mut state, &prog, keys));
            assert_eq!(answer, code, "window {window}, keys {keys:?}");
            let counts = vm.capacity_counts();
            assert_eq!(
                tier3 + 1,
                counts.dry_run_fit + counts.refused,
                "tier 3 decided the batch"
            );
            assert!(
                largest < state.len() / 2,
                "window {window}: tier 3 allocated {largest} bytes over a {}-byte image",
                state.len()
            );
            if answer == NEEDS_GROWTH {
                assert_eq!(before, state, "a refused batch wrote state");
            }
            if window {
                vm.undo_rollback(&mut state, 0).expect("rollback");
                assert_eq!(before, state, "the window undoes the batch");
                vm.undo_commit();
            }
        }
    }
}

/// `upsert` with the values given: an update writes only a value that changes.
fn upsert_values(vm: &mut Vm, state: &mut [u8], prog: &[u8], keys: &[u32], vals: &[u32]) -> u32 {
    vm.execute_batch(
        state,
        prog,
        &[u32s_as_bytes(keys), u32s_as_bytes(vals)],
        keys.len() as u32,
    )
}

/// A batch over `wide_state`'s 20 keys whose row writes exceed the journal's
/// whole record budget: 1,000 rounds of value updates of every live key, then
/// `new` new keys named twice each. Room for 2 new keys decides it.
fn over_budget(new: u32) -> (Vec<u32>, Vec<u32>) {
    let mut keys: Vec<u32> = (1..=20).cycle().take(20_000).collect();
    keys.extend((100..100 + new).flat_map(|key| [key, key]));
    let vals = (1..=keys.len() as u32).collect();
    (keys, vals)
}

#[test]
fn an_over_budget_dry_run_copies_the_image_at_most_once() {
    let prog = wide_map_program();
    let (keys, vals) = over_budget(12);
    for window in [false, true] {
        let mut vm = Vm::default();
        let mut state = wide_state(&mut vm, &prog);
        let before = state.clone();
        if window {
            vm.undo_enable(&state).expect("window");
        }
        let copies = vm.image_copies();
        assert_eq!(
            NEEDS_GROWTH,
            upsert_values(&mut vm, &mut state, &prog, &keys, &vals)
        );
        assert_eq!(1, vm.capacity_counts().refused, "tier 3 refused it");
        assert_eq!(before, state, "a refused batch wrote state");
        assert!(
            vm.image_copies() - copies <= 1,
            "window {window}: the dry run copied the image {} times",
            vm.image_copies() - copies
        );
    }
}

#[test]
fn a_dry_run_in_a_refused_window_answers_out_of_memory() {
    let prog = wide_map_program();
    let mut vm = Vm::default();
    let mut state = wide_state(&mut vm, &prog);
    let before = state.clone();
    without_memory(|| vm.undo_enable(&state)).expect("a refused window opens");
    assert_eq!(Some(ErrorCode::OutOfMemory), vm.undo_refusal());
    for keys in [[100, 101].repeat(5), over_budget(2).0] {
        let vals: Vec<u32> = (1..=keys.len() as u32).collect();
        assert_eq!(
            ErrorCode::OutOfMemory as u32,
            upsert_values(&mut vm, &mut state, &prog, &keys, &vals)
        );
        assert_eq!(before, state, "nothing written");
        assert_eq!(Some(ErrorCode::OutOfMemory), vm.undo_refusal());
    }
}

/// `wide_map_program` with slot 0 a TTL map upserted by its latest
/// timestamp under an event clock.
fn ttl_wide_program() -> Vec<u8> {
    let mut init = vec![
        Opcode::SlotDef as u8,
        0,
        SlotType::HashMap as u8 | 0x10,
        16,
        0,
    ];
    init.extend(10.0f32.to_le_bytes());
    init.extend(0.0f32.to_le_bytes());
    init.extend([2, 0]);
    init.extend([Opcode::SlotDef as u8, 1, SlotType::HashMap as u8, 0, 0x80]);
    let mut prog = program(
        2,
        4,
        &init,
        &[
            Opcode::BatchMapUpsertLatest as u8,
            0,
            0,
            1,
            2,
            1,
            Opcode::Halt as u8,
        ],
    );
    prog.extend(TEMPORAL_MAGIC.to_le_bytes());
    prog.extend(8u32.to_le_bytes());
    prog.extend(3u32.to_le_bytes());
    prog.extend(0u32.to_le_bytes());
    prog
}

fn ttl_upsert(vm: &mut Vm, state: &mut [u8], prog: &[u8], keys: &[u32], at: f64) -> u32 {
    let vals: Vec<u32> = keys.iter().map(|k| k * 10).collect();
    let ts = vec![at; keys.len()];
    let clock = vec![i64::MIN; keys.len()];
    vm.execute_batch(
        state,
        prog,
        &[
            u32s_as_bytes(keys),
            u32s_as_bytes(&vals),
            f64s_as_bytes(&ts),
            i64s_as_bytes(&clock),
        ],
        keys.len() as u32,
    )
}

/// One tier-3 batch of the differential: a program, its image's 20 live
/// keys, and the batch.
enum TierThree {
    Map { keys: Vec<u32>, vals: Vec<u32> },
    Ttl { keys: Vec<u32> },
}

impl TierThree {
    fn map(keys: Vec<u32>) -> Self {
        let vals = keys.iter().map(|k| k * 10).collect();
        Self::Map { keys, vals }
    }

    fn program(&self) -> Vec<u8> {
        match self {
            Self::Map { .. } => wide_map_program(),
            Self::Ttl { .. } => ttl_wide_program(),
        }
    }

    fn image(&self, vm: &mut Vm, prog: &[u8]) -> Vec<u8> {
        match self {
            Self::Map { .. } => wide_state(vm, prog),
            Self::Ttl { .. } => {
                let mut state = init(prog);
                let live: Vec<u32> = (1..=20).collect();
                assert_eq!(OK, ttl_upsert(vm, &mut state, prog, &live, 100.0));
                state
            }
        }
    }

    fn run(&self, vm: &mut Vm, state: &mut [u8], prog: &[u8]) -> u32 {
        match self {
            Self::Map { keys, vals } => upsert_values(vm, state, prog, keys, vals),
            Self::Ttl { keys } => ttl_upsert(vm, state, prog, keys, 101.0),
        }
    }
}

/// Inside an overflowed window tier 3 still runs on a copy: the same batch
/// over the same image answers, writes and names its growth the same there
/// as on the journal, with a window open or none: fitting and refused
/// batches, ones whose writes overflow the journal, and a TTL batch.
#[test]
fn a_dry_run_on_the_journal_answers_as_one_on_a_copy() {
    let filler: Vec<u32> = (1..=20_000).collect();
    let (fits_over, fits_over_vals) = over_budget(2);
    let (refused_over, refused_over_vals) = over_budget(12);
    let batches = [
        TierThree::map([100, 101].repeat(5)),
        TierThree::map([100, 101, 102].repeat(4)),
        TierThree::Map {
            keys: fits_over,
            vals: fits_over_vals,
        },
        TierThree::Map {
            keys: refused_over,
            vals: refused_over_vals,
        },
        TierThree::Ttl {
            keys: [100, 101].repeat(5),
        },
        TierThree::Ttl {
            keys: [100, 101, 102].repeat(4),
        },
    ];
    for (index, batch) in batches.iter().enumerate() {
        let prog = batch.program();
        let mut copied = Vm::default();
        let mut on_copy = batch.image(&mut copied, &prog);
        copied.undo_enable(&on_copy).expect("window");
        assert_eq!(
            ErrorCode::Ok,
            copied.map_upsert(
                MapStrategy::Last,
                false,
                &mut on_copy,
                1,
                &filler,
                &filler,
                None,
                CmpType::U32,
            )
        );
        assert!(
            copied.undo_has_overflow(),
            "the filler overflows the window"
        );
        let image = on_copy.clone();
        let copy_code = batch.run(&mut copied, &mut on_copy, &prog);
        for window in [false, true] {
            let mut journaled = Vm::default();
            let mut on_journal = image.clone();
            if window {
                journaled.undo_enable(&on_journal).expect("window");
            }
            let journal_code = batch.run(&mut journaled, &mut on_journal, &prog);
            let counts = journaled.capacity_counts();
            assert_eq!(
                1,
                counts.dry_run_fit + counts.refused,
                "batch {index}: tier 3 decided it"
            );
            assert_eq!(copy_code, journal_code, "batch {index}, window {window}");
            assert_eq!(on_copy, on_journal, "batch {index}, window {window}");
            assert_eq!(copied.needs_growth_slot(), journaled.needs_growth_slot());
            assert_eq!(copied.needs_growth_room(), journaled.needs_growth_room());
        }
    }
}
//#endregion smoo/columine!n/dry-run-copies-no-state
