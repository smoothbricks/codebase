# Capacity dry run

## 1. Scope

Capacity admission decides, before a batch's first write, whether every slot the batch can grow has room for it, so a
batch that cannot fit answers `NEEDS_GROWTH` with nothing written and its host grows the slot and runs it again. Its
first tier bounds each slot's demand by the batch's row count; its second reads the rows the slot lacks. Its third
decides what neither can (repeated new keys, effects the probe does not model) by running the batch once before it runs
for real. Execution is deterministic, so that run's answer is the real one.

## 2. The dry run copies no state

<a id="smoo/columine!n/dry-run-copies-no-state"></a> The dry run runs the batch in place, under a savepoint of the VM's
undo journal, with the change feed and the watch log suspended. Whatever it answers, it then rolls the image back to
that savepoint without settling the watch log, writes back the change flags and write sequences an open change-flag
boundary records only when it closes, and answers what the run answered. A VM with no window open opens one for the dry
run and ends it after. The cost is the journal's records of the bytes the batch changed, never a copy of the image: a
full state copy is the journal's overflow path alone. Inside an overflowed window no savepoint taken now can be rolled
back to, so there the dry run runs on a copy of the image of its own, as the overflow already holds one.

A dry run that overflows the window it runs in takes the overflow's shadow copy, and its rollback to the savepoint taken
before the overflow is exact. Memory that cannot back the journal's records refuses the batch with `OUT_OF_MEMORY`, with
nothing written, and leaves the window's own refusal as it found it.

## 3. Tests

- <a id="smoo/columine!n/dry-run-copies-no-state"></a> in `columine-vm/tests/capacity_admission.rs`, a batch fitting and
  one refused at tier 3, over an image far larger than the batch, with no window open and inside one, allocates no
  buffer of half the image; the refused one leaves the image as it was, and the window's rollback undoes the fitting
  one; and the same batches answer, write and name their growth the same on the journal as on a copy inside an
  overflowed window.
