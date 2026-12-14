# APFS Storage

cowshed stores its durable artifacts on two dedicated APFS volumes in one container — the store volume and the
build-cache volume — and derives all runtime state from the filesystem and the kernel. Nothing cowshed creates is
visible in Finder, the Desktop, or the user's home directory listing — and no image, store or Cargo-output churn lands
on the Data volume, so the user's unique data keeps its metadata, fsck time, and snapshots to itself.

Repository identity, logical layout, shared metadata and retention policy belong to [01_storage.md](./01_storage.md).
This companion owns the macOS/APFS implementation. The other macOS host constraints — Spotlight policy, launchd,
Gatekeeper, Seatbelt, the kernel's process and socket interfaces — are indexed in [01c_macos.md](./01c_macos.md), which
links back to the sections here.

## Images

- **Format**: one — a RAW (UDRW) image (`.dmg`) holding one case-sensitive APFS volume, stored as a sparse file on the
  store's APFS filesystem. There is no second runtime format, fallback, converter, or format field in metadata: `.dmg`
  is the only image extension anything enumerates or attaches. A recorded path naming a file in any other format, such
  as a re-adoption input, is refused before anything runs, naming the format by its extension and the path. macOS 26
  remains the floor. Every image starts as a clone. Each store keeps one **blank template** per capacity and owner,
  `.blank/<capacity-bytes>-<uid>-<gid>.dmg`, and a **mint** — adopt's main image, a build volume's first touch — is one
  `clonefile` of it to the image's canonical name plus one in-kernel attach ("Mounts"), verified with pinned
  `fsck_apfs -q` before `mount_apfs` mounts the exact volume at the requested root with `nobrowse,owners,noatime`. The
  clone takes the canonical name whole, so the name only ever holds a complete, formatted volume. A template is minted
  lazily, the first time a store mints at its capacity, in five unprivileged steps: a sparse file of `<capacity-bytes>`
  created exclusively (`O_CREAT|O_EXCL`, `ftruncate`, `fsync`) as `<stem>-minting-<nonce>.dmg`, with no disk tool, which
  the kernel's RAW class attaches as a disk of that length (measured 2026-10-22: a zero-block 1 GiB file attached, took
  `newfs_apfs`, passed `fsck_apfs -q` and detached cleanly),
  `hdiutil attach -kernel -nomount -noverify -nobrowse -imagekey diskimage-class=CRawDiskImage -plist <image>`,
  `newfs_apfs -U <uid> -G <gid> -e -v <label prefix> <whole-device>`, a `fsck_apfs -q` of the new volume, and
  owned-registry `hdiutil detach -verbose <whole-device>` of that exact whole device; only then is it renamed to its
  name. Only minting takes the template's lock, and a minter that finds the template once it holds the lock returns it,
  so concurrent first mints make one template and a mint that finds it needs no lock at all. Each minter stages under a
  name of its own (`-minting-<nonce>`), so a path is attached at most once: a minter killed with its attach still queued
  on `storagekitd` can have that attach land after the next minter removed its file, and on the single reused `-minting`
  name it landed beside the next minter's attach, leaving one path attached twice. Before it starts, a minter releases
  every attachment the kernel holds for any of the template's staging names (old reused name included) — the inventory
  decides, since an attachment outlives its file and keeps its path — and removes their files. No attach runs for a path
  the kernel already holds: the image driver refuses a second attach of one file, but not of a new file at the same
  path. The attaching user owns the image's device nodes, so formatting needs no privilege, and `-U`/`-G` make the
  volume root the invoking user's from the start — which is why the owner is part of the template's name. `diskutil`'s
  own `--fs APFS` is not used: it cannot ask for case sensitivity, and it leaves a root-owned volume root that an
  `owners` mount cannot write and only root can hand over. Like every clone, a minted volume shares its template's APFS
  volume and container UUIDs (nothing records or reads them; see "Ownership, identity, and the volume label") and
  carries its label. A capacity gets a template of its own rather than a clone of another grown to fit: growing the
  container is a `diskutil apfs resizeContainer`, a second `storagekitd` call on every such mint (0.93–1.0 s measured on
  a loaded host), where a template costs one mint per store and capacity (0.57–0.63 s measured).
- **Case-sensitive, always**: `-e` is the entire cost — one flag at creation. Clones copy the volume as it is, so `fork`
  never repeats it. A case-sensitive volume holds every path a repository can contain, including paths that differ only
  in case, which a case-insensitive volume merges. The checkout's own volume does not matter: adopt copies from it and
  sets the copied repository's `core.ignorecase` to `false` (02_workspaces.md).
- **Capacity and allocation**: 100 GiB sparse. Capacity is a cap, not a reservation; a 300 GiB image does not reserve
  300 GiB on the host. Override per project via `.cowshed.toml` `capacity`. Creation uses only the sparse-file path
  above — a file created and lengthened with no disk tool — never `hdiutil create -type UDIF`, which preallocates the
  nominal capacity. Copies preserve holes with `clonefile` or a hole-aware data copy. Allocation checks use
  `st_blocks * 512` and `du`, not the apparent file size. Re-adoption records the current source and build images'
  capacity from their authoritative kernel IOMedia mappings before detaching them; an old image's apparent file length
  is not its virtual capacity. The fresh RAW image keeps that recorded capacity.
- **Live source snapshots**: a RAW file has no outer allocation directories, chunk tables, or bitmap that a clone can
  capture from mixed generations. Source-image snapshots read the source volume's current kernel mount flags, flush the
  volume only when it is read-write, and flush the backing file before descriptor-cloning the live image. A read-only
  mount has no dirty volume writes; its volume flush is skipped, not an EROFS error suppressed. Any flush failure on a
  read-write mount remains an error. Capture never unmounts, detaches, seals, or changes the source's mount flags. The
  clone is verified with pinned `fsck_apfs -q` before its first mount. A shell whose cwd is in main, an editor, or a
  source watcher does not prevent a fork. This is filesystem crash consistency, not an application-state guarantee:
  build volumes still use the sealed seeds and writer exclusion in 16_build_volumes.md.
- **Space reclamation**: sparse creation does not imply automatic return of guest-freed space. The measured RAW producer
  retained a deleted 1 GiB payload's host allocation after guest sync, image fsync, clean unmount, and detach.
  `hdiutil compact` supports SPARSE and SPARSEBUNDLE, not RAW. Reclaim guest-freed space by the verified re-adoption
  transaction in 02_workspaces.md: copy the live filesystem into a fresh sparse RAW image, verify its contents and Git
  state, and retain the old image until verification passes. The host reclaims old blocks only when the retained image
  and every clone sharing them are explicitly released. This costs a filesystem copy; neither `defrag` nor a sparse-file
  copy identifies guest-freed nonzero blocks.
- **Clone cost follows extents, not size**: `clonefile` shares the source file's extent map, and the first mutation of
  either file copies that map, wherever it lands (a write at any offset, an append past the end, even a metadata-only
  `ftruncate`), at a cost that scales with the extent count, not the offset; every write after it is free.
  `hdiutil attach -nomount` does not trigger the copy; the read-write `mount_apfs` does, because APFS writes its
  checkpoint, so a clone's first mutation is its mount (for a clone resumed after a crash, whatever writes it first) and
  cowshed writes nothing ahead of it. A fork's clones pay the copy in their mounts, after the fork has let go of its
  source's image lock, which a git-worktree fork keeps (16_build_volumes.md, "Fork"). Whichever file of a clone family
  is mutated first pays the whole copy: writing both files at once makes both wait, and a clone left unwritten leaves
  the copy to the source's next write, after which the clone's first write is cheap. Writers of unrelated files on the
  container keep completing during most of it, so this is clone-family contention, not an intermittent container-wide
  stall; correlation with a live Nx freeze does not by itself identify which overlapping image operation caused it.
  Fewer extents reduce map-copy work; yielding outside the syscall cannot split it ("Freeing an image"). When a clone
  shares an image's blocks, rewritten blocks move to new runs, so an image gains extents from its own rewrites while
  forks share it: a dependency reinstall or build outputs rewritten in main, never writes into a workspace, which do not
  touch main's extent map. Build state lives on volumes replaced at each land rather than in main's image
  (16_build_volumes.md, "Why two volumes"). **A fork warns on measured clone time, never on an extent count** (the
  owner's ruling, 2026-10-28). When a fork's fresh source-image clone spends more than **4 s** of attach and mount work
  (lease waits excluded; the mount is the clone's first write, so it carries the map copy), the fork prints one warning
  and proceeds. It names the measured time and the source, says that every fork of that source pays it, and says what to
  do: find what the source rewrote (a `find -xdev -type f -ctime -1` over its mount, counted by directory), keep it
  still (install there only when its lockfile changed, never delete or force-reinstall its `node_modules`, build in
  sheds), then `cowshed defrag <source>` while it is idle. A resumed clone and a build-volume clone do not warn; main's
  seed is compacted on its own (16_build_volumes.md, "Seed compaction"). `doctor` counts each workspace source, live
  build source and build seed with one `F_LOG2PHYS_EXT` query per contiguous run, reporting `main-extents`/
  `source-extents`, `pending-source-extents`, `build-source-extents` and `build-seed-extents` against the actual image
  path as information, never as a warning: no count predicts the clone time, and doctor holds no measured one. Build
  diagnostics select published images of current owners; a retired incarnation is not the current owner's fork source or
  its defrag target. Before anything writes it, each fresh workspace or build clone proves its actual detached
  generation, not a cached estimate of its still-writing source. A resumed pending clone is proved again. Workspace
  initialization is followed by a flush and a second bounded proof before activation; build seeds prove their final
  generation after their freshness mark, before publication, and revalidate it across publication. Device/inode, length,
  allocated blocks, and nanosecond mtime/ctime bind a proof to the physical write generation, not HEAD; missing,
  changing images cannot claim fork readiness. The proof's walk stops counting at 7,141 runs, so proof work stays
  bounded however fragmented the image is; doctor's full diagnostic walk is explicit. Proof collection is additional
  work. `defrag` is the remedy: it rewrites every published seed of the named incarnation and its registered live build
  source, as well as the workspace image. Each build rewrite retains its exclusive admission claim, closes Nx, refuses
  holders without force, restores the mount state and preserves a detached seed's build-freshness time. Per-build-image
  counts and copied bytes are reported separately from the workspace result. It detaches the workspace as `resize` does
  — a busy volume refuses before the image is touched — copies the image's data regions with plain `pread`/`pwrite` into
  `<image>.defrag` beside it (never `clonefile`, `copyfile(3)`, or `std::fs::copy`, all of which clone on APFS and would
  share the old map), punches interior holes after each following write and the trailing hole after sizing the copy
  (APFS may allocate zero blocks when extending it), `F_FULLFSYNC`s it, renames it over the image, syncs the directory,
  and verifies the result by attaching it before restoring the mount state it found (a restored mount is an attach, so
  it advances the grant revision: 05_gateway.md, "every attach advances"). The copy runs at 3.1–5.4 GB/s on the store
  volume (8.9 GiB in 1.8–3.1 s, an 8,871-extent image back to 579). Nothing rewrites an attached image: a DiskImages2
  attachment's helper holds an exclusive lock on the file (another `O_SHLOCK` or `O_EXLOCK` open fails with `EAGAIN`),
  and `diskutil image resize` and `diskutil image create from` refuse it as well; an in-kernel attachment takes no lock
  ("Mounts"), and the verb's own detach and the registry exclude it. The copy needs, and keeps, free space equal to the
  image's allocated bytes while earlier clones still share the old blocks; the verb refuses before detaching when the
  store volume lacks it. Nothing enumerates `<image>.defrag` as an image or sidecar; the next `defrag` replaces one an
  interrupted run left, and `doctor` names it until then. Mains are never detached implicitly (the gateway keeps them
  mounted), so no path rewrites main on its own; main's detached seed is rewritten by seed compaction
  (16_build_volumes.md, "Seed compaction") with this same copy. A refused resumed clone remains pending because it may
  contain the only copy of dirty or unlanded work. Its hint names `cowshed defrag <pending-destination>`, not its
  source: the command opens without replaying the failed fork, claims the existing creator-intent lease, revalidates the
  exact pending metadata under its image lock, and rewrites the same payload without activating it or changing its
  journal phase. A live creator refuses the rewrite. Retrying the original fork then resumes those same bytes; nothing
  deletes a pending image to satisfy an extent budget.
- **Detached growth**: under the image's lease, an `O_EXLOCK | O_NONBLOCK | O_NOFOLLOW` open refuses a file a
  DiskImages2 helper holds and excludes such an attach until the write is durable. An in-kernel attachment takes no
  lock, so growth then refuses (`EWOULDBLOCK`, as a held lock does) when a registered in-kernel drive holds the opened
  file. The kernel names each drive's backing file in its `backingstore-id` property,
  `{"writeable-components" | "readonly-components" = ("d<dev>:i<ino>")}` (read from `ioreg` for a read-write and a
  read-only attach, 2026-10-22), which still names the file after its path was renamed or unlinked, so an alias path is
  refused too and no path is stat'd. Each drive is judged by itself: one whose `backingstore-id` is absent, unreadable
  or malformed refuses only an image at its `KDIURLPath`, the path its attach was handed, and growth otherwise proceeds
  with a warning that names it, since a rename or alias of the file it holds goes unseen; a drive that names its file
  neither way is named in that warning too. A drive whose `KDIURLPath` names no local file (`ram://<sectors>`, a RAM
  disk, which registers no `backingstore-id`) holds no file and is neither refused nor named. Only a positive match
  refuses: a drive the registry cannot identify never makes growth or detached capture unavailable host-wide. The lease
  excludes cowshed's own attach of the image until the write is durable. The RAW file's length is its virtual capacity.
  Refuse a requested length not aligned to 4 KiB or not strictly larger than the existing length; extend with
  `ftruncate` and power-loss flush before closing. Extending creates holes, not a host allocation of the larger
  capacity. There is no image header or allocation map to parse or rewrite. Cowshed then attaches and verifies its own
  image, grows the container with `diskutil apfs resizeContainer`, and checks kernel capacity. A crash between file and
  container growth leaves a larger image around the old container: equal-capacity resize is refused, while a larger
  resize completes both steps.
- **Detached capture** (a blank template, an unmounted seed): the clone holds the source's image lease and a shared
  `O_SHLOCK | O_NONBLOCK | O_NOFOLLOW` descriptor through `fclonefileat`, and refuses (`SourceAttached`) a source any
  registered in-kernel drive holds, by the `backingstore-id` rule of detached growth. The lock excludes a DiskImages2
  attach, the lease cowshed's own in-kernel attach of that path; a mounted source is captured live instead.
- **Volume name**: the repository name for `main`, `<repo> — <workspace>` for every other workspace. The volume name is
  a label and nothing else: Finder shows it in place of the directory name for a mounted volume's directory, so it is
  written for the person looking at it. Nothing parses it, nothing classifies a volume by it, and nothing derives
  identity from it — renaming a volume by hand (`diskutil rename`) changes the label and nothing else. Identity comes
  from where the backing image lives and from the in-image marker; see "Ownership, identity, and the volume label"
  below. A minted image carries its template's label, its store's namespace's prefix (`[cowshed]` for production,
  `[cowshed-test-<ns>]` or the shared test template's `[cowshed-test]` for a test store, 01_storage.md "Host
  namespace"), until its workspace's supervisor relabels it off the provisioning path. Every mounted live build volume
  is named too (16_build_volumes.md, "Substrate"). A successful descriptor rename posts Disk Arbitration's VFS update
  notification so diskutil and Finder refresh their cached display names; no Disk Arbitration rename is used.
- **Spotlight**: neither setup nor the boot service writes Spotlight policy; session and build volumes stay unindexed
  through where they mount ([Stable workspace mount root](#stable-workspace-mount-root)). In mds **2418.6.3.9.400
  arm64e**, an admitted mounted `AppleAPFSVolume` reaches a constructor path that acquires an owned IOKit port and
  forgets its name without releasing the send right. Ordinary unmount/eject cannot recover that ownership; a process
  reap releases it, not an indexing exclusion or reload. The constructor admission, branch evidence, controls and host
  mitigation are specified in [Spotlight media references](#spotlight-media-references). Cowshed does not restart mds as
  part of an image operation.
- **Time Machine**: nothing to set. Backup policy is one per-volume decision, not path exclusions, and Time Machine
  already leaves the store volume out: measured on macOS 26.6, `tmutil isexcluded /private/cowshed/store` reports
  `[Excluded]` though cowshed applies no exclusion (it runs no `tmutil`). Durability is git (`cowshed push`), never
  backup.

## Mounts

APFS image attach uses
`hdiutil attach -kernel -nomount -noverify -nobrowse -imagekey diskimage-class=CRawDiskImage -plist <image>` exactly
once, naming the exact backing image. Read-only attachments add `-readonly`; attachment stays `-nobrowse`, and mount
options select workspace visibility. `-kernel` serves the RAW image from the kernel's own file backing store (`KDIURL` →
`KDIFileBackingStore` → `KDIReadWriteDiskImage` → `KDIDiskImageNub` → `IOHDIXHDDriveInKernel` →
`IODiskImageBlockStorageDeviceInKernel`): no userspace image helper serves its I/O, so none can stall, outlive its image
or hold a notification ("The IOMedia match-notification ceiling"). A retained re-adoption input (02_workspaces.md) is
RAW like every image and attaches the same way, read-only. Nothing cowshed attaches goes through DiskImages2
(`diskutil image attach`, served by `diskimagesiod`), and an image in any other format is refused, never attached there.
DiskImages2 attachments are read and released too, since an earlier build or another tool may hold one. An in-kernel
attachment takes no lock on its backing file: with one attached, `flock` `LOCK_EX` and `LOCK_SH` and an `O_EXLOCK` open
were all granted (2026-10-22), so no rule reads a granted lock as proof that an image is detached ("Images", detached
growth). A second in-kernel attach of the same file through a hard link returned the existing whole device instead of a
second one, and a read-only second attach was refused `EBUSY`. The driver choice and its measurements are in "The two
drivers, measured on one 1 GiB RAW image". Cowshed joins the reported whole device and one freshly probed APFS volume to
that image in the current I/O Registry, opens the raw volume read-only and rechecks ownership under that pin. Absence, a
conflicting device, multiple volumes or unreadable ownership refuses. Before the first mount, pinned
`fsck_apfs -q <raw-volume>` checks the filesystem; any nonzero result refuses publication and releases only the new
owned attachment or reports its cleanup refusal. The ordinary mounted path does not retry attach or verification.

Mount is `mount_apfs -o nobrowse,owners,noatime <verified-volume-device> <mountpoint>` as the invoking user; `--browse`
omits `nobrowse`, and read-only access adds `rdonly`. The existing root-owned event-store repair uses the same helper
with its distinct `nobrowse,noowners` policy, without `noatime`, then restores the original workspace policy. The
mountpoint exists before attach. The image lease and raw volume pin remain held across the host namespace lease wait and
the helper: the already-proven exact image/whole-device/volume identity cannot be recycled while that pin is held. There
is no combined `--mountPoint` attach, `diskutil mount`, fallback, retry or StorageKit cached-family selection. A mount
refusal retains the actual command status and diagnostics.

After success, cowshed holds the requested mount root and verifies it is the filesystem root sourced from the pinned
volume before publication or any in-image marker write. A failed attach, malformed reply, mount refusal or wrong
root/device releases only the new owned attachment or reports its cleanup refusal. An already-attached formatted or
recovered volume uses the same pinned `mount_apfs` boundary. Blank formatting, resize and fixtures deliberately
exercising an unmounted state retain `--noMount` and explicit `fsck_apfs -q` where required. Namespace-only unmount and
owned-image release use `funmount` on the same held, proven `OwnedVolumeRoot` descriptor, not a mountpoint path, BSD
device name or Disk Arbitration view. The root's filesystem identity comes from `fstatfs` on that descriptor. Each
ordinary attempt is unforced. The image lease and registry-proven raw volume pin preserve authority across namespace
admission, the native operation and its compound postcondition. After every owned volume is absent and pins are
released, guarded `hdiutil detach -verbose` releases the exact physical whole device, only when this euid owns the
attachment or is root ("Release authority"). There is no general-eject, DA-unmount, path/device substitution or
automatic fallback. This does not claim Spotlight releases departed references.

### Owned-registry mount boundary

A stale or foreign StorageKit descendant cannot authorize a mount or veto mounting the owned volume. On 2026-10-14 at
**21:28:12.102 +04:00**, `storagekitd[90506]` rejected the lease-overlap fixture's combined attach/mount with
`Error Domain=NSPOSIXErrorDomain Code=22 (Multiple disks to mount, cannot specify mount point)`. The fresh image owned
physical **disk177** and APFS volume **disk179s1**, whose OS fsck returned **0**. Failure cleanup nevertheless requested
unmount of stale **disk177s1** twice. The prior native release had succeeded and its exact registered tree departed;
release alone therefore did not repair this second cached-family selection. One exact-image no-mount attach followed by
pinned filesystem verification and `mount_apfs` of the exact freshly probed volume is the owner-layer cutover, not a
cache reset, delayed retry or parser waiver. Acceptance retains the original real lease-overlap lifecycle and its
complete cleanup expectation.

### Spotlight media references

Discovery starts in `MDSVolumeManager`, not in the index store. `-[MDSVolumeManager setUpDiskArb]` registers a Disk
Arbitration appeared callback matching `VolumeMountable == true`. Its dispatched block requires a nonnull `VolumePath`
and a `VolumeKind` other than `autofs`, then calls `+[MDSDisk createWithDADisk:andPathURL:synthetic:]` with
`synthetic=false`. The VolumePath-description-changed callback has no registration match filter: when the changed keys
include `VolumePath`, it applies the same kind/path checks and constructs a missing record. A known record with a
nonnull path is renamed instead; a null path enters unmount bookkeeping. Thus `--noMount` avoids discovery only until a
real mount path appears. Boot-data, requested-volume, synthetic mountpoint and login/home discovery also enter the
common factory.

mds **2418.6.3.9.400 arm64e** (binary UUID `E1E46335-715A-3AA8-A2DB-E41C09923418`) leaks the owned media port inside
`-[MDSDisk initWithDADisk:andPathURL:cPath:synthetic:volumePropertyFlags:stat:statfs:roleBits:]`.
`IOServiceGetMatchingService` at preferred address `0x1000fa588` returns the owned port, saved in `x26`. On the ordinary
`AppleAPFSVolume` success path, `0x1000fa81c` releases the properties CF dictionary and `0x1000fa820` branches over
`IOObjectRelease` at `0x1000fa828/0x1000fa82c`; a missing properties dictionary also bypasses the port release. The port
name is never transferred to an owning field and is later overwritten. The apparent `_parentFsUUID` field owns a CFUUID,
and `_daDisk` owns the original CF DADisk; their destructor releases do not balance this separate IOKit lookup. The
earlier `DADiskCopyIOMedia` lookup is balanced and is not the leaking acquisition.

The release branch is reachable only when conformance to `AppleAPFSVolume` is false, or when obtaining the parent of an
`AppleAPFSSnapshot` fails. It is not a later volume-disappeared, watched-set removal or periodic-reconcile branch for a
successfully identified APFS volume. Once this constructor forgets the port name, those paths have no owner through
which to release it. The right survives that mds process until process teardown. No signal provides selective cleanup:
this executable registers no SIGHUP handler, its SIGUSR1/SIGUSR2 handlers return immediately, and SIGINT/SIGTERM enter
shutdown. A daemon relaunch is process teardown, not a successful reconciliation of one departed volume.

Admission is not unconditional for every mounted APFS volume. The common factory opens the mount path and uses
`fgetattrlist` with `ATTR_CMNEXT_NOFIRMLINKPATH` to obtain its kernel-resolved filesystem path, without firmlinks. It
does not trust the URL spelling or stop at a symlink. Before construction, `strstr` rejects any path containing
`/firmwaresyncd.`, `/var/tmp/livefs`, `/var/folders/`, `/System/Volumes/Update` or `/msu-target-`, with failure reason
`-8`. These are substring tests, not root-prefix tests: `/private/var/folders/cowshed/502/mnt/...` matches;
`/var/cowshed/...` does not.

The factory then requires successful stat/statfs and filesystem-identity checks; an ordinary directory on Data is not a
distinct volume. For an `apfs` filesystem it asks `APFSVolumeRole` about the actual mount-source device. Query failure
refuses construction, and accepted roles are exactly `0`, `1`, `2`, `0x10`, `0x40`, `0x180` and `0x240`; other roles
fail with reason `-5`. An ordinary role-0 workspace outside the excluded canonical paths is admitted. The factory
selects `MDSDiskAPFS`, whose initializer calls the base initializer that loses the port above. There is no image-format,
`nobrowse`, read-only, owners/noatime, Spotlight-marker or Search Privacy admission gate. Cowshed must not impersonate
firmware/update paths or assign a false filesystem role to evade discovery.

The disappeared callback releases the disk record: it calls `copyDiskDisappeared:`, removes the DADisk map entries and
calls `diskUnmountComplete:`. That closes record ownership, not the separate, forgotten matching-service port.
Index-store policy runs after construction and cannot repair that missing release.

The controls on this build identify each object by its attach-reported device and registry ID, then join root `lsmp`
rights against the live I/O Registry after successful release, with the same mds process throughout:

- Seven mounted APFS volume instances each retained one Mach send right with user-reference count **1** after leaving
  the registry. These cover fresh unique-UUID images, read-write and compressed read-only images, `/Volumes` and a
  custom `/private/tmp` mount, reattachment, and two volumes in one container. The two-volume case retained one right
  for each volume independently; duplicate UUIDs are not required.
- Two mounted HFS+ volumes, one writable and one compressed read-only, retained no IOKit media rights. One APFS volume
  attached but never mounted retained none. Image creation/conversion alone added no retained rights.
- A separate single-volume RAW comparison retained the exact departed APFS object through all four sequences: default
  hdiutil attach/detach, diskutil noMount plus manual mount/native unmount/hdiutil detach, combined DA attach/mount plus
  hdiutil detach, and combined DA attach/mount plus diskutil eject. Changing to DA ownership therefore does not itself
  prevent this mds defect.
- The accumulated cohort contained **7,221** departed AppleAPFSVolume objects held by mds and none held by DA. Process
  teardown freed **7,220**, leaving one other departed object; image-device counts were unchanged. This distinguishes
  the APFS port leak from the separate DI2 device/client leak.

- Two fresh APFS volumes mounted under the genuine Darwin per-user temporary root took **no** mds media right: one
  through its direct path, one through an outside symlink resolving into that root. DA recorded
  `/private/var/folders/...` for both. The same mds PID **27210**, launchd generation **5**, remained throughout; no
  daemon restart accounts for the result. This measures canonical-path admission, not marker effectiveness.
- Measured again on 2026-10-22 against mds PID **168**, which held 891 `AppleAPFSVolume` rights, 880 of them departed,
  one 64 MiB volume per arm, mounted with `mount_apfs`: a RAW in-kernel image and a `ram://` volume each left mds a
  right under `/private/tmp`, kept after detach; the same two under the Darwin per-user temporary root left none. The
  departed rights came from mounts outside `/var/folders/`: real-APFS test fixtures under `/private/tmp`, the nx-plugin
  RAM temp volume at `/Volumes` and its `/private/tmp` staging mount, and smoke projects adopted under `/private/tmp`.
  So every real-APFS test fixture mounts below its test namespace's directory `/private/var/folders/cowshed/<uid>/<ns>`
  (08_testing.md) and the RAM temp at `/private/var/folders/cowshed/<uid>/ram3` (a test namespace's at `<ns>/ram3`), its
  leaf naming the revision (`packages/4-devtools/nx-plugin/README.md`); a main's mount at its checkout path is the one
  cowshed mount mds still admits, once per remount.

Cowshed must not depend on mds releasing these references to finish unmount, eject, reclamation or publication.
Attachment presence is the kernel's current registered image/device mapping, not the class's still-live instance count.
Accumulated departed volumes must be surfaced as a named doctor finding with their counts and an attribution next step,
separately from image-device attach-pool headroom. On the measured host, a separately managed watchdog reaps mds when it
holds more than **500 AppleAPFSVolume rights**, recording `mdsAPFS` and `mdsKilled`. That bounds accumulation; it does
not repair mds or free leaked DI2 image devices. Indexing suppression is not evidence of absent or released media
references.

### Stable workspace mount root

On macOS the session mount root is fixed at `/private/var/folders/cowshed/<uid>/mnt`, where `<uid>` is the invoking
user's numeric UID. `/var/folders` is its familiar spelling; cowshed derives the canonical path, never stores or accepts
a configured alternative. The path deliberately reaches the pre-constructor exclusion above, before mds can acquire the
port. It is a real mount directory, not an index-policy flag, a fake OS-update path or a renamed volume. Nothing mounted
beneath it is indexed, so cowshed writes no Spotlight policy for its volumes, at setup or at boot. A main still mounts
at its original checkout path; this policy does not relocate existing checkouts or release references mds already holds.
An indexed custom root also lets Spotlight hold workspace mounts busy during detachment, as observed during host
migration: the fixed physical path must avoid Spotlight admission, not merely have a different spelling.

`cowshed setup` provisions the root in its existing privileged transaction: `/private/var/folders/cowshed` is root:wheel
mode **0755**, and its `<uid>` and `mnt` directories are owned by the invoker with mode **0700**. Setup creates missing
directories idempotently, attests ownership and type, reports the fixed path, and refuses a symlink, non-directory or
foreign owner rather than writing through it. No separate operator mkdir, daemon bounce or automatic move of an attached
workspace is required. Ordinary session and build mountpoints are created beneath `mnt` on demand.

The fixed `mnt/` component is part of the policy. `dirhelper`'s scheduled cleanup addresses the `T` and `TemporaryItems`
children of `/var/folders/<first>/<second>`; boot cleanup also addresses `Cleanup At Startup` and `X`, and `C` in safe
boot. It does not recurse through an arbitrary `mnt` child. Placing repository owners directly under `<uid>` could
collide with those names on case-insensitive Data. An OS-generated per-user `T` path is not a stable path contract
across boots; cowshed therefore provisions its own stable subtree, outside those cleanup slots. Empty mountpoints can be
recreated without moving the backing images. This is not a new Time Machine policy: backup inclusion remains a
per-volume decision.

There is **no mount-root configuration** and `setup` has no `--mount-root` option. Linux likewise derives its fixed
`~/.cowshed/mnt` root. The supported way to use another access path is an operator-created symlink **from the preferred
path to the canonical root**, for example `ln -s /private/var/folders/cowshed/$(id -u)/mnt ~/workspaces`. Never replace
the canonical root with a link to an indexed directory: the kernel-resolved physical mount path is what mds admits.
Cowshed's probe and workspace jobs use canonical mount paths; identity rules anchored only at an alias are not reliable.

An existing `host.json` with a custom `mountRoot` is refused on read, with the configuration file, recorded root and
required fixed root named. The reader neither ignores the value nor rewrites the file, moves mounts or attaches at the
new path. The operator uses the previous installed build to stop workspace jobs/daemons and detach every session and
build volume at the old root, resolves busy holders (including Spotlight), and audits path-bearing detached metadata and
sandbox grants before reattachment. Only after that explicit maintenance boundary does the operator remove `mountRoot`
from `host.json`, preserving credential routes and mode 0600, and run the new build's ordinary `cowshed setup`. There is
no automatic live migration and no requirement to move backing images. A legacy `mountRoot` already equal to the derived
root is harmless to read and is omitted on the next ordinary configuration save.

The 2026-10-14 production-provisioning proof created the root with the ownership/modes above, then ran the real CLI
parser/dispatcher against an isolated scratch host: adopt, doctor, fork, rm, doctor. Fork published the expected payload
beneath the stable root in **0.950 s**; rm completed in **1.094 s**. Across before-fork, after-fork and after-rm
censuses, AppleAPFSVolume instances/registered/departed were **527/79/448 -> 528/80/448 -> 527/79/448**; IOMedia were
**83/74/9 -> 84/75/9 -> 83/74/9**. The same mds PID **27210** remained running and held no right to the exact new APFS
object **0x100081ffa**, either while mounted or after removal. The live host configuration remained byte-identical; only
the scratch host selected the new default, and all owned scratch images/mounts were released.

This proves the session-root APFS prevention, not that every class counter returned to baseline. The DI2
instances-minus-registered readings increased for AppleDiskImageDevice (**528 -> 529**) and DIDeviceIOUserClient (**524
-> 525**), so the manual example failed its unchanged four-class oracle. That failure remains a measured fact; it does
not by itself identify a surviving object or an uncompleted release. The subsequent trace below closes the operational
release question. Other pre-existing build jobs were not cancelled; this receipt does not claim host-wide idleness.

### Release and device custody

The 2026-10-14 **15:43:32–15:43:45 +04:00** scratch-host trace observed release, not merely absence from inventory. DA
received eject for each owned whole device and logged **eject ongoing -> removed whole device -> removed APFS container
-> removed APFS volume -> ejected success**. This covered the blank template and adopted main on
**disk37/disk38/disk38s1**, then the fork on **disk39/disk40/disk40s1**. Each attachment had a fresh diskimagesiod
instance: PIDs **2329**, **3391** and **4276**. Each logged file-descriptor unlock, its exact-device termination
callback, zero remaining client connections, **signal_terminate** cancelling Mach ports and waiting for its barrier,
**DIIOManager::~DIIOManager(): Closing IO user client**, and **Shutdown is complete**. The fork published in **1.503 s**
and rm completed in **1.541 s**.

The traced fork registered device **0x1000825b6** and client **0x1000825b7** under helper **4276**, a different pair
from the earlier proof (**0x100081fe4/0x100081fe5**, helper **38849**). Both pairs left the registry. The earlier helper
was absent and a root all-process Mach-port census found neither earlier ID; owned mount and scratch teardown checks
passed. The trace therefore establishes successful supported eject and helper shutdown, with no remaining operational
device, owned mount or identified holder. A missing cowshed teardown call or surviving helper is not an open item for
this proof, and no additional eject or watchdog reap is justified by these counts.

The traced cycle still increased the DI2 instance totals by one each while registered counts returned to baseline:
AppleDiskImageDevice **591/60 -> 592/61 -> 592/60**, and DIDeviceIOUserClient **587/60 -> 588/61 -> 588/60**.
AppleAPFSVolume and IOMedia returned to their before-fork counts with the same mds process. The unchanged strict manual
oracle consequently failed again. These counters do not decrement in this measured cycle; that observation alone is not
proof of a leaked object. Registry removal, successful eject and helper termination do not observe kernel allocation
destruction or heap release, and this evidence does not claim either. A failed eject or a positively identified
remaining device/holder would be a distinct operational finding.

The generic kernel-allocation leak oracle pairs **sudo ioclasscount** (per-class IOKit instance counts) with **sudo
zprint** (kernel-zone elements): snapshot both, run one owned cycle, snapshot both again, then diff the raw readings.
Retain the corresponding registered-ID sets and release trace; record concurrent host activity rather than attributing
every host-wide change to the fixture. DI2 instance counts climbing while registry sets return to baseline is precisely
the accounting case this class-and-zone comparison must distinguish from an operational device left attached. No zprint
before/after delta was captured for the trace above, so it is not a completed kernel-allocation proof. Neither a counter
delta alone nor a successful eject alone proves kernel heap retention or release.

Owned-image release selects the current physical whole IOMedia and its actual APFS volume descendants from the image's
registered provider tree. Under the image lease it raw-pins and rechecks each exact owned volume. After host namespace
admission it reads current kernel mount facts and, when mounted, proves the held root with the same `OwnedVolumeRoot`
used for naming. `funmount` acts on that descriptor, never a cached device or path. Positive kernel absence is a
no-effect success. The caller supplies no mounted-device snapshot as release authority. After the volumes are absent and
raw pins released, `hdiutil detach -verbose <physical-whole-device>` releases that exact image through the image
driver's interface. No BSD-prefix or StorageKit cached family, `diskutil eject`, DA-unmount or automatic fallback
selects the effect.

### Release authority

The command-target parser is shared across Unix targets. Only the macOS implementation constructs a Disk Arbitration
release refusal; other targets compile the shared module without depending on that platform-only failure path.

Disk Arbitration decides whether an unmount or eject needs authorization from one fact: the disk's owner.
diskarbitrationd takes it from the `owner-uid` property it finds above the disk's IOMedia, which both image drivers
(`IOHDIXHDDriveInKernel`, `AppleDiskImageDevice`) record as the attaching uid, and takes root when there is none; it
also chowns the disk's `/dev` nodes to that owner. `DADiskUnmount` and `DADiskEject` pass outright when the owner is the
caller's euid. Otherwise the client's `_DAAuthorize` asks authd for `system.volume.virtual.unmount` with interaction
allowed, and that right falls to the `system.volume.` rule (`is-root`, `is-admin`, `authenticate-admin-30`): root
passes, and a non-administrator gets a SecurityAgent prompt that holds the request until someone answers it.
`hdiutil detach`, with or without `-force`, unmounts the whole disk through `DADiskUnmount` first.

The 2026-10-22 matrix on macOS 26.6.2 measured 23 cells on throwaway 64 MiB RAW images; the probe sources, per-cell
records and the live receipt are retained outside the repository as `detach-no-auth-20261022`. Each direct DA probe ran
with an interposed `AuthorizationCreate` that refuses, so no direct probe reached authd; the real `hdiutil` and
`diskutil` calls are platform binaries that cannot be interposed and ran under a 15 s watch for a new SecurityAgent, and
the one setup step noted below launched one. With the image attached by the user, whether in-kernel read-write,
in-kernel `-readonly` or DiskImages2, no unmount, whole-disk unmount (forced or not) or eject asked for authorization.
That held whatever mounted the volume (`diskutil mount` browsable, `diskutil mount readOnly -mountPoint`,
`mount_apfs -o nobrowse` or root's `hdiutil mountvol`) and whether it was still mounted or already unmounted.
`hdiutil detach`, `hdiutil detach -force`, `diskutil eject` and `diskutil unmount` each finished in 0.05–1.5 s. With the
image attached by root (`sudo hdiutil attach -kernel`: `owner-uid` 0, `/dev` nodes root's), every whole-disk unmount,
forced whole-disk unmount and eject by uid 502 needed authorization, including after a `diskutil mount` /
`diskutil unmount` cycle. Root's own `hdiutil detach` of that image took 0.13 s. `diskutil mount` by uid 502 of the
root-attached volume succeeded, yet launched a SecurityAgent that exited about 28 s later. On 2026-10-23, five more
cells released root-attached images as uid 502 with `diskutil`, each exiting 0 and actually releasing: `unmount` of a
volume root had mounted with `hdiutil mountvol` (0.41 s), `unmountDisk` with nothing mounted (0.15 s) and with the
volume mounted (0.37 s), and `eject` with nothing mounted (0.11 s) and mounted (0.55 s). DiskManagement does not make
`hdiutil`'s in-process `DADiskUnmount` call, so none waited, but the first `diskutil` request in each half-minute
launched a SecurityAgent that lingered about 30 s. A launched SecurityAgent is itself a prompt no cowshed verb may raise
(06_cli.md).

The incident of 2026-10-22 22:48 +04 was that root-attached cell. An agent attached a recovery image with
`sudo -n hdiutil attach -kernel -readonly -nomount …`, mounted and unmounted its volume with `diskutil`, and then
`hdiutil detach /dev/disk638` as uid 502 sat 22 minutes in
`DADiskUnmountCommon → _DAAuthorize → AuthorizationCopyRights` behind a SecurityAgent prompt (expired credential, Touch
ID locked out); its `-force` retry waited the same way. The browsable `diskutil mount` was incidental.

Cowshed attaches only as the invoking user, so its own attachments never meet the prompt. One check guards every
release, in `SystemCommandRunner` beside the rename, media-cap and attach-pool refusals: every disk child spawns there,
cowshed's own detaches and `cowshed disk-command` alike (06_cli.md), inside the storage lease and immediately before the
spawn (`release_authority.rs`). It covers disk-image disks only: a disk with an image drive (`IOHDIXHDDrive`,
`AppleDiskImageDevice`) above its IOMedia. The host's own disks have none and pass untouched, including the store volume
bootstrap remounts with an unprivileged `diskutil unmount force`. A release is `hdiutil detach` or `eject`, with any
flags, or `diskutil eject`, `unmount`, `umount`, `unmountDisk` or `umountDisk`, in any case and optionally `force`. Its
one operand names `/dev/diskN[sM]`, `/dev/rdiskN[sM]`, `diskN[sM]`, or an absolute path whose `statfs` source is such a
disk. The check reads that disk's owner as Disk Arbitration does, the first `owner-uid` from its IOMedia up through its
providers to the image drive or root when none, and refuses the release as `ReleaseNeedsAuthorization` unless the euid
is root (0) or equals that owner uid. A release that names a volume name, a UUID, a path off any disk or not exactly one
operand, or whose owner cannot be read, is refused under the same name: nothing says it is not another user's image. A
disk the registry no longer has passes, since the tool reports its absence without asking authd. A refusal is not a
dissent: it is never retried or forced. `release_image` also refuses another user's attachment, with the same decision
and error, before it unmounts anything, from the `owner-uid` its inventory reads with each attachment. The refusal is a
conflict naming the refused command, the disk, the owner uid and the euid, and its hint names the owner (run it with
`sudo` for root). Native `funmount` does not go through Disk Arbitration and is not checked. No authorization is
requested, retried or waited on. In the 2026-10-22 23:47 +04 live receipt, `release_image` of a root-attached image as
uid 502 returned `ReleaseNeedsAuthorization` in 37 ms and left the image attached for root to detach. The same call on a
user-attached image mounted with `mount_apfs` released it in 0.61 s. In the 2026-10-23 00:18 +04 facade witness, against
a root-attached image whose volume root had mounted, `cowshed disk-command` as uid 502 refused each of `hdiutil detach`,
`hdiutil detach -force -verbose`, `hdiutil eject`, `diskutil eject`, `diskutil unmountDisk force`, `diskutil unmount` of
the volume, `diskutil umount` of its mountpoint and `diskutil unmount` of its bare volume name, in 0.12–0.33 s with
wrapper exit 103. No SecurityAgent started, and the image stayed attached and mounted until root detached it. The same
facade detached a user-attached image in 0.19 s.

`WhenIdle` returns a recognized busy refusal immediately, without force. `Release` gives the first recognized busy
refusal its existing 10 s monotonic wall-clock grace, including native/command execution and disk-lease waits between
attempts, then makes its existing final forced release: `funmount` with `MNT_FORCE` of only a still-owned root, followed
by `hdiutil detach -force -verbose` of the exact physical whole device. Force is never the ordinary operation or a
remedy for cowshed's own held descriptor. `WithinGrace` retries through the same grace without forcing and returns the
refusal still standing. Requested poll sleeps alone never define that deadline. Native unmount recognizes only actual
`EBUSY`; it does not infer an external holder or PID from that errno. The existing `diskutil unmount` named-dissenter
parser and `hdiutil` busy/dissent recognition remain unchanged. Permission, authority, kernel-read, postcondition,
general and unrecognized failures are errors, never grace or force authority. Every detach runs `-verbose`; the
`detach image` span retains `dissent=<reason>` on refusal and `waited=<account>` for an accepted detach slower than 1 s.

The disk-image child policy warns at the caller's deadline and reports progress at the caller's configured cadence,
rather than killing an in-flight `hdiutil detach`; this does not widen the release grace. The kernel's I/O Registry is
the one host view that maps an image's path to its devices (`diskutil image info` reports none): one
`IOServiceGetMatchingServices` snapshot per image driver, each in-kernel drive's `KDIURLPath` (the path its attach was
handed) and each `AppleDiskImageDevice`'s `DiskImageURL`, with the IOMedia of that device's own subtree, reread when a
concurrent attach or detach invalidates a child list. A question about one image names the image's path, and its file
URL as CoreFoundation spells it, in each driver's matching dictionary (`IOPropertyMatch`), so the kernel answers that
image's devices alone and the read costs that image however many others are attached. Walking every registered IOMedia
node up to its image device instead cost 7 ms per question with 54 images attached and 110 ms with 799, and a verb asks
several. `hdiutil info -plist` is not an inventory: while any other image attaches or detaches it answers a truncated
image list with nothing marking it (a reviewer probe that kept one image attached while churning another saw it missing
from 11–89 of every 648–1551 polls, and from none of the same polls' registry reads). Reading that omission as absence
once skipped a post-format release, leaving the image attached for `diskutil image resize` to refuse as busy, and once
lost a mounted workspace's attachment on restart.

The image driver registers an attach's media before the attach reports them, so creation requires the reported blank
whole device to be the image's exact single-device mapping in one registry read before formatting. Absence there is a
contradiction, not lag: it fails at once, as does an observed conflicting mapping, and an unreadable inventory is a
typed refusal; each leaves both the attachment and backing file intact for diagnosis. No mutation is retried and no
unproved device is formatted. Shared owned-image cleanup distinguishes this unformatted whole-device state from an APFS
volume: it rechecks the exact mapping under the image's lease and releases only that owned device without deleting the
backing file first. Every detach attempt, including a dissent retry and the final force, rechecks that mapping in
`run_guarded` after the host storage lease wait, immediately before spawning `hdiutil`. Each volume unmount instead
carries its proven exact image/whole-device/volume identity through the host lease wait under its raw pin. An earlier
unpinned check is not authority after a lease wait; a recycled `diskN` cannot substitute another image. Confirmed image
absence needs no operation; a positive conflicting mapping or unreadable inventory refuses the mutation. A release
deduplicates whole-device views, so the same attachment is never detached twice.

### Owned-registry release boundary

The release owner selects the exact backing image, its registered whole device and that device's current provider-tree
descendants. Only those identities authorize release: a foreign or stale StorageKit cached descendant must neither be
selected for unmount/detach nor veto release of the owned tree. A reused BSD spelling is not ownership. The owner-layer
adapter preserves this boundary through descriptor-native `funmount` of the held owned root and exact-physical-device
`hdiutil detach`, with a registry-proven raw pin across the unmount's namespace lease wait and a positive registry/image
guard after the detach's storage lease wait. An unrelated refusal remains an error; the boundary is not permission to
broaden the dissent parser, force a foreign volume, add an automatic command fallback, or weaken a fixture's complete
cleanup expectation.

On 2026-10-14 at **20:07:36 +04:00**, the real panic/kill cleanup fixture's retained second input, then a DiskImages2
attachment, was joined by the I/O Registry to driver **0x100089e2a**, helper **36162**, physical **disk177**, container
**disk179** and unmounted, read-only volume **disk179s1** (volume UUID **02E5E265-1B57-4996-A2FE-E5B750FBC630**). Root
`lsof` found no holder of those raw device nodes. Nevertheless, `diskutil eject disk177` caused StorageKit/DA to request
unmount of cached **disk177s1**, marked mounted with the different UUID **73578864-29ED-47A4-BEF1-63916CA00560**,
outside the image's registered tree. Three actual requests returned only
`Unmount of disk177 failed: at least one volume could not be unmounted`, with no dissenter PID. The existing
no-dissenter refusal correctly retained the image and root; this was not the `Release` grace/force case.

Operator-authorized, exact-device `hdiutil detach` subsequently ejected that owned, unmounted image. The unchanged
cleanup case then passed **1/1 in 2.626 s**, nextest run **179547fa-7894-4cd8-a2af-31537ecf17a8**. This separates the
fixture's real expectation from stale framework routing, but did not repair the owner: a later full strict gate again
hit that same foreign cached descendant with a new owned retained image. Both the isolated pass and recurring failure
remain evidence. The current-registry-bound exact-volume unmount and exact-device image-driver detach above are the
permanent owner-layer cutover, not an automatic runtime fallback. Its acceptance must exercise real owned cleanup and
preserve the foreign/stale-descendant exclusion and command refusal controls, not borrow the isolated pass as proof.

**An absent registered device does not prove the backing file is unlocked.** On 2026-10-14, a 100 GiB RAW build image
remained locked by an orphan `diskimagesiod`: PID **28160**, born **11:58:37 +04:00**, fd **4u**, device **1,20**, inode
**53550146**. Root `lsof` named that exact current fd; the original and later attach clients/controllers were gone,
neither live image nor client registry named the helper or image, and the historical driver was the departed registry
object **0x10007ca74**. Read-only attachment failed with `Resource temporarily unavailable`. The historical BSD device
name was not cleanup authority.

A broad `diskimagesiod` restart reduced IOMedia instances from **270 to 28**, unmounting active workspaces, yet this
helper and its file lock survived. It is not the remedy. Only after rechecking the exact process birth, executable, UID,
fd/inode, absence of registered image/client ownership and absence of an in-flight attach was **that PID alone** killed.
Every other helper was left alone. Root `lsof` then reported no holder; the same
`diskutil image attach --readOnly --noMount --plist` succeeded in **0.229 s**. Its new whole device was positively
joined to the exact image through registry driver **0x10007f082** and media **0x10007f085**, then the owned probe was
ejected through DA in **0.079 s**. That proves release of this stale file lock, not reclamation of every leaked DI2
kernel object.

Recovery therefore names an exact orphan, not a daemon family: use root `lsof <image>` and process-birth/owner checks,
join current registry identities, and refuse cleanup while any live or in-flight owner remains. Only a proven dead
operation permits an exact-PID clear. Never bounce all per-image helpers, force-eject a remembered `diskN`, clear a live
fork, or infer ownership solely from PPID 1.

The disk-images framework behind `diskutil image` and `hdiutil` answers through helper daemons over XPC, and under host
contention it can lose them: a test gate at load average ~350 saw ten concurrent attaches fail at once with exit 1 and
_"Error: Couldn’t communicate with a helper application."_, while twelve concurrent attaches at load ~125 all succeeded.
Such a failure is the framework's, not the request's, so it is typed apart from an ordinary command failure
(`DiskImageHelperUnreachable`) and carries the framework's stderr and the host's `getloadavg` at the failure. It is
neither retried nor read as a detach dissent; like every child failure it still names a saturated vnode table when one
is the likelier cause.

Every release rechecks image ownership at the final detach boundary as well as the initial recovery read. Empty
inventory is already released; a nonempty mapping that no longer contains the recorded device is a typed refusal, never
successful release or permission to delete its backing file. An APFS image can expose both its physical and synthesized
whole devices, so ownership is membership in that exact image's current mapping, not an invented single-device rule
after formatting. Real fixture cleanup likewise cannot treat a missing returned attachment handle as release proof: it
recovers and releases the exact image's current typed attachment before unlinking, then holds a nonblocking exclusive,
no-follow descriptor of the backing file across unlink. Empty registered mapping is not proof of an unlocked file: an
orphan helper's file lock remains a named refusal and preserves the file. The lock proves only that no DiskImages2
helper holds the file; an in-kernel attachment takes none, so the exact image's empty registered mapping is its proof.
Confirmed absence with an unlocked file, or an already-absent file, needs no release command. A failed explicit cleanup
is never retried from its destructor.

A namespace-only unmount, needed for adopt handoff or a sealed capture without releasing the device, holds the image
lease and raw IOMedia pin across host namespace admission and the operation. After each admission, the owner reads the
kernel table for the exact pinned volume. Confirmed absence is an idempotent no-effect success, including a second
unmount; no native effect runs and nothing is reported forced. A mounted volume's root is held as `O_EVTONLY` with
`O_DIRECTORY|O_NOFOLLOW`, proved by the same `OwnedVolumeRoot`, and its actual `fstatfs` filesystem identity saved and
rechecked on that same descriptor before `funmount`. An unreadable table or descriptor, foreign root, non-root directory
or changed identity is a typed error. A controller's earlier snapshot cannot authorize the effect after admission.
Restart-owned mounts additionally require their incarnation marker and matching kernel source.

The successful native postcondition is compound: `funmount` succeeds, the same held FD's `fstatfs` returns the measured
`ENOTSUP` dead-vnode result retained as `PostUnmountFd::Dead`, and an independent kernel mount-table read positively
establishes absence of the original filesystem identity. `ENOTSUP` alone is never absence. Another descriptor-read
failure, an unreadable post-table or the original filesystem still present is an error, not success or force authority.
`O_RDONLY` held roots make ordinary unmount busy; `O_EVTONLY` permits the measured unforced operation while preserving
same-FD naming and root identity, but does not keep the mount present. Neither a pathname reopen nor an errno waiver
substitutes for the compound proof. `WhenIdle`, `WithinGrace` and `Release` keep the busy/grace policy above. Ordinary
image release uses this same boundary for every owned volume before physical-device `hdiutil detach`; namespace-only
unmount does not release that device.

Attach, verification and every lookup that answers one attachment require exactly one APFS volume in one reported
container, and refuse anything else by naming what was reported. A release reads each of the image's attachments as its
whole device plus every APFS volume in that container, so it can also take an owned image whose container gained a
volume (for example, one a dead test added). Each mounted volume is unmounted under the image lease and its own raw pin,
after proving that volume belongs to the current provider tree; its raw pin preserves that proof across the host lease
wait. The physical whole device is then detached once with `hdiutil`, taking the unmounted volumes with it. A formatted
attachment that reports no volume, reports a volume without its container, or spans two containers is still refused.

Concurrent mount-table reads use `getfsstat(MNT_NOWAIT)` into a buffer each call owns: count first, allocate checked
space with room for new mounts, and grow and reread if the returned buffer is full. No reader borrows `getmntinfo`'s
process-static array, which another thread can overwrite during iteration. Every snapshot retains complete mountpoint
and source-device records; an empty mountpoint is a real inventory fault, not an entry to silently discard.

Disk device names are reusable, not image identities. Each image has its own private per-user lease,
`/private/tmp/cowshed-apfs-image-leases-<euid>/<sha256 of the identity>.lock`: an `flock` on a regular owner-only 0600
single-link file, opened without following symlinks, in a 0700 directory this user owns. The identity is the absolute
path produced by `attachment_inventory_path`, matched against the kernel's `KDIURLPath` (or a DiskImages2 device's
`DiskImageURL`) backing-file path; the lease hashes that same normalized identity, never a separately resolved alias. An
alias with another identity fails closed. Every cooperating create, attach, format, `fsck_apfs`, mount, unmount, rename,
recovery and detach of one image holds that image's lease, so independent processes serialize on one image while
operations on different images overlap. There is no host-wide device lock. A cooperating process acts on a device only
after the inventory positively maps the identity to it under the lease (or while a raw pin holds it), and a device is
freed only by a detach the same lease covers, so no same-user cowshed process recycles it inside the critical section. A
contended lease is awaited on a helper thread that hands the locked descriptor back when the holder releases it, within
the caller's admission budget; expiry names the lease file, the image and the holder's recorded pid, and no disk child
has started. The lease does **not** constrain another user's disk tools or a manual eject during the two mutations that
cannot run raw-pinned, `newfs_apfs` and `hdiutil detach`, because an open raw pin prevents releasing the device. Before
`fsck_apfs` or `mount_apfs`, cowshed opens the reported raw volume read-only, then verifies that the attachment
inventory maps **both** its whole container and its volume to the exact image. A verified attachment owns that raw
descriptor across the `attach_verified` → `mount` method boundary. A mount lookup of an existing attachment likewise
takes the image lease before reading inventory and returns a handle owning its raw pin through the kernel mount-table
read and mount decision. It is released when an already-mounted handle is dropped, after `mount_apfs` finishes, before
intentional detach, or before the exclusive `diskutil apfs resizeContainer` writer, which cannot run with a raw
descriptor open. Independent device ejects during container resize after pin release are not covered. While held, the
descriptor prevents even external `diskutil eject force` or `hdiutil detach -force` from releasing the image and
recycling its device name. Every attach path, including detached verification and retained read-only mounting, attaches
once and refuses a reported device lost before pinning without retrying. A conflicting or unreadable mapping fails
closed, without running fsck on the reported device. No live-fsck option authorizes touching a foreign mounted
container. Blank-image formatting keeps its image-to-whole-device check under the image's lease; its exclusive formatter
cannot share a raw-device descriptor with another opener.

For every mounted attachment:

- Session workspaces mount under the fixed per-user root at `<mount-root>/<owner>/<repo>/<workspace>`. `-nobrowse` keeps
  every cowshed volume out of Finder, the Desktop, and the sidebar regardless of Finder preferences.
- The **main workspace mounts at the checkout's original path** (written `<project-root>` below; 02_workspaces.md). The
  user's path is the real thing, and sibling workspaces live under the shared mount root.
- Mountpoint directories are created before attach and removed by `cowshed gc`. An unmounted main mountpoint is empty:
  cowshed creates no repository shell hook underneath it. Reattachment is an explicit `cowshed attach` operation.
- Cwd resolution is granted only when the canonical input path is contained in exactly one currently mounted,
  repository-owned attachment whose image metadata and kernel mount facts agree. An in-image marker, an empty
  mountpoint, a detached image, a mount owned by another project, or overlapping active mounts never grants a
  `WorkspaceRef`.
- Personal workspaces may opt into Finder visibility with `--browse` at attach time.
- Every workspace and build-volume mount is `noatime`: builds are read-heavy, and access-time updates on read are
  metadata writes no workflow here consults (the Linux copy path carries an existing atime across; nothing decides on
  one). The store and caches volumes were already `noatime` (their fstab entries).

### Mount and per-volume policy

Main/personal workspaces and live build targets share the
[image backend](../../packages/6-platform/cowshed/crates/cowshed-apfs/src/lib.rs) (`MacOsApfsBackend::mount`); the
[build host](../../packages/6-platform/cowshed/crates/cowshed-core/src/storage/apfs/native/build_volumes.rs) always
passes `browse = false`. **Build seeds remain detached clones** of a quiet live volume, beside it in `build/` with a
sidecar recording the tree it was built at: the landing workspace's at every land, whether through `cowshed land` or a
fast-forward outside it, and otherwise the target's own (`runtime/build_volumes.rs::freeze_seed`/`capture` and
`clone_build_volume`; 16_build_volumes.md "Targets and seeds"). They inherit filesystem contents and markers, not active
mount flags. A
[blank template](../../packages/6-platform/cowshed/crates/cowshed-core/src/storage/apfs/native/blank_template.rs) is
formatted, verified and detached **without ever being mounted**. The
[bounded-exec RAM volume](../../packages/4-devtools/nx-plugin/src/executors/bounded-exec/ram-temp.ts) is a separate APFS
volume, not a `.dmg` image.

The table distinguishes options cowshed requests from flags the kernel supplies. Seeing `nodev`, `nosuid` or `journaled`
in `mount` output does not mean cowshed passed an option with that name. Likewise, no indexing or backup command is
hidden behind `nobrowse`.

| Setting                       | Workspace / live-build images                                                                                                                                 | Detached seed / blank template                                                                        | RAM temp volume                                                                          | Dedicated store / retained caches                                                                                                                                                                                                                                                                     | Reason and setter                                                                                                                                                                                                                                                                                                                                                                                                         |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Read-write / `rdonly`         | Read-write by default; recovery-marker mounts request `rdonly`.                                                                                               | Neither is mounted.                                                                                   | Read-write by default.                                                                   | `rw` in fstab.                                                                                                                                                                                                                                                                                        | Builds must write and execute their outputs; recovery reads a marker without modifying the image. Image backend `mount`; `storage/apfs/native.rs::detached_image_incarnation`; `storage/fstab.rs::build_fstab`.                                                                                                                                                                                                           |
| `nobrowse`                    | Default; workspace `--browse` omits it. Live build volumes stay hidden.                                                                                       | Neither is mounted; template attachment uses `--nobrowse --noMount`.                                  | Requested at `diskutil mount`.                                                           | Requested at bootstrap/boot mount and in fstab.                                                                                                                                                                                                                                                       | Keep temporary/work volumes out of Finder, Desktop and sidebar. Image backend `mount`/attachment; build host `create_build_volume`/`mount_build_volume`; RAM `RamTempVolume.provision`; `storage/bootstrap/native/macos.rs::desired_mount_service` and `storage/fstab.rs::build_fstab`.                                                                                                                                   |
| `noatime`                     | Requested on every normal read-write/read-only image mount, including `--browse`.                                                                             | Neither is mounted.                                                                                   | Not requested.                                                                           | Requested in fstab.                                                                                                                                                                                                                                                                                   | Suppress access-time updates in read-heavy builds; on the store volume workflow decisions do not depend on those updates, and the build-cache volume's cost is 16_build_volumes.md's ("Open questions"). Image backend `mount`; `storage/fstab.rs::build_fstab`.                                                                                                                                                          |
| `owners`                      | Requested on normal mounts, including read-only mounts.                                                                                                       | No mount flags; filesystem ownership is inherited/formatted.                                          | Not requested; unprivileged Disk Arbitration mounting yields `noowners`.                 | Not requested; fstab specifies `noowners`.                                                                                                                                                                                                                                                            | Workspace permissions must be honored. RAM mounting with ownership would require authorization; launchd plists therefore live outside the RAM-backed `TMPDIR`. Image backend `mount`; RAM module's mount/authorization contract.                                                                                                                                                                                          |
| `noowners`                    | Only the temporary root-owned event-store repair mount; normal requested options are restored afterward.                                                      | Not mounted.                                                                                          | Kernel/Disk Arbitration property of the unprivileged mount, not an explicit RAM option.  | Explicit in fstab.                                                                                                                                                                                                                                                                                    | Permit marker repair in an inherited root-owned `.fseventsd` without root authorization; it is not the workspace's final permission policy. Image backend `retire_inherited_event_log`; RAM `provision`; `storage/fstab.rs::build_fstab`.                                                                                                                                                                                 |
| `nodev`                       | Kernel flag on unprivileged image mounts; not in cowshed's option string.                                                                                     | Not mounted.                                                                                          | Kernel flag on the unprivileged mount; not requested explicitly.                         | Not requested by privileged bootstrap.                                                                                                                                                                                                                                                                | Device-special files must not become usable device nodes through an unprivileged mounted image. Applies at the image backend/RAM mount calls; cowshed has no separate `nodev` setter.                                                                                                                                                                                                                                     |
| `nosuid`                      | Kernel flag on unprivileged image mounts; not in cowshed's option string.                                                                                     | Not mounted.                                                                                          | Kernel flag on the unprivileged mount; not requested explicitly.                         | Not requested by privileged bootstrap.                                                                                                                                                                                                                                                                | Mounted code cannot gain privilege through set-user-ID/set-group-ID bits. Applies at the image backend/RAM mount calls; cowshed has no separate `nosuid` setter.                                                                                                                                                                                                                                                          |
| `journaled` / `local`         | APFS/kernel filesystem properties, not requested mount options.                                                                                               | APFS is formatted, but no mount flags exist while detached.                                           | APFS/kernel properties.                                                                  | APFS/kernel properties.                                                                                                                                                                                                                                                                               | Keep the filesystem's normal consistency/durability behavior; do not confuse the kernel's `journaled` label with a separate HFS+ formatting switch. Image backend `attach_and_format_unlocked` calls `newfs_apfs`; RAM `provision` and host provisioning call `diskutil apfs addVolume ... APFS`.                                                                                                                         |
| `.fseventsd/no_log`           | Empty marker attempted after every successful read-write mount; read-only mounts do not write it.                                                             | Seed inherits the source's marker; blank template has none. A live clone is opted out when it mounts. | No explicit marker; a fresh `nobrowse` volume starts with no historical FSEvents record. | The store: no marker setter. The build-cache volume: every `cowshed setup` that finds it provisioned plants the empty marker through the image backend's `opt_out_of_event_log`, with no remount; it governs the volume's next mount ([Dedicated build-cache volume](#dedicated-build-cache-volume)). | Disable persistent FSEvents history, not live watcher notifications. The image backend `opt_out_of_event_log` owns the policy; `storage/bootstrap/native/macos.rs::opt_build_cache_out_of_event_log` applies it to the build-cache volume. A marker planted after mounting governs a later mount; daemon mount processing is asynchronous. See [The event log](#the-event-log).                                           |
| Event-log permissions         | New directory `0700`; new empty marker requested as `0644` (subject to umask). Repaired root-owned directory becomes `0711`; historical records are retained. | Seed inherits the source's directory/marker; template creates neither.                                | No event-log permission setter.                                                          | No event-log permission setter in bootstrap; a build-cache `.fseventsd` setup creates is `0700`, and an existing one keeps its mode.                                                                                                                                                                  | Directory traversal lets later mounts find the marker without exposing a directory listing; root-owned `0600` chunks keep their permissions. `apfs.rs::opt_out_of_event_log` (`mkdirat`), `opt_out_in` (`openat`) and `retire_event_log` (`fchmod`), all fd-relative and no-follow.                                                                                                                                       |
| Root-owned event-store repair | One-time `nobrowse,noowners` staging mount (does not request `noatime`), then the caller's original `owners`/`noatime`/visibility options.                    | Neither is mounted; seed preserves its source's on-disk state.                                        | No repair path.                                                                          | This repairs an image's `.fseventsd`, **not** the dedicated store or build-cache volume: the build-cache volume is mounted `noowners`, so a log root's `fseventsd` created is the user's to mark.                                                                                                     | Add the marker without purging historical records; make root's directory traversable (`0711`, no listing) so later ownership-honoring mounts can find it without repeating repair. Image backend `retire_inherited_event_log`/`retire_event_log`; the final policy honors ownership again.                                                                                                                                |
| Spotlight indexing            | No indexing command or marker.                                                                                                                                | No indexing command or marker.                                                                        | No explicit indexing command/marker; mounted `nobrowse`.                                 | No explicit indexing command/marker; mounted `nobrowse`.                                                                                                                                                                                                                                              | Cowshed writes no Spotlight policy ([Stable workspace mount root](#stable-workspace-mount-root)). Volumes adopted while adopt planted `.metadata_never_index` (until 2026-10-25) still carry it at their root and clones inherit it, so `.git/info/exclude` carries `/.metadata_never_index`, and copies, cache retirement and workspace retirement pass over it like the volume's own bookkeeping (`SPOTLIGHT_OPT_OUT`). |
| Time Machine exclusion        | No per-image/path exclusion setter.                                                                                                                           | No exclusion setter.                                                                                  | No exclusion setter; volume is temporary.                                                | No `tmutil` setter; OS policy excludes the dedicated store.                                                                                                                                                                                                                                           | Images live on a separate volume rather than the Data volume, avoiding Data-volume snapshot retention of build churn. Durability is git, not a cowshed-applied backup rule; user backup policy remains separate. Host provisioning creates/mounts the dedicated APFS volume; no code calls `tmutil`.                                                                                                                      |
| Case sensitivity              | One case-sensitive APFS volume, inherited from the template.                                                                                                  | Seed inherits the filesystem; template uses `newfs_apfs -e`.                                          | Plain `APFS` in `addVolume`; no case-sensitive variant requested.                        | The store uses plain `APFS`; the build-cache volume is case-sensitive (`APFSX`).                                                                                                                                                                                                                      | Preserve distinct case-sensitive source/output names in image-backed trees and in the Cargo targets on the build-cache volume. Image backend `attach_and_format_unlocked`; RAM `provision`; `storage/bootstrap/native/macos.rs::provision_apfs_volumes_in_session`.                                                                                                                                                       |
| Root UID/GID                  | Invoking user's UID/GID at formatting, inherited by clones.                                                                                                   | Seed inherits ownership; template uses `newfs_apfs -U <uid> -G <gid>`.                                | No explicit formatter UID/GID; mount ignores ownership.                                  | Provisioning chowns the root to the invoking UID/GID; fstab ignores ownership.                                                                                                                                                                                                                        | Make image roots writable by their owner without an elevated format. `blank_template.rs::owner`/`mint` supplies UID/GID to the image backend; `provision_apfs_volumes_in_session` issues/attests the host-root chown.                                                                                                                                                                                                     |
| FileVault/encryption          | No extra image-volume encryption switch; durable image bytes reside on the encrypted store.                                                                   | Backing-store protection only; no per-image `newfs_apfs -E`.                                          | No encryption setter.                                                                    | FileVault enabled; label-keyed boot and UUID-keyed discovery passwords read back identically in System.keychain before encryption.                                                                                                                                                                    | Protect durable bytes without a second per-image crypto/password layer. `storage/bootstrap/native/macos.rs::encrypt_volume_with` (`diskutil apfs encryptVolume -user disk -stdinpassphrase`) and `desired_mount_service` (`unlockVolume ... -nomount`).                                                                                                                                                                   |
| `noauto`                      | No image fstab entry.                                                                                                                                         | No fstab entry.                                                                                       | No fstab entry.                                                                          | Explicit in fstab.                                                                                                                                                                                                                                                                                    | Skip generic `mount -a`; cowshed's boot service explicitly unlocks/mounts the known UUID at the canonical path. `storage/fstab.rs::build_fstab`; `desired_mount_service`.                                                                                                                                                                                                                                                 |
| Execution / `noexec`          | `noexec` is not requested.                                                                                                                                    | Not mounted.                                                                                          | `noexec` is not requested.                                                               | `noexec` is not requested.                                                                                                                                                                                                                                                                            | Builds, test binaries and scripts must run from their filesystem; `nosuid` is not `noexec`. The image/RAM/fstab option lists above contain no execution ban.                                                                                                                                                                                                                                                              |

Settings apply when the relevant path actually mounts or formats a volume. Already-mounted workspaces/build volumes are
not retroactively remounted just because the binary changed. In particular, the RAM path does not inherit the image
backend's new `noatime` or event-log marker policy, and detached seeds/templates have no live watcher or mount flags.

### The event log

`fseventsd`, the one root daemon behind every FSEvents stream on the host, also keeps a persistent per-volume event log
under the volume root's `.fseventsd` (Apple, _File System Events Programming Guide_,
[Preventing File System Event Storage](https://developer.apple.com/library/archive/documentation/Darwin/Conceptual/FSEvents_ProgGuide/FileSystemEventSecurity/FileSystemEventSecurity.html)).
Cowshed volumes do not want it: a checkout's watchers (the Nx daemon, editors) subscribe live and never replay history,
while the log costs the daemon work for every event on every logged volume. On a host whose `fseventsd` is already
saturated, every logged cowshed volume adds to that work.

What decides it, measured on this host without root (`FSEventsCopyUUIDForDevice` returns the historical stream's UUID; a
null result means historical events are unavailable, so subscribers use `kFSEventStreamEventIdSinceNow`):

- `fseventsd` decides when a volume mounts. A browsable mount gets a log, created as root, mode 0700; a fresh volume
  mounted `nobrowse` gets none, even after 100 000 file creations. A log already on the volume is kept.
- A log travels with the volume: a clone carries its source's `.fseventsd`. Every workspace cloned from a main that was
  once mounted browsable, and every build volume forked from such a seed, was logged by inheritance.
- An empty `.fseventsd/no_log` the user created is honored at the next mount: no log, while live delivery to streams is
  unchanged (a sentinel written after a 200-file burst on an opted-out workspace arrived in 330 ms, no drop flags).
  Planting it under a mounted, logged volume — renaming root's `.fseventsd` aside, which the volume's owner may do —
  changes nothing until the volume mounts again.

So every read-write mount opts its volume out after `mount_apfs` returns and the held root/source is verified, before
the mount is handed back:

- No `.fseventsd`: create it (0700) and an empty `no_log` in it, exclusively; nothing is followed through a symlink. It
  governs the next mount and every clone made from the volume; this mount was `nobrowse` and fresh, so `fseventsd` gave
  it no log anyway.
- A `.fseventsd` that is a real directory holding an empty regular `no_log` the user can see: opted out, nothing to do.
- Root's log (the marker lookup is refused): unmount, mount `nobrowse,noowners` — ownership ignored, so root's directory
  is the user's to change — add the marker to root's log, set the directory 0711, unmount, and mount again as asked. The
  log's records stay, as `fseventsd` wrote them and unlisted; the Apple guide reserves purging them for an
  administrator. 0711 rather than root's 0700 lets the owner look the marker up under every later mount that honors
  ownership — under 0700 the lookup is refused, and every mount would retire the log again (measured: 3 runs in 3).
  `fseventsd` can carry the old log across that immediate remount (three runs in four on this host); the volume is
  unlogged from its next mount, and every clone of it from the first.
- A symlink or file holding `.fseventsd`, or anything but an empty regular file holding `no_log`: reported and left as
  found, never written through.
- Failing to opt out is reported on stderr and the mount stands: the mount is what the caller asked for, the log is host
  load. Only failing to mount the volume back is an error.

Templates are never mounted and carry no `.fseventsd`; their clones are opted out at their first mount. Mains are opted
out at their next mount. Seeds are never mounted: a seed is a clone of a live build volume, so it carries the marker
once that volume has mounted, and every fork of it mounts opted out. The bounded-exec RAM volume (nx-plugin) is already
unlogged and plants nothing: a fresh `nobrowse` volume, mounted on its private staging directory to be marked and then
once by Disk Arbitration, carried no `.fseventsd` after both mounts (measured 2026-10-15). The build-cache volume is
mounted at boot, never by an image mount, so `cowshed setup` opts it out
([Dedicated build-cache volume](#dedicated-build-cache-volume)).

Opting out removes the log's work, not the daemon's live delivery work, and does not make delivery reliable on a
saturated host: a volume's first events after its mount can go missing with no drop flag, logged or not (the first
50-file burst after a mount delivered 12 of ~80 events, the next all of them; a single update written after a stream
went live on a just-mounted volume, logged or opted out, was missed for its whole bound in 8 of 23 runs before the
regression synchronized on the mount). Even synchronized on `fseventsd`'s own `Mount` event, on this host one update
missed a 10 s bound in 3 of 8 runs — on the browsable, logged arm and the opted-out arms alike, before or after cowshed
touched the volume: the host's `fseventsd` losing a just-mounted volume's events, not the opt-out. Live delivery is
therefore a measurement here, not a regression assertion: on an opted-out workspace after detach and attach, a sentinel
arrived in 330 ms with 0 drop flags. The real-APFS regression asserts only what the mount decides: the `owners` and
`noatime` flags, the marker as an empty regular file, root's directory kept at uid 0 mode 0711, and no log UUID once the
retired volume mounts again. It waits for `fseventsd`'s `Mount` event — on a stream watching the directory the volumes
mount under — before reading the log.

## How the APFS host degrades

The image substrate rests on four host services, and each fails in its own way under the load cowshed generates. They
are host facts, not cowshed bugs, and every rule that budgets disk-tool calls exists because of one of them.

1. **`storagekitd` serializes every `diskutil` verb, host-wide.** `diskutil image create`, `attach`, `info` and `resize`
   each make a synchronous XPC call to root `storagekitd` that re-syncs every disk on the host (`syncAllDisks`); an
   attach makes two. `storagekitd` answers one caller at a time. Measured on macOS 26 with about 390 `/dev/disk*` nodes:
   `diskutil info` costs about 40 ms of that serial queue and a DiskImages2 APFS image attach about 85 ms, so throughput
   stays flat (about 24 info calls/s, 12 attaches/s) while latency grows with the number of concurrent callers: an
   attach takes 0.22 s alone, 1.2 s with 16 concurrent, and 2.5 s with 32. A parallel real-image test suite peaked at 37
   concurrent disk-tool processes and measured 2.5–8 s for single calls that take 0.2 s idle. CPU load changes none of
   this; the number of concurrent disk-tool calls on the host does. `hdiutil detach`, `newfs_apfs`, `fsck_apfs`,
   `mount_apfs` and IORegistry reads do not go through `storagekitd`. Mount-table churn starves it all the same: an
   attach spends most of its time in `syncAllDisks` after its device already exists (76% of a sampled stuck attach), and
   that sync does not finish while mounts and unmounts keep changing the table. With no attach running, one
   `mount_apfs`/`umount` loop at 6.3 cycles/s moved a probe attach's median from 1.15 s to 12.2 s, and four loops
   starved every probe past 60 s; eight attach loops beside two mount loops made 8 attaches in 42 s, each taking 41.7 s.
2. **AppleDiskImages2 runs out, of kernel mappings held by orphaned `diskimagesiod` helpers or of leaked devices.**
   Every DiskImages2 attachment (not an in-kernel one, "Mounts") has its own `diskimagesiod` (launchd job
   `system/com.apple.diskimagesiod.<UUID>`), which maps its IO request pool into the kernel: 36 shared buffers of 2 MiB
   each (queue depth 36, 2 MiB max IO), 72 MiB per helper, so 100 attached images hold about 7 GiB mapped. When the
   kernel cannot map a new pool the kernel log reads
   `DISharedBuffer::init: Can't map buffer at user address … size 2097152 to kernel` and
   `DIDeviceRequestPool::AllocateRequests: Can't allocate all buffers, allocated 0/36`, and the attach fails with "error
   code 150" ("Failed to initialize IO manager: Driver returned error code -536870210", `kIOReturnNoResources`). So does
   every `diskutil image info`, every new workspace, build volume and cold mount; images already attached keep working,
   and legacy `hdiutil attach` of UDIF still attaches. It is not the user wire limit (17.8 GB wired against a 116.8 GB
   `vm.global_user_wire_limit`). The space leaks through helpers that outlive their image: detach does not always end
   the image's `diskimagesiod`, and an orphaned helper (running, no `AppleDiskImageDevice` behind it) keeps its mapping.
   Measured: a host about 20,000 attaches into its uptime held 330 images at once, then failed at 128 after about 300
   more attach→detach cycles, then at 114, 100 and 98, with ten orphaned helpers running; detaching images freed at most
   one attach each. `launchctl kill` of an orphan's job is refused even to root ("Not privileged to signal service"),
   but `sudo kill -9 <pid>` of the ten orphans freed their mappings and the next attach succeeded with no reboot. An
   attached image is therefore a standing 72 MiB of kernel mapping, an orphaned helper the same until root kills it, and
   every attach a cycle that can orphan one: an operation or test pays the fewest attach cycles that prove its behavior,
   and `doctor` names orphaned helpers (a `diskimagesiod` whose pid created no attached device's user client) with the
   root command that clears them. Idle-unmount is dropped because it reclaims nothing. Idle workspaces remain mounted;
   source and build images are released by explicit lifecycle operations, not a background idle-unmount policy. The one
   exception is the IOMedia match-notification ceiling (below): a verb whose attach would reach it first detaches idle
   workspaces, then and for that reason, never on a timer.

   The same error has a second cause: **leaked image devices**, which a reboot frees, and which killing the one stalled
   helper that retains them frees without one ("The IOMedia match-notification ceiling"). Every attach creates an
   `AppleDiskImageDevice`, its `DIDeviceIOUserClient` and a `DIDeviceRequestPool`. Most leave the kernel with their
   detach; some stay alive after they have left the registry, counted among their class's instances but registered
   nowhere. `ioclasscount` reads the instances unprivileged (the registry root's `IOKitDiagnostics` class counts), the
   registry its live entries, and the difference is the leak. In one observed failure the first 150 struck with 1090
   device instances against 66 attached, exactly 1024 leaked, and no orphaned helper. Root `lsmp -a` showed no userspace
   reference to a leaked device (only the 66 live helpers held `DIDevice` rights, one each); restarting `mds` and
   `diskarbitrationd` freed none of them, and the reboot freed all (178 instances, 178 registered, after it). A clean
   attach→detach cycle leaks nothing: on 2026-10-22, 20 cycles each of cowshed's exact noMount attach, a default-mounted
   attach and a DI1 attach left no device or client behind, and neither did 8 concurrent attaches over 10 rounds or a
   live wave of `rm`, `land` and `detach`. The measured cause is the IOMedia match-notification ceiling below: a helper
   stalled past it stops draining its device-termination notification, which keeps every image device terminated
   afterwards alive. The pool's capacity is in instances, live and leaked alike, and no documented limit names it.
   Departed APFS-volume and IOMedia references are separate from this image-device pool. Their owner must be measured by
   joining exact registry IDs to root `lsmp`, not inferred from the class name. An earlier host attributed 1064
   APFS-volume and 1067 IOMedia rights to DA; the later 7,221-object cohort belonged to mds, with none held by DA. The
   current mds discovery and missing-release mechanism, controls and mount-root policy are specified in
   [Spotlight media references](#spotlight-media-references).

   Nothing records this pool or latches on it. Cowshed runs no DiskImages2 verb: every image, retained re-adoption
   inputs included, attaches in the kernel ("Mounts"), and a blank image is a sparse file cowshed creates itself
   ("Images"), so none of its own commands draws on the pool. The one DiskImages2 attach that still runs through cowshed
   is the user's own raw passthrough, `cowshed disk-command diskutil -- image attach …`, which runs as asked; a 150 it
   meets is the tool's own exit status and stderr, passed through unchanged. Earlier builds kept a per-boot record under
   `/private/var/tmp/cowshed-attach-pool-<euid>/` that refused every DiskImages2 attach for the rest of a boot after its
   first 150; that latch is gone, and the directory it left is read by nothing. The earliest observed 150 (06:01:48 in
   the boot of 2026-10-21 20:12 +04) struck with 271 images registered and 963 `DIDeviceIOUserClient` and 972
   `AppleDiskImageDevice` instances allocated, live and departed together; each IO client maps 36 shared 2 MiB buffers
   that only its `free()` returns. That count is history, not a limit. `doctor` reports `disk-image-attach-budget`: the
   four classes' live instances, registered entries and differences, read fresh each run. It is a warning while any
   image device is leaked and informational otherwise, never an error, since nothing cowshed does depends on the pool.
   Its hint names the stalled helper whose kill frees retained devices, and a reboot only when none is stalled or the
   devices stay, never a guessed daemon restart for unrelated departed-volume references. `departed-volume-references`
   is a separate warning from the first departed APFS-volume or IOMedia instance, with exact counts and a root `lsmp`
   attribution step; it neither defines attach-pool capacity nor prescribes a daemon restart. Orphaned helpers are named
   only when two reads in a row agree and no `diskutil` or `hdiutil` ran during either, since a helper whose attach is
   under way has no device yet and killing it mid-attach is what leaks one; killing an orphan frees its mapping; killing
   the stalled helper that retains departed devices frees them.

   **A disk-image command is detached from its caller.** A disk-image command is one that creates or releases an image
   device: any `diskutil image …`, any `hdiutil`, and `diskutil eject` (Disk Arbitration's release of an image device,
   classed so whatever it targets). It runs in its own session, ignores the hangup, interrupt and terminate signals
   addressed to it, and writes its output to per-run files the runner reads back after its wait, never to the caller's
   pipes. A caller killed mid-attach — an agent tool deadline, a process-group kill of `cowshed exec`, a supervisor
   reaped with its tree, an adapter that gave up on `cowshed disk-command` — therefore cannot interrupt it or wedge it
   on a dead pipe: the command finishes, and the next invocation reconciles the result from the kernel's attachment
   inventory (an attach that completed is registered, one that never started left nothing). Nothing in cowshed kills it.
   The bounded-exec RAM volume's detach follows the same rule on its side: it is never killed at its deadline, its wait
   is bounded and reported by name, but a stopped wait is not a completed operation: its exact detach and volume claim
   remain until a normal native terminal receipt, or a registry-bound detach's exact recorded entry disappearing, proves
   the detach finished. A proven gateway pre-spawn refusal releases the claim without inventing a native exit; an
   unknown result retains it. PID death alone is not completion. RAM provisioning captures the exact entry before
   mutation and rolls back through the same non-forced gateway detach; a busy owned staging volume remains with its
   refusal. A new lease cannot enter a volume a still-running detach can remove; unrelated volumes remain independent.

   **No disk-image command is killed.** For a disk-image command the caller's deadline is a warning point, not a kill:
   it is waited for, synchronously and still holding its leases, and reports its verb, target, elapsed time and observed
   progress or lack of progress at the caller's configured cadence, until it ends on its own. Each report also reads the
   host: the oldest disk-image command running on it (pid, command line, how long it has run) and every `diskimagesiod`
   serving no device. Attaches stall behind one another: measured 2026-10-21, one attach whose device never got its BSD
   node held every later attach on the host for up to 41 minutes, and each waiter said only that it was still waiting.
   The helpers are named as facts, never as a remedy: one whose attach is under way serves no device yet. Once that
   attach's client was killed, its helper stayed, still serving none, and launchd keys a helper by its image, so the
   next attach of that image reconnected to the wedged helper and hung again. A late child that succeeds is a success;
   one that fails is the caller's failure as always, and an attach's own failure path detaches whatever device it
   produced. Other disk children (`diskutil info`, `diskutil apfs …`, `mount_apfs`, …) use the caller's execution
   budget, never a second fixed disk-child timeout. One whose caller sets no budget, as a fork's and a land's mounts, is
   waited for until it ends or its caller stops waiting, and from the disk-image warning point says so at the same
   cadence with its pid and kernel state, and for a mount its device, image, mount point and the extent count its wait
   stands for ("Clone cost follows extents, not size"): a kill would not end a mount's extent-map copy in the kernel,
   only discard the finished mount, and a retry pays the copy again. A hung DiskImages2 verb keeps its own operation and
   image lease pending instead of leaking a device until reboot; the gateway's disk-phase eviction lets unrelated host
   work continue without killing it (05_gateway.md, "Disk-lifecycle lease"). Its caller stays cancellable: a caller that
   stops waiting leaves the detached command to finish. Callers outside cowshed get the same runner through
   `cowshed disk-command` (06_cli.md). The orphaned-helper `kill -9` does not contradict this: an orphan serves no
   device, so killing it strands nothing.

3. **Detach waits on the kernel and holders.** A non-forced unmount of a volume something holds is refused with `EBUSY`
   and retried; a land's target unmount took 12.2 s on its first try and then about 45 retries, and the image detach
   that followed 45.3 s. A held file anywhere in a volume keeps its image attached, so a stray process with a cwd inside
   a workspace blocks its retirement.
4. **Shared extents fragment the source, not the clone.** Writing an image while a clone shares its blocks moves every
   rewritten block to a new run, and every later clone pays the extent map on its first write ("Images" above).

What the substrate does about each:

- **Fewest storagekitd round-trips.** Production operations sit at their floor: a mint is one `clonefile` of the store's
  blank template plus one attach ("Images"), a fork or cold mount is one attach, a land with no retire makes no
  disk-tool call. Release unmounts each exact currently-owned mounted volume through its held root FD, then runs one
  `hdiutil detach` for the physical device. The earlier measurements below used one `diskutil eject` per release and do
  not claim latency for the current release mechanism. The mint floor was one `image create` plus a formatting attach
  and `newfs_apfs`. Measured on the same host and tests (CLI adopt and build-volume first touch, `apfs <leg>/mint`
  spans), adopt's mint went from 537–705 ms to 303–345 ms and first touch from 565–756 ms to 312–317 ms on a quiet
  queue; under a loaded parallel suite the old adopt mint took 10.6 s (create 2.4 s, attach 7.7 s) against 5.0 s for the
  new one, all of it the one attach. Values the image itself records come from the image, never from a `diskutil` query:
  a RAW image's virtual capacity is its file length, read without spawning a storage tool, and an attached image's
  kernel capacity comes from its authoritative IOMedia mapping.
- **No attach→detach→attach on a success path**, and no verify-by-reattach.
- **Storage calls and mount-table changes never overlap.** Every disk tool and native unmount runs under the gateway's
  disk-lifecycle lease (05_gateway.md, "Disk-lifecycle lease"): `diskutil`, `hdiutil` and `newfs_apfs` share storage,
  `mount_apfs`, `umount` and owned-root `funmount` share namespace, and the two alternate. The same eight attach loops
  beside two mount loops made 106 attaches in 43 s with the phases kept apart, at 0.94 s p50 and 1.78 s p95 under load
  167–212.
- **Test images are 1 GiB** and a fixture detaches its images on every exit path it survives, panic included; a killed
  run's images are reclaimed by its scratch root's keeper as it dies, and by the next run's sweep only where a keeper
  could not (08_testing.md). A leaked image costs one slot of the host's finite attach budget for as long as it stays
  attached. Tests mint one blank template per host user with the production minter, at
  `/private/var/folders/cowshed/<uid>/t/templates-uid<uid>-cowshed-test`, labelled `[cowshed-test]`, a test name no
  single namespace owns and never production's `[cowshed]`, and clone every test image from it; a test store that mints
  is seeded with a clone of it. Like a store's template it outlives its minter and its name spells everything its bytes
  depend on, so concurrent lanes and later runs clone the same one instead of each test process tree paying a create, a
  formatting attach, a format and a detach before its first test. Real-APFS tests attach with `noMount` unless mounting
  is under test, reducing the departed-volume references `mds` retains; the separate real-APFS group keeps those tests
  out of ordinary per-crate runs.
- **A disk-tool timeout is a concurrency measurement first.** Raising the bound or serializing the suite hides the host
  contention instead of reducing it; the fix is fewer calls, and calls that do not starve each other.
- **`doctor`** reports main's extent count (`main-extents`) as information; the fork's measured clone time says when
  fragmentation costs a fork ("Clone cost follows extents, not size").

### The IOMedia match-notification ceiling

IOKit queues at most 1024 matches on one user notification and drops the rest without a word
(`IOServiceUserNotification::kMaxOutstanding = 1024`, XNU `iokit/Kernel/IOUserClient.cpp:809`; its `handler` adds a
match to the notification's queue only while the queue holds fewer), and a matching notification is seeded with every
registered service it matches. Every attached APFS image registers three IOMedia (its whole disk, its container's
`AppleAPFSMedia` and its `AppleAPFSVolume`), so a workspace with its build volume holds six, and an unfiltered IOMedia
match on a host with about 334 images attached enumerates 1024.

A DI2 attach waits for its own device's media. Its `diskimagesiod` helper registers an unfiltered `IOServiceMatched`
notification on IOMedia (`-[DIDeviceHandle waitForDeviceWithError:]`) and spins its run loop until the match names its
device. Past the ceiling that match is dropped, and the attach never returns. Measured from the kernel and helper logs
of the boot of 2026-10-21 20:12 +04: all 2,884 attaches that completed ran with at most 333 images attached, and all 23
that stalled started with 334 to 352. Each stalled helper logged `IOServiceWaitQuiet done` and nothing after it, where a
healthy one goes on to log its device's BSD name.

After the stalls began, every image device that terminated stayed allocated. In that boot the 23 stalled helpers were
exactly the ones holding two notification ports (healthy helpers hold one), and every device terminated after them, 702
in all, was never freed, until the first error code 150 at 963 IO clients and 972 devices allocated. The trigger, the
ceiling and the retention are measured, and the retain edge was reproduced live ("The retain edge, reproduced live on
2026-10-22" below): a stalled helper's termination callback deadlocks on the lock its own attach holds and never drains
its queue.

What is established about it: each `diskimagesiod` registers an unfiltered `IOServiceTerminate` notification on
`AppleDiskImageDevice` (static disassembly of `/usr/libexec/diskimagesiod`: `setupTerminationNotificationWithError:`,
called once from `tryAttachWithParams:` before `waitForDeviceWithError:`, on a port whose source is on the main thread's
run loop; `terminationCallback` drains its iterator until empty). The kernel keeps every matched service in a
notification's queue until the client drains it, and an undrained notification keeps a cleanly detached device and its
user client alive with no userspace right to either: a controlled probe holding one undrained `AppleDiskImageDevice`
matched or terminated notification held a detached device and client (+1/+1), and both were freed when it let go. An
undrained IOMedia notification instead keeps only the media, never the device. What the old boot alone could not settle:
in its port census the orphaned helper 69090's notification receive queues were empty, and the sampled stalled helpers'
main run loops were idle, not blocked. The retention also outlived the threshold: after 04:45 all 420 clean shutdowns,
at only 262 to 301 registered images, still left their devices allocated. The old boot is gone, its departed objects are
no longer in the registry, and SIP refuses kernel tracing, so that boot alone could not name the edge.

#### The retain edge, reproduced live on 2026-10-22

With registered IOMedia pushed to 1,027 by throwaway in-kernel images, one attach with cowshed's DI2 argv of a throwaway
RAW image hung, and its helper (pid 95499) logged nothing after `IOServiceWaitQuiet done`. During the next minute two
other workspaces' images detached cleanly, and both devices stayed allocated (188 `AppleDiskImageDevice` instances
against 185 registered, devices `0x100008c22` and `0x100008c46`). `sample 95499` shows the edge in all 175 samples:

- an attach thread inside `attachToNewDeviceWithParams:` (`+0x13fe4`, within its `@synchronized` section) in
  `tryAttachWithParams:` (`+0x13518`) waiting in `waitForDeviceWithError:` (`+0xc9e0`, the NSRunLoop spin) for the
  IOMedia match the cap dropped;
- the main thread inside IOKit's notification callout (`IODispatchCalloutFromCFMessage`) in `terminationCallback`
  (`+0x109c0`, just after its `objc_sync_enter` call), blocked in `objc_sync_enter` → `__ulock_wait2` on the lock the
  attach thread holds.

The first device that terminates anywhere on the host wakes the termination notification; its callback takes the wakeup
and then blocks before `IOIteratorNext`, forever. Its queue is never drained, so the kernel keeps every
`AppleDiskImageDevice` (and, through it, its user client) terminated afterwards, and no receive queue shows a pending
message: the old boot's empty queues and the 23 two-notification helpers fit exactly. A sample taken before any device
terminates finds the main thread idle, as the old boot's samples did. Killing the attach's `diskutil` client freed
nothing, and SIP refuses a DTrace-raised signal. A root `kill -9` of that one helper released the queue: the host went
from 188 `AppleDiskImageDevice` instances against 185 registered to 184 against 184, no device retained. One stuck
`diskimagesiod`, deadlocked on its own delegate's `@synchronized` lock, therefore retains every image device that
terminates anywhere on the host while it lives; nothing but its death ends that. The in-kernel driver has no helper, and
so neither the wait nor the callback: in the same session 170 in-kernel attaches took registered IOMedia from 574 to
1,084 at 0.14 to 0.27 s each, and their detaches above the cap left nothing allocated.

#### The boot of 2026-10-21 20:12 +04, from its kernel and helper logs

- Until 02:26:11 every clean helper shutdown was followed by the kernel's `AppleDiskImageDevice::free()` (1,944
  shutdowns, 1,485 frees in the retained log; earlier kernel history was not retained). No helper shut down between
  02:26:11 and 02:46:30.
- The first stall was helper 55068 at 02:30:07.993, whose attach took the attached images from 333 to 334. All 2,884
  attaches that completed in that boot ran with at most 333 images attached; all 23 that stalled started with 334
  to 352. The registered IOMedia family then was the host's own base (about 21 to 25 media) plus three per image.
- From 02:46:30 no helper shutdown was followed by a free: 702 devices left the registry after a clean helper shutdown
  and stayed allocated, 148 of them created before 02:30 (129 of those by the startup heal's burst) and 554 after 04:10.
  Their user clients stayed with them (774 retained clients = 5 orphaned helpers + 702 + 67 failed attaches).
- At 06:10:28 the kernel counted 1,039 `AppleDiskImageDevice` instances: 256 attached, 5 behind orphaned helpers, 702
  retained after clean shutdowns, 67 from attaches that failed with error code 150 and 9 duplicate creations (error
  155). The first 150 struck at 06:01:48 with 271 images registered and 963 IO clients and 972 devices allocated, with
  the kernel's first `DISharedBuffer::init: Can't map buffer`, long after the retention began; each later failed attach
  allocated one more device. cowshed's pool record holds the first 150 its own commands met: 1,042 instances, 256
  registered, 786 leaked and 5 orphaned helpers.
- 238 of the boot's 261 helpers held one IOKit notification port; the 23 stalled ones held two, each with the device
  references of a helper that never completed its attach and no user-client connection. Apart from those helpers, no
  process holding an `IOServiceUserNotification` right was started in the 02:26 to 02:46 window.

#### What holds departed volumes, and what does not

`mds` and `diskarbitrationd` hold departed APFS volumes and media, never image devices. Spotlight's constructor leak
(above) holds one `AppleAPFSVolume` right per mounted, admitted volume. After the reboot only the four adopted mains,
mounted under the user's home, gave `mds` a right; shed and build volumes under `/private/var/folders/cowshed` gave it
none. Disk Arbitration holds rights to media briefly after a detach: all 15 it held right after a measured wave of
detaches were gone 294 s later. Killing both freed 1,795 departed volumes before the reboot but no image device: those
were held in the kernel, by the stalled helpers' notification queues, where `lsmp` shows no right to them.

#### The retention, reproduced

A 40-line probe arms one `IOServiceAddMatchingNotification` on `AppleDiskImageDevice` (matched or terminated), drains
its initial iterator once and then never runs its port. While it lives, one DI2 noMount attach and detach of a throwaway
1 GiB RAW image leaves the departed device and user client at 0 → 1 after the helper's clean shutdown → 1 sixty seconds
later → 0 once the probe releases its iterator and port, for both notification types. The probe's process holds only its
`IOServiceUserNotification` right, and its receive queue holds the one pending ping. An undrained notification on
IOMedia instead retains only the IOMedia, `AppleAPFSMedia` and `AppleAPFSVolume`, never the device or its client. Clean
cycles with no such subscriber leak nothing: 20 noMount cycles of cowshed's exact attach argv, 20 default-mounted
cycles, and 8 concurrent attach and detach pairs over 10 rounds all left 0 departed devices.

#### The two drivers, measured on one 1 GiB RAW image

| Driver and argv                                                                                          | Helper              | 128 MiB write + `F_FULLSYNC` | 1000 × 4 KiB creates | unlinks    | Retained per cycle (20 cycles) |
| -------------------------------------------------------------------------------------------------------- | ------------------- | ---------------------------- | -------------------- | ---------- | ------------------------------ |
| DI2: `diskutil image attach --nobrowse --noMount --plist`                                                | `diskimagesiod`     | 691.2 MiB/s                  | 4,836/s              | 19,248/s   | 0                              |
| DI1 out of kernel: `hdiutil attach -nomount -noverify -nobrowse -imagekey diskimage-class=CRawDiskImage` | `diskimages-helper` | 37.9 MiB/s                   | 62.6/s               | 796/s      | 0                              |
| DI1 in kernel: the same with `-kernel`                                                                   | none                | 769.8 MiB/s                  | 2,435.8/s            | 32,259.1/s | 0                              |

Medians of three rounds on a loaded host, not a causal ratio. Reads ran at 13 to 17 GB/s for all three, which is the
page cache, not the image. The in-kernel path attaches through `KDIURL` → `KDIFileBackingStore` →
`KDIReadWriteDiskImage` → `KDIDiskImageNub` → `IOHDIXHDDriveInKernel` → `IODiskImageBlockStorageDeviceInKernel`, with no
DI2 object, no image helper, and no userspace descriptor on the backing file; `IOHDIXHDDriveInKernel` carries the
backing file as `KDIURLPath` (a string) and `image-path` (bytes, no NUL). Blank formatting, read-write use and a
read-only attach with `fsck_apfs` and mount all pass on it. Images were attached with `hdiutil` until 2026-09-30
(`a7af3559d`), when a DiskImages2-only format replaced SPARSE for speed; that SPARSE row was the out-of-kernel driver.

#### What multiplied the attaches

- The startup heal attached every session: after this reboot it re-attached 154 sheds (4 mains and 150 sessions), 308
  images, 931 registered IOMedia, in 171.5 s, most of them idle or already landed, and no exec or shell on any workspace
  was served until it ended.
- `cowshed detach`, making room and putting a detached workspace back after a refused `rm` released the workspace image
  and left its build volume attached: before the reboot the kernel held 164 build volumes, 88 session images and 4
  mains. A land and an `rm` released both.

Cowshed's attaches no longer go through DiskImages2: every image, retained re-adoption inputs included, attaches in the
kernel ("Mounts"), which has no image helper to stall at the ceiling or retain devices after it. Only the user's own
`cowshed disk-command diskutil -- image attach …` still runs one. In-kernel attaches are measured to complete past the
ceiling, up to 1,084 registered IOMedia (170 attaches at 0.14 to 0.27 s each, detaches leaving nothing allocated). 500
sheds hold about 3,000, past what has been measured, and any other unfiltered IOMedia notification on the host still
misses matches past 1024, so the ceiling stays a soft target that cowshed keeps under where it can.

Nothing refuses an attach on the media count. Once the project actor has authorized an operation that may attach,
whoever called it (the CLI, an N-API client, the gateway, a coordinator's `cowshed controller`), it makes room when the
images would bring the media to 1024 (`cowshed_core::media_room`; 02_workspaces.md, "Making room for an attach"),
counting the registered IOMedia, subclasses included, three for every attach running on the host, and 16 for disks the
host attaches on its own. It detaches idle workspaces, least recently used first: only workspaces with no supervisor
serving them, never main, the named workspaces, or one a land or `rm` holds. When nothing idle frees enough, it detaches
nothing and says so on stderr, listing ten attached workspaces with the media each holds and the count of the rest; a
count it cannot read is said the same way. Either way the operation attaches. Attaching every session (`cowshed attach`
without a name, or `--all`), the replay of an unfinished operation when a project opens, and the gateway's startup pass
make no room; that pass mounts mains only and leaves sessions to attach on use (05_gateway.md, "Startup contract"), and
a detach frees a workspace's build volume with its image (02_workspaces.md, "`cowshed attach` / `cowshed detach`").
`doctor` reports `media-notification-cap`, a warning while fewer than 20 more images fit and never an error, and
distinguishes stalled-helper retention from orphaned helpers (`orphaned-disk-image-helpers`): a stalled helper is not
orphaned while it still owns an attached image.

### Freeing an image

One `unlink` of a written image can reclaim its whole extent tree in one kernel operation, and other writers on the
store's APFS container, including files inside a different attached image, can wait behind that work. Holding an open
file descriptor can defer reclamation until its last close, so an unlink-only timer is not an end-to-end release timer.
Background I/O priority (`IOPOL_THROTTLE`) prolongs that wait instead of shortening it: the freeing thread's own
metadata reads are throttled with it, so the same free takes longer and holds the container's work longer. Cowshed
instead frees at normal disk priority, as everything it starts runs (05_gateway.md, "On macOS nothing cowshed starts is
throttled for I/O"), and cuts from the end with `ftruncate(2)`, **1,024 physical runs** in the first cut of an entry,
then unlinks the empty file. The gateway's cleanup starts each entry at 1,024 runs and sizes each next cut from the rate
the one before it took: `runs × 250 ms / its time` (`CUT_TARGET`, `next_cut`), at most twice the last cut and at least
64 runs (`STEP_FLOOR`), so a slow cut is followed at once by one its rate puts under the target, however much smaller,
and a fast one by at most twice as many runs. 250 ms keeps one cut under the 500 ms a fork may wait behind it (the
owner's ruling, 2026-10-26): measured that day freeing real ~220 GB released build volumes (~0.9M runs) beside the
gateway's own cuts, one cut's time varies about 1.8 times around the predicted size, so a 400 ms target put the p90 cut
at 672 and 719 ms and 250 ms puts it at 379 to 448 ms (sizes of about 800 to 13,500 runs). The total per entry did not
measurably change: 43.9, 117.8 and 253.1 s at 250 ms against 116.8, 54.0, 75.2 and 120.8 s at a fixed 1,024 runs a cut,
the host's own load moving it more than the sizing; the walk that plans the cuts takes 1.6 to 4.5 s and the final unlink
of the emptied file a few ms. Cuts of 3.6 to 5.7 s occur under every sizing, and a probe creating and unlinking a file
beside them stalled 2.7 to 5.0 s under both, so the run count and the target bound reclamation work, **not a wall-time
bound**: no size bounds one call's wall time. One `unlink` of the same entry would hold the container in a single call
for the whole free: the 7.6 to 29 s per 131,072 extents measured 2026-10-22 (16_build_volumes.md, "Garbage collection")
scales to about 52 to 200 s for 0.9M runs, the same order as the stepped total but in one call, which is why no image is
freed by one unlink (estimate by linear scaling, not run on a live store). That bounded release runs only off every
verb's path, in the gateway: the verb that releases an image nudges the gateway and returns, and the gateway's
`image-cleanup` thread frees one entry at a time, cutting each at once (05_gateway.md, "Deleting released images").

Stepping lets other writers progress between cuts; it is neither a scheduling guarantee nor a maximum duration for one
kernel call. Concurrent releases lengthen one another's cuts, and a pause between cuts does not shorten them, so the
gateway runs one release cut at a time and adds no timed delay, and it waits for nothing before a cut.

The first mutation of a clone is bounded by no step: a fresh clone's first cut, however few runs it removes, does
whole-map work inside one `ftruncate` or 4 KiB `pwrite` call, before userspace can yield, and takes seconds or more.
Writers beside it are not frozen for the whole call, but they can wait on it. Cowshed sees an unsplittable syscall from
its interface and cannot inspect APFS's internal transaction boundaries, so reducing the reclamation step cannot bound
that work, and nothing here repairs a slow retirement, first write or release that comes from it.

Unlinking a still-shared clone can be cheap, but `EF_SHARES_ALL_BLOCKS` is an observation, not custody: the flag can
clear when the other owner unlinks, so a plan-time flag check does not say who owns the map when the cuts run and does
not justify skipping cuts. Cowshed retains the stepped path for every file.

Background reclamation moves the wait off verbs: the verb that releases an image nudges the gateway once the rename is
durable, whose cleanup frees one entry at a time (05_gateway.md, "Deleting released images"); nothing polls for work. So
no verb waits for the cuts or for the first mutation, and a land or an `rm` does not hold its turn and locks through
them. It does not split the first mutation: that call can stall the container's other writers, in the gateway's cut as
in a verb's, and the cleanup starts each cut at once, beside gate work too.

Remaining options, not additional guarantees or implemented cutovers:

- Diagnose fragmentation and use detached `defrag` **before cloning** where appropriate. The existing diagnostic
  sensitivity threshold is advisory, not a latency SLA or an extent-based admission refusal. Checking a new seed only
  after cloning a fragmented live source cannot undo the first-mutation cost already introduced.
- Avoid sharing a live fragmented source's map: copy its data without `clonefile`, under the existing consistency and
  ownership protocol, accepting the I/O and free-space cost; or quiesce the source while paying first mutation.
  Quiescence moves the pause to an explicit maintenance window rather than shortening the kernel work. Seed compaction
  (16_build_volumes.md, "Seed compaction") takes the copy for main's detached seed, off the land path.
- Put latency-sensitive writers on a different APFS container/device. Another image or volume in the same container is
  not an isolation boundary. Such placement needs its own measurement; it is not proved here.
- A shared-unlink optimization would need an enforceable lifetime/immutability hold on another map owner through final
  close, not a second flag read. A smaller step or an inter-step yield cannot split the first mutation either.

### The vnode table

macOS caches file contents in the unified buffer cache, attached to each file's vnode, and caches vnodes up to
`kern.maxvnodes`. Below the limit a new vnode is a fresh allocation or a dead one reused. Once the allocated vnodes
reach the limit, each new vnode is stolen from the free list, and reclaiming a vnode pushes and invalidates its file's
cached pages. XNU `bsd/vfs/vfs_subr.c`: `new_vnode` allocates or reuses a dead vnode while
`numvnodes - deadvnodes + deadvnodes_noreuse < desiredvnodes` (`kern.num_vnodes` is `numvnodes`, dead vnodes included;
`desiredvnodes` is `kern.maxvnodes`), and a stolen vnode is reclaimed through `vgone`, whose `vclean` with `DOCLOSE`
calls `ubc_msync` with `UBC_PUSHALL | UBC_INVALIDATE | UBC_SYNC`. The kernel keeps at most a few hundred dead vnodes, so
`kern.num_vnodes` at `kern.maxvnodes` is where stealing starts, give or take that many. From there, file cache is
evicted by vnode count, not by memory: the files touched least recently lose their pages however much memory is free.

Image-backed volumes pay for this twice. A file inside a mounted workspace or build volume is cached under its own vnode
on that volume, and the in-kernel attach ("Mounts") reads the image's blocks through the `.dmg`'s vnode on the store
volume, whose pages cache the same bytes again. While both vnodes live, the bytes are cached twice; once the in-volume
vnode is recycled, the `.dmg`'s pages are the only cache left, and each re-read pays the APFS lookup and the disk-image
driver's block path instead of a page hit. A fleet of about 180 attached images fills a limit of 1,048,576 in about ten
minutes, and the boot default (263,168 on a 128 GiB host) sooner, so build and test inputs inside the images lose their
cache between runs while the backing images' pages stay.

**The floor.** `kern.maxvnodes` is at least one vnode per 32 KiB of memory, `hw.memsize / 32768`: 4,194,304 on a 128 GiB
host. A cached regular file costs about 1.2 KB of kernel memory in the zone elements it holds — vnode (272 B), APFS
inode (432 B), name-cache entry (112 B), UBC info (96 B), vnode pager (48 B) and VM object (256 B), the element sizes
`zprint` reports — so a full cache at the floor costs under 4% of memory, paid only as files are touched.

Every limit fills on a busy host: every file touched keeps its vnode until it is stolen, so a full table is a full
cache, like a full page cache. What a limit decides is the eviction horizon, the free vnodes divided by the steal rate.
While the table is full, the rate of `vfs.vnstats.num_newvnode_calls_nodead` (new vnodes that found no dead one to
reuse) is the steal rate. With about 180 attached images, 4,194,304 fills in hours where 1,048,576 fills in about ten
minutes; full, it holds about 3.2 million free vnodes against about 1,250 steals a second, so a file keeps its vnode and
pages for about 45 minutes untouched, while memory is full of file pages at the same time. A larger limit would buy
horizon with kernel memory taken from those pages, so the floor is the limit; a full table under it evicts file cache
that memory could still hold.

About a quarter of a full table is in use, and process descriptors account for few of them: setting a vnode's parent
takes a use reference on the directory (`vnode_update_identity` in `bsd/vfs/vfs_cache.c`), so a directory stays in use
while any child's vnode is cached, and only files and directories with no cached children are stolen.

**Setting it.** `sudo sysctl -w kern.maxvnodes=<n>` takes effect at once and lasts until reboot. The kernel boots with
its default, so the host's boot configuration sets the limit at every boot; on nix-darwin that is a
`launchd.daemons.<name>` job with `serviceConfig.RunAtLoad = true` and
`serviceConfig.ProgramArguments = [ "/usr/sbin/sysctl" "-w" "kern.maxvnodes=<n>" ]`, one argument per element. Cowshed
writes no kernel tunable itself: the limit is the operator's.

**Checking it.** `sysctl kern.maxvnodes kern.num_vnodes kern.free_vnodes hw.memsize`. `kern.num_vnodes` at
`kern.maxvnodes` means stealing has started, give or take the dead-vnode slack: each new vnode recycles a cached one.
`kern.num_recycledvnodes` counts every `vclean`, deleted files and unmounted volumes included, so it keeps rising below
the limit and does not by itself measure the limit's pressure. `cowshed doctor`'s `vnode-table` probe judges the same
values (`cowshed-core/src/vnodes.rs`): `vnode-table-saturated` when the vnodes in use reach the limit and file-system
calls stall ([01c_macos.md §The kernel vnode table saturates](./01c_macos.md#the-kernel-vnode-table-saturates)),
`vnode-cache-full` when the table is full at a limit under the floor, and `vnode-limit-below-floor` when it has room
under such a limit. Each is a warning whose hint names the value to set, now and at boot; a full table at or over the
floor is no finding.

## Ownership, identity, and the volume label

Three questions, three authorities, none of them the volume label:

- **Which volumes are cowshed's?** Ownership is by location. Every backing image lives under its store root,
  production's `/private/cowshed/store` and a test namespace's its fixture store (01_storage.md, "Host namespace"), and
  enumeration is a `readdir` of that tree (`sessions/` plus the one canonical `main` image per project) — never a scan
  of `diskutil list`. A volume cowshed did not create has no image there and is therefore invisible to enumeration, gc,
  and crash-window classification regardless of what it is called.
- **Which workspace is a given image?** The sibling `<image>.grants.json` metadata, cross-checked against the image's
  filename stem. This is what makes discovery and attach possible while detached.
- **Is the volume mounted here ours?** The in-image marker `.cowshed/workspace.json`, matched on `repoId`, `workspace`,
  and `workspaceIncarnation`. Every operation that could damage something — healing a mount with wrong flags, detaching
  after a controller restart, joining a kernel mount into enumeration — reads the marker at the mount point and refuses
  when it does not name the expected workspace. A marker that cannot be read is not ours.

Joining is judged per workspace. A mount at one workspace's mountpoint that does not prove itself the workspace's, by
its marker or by honouring owners, is that workspace's finding and never a failure of its project's enumeration.
Inventory derives the workspace neither attached nor detached (`MountState::Unproven`, carrying the marker it read or
the read's error), says it by name, and `doctor` reports it as `mount-identity`. Nothing acts on its absence:
`attach --all` does not mount over it, `detach --all` does not unmount it, no build-volume collection releases what its
checkout links, no identity change passes it, and the gateway neither installs nor removes its session (05_gateway.md).
Only an operation that names that workspace refuses, with that refusal. A listing row's `state` is attached or detached
(07_api.md, "Frozen wire projections"), so an unproven workspace has no row: the listing names it under `unproven` with
its refusal and lists every other workspace, and `ls` says it on stderr and exits 0 (06_cli.md). A listing that refused
instead failed a whole project's `cowshed ls` for the length of one workspace's own detach. On 2026-10-22 a workspace's
own volume stayed in the kernel mount table during its 189 s detach while its marker could not be read. The project-wide
refusal this replaced failed an unrelated fork and an unrelated attach of the same project with exit 7.

An image with no sidecar is not a discoverable workspace: inventory and the store-wide port allocator skip a named
`<workspace>.dmg` with a warning rather than failing every project. Ordinary GC may reclaim only sidecarless RAW images,
under the exact path, lock, attachment and mount-ownership fences. A store file with any extension but `.dmg` is never
an image: no enumerator lists it, ordinary GC never reclaims it by its filename, and it never becomes a live workspace
because its name resembles one. A recorded path naming one is refused by its format and path ("Images").

The orphan plan fingerprints the image's inode, device, length, and modification/change times; a same-sized replacement
invalidates the plan before any deletion. GC also checks the RAW image's kernel attachment identity, not merely the
expected mountpoint: an image attached elsewhere remains in place and is reported as deferred. Re-adoption's retained
namespace is never an ordinary orphan scan, and its exact forming-intent staging paths remain protected until the
replacement completes.

A sidecar that exists but is malformed or mismatched is not an orphan; its uncertain grants and identity still require
an integrity finding instead of a guessed admission or deletion.

The marker is the discriminator because it is the one identity that is both authoritative and re-stampable. An APFS
clone inherits its source volume's name **and its volume UUID**, so a volume UUID recorded at creation cannot tell a
workspace from the fork made out of it; that is why cloning rewrites the marker inside the staging fence, before the
clone is ever published. Volume UUIDs are therefore not recorded and not used. The label is not rewritten there: a clone
is published under the label it inherited, and the workspace's supervisor, once it serves, reads the file system's own
name for its image's mounted volume (`getattrlist`) and relabels it in the background when it differs. The label is
cosmetic, so nothing on the provisioning path waits on it. Identity changes still relabel synchronously.

A volume is named only through its own mount root, held open and proven to be owned media (`OwnedVolumeRoot`), with
`fsetattrlist(ATTR_VOL_NAME)` on that descriptor. Nothing names a volume through a path or through Disk Arbitration:

- **A path names whatever volume holds it.** xnu's `setattrlist` sets the name of `vp->v_mount` for any path, mount root
  or not (`vfs_attrlist.c`, `setattrlist_internal`; measured: a plain subdirectory renamed the volume holding it). A
  mountpoint nothing is mounted at (a workspace whose create was refused, one that is detached, one whose supervisor
  outlived its mount) is a plain directory of the host's Data volume.
- **Disk Arbitration renames a device through the path it recorded.** `diskutil rename`/`renameVolume` and
  `DADiskRename` name the disk through the volume path Disk Arbitration recorded for it, resolved when its queue reaches
  the request, seconds to minutes later on a loaded host (9.5 s and 27.8 s measured; mounts queued over 300 s on
  2026-10-15). A volume unmounted in between by anything Disk Arbitration has not yet heard of — a forced unmount, a
  forced detach — leaves that path a bare directory, and Disk Arbitration, as root, names the volume beneath it.
  Measured on nested throwaway images (an outer image volume holding the inner's mountpoint): a kernel-forced unmount of
  the inner volume followed by `DADiskRename` of the inner device renamed the outer volume in 16 of 20 runs, Disk
  Arbitration reporting success. The host's Data volume carried `[cowshed] fixture · intents — slotted` from a rename by
  path, and then `[cowshed] fixture · dispatch — main` twice, the second time on 2026-10-13/14, after the rename by
  device had gained a re-proof under the image's lease, a raw pin and a held mountpoint descriptor. Such a proof cannot
  close this window: it precedes Disk Arbitration's execution rather than binding the eventual attribute write.

So the runner refuses `diskutil rename` and `renameVolume`, in any spelling, for every caller (cowshed's own work and
`cowshed disk-command` alike, `CommandRunFailure::VolumeRename`), before anything spawns. Nothing outside cowshed's
store labels renames a volume at all: the `bounded-exec` RAM volume is created under its final name, marked on a private
`mount_apfs` mount, and only then placed at `/Volumes/<name>` by Disk Arbitration (nx-plugin README). A store image's
volume (the supervisor's relabel, the build volume's after a land, the identity change's) is named through an
`OwnedVolumeRoot`, which only `cowshed-apfs` can prove, by image, never by mountpoint. The native host refuses an image
outside the store root, and the rename acts only on the volume device the kernel's attachment inventory maps that image
to. An image no attachment holds names nothing (`NotAttached`); one held twice, or held unformatted, is an inventory
fault and is refused. One whose volume the kernel mount table does not list names nothing (`NotMounted`). Both skips are
typed outcomes, not errors, and the supervisor says each one in the daemon log. Under the image's lease and a raw
IOMedia pin that re-proves the mapping, the mountpoint is opened as an event-only directory
(`O_EVTONLY|O_DIRECTORY|O_NOFOLLOW`) and the filesystem that descriptor lies on read (`fstatfs`), retaining its actual
filesystem identity. Anything but the image's volume device, or a directory inside it rather than its root, is refused
(`RenameTargetNotMounted`). A host disk is no attachment of any image, so its volumes are never an `OwnedVolumeRoot`.
The same descriptor supports naming and native unmount; it does not prevent another unforced unmount.

The name is then set through the held descriptor. The kernel binds it to that descriptor's vnode, not to a path: a
volume unmounted since the proof, even by force, leaves the vnode dead and the call fails (`ENOTSUP`, measured; typed
`RenameFailed`) instead of reaching the volume beneath, and nothing is retried another way. The call is a kernel
attribute write, not a Disk Arbitration round trip. After a successful write, the native effect posts `kNotifyVFSUpdate`
(`com.apple.system.kernel.mountupdate`), the notification diskarbitrationd subscribes to for mount updates. It makes
Disk Arbitration re-read its existing descriptions, including the kernel's new name, without renaming, mounting or
attaching anything. Without it, the kernel can report the new name while diskutil and Finder still display the
mount-time name until another disk event. Posting is best-effort: a nonzero notify status is reported with the key and
volume device on stderr, but never turns the successful rename into a failure or retries it. No provisioning, quiescence
or retirement waits for Disk Arbitration to consume the notification.

What follows: volume labels are free to be plain, and manual renaming is harmless rather than unsupported. Cowshed still
derives an internal per-workspace key from `repo_id` and workspace name to pair a storage fact with a kernel mount fact
within one project, but that key is computed from metadata on both sides and never read back off a volume.

## Dedicated store volume

All of cowshed's durable bytes live on dedicated APFS volumes in one container, so the Data volume carries no image or
store churn:

- **`cowshed.store`**, mounted at `/private/cowshed/store` — images, grant sidecars, waivers, quarantine, gateway config
  and audit, telemetry. Mostly rebuildable, with a small unique window: uncommitted work between autosaves
  (02_workspaces.md); durability is still git. Same-volume clonefile is preserved by construction — main → sessions and
  trash renames all stay within `cowshed.store`.
- **`cowshed.build-cache`**, mounted at `/private/var/folders/cowshed/shared/build-cache` — the one shared mbx store and
  its managed targets, beside other host tools' own trees
  ([Dedicated build-cache volume](#dedicated-build-cache-volume)). Nothing cowshed keeps on it is the only copy of
  anything: every byte is rebuildable compiler output (03_caches.md).

Rebuildable caches do not live on the store. Each tool's cache stays at the tool's own default in the host HOME, except
the mbx store, which lives on the build-cache volume above (03_caches.md, "mbx"); the gateway's npm mirror and bare
repository mirrors live in cowshed's user cache directory, `~/Library/Caches/dev.cowshed/mirror` and
`~/Library/Caches/dev.cowshed/repo-mirrors`, written only by the gateway and readable by no sandbox. 03_caches.md gives
the placement rule and how sandboxes reach each cache. A host that still has the `cowshed.caches` volume of an earlier
release keeps it mounted, encrypted, and pinned by the same machinery below — never creating one — until
`cowshed setup --retire-caches-volume` deletes it (03_caches.md, "Wiring").

The store is created once by explicit foreground `cowshed setup`
(`diskutil apfs addVolume <container> APFS cowshed.store -nomount`) and shares the container's free-space pool — no
sizing. The complete create/mount/pin transaction uses the one provisioning authorization session described in
14_nix.md.

Host-storage planning takes its APFS listing from the kernel, never from `diskutil apfs list`. One IORegistry snapshot
names every container (BSD name, capacity ceiling) and every volume (BSD name, name, volume UUID, `RoleValue`,
`Encrypted`); the kernel mount table (`getfsstat` into an owned buffer) names where each volume is mounted, and a volume
with no mount entry is detached. That one snapshot selects the container holding the home directory's exact mount-source
volume and is the global reserved-name guard, so the two decisions cannot observe different listings. The snapshot is
read once, with no retry or delay, and fails closed: an unreadable registry, an empty registry, a duplicated container
or volume identifier, a volume outside its container or at snapshot depth, an empty name, a non-canonical volume UUID, a
zero capacity, or two kernel mounts of one volume is an error, never evidence that a reserved volume is absent. The
listing `diskutil apfs list -plist` read back an empty root while an unrelated image detached; the registry has no such
transient projection. A volume mounted somewhere other than its canonical path is attested by `statfs` at that path
before it is reported as mis-mounted.

Read-only validation never spawns `diskutil`; it uses the caller's budget for the kernel reads, not a separate
storage-command deadline. Setup's and doctor's planning spawns one bounded `diskutil info -plist` per reserved volume
that registers `Encrypted` (below), and nothing else. Historical evidence: `diskutil info` is answered through Disk
Arbitration, which congests when many images are attached. On a host with about 130 images attached, a consumer's test
harness saw one `diskutil info -plist` of the store volume block for 279 s before the harness interrupted it. The same
call answered in 0.43–0.64 s on that host once congestion passed. Gateways and cache services use the same read-only
validation at startup; its latency no longer depends on Disk Arbitration at all.

FileVault is therefore bounded by the registry record and settled, only where setup acts on it, by the volume's own
`diskutil info -plist` `FileVault`. No registry property names a volume's crypto users, and `Encrypted` alone is not
FileVault: a volume group's Data volume is encrypted at rest with a hardware-bound key and no user, and so, on a host
that encrypts every volume at rest, is a role-less volume no one ever encrypted. Measured against
`diskutil info -plist`'s `FileVault`, first on a FileVault-off host and then (2026-10-28, the bun-build-cache row) on a
host that encrypts at rest:

| Volume                            | `RoleValue` | `Encrypted`         | `diskutil info` FileVault  |
| --------------------------------- | ----------- | ------------------- | -------------------------- |
| Data                              | 64          | Yes                 | No                         |
| VM                                | 8           | absent              | No                         |
| Nix Store                         | 0           | Yes                 | Yes (one Disk crypto user) |
| `cowshed.store`, `cowshed.caches` | 0           | Yes                 | Yes (one Disk crypto user) |
| bun-build-cache (a prototype)     | 0           | Yes (`ScalablePFK`) | No (no crypto user)        |

No registry key told the last two role-less rows apart beyond name, case sensitivity and counters. All 138 volumes of
the first host registered a `RoleValue`, and none registered `Encrypted = No`, so an absent `Encrypted` is an
unencrypted volume. For the selected reserved `cowshed.store` / `cowshed.build-cache` / `cowshed.caches` records, a
role-less volume without `Encrypted` is surely not FileVault, and one with it may be; a reserved volume with any role,
or none registered, is refused (`ReservedVolumeRole`). Every command's read-only validation keeps the upper bound and
requires a usable System.keychain passphrase for each volume that registers `Encrypted`; setup and doctor read each such
volume's `diskutil info`, so a volume encrypted only at rest is planned for in-place encryption rather than refused. The
rule protects the `MissingVolumeKeychain` refusal: a FileVault volume without a usable System.keychain passphrase can
never be remounted at boot, and reading keyless encryption as FileVault, or FileVault as unencrypted, would let that
refusal be skipped or misapplied. The execution-time pre-create recheck inside the authorization session reads a fresh
kernel snapshot the same way, and an unreadable or empty snapshot refuses the create.

**Boot mounting is owned by a root system LaunchDaemon, and the store is FileVault-encrypted.** At provision, the same
authorization session:

1. Creates the store when absent (`diskutil apfs addVolume … -nomount`) or mounts an already-created one at its
   canonical path. An existing store is never deleted.
2. Encrypts each volume that is not already FileVaulted, in place:
   `diskutil apfs encryptVolume <uuid> -user disk -stdinpassphrase` after it is mounted. A 32-character random
   passphrase per volume is stored in `/Library/Keychains/System.keychain` (`add-generic-password -a <label> -s <label>`
   with label `cowshed.store`, ACL limited to `/usr/bin/security` and the APFS user agents). A volume that is already
   FileVaulted without a usable keychain item fails closed — setup does not invent a new password and does not
   `deleteVolume`. Setup also persists that verified passphrase in System.keychain under account and service
   `<volume-uuid>`, with the volume label and `Encrypted Volume Password` description, allowing `/usr/bin/security`,
   APFSUserAgent and CSUserAgent to read it. This is the identity macOS's independent volume-discovery lookup uses. Both
   keychain identities must read back the same bytes before encryption or a successful setup report; a conflicting UUID
   item fails closed rather than silently replacing a credential. Existing FileVault volumes receive the same repair.
3. Appends one idempotent, comment-tagged fstab line per volume:

<!-- prettier-ignore -->
```
UUID=<store-uuid>  /private/cowshed/store   apfs rw,noatime,noauto,nobrowse,noowners  # cowshed created volume labelled cowshed.store
```

4. Installs and loads `dev.cowshed.storage` (`/Library/LaunchDaemons/dev.cowshed.storage.plist`) running a fixed
   `/bin/sh` script at `/Library/Application Support/dev.cowshed/mount-volumes.sh`. The script does not invoke the
   cowshed binary. For each UUID it: no-ops if already at the canonical path; fails if mounted elsewhere; otherwise
   checks `security find-generic-password -a <label> -s <label> -w /Library/Keychains/System.keychain` before feeding
   the secret to `diskutil apfs unlockVolume <uuid> -nomount -stdinpassphrase`, then separately checks
   `diskutil mount -nobrowse -mountPoint <canonical> <uuid>` and verifies the resulting mountpoint. Missing keychain,
   symlink mountpoint, or nonempty stub fails closed. The job runs once per boot (`RunAtLoad`, no `KeepAlive`): it exits
   0, or exits non-zero once and launchd does not restart it. Every refusal names its step, installed script source
   line, and real exit status on stderr; launchd retains it at `/var/log/cowshed-storage.log`, outside the encrypted
   store. No failure diagnostic formats a credential.

UUID form is mandatory because labels are mutable (the same lesson nix-installer learned in
DeterminateSystems/nix-installer#212). `noauto` suppresses generic automatic mounting; it does not suppress
APFSUserAgent's IOKit volume discovery or its login-time DiskUnlock dialog. If a cowshed volume is still locked when the
desktop appears, APFSUserAgent looks for a generic-password item under the volume UUID, first by service and then by
account, not cowshed's label-keyed boot credential. Its default SecItem lookup can find System.keychain items; the
UUID-keyed identity above therefore supplies the password without a user-specific copy. The script lives outside every
user home and cowshed volume, so it unlocks and mounts the store before login without depending on the cowshed binary or
its version. `nobrowse` keeps the store out of Finder, the Desktop, and the sidebar; nothing lands under `/Volumes`.

The root boot script is cowshed's central **physical-volume** command layer, not an image executor. Its disk commands
are limited to `info -plist`, `apfs unlockVolume -nomount -stdinpassphrase`, and `mount` for the configured UUID. It
never attaches, detaches, creates, or resizes an image, and never executes a user-writable cowshed installation as root.
The repository disk-command guard pins those exact commands in this one script and rejects image verbs there. Every
image operation, including tests and benchmark scripts, uses `SystemCommandRunner` or
`cowshed disk-command <hdiutil|diskutil> -- <args>`; callers do not implement their own signal, deadline, or output
handling for disk tools.

**`noowners` is deliberate.** The herd is machine-global and shared by every local account: with ownership honoring off,
every user sees the same bytes as their own, which is exactly right for git checkouts (git tracks mode bits, never
owners). It also removes the entire class of "mounted by another uid" classification failures. FileVault here is at-rest
protection for a stolen disk, not isolation between local accounts. The trust consequence is stated plainly: any local
user can read or write anything on the store once it is mounted. Cowshed is for machines whose local accounts trust each
other; stronger isolation is a different product.

If the store volume is absent, unencrypted, missing its System.keychain item, or its mountpoint holds anything other
than a reclaimable stub, existing-only commands fail before mutation with `environment-missing` and an explanation of
exactly what is missing, detached, unencrypted, or mis-mounted. A volume mounted anywhere but its canonical root —
`/Volumes/<name>`, say — is **mis-mounted**, not missing. `cowshed doctor` reports the observed and canonical paths and
prescribes `cowshed setup`; setup announces the complete repair — including in-place encryption of an existing
unencrypted volume — opens one authorization session, and converges mounts, FileVault, keychain, fstab, and the boot
daemon.

**`cowshed setup` owns this transaction.** It is a host-level verb needing no repository context: gather evidence,
provision an absent store, repair a detached or mis-mounted volume, encrypt an unencrypted one in place, store
passphrases, validate markers, pin fstab, and converge the boot mount LaunchDaemon — reporting each volume's observed
state and the action taken. Storage-error hints across the CLI point at `cowshed setup`, never at adopting a directory.
Diagnosis is canonical: the same volume evidence yields the same verdict regardless of incidental mountpoint contents,
and reclaimable stubs are enumerated (by name) and reclaimed, not treated as fatal masking. A volume that exists but
carries a wrong or missing marker is reported precisely (role, expected versus observed); it is never silently
re-provisioned, because re-provisioning means deleteVolume. `--uninstall` removes fstab pins, the system daemon and
script, user agents, installed binaries, and both the label-keyed and UUID-keyed cowshed System.keychain items; it never
deletes a volume.

**Mount ordering and the unmounted-masking guard.** The store's mountpoint is a plain directory on Data, and its root's
`.cowshed-volume.json` marker distinguishes the mounted cowshed volume from that bare directory. The system storage
LaunchDaemon writes stderr to `/var/log/cowshed-storage.log`; user launchd agents write pre-tracer stderr under
`~/Library/Logs/cowshed/`. Neither log lives under the mountpoint, so a reboot cannot recreate a masking stub. What does
land on a bare mountpoint before its volume is mounted — the gateway heal's directory-only `mnt/` scaffolding, Finder's
`.DS_Store`, empty directories — is reclaimed before remount; any other entry keeps the mountpoint masked.

Why a volume and not paths on Data: Data takes hourly APFS local snapshots, and a snapshot pins every since-rewritten
block of a multi-GB churning image — ghosts that path-level `tmutil addexclusion` does **not** prevent (exclusion stops
backup, not snapshotting). A dedicated volume gets no local snapshots, collapses backup policy to one per-volume
decision, and isolates the fsck domain and corruption blast radius (store loss = WIP since last autosave; Data untouched
either way). Rebuildable caches are not images: they stay at the tools' own defaults in HOME, where the host's own
builds already keep them (03_caches.md). The build-cache volume is a second dedicated volume for the same reason, not a
directory on this one ([Dedicated build-cache volume](#dedicated-build-cache-volume)).

### One herd, multiple users

There is one cowshed per machine, anchored to no account. `/private/cowshed/store` is a plain directory on Data created
once at provision; it exists only as a mountpoint and fstab target. Workspace mounts use the fixed per-user root
`/private/var/folders/cowshed/<uid>/mnt` on macOS; see [Stable workspace mount root](#stable-workspace-mount-root),
including refusal of legacy custom configuration. No cowshed evidence, sandbox profile, or metadata path on macOS
derives from `$HOME`. Workspace images remain on the store volume while their live mounts appear under `<mount-root>/…`,
so per-image `clonefile` semantics, locks, and lifecycle are unchanged by sharing; concurrent multi-user mutation of one
workspace stays serialized by the same `<image>.lock` flocks, and cross-user `gc` policy is deliberately blunt: any user
may retire any shed, because `noowners` already made the trust model explicit.

## Dedicated build-cache volume

The host's one shared mbx store lives on one dedicated plain APFS volume, **`cowshed.build-cache`**: role-less, in the
same container as `cowshed.store`, mounted at `/private/var/folders/cowshed/shared/build-cache` with
`nobrowse,noowners,noatime`. It is a volume, not an image: nothing attaches, seals or detaches it, it mounts once at
boot and stays mounted, and no checkout mounts anything to reach it — in a project with the mbx capability, the
checkout's `target` is mbx's managed-target link into it (16_build_volumes.md; 15_capabilities.md). Build volumes do not
move: they stay images on the store volume ("Images", above; 16_build_volumes.md). Cowshed manages exactly one top-level
entry on the build-cache volume, **`<bc>/mbx/`**: the one mbx cache directory every user of the volume shares — its
action store, learned incremental state and managed targets at mbx's default `<bc>/mbx/targets/v1/<checkout digest>`
(03_caches.md owns what mbx keeps there and how sandboxes reach it). Its layout is
[01_storage.md §Directory layout](./01_storage.md#directory-layout).

The volume has more than one owner. Other host tools keep their own top-level trees on it — today a Bun build recipe's
shared ThinLTO cache at `<bc>/thinlto/<target system>` and its archive caches at `<bc>/bun/<build system>/<uid>`. Those
entries are foreign: cowshed never lists, sweeps or collects any top-level entry but `mbx/`, setup's masked-mountpoint
and stub reclamation never reclaims one, and `doctor` reports such an entry by name only when it blocks a mount.

**Cowshed publishes the volume's root; consumers never spell it.** The canonical mountpoint is cowshed's to derive, so
every consumer reads it from cowshed: each workspace's environment exports it as `COWSHED_BUILD_CACHE`
(02_workspaces.md, "Workspace environment"), and the mbx cache directory is derived from it (11_shell.md, "Canonical mbx
environment"). A devenv or Nix recipe that keeps its own tree on the volume (the ThinLTO and archive caches above) takes
its root from `COWSHED_BUILD_CACHE`, never from a hardcoded path, and outside cowshed (the variable unset) uses its own
default, not this volume.

Why its own volume, and why there:

- **Churn and inode isolation.** A Cargo store and its managed targets are a high-churn tree of compiler outputs, and
  every file is an inode in the volume that holds it. On its own volume that inode tree, its fsck domain and its
  corruption blast radius touch neither the store's images nor Data's unique data, and losing it loses only rebuildable
  output. A directory on the store volume would put that churn inside the store's inode tree and fsck domain, and mbx's
  restores are clones only when its store and managed targets share one filesystem: this volume is that filesystem for
  both, at no cost to the store.
- **No snapshots.** [INFERENCE] Like the store, a dedicated volume takes no local snapshots, so no snapshot pins
  rewritten compiler output ("Why a volume and not paths on Data", above) — measured for the store only; 01c_macos.md,
  "Time Machine and local snapshots", states the measurement that settles it for this volume. On Data, hourly snapshots
  would retain exactly that churn.
- **Spotlight exclusion.** Its mountpoint contains `/var/folders/`, which mds's volume factory rejects before it
  constructs a record ([Spotlight media references](#spotlight-media-references)): the volume is never admitted, never
  indexed and leaks no media port, with no Spotlight policy written for it. The store's mountpoint reaches no such
  exclusion, which is one more reason the store volume cannot host this tree.
- **A user-owned mountpoint parent.** A mountpoint needs a user-owned parent: a root mount, or an `rmdir` directly under
  the root-owned `/private/var/folders/cowshed`, is refused. The parent `/private/var/folders/cowshed/shared` is
  therefore owned by the provisioning user, group `nixbld`, mode **0750** (the owner's ruling, 2026-10-27), and the
  mountpoint below it is that user's to create, attest and remove.

`noowners` carries the store's trust model ("`noowners` is deliberate", above): every local account sees the same bytes
as its own, and every shed reads and writes the one shared mbx store (03_caches.md). What `noatime` costs mbx on this
volume, and whether that stands, is 16_build_volumes.md's "Open questions"; the mechanism is stated there, not here.

**The volume keeps no event log.** Its contents are rebuildable and nothing replays their history, so it carries the
image backend's empty `.fseventsd/no_log` ([The event log](#the-event-log)). No image mount reaches it — the boot
service mounts it — so `cowshed setup` plants the marker: every run that finds the volume provisioned (created, adopted,
repaired or already current) calls the image backend's `opt_out_of_event_log` on its root after its other actions, and a
run that finds the marker in place changes nothing. Under `noowners` a log root's `fseventsd` created is the user's to
mark, so nothing is retired and nothing remounts: the marker governs the volume's next mount, and the volume stays
logged until then. A failure to opt out is reported on stderr and setup stands; the log is host load. Measured
2026-11-10: `mbx gc --automatic` unlinked 2,892 files/s from the mbx store on this volume, whose `.fseventsd` held two
log files and no marker, while `fseventsd`'s footprint went from 16.9 MB (02:07:18) to 437 MB (02:09:56) and 590 MB
(02:11:50), its log repeating `disk logger: failed to open output file`, with client registrations calm (169 in 743 s).

**`cowshed setup` owns its transaction**, in the same single provisioning authorization session as the store's
([Dedicated store volume](#dedicated-store-volume)), and with the same machinery throughout: it creates the volume when
absent (`diskutil apfs addVolume <the store's container> APFSX cowshed.build-cache -nomount` — case-sensitive, because
Cargo targets live on it — sharing the container's free-space pool, no sizing), creates and attests the `shared` parent
and the mountpoint (refusing a symlink, non-directory or foreign owner rather than writing through it), encrypts the
volume in place when it is not already FileVaulted with the same label-keyed and UUID-keyed System.keychain passphrases
read back identically before encryption, writes its `.cowshed-volume.json` marker at the volume root, and appends its
idempotent, comment-tagged fstab pin:

<!-- prettier-ignore -->
```
UUID=<build-cache-uuid>  /private/var/folders/cowshed/shared/build-cache   apfs rw,noatime,noauto,nobrowse,noowners  # cowshed created volume labelled cowshed.build-cache
```

The existing root LaunchDaemon script (`dev.cowshed.storage`, `mount-volumes.sh`) unlocks and mounts it at boot by that
UUID, as one more entry of the same per-UUID loop that mounts the store; no second daemon, script or keychain scheme
exists for it. A volume that already exists at the canonical mountpoint under another label (an existing prototype
volume is one) is **adopted by its UUID**: setup takes the UUID the kernel snapshot reports for the volume mounted
there, attests it under the label it has, names it `cowshed.build-cache` inside the same authorization session, remounts
it `nobrowse` if it is browsable, encrypts it in place if it is unencrypted, pins and boot-mounts it by that UUID, and
never deletes it; labels are mutable and identity is the UUID, here as for the store, and after the relabel every later
run finds the volume by its label as it finds the store. A second volume already labelled `cowshed.build-cache` beside
such a prototype is refused, naming both, rather than one of them chosen. An existing volume is never deleted by setup,
and `--uninstall` removes its pin and keychain items with the store's, never the volume. The name is set as every
volume's is, through the volume's mount root held open and never by Disk Arbitration (Ownership, identity, and the
volume label, above): the volume is root-mounted, and only root may name it (as its owner, `fsetattrlist(ATTR_VOL_NAME)`
on the held root returns `EACCES`, measured 2026-10-28), so the session runs the invoking cowshed as root for that one
step, `cowshed __name-volume <device> <mount-point> <name>`. That hidden verb is answered first in `main`, before any
runtime starts, holds the mountpoint, names nothing unless the held directory is the attested device's mount root
(`cowshed_apfs::name_host_volume`), and names that root's descriptor. Every privileged session refuses a
`diskutil rename` before it runs, a recording one included, so no plan cell can pass over a step the runner refuses. The
`shared` parent is one of the fixed mount prefix's owned directories, provisioned and attested with the workspace mount
root (01c_macos.md, "`/private/var/folders` is root-owned and swept"), and the volume's own provisioning attests it
first, so a host whose store does not exist yet still gets the parent before the mountpoint.

Its mountpoint is a plain directory on Data until the volume mounts, so the store's masking guard applies with one
addition and one narrowing: the marker at the volume root distinguishes the mounted volume from the bare directory, and
of the store's enumerated reclaimable stubs only Finder's `.DS_Store` is one here. Any other entry, cowshed's own
scaffolding names (`mnt`, `sccache`) and empty directories included, may be another owner's top-level tree (above), so
it is never a reclaimable stub, on the bare mountpoint or off it, and it keeps the mountpoint **masked**.
`cowshed doctor` reports the volume with the store's findings, each naming the observed and canonical paths and
prescribing `cowshed setup`: **missing** (no volume by its label, and none mounted at the canonical mountpoint),
**mis-mounted** (mounted anywhere but the canonical mountpoint, `/Volumes/<name>` included), **unencrypted** (no
FileVault by the volume's own `diskutil info`, above), **masked mountpoint** (the marker absent, or a non-stub entry on
the bare mountpoint), and the missing-keychain-item finding the store carries. A command that needs the mbx store fails
before mutation with `environment-missing`, naming which of these it found, exactly as a store fault refuses (above); a
command that does not touch Cargo through mbx does not consult the volume. Diagnosis reads the same one kernel snapshot
the store's planning reads, so the two volumes' verdicts cannot observe different listings.

**Enforced by**: the setup cells over kernel-snapshot fixtures in [`cowshed-core/src/storage/bootstrap/native/macos.rs`]
(`an_absent_build_cache_is_created_case_sensitive_beside_the_store`,
`a_labelled_build_cache_mounted_with_its_marker_needs_nothing_and_is_pinned`,
`a_prototype_at_the_build_cache_mountpoint_is_adopted_by_identity_never_recreated`,
`a_prototype_beside_a_labelled_build_cache_is_refused`, `a_mis_mounted_build_cache_is_remounted_at_its_mountpoint`,
`an_unencrypted_build_cache_is_encrypted_in_place`, `a_masked_build_cache_mountpoint_refuses_setup_naming_it`,
`a_foreign_shared_parent_refuses_the_plan`, `foreign_entries_on_a_bare_build_cache_mountpoint_are_never_reclaimed`,
`only_setup_and_doctor_read_the_build_cache_volume`, `setup_opts_the_build_cache_volume_out_of_the_event_log`), the
provisioning session's
`an_adopted_prototype_is_attested_under_its_label_then_named_through_its_held_root_in_the_session`,
`every_privileged_session_refuses_a_disk_arbitration_rename_before_it_runs`, `cowshed-apfs`'s
`a_host_volume_is_named_only_through_its_own_mount_root` and `the_build_cache_volume_is_created_case_sensitive`, and the
doctor goldens `the_build_cache_volume_reports_the_store_findings_at_its_mountpoint` (`cowshed-cli/src/runtime.rs`). A
test that must exist: a real-APFS boot-mount cell proving the installed script mounts a throwaway second volume by UUID
at its canonical path under a user-owned parent (08_testing.md); the store has no such cell either.

## Retired mountpoint debris

- Preview classifies bare retired mountpoints without unlinking files or removing directories. Hidden paths,
  project-ignored paths and regular files whose exact bytes the repository already holds are authorized junk; visible
  unknown work is named and refuses retirement. Preview and execution use one classifier, including ignored directory
  coverage, and execution reclassifies before reclamation. Only execution applies the resulting removals; a preview that
  refuses leaves authorized junk and unknown work alike untouched. Directory-only regressions exercise both the preview
  boundary and reclamation, without allocating an image.

- A logged volume's final `fseventsd` flush can land on the bare host mountpoint after unmount and leave a root-owned
  `0700` `.fseventsd`. When it is the directory's **only** entry, gc does not try to delete it: it holds the parent and
  directory without following symlinks, checks fd-relative metadata and the kernel mount table, then atomically renames
  the user-owned mountpoint to a same-parent `.root-held-<uuid>` name without replacing an existing destination. A
  changed name, another entry (hidden included), or a newly mounted filesystem refuses the move and preserves the data.
  Preview and doctor never rename. They report `root-held-event-debris` as **info**, not an unhealthy invariant; gc
  reports the retained log through its named `deferred` information while reclaiming the retired image and other
  candidates. Subsequent sweeps leave the retained name in place. Privileged cleanup names only the exact, shell-quoted
  `.fseventsd` directory (`sudo rm -rf -- '<path>/.fseventsd'`), followed by ordinary `rmdir` of its retained parent: a
  late writer's added work can make `rmdir` refuse but cannot be recursively deleted by that guidance. **Enforced by**:
  a real kernel-owned `0700` log moved within an ownership-ignoring scratch image and remounted with ownership honored;
  read-only preview, same-parent/inode-preserving retention, successful image reclamation, idempotence, mixed
  hidden/visible work preservation and mounted-volume refusal, plus descriptor/rename collision and
  informational-diagnostic tests.

## Rejected APFS alternatives

**RAW only; SPARSE, sparsebundle and formats with an outer allocation map rejected; no fallback.** Sparsebundle band
files reintroduce thousands of host inodes per workspace for no benefit (network-volume support is irrelevant here).
SPARSE (`.sparseimage`) measured several times slower on small-file operations and sequential I/O than the format it was
benchmarked against, and no better under clones (`specs/cowshed/prototypes/image-format-bench/results/`). Keeping a
second format would cost a second creation path, a second attach and detach tool, a format field in every sidecar and
marker, and an extension/metadata agreement check on every attach. A format with its own mutable outer allocation map is
not the format because a `clonefile` of a live image can capture mixed generations of that map, so a fork of a live
source would need a detach first; RAW has no outer map ("Images"). A case-insensitive volume was rejected because case
sensitivity costs one flag at creation and nothing afterwards.

**`/Volumes` mount root rejected.** DiskArbitration-managed mountpoints save a mkdir/rmdir pair but put cowshed paths in
a shared namespace where Finder surfaces them and name collisions get renamed (`widget 1`). The fixed canonical root
gives short, stable, hidden paths cowshed fully owns.

**`~/Library/Application Support` rejected.** The Apple-idiomatic location puts multi-GB churning images on the Data
volume, where local snapshots pin their rewritten blocks and backup policy needs per-path exclusion machinery. A
dedicated volume costs nothing (container space-sharing) and keeps every image, grant, and telemetry segment out of
`~/Library`.

**A sub-mountpoint below the store root rejected.** The store volume mounts at `/private/cowshed/store` itself, not at a
directory beneath a Data-volume wrapper: one empty mountpoint inode on Data, no wrapper level that means nothing to
users, and every path one level shorter. The costs — mount ordering and the bare-directory guard above — are machinery
`attach` already had for the workspaces.

**Caches beside the images rejected.** Co-locating caches with images on the store unlocks no additional sharing: the
reflink boundary that matters is the image's _inner_ filesystem — clonefile cannot cross it regardless of which volume
the cache or the image file sits on (the wall 03_caches.md's reflink-reachability rule names). The only same-volume
relationship images need is with each other. Layer-3 caches therefore stay at the tools' own defaults in HOME, where the
host's own builds already use them; 03_caches.md ("A dedicated caches volume rejected") explains why they get no volume
of their own either. The build-cache volume is not that rejected volume: it holds no layer-3 cache, only mbx's store and
managed targets, whose sharing is `clonefile` between two plain directory trees that must share one filesystem outside
Spotlight admission ([Dedicated build-cache volume](#dedicated-build-cache-volume)).
