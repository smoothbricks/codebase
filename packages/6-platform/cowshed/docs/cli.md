# cowshed CLI guide

## The contract

Every cowshed command follows the same I/O discipline:

- **Ordinary stdout** carries one control answer: a bare value, aligned table rows, or a bounded JSON envelope with
  `--json`. Job/status JSON contains lifecycle fields, typed artifact handles, byte counts, SHA-256 digests, bounded
  summaries, and may contain small `Inline.data` bytes tagged as `utf8` or `base64`. Foreground exec,
  supervisor-captured streams, `cowshed exec --session`, and artifact reads are the explicit interfaces for unbounded
  raw bytes.
- **stderr** carries progress, explanations, warnings, and self-driving guidance. Guidance lines are prefixed
  `cowshed:`; suggested follow-up commands are prefixed `next:`. Agents and humans read the same hints.
- **Exit codes** are stable:

| Code | Meaning                          | Typical cause                                                                                                                                                                                                                                                                                                                        |
| ---- | -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 0    | ok                               | —                                                                                                                                                                                                                                                                                                                                    |
| 1    | internal error (bug — report it) | panic, unexpected hdiutil/diskutil failure                                                                                                                                                                                                                                                                                           |
| 2    | usage                            | unknown flag, missing argument                                                                                                                                                                                                                                                                                                       |
| 3    | not-found                        | no such workspace/project                                                                                                                                                                                                                                                                                                            |
| 4    | conflict                         | name in use, workspace busy                                                                                                                                                                                                                                                                                                          |
| 5    | env-missing                      | gateway, storage, mount, or executable unavailable                                                                                                                                                                                                                                                                                   |
| 6    | sandbox-denied                   | command blocked by the sandbox, confirmed by authoritative evidence, with stderr naming the path/domain and the grant that would allow it; or the shell running cowshed is itself sandboxed away from cowshed's store (EPERM on a store path), where no grant helps and the hint is to rerun from a shell allowed to write the store |
| 7    | integrity                        | committed job content missing, mutated, rolled back, or from outside the workspace's lineage                                                                                                                                                                                                                                         |

`cowshed exec` passes the child's exit code through **unchanged**; failures of cowshed's own exec wrapper (mount gone
mid-run, profile generation failed, integrity verification failed, …) use 100–106 so they can never collide with a child
that legitimately exits 1–7. Exit 6 is reported only when cowshed has authoritative evidence of a denial — the gateway
logged the egress decision, the kernel sandbox telemetry names the blocked operation, or cowshed's own write to a
storage path it owns failed with EPERM; otherwise the child's ordinary exit passes through untouched. Exit 7 is reported
only for an established content integrity failure, never for a summary mismatch or ordinary child output.

The JSON envelope is uniform:

```
$ cowshed fork raven --json
{"ok":true,"result":{"workspace":"raven","mount":"<mount-root>/<owner>/<repo>/raven","baseCommit":"6f3a2c1"}}

$ cowshed path nonesuch --json
{"ok":false,"error":{"code":"not-found",
 "message":"workspace nonesuch does not exist",
 "hint":"cowshed ls"}}
```

Errors with `--json` still exit with their code; stderr stays human-readable either way. A bounded `JobInfo` may encode
small `Inline.data` bytes in a tagged `utf8` or `base64` form. The size bound is load-bearing: larger and live artifacts
remain handles, and unbounded bytes require `cowshed exec --session`, a `--background` job id, or an explicit artifact
read.

## Global flags

- `--json` — JSON envelope on stdout instead of bare values/tables. Available on every command.
- `--project <git-root>` — select an adopted repository explicitly. Default: discover the standalone Git root owning the
  current directory, then validate its cowshed repository binding. Exit 3 if neither resolves.
- `-q` / `--quiet` — suppress `cowshed:` progress lines on stderr; errors and `next:` hints still print.
- `--help` / `-h` — the command map, grouped by use (workspace, integration, grant, setup and repair, storage and cache,
  and last the commands tools and embedders call), or one command's full usage when a verb precedes it.
  `cowshed help [<command>]` is the same request. Help is an answer, not a diagnostic: it goes to stdout and exits 0,
  and `--help` anywhere in a command's own arguments answers instead of refusing the half-typed grammar it appears in.
  Past `--` the argument belongs to the child, so `cowshed exec raven -- cargo --help` runs cargo's help inside the
  workspace.

Usage lines are generated from the same option table the parser reads, so a flag a command accepts is a flag its usage
line and its `--help` page name, with one line saying what it does. A mistyped verb is corrected against the command
list: `cowshed gatway` refuses with `did you mean: gateway`.

Workspace names are `[a-z0-9][a-z0-9-]*`, unique per project. Commands taking `<name>` accept `main` wherever it makes
sense. `cowshed exec main -- ...` uses the same closed sandbox and explicit grants as every other workspace.

A host may adopt many repositories. Each repository binding owns one `main` and an independent namespace of workspace
names. cwd or `--project` selects the repository before a command interprets its workspace argument; `main` is therefore
repository-scoped, not host-global. `--repo-id` selects an explicit identity while adopting and repairs an adopted
identity with `cowshed mv main --repo-id`.

## Lifecycle

### `cowshed setup [--uninstall] [--force] [--downgrade] [--zfs-parent <pool|dataset>]`

Idempotent host repair, runnable from any directory and needing no repository: its subject is the machine. It creates an
absent store volume, remounts a detached or mis-mounted one at its canonical path, FileVault-encrypts an unencrypted
volume in place, stores its independent random passphrase in `/Library/Keychains/System.keychain` and verifies it reads
back before encrypting, stores the same passphrase under the volume UUID for macOS's own login-time volume discovery,
validates the volume marker, pins the boot mount in `/etc/fstab`, and installs the root-owned `dev.cowshed.storage`
system LaunchDaemon. That daemon runs a fixed `/bin/sh` script of the volume UUIDs and canonical paths
(`/Library/Application Support/dev.cowshed/mount-volumes.sh`); before login and without invoking the cowshed binary, it
reads each passphrase from System.keychain, runs `diskutil apfs unlockVolume -nomount`, then mounts the volume with
`-nobrowse` at its canonical path. It runs once per boot and launchd does not restart it: a refusal names its step and
script line in `/var/log/cowshed-storage.log`. fstab keeps `noauto` so Disk Arbitration does not race it. Setup never
recreates a volume: existing volumes are encrypted in place, and the only volume it ever deletes is a retired caches
volume, under `--retire-caches-volume` (below). On a healthy host it changes nothing and says so. Every storage error in
the CLI points here — a host with no volumes has no checkout to adopt.

The same transaction provisions the build-cache volume, `cowshed.build-cache`, which holds the one shared mbx store:
case-sensitive, in the store's container, mounted at `/private/var/folders/cowshed/shared/build-cache` under a `shared`
parent setup provisions with the workspace mount root (yours, group `nixbld`, 0750), and encrypted, pinned and
boot-mounted exactly as the store is. A volume already mounted there under another label is adopted by its UUID and
relabelled, never recreated. On its bare mountpoint only a `.DS_Store` is reclaimed: other host tools keep their own
trees on that volume, so any other entry masks it. Once it is provisioned, every workspace's `.cowshed/env` and every
job export its root as `COWSHED_BUILD_CACHE` (specs/cowshed/01a_apfs.md, "Dedicated build-cache volume").

Once the store is mounted, setup brings its layout current before anything else reads it. Only a directory that holds
`.cowshed-owner` is a project owner to every command, so a directory dropped into the store root costs nothing. A store
from before those markers (its volume marker at layout version 1) is refused by every command that enumerates projects,
naming the store and `cowshed setup`. Setup marks each store-root directory that holds a `<repo>/repository.json`, never
one that does not, says which it marked, and then records layout version 2 (specs/cowshed/01_storage.md, "Directory
layout").

Once storage repair succeeds, setup installs the build it runs from as the host's cowshed — the gateway daemon's binary
and the `cowshed` you type, as one artifact. The build is copied to a content-addressed file,
`~/Library/Application Support/dev.cowshed/bin/cowshed-<sha256>`; the stable name `cowshed` beside it becomes a link to
that copy; the gateway agent runs the stable name; and the first `cowshed` on your `PATH`, when it is a symbolic link —
what `bun link` of the package, `bun add --global` or a link made by hand leaves — is pointed at it too. An entry that
is a program rather than a link is reported with the `ln -sf` command that would point it there, and a `PATH` with no
`cowshed` gets the `ln -s` command. A gateway still running other bytes is restarted onto the installed copy. The daemon
and the `cowshed` you type are then the same bytes, and only an install changes them: a rebuild in a checkout changes
nothing on `PATH` until a setup runs from that build. The details are in
[gateway.md](gateway.md#start-at-login-launchd).

`cowshed setup` typed at a shell therefore runs the installed copy, and installs nothing new (it says so). To install
another build, run that build's own setup by its path: a release build's `dist/bin/<platform>/cowshed setup`. A
checkout's `packages/cowshed/bin/cowshed` runs its development build, and a debug build is never installed.

Release builds record the commit they were built from. One install runs at a time: setup holds the install slot,
`~/Library/Application Support/dev.cowshed/install.lock`, for its whole run, and a second `setup` or `gateway start`
waits for it, then judges its own build against whatever was installed meanwhile. Setup refuses to replace the installed
cowshed with a build that does not contain it: the build's commit must be on an adopted project's `main`, and that main
must show the build holding every installed commit, by ancestry or patch identity (an identity check, unlike
`cowshed rm`'s content one). The refusal names the binary, both builds and each commit the install would take off the
host; a build that records no commit is refused too. Setup repairs everything else, prints the reason and the remedy,
and exits non-zero with a `conflict`. An installed cowshed that records nothing — installed before builds recorded their
commit — never blocks an install; an installed record that cannot be read is an `integrity` refusal. `--downgrade`
installs the invoking build without judging it; it is refused with `--uninstall` and `--force`, which install nothing.

The commands that change a workspace or run work in one — `adopt`, `fork`, `mv`, `path`, `exec`, `grant`, `rm`,
`forget`, `attach`, `detach`, `resize`, `defrag`, `reseed`, `cache clear`, `rekey`, `gc`, `push`, `rebase`, `land` —
first ask the daemon whether it runs their build, before they open the project or change anything. A daemon of another
build refuses them up front (exit 4), naming both builds, with the remedy this verb provides:

```
$ cowshed rm raven
cowshed: the cowshed daemon is build X; this cowshed is build Y
next: run `cowshed setup` from the cowshed you mean to use: it installs that build as both the daemon and the `cowshed` on PATH
```

`ls`, `doctor`, `build-state`, `mount`, `setup`, `gateway`, `controller`, `credential`, `identity`, `skill`,
`disk-command`, `--version` and `--help` do not ask: `doctor` diagnoses the disagreement, and `setup` ends it. No daemon
answering is not a disagreement.

Setup provisions the one fixed session workspace mount root. It takes no mount-root option and `host.json` holds no
mount-root setting: the root is derived from the invoking user, `/private/var/folders/cowshed/<uid>/mnt` on macOS, where
`<uid>` is that user's numeric UID, and `~/.cowshed/mnt` on Linux. Sessions mount at `<mount-root>/<owner>/<repo>/<ws>`.
Setup creates the stable macOS prefix as root:wheel 0755 and its `<uid>` and `mnt` directories as the invoking user,
0700, through the existing single privileged approval. It creates what is missing, reports the path, and refuses a
symlink, a non-directory or a foreign owner rather than writing through it. The fixed physical path avoids Spotlight's
media-reference acquisition before indexing policy is considered; it is not a temporary `T` directory or a
daemon-restart workaround. See [APFS mount-root policy](../../../specs/cowshed/01a_apfs.md#stable-workspace-mount-root).

To reach workspaces through a path of your choosing, create a symlink at that path pointing to the canonical root, for
example `ln -s /private/var/folders/cowshed/$(id -u)/mnt ~/workspaces` (on Linux, point it at `~/.cowshed/mnt`). The
canonical root stays a real directory and is never replaced by a link to another location: the kernel-resolved physical
mount path is what Spotlight's mds admits, so mounting through an indexed directory would defeat the policy.

A `host.json` written by an earlier build can record a custom `mountRoot`. Reading it is refused, naming the file, the
recorded root and the required fixed root; the value is neither ignored nor rewritten, and nothing is attached at the
new path. There is no automatic live migration: no mount is moved, and no backing image has to move. At a maintenance
boundary, use the previous installed build to stop the workspace jobs and daemons and to detach every session and build
volume at the old root, resolve any busy holders (Spotlight included), and audit path-bearing detached metadata and
sandbox grants before reattaching. Only then remove the `mountRoot` key from `/private/cowshed/store/host.json`, keeping
its credential routes and mode 0600, and run the new build's ordinary `cowshed setup`. A `mountRoot` already equal to
the fixed root is harmless to read and is dropped the next time the configuration is saved.

After a repair, setup probes git identity for every adopted checkout: it runs `git config --list --show-origin` in the
checkout and in a throwaway repository under the mount root (`<mount-root>/<owner>/<repo>/`), then diffs the observed
origins. A config file included only in the checkout is reported on stderr, prefixed with its project, by name with the
`includeIf` condition that pulled it in, plus the remedy: add a pattern covering the canonical mount root, such as
`[includeIf "gitdir:/private/var/folders/cowshed/<uid>/mnt/"]` on macOS. Git identity rules must cover the canonical
mount path and not rely on a symlink alias: the probe and workspace jobs use canonical paths, so a pattern anchored only
at the preferred path is not reliable. A file the repository's own config includes by a relative path inside the
repository (`include.path = ../tooling/workspace.gitconfig`) travels with every clone and is not reported.
`cowshed doctor` reports the same finding for the current project. `fork` does not probe: the answer depends only on
your git configuration and the fixed mount root.

Anything that can escalate happens inside one authorization session, and **the exact intent for every volume is printed
before the dialog appears** — name, UUID, size, and where it is going. When the plan creates and deletes nothing, that
is stated outright, because the macOS dialog gives you no way to tell a mount from a reformat. A run with nothing to
escalate raises no prompt at all. `-q` drops the per-volume outcome rows, but never the pre-dialog disclosure: hiding
what you are about to authorize is not a thing `--quiet` may do.

The common repair — a store volume that already exists but has lost its boot pin:

```
$ cowshed setup
cowshed: setup will request administrator authorization once, for the actions below
cowshed: no volumes will be created or deleted; existing data is untouched
cowshed: cowshed.store exists (UUID 1D6F0E1A-…-AAAA, 1.0 TB) and will be mounted at /private/cowshed/store
cowshed: cowshed.store exists (UUID 1D6F0E1A-…-AAAA, 1.0 TB) and will be FileVault-encrypted in place; passphrase stored in System.keychain
cowshed: /etc/fstab will pin UUID 1D6F0E1A-…-AAAA at /private/cowshed/store so it mounts at every boot
cowshed: system LaunchDaemon dev.cowshed.storage and encrypted-volume discovery credentials will be converged; current service files remain unchanged
cowshed: cowshed.store (store): present but not mounted -> mounted
cowshed: pinned the boot mounts in /etc/fstab
cowshed: host storage is set up (one administrator authorization was used)
```

Sizes are decimal, as `diskutil` and the hardware state them, so the number matches what Disk Utility shows. Reclaimable
leftover files are listed by name rather than counted — "3 files will be deleted" is not something anyone can agree to.

Dismissing the authorization dialog is an answer, not a failure. Nothing is changed and the run exits **6**:

```
$ cowshed setup
cowshed: setup will request administrator authorization once, for the actions below
…
cowshed: administrator authorization was declined, so nothing on this host was changed
next: cowshed setup
```

A sequence that stops partway is reported action by action, and **never** as a success. Core hands the CLI the progress
it made alongside the failure that stopped it, so the run says which actions completed, which one failed and why, and
which were never reached — then exits with the failing action's own code:

```
$ cowshed setup
cowshed: setup will request administrator authorization once, for the actions below
cowshed: no volumes will be created or deleted; existing data is untouched
cowshed: cowshed.store exists (UUID …-A, 1.0 TB) and will be mounted at /private/cowshed/store
cowshed: cowshed.store exists (UUID …-A, 1.0 TB) and will be FileVault-encrypted in place; passphrase stored in System.keychain
cowshed: /etc/fstab will pin UUID …-A at /private/cowshed/store so it mounts at every boot
cowshed: system LaunchDaemon dev.cowshed.storage and encrypted-volume discovery credentials will be converged; current service files remain unchanged
cowshed: cowshed.store exists (UUID …-A, 1.0 TB) and will be mounted at /private/cowshed/store: done
cowshed: cowshed.store exists (UUID …-A, 1.0 TB) and will be FileVault-encrypted in place; passphrase stored in System.keychain: done
cowshed: /etc/fstab will pin UUID …-A at /private/cowshed/store so it mounts at every boot: FAILED — could not write /etc/fstab
cowshed: system LaunchDaemon dev.cowshed.storage and encrypted-volume discovery credentials will be converged; current service files remain unchanged: not attempted
cowshed: host storage is NOT set up: 2 actions done, 1 failed, 1 not attempted
cowshed: could not write /etc/fstab
next: cowshed doctor --json
```

Each outcome line repeats its intent sentence verbatim, so the line you authorized and the line reporting it are
recognisably the same action. A run that completes prints no outcome lines — they would only repeat the volume rows.
With `--json` a partial run answers `ok:false` with the failing action's error; the per-action evidence stays on stderr,
because the frozen envelope has no partial state and answering `ok:true` over a failure is the one thing it must not do.

A dialog dismissed _partway_ through says so, and pointedly does not claim nothing changed — earlier actions had already
succeeded. It still exits 6.

The stranded-user recovery, after a reboot left the store unmounted:

```
$ cowshed fork raven
cowshed: cowshed.store is not mounted at /private/cowshed/store
next: cowshed setup

$ cowshed setup
…
cowshed: cowshed.store (store): present but not mounted -> mounted
cowshed: /etc/fstab already pins the boot mounts
cowshed: host storage is set up

$ cowshed setup
cowshed: cowshed.store (store): mounted at its canonical path -> already-current
cowshed: /etc/fstab already pins the boot mounts
cowshed: everything already set up
```

A volume that exists **outside this host's container** — a `cowshed.store` on another disk — is reported as its own
state with its container, device, and current mount point named, and left exactly as it is. It is never reported as
missing and never re-created, because re-creating means `diskutil apfs deleteVolume`:

```
cowshed: cowshed.store (store): found outside this host's container (container disk4, device disk4s7, mounted at /Volumes/cowshed.store) -> reported
cowshed: data is safe on disk4s7; cowshed left it untouched
cowshed: host storage is partially set up: 1 volume lives outside this host's container and left untouched
```

`setup` installs **cowshed's pinned mbx** (specs/cowshed/14_nix.md, "mbx") on every run once storage is up and the
invoking build is the installed cowshed. It builds the flake the package ships at `nix/mbx` (mbx v1.30.0 as upstream has
it at 6caed39, plus compact predictions, scheduler admission, grant descriptors, short session roots, Cargo shim-chain
selection, selected default sysroots, Clippy member keys that stay the same under every installation of a toolchain,
precompiled-header dependencies listed under every Clang release, generated-source directories shared as `OUT_DIR` is
when `MBX_SHARE_ENV` names their variable, with a build script's declared dependency on such a variable keyed as the
build gave it and shared for every compilation it is set for, precompiled headers built under mbx recorded so their
users key by that build, each use of a store object or result recorded by mbx itself so eviction keeps what builds read
under `noatime`, host links through an unwrapped driver and an absolute unwrapped `-fuse-ld` linker cached while a Nix
shell's link variables are set, and a managed target a collection removed, placed again for a build that names its own
directory below `target/`, from `smoothbricks/mr-boxington` at the pinned revision, with mbx's own locked nixpkgs),
roots the result with a nix GC root at `~/Library/Application Support/dev.cowshed/nix/mbx`, and links `mbx` in cowshed's
`bin` beside the installed `cowshed` to the rooted executable: a link, never a copy, so its realpath is the pinned
build's store path. It then runs that mbx's own `mbx setup` to generate its Cargo shim and `mbx-target` sidecar into
`~/Library/Application Support/dev.cowshed/mbx-shim/`, beside `bin`. The link and the shim directory are all a Cargo
project needs for mbx: projects need not pin, provide or opt in to anything, and a project that still pins its own mbx
is built with the installed one. No agent, plist or socket is written for it:

```
cowshed: mbx: linked ~/Library/Application Support/dev.cowshed/bin/mbx to <store path>/bin/mbx
```

A host without `nix` on PATH is told so, keeps no mbx, and schedules Cargo without it, which is the specified non-mbx
path and not a failure. A build that fails, or a file there that is not cowshed's link (left as it is), fails the run
after every other row is printed. `setup --uninstall` removes the link and the root, never the store path, which is
nix's to collect.

A host an earlier release set up with sccache has its `dev.cowshed.sccache` LaunchAgent, the `dev.cowshed/nix/sccache`
GC root and `<store>/sccache.sock` removed by the next `setup`, one line for each that was there. sccache's own config
file and its cache directory are the user's and are left alone. `--retire-caches-volume` finishes retiring the
`cowshed.caches` volume that earlier releases kept the shared tool caches on (`specs/cowshed/03_caches.md`, "Retiring
the caches volume"). On a host that still has one, every `setup` first moves what it holds to its home in the host HOME
— each tool's cache to the tool's own default, the gateway's mirrors to `~/Library/Caches/dev.cowshed`, a repository's
cache to the `[caches] home` path its main declares — merging where both sides hold a cache. That needs no
authorization, and until the volume is deleted it stays mounted and pinned. After the storage rows, setup names every
cache it moved and every directory it could not place, with its size:

```
$ cowshed setup
…
cowshed: caches volume: cargo registry -> ~/.cargo/registry: 2.5 GB moved, 400.0 MB dropped as duplicates
cowshed: caches volume: nix fetcher cache -> ~/.cache/nix: 0 B moved, 14.0 GB dropped (the host's copy wins)
cowshed: caches volume: left /private/cowshed/caches/ttsc (42.0 MB) in place: no detector names it and no adopted project's main declares a [caches] home path named ttsc
cowshed: caches volume: cowshed setup --retire-caches-volume cannot run until each directory above is placed
```

A repository-placed HOME cache is declared in main's `.cowshed.toml` (`[caches] home`), and a directory the volume held
for one moves to the declared path whose final component is its name. Legacy `ttsc/` follows that rule like any other: a
main that declares `[caches] home = [".cache/ttsc"]` receives it, merged as a content-addressed cache; with no declared
path of that name, or several, it stays in place and the report says why. Setup also recognizes the historically nested
`nix/.bun/install/cache`, `nix/bun` and `nix/nix` trees: Bun's caches go to their own HOME defaults, and the mutable Nix
tree is preserved intact under `~/.cache/nix/cowshed-retired/nix-nix`, never overwritten or host-wins-dropped. These
retained bytes are named in the move report. Once only the marker is left, a plain `setup` names the attended step and
never escalates for it; the flag plans the deletion, the fstab rewrite and the mount-service rewrite into setup's one
authorization, and refuses — deleting nothing — while anything else is still on the volume:

```
$ cowshed setup
…
cowshed: caches volume: /private/cowshed/caches holds nothing but its marker; cowshed setup --retire-caches-volume deletes it
next: cowshed setup --retire-caches-volume

$ cowshed setup --retire-caches-volume
cowshed: setup will request administrator authorization once, for the actions below
cowshed: cowshed.caches (UUID 1D6F0E1A-…-BBBB) at /private/cowshed/caches holds nothing but its marker and will be deleted; its /etc/fstab pin and mount-service entry are rewritten without it
…
```

`cowshed doctor` reports `caches-volume` until the volume is gone, with the same next step.

`--uninstall` is the same transaction backwards, and narrower on purpose. It removes cowshed's **machine presence** —
the cowshed-tagged `/etc/fstab` pins, the `dev.cowshed.storage` system LaunchDaemon, the `cowshed.store` item in
`/Library/Keychains/System.keychain` (and a retired volume's `cowshed.caches` item, if one is still there) with their
UUID-keyed discovery items, the `dev.cowshed.gateway` LaunchAgent, the `cowshed` links on your `PATH` that name the
installed cowshed, the installed cowshed itself (its stable name, every stored copy and their build records), mbx's link
and nix GC root, and an earlier release's sccache agent and GC root if they are still there — and touches no volume, no
image, and no workspace. Nothing it removes holds data; everything it leaves does. It therefore refuses while the
volumes still hold workspaces, or while their occupancy cannot be established at all (an unmounted store looks empty to
every cheap check), until `--force` says the caller means it anyway. There is no interactive prompt — the refusal is the
prompt, and its hint is the completed command line:

```
$ cowshed setup --uninstall
cowshed: 5 workspaces still exist on this host's volumes across 2 adopted projects; uninstall removes no volume and no
image, so they would be left unmanaged
next: cowshed setup --uninstall --force
```

With `--json`, `setup` emits the frozen envelope carrying the per-volume report; `--uninstall` reports the fstab outcome
and every service artifact it touched, in the order it touched them (system daemon, then each System.keychain item it
removed, then the user agent, then the `cowshed` links on `PATH`, the installed cowshed and the GC roots). A teardown
that found nothing installed reports an empty `services` list rather than omitting the field:

```
$ cowshed setup --json
{"ok":true,"result":{"volumes":[{"name":"cowshed.store","role":"store","stateBefore":"absent","action":"created"}],"fstab":"pinned","authorized":true}}

$ cowshed setup --uninstall --force --json
{"ok":true,"result":{"fstab":"removed","services":[{"what":"dev.cowshed.storage system LaunchDaemon","outcome":"removed"},{"what":"cowshed.store System.keychain item","outcome":"removed"},{"what":"dev.cowshed.gateway agent","outcome":"removed"},{"what":"cowshed on PATH","outcome":"removed"},{"what":"installed cowshed binary","outcome":"removed"},{"what":"mbx beside the installed cowshed","outcome":"removed"},{"what":"mbx nix GC root","outcome":"removed"},{"what":"retired dev.cowshed.sccache agent","outcome":"already-absent"},{"what":"retired sccache nix GC root","outcome":"already-absent"},{"what":"retired sccache socket","outcome":"already-absent"}]}}
```

`outcome` is `removed` or `already-absent`; the stderr rendering of the same value reads `already absent`.

### `cowshed adopt`

Run once inside each existing checkout you want cowshed to manage. Adoption converts that repository into an
image-backed **main workspace** at the same path. A host may have any number of adopted repositories and therefore any
number of repository-scoped mains. Only adoption, and explicit re-adoption below, copies the source tree into a new
image.

After publication, adoption activates main's shell once through its canonical supervisor when .envrc is present,
including a project without Cargo. It requires the source's current activation record; a failure says main is already
adopted and names the shell failure, keeping it available for repair.

On macOS, `cowshed adopt` and `cowshed setup` are the only commands allowed to create native storage. The first adopt on
a machine may display one administrator authorization prompt from `diskutil` while cowshed creates and mounts the
space-sharing `cowshed.store` APFS volume. Once it is present and correctly mounted, later adopts only validate it and
do not prompt.

Every other command (`fork`, `ls`, `path`, `exec`, `rm`, `attach`, `detach`, and `doctor`) opens storage in
existing-only mode. If the store volume is absent or needs mounting, the command exits with `environment-missing`, lists
the required setup actions, and prints `next: cowshed setup`; it never creates a volume, repairs a mount, or requests
administrator authorization. Launchd agents and future background services use the same existing-only entrypoint, so a
background process can report missing setup but can never cause a macOS authorization prompt.

Storage guidance points at `cowshed setup`, never at adopting a directory: a host with no volumes has no checkout to
adopt, and `adopt` would ask for one.

Illustrative adoption output (paths, counts, and progress messages are examples, not literal CLI output):

```
$ cd <project-root> && cowshed adopt
cowshed: created dedicated volume cowshed.store (space-sharing, excluded from backup)
cowshed: creating image /private/cowshed/store/acme/widget/main.dmg (capacity 100g)
cowshed: copying 8,357,293 objects into the image (this is the one-time cost)
cowshed: verifying tree against source ... ok
cowshed: swapping <project-root> -> mountpoint (stub .envrc written beneath)
next: cowshed fork <ws>
<project-root>
```

`--filesystem <apfs|zfs|directory>` names what the project's workspaces are kept on. On macOS the default is `apfs`
(disk images) and `zfs` keeps the project on datasets of your cowshed ZFS root, beside your APFS projects in the same
store; on Linux the only value accepted is what the store already is. A value the host does not serve, or one that
differs from what an already adopted project has, is refused before anything changes (exit 2). Adoption never moves a
project between filesystems: `cowshed unadopt` it and adopt it again.

Re-adoption is an APFS store's verb: a sparse image keeps the space its files once used, and replacing main returns it.
A ZFS or plain-directory store frees space as files are deleted, so `--re-adopt` is refused there (exit 2, and `--json`
carries `unsupported: { substrate, operation: "reAdopt" }`).

Use `cowshed adopt <checkout> --re-adopt` to reclaim guest-freed space. Default adopt remains idempotent. Run
re-adoption from outside the checkout, after every source and build-volume holder has exited; it lists each holder's PID
and command and refuses, rather than killing a process or forcing an unmount. Once the unmount succeeds, a device
dissent is retried through the APFS detach grace without force. If the device still refuses, re-adoption reports that
refusal rather than claiming the volume is in use.

Re-adoption replaces main through the same staged copy, verification and checkout handoff as adopt. It copies the old
image's filesystem entries, not its free guest blocks, into a fresh sparse RAW image, and the copy includes all of
`.git` and the warm ignored build contents. Git configuration, hooks, lock files and worktree registrations are carried
as they are: nothing is normalized, pruned or deleted, and only cowshed's own marker and credentials are regenerated.
Each image's capacity is read from the kernel before the old image is detached, and the fresh image keeps that capacity;
the old file's apparent length is not used.

Without `--repo-id`, re-adoption binds the checkout's existing primary identity from the store instead of deriving one
from the remotes. The in-image marker must record this checkout as main's, the controller's Active RAW `main.dmg`
sidecar must record the same checkout and incarnation, a binding must own that repository, and no other project's RAW
main may claim the checkout; any disagreement refuses. With no main marker, or no RAW `main.dmg` for the repository it
names, the identity comes from the remotes as for a first adopt.

The build volume keeps its identity, owner record, built-at tree and creation time. Its warm contents are carried into a
sparse RAW image at the recorded capacity; an empty build volume is never substituted. Old-incarnation seeds are left
unchanged as retained evidence, and the new main gets one fresh RAW seed captured from the verified warm replacement.
The workspaces' links to main's checkout path are preserved.

Before publication, cowshed verifies tracked and untracked-not-ignored file checksums, the full Git state, `git fsck`,
and the build contents and identity, and checks host allocation with `du` and `st_blocks * 512`. Any mismatch refuses
publication and leaves the source available. Git is compared filter-free, so no external clean, smudge or process driver
runs. The verified replacement then mounts at the original checkout path.

If interrupted before the replacement mounts, retry the same `adopt <checkout> --re-adopt` from outside the checkout, or
run `cowshed mount main --repo-id <owner/repo>`. Both routes admit a checkout without Git only when the controller's
strict unfinished replacement record owns that exact repository and path. They finish the recorded incarnation; they do
not begin a second replacement or retained generation.

The old backing image and any existing `<checkout>.pre-cowshed` tree are never overwritten or deleted. cowshed reports
their paths and keeps them until you remove them after verification. An interrupted replacement resumes its recorded
transaction rather than starting another. Every input is RAW: an image recorded in any other format is refused, naming
its format and path, and never converted.

RAW images are sparse at creation: capacity is a cap, not a reservation, and nothing returns guest-freed space
automatically. In the RAW measurement, a deleted 1 GiB payload kept its host allocation after guest sync, image fsync,
clean unmount and detach. Space returns only after verification and explicit release of the retained old image and every
clone sharing its blocks. See 02_workspaces.md §Re-adoption and 01a_apfs.md, "Space reclamation".

Workspace environment lives in the image at `.cowshed/env` and is rewritten on token rotation. The repository `.envrc`
is a two-liner that sources that file. Cowshed does not authorize direnv or devenv trust databases. Reattach a detached
session workspace with `cowshed attach`.

### `cowshed mv main --repo-id <owner/repo>`

Change the adopted project's repository identity without changing its Git remotes or copying the checkout. Cowshed moves
the store namespace and the session mount namespace, rewrites the repository binding, and moves every workspace's
store-side detached sidecar onto the new identity. The target identity is validated with the same `owner/repo` grammar
as adoption.

The binding records the identity it leaves as a former one, and every later identity check asks whether the project owns
the identity it is shown rather than whether that identity is the current one. That is what keeps the stamps this
operation cannot reach valid: a detached session's in-image marker, a workspace's CA certificate subject, and artifact
records already appended. A detached workspace's marker is brought onto the current identity the next time it is
attached.

The operation refuses if any live adopted project already owns the target identity — as its current identity or as one
it recorded holding — if a session workspace is attached, or if main is detached. Uniqueness is scoped to live projects:
retirement deletes the binding, so a retired project's former identities are free again.

The identity transaction writes a store-root intent before its first mutation and marks it `mutating` only once the
project's volumes are unmounted. Reopening any project completes a started transaction from what is on disk rather than
from how far the record says it got, so a crash leaves a project that finishes renaming, never one that is half-renamed.
Two namespaces both present, or a malformed intent, are refused by name instead of guessed at.

`--repo-id` is an identity override, not a remote check. `origin` may already point at the renamed repository, may still
use the old path, or may be absent; cowshed does not inspect or rewrite it.

### `cowshed unadopt [--abandon] [--force] [--repo-id <owner/repo>]`

The reverse of `adopt`, for the whole project. It retires every session workspace, listed or never published, under the
containment gate `rm` applies, collects their images, then puts the pre-adoption checkout back and unbinds the project.
Run it from the checkout, or name the project with `--project`; it takes no workspace. A session whose changes main
holds, or the ref `cowshed push` wrote keeps, retires with no flag, however young; one holding work main lacks refuses
the unadopt, named. `--force` stops each session's own running jobs instead of waiting for them, and waives nothing
else. Plain `cowshed rm main` throws the warm main image away instead, and needs `--force`. An adoption that recorded
its intent and nothing else, interrupted before it wrote anything else, is discarded the same way: unadopt finds its
store by the identity adopt derives from the checkout's remotes, or the one `--repo-id <owner/repo>` names when it has
none (with remotes, `--repo-id` must match one, as for `adopt`), removes its store directory without opening it, and
refuses while an adopt still runs.

Before the swap, every `refs/cowshed/*` ref `push` wrote into main is fetched into the retained checkout and read back,
so the pushed branches outlive the project there; stderr says so. Unadopt refuses (exit 4) when main's head is in
neither the retained checkout nor a remote ref, because unadopting would drop commits made in main after adoption.

`cowshed unadopt --abandon` unadopts anyway. It bundles each session's work main lacks, as `rm --abandon` would, and
main's history beyond the retained head into the restored checkout's Git directory — `.git/cowshed/<ws>-<tip>.bundle`
and `.git/cowshed/abandoned-main-<tip>.bundle` for an ordinary checkout; the report names each path — and it deletes the
abandon bundles earlier `rm --abandon` runs left in `sessions/.trash`. `cowshed rm main --abandon` is a usage error that
names `unadopt --abandon`. Recover from the restored checkout:

```sh
git fetch .git/cowshed/abandoned-main-<tip>.bundle HEAD:refs/heads/recovered-main
```

Every step is idempotent: a refusal or an interruption is finished by running the same command again from the checkout.
A checkout with no remote is still found then: removing main records the checkout's path in the project store first. The
finishing run reports no abandoned work; a bundle the interrupted run reported stays where it said. A store another
process changed under the collection is refused as retryable (`retry.reason` is `gcPlanStale` in `--json`); run the same
command again.

Nothing on stdout. With `--json`, the result names every session removal with its report, the collection, the deleted
trash bundles and main's own report; an abandonment's `targetBranch` for main is the retained checkout's branch (`HEAD`
when it is detached).

### `cowshed fork [<src>] <ws> [--clean] [--ref <rev>] [--browse] [--slot <n>] [--register] [--git-worktree]`

Clones a live image from the selected repository and mints its own `cowshed/<ws>` branch, the only local branch the
workspace keeps: main's branches stay main's, reached through the `main` remote, which carries them as the fork captured
them, so `main`, `main/main` and `git merge-base HEAD main` resolve with no fetch. The source defaults to main and may
be any session. By default tracked edits, untracked files, dependencies and build state all carry warm. `--clean` resets
tracked edits and removes nonignored untracked paths; ignored build state stays.

```sh
cd ~/src/api
cowshed fork raven
```

From another cwd, select the same repository explicitly:

```sh
cowshed fork raven --project ~/src/api
```

Name a source to clone another workspace inside the selected repository:

```sh
cowshed fork raven raven-alt --project ~/src/api
```

Sources never cross repositories. Select another repository with cwd or `--project`. `--ref` implies clean and starts
the new branch at a revision the source holds. Linked sources first establish clone-owned Git before cleaning, never
changing the source index. `--browse` makes the volume visible in Finder; the default mount is nobrowse.

A symlink the source left pointing outside its tree, such as a `bun install` `link:` dependency, is rewritten in the new
workspace to the absolute path it named in the source: main or a session, whatever its depth. In-tree relative links
keep their bytes. A link whose target is missing from the source refuses the clone by name and rewrites nothing; repair
it in the source, then rerun the same `cowshed fork`. A refused fork leaves nothing behind — no clone, no journal entry,
no build volume — so the rerun clones the source as it is then. A `--git-worktree` fork, whose preparation reaches
main's repository, keeps its refused clone for the rerun to resume; since that clone holds its own copy of the link, run
`cowshed rm <dst>` before rerunning it.

`--slot <n>` binds the workspace to a build slot, so it mounts at that slot's stable path instead of one named after it
— see [`cowshed path --slot`](#cowshed-path---slot-n--build-slots-and-compiler-cache-reuse). A slot already held by
another workspace is a conflict (exit 4).

### `cowshed ls [--all]`

Bare `ls` remains scoped to the repository selected by cwd or `--project`. Its stdout is a space-aligned table:
workspace name, state, branch, mountpoint (empty when detached).

```
$ cowshed ls
main   mounted   main           <project-root>
raven  mounted   cowshed/raven  <mount-root>/<owner>/<repo>/raven
fox    detached  cowshed/fox
```

If that scoped list is empty, stderr reports how many other adopted projects exist and points to `cowshed ls --all`.
`--all` discovers every validated `<store>/<owner>/<repo>/repository.json` and derives every workspace from its image,
detached sidecar, and current kernel mount facts. It never opens project checkouts or reads Git remotes, so a missing
direct-mounted main is reported as detached instead of aborting the store-wide list. Plain output adds `repoId` as the
first column and keeps projects contiguous:

```
$ cowshed ls --all
acme/api  main   mounted  main           ~/src/api
acme/api  raven  mounted  cowshed/raven  <mount-root>/acme/api/raven
acme/web  main   mounted  main           ~/src/web
```

With `--json`, the result is grouped explicitly as
`[{"repoId":"acme/api","workspaces":[...]},{"repoId":"acme/web","workspaces":[...]}]`.

### `cowshed path <name>`

Bare mountpoint on stdout. Exit 3 if the workspace doesn't exist. A detached workspace is attached first, so the printed
path is always live; pass `--no-attach` to skip the remount and get the would-be path with a `cowshed:` note instead.

### `cowshed path --slot <n>` — build slots and compiler-cache reuse

A **build slot** is one stable mount path, occupied by one workspace at a time. `cowshed fork <ws> --slot 3` binds slot
3, and that workspace mounts at `<mount-root>/<owner>/<repo>/slot@3` instead of `.../<name>`. When it is removed or
renamed the slot is released, and the next workspace to take slot 3 mounts at exactly the same absolute path.

Path identity was once the entire feature, because the compiler cache keyed on absolute paths. It no longer does:

- Cargo derived `-C metadata` and `-C extra-filename` from a package id carrying the **absolute manifest directory**, so
  a local crate compiled at two paths was two different compilations. From cargo 1.97 both are path-independent for
  workspace members (measured: identical hashes for one workspace checked out at two paths).
- mbx, Cargo's cache on a host where `cowshed setup` installed it, keys a unit by its inputs rather than by the checkout
  it was built in, and stores it once in the shared store on the `cowshed.build-cache` volume.

So cross-path sharing is the default, and a slot is what is left for the cases those two do not reach: a unit whose
output still names its checkout (an `env!("CARGO_MANIFEST_DIR")` value compiled into it, a proc macro that reads the
manifest directory), and tooling that persists absolute paths across tenant generations.

`cowshed path --slot <n>` prints the tenant's mountpoint without you knowing which workspace holds the slot (exit 4 if
nobody does); `cowshed path <name>` prints the same path from the other direction. **Builds must run through the slot
path to benefit** — that is where a slot-bound workspace is mounted, so `cd $(cowshed path --slot 3)` and `cowshed exec`
both land there, but a build reached through some other route to the same files (a symlink you made, a `--manifest-path`
into one) is a different compilation.

In a Cargo project on a host where `cowshed setup` has installed mbx and provisioned its Cargo shim, every workspace
child cowshed launches — `cowshed exec` and every supervisor-run command alike — gets `MBX_CACHE_DIR` naming the shared
store, `MBX_TARGET_VIEWS=1`, `MBX_GC_AUTO=0` (the gateway sweeps the store, outside every job) and mbx's scheduler
settings, with the shim's directory leading its `PATH` so plain `cargo` is mbx's, and loses any `RUSTC_WRAPPER` or
`RUSTC_WORKSPACE_WRAPPER` a caller exported: no wrapper sits between Cargo and rustc. The project opts in to nothing,
and a project that pins its own mbx is built with the installed one, never refused or given a second store. A host
without the install, with a link that no longer resolves, or with a link and no shim directory yet, builds plain Cargo
into its build volume; `cowshed doctor` reports a broken link, and `cowshed setup` repairs it.

Cowshed sets no incremental mode, at any mount and for any command, `cowshed land --check` included: incremental
compilation is mbx's, and a land check builds the same units an interactive command builds.

`main` cannot take a slot — its mount is fixed by the project's checkout layout.

### `cowshed rm <name> [--force] [--abandon]`

Marks the workspace deleted and answers immediately; detach and image deletion run in the background, and the `cowshed`
process waits for them before it exits, so nothing is left for a later `gc`. Before answering, `rm` collects the build
volumes no checkout links any more — the workspace's own volume and seed among them, an unfinished clone's included —
and names any it has to keep and why.

An unfinished clone (a create or fork that never published its workspace) is removed the same way, by name. A refusal
leaves its image as `rm` found it: attached and mounted only if it already was.

cwd or `--project` selects the project as for any verb. Run from outside every project, `rm <name>` finds the workspace
the way `detach <name>` does — from the store, by its session name — and refuses with the projects named when more than
one holds it. The address is all that changes; the gate below is the same.

Removing a workspace destroys its image, and the image is where its commits live — so `rm` refuses (exit 4) unless every
commit is safe elsewhere: `main` already holds the workspace's work, or the ref `cowshed push` wrote for a branch keeps
it. A `HEAD` main contains is landed; otherwise every commit main lacks must be held by content or by patch identity.
Content: every file the workspace changed since its merge base with main already carries that change in main, beside
whatever main changed since. Patch identity: main holds a patch-equivalent commit (`git cherry`), even where main has
since edited the same lines. Work main took by squash, cherry-pick, a rewrite or a conflict-resolved pick is landed. A
`HEAD` main lacks also passes when the ref `cowshed push` wrote for its checked-out branch,
`refs/cowshed/<name>/heads/<branch>`, is that commit or a descendant of it: main's repository holds the commits then, so
a workspace pushed for review retires with no flag (`cowshed push <name>` keeps `cowshed/<name>`, a fork's one branch;
`--branch` names another). A `HEAD` committed past its ref, or detached, is not kept, and a dirty tree still refuses
first. So does a kept build-state directory, an entry of the workspace's `.cowshed/kept` that a refresh moved aside
intact rather than delete: retiring the image would delete it unseen, so `rm` names them, ten and a count of the rest,
and only `--abandon` retires the workspace with them. The refusal names main's tip, each file whose change main lacks
with why (`missing`, `conflict`, `added`, `deleted`, `changed`, `mode`, `unmergeable`; ten, then a count), the commits
held by neither proof with their subjects (ten, then a count), and points at `cowshed land <ws>`.

The project-open `cowshed: info: leaving … unfinished lifecycle operations …` line concerns other workspaces outside
this command's recovery scope. It explicitly says those operations do not block this command; `cowshed doctor` lists
them. A refusal is reported separately with its own `next:` hint and exit code. With `--json`, the refusal is
`error.message` and `error.hint` on stdout, never that informational stderr line.

The two overrides authorize different losses and neither substitutes for the other:

| Flag        | Overrides                                                                                                                                                                                                                          | Does **not** override                                                                                                                           |
| ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `--force`   | the workspace's own running jobs, and a workspace younger than ten minutes                                                                                                                                                         | uncommitted work; an in-progress merge; a kept build-state directory; the landed-content gate; a process cowshed does not run holding the mount |
| `--abandon` | the landed-content gate, uncommitted work, an in-progress merge and kept build-state directories: the first three go into the bundle, the work tree as one commit on HEAD; a kept directory is not bundled and goes with the image | a process cowshed does not run holding the mount; the age floor                                                                                 |

`--force` stops that workspace's running jobs (TERM, then KILL after the grace period) before detaching; without it,
removal lets the supervisor finish its active jobs. A leftover `.git/AUTO_MERGE` alone is not an in-progress operation
and does not require `--force`.

A dirty tree is a tracked change, or an untracked file that is not hidden, not ignored by main's current gitignore
rules, and not held by main's checkout with the same content at the same path: an untracked file left in main arrives in
every clone and is not the workspace's work. The refusal names the dirty paths, ten and a count of the rest. `--abandon`
commits them, through a private index, as one commit on top of `HEAD` (`refs/cowshed/uncommitted` in the bundle,
`abandoned.uncommitted` in the report); no image of the workspace is kept.

A clean workspace at main reads exactly like a landed one, so `rm` also refuses a workspace younger than ten minutes —
one whose owner may not have written in it yet — naming how long ago it was created. Remove it once it is ten minutes
old, or keep its work with `cowshed land <ws>`; `--force` removes it now. Under `--json` that refusal alone carries
`removal: {reason: "young", createdAt, removableAt}`, where `removableAt` is the first second the age no longer refuses
it (absent when the recorded creation cannot be read). `cowshed land` retiring the workspace it just landed is never
refused for its age.

`--abandon` has no short spelling, and it is the only way to delete unlanded commits. Before deleting, it writes a Git
bundle of `main..HEAD` beside the retired image in `sessions/.trash/<ws>-<tip>.bundle` and prints what it destroyed and
where it is kept. That bundle is the only copy: nothing is written into main's repository. The project's
`deletion-log.jsonl` records every retirement's head and branch tips with the bundle or target that keeps each, and who
retired the workspace: the `cowshed` process and its parent, each by pid and argv, and for a forced removal every guard
the force overrode:

```
$ cowshed rm raven
cowshed: info: leaving 4 unfinished lifecycle operations outside this command's recovery scope; these do not block this command; cowshed doctor lists each
cowshed: workspace raven head 9b2e77d… carries 9 commits changing 2 files whose change main does not hold (main is at 6f3a2c1…): src/gate.rs (conflict: main changed these lines too and lacks this change), docs/gate.md (added: main does not have it)
next: land the workspace: cowshed land raven

$ cowshed rm raven --abandon
cowshed: abandoned 9 commits at 9b2e77d… that main (at 6f3a2c1…) did not contain
cowshed: bundled to /private/cowshed/store/acme/api/sessions/.trash/raven-9b2e77d….bundle
next: cowshed gc   # free space from old images too
```

Recover abandoned work from the bundle:

```sh
git fetch /private/cowshed/store/acme/api/sessions/.trash/raven-<head>.bundle HEAD:recovered-raven
```

Bundle verification uses a temporary bare repository, and the bundle is staged beside its final name until it verifies.
Interrupting `rm --abandon` removes both before the command exits; a retry revalidates any bundle already published.

Bundles stay until `cowshed gc --abandoned`, but they are never out of sight: a plain `cowshed gc` says how many the
trash keeps and their bytes, `cowshed doctor` reports them as an `abandon-bundles` finding, and `cowshed ls --all` names
each project's after its table. `gc --abandoned` deletes them, and with them the only copy of their commits.

Plain `cowshed rm main` throws the warm main image away and needs `--force`; `cowshed unadopt` is the reverse of `adopt`
that puts the pre-adoption checkout back.

Nothing on stdout — `rm` has no answer to give. With `--json`, the result is `{}`, or
`{"abandoned":{"head":…,"targetBranch":"main","targetHead":…,"unlandedCommits":9,"bundle":…}}` after an abandonment.

### `cowshed forget <owner/repo> --abandon`

Retires a project registration cowshed can no longer open — the checkout was deleted, or the marker, lease or repository
record is corrupt — without needing any of them. The project is named only by `<owner/repo>`, so the command works from
any directory, accepts no `--project`, and never opens or remounts the project. Like `rm`, it first asks the daemon
whether it runs this build: the fence below is enforced only by a daemon that knows about it, and `cowshed setup` ends a
disagreement.

`--abandon` is required, and it is your authorization, not something cowshed works out. A missing checkout, marker or
lease, a dead PID, a path prefix or an age never retires a project, and nothing retires one automatically. Without the
flag the command exits 2 and the hint is the completed command line:

```
$ cowshed forget acme/widget
cowshed: forget retires acme/widget only with an explicit --abandon; a missing checkout, marker, pid or path prefix never authorizes it
next: cowshed forget acme/widget --abandon

$ cowshed forget acme/widget --abandon
cowshed: retiring acme/widget on your explicit --abandon: new opens are refused, running supervisors drained, each backing image detached without force, then its whole project tree preserved in an archive
/private/cowshed/store/.retired-projects/3f6c2b0e-9d41-4a7a-8e55-0c1d7b9a2e64
cowshed: retired acme/widget: 2 images detached; its whole project tree is preserved at /private/cowshed/store/.retired-projects/3f6c2b0e-9d41-4a7a-8e55-0c1d7b9a2e64
next: cowshed ls --all
```

The command records that authorization first, durably, outside the project tree, in `.retirements/<owner>/<repo>.json`
in the store; from then on nothing opens, heals or re-adopts the project. Then, in recorded phases — `fenced`,
`drained`, `detached`, `archived` — it asks every running supervisor of the project to drain and requires each one's
positive receipt, detaches each of the project's backing images **without force**, and renames the whole project tree
into `.retired-projects/<operation-id>` in the store. That tree holds the Git repositories inside the images, the grants
and the resource evidence, unchanged: nothing is deleted, rewritten or copied, and an archive that already exists is
never overwritten. The images stay in it, detached, so no disk space is freed. An archive is reserved host storage — no
cowshed command lists, heals or reclaims it. Only a released image already waiting in the project's `.deleting`
directories is freed there, by the gateway's cleanup at its next listing; it is no evidence.

Nothing is forced. A supervisor that has not finished draining, an owner that still holds the project, or a holder that
keeps an image busy — an open file, a working directory, a running job — refuses its step with exit 4 and leaves the
project fenced. Stop or wait for what holds it, then run the same command again: the retry resumes from the recorded
phase instead of starting over, and run after it finished it reports the archive that retirement made. A repository the
store never registered is refused as not found (exit 3). The gateway daemon finishes a recorded retirement the same way
at its next start, before it heals any project, so one interrupted by a crash or a reboot completes without being typed
again; it resumes only a record that already holds your `--abandon` and never writes one.

stdout is the archive path. With `--json` it is the ordinary envelope around `ProjectRetirementReport`, where `images`
counts the backing images the preserved tree carries, all of them detached:

```
$ cowshed forget acme/widget --abandon --json
{"ok":true,"result":{"repoId":"acme/widget","archive":"/private/cowshed/store/.retired-projects/3f6c2b0e-9d41-4a7a-8e55-0c1d7b9a2e64","images":2}}
```

## Daily work

### `cowshed exec <name> -- <cmd...>`

Runs a command inside the workspace's sandbox, cwd at the workspace root. In foreground raw mode, child stdout/stderr
pass through as opaque bytes and the child exit code passes through. With `--json`, stdout is instead the bounded final
control envelope; retrieve full bytes explicitly through job logs, attachment, or the typed artifact reader.

```
$ cowshed exec raven -- cargo build -p cowshed-core
   Compiling cowshed-core v0.1.0
...
$ echo $?
0
```

When a command fails _because of_ the sandbox and cowshed has authoritative evidence — the gateway logged the egress
denial, or the kernel sandbox telemetry (unified log, correlated by pid) names the blocked operation — cowshed reports
exit 6 with the diagnosis:

```
$ cowshed exec raven -- ./scripts/render-video.sh
cowshed: sandbox denied file-write <project-root>/renders
cowshed: workspace 'raven' starts closed; this path is outside its writable set
next: cowshed grant raven --write <project-root>/renders
$ echo $?
6
```

Without such evidence, the child's ordinary exit code passes through untouched — cowshed never guesses a denial from
output text. Failures of the exec wrapper itself use exit codes 100–106.

### `cowshed hold --control-fd <n> --state-fd <m> -- <cmd...>`

Runs a command held: as the leader of a new session and process group that cowshed stays outside of, unreaped until it
is released, so its pid names it alone and its group id its group alone, and a signal sent through cowshed reaches that
group or nothing. It is the caller's command byte for byte (argv, environment, working directory, standard streams and
every inherited descriptor but `n` and `m`). Requests go in on `n`, one per line: `signal <SIG>` (for example
`signal KILL`) and `release`. A release is explicit: the end of `n` before one ends the group (SIGTERM, the grace,
SIGKILL), so a caller that dies leaves nothing behind; after a `release` it changes nothing. Events come out on `m`, one
JSON `HoldEvent` per line: `started` (with the kernel's names of the leader's stdout and stderr, as `lsof -F di` prints
them), `exited` (observed without reaping), `signalled` or `notSignalled`, `failed` (no command ran) and `commandFailed`
(cowshed failed once the leader ran, and ended its group). Once released and reaped, cowshed exits with the leader's
status (128 + the signal for a signal); its own failures use the wrapper codes 100–106. A watchdog ends a step with
`signal KILL` on `n` and never signals a pid itself. See 11_shell.md "Held leaders: `cowshed hold`".

```
$ cowshed hold --control-fd 3 --state-fd 4 -- make check 3<control.fifo 4>state.log
```

### `cowshed fd-holders [--device <0x…>]… [--inode <n>]…`

Names every process with a descriptor on one of the kernel objects named, each spelled as `started.output` and
`lsof -F di` spell it: `--device` a Darwin pipe end or socket (`0x` and lowercase hexadecimal), `--inode` a file, and on
Linux a pipe or socket too. It prints one JSON `FdHolders` object: `holders`, each with its `pid`, `uniqueId` (the
kernel's identity of its life, read before and after its descriptors), `command`, `descriptors` and `matches`; and
`uninspected`, the count of processes whose descriptors the kernel withheld from this user, which are never reported as
holding none. A watchdog asks it who still holds a held step's output once the leader exited. See 02_workspaces.md
"Descriptor holders: `cowshed fd-holders`".

```
$ cowshed fd-holders --device 0x1c8cfdee8d6f6f3
{"holders":[{"pid":4242,"uniqueId":"81723","command":"sleep 600","descriptors":[1],"matches":[{"kind":"device","device":"0x1c8cfdee8d6f6f3"}]}],"uninspected":212}
```

### Dev servers inside workspaces

On macOS, each workspace owns a **port block** — 64 ports when the workspace is created — and the gateway data plane
sits on the base port, with base+1 through base+size-1 as workspace service ports: 63 of them in a new block. A
sandboxed process can connect only to its own block, so a service set that needs more ports asks for them with
[`cowshed grant <name> --ports <N>`](#sandbox-grants). Linux allocates no port block: every workspace instead gets
private loopback in its own network namespace, so fixed service ports do not collide with siblings. Ordinary package
tools still use `http://127.0.0.1:7644/…`: exactly one controller-owned, non-signalable connector in that namespace
binds that address and forwards bytes only to the workspace's mounted `/run/cowshed/gateway.sock`. It holds no policy or
credentials and is not a general TCP/Unix-socket forwarder; the socket inode, namespace, and opaque token retain the
authority boundary. Detach drains and kills it. Tools must use cowshed's platform-specific configuration rather than
assuming host-wide loopback.

On macOS, `.cowshed/env` and every job's environment carry `COWSHED_PORT_BASE` and `COWSHED_PORT_BLOCK_SIZE`: the block
is `base … base+size-1`. Its size is 64 for a new workspace, may be larger after a `--ports` grant, and older workspaces
may hold 16-port blocks, so read it rather than assume it. devenv offsets can derive from the block. Linux configuration
contains no block or sentinel values.

A listener that asks for port 0 binds outside the block, where nothing in the workspace can reach it. Every job's Node
and Bun therefore load cowshed's port-0 preload through `NODE_OPTIONS` and `BUN_OPTIONS`, appended after any options you
pass: a port-0 `listen`, `Bun.serve` or `Bun.listen` gets a free port of the block instead, and so does a child they
spawn with `--inspect=127.0.0.1:0`. Other runtimes, and an inspector a shell script starts on port 0, still need a block
port, or a [`--loopback-any` grant](#sandbox-grants) for the workspace.

Once a supervisor serves the workspace, `.cowshed/env` also exports `TMPDIR` as the workspace's own scratch directory in
the project store: the same one every sandboxed job receives. A host shell that sources it runs with the temp directory
a land gate runs with, never the machine's shared one, whose size every concurrent gate grows.

It also exports `COWSHED_RUNTIME_LINK`, the short `/tmp/cs-<digest>` link through which jobs reach the workspace's
runtime directory, named after the workspace's mount. A host shell takes Nx's socket directory below it, by the same
literal path as the workspace's jobs, so both reach one Nx daemon.

For a Cargo project it also exports `CARGO_UNSTABLE_MTIME_ON_USE=true`, and every job of the project gets the same value
whatever its caller sets: Cargo then stamps the fingerprint hash file of each unit a build uses, which is how Cargo
output retention knows a unit is still in use. It changes no unit hash or freshness verdict, and stable Cargo ignores
it.

```
$ cowshed exec raven -- sh -c 'echo $((COWSHED_PORT_BASE + 1))'
40961
$ cowshed exec raven -- sh -c 'exec bun run dev --port $((COWSHED_PORT_BASE + 1))'
                            # open http://localhost:40961 in your browser
```

### Background work

A foreground `cowshed exec` shows the command's output as it is written, waits for the command however long it runs, and
exits with the command's status. `--timeout <dur>` stops waiting after that long: a command still running keeps running
under the workspace supervisor, and `cowshed exec` exits 103 with an error naming its job, because it has no output or
status of the command's to give. A command that finishes just as the timeout fires is waited for; `cowshed exec` prints
the rest of its output and exits with its code. `--background` prints the numeric job id and returns at once, exit 0,
naming on stderr how to reach the job; a background job that waits for host memory pressure to ease reads `queued` until
it starts. No CLI verb reattaches to a job; the cowshed API does (`worker("<ws>").job(<id>)` waits for it, reads its
logs or kills it — see [integrations.md](integrations.md)). `cowshed exec` accepts `--session <name>` for a named
session whose cwd and variables carry across calls; opening a name the workspace already holds rejoins that session and
never closes it.

Commands under the workspace `.envrc` run in a warm shell: the supervisor activates the `.envrc` once and starts each
command from that activated environment, so only the first command after the workspace shell's inputs change pays for
direnv/devenv evaluation. Those inputs are exactly what direnv itself watches — the `.envrc`, `devenv.nix`,
`devenv.lock`, anything named with `watch_file` or `watch_dir`. Change one's bytes and the next command re-activates,
showing direnv's output on its stderr; rewriting a file with the same bytes (a checkout, a stash) re-activates nothing.
A fresh fork does not evaluate at all when its inputs are byte-for-byte its origin's: it inherits the origin's shell,
moved to the fork's own paths, and reads only its own `.cowshed/env` and `.envrc-local`. Whenever a fork evaluates, its
first command says why on stderr (`cowshed: evaluating the workspace shell: …`). Every other command starts warm with
only its own output. A `cd` or `export` inside one command never reaches the next. The warm shells belong to the
workspace supervisor, a process the cowshed daemon (`cowshed gateway`) starts on the first command a workspace gets and
keeps: every later `cowshed exec`, from any terminal or tool, runs in the same warm shells, and a job keeps running and
capturing after the `cowshed` that started it exits. The supervisor retires after 30 minutes with no named session, no
running job and, in a workspace, no Nx daemon (its Nx daemon stops five minutes after the workspace was last in use: no
job or session, and no Nx run holding the task database), and `cowshed detach`/`cowshed rm` retire it at once; the next
command starts another, which activates once. A `cowshed grant` or `revoke` takes effect for the very next command,
which gets a shell activated under the new grants; jobs already running keep the access they started with.

Interrupting `cowshed` itself — Ctrl-C, a closed terminal, SIGTERM — while it still runs a command ends that command and
every job it started and still runs: SIGTERM, then SIGKILL after a short grace. `cowshed` then dies by the same signal,
so a loop around it stops too. A job that already went to the background when the invocation returned is untouched, and
a signal the process inherited as ignored (`nohup`, a background job of a script) stays ignored.

Every job has separate stdout/stderr `StreamInfo { storage, bytes, sha256, summary }` handles. `storage` is
`Captured { artifact }` or `Redirect { source, artifact }`; `artifact` is `Inline { data: BinaryData }` or
`File { path: WorkspacePath }`. Small terminal streams remain inline and protected files spill lazily, so consumers must
not assume every short job creates `out` and `err` files.

```sh
$ cowshed exec raven --background -- bun run build:everything
42
$ cowshed exec raven --session build -- bun run build:everything
```

Control/status JSON is bounded; it may carry tagged bytes only for a small inline artifact. Supervisor-captured streams
and artifact reads resolve the canonical artifact independently of whether it is inline or spilled and preserve
arbitrary binary output without UTF-8 assumptions or response-size growth.

### `cowshed attach [ws] [--all]`

Mount detached session workspaces and print their mount path(s). `<ws>` attaches one session workspace. With no name, a
cwd inside a project checkout or session attaches that project's detached session workspaces. `--all` attaches every
detached session workspace store-wide. Mains are always mounted and are never attach targets.

Workspace environment lives in the image as `.cowshed/env`, rewritten on token rotation and sourced by the repository
`.envrc` two-liner. Sandboxed `cowshed exec` processes receive the cowshed-owned exports directly. Wiring is carried by
**files, not a CLI env printer**.

### `cowshed detach [ws] [--all]`

Unmount session workspace(s) and stop their supervisors without destroying anything. Detached workspaces cost one closed
file. `attach` and `path` bring them back. `<ws>` detaches one session, resolved from the store
(`<owner>/<repo>/sessions/<ws>.image` plus the image sidecar / marker identity) so it does not require cwd or git
discovery. `--project` still selects the project. `--all` detaches every attached session workspace store-wide. Mains
are always mounted and are never detach targets.

The all-session forms continue after one workspace or project cannot mount or unmount, naming the skipped target on
stderr; successful changes to other workspaces remain effective.

### `cowshed mount main --repo-id <owner/repo>`

Mount main for the named project and print its mount path. Resolution reads store records — the repository binding and
the checkout-path record — rather than a live git checkout, so it works from an empty stub directory left by a broken
workspace and never requires cwd or git discovery. The mount uses the gateway-canonical flags; a volume mounted with
other flags is remounted rather than refused. During an unfinished re-adoption, its strict recorded repository and
checkout authorize recovery before the normal mount. A checkout-path record alone never authorizes mounting an arbitrary
empty directory.

### `cowshed resize <name|main> <size>`

Grow one workspace's capacity. Sizes are `100g`, `200g`, `1t` — binary units, at least a mebibyte, and a whole number of
the 4 KiB blocks the image tools resize in.

What the capacity is depends on what the store keeps a workspace as:

| Store                   | Capacity                                                  | `resize`                                                                                                   |
| ----------------------- | --------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| APFS (macOS)            | the sparse image's size                                   | detaches the workspace, grows the image, mounts it again                                                   |
| ZFS (Linux)             | the dataset's `refquota`                                  | raises the `refquota` in place; the workspace stays mounted                                                |
| plain directory (Linux) | none: it grows within the filesystem that holds the store | refused (exit 2; `--json` carries `unsupported: { substrate: "directory", operation: "resizeWorkspace" }`) |

`--build` grows the workspace's build volume and its seed the same way.

```
$ cowshed resize raven 200g
200g
cowshed: workspace raven grew from 100g to 200g
```

Resize only ever grows: a size that does not exceed what the image already holds is refused, with the current capacity
named, before anything is touched. A mounted workspace is detached, grown, and put back on its mount; a workspace whose
volume is busy refuses the resize rather than being torn out from under running work.

Capacity itself is chosen once, at `cowshed adopt --capacity <size>` (default `100g`), because that is the only verb
that mints an image — `fork` clones main's and inherits its capacity, so `resize` is how a clone gets a bigger one. A
ZFS store sets it as main's `refquota`, which each clone keeps; a plain-directory store reads the flag and caps nothing.

### `cowshed defrag <name|main>`

Rewrite one workspace's image so its data is contiguous again, and print the extent count it ends with.

```
$ cowshed defrag main
6
cowshed: workspace main rewritten contiguously: 2110000 extents -> 6, 239059476480 bytes copied
```

`fork` clones an image in milliseconds because the clone shares the source's extent map, but the first write to the
clone, its mount, copies that map, so its cost grows with the source's extents. An image gains extents whenever it is
rewritten while clones share its blocks: a dependency reinstall or a build in main, not work in its sheds. A fork whose
source-image clone spends more than 4 s attaching and mounting warns, naming the measured time, how to find the paths
main rewrote and this verb, and proceeds
([troubleshooting](troubleshooting.md#a-fork-warns-that-cloning-mains-source-image-took-over-4-s)). `cowshed doctor`
lists each image's extent count as `main-extents`, `source-extents`, `build-source-extents` and `build-seed-extents`,
for the record; it never warns on a count.

The workspace leaves the kernel exactly as it does for `resize`: a volume with a file open or a job running refuses
before the image is touched, so run it while the checkout is idle. The data is then copied with plain reads and writes
(never a clone, which would share the old extent map) into `<image>.defrag` beside the image, flushed, renamed over the
image, verified by attaching it, and mounted again if it was mounted. A copy that fails leaves the image untouched and
the workspace back on its mount.

The copy needs as much free space on the store volume as the image has allocated, checked before anything is detached,
and it keeps that space: clones taken earlier still share the old blocks, so the space comes back only as they are
removed. Main fragments again as it is rewritten while new clones share it; stop the rewrites first, or the warning
returns.

`defrag` exists only where a workspace is an image file. A ZFS dataset and a plain directory have no extent map of their
own to rewrite, so a Linux store refuses the verb before anything is stopped (exit 2; `--json` carries
`unsupported: { substrate, operation: "defragmentWorkspace" }`).

### `cowshed reseed <name>`

Replace a workspace's build volume, and nothing else, with what a fork of its target would be given now: a clone of the
target's latest seed. The target is the recorded fork parent (main for an ordinary shed, its lane base for a unit of a
lane). If the recorded non-main parent no longer exists, reseed uses main and says why; a detached or unpublished parent
does not qualify. This does not change where the workspace lands. Its source image, branch, HEAD, index, uncommitted and
untracked files and grants stay as they are.

```
$ cowshed reseed raven
reseeded raven from main's 7c0e…: build volume 3f1a… (64424509440 bytes allocated) -> 9b2d…
```

Reach for it when a shed's build volume is fragmented (its mount takes minutes) or its build state is stale anyway:
`defrag` copies both images, and removing the shed to fork it again means carrying its work over by hand. The old volume
and the shed's old seed are released as a removal releases them; on a host with installed mbx and a build-cache volume,
`reseed` also cleans the shed's managed targets and learned incremental state (`mbx clean --under`) while keeping shared
store objects and cache claims. The bytes printed are the old image's allocation, shared with its clones, so not all of
it comes back.

It refuses, naming the holder and changing nothing, while a land, removal, fork or other lifecycle operation holds the
shed, a job or land holds its build volume, a process other than the shed's own Nx daemon has a task database open, a
Cargo build runs, or anything has a file open on the volume. The shed's Nx daemon is stopped and starts again on its
next request; nothing of the target is stopped. In a project without mbx the shed's tracked files and declared Nx
outputs take the target checkout's modification times where their bytes are equal and the time of the reseed where they
differ, so Cargo rebuilds every unit the seed built from other bytes; no byte changes. Main has no target and is
refused; `cowshed defrag main` rewrites it.

### `cowshed cache clear [<name|main>]`

Delete both Nx caches cowshed keeps: the workspace's own Nx state on its build volume — every entry in `.nx/cache` and
`.nx/workspace-data`, the cached outputs together with the task database that indexes them — and the project's
accepted-task store the gateway serves to every workspace of the project. With no name it clears the workspace you are
in.

```
cowshed cache clear raven
cowshed cache clear main --json
```

Do not use `nx reset` for this. In a cowshed checkout `.nx/cache` and `.nx/workspace-data` are links into the build
volume; `nx reset` removes the links and leaves every entry on the volume, where the next refresh links them back.

Run while idle. The workspace is refused while a job or land holds its build volume, another lifecycle operation holds
it, or a process other than its Nx daemon has the task database open; the store is refused while any of the project's Nx
requests is in flight or queued, or a land is publishing. Each refusal names what is running and clears nothing of that
cache. Only the checkout's Nx daemon and the project's Nx backend are stopped, and both restart on their next request.
The workspace is cleared first: when the store then refuses, the message says the workspace was cleared, and running the
command again once the named work ends clears the store. Seeds are not cleared, so a fork from a seed captured earlier
still carries its entries until the next land refreshes it
([16 Build volumes](../../../specs/cowshed/16_build_volumes.md#clearing-a-checkouts-nx-state)).

Bare stdout is one line per cache with its entry count; `--json` returns
`CacheClearReport { workspace: { workspace, volume, cacheEntries, workspaceDataEntries }, store: { repoId, entries } }`.

### `cowshed rekey <name|main>`

Rebuild one keyless workspace's CA identity and print its name. The quarantined grants sidecar is republished beside the
still-in-place image with the revision bumped by one; fresh credentials are minted into the live mount, so the workspace
must be mounted (a degraded mount is enough — the mount proof needs no CA). The quarantine entry is consumed when the
rotation completes. When the sidecar never left, the revision is preserved. Rotation invalidates in-flight job
certificates: they were signed by the lost CA generation.

```
$ cowshed rekey raven
raven
cowshed: workspace raven rekeyed at revision 8; quarantine entry <project>/quarantine/raven-1756944000 consumed
next: cowshed attach raven
```

## Sandbox grants

### `cowshed grant <name> [--read <path...>] [--write <path...>] [--deny-write <relative-path...>] [--deny <relative-path...>] [--egress <host>] [--opaque] [--ports <N>] [--loopback-any]`

Workspaces start **closed**: write access to their own volume, the shared caches of the tools their project uses (at
each tool's own default in the host HOME), and temp; read access to the toolchains and system; egress to the localhost
gateway only. Widen filesystem and network access per workspace:

```
$ cowshed grant raven --read <project-root>/reference-corpus
$ cowshed grant raven --write <project-root>/shared-assets
cowshed: grants for raven now: 1 read, 1 write, 0 denied writes, 0 egress
cowshed: grants apply from the next exec or shell
next: cowshed exec raven -- <retry your command>
```

- `--read` and `--write` are repeatable and each occurrence accepts one or more paths. Paths must be absolute; cowshed
  normalizes, deduplicates, and sorts them before persistence.
- A grant that contains or falls beneath the workspace mount, another cowshed mount, controller state, the project
  policy root, or a credential-bearing hard-deny is rejected before the grants file changes.
- Grants are recorded in `<image>.grants.json`, **outside the volume** — a sandboxed process cannot edit its own grants.
- A path is recorded under its resolved spelling; `grant` says so when that differs from what was typed. A symlink
  planted beside the workspace mount so `../<name>` resolves (`<mount-root>/<owner>/<repo>/<name>` pointing at a sibling
  repository) sits inside the mount-root deny, and the profile carves the link back as a readable literal exactly when
  its target is granted — grant the target, and the workspace reaches it through the link.
- Filesystem grants take effect at the next `exec`: Seatbelt profiles are fixed at process launch, and every launch
  carries the current persisted grant snapshot.
- `--deny-write` protects a path relative to the workspace root and everything below it. The final Seatbelt rule
  overrides the workspace's broad write allow; link creation and parent renames cannot bypass it.
  `cowshed grant --project-wide --deny-write .git/hooks .git/config` puts the same restriction on main and every current
  and future workspace. Workspace grants cannot remove a project deny. Set this from the trusted host, not an
  in-workspace job.
- `--deny` hides a path relative to the workspace root and everything below it: reads and writes there fail with EPERM,
  with the same link and rename protection as `--deny-write`. `--project-wide --deny .runtime` applies it to main and
  every workspace. Main's `.cowshed.toml` can declare it durably as `[sandbox] deny = [".runtime"]`; cowshed reads that
  section only from main's checkout, never from a workspace's copy.
- `--egress <host>` is repeatable: `cowshed grant raven --egress api.example.com --egress registry.example.com`. The
  [grant-file contract](../../../specs/cowshed/04_sandbox.md#grant-file-imagegrantsjson) owns the egress host grammar
  and port attributes. For credentials, see [`cowshed credential`](#cowshed-credential-addlsstatusrm).
- `--opaque` grants the invocation's `--egress` hosts as opaque tunnels instead: the gateway forwards encrypted bytes
  with host-only audit and no injection, and the client verifies the real certificate. It is for clients that cannot
  trust the workspace CA — certificate-pinning clients, and Go on macOS
  (`cowshed grant --project-wide --egress proxy.golang.org --egress sum.golang.org --opaque`). A host holds one rule, so
  granting it again restates its mode: `--egress <host>` alone turns it back to intercepted.
- Egress grants apply immediately: the gateway reads the current policy per request, with no re-exec.
- `--ports <N>` (macOS) grows the workspace's port block to hold at least N service ports, not counting the gateway port
  at its base. Blocks are power-of-two sized and aligned, so the block becomes the smallest one with N+1 ports:
  `cowshed grant raven --ports 80` turns the initial 64-port block (63 service ports) into a 128-port block (127). The
  count is a minimum and a block never shrinks: a count the block already holds, on its own, leaves the block, the grant
  revision, and the workspace's supervisor as they are, and `--ports 0`, a malformed count, and `--project-wide --ports`
  are usage errors.
  - cowshed prefers a larger block that contains the current one: it grows in place, keeping the base when that base is
    aligned to the larger size. When no free containing block exists, the workspace moves to a free larger block and
    keeps the block it moved from reserved to itself: a background process left behind by a finished job may still hold
    old-block ports, so no other workspace is handed them, and new jobs may still connect to them. The grant set lists
    such blocks as `retainedPortBlocks` (`--json`); they appear only after such a move, and no grant request can add
    one. A later growth whose block contains a retained block drops that entry without releasing any port; other
    retained blocks stay until the workspace is removed, when they are released like any retired block. The gateway
    endpoint and the advertised `COWSHED_PORT_BASE`/`COWSHED_PORT_BLOCK_SIZE` come from the current `portBlock` alone.
  - Growth, whether or not the base moves, needs an idle workspace: while any of its jobs is running the grant is
    refused at once, never queued or waited out. Stop those jobs, grant, then start them again — or better, grant ports
    before launching the services that need them.
  - The next exec starts a fresh supervisor under the new block: its jobs get the new
    `COWSHED_PORT_BASE`/`COWSHED_PORT_BLOCK_SIZE` and a Seatbelt profile that allows the new block and any retained
    ones.
  - Ports are a host resource, not a per-workspace quota: host workspaces allocate from the host partition of the macOS
    validation range. Fixture stores allocate from a reserved fixture partition of that range; the host never assigns
    there. The partition bounds are defined once in code. Initial allocation, growth, and explicit slot assignment stay
    inside the store's partition; persisted blocks validate against the full validation range. A workspace keeps its
    current and retained blocks until it is removed, detached or not. A block that cannot be placed because the
    partition has no free aligned block that large is refused rather than waited for.
  - Linux refuses `--ports`: each workspace's private network namespace already gives it every loopback port.

  ```
  $ cowshed grant raven --ports 80
  cowshed: grants for raven now: 0 read, 0 write, 0 denied writes, 0 egress
  cowshed: port block for raven now: COWSHED_PORT_BASE=40960 COWSHED_PORT_BLOCK_SIZE=128 (127 service ports)
  cowshed: grants apply from the next exec or shell
  next: cowshed exec raven -- <retry your command>
  ```

- `--loopback-any` (macOS) lets every job of the workspace connect to any loopback port, not only its own port blocks:
  the control plane's and every sibling workspace's ports included. It is the escape for a tool that listens on a port
  it picks itself where cowshed's Node and Bun preload cannot move it (another runtime, or an inspector a shell script
  starts on port 0). The grant prints a warning naming that reach, is listed as a `loopback` row, changes the grant
  revision like a filesystem grant (the next exec runs under a profile that admits every loopback port), and is
  withdrawn with `cowshed revoke <name> --loopback-any`. `--project-wide --loopback-any` is a usage error, and Linux
  refuses it: each workspace's private network namespace already reaches every loopback port.

- `cowshed grant <name>` with no flags prints the current grant set (TSV; `--json` for the envelope):

```
$ cowshed grant raven
read	<project-root>/reference-corpus
write	<project-root>/shared-assets
egress	registry.internal.example	443,80	intercept
loopback	any
```

### `cowshed revoke <name> …` / `cowshed revoke --project-wide …`

```sh
cowshed revoke raven --egress api.example.com
cowshed revoke raven --loopback-any
cowshed revoke raven --all
cowshed revoke --project-wide --egress api.example.com
```

To repair an invalid recorded key, use the host controller:

```sh
cowshed grant raven
cowshed revoke raven --egress api.example.com:443
cowshed grant raven --egress api.example.com
cowshed exec raven -- <retry your command>
```

For a project-standing key, use `--project-wide` in place of `raven`. The
[widening and narrowing contract](../../../specs/cowshed/04_sandbox.md#widening-and-narrowing) owns revoke selectors,
revision handling, recovery, and propagation.

## Authority boundaries

Project lookup is discovery-only. Workspace inspection may safely attach. A worker capability controls one workspace's
exec, shell, jobs, push, and grant reads. Only a trusted coordinator may grant/revoke, destroy/rebase/land, run gc, or
mirror repositories. The persistent per-workspace supervisor socket is permission- and peer-checked, supports concurrent
clients and reconnect, and is never unlinked merely because one client disconnects.

Protected in-volume Arrow records, inline bytes, and spill files are captured-content authority within their origin
incarnation snapshot. The image's marker carries the incarnation and its lineage, which is what authorizes records an
ancestor wrote into a cloned image; the controller's audit records (telemetry, never read for a decision) carry job
existence, lifecycle, order, lineage, terminal state, byte counts, hashes, and batch digest without payload or path.
Every shell/session/descendant is restricted from writing `.cowshed/job/**` before repository-controlled startup. A
frame from outside the workspace's lineage, or content that fails its own digests, is a typed integrity failure.

MCP coordinator authority is delivered only through an inherited FD/socketpair, never stderr, argv, environment, or a
workspace file. Worker descriptors are 256-bit, one-use, expire after 30 seconds, are atomically consumed, restart-
invalidated, and bound to the intended peer/socket/workspace. Authorization uses its own RPC error and is not a sandbox
denial.

## Git

Workspace git fetches from the `main` remote (main's repository, a mounted path), from the local clone an adopted
repository's URLs are rewritten to, and over HTTPS from a host the workspace holds an intercepted egress grant for —
fetch only: the gateway admits `git-upload-pack` and refuses `git-receive-pack`. No credentials or credential helpers
exist inside a workspace; pushing to real remotes (origin, GitHub) is coordinator work, done host-side with your normal
git setup.

### `cowshed push <name> [--branch <b>]`

Preserves the workspace branch (`cowshed/<name>`, or `--branch <b>`) in main's repository as
`refs/cowshed/<name>/heads/<branch>`. Under the hood this is a _host-side fetch from the workspace mount_ — the trusted
side runs git in main's repository and reads the workspace by path, so nothing inside the workspace (hooks,
`.git/config`, its remotes) ever executes outside the sandbox. Never touches main's checked-out branch.

```
$ cowshed push raven
refs/cowshed/raven/heads/cowshed/raven	9b2e77d4c1…
```

Stdout is the preserved ref and the commit it names. Nothing preserves a workspace's work but `push` and `land`: the
store volume that holds the images is excluded from backup (durability = git). A pushed branch is also what lets
`cowshed rm` retire the workspace with no flag: the ref keeps the commits main lacks, for HEAD as for any branch.

### `cowshed rebase [<name>] [--onto <rev> | --into <lane>] | --continue | --abort`

Brings the workspace branch up to current main: cowshed points the workspace's `main` remote at main's checkout
(`cowshed-main` in a workspace where something else already holds that name), fetches it, and replays the branch onto
`main/main`; `--onto` names another revision. `--into <lane>` replays onto what the workspace lands into instead: the
branch the lane base `<lane>` has checked out, fetched from its mount, so a unit catches up with what its lane-mates
have landed there, and any shed's work moves onto a batch's branch. `--onto` and `--into` together are refused (exit 2).

The replay is `git rebase` onto the destination: git replays each commit whose patch the destination does not already
hold, in order, and drops one whose replay comes out empty. Cowshed decides nothing about which commits replay. A dirty
tree is refused before anything moves (exit 4: commit or discard the uncommitted work first). Autostash stays off even
when the repository's config turns it on, because a stash re-apply that conflicts leaves unmerged paths behind and still
exits 0. A conflict stops the replay in progress and exits 4 naming the commit and its conflicted paths: resolve them,
then `cowshed rebase <name> --continue` stages them and lets git replay the rest, or `cowshed rebase <name> --abort`
puts the branch back where it started. `cowshed rebase <name> --finalize` is for a caller that finished the stopped
replay with git in the workspace itself: named by `--expected-workspace-incarnation`, `--expected-source-head`,
`--expected-onto-head` and `--expected-head` (the head the finished replay left), it removes cowshed's record of that
rebase and nothing else, staging and replaying nothing, and refuses (exit 4) while any git operation is in progress, a
path is unmerged, or the rebased branch does not stand at that head. The rebase is Git alone: it fetches and replays,
and runs no job. The new head prints on stdout and `cowshed: rebased <name> onto <commit>` on stderr; `--json` gives the
`rebased` report with the head and the destination it sits on.

### `cowshed land <name> [--into <lane> [--ungated]] [--check <cmd>] [--ref-lock <file> | --ref-turn <queue>]`

The full close-out in one primitive: validate (`--check`) inside the sandbox, fast-forward the target's checkout to the
workspace's branch, retire the workspace. The target is main, or with `--into <lane>` the lane base `<lane>`. A dirty
tree, read the way `rm` reads it, is refused before the check runs: the check sees the working tree but only the commit
lands. A workspace whose `.cowshed/kept` holds a directory a build-state refresh moved aside is refused the same way,
naming each entry: the retire that ends the land would delete it. Take what you need, delete it, and land again; land
has no override. A gated land does not rebase; when the target has moved past the workspace's base the fast-forward is
refused, and `cowshed rebase <name>` (with the same `--into`) is the next step. An ungated land rebases first (below).
Any failing step before the fast-forward exits 4 with the workspace intact. A retire refused after the fast-forward
keeps the workspace and exits with that refusal, whose message starts with what landed, so the retry is `cowshed rm`,
not another land. The retire measures the workspace against the branch it just landed on, so a lane unit retires once
its lane base holds its commits. The target branch (`--target`, default the branch the target's checkout has checked
out) must be the checked-out one. `--into` refuses the workspace itself (exit 2). `--no-retire` keeps the workspace. For
review-gated flows, `--push-only` validates and installs the exact head in `refs/cowshed/<name>/heads/<branch>`, without
moving the target, adopting build state, recording a land outcome, collecting volumes or retiring the workspace, even
when retirement is left at its default. Its text output is the preservation ref and source SHA; `--json` returns
`kind: delivered` with the existing push-report fields. An ordinary land returns `kind: landed` with its target,
build-volume and retirement report.

Every gated land refreshes the target's shell once through its own supervisor before retiring the unit, requiring a
current activation record. It runs no check again and never copies the unit's export. A failed refresh names the head
and target already landed, reports the shell failure and keeps the unit. An ungated fold activates no shell of its lane
base; the lane base's own next exec refreshes it.

A land that retires its named source also retires idle peers whose own work it folded. A peer must have non-empty
commits since its recorded fork base, touching a path the landed range changed, with all its work held by the result as
`rm` measures it. A fresh sibling forked at the source's tip folded nothing and is never retired. Missing or unreadable
fork provenance is a named refusal. A live supervisor, running or queued job, attached shell, process holding the
checkout, or dirty tree keeps a folded peer; cleanup never quiesces, drains or stops its owner. Only idle peers bypass
the age floor. The report's `folded` names each folded peer with its outcome (`retired`, or `kept` with why), and stderr
says the same; a kept peer never fails the land. Its owner can explicitly `rm` or land it later. The named source still
retires as usual. `--no-retire` folds nothing.

`--ungated`, with `--into <lane>`, folds a unit into its lane base without a gate: no check, seed freeze or build-volume
adoption. First it rebases the unit onto the lane base's checked-out branch, as `rebase --into <lane>` does; a unit
whose head already holds that branch's tip is based on it and lands as it is, with no fetch and no replay.
`--expected-source-head` names the unit's head before that rebase, and the report's `landedHead` is the head after it. A
conflict rolls the replay back and refuses with exit 4, naming the conflicted paths, with the unit as it was and the
lane base unmoved. Then it fast-forwards the lane base and refreshes its shell once before retiring the unit, whose
volume and seed are released with it; the lane base keeps its volume and seed. A lane base that moves between the rebase
and the fast-forward refuses the fast-forward, and its hint is to run the ungated land again. The report is
`kind: landed` with seed `{kind:"unchanged"}` and adoption `{kind:"skipped", reason:{kind:"ungated"}}`, recorded as the
land's outcome. Only a land into main gates, so main refuses `--ungated` (exit 2, naming main); `--check` and
`--push-only` are refused with it (exit 2). With `--no-retire` it keeps the unit and collects nothing, since it released
no volume.

`--preflight` runs only the fences land runs before its check, with the same arguments, and stops: the plan, the
workspace and its incarnation, the target, the source head, the dirty tree, the target branch and the target head. When
land would refuse, it exits with land's own refusal (exit 4 for the dirty tree, the same message and hint); otherwise it
exits 0, and `--json` returns `kind: preflighted` with `workspaceIncarnation`, `sourceHead`, `targetBranch` and
`targetHead` (text output: branch, source head, target head or `missing`, incarnation). Pass the source workspace
incarnation, source head and target head through `--expected-workspace-incarnation`, `--expected-source-head` and
`--expected-target-head` (`missing` for `{missing: true}`). Reuse `targetBranch` as `--target` and keep the original
`--into` and other options. Only those three expectation values are pinned, not the target workspace incarnation across
independent calls. It waits for no install, checks no daemon build and never re-execs the installed cowshed. It takes no
land lease or ref lock, attaches nothing, synchronizes no gateway and runs no check, so it runs while another land or
`rm` of the workspace holds the lease. A detached lane base it would have to attach is exit 5.

`--ref-lock <file>` names the lock file every other writer of the target branch holds while it moves it, as an
operator's Markdown commit into main holds it through lockf(1). Land takes the same exclusive lock only to re-read the
target head, check it against `--expected-target-head`, fetch and fast-forward; the checks, build-volume adoption and
retirement run without it, so such a writer waits for that fence alone. A land that finds the lock held waits for it and
says on stderr every 10 s how long and which processes hold the file. A target that moved while it waited is refused as
moved (exit 4); the caller rebases and lands again.

`--ref-turn <queue>` names instead the land-turn queue every other writer of the target branch takes while it moves it,
as an operator's Markdown commit into main takes `cowshed land-turn <repo>.ref -- <commit>`. Land takes that turn for
the same span as `--ref-lock`, in the order the writers asked: a land that finds it held says on stderr every 10 s how
many are ahead and which workspace and pid hold it, and the fast-forward's git binds itself to the turn as it starts, so
the gateway keeps the turn until that git ends, and a git still running when the turn is lost is sent SIGTERM.
`--ref-lock` and `--ref-turn` are exclusive.

Post-land output restoration never reruns `--check` commands. Checks pass once in the landing workspace; only their
attributed Nx task graphs may be hashed and restored from the adopted local cache. Missing or uncacheable results are
reported without executing a task. Non-Nx checks are not replayed. Declared outputs are restored onto main's source
volume; adopting incremental state alone does not provide them (16_build_volumes.md, Land step 7).

### `cowshed land <name> [--no-push] [--no-retire]` in a repository that declares `[land]`

When main's `.cowshed.toml` declares `[land]` (see [Configuration](../../../specs/cowshed/06_cli.md#configuration)),
`cowshed land <name>` into main is the repository's whole land route, and no host script runs around it. It checks the
fences `--preflight` checks; takes the repository's land turn (`[land] turn`), saying who holds it and how many are
ahead while it waits; rebases `<name>` onto main; runs `[land] gate` on the host in main's pure environment, its
`{workspace}` replaced by `<name>` and its output on stderr; and fast-forwards main to exactly the gated commit under
the ref turn `<turn>.ref`, retiring the workspace as `cowshed land` does (`--no-retire` keeps it). A main that moved
while the gate ran, a doc commit say, sends it back to the rebase and the gate, which replays from the Nx cache every
task those commits do not reach. A failing gate exits 4 and keeps the workspace. Once the turn has ended it starts a
detached child that pushes main to `[land] push` (`--no-push` skips it) and then runs each `[land] after` command with
`{before}` and `{head}` replaced; a refused retire still starts it, since main has moved. The land never waits for that
child; every outcome is one JSON line of `lands.log` in the turn's records directory
`~/Library/Application Support/dev.cowshed/land-turn/<turn>/` on macOS (`~/.local/state/cowshed/land-turn/<turn>/` on
Linux), and each command's output is kept in `lands/` beside it. The primitive's own fences and checks (`--check`,
`--target`, `--expected-*`, `--ref-lock`, `--ref-turn`, `--push-only`, `--ungated`) are refused there (exit 2), since
the route pins its own.

The declared commands run with nothing of your shell: `HOME`, `USER`, `LOGNAME`, `TERM`, `LANG` and `SSH_AUTH_SOCK`
pass, `PATH` is the host bootstrap path, and each runs in main's checkout as `direnv exec <main> …` when main has an
`.envrc`, so a gate sees main's devenv and nothing of the caller's.

```
$ cowshed land topic
cowshed: land: gating 6de24c8c0b61a08a7a098b2e83be8d3d513c57c3 (rebased onto e31f5266138612eca2f7fee4bf5d34d3607fba6e) with sh
cowshed: land: main moved from e31f5266138612eca2f7fee4bf5d34d3607fba6e to c75731595db93e6bf08493a894602fb653359cd4 while the gate ran; rebasing onto it and gating again (re-gate 1)
cowshed: land: gating bc2b19e15615159cb9430de3412db8cb722b9c5f (rebased onto c75731595db93e6bf08493a894602fb653359cd4) with sh
cowshed: land: landed bc2b19e15615159cb9430de3412db8cb722b9c5f on main; the land turn smoothbricks is free
cowshed: land: the push and after-land commands run detached, never awaited; their outcomes go to ~/Library/Application Support/dev.cowshed/land-turn/smoothbricks/lands.log and their output to ~/Library/Application Support/dev.cowshed/land-turn/smoothbricks/lands/bc2b19e15615159cb9430de3412db8cb722b9c5f.log
main	bc2b19e15615159cb9430de3412db8cb722b9c5f	true
```

### `cowshed doc-commit (-m <msg> | -F <file>) (--patch <file> | --icm <program>)`

Commits one documentation edit to main with no workspace and no gate, and without waiting for any land's gate. The edit
is the input: a patch `git apply` takes, or an ICM program, which runs as `icm run <program> --root <main>` with the
`icm` on your `PATH`. Either may be `-` for stdin, as may `-F`, but only one of them. In one hold of the ref turn
`<[land] turn>.ref` it applies the edit, refuses any path `[doc] paths` does not admit or that main held uncommitted,
runs `[doc] check` with the paths, and commits exactly those paths with the repository's hooks; anything that stops it
first puts main's tree back as it was (exit 4). Run it in main's checkout or name it with `--project`; a workspace is
refused. It asks no daemon; the ref turn is the host gateway's, or the one `--gateway-socket <path>` names, and every
command the hold runs is bound to it until that command exits. Stdout is the commit; `--json` returns `{commit, paths}`.

```
$ cowshed doc-commit -m 'docs: name the ref turn' --patch fix.diff
cowshed: doc-commit waits for the ref turn demo.ref: 1 ahead; raven holds it (pid 365, asked 1s ago)
cowshed: doc-commit took the ref turn demo.ref after 2s
e60724873ab7ff3cec3fadc6cc993d8e175de379

$ cowshed doc-commit -m 'docs: code' --patch code.diff
cowshed: the edit writes paths that are not documentation by /private/tmp/doc-demo.e1Kp/main/.cowshed.toml's [doc] paths: a.rs
next: commit code in a shed and land it with cowshed land <ws>
```

## Time travel

### `cowshed fork <src> <dst>`

Clones a _running_ workspace — two divergent futures from the same mid-flight state, in milliseconds. Grants are **not**
inherited; forks start closed.

Escaping symlinks are resolved against `<src>` before Git or environment preparation, including when the source is
`main`. In-tree links keep their relative bytes; a refused source target writes no link changes and the refused clone is
reclaimed, so the same fork, rerun after its source is repaired, clones the repaired source. This repair does not change
the fork's inherited branch or remotes.

## Infrastructure

### `cowshed gateway start` / `stop [--purge]` / `status`

`start` installs and loads the per-user macOS LaunchAgent `dev.cowshed.gateway`, then waits until its authenticated Unix
control socket is healthy. The generated mode-0600 plist names `~/Library/Application Support/dev.cowshed/bin/cowshed`,
`RunAtLoad`, `KeepAlive`, and stable pre-tracer stderr at `~/Library/Logs/cowshed/daemon-stderr.log`. That path is on
the volume carrying `~/Library/LaunchAgents` itself, so launchd can still reach the program after a reboot. It is the
stable name of the installed cowshed: a symbolic link to `cowshed-<sha256>` beside it, a content-addressed copy of a
build. `start` installs the running executable the way [`cowshed setup`](#cowshed-setup---uninstall---force---downgrade)
does — copying it in when no stored copy holds its bytes, whatever volume it came from, and moving the link to it in one
rename — but leaves the `cowshed` on your `PATH` alone. A build inside a workspace or the nix store is copied rather
than refused — the copy is precisely what makes the agent independent of a path that only exists once cowshed has
mounted it. A debug build is refused, and so is a build that does not contain the installed one (or one that records no
commit), before anything is installed; `start` waits for the install slot like `setup` and has no `--downgrade`, which
is `setup`'s. Activating the agent restarts a running gateway, which refuses the next step of a land between its steps,
so `start` and `setup` refuse to install or restart anything while a land holds its repository's turn, naming each (exit
4; exit 5 when the land turns cannot be read); they never wait for them. `start` refuses before it changes anything; a
`setup` refused at its service refresh has already done its storage repair, which stays done. Rerun once they have
ended; `cowshed gateway status` lists them (05 Gateway, "An install refuses while a land runs"). A restart waits for the
old daemon to exit and launchd to drop its job, within the agent's own exit timeout (the plist states 30 s; the daemon's
drain ends within 20 s). A failed activation puts the previous build back and loads the agent again: a bootstrap when
launchd no longer holds it, a kickstart when it holds and runs it. When the bootout itself went overdue the agent is
left alone, since launchd still tears it down, and the error names the bootstrap to run once it has gone. `stop` boots
out the agent and removes the plist, leaving the installed cowshed — host state rather than agent state, and keeping it
makes the next `start` a plist write instead of a fresh multi-megabyte copy. `stop --purge` deletes it too — the stable
name, every stored copy and its build record, and the `cowshed` links on your `PATH` that name the stable name — for a
host that is done with the gateway rather than pausing it; `cowshed setup --uninstall` removes the system storage
daemon, the user agent, the installed cowshed with its `PATH` links and mbx's GC root at once. All of these are
idempotent, and a `--purge` with nothing installed says so rather than failing.

`status` and `doctor` call the gateway healthy only when the daemon runs the same bytes as the CLI asking; a daemon
running other bytes is reported with the remedy `cowshed setup`, run from the cowshed you mean to use.

`status` reports health without starting the service, then the land turns, then the host's scheduling as the kernel, the
workspace supervisors and the store report it (05 Gateway, "Status"): the 1-, 5- and 15-minute load averages; the memory
pressure (macOS `kern.memorystatus_vm_pressure_level`, Linux `/proc/pressure/memory` `some avg10`); swap in use of swap
configured; the live jobs, counted by class and state from each workspace supervisor's own job list; and the released
images waiting in the store's `.deleting` directories for the gateway's one-at-a-time cleanup. Every number is a kernel
reading or a listing, never a count of cowshed's own. A reading that fails is printed as unread with its reason, never
as zero, and a supervisor whose job list cannot be read is named the same way, its jobs in no count.

```
$ cowshed gateway status
cowshed: gateway is healthy: launchd loaded; control socket answers at /private/cowshed/store/gateway.sock
cowshed: gateway versions: cli 0.1.0; daemon 0.1.0
cowshed: gateway host load: 23.10 19.42 12.07 (1, 5 and 15 minutes)
cowshed: gateway host memory pressure: level=warning
cowshed: gateway host swap: 5990 MiB of 7168 MiB in use
cowshed: gateway jobs: gate running 1, background running 4, background queued 2, resident running 3
cowshed: gateway image cleanup: 2 released images waiting
```

Its JSON result is the standard frozen envelope, with those readings under `scheduling`. Each kernel reading is
`{ "kind": "read", … }` or `{ "kind": "unread", "error": … }`; Linux reports memory pressure as
`{ "kind": "psi", "someAvg10": 1234 }`, in hundredths of a percent. `scheduling` is absent only from the status an
install's health wait reports:

```json
{
  "ok": true,
  "result": {
    "installed": true,
    "running": true,
    "socket": "/private/cowshed/store/gateway.sock",
    "cliVersion": "0.1.0",
    "daemonVersion": "0.1.0",
    "activeWorkspaces": 3,
    "scheduling": {
      "readings": {
        "load": { "kind": "read", "load": { "one": 23.1, "five": 19.42, "fifteen": 12.07 } },
        "memoryPressure": { "kind": "read", "pressure": { "kind": "darwin", "level": "warning" } },
        "swap": { "kind": "read", "swap": { "usedBytes": 6280970240, "totalBytes": 7516192768 } }
      },
      "jobs": {
        "counts": [
          { "class": "gate", "state": "running", "jobs": 1 },
          { "class": "background", "state": "running", "jobs": 4 },
          { "class": "background", "state": "queued", "jobs": 2 },
          { "class": "resident", "state": "running", "jobs": 3 }
        ]
      },
      "imageCleanup": { "waiting": 2 }
    }
  }
}
```

`gateway run` is the LaunchAgent's internal foreground entrypoint. It validates already-mounted host storage and creates
none, restores every authoritative attached workspace session, and drains on SIGTERM or SIGINT for at most 20 s before
it force-stops what it accepted. Ordinary `exec`, `attach`, and `doctor` commands reconcile the current project's
attached sessions before admission; lifecycle commands reconcile again before reporting success. If the service is
absent they fail with exit 5 and the `cowshed gateway start` next hint: `launchctl kickstart` cannot load an agent
launchd does not hold.

### `cowshed credential add|ls|status|rm`

A workspace reaches a private registry through the gateway, which attaches a credential **the host holds** and strips
whatever the client sent; nothing inside a sandbox ever receives the secret. This verb is how the host comes to hold
one. It is per project — a record is bound to the discovered `repo_id` — and it is host-side: a workspace manifest
cannot ask for a credential.

```
$ export REGISTRY_READ_TOKEN=<token>
$ cowshed credential add --origin https://registry.internal.example \
    --path-prefix /api/packages/acme/npm/ --secret-env REGISTRY_READ_TOKEN
cowshed: enrolled https://registry.internal.example:443 for acme/site with scope /api/packages/acme/npm/
cowshed: REGISTRY_READ_TOKEN is now withheld from every child of this project
next: cowshed grant <workspace> --egress registry.internal.example
https://registry.internal.example:443  credential installed
cowshed: scope: /api/packages/acme/npm/
cowshed: withheld from every child: REGISTRY_READ_TOKEN
```

- The secret is **named, never typed**: `--secret-env <NAME>` reads a variable from this shell,
  `--secret-command '["op","read","op://vault/item/field"]'` runs a helper directly with no shell, `--secret-stdin`
  reads a pipe. A non-empty named variable wins and the helper is not run. There is deliberately no flag carrying the
  credential itself — argv is visible to every process on the host and lands in shell history.
- `--origin` is host and port only (the port defaults to 443, and is always explicit in the stored record). The
  registry's namespace belongs in `--path-prefix`, which is repeatable and **required**: a credential admitted for a
  whole host is not a scope, and a bare `/` is refused. `--method` defaults to `GET` and `HEAD`, which is what an
  intercept grant admits.
- Enrolment records the environment variable NAME it read in host state, and every job in the project then has that name
  withheld from its environment — including the second `exec` in a long-lived named session. A credential the gateway
  holds has no business also riding into the sandbox.
- `ls`/`status` report each route, the scope it was enrolled with, the names withheld, and whether a usable credential
  is installed. They never print the secret, and never a digest of it. A record that no longer decodes, or whose scope
  could never match a request, reports as missing rather than silently never attaching.
- Enrolling the same origin again is rotation, and is the supported path: the record is replaced with no window in which
  the credential is absent. `rm --origin <origin>` forgets one.
- Network reach stays separate: `cowshed grant <ws> --egress <host>` is what lets a workspace reach the registry at all,
  and it is audited on its own.
- On Linux the store is a directory instead of the Keychain: `credentials` in cowshed's support directory, owned by the
  user at mode 0700, with one record file per binding at mode 0600. `add` writes the record (a temporary file, synced,
  renamed over the record's name), `rm` unlinks it, and `ls`/`status` read it. The gateway reads the same directory
  through `$CREDENTIALS_DIRECTORY`, which its systemd unit sets, and judges the directory and the record again at every
  lookup, so a rotation needs no restart. Writer and reader refuse a directory that is a symlink, belongs to another
  user, or grants group or other any permission.

### `cowshed identity add <remote>`

A dependency can name a repository by more than one URL — the forge it is pushed to as well as the host it was adopted
from. Workspaces fetch every URL their project bindings name from the local clone instead of the network (the generated,
ignored `.cowshed/git-fetch.inc` every child includes), and this verb is how a binding gains another URL: it binds a
remote the project's main checkout already configures as an additional, non-primary identity.

```
$ cd ~/src/widget && git remote -v | grep forge
forge  ssh://git@forge.example.test:2223/acme/widget.git (fetch)
$ cowshed identity add forge
cowshed: bound remote forge (ssh://git@forge.example.test:2223/acme/widget.git) as acme/widget of acme/widget
acme/widget  primary  origin  https://github.com/acme/widget.git
acme/widget  bound  forge  ssh://git@forge.example.test:2223/acme/widget.git
cowshed: workspaces that can read this checkout fetch these URLs from it from their next exec
```

- Routes come only from bindings, never from a checkout's remotes: a workspace can write its own `.git/config`, and a
  remote it adds must not redirect another repository's URL. A URL another adopted project already binds is refused,
  because a fetch URL routes to exactly one clone.
- An SSH URL is recorded with its login name and routes both with and without it (Cargo pins
  `ssh://git@forge.example.test:2223/…`, uv drops the login); an HTTPS username or password is never recorded.
- The workspace still needs read access to the checkout (`cowshed grant --project-wide --read <checkout>`); routing
  grants nothing.
- The remote must stay configured under the same name, like the adopted one: opening the project refuses a bound remote
  that was removed or now names another repository, and follows one that moved servers. Binding a remote that is already
  bound reports the binding unchanged; `--json` returns `{ repoId, added, identity, identities }`.

### `cowshed controller`

Serves one coordinator controller connection, for the project selected by the cwd or `--project`, to the embedding
process that started it with one end of a Unix socketpair as its standard input. A program that links cowshed is another
cowshed build, and the daemon starts workspace supervisors only for its own, so such a program runs its controller as
this command of the host's `cowshed` and speaks the controller protocol on its end of the socket
([integrations](integrations.md#embedding-the-controller)). Nothing is written to stdout; the command exits 0 when the
embedding process closes its end. A terminal or a pipe on standard input is refused with exit 2 before the project is
resolved. The project's gateway sessions are reconciled before each exec, shell and checked land, and after each retire
(`coordinator.destroy`, a `coordinator.land` that retires).

### `cowshed disk-command <diskutil|hdiutil> -- <args...>`

`diskutil` and `hdiutil` are macOS's tools, so this is a macOS verb: on Linux neither exists and the verb exits 104, as
it does for any tool the host lacks. A Linux store's datasets and directories are cowshed's own to manage
([ZFS](zfs.md)).

Runs one `diskutil` or `hdiutil` argv for a program that is not cowshed — a test script, a benchmark, a build adapter —
through the same runner cowshed's own disk work uses, so it never needs to spawn a disk tool itself:

```
$ cowshed disk-command hdiutil -- info -plist | plutil -p -
$ security find-generic-password -a cowshed.store -s cowshed.store -w \
    | cowshed disk-command diskutil -- apfs unlockVolume "$uuid" -nomount -stdinpassphrase
```

Stdout and stderr preserve the tool's own bytes and the exit status is the tool's (128 + n when a signal ended it).
Stderr also carries cowshed's disk-lease progress and warnings; stdout carries no wrapper text. Standard input is
forwarded to the tool. The command runs under the host's disk-lifecycle lease, in its own session, from any directory,
with no project and no daemon check.

A command that creates or releases a disk-image device — `diskutil image …`, `diskutil eject` and every `hdiutil` verb —
is never killed: past 120 s it keeps running with a warning on stderr every 30 s, because one killed mid-operation can
leak its kernel device until reboot. It ignores hangup, interrupt and terminate and writes its output to files the
runner reads back, so killing `disk-command` or closing its pipes leaves the operation to finish; the next caller reads
the result from the host. Every other verb is killed when its `--deadline-ms` budget, 120 s by default, is spent.

Failures of the runner itself use the `exec` wrapper codes with a `cowshed:` line on stderr and nothing on stdout: 104
when the tool does not exist on this host, 103 when an ordinary verb hit its deadline, 100 when the tool could not be
waited for or its output could not be delivered to a reader that already left. `--json` and `--project` are usage errors
(exit 2): ask the tool for structure (`-plist`) instead.

`diskutil rename` and `renameVolume`, in any spelling, are refused before anything runs (exit 101), as they are for
every caller of cowshed's runner: Disk Arbitration renames through the mount path it recorded, which a forced unmount
since hands to the volume beneath, the host's Data volume for a bare mountpoint. Create a volume under its final name
instead ([APFS ownership](../../../specs/cowshed/01a_apfs.md#ownership-identity-and-the-volume-label)).

### `cowshed gc`

Releases retired and orphaned images for background deletion, removes stale mountpoint dirs, and reports the allocated
bytes of the images it released, not bytes freed: their deletions free the space after the command returns. Safe to run
anytime; `rm` and `land` also run it opportunistically.

No removal keeps a recovery image: what could survive only in a workspace's image, uncommitted work or unlanded commits,
is refused by `rm` until `--abandon` bundles it. Images an earlier cowshed kept as recovery images in
`sessions/.trash/<ws>-<incarnation>.dmg` are garbage, and a plain `gc` releases them like every other retirement. It
also drops an abandon bundle once main holds every commit it carries by patch identity (`heldBundle`); `--abandoned`
deletes the rest.

Every other image a command lets go of — a clean removal's image, the build volumes `rm`, `land` and `gc` release, the
seeds a fork or land replaces, an orphan image `gc` collects, the staged image a failed creation leaves — is renamed
into the project's `sessions/.deleting/` or `build/.deleting/`, and the command nudges the gateway and answers at once;
the gateway frees the image a bounded cut at a time, one image at a time, and free space catches up while it does, not
when the command returns. If the gateway is down or does not answer, the command says so on stderr and still answers:
the image is released, and the gateway's next listing finds it. Removing the whole project with `cowshed unadopt` frees
nothing itself either: it moves its released images into the store's `.deleting/` and nudges the gateway before it
deletes the project's store directory.

An image under `sessions/` without its grants sidecar is skipped by other commands with a named warning; `doctor`
reports it, and `gc` can release it as an orphan after mount and lock checks. `gc` keeps going when an individual
candidate cannot be released, names it as deferred on stderr and in the `deferred` JSON array, and reports only the
allocated bytes of the images it released for deletion.

An older logged volume can leave root's `0700` `.fseventsd` on its bare mountpoint after unmount. If that is the only
entry, gc renames the user-owned mountpoint aside to a hidden, same-parent `.root-held-<uuid>` name instead of trying to
remove privileged debris. It does not overwrite another name or move a mounted filesystem. Other entries, hidden
included, are preserved and require inspection. The retired image can still be reclaimed. Doctor reports this as
`root-held-event-debris` information, not an unhealthy host; dry run and doctor never rename it. The named cleanup hint
uses `sudo rm -rf` only for the exact, quoted event-log directory, then `rmdir` for its retained parent, so work written
there later is not recursively deleted. Retained event logs are also named in gc's `deferred` output without making
collection fail.

### `cowshed doctor`

Invariant checks: every image has a marker, every mount matches an image, grants files parse, the gateway is reachable,
no retired caches volume is left (`caches-volume`), and git identity at the workspace mount root matches the checkout
(`includeIf gitdir:` files that would not apply under the mount root). Exit 0 when healthy; otherwise the code of the
most severe finding (3/4/5). Stdout is `healthy` or `unhealthy`. Stderr is first the progress of every probe as it runs,
then every finding, then the distinct `next:` commands those findings carry — findings first, hints after, never
interleaved.

Each probe prints `cowshed: doctor <probe> start` before it asks anything and, once it has taken 2 s,
`done elapsed=<duration> status=ok|err`; the per-workspace checks end in one
`cowshed: doctor workspace-checks done … workspaces=<n> slowest=<workspace> <d>` line. A probe that waits for another
party — launchd, securityd, the gateway at its socket, the commitment publisher — names it before it asks:
`cowshed: doctor gateway-status waits-on=launchd (dev.cowshed.gateway), then the gateway daemon at /private/cowshed/store/gateway.sock`.
The project's checks run inside the `doctor project` step, per workspace as `doctor <workspace>/<check>`. A doctor that
seems stuck is in the probe it last started, waiting on the `waits-on=` party it named. An absent or refusing party is a
finding; a gateway that took doctor's request and gives no answer in 60 s is `gateway-unanswered`. The bound is a
minute, not seconds, because a saturated gateway answers late; its hint is `cowshed gateway status` before any restart.
No probe reports an answer it did not get.

Store-wide listing and diagnosis continue past an unreadable project's records: listing warns with the project name, and
doctor records a finding for it while checking other projects.

Pending host setup work, including a missing mount-service LaunchDaemon, does not suppress workspace inventory or the
selected project's checks. Each reader validates its own storage; if the selected project's checks cannot run, doctor
records an error finding named `project-checks-skipped`. It never silently skips them or turns missing evidence into
`healthy: true`.

Opening the project for its checks finishes nothing, unlike every other command's open: no unfinished lifecycle
operation is replayed (`main`'s included), no interrupted publication is completed, no retired image is reclaimed, no
repository identity change is finished and no moved remote URL is written to the binding. Doctor reports each instead —
`unfinished-intent`, `interrupted-publication`, `pending-publication`, `retired-trash`, `identity-change-unfinished` and
`binding-moved` — and the next command that opens the project finishes them. `cowshed doctor --repair` opens the project
the way every other command does.

`cowshed doctor --repair` validates the protected artifact journal under its append lock. It refuses out-of-order
sequences rather than resequencing them: changing complete records would change the digests that authenticate them.
Complete batches are not rewritten; normal recovery discards only an incomplete trailing batch. Other integrity failures
propagate. The [job-control contract](../../../specs/cowshed/11_shell.md#job-control) defines the journal's allocation
and recovery rules.

```
$ cowshed doctor
unhealthy
cowshed: [error mount] cowshed.store: present, not mounted; expected /private/cowshed/store
cowshed: [error gateway-down] gateway: launchd loaded; control socket does not answer
next: cowshed setup
next: cowshed gateway stop && cowshed gateway start
$ echo $?
5
```

### Binary stdin

Use structured stdin instead of interpolating input into shell text:

```sh
producer | cowshed exec raven --stdin -- ./binary-consumer
cowshed exec raven --stdin-file fixtures/input.bin -- ./binary-consumer
cowshed exec raven --stdin-base64 AAEC/w== -- ./binary-consumer
```

`--stdin` streams opaque caller bytes with backpressure; `--stdin-file` accepts only a workspace-relative regular file
opened read-only with no-follow traversal; `--stdin-base64` strictly decodes inline bytes. Absolute/escaping paths,
symlinks, devices, sockets, and directories fail closed. EOF closes child stdin once. Canceling input closes stdin and
records incomplete delivery; it does not implicitly kill the job. Job JSON reports stdin kind, delivered byte count,
completion, and the normalized relative file path when applicable, never inline contents.

A real shell AST may recognize a proven narrow literal `>`/`2>` workspace destination as `OutputStorage::Redirect`. The
shell writes the live caller-visible `source`; after terminal state cowshed snapshots the admitted bytes into an
independent protected `artifact` using inline Arrow Binary or clone/reflink/copy file storage. The source is never
authoritative and is never hardlinked to the artifact. Ambiguous or unrecognized shell text keeps ordinary shell
semantics, and bytes redirected away from the supervisor's pipes are then absent from the job handle.

`cowshed exec` exposes post-terminal publication as `--stdout-copy <rel>` and `--stderr-copy <rel>`. Each requested
workspace-relative destination defaults to `CreateNew`, so an existing path is an operational conflict rather than an
implicit overwrite. `--replace-output` upgrades every requested copy in that invocation to `Replace`; using it without
either copy destination is a usage error. Structured API/JSON requests retain a separate publication policy per stream
instead of inheriting the CLI-wide switch.

Copies are published only after the canonical artifact is drained, closed, and sealed (none of it is synced). A
destination is an independent clone/reflink when supported, otherwise an ordinary copy, and is atomically renamed under
the selected policy. Publication does not alter `StreamInfo.storage` and is never used for reads or authority. Failure
is a typed operational error and does not change the already-established process result.

### Job classes and host scheduling

Every job starts at the nice of its class, and the kernel schedules it beside everything else on the host
(05_gateway.md, "Host scheduling", "Classes"). A job that holds nothing of mbx's pool starts at once. On macOS the
supervisor places the job's first process at its class's nice with `setpriority` and reads it back; on Linux the class's
nice weighs the job's own cgroup. No job runs under a QoS clamp, `PRIO_DARWIN_BG` or a disk policy below the default: a
throttled process that holds the store's filesystem work stalls every process behind it. An ordinary command is
`background` and runs at nice +10. `--class interactive` names a command someone is waiting on: it runs at its
supervisor's own nice, ahead of a gate at +5 and background at +10 on a contended core, and a workspace's own capability
may ask for it. `--class gate` admits the command as the operator's gate, at nice +5. Neither a gate nor `--host` can
name a `--session`. Only this trusted route may ask for a gate: a workspace's own capability (`worker.exec`) is refused
with a typed class-not-permitted error before anything runs, and no environment variable confers the class. Lands of one
repository take its land turn one at a time, so one gate runs per repository. `--host` runs the command once at the host
boundary, outside the workspace sandbox, at the class it names; only the trusted route may name `--host`, at any class.
`--class resident` and `--class interactive-resident` admit a process that stays up between requests, at +10 and at 0;
an idle resident costs the host nothing and is never held in mbx's pool.

Every job has its own jobserver (05_gateway.md, "Parallelism inside a job"): a fifo with as many slots as the host has
cores, or `--want <n>` if that is fewer, served by its supervisor and handed to its make, Cargo and test runners through
`MAKEFLAGS` and `CARGO_MAKEFLAGS`. It bounds how many compiler and test threads one build starts and never waits on
another job. A `cowshed exec` a job starts in its own workspace shares that job's fifo.

In a project with mbx, `--want <n>` also declares a held job (05_gateway.md, "Held jobs"): it stays `queued` until mbx's
pool grants it as many of `min(n, cores)` cores as are free, at least one, and holds that grant until it ends. Its
jobserver, `NX_PARALLEL`, `CARGO_BUILD_JOBS` and test threads hold the granted count, and its own mbx work runs under
the hold. Its stderr says `cowshed: host admission wait start cpus=<g> priority=<p> ahead=<k>`, once it has waited a
second `cowshed: host admission queued position=<i> waiters=<w> held_cpus=<c> leases=<l>`, and
`cowshed: host admission wait done elapsed=<waited> status=ok cpus=<granted>` (or `status=err`). A hold mbx does not
grant fails the job with `cpuAdmission`. One hold per pool priority of a checkout waits in the pool at a time, so a gate
never waits behind its own checkout's background job. Name `--want` on every build, test suite or Nx run; a brief
command names none. A line that names no `--want` holds nothing. A resident, and an exec a held job starts, are never
held.

A background job without mbx waits to start while the host reports memory pressure (05_gateway.md, "Memory pressure",
"Admission"): macOS `kern.memorystatus_vm_pressure_level` at warning or above, Linux `/proc/pressure/memory`
`some avg10` above 10%, as the kernel notifies each change. It reads `queued` meanwhile, its stderr says
`cowshed: jobserver wait start queue=memory pressure=<reading>`, and it is never refused for pressure; a pressure that
cannot be read fails it with `cpuAdmission`. An mbx project's jobs never wait here, since mbx's pool admits their work.
On macOS, while the level is critical, the supervisor ends the youngest background or resident job as a cancel ends one,
and that job fails with `memory`, its stderr naming the level and its resident bytes; a gate or interactive job is never
ended. On Linux the kernel does this itself: a background job's cgroup carries `memory.high` and `memory.swap.max=0`.

`JobInfo` reports the admitted `class` and `scope` and the observed `nice`. Each is the same typed field of the API's
exec request (07_api.md, "Exec and grants"), so the CLI asks for nothing an embedding process cannot.

A host exec's child starts from an empty environment. `--host` carries the operator's environment, including custom
operator and project variables, in the normal request, at every class but `gate`. A gate-class host exec is a land's
gate or a train's proof of one, and carries the declared land's environment instead: the operator's `HOME`, `USER`,
`LOGNAME`, `TERM`, `LANG` and `SSH_AUTH_SOCK`, and the host bootstrap `PATH`, nothing of the shell it was typed in.
There is no execution environment-name allowlist: the existing supervisor runtime rules withhold enrolled credentials
and replace reserved jobserver variables with the job's own. A host exec still cannot name a session; an ordinary exec's
environment is unchanged.

For every scope, keyed admission records contain only public environment names: `PATH`, `HOME`, `USER`, `LOGNAME`,
`SHELL`, `TMPDIR`, `LANG`, `TERM`, `TZ`, `CARGO_HOME`, `RUSTUP_HOME`, `RUSTUP_TOOLCHAIN`, `BUN_INSTALL`, `DEVELOPER_DIR`
and the `LC_` locale family. This is a record projection, not a restriction on request, activation or job execution. The
admission's typed SHA-256 commitment binds the full authored environment minus existing withheld credentials, so
custom/private changes conflict under the same key without exposing their plaintext in worker-readable records
(07_api.md, "Keyed admission and restart attachment" and "Task server scheduling and trusted host gates").

### Job artifact storage and output limit

`stdout` and `stderr` each use typed captured/redirect storage with a canonical protected `Inline`/`File` artifact. The
stream handle always reports bytes, SHA-256, and a bounded redacted summary. `Redirect.source` is never authority.
Representation-transparent logs, attachment, and artifact reads always resolve the canonical `artifact`; small terminal
bytes may stay inline, and a protected file is spilled lazily only when needed.

The streams share a configurable per-job capture quota (default 1 GiB). The quota includes persisted and in-flight
bytes. Crossing it terminates the whole process group with TERM, grace, then KILL, drains both pipes, and records the
explicit `output-limit` terminal state. cowshed never silently truncates output while the command continues. Diagnostic
summary truncation is separate.
