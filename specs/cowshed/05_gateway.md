# cowshed-gateway

A host daemon that is the only path from a sandboxed workspace to external networks. For a **granted** egress host it
terminates client TLS with a leaf signed by the workspace CA, then establishes and verifies a separate upstream TLS
connection so it can inject narrowly scoped credentials and trace context. Protocol-aware mirrors cache registry
traffic; cert-pinning or explicitly incompatible clients may use an **opaque** allowlisted CONNECT tunnel. Secrets exist
only in the gateway's platform credential store, never in a workspace. The workspace receives only a public CA
certificate that trusts the gateway-as-server; it receives no client identity and no upstream credential. Git crosses
the data plane only as an intercepted fetch (Egress modes, below).

## Placement and identity

On macOS the gateway runs as the `dev.cowshed.gateway` LaunchAgent at launchd `ProcessType` **Interactive**, the one
type that runs at parity with the host's own processes (PRI 31). The type is the QoS band of the agent and every
descendant, and a descendant cannot leave it; the daemon's supervisor manager starts every workspace supervisor, which
starts every shell host and job. Background runs them at priority 4 and Standard at priority 20 (the utility band), and
both throttle their I/O behind the host's. Under either clamp a loaded host delays a fresh workspace's supervisor, its
first `direnv export json` and cold index reads many times over their unclamped cost.

The gateway's generated plist sets `SoftResourceLimits.NumberOfFiles` to the finite kernel-sized value `245760` and
`HardResourceLimits.NumberOfFiles` to Darwin's `RLIM_INFINITY`. A finite soft limit keeps `sysconf(_SC_OPEN_MAX)` useful
to tools that close inherited descriptors. Workspace supervisors, warm shell hosts, and jobs inherit these limits
naturally; child-spawn code does not change them. Kernel-wide descriptor capacity still applies. `cowshed setup`
reconciles the generated plist as well as the installed cowshed (below), including on hosts whose installed copy already
matches.

On Linux the gateway runs as the systemd user unit `dev.cowshed.gateway.service`, started at login
(`WantedBy=default.target`). Its `LimitNOFILE=245760:infinity` states the same finite soft limit and asks for whatever
hard limit the user manager has: a user manager cannot raise its own, and gives the closest it has rather than refuse
the start. The unit, and each launchd step as systemd takes it, are in "The installed cowshed" ("On Linux").

The host-only control plane is host-netns `127.0.0.1:7644` (override `COWSHED_GATEWAY_PORT`) plus the store's
`<store>/gateway.sock`, production's `/private/cowshed/store/gateway.sock`, for status, audit tail, and coordinator
verbs; every client derives the socket from the store it was given, so a test namespace's gateway binds and answers only
its own (01_storage.md, "Host namespace"). Neither host endpoint is reachable from a workspace, and the sandbox baseline
denies both. Linux separately reuses the numeric address `127.0.0.1:7644` inside each private netns for its data-plane
connector; namespace separation makes it a different listener. Data-plane topology is platform-specific:

- **macOS — port block.** Every workspace, main included, gets a contiguous block of ports from the reserved range
  32768–49151, the union of the host partition production allocates from and the fixture partition test namespaces
  allocate from, recorded as `portBlock {base, size}` (04_sandbox.md: a power-of-two size, a base aligned to it; new
  workspaces get 64 ports, and a live block grows only through a `service_ports` grant; one that moves keeps its old
  block reserved as `retainedPortBlocks`, which carries no gateway listener). `portBlock` is allocated at fork (adopt
  for main), and present only in macOS grant files. The gateway binds `base`; `base+1 … base+size-1` are workspace
  service ports. A session carries its block's recorded size, and the gateway validates the endpoint against it. A store
  allocates from its namespace's partition: production from the host partition (32768–45055), a test namespace's fixture
  store from the fixture partition (45056–49151), so no test block is ever one production holds. Seatbelt permits a
  workspace to connect only to its current and retained blocks. The destination `base` listener is the primary,
  kernel-enforced workspace identity. Of two sessions whose blocks share a port, the gateway serves the older
  workspace's and not the newer one's, at startup and in every per-project reconcile, with
  `next: cowshed doctor --repair`, serving every other session (04_sandbox.md, `portBlock` collisions); neither startup
  nor a reconcile fails over a collision.
- **Linux — Unix socket, private netns, and trusted connector.** No `portBlock` is allocated, and a Linux workspace's
  metadata records none. The gateway serves each session on its own Unix stream socket,
  `/private/cowshed/store/run/gateway/<workspaceIncarnation>.sock`, in the data socket root of the store it serves. A
  gateway start makes `run/gateway` at mode 0700 when it is absent and never repairs one that is there: a root that is
  another user's, a link, or that group or others may enter refuses the start. Installing a session binds its socket,
  removing a stale socket of the user's at that path first, and sets it to mode 0600; removing the session, moving it to
  another endpoint, or draining the gateway unlinks it. A session is refused unless its endpoint is `<name>.sock`
  directly inside the root and is not the control socket, so no controller can have the gateway bind anywhere else. The
  controller derives the same path from the workspace's store and incarnation that the gateway is configured with and
  that a job's connector dials; the socket is one spelling in all three. The socket serves exactly the protocol a macOS
  workspace's TCP listener serves. A job's private network namespace has loopback up but no veth, routed interface, or
  default route, and exactly one trusted minimal connector in it, which binds only IPv4 `127.0.0.1:7644`, accepts no
  non-loopback traffic, and forwards bytes bidirectionally and unchanged only to the workspace's socket. It parses no
  protocol, owns no policy, token, CA key, registry credential, or upstream-network authority, and cannot select a
  different Unix socket. The socket a connection arrived on is the primary workspace identity: two workspaces' sockets
  are two listeners with two sessions, so a connection is attributed before any byte of it is read. `127.0.0.1:7644` is
  only a namespace-local compatibility endpoint, so fixed service ports neither collide nor reach siblings. What the
  namespace and connector are scoped to today (a launch, not an attached workspace), and that the socket is not
  bind-mounted at `/run/cowshed/gateway.sock`, are stated in 04_sandbox.md, "Linux enforcement".

A session's endpoint follows the topology its workspace's metadata records, on whatever host reads it: a recorded
`portBlock` is a macOS workspace's TCP listener, validated as a macOS block, and a workspace recording none is a Linux
one, served on its incarnation's socket. Port-block inventory is therefore macOS data even when a pure inventory test
runs on another host, a Linux workspace reserves no block, and nothing refuses it for holding none. Actual gateway
installation always validates the current host's topology: macOS rejects Unix sessions and Linux rejects TCP sessions. A
namespace-local connector is never a TCP gateway-session endpoint.

The allocator's publication marker excludes other cowshed creators while it binds all ports in the candidate block.
Those listeners are released only after the image and grant are published. A separate host process can still claim a
port before the daemon installs the session: `AddrInUse` is a typed control refusal, not a stale-grant success.
Workspace job reconciliation returns that refusal with the maintenance remedy; it never reads host-wide grants to find a
new block. Only project lifecycle/maintenance reconciliation chooses a new unassigned block under the same reservation
and inventory check, publishes a higher grant revision, rereads the authoritative session, and retries. A refused base
is excluded for that reconciliation, so a retry cannot alternate between occupied ports. Other installation errors
remain errors.

Every data-plane request additionally carries exactly `Proxy-Authorization: Bearer <opaque-token>`. The token is 32
random bytes encoded as unpadded base64url, lives at `.cowshed/token` mode 0600, and is defense in depth rather than the
workspace selector: the already-selected macOS listener or Linux socket chooses the workspace before comparison. A proxy
client may present it as `Proxy-Authorization: Basic` with the token as password (what curl, libcurl, reqwest and Go
send for proxy-URL userinfo). The Basic username authenticates nothing: `job-<job_id>` (a job's proxy URL, 03_caches.md)
is recorded as the request's job attribution (13_telemetry.md "Attribution tiers"), and any other username, `cowshed`
included, leaves the request to the query-time interval join. No other header carries the token: a request's
`Authorization` is the client's own and authenticates nothing. The local Nx cache route below takes no credential at
all: endpoint selection alone names its workspace. The gateway accepts no cookie, query parameter, URL userinfo, or path
token; it strips `Proxy-Authorization` and `Authorization` before any upstream request. It decodes the presented value
to bytes, rejects malformed or wrong-length values, and compares all 32 bytes in constant time. A missing or mismatched
token is the proxy's 407 challenge.

**What the token proves, and to whom.** The token is per workspace and authenticates only at that workspace's own
endpoint: the selected listener compares the presented value with its own session's token alone, so a token is worth
nothing at any other endpoint. It is not secret from the workspace's siblings. Seatbelt does not mediate
`kern.procargs2` (04_sandbox.md), so a sandboxed sibling can read another workspace's proxy variables, token included.
What holds is that the read token is unusable: the sibling's profile refuses a connection to another workspace's block
(`EPERM`), and the sibling's own endpoint answers another workspace's token with 407. Another local uid sees no start
environment of this user's processes (04_sandbox.md), and reaches a loopback listener only to get 407 without this
workspace's token. An unsandboxed process of the owning uid can read `.cowshed/token` and reach the listener: that is
the owner's own authority, not an attack, and is out of scope. If that ever stops being acceptable, the remedy is a
separate uid for the gateway and its workspaces. The token is never exported bare: no job environment and no
`.cowshed/env` carries `COWSHED_WORKSPACE_TOKEN` (03_caches.md), and `.cowshed/workspace.json` is what marks a
workspace.

Create and fork mint a token. On Linux, as on macOS, a detached workspace's session is removed by its project's next
reconcile and installed again by the reconcile that precedes an attached workspace's exec; there the removal closes the
session's gateway connections and unlinks its socket without rotating persistent authority, and the install binds the
socket again. Between the two a job's connector finds a gateway that is not listening, exactly as a client finds a proxy
that is down. A socket file a gateway that did not exit cleanly left behind answers nothing (`ECONNREFUSED`) and is
replaced by the next install at its path; one whose workspace has since been detached stays as an unanswered file until
that incarnation attaches again [open]. Remove uninstalls the session with its listener, so the removed workspace's
token authenticates nowhere, including at a later workspace given the freed block, which mints its own. A policy miss
after successful endpoint and token authentication is 403 with a machine-parsable grant hint naming both remedies, the
standing one first: `cowshed grant --project-wide --egress <host>` (every workspace of the project) or
`cowshed grant <ws> --egress <host>` (that workspace). The hint names the bare canonical DNS name or IP address, never a
CONNECT authority: the grant host grammar is shared with grant admission and exec (04_sandbox.md).

Main is a first-class data-plane client with identical platform wiring and policy. Gateway startup and absence are
covered under "Availability and offline behavior".

## The installed cowshed

The gateway daemon and the `cowshed` an operator types are one artifact: the installed cowshed, under
`~/Library/Application Support/dev.cowshed/bin`, on the volume that carries `~/Library/LaunchAgents` itself, so launchd
reaches it after a reboot whatever volume the build came from (a workspace image, the nix store, a checkout).

| Name in `bin`            | What it is                                                                                     |
| ------------------------ | ---------------------------------------------------------------------------------------------- |
| `cowshed`                | The stable name: a symbolic link saying `cowshed-<sha256>`, relative to `bin`.                 |
| `cowshed-<sha256>`       | A stored copy, named for the SHA-256 of its bytes (64 lowercase hex digits), mode 0755.        |
| `cowshed-<sha256>.build` | That copy's build record, JSON `{"commit","commitTime"}`, written by a build that records one. |
| `nx-cache-server`        | The Nx cache server's stable name, a link to its own stored copy `nx-cache-server-<sha256>`.   |
| `cowshed-helper`         | The ZFS root helper's stable name, a link to its own stored copy `cowshed-helper-<sha256>`.    |
| `cowshed-gateway-host`   | The program launchd runs for the gateway: a copy of the build, signed ("The gateway host").    |

`cowshed-source`, one level up beside `bin`, records the path the current install came from and its package version.
`install.lock`, beside it, is the install slot's lock (below); it is never removed. Nothing in cowshed's installed `bin`
answers to `cargo`: the project shell owns Cargo routing (11_shell.md, "Canonical mbx environment"). An install removes
only a `cargo` link owned by cowshed, one naming the stable cowshed or a stored cowshed copy. A foreign file or link
there is refused by name and left untouched.

**The root helper is installed with the build, never made root's by it.** Every install (`setup`, `gateway start`)
copies the `cowshed-helper` beside the build into `bin` the same content-addressed way, as the user's own file at mode
0755, and a build with none beside it is refused by name before the stable name moves. No install sets a setuid bit or
writes sudoers on any platform: what lets the helper act as root is one root step, which `setup` names and proves for
every ZFS root the host serves (09_substrates.md, "Install and privilege"): on Linux a command the operator runs as
root, on macOS an action of setup's own administrator authorization. A host that serves no ZFS root never runs it.

**The Nx cache server is JavaScript run by the shell's `bun`** (the owner's rulings, 2026-10-17 and 2026-10-18). Neither
`@smoothbricks/cowshed` nor `@smoothbricks/nx-cache-server` ships a compiled server or an interpreter. An install copies
the build's server bundle into `bin` the same content-addressed way: for a distribution
(`<package>/dist/bin/<platform>/cowshed`) it is
`node_modules/@smoothbricks/nx-cache-server/dist/server/nx-cache-server.js`, resolved as Node resolves the dependency
from the package and then each ancestor (an isolated Bun store, a hoisted install and a checkout's workspace link
alike); for a build the slot already holds it is the slot's own `nx-cache-server`. A build with neither is refused by
name before anything changes. The gateway agent's plist sets `PATH` to the directory of the first `bun` on the
installing shell's `PATH`, ahead of launchd's default `/usr/bin:/bin:/usr/sbin:/sbin`, **named as a profile nix or
devenv keeps, never as a `/nix/store` path** (the owner's rulings, 2026-10-18 and 2026-10-19). A plist outlives the
shell that wrote it and nothing roots a store path for it, so after a devenv update and a nix GC a recorded store path
is gone and every backend start fails. The entry is kept as `PATH` spells it, links unresolved — a nix profile's `bin`
such as `/etc/profiles/per-user/<user>/bin`, or a devenv `.devenv/profile/bin` — so the agent follows the profile when
it is re-pointed. A devenv shell puts its own profile on `PATH` as the immutable store path it evaluated
(`DEVENV_PROFILE`); that entry is recorded as `$DEVENV_DOTFILE/profile/bin`, the link devenv re-points on each
activation and keeps alive through the `.devenv/gc` root it registers. Any other `/nix/store` entry is refused, as is a
shell with no `bun`; both refusals name the setup step, and nothing beside cowshed stands in. Setup runs from main's
devenv shell: a shed's profile link disappears with the shed. The daemon starts each project's backend as
`<bun on its PATH> <bin/nx-cache-server> --exit-on-stdin-eof`; a recorded profile that no longer holds `bun` (a removed
checkout, a main not yet mounted) fails that start by name, an outage until the next start finds it.

**Content-addressed copies, one moving name.** A copy is written once: the build's bytes go into an exclusive temporary
file in `bin`, are synced, and are renamed to the copy's name. A copy whose bytes and mode already match is never
rewritten, so whatever runs from it runs exactly that build for as long as it exists. The stable name moves from one
whole build to the next in one rename of a temporary link, so launchd, which restarts a `KeepAlive` service the moment
it exits, never finds a half-written binary or a missing name there. The gateway plist names the gateway host and, as
its child, the stable name, so the plist never changes with the build; an install moves the link and restarts the agent
onto it. Installing a build the stable name already runs changes nothing.

**The gateway host.** launchd runs `bin/cowshed-gateway-host __gateway-host <bin/cowshed> gateway run`. The host spawns
its arguments as its child, passes the child SIGTERM, SIGINT, SIGHUP and SIGQUIT, and exits as the child did — its exit
code, or death by its signal — and does nothing else: it keeps no state and restarts nothing, since launchd's
`KeepAlive` restarts the pair. The child stays in the host's process group, so launchd's teardown of the job reaches it
even when the host itself is killed. The host spawns and never execs, because after an exec the process would carry the
new image's path and signature.

It exists for macOS's first-launch scan: macOS assesses each new executable on its first launch and charges the wait to
the run's responsible process. A launchd job is its own responsible process and everything it starts inherits that, so
the host is the responsible process of the daemon, every workspace supervisor and every workspace job, `--host` gates
included. A Developer Tools entry exempts a responsible process and its descendants, and tccd keys a non-bundle client's
entry to its resolved path and its designated requirement, not to a signing identity alone
(anthropics/claude-code#85586: "tccd records the grant by path, not by code signature"; abhaymettu/tcc-helper: "macOS
keys a TCC grant to the resolved binary path plus its code signature"). The daemon's own path is its content-addressed
copy, new with every build, and an ad-hoc signature's requirement is its cdhash, so neither can hold the entry. The host
holds both still. Its path is fixed, and every install signs it with the user's cowshed code-signing identity: a
self-signed P-256 certificate named `cowshed gateway host` (keyUsage digitalSignature, extended key usage codeSigning)
in cowshed's own keychain `~/Library/Keychains/cowshed-signing.keychain`, made by the first install that finds none,
with no authorization and no prompt. That keychain has the empty password, never locks by time or sleep, and is appended
to the user's keychain search list, the only place `codesign --sign` looks; setup unlocks it with that password before
signing. The key is imported with an access list naming `codesign` and its partition list set with the keychain's
password, so signing raises no dialog either. The login keychain is never written: a key imported there carries
`security`'s partition, `codesign` then raises a keychain dialog (observed on macOS 26.6), and setting its partition
list needs the login password. The empty password protects nothing a same-user process could not already do through
`codesign`. The certificate is never trusted for code signing: trusting it needs an authorization, and neither
`codesign` nor a `certificate leaf` requirement needs trust. The host's designated requirement is
`identifier "dev.cowshed.gateway-host" and certificate leaf = H"<certificate sha1>"`, the same for every build. Two
identities of that name refuse the install by name rather than choose; uninstall leaves the identity in the keychain,
since the Developer Tools entry names it.

An install that moves the stable name to another build rewrites the host: the build is copied into a temporary file in
`bin`, signed there, synced and renamed over the host, so the host is always one whole signed file. Any install or setup
that finds the host absent, or not satisfying that requirement, rewrites it the same way, without a restart: launchd
runs the rewritten file at its next start. Otherwise the host is left as it is. A running host keeps the file it started
from. The one step that completes the exemption is the operator's, one administrator authorization once per host: System
Settings → Privacy & Security → Developer Tools → + →
`~/Library/Application Support/dev.cowshed/bin/cowshed-gateway-host` (⇧⌘G takes the path). The entry applies only to a
gateway host started after it was added: macOS judges a process's exemption when it starts, so the running host, and
every job under it, stays charged until the gateway restarts — `launchctl kickstart -k gui/<uid>/dev.cowshed.gateway`,
or `cowshed gateway start`, which restarts the agent onto the installed build and refuses while a land or gate runs. No
install can take the step, so none raises it; `cowshed doctor` reports whether it holds (06_cli.md,
`first-launch-scan`).

**The `PATH` entry.** `setup` points the first `cowshed` on the operator's `PATH` at the stable name: the first absolute
`PATH` directory holding a symbolic link or an executable file of that name. A symbolic link — what `bun link`,
`bun add --global` or a link made by hand leaves — is replaced by a link saying the stable path, unless it already
resolves to it (judged by where both end, so the operator's own chain of links to it is left alone). A program that is
not a link is not cowshed's to replace: setup reports it, with `ln -sf '<stable path>' '<entry>'` as the hint, and the
same hint follows a link it could not replace. With no `cowshed` on `PATH` the hint is
`ln -s '<stable path>' <a directory on your PATH>/cowshed`.

**One artifact.** The daemon runs the stable name and the typed `cowshed` reaches it, so they are the same bytes, and
only an install changes them: `setup`, or `gateway start`, which installs the running build the same way but leaves the
`PATH` entry alone. A rebuild in a checkout changes nothing on `PATH` until a setup runs from that build. This exists
because `~/.bun/bin/cowshed` was once a hand-made link to a checkout's `packages/6-platform/cowshed/bin/cowshed`, the
launcher that runs that checkout's build (06_cli.md "Launcher"): every rebuild there changed the CLI every agent used
while the daemon kept the build setup had installed, the daemon then refused the CLI's verbs ("the cowshed daemon is
build X; this cowshed is build Y", 11_shell.md), and a removal refused half-way failed its own state restoration too.

`cowshed setup` typed at a shell therefore runs the installed copy itself, and installs nothing: it says so, and names
the remedy. To install another build, run that build's own binary by its path — a release build's
`dist/bin/<platform>/cowshed setup`; a checkout's `packages/6-platform/cowshed/bin/cowshed` runs its development build,
which setup refuses (06_cli.md "Launcher"). Such a run still repairs everything else, the plist included, and restarts a
gateway that answers while running other bytes than the build it leaves installed (status `executableSha256`): launchd
keeps a running process whatever the stable name now says, so this is what ends the disagreement the build refusal
names.

**Install order and rollback.** Every install holds the install slot (below). An install that replaces the running build
refuses a debug build and a build that does not contain the installed one (below) before anything is installed. With the
gateway agent installed it then writes the plist if it changed, and retains the previous build: when the stable name is
a link, the copy it names is already stored; when it is the plain binary the layout before content-addressed copies
left, that binary is first stored under its own digest through the same copy and rename. It stores the new copy, moves
the stable name, records the source and the build record, and activates the agent. A failed activation points the stable
name back at the retained copy, records `cowshed-source` as restored, and loads the agent again; the error says what
failed and whether the restore and the reload did. The reload takes the one step what launchd holds allows: an agent it
does not hold is bootstrapped from its plist, since `kickstart` answers it "Could not find service" (exit 113); one it
holds is kickstarted; one whose bootout went overdue (below) is left alone and named, since a kickstart of a job still
in teardown is launchctl 37, "operation already in progress". A first install has nothing to roll back to and keeps its
copy. A setup on a host with no gateway agent installs the same way without the activation. Setup installs only after
its storage repair succeeded.

**A restart waits for the old gateway's exit, within launchd's own bound.** An activation that boots the agent out (a
changed plist, a daemon running other bytes) and `gateway stop` wait until the old daemon has exited — the kernel's
`NOTE_EXIT`, watched from before the bootout signals it, which it posts once the process has released every descriptor,
its listeners included — and launchd no longer holds the job. The pid launchd holds is the gateway host's, which exits
only after the daemon, its child, has, so the host's `NOTE_EXIT` is the daemon's. launchd SIGKILLs a process its
bootout's SIGTERM has not ended at the agent's exit timeout, so that is the only bound: the exit timeout of the
definition launchd loaded, read from `launchctl print`, plus 1 s its unload may trail its kill by. Past it the bootout
is overdue, whatever `launchctl bootout` itself answered (it can exit non-zero while launchd tears the job down; its
answer is kept as context): an `environment-missing` error naming what is left — the pid that has not exited, or the job
launchd still holds — with the bootstrap that loads the agent once that has gone, and a restore never kickstarts it. The
gateway plist states `ExitTimeOut` 30 s (`GATEWAY_EXIT_TIMEOUT`), and the daemon's drain force-stops what it accepted
after 20 s (`GATEWAY_DRAIN_WITHIN`), so the drain, its force stop, its reap of the Nx backends ("Deadlines") and the
audit flush finish before launchd's kill. Measured 2026-10-22: launchd's default exit timeout is 5 s; the plist stated
none, so a bootout SIGKILLed a draining gateway 5.03 s after its SIGTERM, while the install's own wait, a fixed 5 s,
gave up 0.03 s earlier and reported the bootout stuck; its restore then kickstarted the job still in teardown (launchctl
37), and launchd dropped it a moment later, leaving the host with no gateway.

**On Linux the service manager is systemd's user manager.** The installed cowshed, its `bin` and the daemon's log are at
the same paths under the home, and everything above holds with these substitutions. The definition is the unit
`~/.config/systemd/user/<label>.service` (mode 0600, published through the same temporary-file rename); that directory
is made 0755 with its parents when missing and is otherwise left as it is. Nothing is signed: there is no keychain, no
identity and no `codesign`, the gateway host is a plain copy of the build, rewritten when the stable name moves to
another build or the host is gone, and no first-launch probe runs — the daemon serves none, and `cowshed doctor`
launches nothing and asks the gateway for nothing, so its reading is that of an exempt host. The unit:

| Unit key                                                      | Why                                                                                                                                                                                                                                                                                                                                                   |
| ------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Requires=<label>-jobs.service`, `After=<label>-jobs.service` | Starts the companion delegated cgroup holder unit (`<label>-jobs.service`) before the gateway and leaves it running untouched across gateway upgrades and restarts.                                                                                                                                                                                   |
| `ExecStart=`                                                  | The argv launchd's `ProgramArguments` is: the gateway host, `__gateway-host`, the stable name, `gateway run`. Each argument is double-quoted, with `\`, `"`, `%` (as `%%`) and `$` (as `$$`) escaped.                                                                                                                                                 |
| `Type=exec`                                                   | A start has succeeded once the host runs, so a bootstrap reports a host that cannot be executed.                                                                                                                                                                                                                                                      |
| `Restart=always`, `RestartSec=1`, `StartLimitIntervalSec=0`   | `KeepAlive`: the manager starts the pair again whenever it exits, however often.                                                                                                                                                                                                                                                                      |
| `TimeoutStopSec=30`                                           | `ExitTimeOut` (`GATEWAY_EXIT_TIMEOUT`): the manager SIGKILLs the host that long after a stop's SIGTERM, so the drain's 20 s force stop finishes first.                                                                                                                                                                                                |
| `KillMode=process`                                            | A stop signals the host only, which passes SIGTERM to the daemon. The kernel ends the daemon of a host killed at that timeout.                                                                                                                                                                                                                        |
| `Environment="PATH=…"`                                        | The `bun` directory setup found, then the user manager's own default (`/run/wrappers/bin`, the user's and the default nix profiles spelt with the specifiers `%h` and `%u`, `/run/current-system/sw/bin`), then `/usr/local/bin:/usr/bin:/bin`. A unit that states `PATH` replaces the manager's.                                                     |
| `Environment="CREDENTIALS_DIRECTORY=…"`                       | `~/.local/share/cowshed/credentials`, where the gateway's credential provider reads its records; it refuses to start without the variable.                                                                                                                                                                                                            |
| `Environment="COWSHED_CGROUP_UNIT=<label>-jobs.service"`      | Names the sibling delegated jobs unit so workspace supervisors move themselves into `<label>-jobs.service/controller` at startup and place all job cgroups under `<label>-jobs.service/{gate,interactive,background}/`, keeping the gateway unit free of delegated sub-cgroups so systemd restarts and crash recoveries never collide with live jobs. |
| `StandardError=append:…`                                      | `~/.local/state/cowshed/logs/daemon-stderr.log` (macOS `StandardErrorPath` uses `~/Library/Logs/cowshed/daemon-stderr.log`).                                                                                                                                                                                                                          |
| `LimitNOFILE=245760:infinity`                                 | "Placement and identity".                                                                                                                                                                                                                                                                                                                             |

The companion `<label>-jobs.service` runs `bin/cowshed-gateway-host __cgroup-holder` (a single-threaded `sigwait` loop)
with `Type=exec`, `Restart=always`, `KillMode=process`, `Delegate=cpu memory io pids`, and
`DelegateSubgroup=controller`. Because it owns the delegated cgroup subtree separately from `<label>.service`, workspace
supervisors and their jobs outlast every gateway restart, upgrade, and crash.

The daemon is the host's child, and between fork and exec it asks the kernel for SIGKILL at its parent's death
(`PR_SET_PDEATHSIG`). The manager's SIGKILL of the host at the stop timeout therefore ends the pair, as launchd's kill
of the job's process group does, and no daemon outlives its host holding the control socket.

systemd makes neither the log's directory (a unit whose `append:` path has no parent fails every start) nor the
credentials directory, so an install makes both, mode 0700, before it activates the agent, and a setup that finds one
missing makes it without a restart. Each lifecycle step is one `systemctl --user` call on the unit, under the bound of
the launchctl call it stands for ("Deadlines"):

| Step      | Call                                                                                          | What it guarantees                                                                                                                                                                             |
| --------- | --------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| bootstrap | `enable --now <unit>`                                                                         | The manager reloads, so it reads the unit just written; it starts the unit, and starts it at every login.                                                                                      |
| bootout   | `disable --now <unit>`                                                                        | The unit is no longer started at login, and the call returns once its stop job has ended. The install still watches the host's exit in the kernel and reads the status until the unit is gone. |
| kickstart | `restart <unit>`                                                                              | The definition the manager loaded is stopped and started again; a rewritten unit is read only by a bootstrap.                                                                                  |
| print     | `show <unit> --property=LoadState,ActiveState,SubState,UnitFileState,MainPID,TimeoutStopUSec` | Exit 0 whatever the unit's state, which the properties say.                                                                                                                                    |

The manager holds the unit — launchd's "loaded" — while `ActiveState` is `active`, `activating`, `deactivating`,
`reloading` or `refreshing`, or `UnitFileState` is `enabled`: a unit that is enabled and stopped is still booted out, so
its `default.target.wants` link never outlives its file. Any other exit of `systemctl`, and an answer with no
`ActiveState`, is an error and never "not loaded". `MainPID` is the gateway host (`0` between two runs) and
`TimeoutStopUSec` the exit timeout of the definition the manager loaded; `infinity` there is refused, since a stop with
no bound has no deadline to wait within. `gateway stop` and `setup --uninstall` boot the unit out and then remove its
file.

**An install refuses while an unfenced land runs.** Activating the agent restarts a gateway that runs, and so does the
host move inside `setup`, and `cowshed gateway stop` ends it altogether. A resumable land turn survives a planned
restart by fencing within one heartbeat (`HEARTBEAT`, 5 s) before the gateway drains ("The read fences the turns", "Land
turns"), so an install never waits for a land's gate to end (the owner's ruling, 2026-11-25; recorded 2026-11-25: two
post-land installs each waited 50+ minutes for another repository's land gate). Only an **unfenced** turn — a legacy
caller predating resumable turns, or a resumable holder that did not acknowledge its fence within one heartbeat — would
be cut by a restart. So an install — holding the slot, after its build refusals and before it installs anything that
would restart a gateway that answers `status` — refuses with `Conflict`, naming each unfenced blocker (its workspace,
ticket and pid). It never waits for them under the slot: an install that waits for the land turns to fence does so
before it takes the slot, in its order among the lands, and runs `setup` once the gateway has fenced the turns for it
("The read fences the turns"). `cowshed gateway stop`, which stops the gateway instead of restarting it, still refuses
while any land holds a turn, fenced or not. The refused install copies, moves and restarts nothing, so the installed
cowshed and the running gateway stay as they were; `setup`'s storage repair, which runs before its install
(setup_service order: volumes, owner markers, mains, git identity, then the service refresh), stays done. The hint is to
rerun once the unfenced land has ended, and `cowshed gateway status` lists the turns. A queued land behind an unfenced
holder runs nothing yet and is not named: its unfenced holder already refuses the install (`one_holder`, "Land-turn
laws"), and the read fences only when every ticket in every queue is fenced (`fence_only_when_all_fenced`). A land that
has no ticket yet — between two of its invocations, or in its preflight — is in no queue, and nothing here sees it. A
land that asks after the read is fenced ("The read fences the turns", below). A gateway that does not answer
`land-turns`, a build from before them, names no land turn, and the install says so. A gate job that is no land's — a
train's proof, an operator's run — is no blocker: it lives in its workspace supervisor, which a gateway restart leaves
running. An install that restarts nothing (no daemon answers, or the refresh finds the agent current) checks nothing.
This replaces a wait with no deadline for the gates in flight: measured 2026-10-21, it held an install behind a gate of
2 h 26 min until the gate was killed, and operators took to granting installs a window by hand.

<a id="smoo/cowshed!n/read-fences-turns"></a>**The read fences the turns.** The install's read of the land turns and its
restart are two steps, and a land's ask between them is a turn the restart cuts. Recorded 2026-10-28 13:52:39Z
(`lands/8e24efb3….after2.log:77`): a land passed its slot check before an install took the slot, the install read no
turn holder, the land asked its turn and bound its gate, and the install restarted the gateway, whose drain closed the
turn's connection; the land had lost its turn, and sent its gate SIGTERM. A land asks its turn without waiting for the
slot, so no check before the ask closes the gap. So the install reads the turns with the fence,
`{"op":"land-turns","abandonedSinceUnixMs","fence":true}`, over a connection it keeps open, and the gateway's one
land-turn actor answers it in one step: every queue, and, when every ticket in every queue is fenced (including when no
queue has a ticket), `"fenced":true`, every queue then fenced until that connection closes
(`fence_only_when_all_fenced`, `free_read_fences`). A read that finds any unfenced ticket sets no fence
(`"fenced":false`), and the install refuses naming each unfenced holder. An install may instead ask the gateway to fence
live turns for it: `cowshed gateway await-turns -- <cmd…>` asks
`{"op":"land-turns","abandonedSinceUnixMs","fence":"wait"}` over a connection it keeps open. When every ticket in every
queue is already fenced (or no queue has a ticket), the actor fences at once and answers as it answers the read;
otherwise it answers every queue with `"fenced":false`, records the install as waiting and heartbeats while it waits
("Deadlines"), and immediately sends `{"turn":"fence"}` on the connection of every unfenced resumable ticket whose asker
is still live (held and queued alike). A ticket whose asker has already ended or exited (held only by bound commands)
has no live asker to acknowledge and is already fenced. A legacy ticket (asked without `"resumable":true`) is never sent
`{"turn":"fence"}` — an older client treats any unexpected line on a held turn as a lost turn and signals its gate — so
the install still waits for any legacy ticket to end. Each resumable asker finishes any in-flight `bind` or `end` step
and replies `{"step":"fenced"}` within one heartbeat (`HEARTBEAT`, 5 s, "Deadlines"), leaving its running gate or
command untouched; a resumable asker that does not acknowledge within one heartbeat is logged on stderr and stays
unfenced (never restarted under). In the step that leaves every ticket in every queue fenced — the last live asker's
`{"step":"fenced"}`, a departure, or the last unfenced ticket's last bound command exiting — the actor fences every
waiting install and answers each every queue with `"fenced":true`, without waiting for fenced tickets to end
(`install_fenced_when_all_turns_fence`).

While an install waits or a fence holds, an ask follows three cases:

1. **Fence held (`f > 0`).** Every ask from outside every unfenced held turn — bounded or non-bounded — is parked: it is
   answered `{"turn":"fenced"}`, never numbered, and its connection is kept open (`fenced_ask_parked`).
2. **Install waiting with no fence held (`w > 0, f = 0`).** Every non-bounded ask from outside every unfenced held turn
   is parked (`waiting_install_numbers_no_ask`), while a bounded ask (`"class":"bounded"`, "Land turns") from outside is
   numbered at once when some queue (unfenced or fenced) still holds a non-bounded ticket
   (`waiting_install_numbers_a_bounded_ask_behind_a_land`) and parked once only bounded tickets remain, so a waiting
   install waits at most one bound past the last non-bounded ticket (`install_delay_is_one_bound`).
3. **Inside an unfenced held turn.** An ask made inside an unfenced held turn — by that turn's asker before it fences or
   ends its hold, or by a command bound to an unfenced turn, as a land asks its ref turn inside its land turn ("A ref
   turn") — is numbered at once whatever installs wait or fences hold (`held_turn_ask_numbered`); parked, the land and
   the install would each wait for the other with no end. A fenced ticket asks from outside
   (`a_fenced_ticket_asks_from_outside`), and a process a bound command starts holds no turn ("Land turns"), so its ask
   comes from outside and follows cases 1 and 2.

Recorded 2026-11-16: a land that asked its turn during the gate of the land before it held that turn when the earlier
land's install began to wait, its ask for the ref turn was parked behind that install, and neither moved for 24 minutes,
until the land was ended by hand; the install then ran in 40 s. So no non-bounded ask from outside lengthens an
install's wait, and no bounded ask enters once the last non-bounded ticket has left: the install is fenced once every
resumable ticket has fenced within one heartbeat and any legacy ticket (plus any bounded tickets admitted while a
non-bounded ticket remained) has ended (`waiting_install_numbers_no_ask`, `install_delay_is_one_bound`,
`install_fenced_when_all_turns_fence`, "Land-turn laws"). Its command runs under that fence and holds it until it exits:
the after-land install runs `setup` that way, and setup's own read under the slot finds every ticket fenced (a parked
ask is no ticket) and fences again. A waiting install whose connection closes leaves the wait (`TWaitLeave`), and
`{"op":"land-turns-withdraw"}` (`cowshed gateway withdraw-install`) withdraws every install still waiting in the same
actor turn (`TWaitLeave` per waiting install, never touching an install that already holds a fence): the op answers
`{"ok":true,"withdrawnInstalls":[{pid?,waitingUnixMs,waitedMs}]}`, tells each withdrawn waiting install
`{"ok":true,"withdrawn":true,"withdrawnByPid":<pid>}` and closes its connection, and admits parked asks in arrival order
at once once no install waits and no fence holds. A withdrawn `await-turns` runs nothing, writes nothing to stdout,
reports `"the install's wait for the land turns was withdrawn by <pid>; nothing ran"` on stderr and exits 103
(`Conflict` wrapper code); `tooling/land-install.sh` classifies exit 103 with empty stdout as withdrawn and records
`deferred` with its rerun command, exiting 0, so a later rerun re-judges readiness and waits in order again. A gateway
that refuses the waiting form, a build from before it, is said, and the command runs unfenced, its `setup` reading the
turns as before. Recorded 2026-11-10: land 124380eca9's after-land install, which deferred whenever it found a turn held
or queued, deferred at 12:16, 12:48 and 13:17Z, each rerun losing the gap to the next land's ask
(`laws/land_turn_open.bend`). Once no install waits and no fence holds without a restart, the gateway sends
`{"turn":"unfenced"}` to each fenced ticket whose connection is still open so it resumes in place without reconnecting
(`unfence_clears_fenced`), and the parked asks are numbered in the order they arrived, behind every ticket already
queued, each asker told its turn on the connection it asked on (`parked_asks_enter_in_order`). A parked asker —
`land-turn`, a declared land, a ref-turn writer — says it waits behind an install and keeps reading; one whose
connection the gateway closes, as the install's restart drains it, waits for the install slot, as a land step does, and
asks again of the gateway the install leaves, and a fence it meets again is waited for the same way, since only an
install's open connection holds one. An ask whose connection is refused while an install holds the slot waits the same
way. The install holds the read's connection until the restart's drain closes it, which lifts the fence with the gateway
that held it while the drain's handoff snapshot carries every fenced ticket to the replacing gateway ("Land turns"). An
install that restarts nothing after its read lifts the fence before it lets the slot go: it ends the read and waits for
the gateway's end of file, which the gateway writes once the fence is lifted, so no ask made after the slot is free
meets it. `cowshed gateway status` reads the turns without the fence. The model is `laws/install_restart.bend` with
`fenced` set, where fenced tickets survive the restart (`restart_keeps_fenced_tickets`) and resume once the new gateway
serves (`a_fenced_gate_survives_restart_and_resumes`), and no restart cuts a turn (`fenced_restart_never_cuts_a_turn`),
kills an admitted gate (`fenced_restart_never_kills_an_admitted_gate`) or refuses an ask
(`fenced_restart_never_refuses_an_ask`) in any interleaving; its unfenced counterexamples
(`laws/install_restart_open.bend`) are the 2026-10-28 schedule, and the queue's side is in "Land-turn laws".

**A land step waits for an install in progress.** A land is several cowshed commands with none running between them:
measured 2026-10-20, an install found no gate running as a land's first gate ended and restarted the gateway as its host
gate started, and that gate's `cowshed exec` failed with the daemon's socket refusing the connection, failing the land.
So every command a land runs — `exec --class gate`, `rebase` and `land` without `--preflight` — before it asks the
daemon anything, waits for an install that holds the slot ("The install slot", below), saying on stderr that it waits
and for which file, and then holds nothing. A step that waited is still the build it started as, and the daemon that
install left refuses another build. Measured 2026-10-21: a land's gate passed in 1,503 s, its next step waited for an
install, and the daemon refused it by build (exit 4), throwing the green gate away. So a step that waited and is then
refused as another build goes on as the installed cowshed: it execs, in place, the stored copy the stable name says once
the install is done, with its own arguments, keeping its pid, working directory, environment and descriptors, and says
so on stderr. A step that did not wait, or a refusal of any other kind, is returned as it is. That covers more than the
wait: what the stable name names is read as a land step begins, and any land step refused as another build once an
install has replaced that copy goes on as the installed cowshed the same way; one that goes on reads the stable name
afresh, so it never goes on as the same copy twice. The stretch of a declared land before its turn — from the step's
start to its ask — may meet a daemon that became another build: a daemon of another build would refuse the land at its
first supervisor, after its fast-forward, so a declared land asks the daemon's build once it holds its turn
(`require_same_build`) and, when it is another, ends its turn before anything moves and goes on as the installed
cowshed, which lands from its preflight again
(`directory_a_declared_land_whose_daemon_became_another_build_before_its_turn_moves_nothing_substrate_lifecycle`). An
install can also restart the gateway onto another build _during_ a held turn once the turn has fenced ("The read fences
the turns"). **Throughput first:** the declared gate proved the repository's tree, and the cowshed build that runs step
5 (fast-forward, build-volume adoption, target shell refresh and retire) does not change what was proven, so re-running
a full gate for a daemon upgrade is redone work. Therefore, after a resume that crossed a build change (discovered once
the gate passes and before step 5's fast-forward), the land runs the installed cowshed's step 5 as a **bound child of
its held turn** (`bind_at_exec`), passing the land's recorded proof (the gated head and its verdict) explicitly; that
child never re-derives the proof. If the installed build refuses that proof's format, it refuses by name and the land
fails closed through the lost-turn path; it never silently re-gates (02_workspaces.md "A declared land", step 5). A
daemon connection refused later in the step, while an install holds the slot, is that install restarting the daemon — a
positive signal — so it waits for the install and connects once more to the daemon the install started; a refusal with
no install holding the slot is returned as it is. An install that restarted the gateway — `gateway start` and `setup`'s
refresh alike — holds the slot until that gateway serves: its control socket answers from the installed bytes, its
startup pass is over and it is not draining, the wait `gateway start` reports. Releasing the slot at the restart is not
enough: measured 2026-10-20, `setup` restarted the gateway and released the slot at once, and the land step that had
waited on it found the daemon's socket refusing the connection, failing a land whose gate had passed. A land step never
holds the slot for its run: it did once, and an install then waited on every land step in flight, between its gates as
well as during them. A job in flight lives in its workspace supervisor, which a gateway restart leaves running; what a
restart breaks is a new connection to the daemon, and that is what waits. An exec in flight reaches its job through the
supervisor's socket alone once the job is admitted, and the manager starts the supervisor in a session of its own, so an
exec running across a restart ends with its output and status delivered, and the next gateway recovers the supervisor
and serves its next ensure from it
(`host_controller_an_exec_runs_across_a_gateway_restart_and_its_end_reaches_its_client`, which also drains it as an
install's gateway of another build does). The guard against a restart cutting a land between its commands is the land's
fenced, resumable turn, and the guard against a restart between an install's read of the turns and a land's ask is the
read's fence ("The read fences the turns"). Status reads the slot without taking it.

**An install needs no manual pause.** Resumable held and queued turns fence within one heartbeat and survive the restart
with their gates running, an exec in flight survives a restart with its result delivered, and a land the install
overtook before its turn ends its turn unmoved and goes on as the installed cowshed ("A land step waits for an install
in progress"). So the after-land install waits for the turns to fence in its order, before the slot, and runs once the
gateway has fenced them for it ("The read fences the turns"), with no announcement, and records itself as an `installed`
event in the land's `lands.log` (02_workspaces.md, "A declared land", step 6). An after-land submit refused as another
build after an install replaced the stable name goes on as the installed cowshed over the written request ("A land step
waits for an install in progress"); any other refusal, or a failed hand-off, is named in `push-failed` with the command
to run by hand.

`land --preflight` only reads the pre-check fences (02_workspaces.md): it is not a land step, waits for no install,
requires no matching daemon build and never re-execs the installed cowshed.

<a id="smoo/cowshed!n/land-installs-after-turn"></a>**A land installs its own cowshed after its turn.** A land that
changed cowshed, or a project it depends on (Nx's affected set over the land's commits, and the root `Cargo.lock`, which
Nx attributes to the root project alone), leaves the host running the build before it, and installs that build after its
own turn ends rather than inside it: an install refuses while an unfenced land holds its turn, and running the build
outside the turn ensures the next land does not wait for it. `tooling/land-install.sh <before> <head>` therefore runs
once the turn has ended, and takes no land turn of its own: the land never waits for its after commands, so an install
that held the turn would make the next land wait for its build (02_workspaces.md "A declared land", step 6). It builds
the release CLI (`cli-arm64-macos` or `cli-x64-macos`, `production`) and the Nx cache server bundle in the stable build
shed `land-install`, through `cowshed exec --host`. The shed is forked once (`cowshed fork --ref`), and every later
install re-points it to `<head>` with `cowshed rebase land-install --onto <head>`, which refuses a dirty tree by name;
the install is then recorded `failed` naming why, and so is a head the shed already stands past, because a rebase never
moves a shed back. A re-point can change the shed's `.envrc`, which direnv trusts by path and content, so before the
build the install applies the rule the land gate applies to a workspace's (`tooling/land-envrc.sh`): an `.envrc`
byte-identical to main's approved one is approved with `direnv allow`, one the operator already approved by hand runs as
it is, and any other is recorded `failed` naming the file and the `direnv allow` that approves it, and nothing is built.
The shed is never removed, so its build volume stays warm and every release build after the first is incremental, and an
install needs neither a fork nor an `rm`. Building there, main stands still, no land's fast-forward or build races it,
and no land waits for it. Readiness, which is no other install holding the install slot, is judged before the build, by
the installed cowshed's `gateway status`, and again before `setup`: an install that is not ready builds nothing, and is
deferred (unverified, when the status cannot be read) with the command that reruns the script. A land turn held or
queued is no reason to defer: the install waits for it in order (below). It stages both from the shed's outputs in
`.cache/cowshed-release/<head>/` laid out as a distribution (`<package>/dist/bin/<platform>/cowshed` with the root
helper `cowshed-helper` beside it, without which setup installs nothing (09_substrates.md, "Install and privilege"), the
server under `<package>/node_modules`, where setup looks for it): the debug build every land replays into `dist/bin`
replaces the release binary there, and a stage is the copy whose path an operator is told to run until three newer
stages exist, each newer install superseding it. The shed's re-point, build and stage run under the release lock
(`.cache/cowshed-release.lock`), which orders installs as the install slot does: no land turn orders two after-jobs, so
a second install waits in line for the first, never moves the shared shed under its build, and finds the stage already
whole when the first built its head; only after-jobs take it, so no land waits on it, and removing the `*.partial` a
crashed run left is safe only under that lock. It asks the staged build's `doctor` whether `setup` would raise the
administrator authorization (its host-storage findings come from the plan setup executes, and it errs toward asking) and
`gateway status` whether another install holds the install slot. It runs the staged `setup` once, in main's devenv
(setup installs the PATH it runs under, and its discovery runs cargo), only when neither says otherwise, under
`cowshed gateway await-turns`: every resumable land queued when the install asked fences within one heartbeat (and any
legacy non-resumable ticket ends first), a land that asks meanwhile waits behind the install, and `setup` runs once the
gateway has fenced the turns for it ("The read fences the turns"), so a busy land queue cannot starve it and a long gate
does not stall it. A refusal `setup` still answers is an install that took the slot first: the install waits in order
once more, and a second refusal is classified by a fresh status, which names a land turn's holder or another install
holding the slot. Every outcome is one line on stdout,
`<UTC time> <commit> install attended|unverified|deferred|installed|failed|skipped`, and the first three carry the exact
command, which enters that devenv too: to run by hand (`attended`, `unverified`) or to rerun once the named work has
ended (`deferred`); a `failed` setup names the same rerun, whose stage is already whole. The script exits 1 after a
`failed` line and 0 after every other, so the after-land job's `after-exited` record (02_workspaces.md "A declared
land", step 6) says a failed install as failed beside the landed head, which stays landed, and the job runs its next
command and push as it would anyway. An install is deferred only for another install holding the slot or a status it
cannot read; it waits for the land turns in order, before the slot and never under it; the operator's land-status record
holds a deferred install for whoever watches that record. An install the after-step makes is said in the land's own
`lands.log` as well: the after-land job reads the stable name it runs as before and after each after command, and
records an `installed` line carrying the new copy's SHA-256 and its build record's commit (02_workspaces.md "A declared
land", step 6), through the writer of the land's other events. Recorded 2026-11-10 03:14:20Z: a land's after-step
installed cowshed and restarted the gateway, and only that after-step's own log said so.

**An install never refuses a client connection.** A restart closes every workspace listener until the next gateway's
startup pass restores its session (5 s and more), and a stock client cannot wait for that: measured 2026-10-20, an
install restarted the gateway under a shed's Nx build, and Nx read the refused cache connection
(`Failed to send request …/nx/v1/cache/…`) as fatal and failed the build. The carried Nx patch now reads it as a miss
("The client half" under `/nx/v1/cache/{hash}`), which still costs every lookup of that run. No wait can prevent it. Nx
holds nothing between two cache lookups, so no lease or slot shows that it runs, and waiting for all running work would
hold installs back on any busy host. A typed "restarting" error is no answer either, since Nx reads only HTTP statuses.
So the listening sockets outlive the restart. On macOS an install that restarts the gateway — `gateway start` and
`setup`'s refresh alike, not a `--downgrade`, whose older gateway might not take them — serves `listener-handoff.sock`
beside the control socket from before the restart until the restarted gateway serves. The old gateway, as its drain
begins and while it still accepts, gives the install a duplicate of every TCP workspace listener (`SCM_RIGHTS`), and its
drain then answers what it already accepted as before (the Nx route's 404/403). The install's copies keep each port
listening, so the kernel queues a connection made while no gateway runs. The next gateway takes them before it binds
anything ("Startup contract" step 2) and serves each on its restored session (step 4), queued connections included. Only
this user's processes may give or take, and the store deny keeps every sandbox off the socket. Every failure is what a
restart was without the handoff: no install serving the socket, an old gateway that predates the handoff, an install
that dies (the kernel closes its copies), or a failed take, after which the install closes its copies before the new
gateway binds. A gateway that drains with workspace listeners and finds no install serving the handoff — `gateway stop`,
then a fresh start — says on stderr how many it did not carry and why, so the refused connections that follow read as
designed, not as a failed handoff. Linux binds no TCP workspace listener, so it carries none. An exec client of the
replaced build reads its job's end from its own drained supervisor (11_shell.md "Draining a supervisor of another
build").

**Pruning.** After an install succeeds (for the gateway, after its activation), every stored copy and build record but
the new build's and the one it replaced is removed. The replaced build stays one install longer: a workspace supervisor
of that build, still draining its jobs (11_shell.md "Draining a supervisor of another build"), starts the shells those
jobs need from the path it started from. A failed prune is reported on stderr and never fails the install.

**The install slot.** The installed cowshed is one slot, so one install fills it at a time. `setup` (repair and
`--uninstall` alike), `gateway start` and `gateway stop --purge` each take an exclusive `flock(2)` on
`dev.cowshed/install.lock` before they read what is installed, and hold it until the command exits; the kernel drops it
when the process exits or dies, so no crash leaves the slot held. It is the lock `lockf(1)` takes: a second installer
waits in line, says on stderr that it is waiting and for which file, and then judges its build against whatever the
install it waited for left behind, because the judgement below runs after the lock is taken. A host move inside `setup`
restarts the gateway under the slot `setup` already holds. This exists because two workers each built and installed a
cowshed within an hour, neither aware of the other's commits, and nothing serialized who filled the slot.

**A pending install is visible.** `cowshed gateway status` says when an install holds the slot, without taking it from
the install: it tries a shared `flock(2)` on `install.lock` without blocking, which fails exactly while an install holds
it, and lets go at once when it succeeds (an installer arriving in that instant waits for it as for any install, and
says so). Status reports `pendingInstall: true` while the slot is held, absent while it is free; `gateway start`'s own
report, which holds the slot, carries none.

**Land turns.** A repository lands one land at a time, in the order the lands asked (the owner's ruling, 2026-10-18,
keeps the per-repository serialization; FIFO, no priority). A bare `flock(2)` on one lock file serialized lands but
never ordered them: the kernel wakes every waiter when the holder releases and the first to retry wins, so a land asking
at the moment of a release barges ahead of one that has waited for minutes. Measured 2026-10-21: a 72-commit train
queued behind one land, and when it released, a land that had asked after the train took the turn and held it for 36
minutes; the train's only output meanwhile was watchdog `QUEUED` records. So
`cowshed land-turn <repo> --workspace <ws> -- <cmd…>` waits for the repository's turn, runs the command holding it, and
exits with the command's status (128 plus the signal for a signalled one; SIGINT, SIGTERM and SIGHUP are passed on to
the command, and the turn is held until the command really ends).

The live queues are the gateway's state, never `flock(2)` lock files (2026-10-26); across a planned gateway drain,
fenced tickets survive in one atomic handoff snapshot beside the control socket (below). Measured 2026-10-25 and
2026-10-26: with each ticket a file held through an inherited `flock(2)` description, the image cleanup's deletion
children inherited a land's ticket and kept its turn held after the land had ended, `gateway status` listed tickets
whose pids had exited, still locked by whatever had inherited them, and a second land waited 19 s for a `sleep 20` the
first land's command had left running. So a land asks the gateway over a connection of its own to the control socket,
`{"op":"land-turn","repo","workspace","command","class"?,"resumable"?}`. `class`, when present, is `"bounded"`:
`cowshed doc-commit` asks bounded, while a declared land, its ref fence (numbered inside its unfenced held land turn by
`held_turn_ask_numbered`), and `cowshed land-turn` never do. `"resumable":true` opts into fencing and restart survival
(an older client that omits `"resumable"` is treated as `false`: never sent `{"turn":"fence"}`, so an upgrade never
breaks an in-flight legacy land). One actor keeps every repository's queue: it names the asker by the kernel's identity
of the connection's peer (`Life`: pid plus Darwin `p_uniqueid`, or pid plus Linux `/proc/<pid>/stat` `starttime`
verified under its `pidfd`, fenced by the host's boot session), and numbers each ticket itself as the ask reaches it, so
a ticket's number is its place and no ask that arrived later takes the turn ahead of one that arrived first. When a
resumable ticket is numbered, the actor mints a 32-byte cryptographically random resume token (encoded as unpadded
base64url), delivers it once on the asker's first numbered answer (`Held` or `Queued`), and stores only `SHA-256(token)`
in memory and in the handoff snapshot — never on `Ticket`, so neither waiters nor `gateway status` ever see another
land's token. The first ticket of a repository holds its turn. A waiting land is answered
`{"turn":"queued","ticket","holder","ahead"}` when it asks and whenever its queue changes, and
`{"turn":"held","ticket"}` once the turn is its own; an ask from outside every unfenced held turn that meets a fence, or
meets a waiting install without a non-bounded ticket ahead of a bounded ask, is answered `{"turn":"fenced"}` and parked,
then told its turn on that same connection once the gateway numbers it ("The read fences the turns"). A bounded ticket
may stay held for at most the bounded-turn deadline (120 s, "Deadlines") once it takes the turn: at the deadline the
gateway answers `{"turn":"expired","boundMs"}`, closes the connection, and ends the ticket through the lost-turn path
below, so its bound commands receive SIGTERM and are reaped within the reap bound and `cowshed doc-commit` fails naming
the bound. An asker that lies about its class gains at most one bound; its identity stays the kernel peer. A turn is
held by processes, never by descriptors, and for a resumable turn by its asker's kernel identity plus its resume token
rather than by one connection: by its asker until the asker ends its hold (`{"step":"end","outcome"}`), closes an
**unfenced** connection or exits, and by each command bound to it (`{"step":"bind","pid"}`, answered
`{"turn":"bound","pid"}`) until that command exits. A command binds itself: its asker arms it so that, between its fork
and its exec, the child writes the bind step naming its own pid on the asker's connection, which it shares until its
exec closes it, and the asker reads the answer once the spawn has returned. No bound command writes before its bind is
answered: it runs only once its asker has read the gateway's answer to that bind, and one the gateway does not bind ends
without running. A command and the hooks it starts can write a turn's state the moment they run, so a command that ran
before the answer could write after the gateway expired the turn at its bind, beside the next holder (smoothbricks CI
2026-12-09: a doc commit's `git commit` moved main's `HEAD` after its bind expired). The gateway reads that step before
the asker's end, which follows it on the connection, and after the asker's exit it reads the connection on to its end of
file, which comes once every copy is closed: so a land killed at any moment after the fork leaves its command holding
the turn, and one killed before it started none (measured 2026-10-26 in review: a land killed between spawning its gate
and binding it left the gate running outside the turn). The gateway watches every one of those exits (`ExitWatch`:
`NOTE_EXIT`, a pidfd), never polls, and follows a bound command across its execs by the kernel's identity of the process
(Darwin's unique id, which an exec keeps while it renews the pid version; Linux's pidfd and `starttime`). A watch that
fails is armed again once, on that same life, never on its bare pid, so a later process given the pid holds nothing; one
that fails again leaves the command holding the turn until the gateway restarts, said on stderr, since a command that
may still run is never taken for exited. The turn passes on once the last holder has ended: the next ticket is told at
once that it holds the turn, each other how many are ahead and who holds it. Nothing a bound command starts holds the
turn, whatever descriptors it inherits. A waiter that leaves, closed unfenced or killed, leaves the queue, and nobody
behind it waits for it. A turn and its resume are asked only over the Unix control socket, whose peer the kernel names;
the gateway refuses either over TCP. A waiting land says on stderr how many lands are ahead and who holds the turn — its
workspace, its pid, the pids of the commands bound to it and when it asked — when it starts waiting, whenever the land
ahead changes, and every 90 s between (the land watchdog's cadence), from the gateway's answers alone, and how long it
waited once the turn is its own. `--gateway-socket <path>` names another gateway's queue than the host's, as for
`disk-command`.

**The bound command's gate.** A bound command starts as its asker's gate and becomes the command only once the asker has
read the gateway's answer to its bind. The gate is the cowshed binary, answering the hidden verb `__bound-gate` first in
its `main`, before anything else touches its environment or descriptors, as `__name-volume`, `__gateway-host` and
`__land-after` are answered: `<cowshed> __bound-gate <go> <report> <program> [argument…]`. `<go>` and `<report>` are the
numbers of the gate's ends of two pipes the asker opened, numbers the asker holds open, so no descriptor the command
inherits can hold them and the gate takes none of a caller's (a `land-turn` command keeps its caller's descriptors). The
asker writes one line to the go pipe once the gateway has bound the gate's pid; the gate reads it, closes the go end,
marks the report end close-on-exec and execs `<program>` as found on the command's own `PATH`. The command keeps its
argv, its whole environment and every descriptor it would inherit without a gate; its ignored signals stay ignored, and
SIGPIPE is at its default, as a spawn leaves it. A gate whose go pipe ends unwritten (its bind refused or expired, or
its asker gone) exits 125 without running anything. One whose exec fails writes the errno to the report pipe and exits
127 when no such program exists, else 126, so the asker tells a command that never started from one that ran, and
`land-turn` says its command did not start (exit 104). The gate is a binary, not a shell: `sh -c` runs a caller's
`$BASH_ENV` and exported functions before its first line, `-p` rewrites an exported `SHELLOPTS`, every shell changes
`SHLVL`, `_` or `PWD`, and dash and mksh take no descriptor above 9 in a redirection. Every process names its gate once,
through `land_turn::name_gate(<absolute path>)`, first naming wins, a second name is refused. The cowshed binary names,
in `dispatch_gate`, its own image, resolved once at startup through every link (`bin/cowshed`) to the content-named file
it started from, so a gate runs the build that started it whatever an install repoints since. A program that links
`cowshed-core` and is not the cowshed binary names another, built from the same `cowshed-core`. A Rust test of
`cowshed-core` names the `cowshed-sandbox-exec` built from the same `cowshed-core`, which answers the verb too
(04_sandbox.md, "The launcher"); one of `cowshed-cli` that serves a land or a doc commit in its own process names the
`cowshed` under test (`CARGO_BIN_EXE_cowshed`); and one of `cowshed-gateway` names `cowshed-gateway-gate`, a binary of
that crate that Cargo builds for its tests and that is the gate and nothing else. A process that named none starts no
bound command: building it fails with an error that says so, and nothing runs ungated in its place. No distribution
carries either test gate.

**Fencing, handoff snapshot and resume.** When an install waits for the turns ("The read fences the turns"), the gateway
sends `{"turn":"fence"}` on every unfenced resumable ticket's connection (held and queued). The asker's `Turn` driver
reads the connection continuously — even while a land runs a step such as `service.land` that does not poll `lost()` —
finishes any in-flight `bind` or `end`, replies `{"step":"fenced"}` within one heartbeat (`HEARTBEAT`, 5 s), and leaves
its running gate or command untouched; any later `bind` or `end` waits until the turn resumes or unfences, and the
gateway refuses a `bind` on a fenced ticket (`fenced_bind_refused`). While fenced on an open connection, the old gateway
heartbeats every `HEARTBEAT` (5 s); if the install lifts its fence without restarting, the old gateway sends
`{"turn":"unfenced"}` and the turn continues on that connection. On a planned gateway drain (`Gateway::drain`), before
control connections are aborted, the land-turn actor freezes — so aborted fenced sockets never trigger `Left` departures
— and writes one atomic handoff snapshot beside the control socket (`<control-socket-dir>/land-turns-handoff.json`, mode
0600 inside the 0700 store directory sandboxes cannot reach, written via temp, `sync_all`, and rename). That snapshot is
the sole authority for re-adoption and records `boot_session`, `numbered`, recent `abandoned`, and every **fenced**
ticket (held and queued) with its `asker_life`, every bound command's `Life`, and `token_sha256`; unfenced tickets are
never snapshotted, so an unexpected crash (SIGKILL) writes nothing. Before accepting on the control socket ("Startup
contract" step 2), the replacing gateway reads the snapshot, discards it if `boot_session` does not match this boot,
unlinks the file immediately after adoption (so a later crash cannot resurrect old tickets), and re-arms `ExitWatch` on
every adopted asker's `Life` and every bound command's `Life` (`Life::exit`, with no spawn and no polling). Any bound
command that exited during the gap (`ProcessExit::Before`) is settled as exited at once; any asker that died during the
gap has its asker hold cleared (`asker = false`), leaving any live bound command holding the turn until its re-armed
`ExitWatch` fires, and abandoning/advancing the queue immediately if none remains.

On the asker's side, when the old gateway closes a fenced connection (EOF), the asker waits for the install slot
(`install.lock`, queued-not-silent, "Deadlines"), then connects to the control socket within `HANDSHAKE` (10 s) and
sends `{"op":"land-turn-resume","ticket":<number>,"token":"<base64url>"}` within `CONTROL` (5 s). The new gateway proves
the presenter is the asker by checking both the Unix socket peer's kernel `Life` against the adopted ticket's
`asker_life` and `SHA-256(token)` against `token_sha256` in constant time; on match it re-attaches the connection,
clears the ticket's fenced state, and answers `{"turn":"resumed","ticket"}` (or `Held`/`Queued` when its queue place
changed during the gap), after which normal `bind`, `end`, and future `fence` steps continue.

**What still counts as a lost turn.** Only a fenced restart preserves a turn: a land loses its turn on an **unfenced**
connection close (a gateway crash or SIGKILL), on a fenced connection whose old gateway falls silent for
`HEARTBEAT_SILENCE` (15 s) before closing or unfencing, on a reconnect that fails once `install.lock` is free
(`BLOCKED`, `HANDSHAKE` 10 s expiry, or `CONTROL`/`HEARTBEAT_SILENCE` expiry), on a `land-turn-resume` refused by the
replacing gateway (missing snapshot, unknown ticket, wrong peer identity, or bad token), or on an installed build
refusing the explicit step-5 proof format after a build-crossing resume ("A land step waits for an install in
progress"). Not knowing whether another land runs is no permission to run beside it. Every holder waits on that loss
beside each command bound to it: `land-turn`, a declared land's gate, `cowshed doc-commit`'s commands and the ref
fence's git are sent SIGTERM and reaped within the reap bound ("Deadlines"), and the step fails with a wrapper exit
code, saying whether the signal reached the command and how it ended. A declared land whose turn is lost starts no
further rebase or gate, stops once a rebase during which it was lost has ended, and one that finds it lost before its
fast-forward never fast-forwards.

`--outside-lock <file>` names the lock file lands took before every caller asked for turns: the head takes it too, as a
held lock (02_workspaces.md "Held locks"), keeping the file, so it excludes a land started that way. A legacy process
outside the queue holding that file may record nothing, so while the head waits it names the processes with the file
open: when it starts waiting and every 90 s after, one census (`build_volume::nx::holders`) gives each one's pid and
command, the head's own descriptor left out. These are open process descriptors, not a proof of lock custody or
authority to signal. A census that finds no other process says so (the holder let go as it looked, or is not this user's
to see), and one that cannot be taken says why. Measured 2026-10-21: a land waited 1002 s for the outside lock having
said once that "a land that did not ask for a turn" held it, naming no process. The census decides nothing: the head
waits for the kernel's lock alone. The wait starts before the first census, on a thread of its own, so no census delays
taking the lock. Measured 2026-10-21 on one fixture (a `lockf -k` holder for 1.5 s, debug builds, a 709-process host, 20
interleaved runs each): without the census the first report came 18 ms after the wait began and the turn 20 ms after the
holder let go (medians); with it, 213 ms and 17 ms, at about 0.11 s of CPU per census.

`land-turn` arms its command to bind itself to the turn as it starts (above), and the command inherits the outside
lock's descriptor, so the kernel keeps that lock until the command, and every process it hands it to, has closed it:
`land-turn` killed alone never lets the next land run beside its command, and the next land takes the turn when the
command exits. A command the gateway refuses to bind is sent SIGTERM and the land fails, so no command runs outside its
turn. The launch boundaries and the git and Nx policies that keep cowshed's own daemons and git's automatic maintenance
out of a held command are specified in 02_workspaces.md "Held locks". A land's turn covers rebase, gate, fast-forward
and adoption, and a declared land (02_workspaces.md "A declared land") takes it in its own process for that span and the
retire that ends it, binding its gate to the turn; the push to a remote runs after the turn ends, since a remote is
never needed to land (the owner's ruling, 2026-10-17). A turn is only as durable as the processes that hold it: a land
that shares its caller's session ends with that session. Measured 2026-10-21: one lander's lands died with its tool
session three times, twice while queued and once mid-gate. So a caller that may go away first starts the land in a
session of its own (`setsid`, output to a file, not its child) and waits on the land's pid; `land-turn` itself never
detaches, since the caller that stays reads its output and its exit status.

**Land-turn laws.** `Turns`, the pure core of the gateway's queues, is the Bend model `laws/land_turn.bend`, and its
laws are this section's contract, proven for every sequence of asks, binds, exits, departures, fences and installs'
waits (`--verdict`):

- **One holder** (`one_holder`): the first ticket of a queue holds its turn and every other ticket waits with no command
  bound to it. No command runs outside its turn, and a queue that holds a ticket is never idle: the turn passes on in
  the input that ends its last holder.
- **First asked, first served** (`fifo`): ticket numbers rise strictly from the holder to the last waiter. Every ticket
  ahead of a land asked before it, so a land's turn wait is the sum of the holds of the lands asked before it and still
  queued; nothing asked after it lengthens that wait.
- **A waiting ticket binds nothing** (`waiting_bind_refused`): a bind of a ticket that does not hold its turn is refused
  and changes no queue.
- **A fenced ticket binds nothing** (`fenced_bind_refused`): a bind of a ticket that has fenced for an install is
  refused and changes no queue until the ticket resumes or unfences.
- **A fenced ask is parked** (`fenced_ask_parked`): an ask from outside every unfenced held turn that meets a fence
  changes no queue, numbers nothing and keeps the fence.
- **A waiting install numbers no non-bounded ask, nor a bounded ask once only bounded tickets remain**
  (`waiting_install_numbers_no_ask`): while an install waits, any non-bounded ask from outside every unfenced held turn
  — and any bounded ask from outside once no non-bounded ticket remains in the queue — is parked and changes no queue.
- **A bounded ask enters behind a land while an install waits** (`waiting_install_numbers_a_bounded_ask_behind_a_land`):
  while an install waits with no fence held and at least one non-bounded ticket (unfenced or fenced) is queued, a
  bounded ask from outside is numbered at once at the back of its queue, leaving the waiting installs and parked asks
  unchanged.
- **An install's remaining wait is at most one bound** (`install_delay_is_one_bound`): once no non-bounded ticket
  remains while an install waits, no ask from outside — bounded or non-bounded — is numbered before the install fences,
  so the install waits at most one bound past the last land ticket.
- **An ask inside an unfenced held turn is numbered** (`held_turn_ask_numbered`): an ask whose asker is inside an
  unfenced held turn enters its queue last, numbered one past the last number given, whatever installs wait or fences
  hold, and changes neither the waiting installs nor the parked asks. The asker of an unfenced ticket that holds its
  turn is inside it until it fences or ends its hold (`the_holder_asks_inside_its_turn`), and so is a command bound to
  an unfenced turn (`a_bound_command_asks_inside_its_turn`); a fenced ticket (`a_fenced_ticket_asks_from_outside`), a
  waiting ticket, and every other process ask from outside.
- **An install is fenced when every live turn has fenced** (`install_fenced_when_all_turns_fence`,
  `install_fenced_when_queue_empties`, `install_fenced_when_the_last_command_exits`): the step that leaves every live
  ticket in every queue fenced — the last live asker's `TFenced`, a departure, or a bound command's exit (including
  emptying the queues) — fences every waiting install without waiting for fenced tickets to end. With
  `waiting_install_numbers_no_ask` and `install_delay_is_one_bound`, an install waits at most one heartbeat for
  resumable tickets to fence (plus any legacy non-resumable ticket and at most one bound past the last legacy land for
  bounded tickets admitted behind it), however many lands ask meanwhile.
- **Parked asks enter in order** (`parked_asks_enter_in_order`): on the lift of the last fence, with no install waiting,
  fenced tickets unmark in place (`unfence_clears_fenced`) and the parked asks are numbered in the order they arrived,
  each one past the last, behind every ticket already queued.
- **A fence only when every turn is fenced** (`fence_only_when_all_fenced`): a fenced read that finds any unfenced
  ticket sets no fence and changes nothing; one that finds every ticket fenced (including an empty queue,
  `free_read_fences`) fences.
- **Definedness** (`ask_enters`): an ask with no install waiting and no fence held enters its queue last, numbered one
  past the last number given.

The open twin is `laws/land_turn_open.bend`: `install_read_holds_back_later_asks`, which an install held back only by
its own read refutes, since the ask after a read that found a ticket is numbered ahead of the install's next read.
`a_reading_install_is_overtaken_by_every_later_ask` computes the recorded schedule of 2026-11-10, three reads none of
which fenced, and `a_waiting_install_is_fenced_after_the_ticket_before_it` the same lands meeting a waiting install
(with `a_held_turn_fences_a_waiting_install_without_ending` showing the turn fencing in place without ending).
`a_land_takes_its_ref_turn_under_a_waiting_install` computes the schedule recorded 2026-11-16 as the queue meets it now:
the land's ask inside its unfenced turn is numbered, the land ends both turns, and that step fences the install.

The gateway's `land_turn::laws` runs the model, emitted to Rust, and `Turns` on the same inputs: the model's enumerated
corpus, its seeded draws and the six repositories' queues recorded from 2026-10-21 to 2026-10-27. After every input it
compares the two queues ticket by ticket, each ticket's asker included, every bind's answer, whether each ask is
numbered or parked, the last number given, the fences, the waiting installs and the parked asks, and checks `one_holder`
and `fifo` on `Turns`' own queue. A change to `Turns` that breaks a law fails there; changing a law is changing this
paragraph.

**A ref turn.** A repository whose main also moves outside its lands (an operator's Markdown commit straight into main)
keeps a second queue beside its land turn, by convention `<repo>.ref`: every writer that moves main's ref outside
cowshed takes it for that move alone (`cowshed land-turn <repo>.ref --workspace <label> -- <commit>`), and a land names
it to `cowshed land --ref-turn <repo>.ref`, which takes it only from re-reading the target head through the fast-forward
(02_workspaces.md "`cowshed land`" step 3). It is a land-turn queue like any other: first asked, first served, the
holder named, held by the land and by the fast-forward's git, which it binds to the turn. A Markdown commit therefore
waits for one fast-forward, never for a land's gate, and never barges. A land takes its land turn first and the ref turn
inside it; a writer that holds the ref turn never asks for the land turn, so the two never deadlock. Nor does an install
that waits for the turns come between them: the land asks its ref turn inside its land turn, so that ask is numbered,
never parked behind the install ("The read fences the turns"). A flock(2) ref lock (`--ref-lock`) orders no waiters: the
kernel wakes them all and the first to retry wins, and it names no holder in order.

**A publish never holds the land turn.** A release workflow that versions, tags and pushes a release commit onto main
from a CI runner (smoothbricks' `publish.yml`) is decoupled from the host's land turn so local `cowshed land` runs never
wait behind a remote release build. Concurrent `workflow_dispatch` runs are serialized by GitHub Actions' `concurrency`
group (`release-${{ github.ref }}`, `cancel-in-progress: false`), and `smoo release dispatch` starts the workflow
directly without `cowshed land-turn` (packages/4-devtools/cli/README.md, `smoo release dispatch`). When a local land
pushes to main while the release builds, `publish.yml`'s bounded push-race retry loop (`smoo release tag` and
`smoo release publish`, `SMOO_RELEASE_PUSH_MAX_ATTEMPTS`) keeps every release tag anchored to the exact validated
release commit whose artifacts were built and tested (packages/4-devtools/cli/PUBLISH.md, "Invariants") while cleanly
reconciling the release branch tip onto the updated remote head and retrying non-fast-forward races; a genuine merge
conflict refuses without publishing. A publish takes no land turn and no ref turn.

**A ticket's life is said.** Measured 2026-10-21: a land queued for 635 s vanished with its agent's session, its log
stopping mid-wait, and nothing recorded it, so it read as running for half an hour while it did not exist. The gateway
says each ticket's life on its stderr log, one line per event: asked (with the workspace, pid, command, and
`, class bounded` when bounded), held (after how long), each command bound, fenced (for an install), adopted (by a
replacing gateway, naming any bound command or asker found already gone), resumed (once its asker re-attached with its
token), unfenced (when an install lifted its fence without restarting), and its end:
`finished: <outcome> after holding the turn <ms> ms` (plus `, class bounded` when bounded) once its asker ended its hold
with how the command ended (`exited <code>`, `killed by signal <n>`, `did not start: <reason>`,
`expired: exceeded bounded-turn deadline (<bound>)`) and every bound command has exited, or `abandoned` (with hold
duration when it had held the turn, and `, class bounded` when bounded) when its asker went without an end:
`it left the queue before its turn`, or `it held the turn, and its asker went without ending it` (cowshed failed, was
killed or crashed, its session gone). The gateway keeps the last 256 abandonments (carried across a planned drain in the
handoff snapshot). `cowshed gateway status` asks it, `{"op":"land-turns","abandonedSinceUnixMs"}`, without setting a
fence, and lists each repository's tickets (the holder first), the tickets abandoned in the last day, every install
currently waiting for the turns to fence (`waitingInstalls?: [{ pid?, waitingUnixMs }]`) and every ask currently parked
behind a waiting install or a fence (`parkedAsks?: [{ repo, workspace, pid, askedUnixMs, command }]`), as
`landTurns: [{ repo, tickets: [{ number, pid, workspace, askedUnixMs, command, bound?, fenced? }], abandoned?: [{ atUnixMs, ticket, reason }] }]`
beside `waitingInstalls?` and `parkedAsks?`, read without taking a turn (never exposing any resume token); in text mode
it prints each waiting install's pid, since when it has waited, how many tickets it waits for and who holds them (with
the `cowshed gateway withdraw-install` hint) and each parked ask's repo, workspace, pid, command and asked time. A
gateway that does not answer `land-turns` lists none, and status says why (`landTurnsError`). A gateway that is not
running holds no turn.

**Build records and the basis.** A release distribution carries its record beside its binary, `<binary>.build`: the JSON
`{"commit","commitTime","sha256"}`, the commit `HEAD` names, that commit's committer time (read from that one commit, so
a shallow clone records it too) and the SHA-256 of the binary it describes. Nothing is compiled into the binary, so
`cowshed:cli-<platform>` is cached by its sources alone and its release build is replayed for every commit that left
them unchanged; the commit is the record's alone. `cowshed:cli-record-<platform>` writes it
(`scripts/release-record.ts`) after that build, keyed on `HEAD` (read with no git configuration, which the sandboxed Nx
daemon cannot open) and on the binary's bytes, so every commit gets its own record in milliseconds while the binary
replays. Its name ends in the platform, so `cli-native`, the aggregate build and the publish jobs run it beside the
binary in the same configuration; `nx run cowshed:cli-native:production` builds this host's release and its record.
Setup reads the record beside the invoking binary (`BuildRecord::beside`) and refuses one whose `sha256` is not the
binary's: it names a commit, just not this build's. A binary with no record beside it — a debug build, a `cargo build`,
a nix build — records nothing. A stored copy in the install slot is described by the record its install wrote beside it
instead, named after its digest. The installing build writes its record beside its stored copy, so the installed build's
record is read from a file and nothing is executed to learn it; a record that cannot be written is said on stderr and
does not fail the install. The time describes a build to a person and never orders two builds: two sibling commits are
ordered by clock, and the later one carries none of the earlier one's fixes.

An install that would replace the installed build is judged by containment. Nothing is judged, and the install proceeds,
when nothing is installed, when the stable name is the plain binary of the old layout, when the installed copy has no
`.build` record (installed before records existed, or by `--downgrade` from a build that records nothing — it names no
commit to keep), when the bytes are the installed bytes, or when the candidate records the installed commit. An
installed record that exists but cannot be read is `Integrity` naming the file, never read as absent: it says a commit
was installed and will not say which. Otherwise the candidate must record a commit, and that commit must be on the
`main` branch of an adopted project's own checkout (the adopted-project registry, read live). That main judges it: every
commit of `<candidate>..<installed>` must be held by the candidate, by ancestry or by patch identity
(`GitRepository::commits_not_held`: `git cherry` equivalence for ordinary commits that change something, and merges that
author nothing). This is an identity question, deliberately not `cowshed rm`'s, which also holds a commit by content
(02_workspaces.md, `rm` step 1): a build that lacks a commit lacks it whatever its tree says, while a workspace whose
change main holds under another commit loses nothing when removed. Main is the authority because it outlives every
workspace: a workspace's commit may be rebased away when it lands and the workspace removed, while main only moves
forward. A rebased or cherry-picked commit, or a squash of one commit, is held by patch identity; a squash of several
commits matches none of them, and is refused naming each.

Every refusal is `Conflict` naming the binary it would have installed and both builds
(`commit <12 hex>, committed <RFC 3339 UTC>`). A candidate that lacks installed commits names each one as
`<12 hex> <subject>`, the first 20 and then `… and <n> more: git log <candidate>..<installed>`. A candidate that records
nothing, one whose commit is on no adopted main (each main and why is named), and one whose comparison git cannot make
(the installed commit absent from that main) are refused too: not knowing is not permission. The hint is "rebase this
build's checkout onto `<installed 12 hex>` (or merge it), rebuild, and run that build's `cowshed setup`;
`cowshed setup --downgrade` from this build installs it anyway and removes what it lacks". `setup` reports it once for
the gateway and the CLI, repairs everything else, and exits non-zero with that `Conflict`; `gateway start` refuses
before it installs anything. `setup --downgrade` installs the invoking build without judging it, and is valid only for a
run that installs: not with `--uninstall` or `--force`. This exists because a guard that compared commit times would
have let a release train's build of a sibling commit replace an installed build carrying a gc fix it lacked, and said
nothing; before that, twice a `cowshed setup` run through a launcher that resolved to a stale checkout build put back a
gateway without a landed feature.

**Uninstall.** `setup --uninstall` and `gateway stop --purge` remove, after the agent is gone, the gateway host and then
the stable name (so nothing launchd could start dangles), then every stored copy with its `.build` record, a `cargo`
link an earlier install planted, and every `cowshed` on `PATH` that is a link saying exactly the stable path — the
entries setup made, and no other link that merely arrives there; a `cargo` no install planted is left as it is. A plain
`gateway stop` keeps all of it: it is host state rather than agent state, and the next `start` is then a plist write.

## Egress modes

Three tiers, never mixed:

- **Public npm reads are anonymous by default.** Every workspace's derived policy includes an intercepted
  `registry.npmjs.org:443` read grant, including fresh workspaces with no project-standing grants. An explicit grant
  matching that host and port replaces the default, including a matching wildcard or opaque grant. Eligible package
  requests use the verified mirror cache without credentials. No HTTP port, alternate registry, private namespace, or
  registry write is implicitly admitted. crates.io, `proxy.golang.org`, and the public checksum database remain
  explicitly granted hosts, intercepted and opaque respectively, never mirrored.
- **Admitted private/credentialed registry routes.** A private upstream would be usable only when a trusted admission
  for the project's stable `repo_id` named the exact registry origin and package scope. The trusted project policy has
  no admission field, so no workspace holds a registry route beyond the anonymous public baseline; repository config
  cannot admit one either. The gateway rejects an unadmitted route before credential lookup.
- **Granted hosts.** `cowshed grant <ws> --egress <host>` defaults to `mode: "intercept"`, which admits `GET` and `HEAD`
  on the whole origin plus `POST` to a path ending in `/git-upload-pack` — git's smart-HTTP fetch, a read git can only
  express as a POST (protocol v2 posts even the ref listing); `git-receive-pack` and every other write are refused.
  `cowshed grant <ws> --egress <host> --opaque` grants the hosts of that invocation as a byte tunnel with host-only
  audit and no injection; a host holds one rule, so granting it again restates its mode. A project's standing egress
  grants (`cowshed grant --project-wide --egress <host> [--opaque]`, 04_sandbox.md) join every workspace's own.
  Unmatched destinations are denied.

## Endpoints (data plane, per-workspace endpoint)

The HTTP URL base is `http://127.0.0.1:<portBlock.base>` on macOS and exactly `http://127.0.0.1:7644` on Linux. No
workspace client is configured for a mirror route: bun (its repository's registry), cargo and Go reach their public
registries through the generic `HTTP_PROXY`/`HTTPS_PROXY` variables (and lowercase equivalents) on `<base>`
(03_caches.md) — intercepted for npm and crates.io, an opaque tunnel for Go, which sends no credential to plain HTTP. On
Linux the trusted connector carries these byte streams to the workspace's Unix socket; clients never speak HTTP over
Unix sockets. Endpoint selection and the token still authenticate every request. A job's environment is one derivation
on both platforms (`workspace_environment`): the four proxy variables are `http://cowshed:<token>@127.0.0.1:<port>` and
`NO_PROXY`/`no_proxy` keep loopback direct, where `<port>` is the base of the workspace's recorded block, or 7644 for a
workspace that records none. `COWSHED_PORT_BASE` and `COWSHED_PORT_BLOCK_SIZE` are exported only for a workspace with a
block; a Linux job has neither, and a value its caller sourced from another workspace's `.cowshed/env` is withheld from
it. `.cowshed/env` follows the same rule, so a Linux workspace's file names `http://127.0.0.1:7644/nx` and no port
block; that address answers only inside a job's namespace, so a host shell outside a job has no Nx remote cache on Linux
[open].

### npm registry mirror — eligible requests to an admitted registry

A read-only package request that an egress grant admits is served through the mirror; nothing else is. Eligible requests
carry no `Authorization` and no query, and have the exact shape of a packument (`/<name>` or `/@scope%2fname`, asked for
as `application/json` or `application/vnd.npm.install-v1+json`) or a tarball (`/<name>/-/<file>.tgz`). Full and compact
packuments have distinct representation cache identities; either index can verify later tarballs without another
metadata fetch. Admin/version endpoints, queries, unsupported/ambiguous Accept, and credentialed requests remain
generic. Anonymous `registry.npmjs.org` is the baseline. Scoped or private origins require a trusted project-policy
admission binding an exact origin to allowed package scopes; only then may the gateway select the matching credential,
and only the longest admitted prefix on that exact origin decides — a scope never crosses origins, and a private origin
has no public baseline behind it. Metadata TTL is 5 minutes. A packument is streamed to the client byte for byte — the
gateway rewrites no tarball URL, buffers none of it, and caps its size nowhere — while the same chunks fill the cache. A
streaming recognizer reads them in that one pass and records, for every `versions.*.dist`, the `dist.integrity` and
`dist.size` of the same-origin tarball path that object names — one path and digest per version, never the document; an
ambiguous document (a duplicate `versions`, `dist`, `tarball`, `integrity` or `size` key, or two expectations for one
path) is refused. Tarballs are content-addressed by that published digest, verified while filling and again on every
cache read, and committed by atomic rename. A tarball request — a lockfile install builds its URL without reading the
packument — takes its expectation from the index of its package's packument, fetched through the same metadata path,
instead of parsing it again. A version the packument does not publish with a SHA-512 or SHA-256 integrity is refused,
never served unverified.

### Cargo and Go — not mirrored

crates.io and the Go module proxy are ordinary granted hosts: cargo reaches `index.crates.io` and `static.crates.io`
through intercepted egress, Go reaches `proxy.golang.org` and `sum.golang.org` through opaque tunnels. Neither is served
from the mirror cache or rewritten, and neither could be a mirror client. Every sandbox builds with one literal
`CARGO_HOME` whose registry is shared host-wide (03_caches.md), cargo names that registry by its index URL (a
per-workspace endpoint would split it), and cargo has no client-side setting for the `dl` of a registry. `cmd/go` sends
credentials only over HTTPS, so it cannot authenticate to a plain-HTTP endpoint. The clients verify what they download
themselves: cargo checks every crate against the index's own `cksum`, and Go checks `.mod` and `.zip` against `go.sum`
or the checksum database and verifies the database's signed tree.

### `/nx/v1/cache/{hash}` — accepted-project Nx artifacts

**This cache is an optimization for cross-shed reuse and never blocks a build.** Every refusal or failure on this route
reaches the client as a miss (`GET` 404) or not-stored (`PUT` 403). The task then runs, or keeps the result it already
produced, exactly as it would with no cache. Stock Nx 24.0.x fails a task on any other status and stock Nx 24.1.1
retries 408, 429 and 5xx per task with warnings (Busy gateway, below), so the gateway never answers or forwards one:
drain, a closed audit sink, a stopped actor, a queue bound, a body timeout and a backend response head that Nx cannot
read are all the method's 404/403. The audit and the log record the cause.

**The client half: an unreachable cache is a miss.** A gateway that cannot answer at all (a stopped listener, a
host-wide stall) answers nothing the route can map. The carried Nx patch (`patches/README.md`, "A remote cache outage is
a miss") makes the client read a refused or dropped connection, a native download/upload timeout, a 408/429/5xx and no
result within 90 s as an outage: the lookup misses, the store is skipped, one line names the server and the cause, and
that process asks the cache nothing more. The 90 s exceed this route's own outage answer (`GatewayTimeouts` connect 5 s
plus response head 60 s), so the gateway's audited miss decides whenever the gateway runs. Every other status Nx reads
as misconfiguration still fails the run.

**No credential: one user, localhost** (the owner's ruling, 2026-10-25). The store is one host directory of one user,
served on loopback. A hash names a task's inputs, so a result stored under it by any shed is as trustworthy as that
shed's own local cache: a task that builds under an input it does not declare poisons the local cache exactly as it
would this one, and the remedy for both is declaring the input (16_build_volumes.md). So the route authenticates
nothing, and no token, principal, transaction or receipt guards it. What it keeps is what correctness needs: project
namespacing, the key charset, atomic first-writer-wins writes, and the eviction bound (03_caches.md, "Nx accepted-task
artifact service").

**Every checkout reads and stores** (the owner's rulings, 2026-10-25 and 2026-11-10). Every checkout reads its project's
results, during ordinary iteration as well as adoption, and stores each result it executed that is worth its bytes. Nx
keeps its local artifact cache and task database private to that checkout (16_build_volumes.md); this route shares
neither path nor live database. The controller wires stock Nx's `NX_SELF_HOSTED_REMOTE_CACHE_SERVER` to `<base>/nx`,
without a trailing slash, beside `NX_SELF_HOSTED_REMOTE_CACHE_STORE_SECONDS_PER_MIB=1`, in every sandboxed job's
environment and (on macOS, where `<base>` is a host-loopback port block; Linux omits them from `.cowshed/env` because
`127.0.0.1:7644` exists only inside a job's private network namespace) in `.cowshed/env` (03_caches.md), and no access
token. The bound is configuration, not authority: the carried Nx 24.1.1 patch makes the client answer a store `false`,
before it builds an archive, unless the task took at least that many seconds per MiB of its outputs, counting at least
one MiB (patches/README.md, "A shed stores what is worth its bytes"; 03_caches.md, "What a checkout stores"). A client
without that change does not read the variable and stores every result it executes, as stock Nx does: a repository on
another declared Nx version is bounded only if it carries the same change, and until it does its workspaces store
without a bound. The gateway stores any `PUT` the route admits. Every supervisor start rewrites `.cowshed/env` whole, so
an existing shed's older file, which exported the retired bearer or the retired `NX_SELF_HOSTED_REMOTE_CACHE_READ_ONLY`
flag and no bound, carries the bound from the first supervisor start of a build that sets it, and direnv reloads it in
the shed's host shells.

The listener or Linux socket selects the workspace, its session selects the project, and only the exact, query-free
`/nx/v1/cache/{hash}` route reaches that project's backend, so a hash in one project never names another project's
archive. A hash is one validated Nx task key: 1-128 characters of `[A-Za-z0-9_-]`, the backend's own key charset. Nx
uses a task's hash verbatim as its cache key, so this admits stock Nx's decimal hash and any hex, decimal or base64url
value an executor's custom hasher returns; it excludes `/`, `\`, `.` and `%`, so a key is never a filesystem path or an
escaped one. A final segment outside it does not name this route and is a 400 `invalid-target`. The gateway forwards
`GET`, `HEAD` and `PUT` to the selected project's backend as the same method on `/v1/cache/{hash}`; any other method is
denied before a backend starts or is waited for. `GET` reads an archive, a use; `HEAD` asks only whether one is held,
possession, which the backend answers from the entry's metadata without reading it or counting it as a use
(03_caches.md, "Nx accepted-task artifact service"). Stock Nx sends only `GET` and `PUT`; a land's publish sends `HEAD`.

**Publication.** `cowshed land`'s own `--check` publishes after every check passes: it attributes each passed check's Nx
run from the run summary the check's Nx wrote (16_build_volumes.md, "Land step 7 source capture"), then runs
`<runtime> - <root> <hashes>`, the runtime of the land's helpers (16_build_volumes.md, Land step 5.3), with
`build_volume/nx_publish.js` on stdin as a gate-class job of the landing workspace. The job stores every attributed task
result from that checkout's own Nx cache through the workspace's own route: local hits as well as executed tasks, since
stock Nx stores only what it executed. It looks the keys up in that cache in chunks of Nx's own batch lookup, then first
asks the store for each key with a `HEAD`, a membership check that is no use of the archive; a key already stored is
counted, never archived or replaced. A missing key's archive is built by the job itself, in the layout the stock native
`HttpRemoteCache.store` writes but at gzip level 1 (03_caches.md, "Nx accepted-task artifact service"), and sent in one
plain `PUT`; a `409` counts as already stored. Nx's own client, under the bound the job also carries, has stored the
results worth their bytes by then, and the publish finds those stored. A task Nx does not cache, or one that failed, is
skipped. The cache never blocks a land: a failed publish is said on stderr with its cause, and the land goes on. A
declared land's gate (02_workspaces.md, "A declared land") uses `@smoothbricks/nx-plugin`'s emitted `smoo-nx-publish`
executable, not a repository-local publisher. It captures each invocation's succeeded hashes before another can
overwrite the summary, whatever the invocation's verdict, and publishes every list it captured before the gate states
its verdict: a red gate publishes each task that succeeded in it as a green gate does, and never one that failed (the
owner's ruling, 2026-11-10; 03_caches.md, "Nx accepted-task artifact service"). The plugin's cached asset producer
packages unchanged bytes from the canonical `build_volume/{cache_adapter.js,nx_publish.js}` sources in its own disjoint
runtime output. A failed publication is a distinct diagnostic with the cause, never a claim that results were stored.
`cache_adapter.js` is the one boundary to the checkout's local Nx cache, whose `DbCache` and native cache are Nx
internals: it declares each Nx version it was read against (23.2.1, 24.0.3, 24.0.6 and 24.1.1) with the layout it relies
on — the checkout's `.nx/workspace-data` and `.nx/cache`, and the archive its native `HttpRemoteCache` stores and
restores — opens the cache through the installed version's entry and checks Nx resolved that layout, and refuses any
other version by name before it loads Nx. So a land publishes from a repository on either version, and an upgrade
requalifies the adapter first.

The existing artifact server is a controller-owned foreground child. The gateway passes `--exit-on-stdin-eof` and
retains the write end of its stdin pipe; EOF drains the server and releases its store lock. A gateway SIGKILL closes
that descriptor in the kernel, so `kill_on_drop` is not the parent-death mechanism. Ordinary standalone server
invocation omits the flag and retains its signal-driven lifecycle. A real kill/reopen proof and a no-flag orphan control
pin this lease.

Before reclaiming staging or serving requests, the backend holds an exclusive nonblocking kernel `flock` on a
persistent, never-unlinked `.owner.lock`. One small `bun:ffi` module calls libc's frozen `flock(int, int)` ABI
(`libc.dylib` on macOS, `libc.so.6` on Linux). The backend owns the `FileHandle` through request drain and cleanup;
SIGKILL releases it in the kernel. `EWOULDBLOCK` is a typed store-locked refusal, other errno is a loud startup failure,
and unavailable FFI has no fallback. A second process must refuse before staging reclamation; kill/reopen and stdin-EOF
proofs pin exclusion and lifetime. Report native macOS proof separately from Linux compile/typecheck coverage.

The gateway preserves the existing self-hosted cache protocol and artifact bytes. `GET` returns 200 for a complete
artifact or 404 for a miss; `HEAD` returns the same 200 (with the archive's length and no body) or 404, and an
unavailable backend's `HEAD` is a miss as its `GET` is; `PUT` returns 200 for a stored archive, 409 for an existing key,
or 403 for a refusal (the backend's full staging budget, or an outage below). An incomplete, interrupted, or evicted
artifact is never a successful empty restore. Project backend lifecycle and bounded eviction belong to 03_caches.md.

**Backend outage.** Before committing a response head, the gateway maps a project's backend startup, health, connect,
handshake or response-head failure, and any upstream status the client cannot read (5xx, or anything but `GET`/`HEAD`
200/404 and `PUT` 200/403/409), to a miss (404) for `GET` and `HEAD` and a refusal (403) for `PUT`. It audits each as
`failed` with classification `nx-backend-unavailable` and logs the cause loudly, naming the upstream status. A startup
or connection refusal forwards no artifact, but an upstream status may arrive after request bytes have already been
sent. An outage is never a successful read: its 404 is not evidence that a hash is absent and never counts as a hit.

**Busy gateway.** Nx requests wait under the gateway's queued-request bounds whether their backend is starting or
`Ready`. A full queue is an audited `limited` `nx-queue-limited` 404/403 and an expired queue wait an audited
`timed-out` `queue-timeout` 404/403, never a 429 or 504. Stock Nx 24.0.x retries no `GET` and reads every status but
`GET` 200/404 and `PUT` 200/403/409 as a fatal misconfiguration (`native/cache/errors.rs` `convert_response_to_error`);
stock Nx 24.1.1 degrades 408, 429 and 5xx per task with retries and warnings while keeping every other unexpected status
fatal. The carried patch latches on the first 408/429/5xx or timeout as the client's own outage ("The client half",
above); every other status stays fatal. So a busy gateway answers what a cache may always answer, not served now, and
records why in its audit. Like an outage, that 404 is not evidence of absence and never counts as a hit. The price is
work, not failure: a lookup wave wider than the queue re-runs its refused tasks, even ones the cache holds, and a
refused `PUT` is not stored. That extra work is the designed cost of a busy gateway, not a regression. Drain and audit
fail-closed keep their own audit status and classification, not a backend outage's, but answer the same 404/403.
Unsupported Nx methods are denied before starting or waiting for a backend.

**Backend lifecycle isolation.** Each repository's backend is supervised by a per-repository lifecycle state
(`Starting`, `Ready`, `Failed { retry_after }`, or `Clearing`) held by the actor; backend startup, readiness waiting and
a store clear run outside it. Concurrent requests for one repository share one start (single-flight). A failed start
records `Failed { retry_after }` with `retry_after` taken from `GatewayTimeouts.connect` (default 5 s); until it
elapses, requests for that repository are refused as in the outage above, without starting another child, and other
repositories are unaffected. If the child exits, the next request replaces it immediately within the same call. A
startup worker's task failure is reported through the same failed-start transition; it cannot leave an unreported
`Starting` state. Cancelling the reporting task also aborts its owned worker. A host-configured backend cannot replace a
gateway-managed live child. Readiness logs the project, address and reclaimed staging-file count, never credentials. A
backend lives with its project's sessions: when the last session of a repository leaves the gateway, the gateway stops
the child it started for it (a start in flight is aborted) and forgets its state, so the next session's first request
starts a new one; a host-configured backend owns no child and stays. Measured 2026-10-19: seven of the gateway's nine
servers served scratch projects that tests had adopted and discarded hours earlier, each running until the gateway
restarted.

**Clearing the store.** `nx-cache-clear` (Control plane, below) moves an idle repository whose backend the gateway
started, failed to start or never started to `Clearing`: the backend stops, the store is cleared under its own lease
(03_caches.md, "Nx accepted-task artifact service"), and the state is forgotten when the clear reports, so the next
request starts a fresh backend. Every request meanwhile is refused as in the outage above, and no start begins. A
repository with an admitted or queued Nx request is refused, naming the work by workspace; one that is `Starting` or
already `Clearing`, or whose backend the host configured, is refused too.

**Outage before and after the response head.** The statuses above apply only before the response head. Once the upstream
commits a success head, the gateway keeps `200` and cannot change it. A body that then fails, times out, or is dropped
ends early, and its audit event is `failed` with classification `nx-transfer-failed`, never a hit or a completed read. A
client must treat a short body as a failed read; the gateway stages and buffers nothing to hide the cut.

**A shed uploads only what is worth its bytes.** Stock Nx 24.0.6's `native/cache/http_remote_cache.rs` has no store
policy: its `store` first builds an in-memory gzip tar archive, then attempts `PUT`, and `skipRemoteCache` disables
reads too. The carried patch's bounded client (Every checkout reads and stores, above) answers a store it refuses before
that archive exists, so a shed's run costs its project cache lookups and one archive and `PUT` per result the bound
keeps. Measure lookups, a checkout's own stores and a land's publication separately (13_telemetry.md).

### `/sim/` — personal-session simulator broker (posture B)

The sandbox-visible grant enum contains only `openurl` and `install`. `openurl` is restricted to URL schemes registered
for the project; `install` accepts drop-directory artifacts only and remains human-gated. Personal-device `list` and
`boot` are dev-side controller operations and are not gateway grant verbs. Dev-side headless simulators are reached
directly. Unknown verbs are rejected before broker forwarding, and every decision is audited.

### `/svc/<name>` — declared host loopback services

Main's `.cowshed.toml` may declare `[gateway.services.<name>]` entries that expose specific host loopback HTTP and
WebSocket services into every workspace of that repository through its existing gateway endpoint (`127.0.0.1:7644`
inside a Linux job's private network namespace; `127.0.0.1:<port_block_base>` on macOS). Only main's `.cowshed.toml` is
trusted; a shed's copy is never read.

Each entry declares:

- `upstream = "http://127.0.0.1:<port>"` — restricted to IPv4 loopback with a non-zero port and no path or query.
- `bearer_token_file = "/abs/path"` (optional) — an absolute host path whose trimmed content the gateway injects as
  `Authorization: Bearer <token>` on every forwarded HTTP request and WebSocket upgrade, replacing any client-supplied
  `Authorization` header so the raw secret never enters the sandbox.
- `env = { VAR = "...{gateway}..." }` (optional) — environment variables exported into sandboxed `cowshed exec` jobs,
  with `{gateway}` expanded to `127.0.0.1:<gateway_port>`.

Service names are 1–32 lowercase ASCII letters, digits, `-` or `_`, excluding reserved gateway prefixes (`nx`, `sim`).
Requests to `/svc/<name>` or `/svc/<name>/<rest>` authenticate by workspace listener/socket identity (no proxy
credential header is required), strip the `/svc/<name>` prefix before forwarding to `127.0.0.1:<port>`, and deny
unconfigured names with `403`. HTTP/1.1 `Upgrade: websocket` requests are upgraded to a bidirectional stream against the
upstream loopback TCP socket while preserving upstream `101 Switching Protocols` response headers and enforcing
`tunnel_total`, session rotation, and audit fail-closed shutdown.

### Granted egress — intercept (default) or `--opaque`

Proxy-aware clients use their platform endpoint. On CONNECT, the gateway canonicalizes the authority as DNS-name plus
explicit port, resolves the workspace grant, and requires TLS SNI to equal that DNS name after IDNA A-label and
lowercase normalization. IP CONNECT is allowed only by an exact IP grant and must not carry a conflicting DNS SNI.
Missing SNI for a DNS CONNECT, authority/SNI mismatch, port mismatch, wildcard crossing more than one label, or a
request whose HTTP `:authority`/`Host` differs from the CONNECT authority is denied before upstream connect. The gateway
never resolves an unvalidated secondary authority.

Intercept mode presents a workspace-CA leaf to the client and separately verifies upstream certificate name, chain,
validity, and revocation policy against system roots. The workspace CA certificate authenticates only the gateway's
server side; it is not sent upstream and cannot authenticate a workspace. Opaque mode forwards encrypted bytes only
after the same endpoint, token, authority, and grant checks and never injects credentials or trace headers.

## Interception engine (normative)

The engine is `hyper` + `rustls` + `rcgen` + `tokio`:

- One acceptor per workspace endpoint uses dynamic SNI; never create a listener per host. h1 and h2 ALPN are supported
  on both legs, with SSE and streaming preserved.
- Leaves are minted in process and cached, not listeners. The leaf LRU is capped at 256 entries per workspace and 4096
  globally; entries expire after 24 hours and are usable only when hostname, workspace CA fingerprint, validity window,
  and at least 5 minutes of remaining lifetime all match. Rotation of a workspace CA drops that workspace's entries.
  - A leaf carries the RFC 5280 end-entity profile: a subjectAltName for the host, an Authority Key Identifier equal to
    the issuing workspace CA's Subject Key Identifier, critical keyUsage digitalSignature (the leaf key is P-256 ECDSA),
    and extendedKeyUsage serverAuth. The workspace CA carries a Subject Key Identifier, critical basicConstraints
    CA:TRUE, and critical keyUsage keyCertSign and cRLSign; being self-signed, it needs no Authority Key Identifier.
    Strict X.509 verifiers accept the chain: OpenSSL with `X509_V_FLAG_X509_STRICT`, which Python 3.13+ sets in its
    default context, refuses a leaf without the Authority Key Identifier ("Missing Authority Key Identifier"). A change
    to the leaf profile needs no CA migration: leaves exist only in the in-process LRU, so a gateway restart mints every
    leaf afresh under the existing CAs.
- Limits are 32 active HTTP/opaque requests and 64 queued admissions per workspace, 256 active HTTP/opaque requests and
  512 queued admissions globally, and 8 active upstream connections per workspace+origin. Intercepted CONNECT transports
  use a separate bounded pool (32 per workspace, 256 globally), not their contained requests' slots or upstream-origin
  slots; lifetime audit leases, rotation, cancellation, and drain cover both pools. Active status is their combined
  count. Queue overflow returns 429 without reading a body, except an Nx cache request's (§Busy gateway above). Each
  direction gets a 1 MiB bounded streaming buffer; producers pause when it fills, and cancellation closes both legs.
- Timeouts are 10 s for request headers, 5 s for TCP connect, 10 s for each TLS handshake, 60 s to upstream response
  headers, 120 s idle between body bytes, 15 min total for ordinary requests, and 60 min total for opaque tunnels or
  explicitly detected streaming responses. Timeouts close both legs and emit a classified audit event.
- Parsed request limits are an 8 KiB request target, 100 header fields, 16 KiB per field, 64 KiB aggregate headers, and
  64 MiB request body for intercepted generic egress. Mirror artifacts may stream to 2 GiB only when protocol metadata
  declares an expected digest/length; larger or indeterminate artifacts are rejected without caching.
- Request-smuggling defenses are fail-closed before forwarding: reject obs-fold, invalid header names/values, whitespace
  before `:`, duplicate `Host`/`:authority`, conflicting or repeated `Content-Length`, any `Transfer-Encoding` with
  `Content-Length`, transfer codings other than a single terminal `chunked`, absolute-form URI/authority disagreement,
  CONNECT with a body, and h2 connection-specific headers. The gateway reserializes parsed requests rather than relaying
  client framing and never downgrades ambiguous h2 requests into h1.
- Cache storage has a 20 GiB high-water mark and evicts least-recently-used inactive objects to 16 GiB. Active readers
  and in-progress fills are pinned. Metadata older than 5 minutes is conditionally revalidated with ETag/Last-Modified;
  304 refreshes metadata, 200 replaces atomically. Immutable objects require expected length plus digest verification on
  fill and every read; corruption deletes the entry and becomes a miss. Fills use a same-filesystem temporary file,
  fsync, atomic rename, and parent fsync; concurrent misses coalesce by cache key.

### Credential and redirect boundary

Client-supplied `Authorization`, `Proxy-Authorization`, `Cookie`, `Set-Cookie`, and protocol-specific token headers are
stripped before forwarding; a sandbox cannot choose or override an upstream credential. A credential record binds one
protocol, HTTPS origin (scheme, canonical host, explicit port), allowed methods, and normalized path/package/module
prefixes. Injection occurs only after all fields match and only on the freshly serialized upstream request. The default
credential policy permits `GET`/`HEAD` for mirrors; write methods require an explicit trusted-policy admission. Path
normalization rejects encoded separators, dot segments, backslashes, NUL, and ambiguous double decoding before prefix
comparison.

Redirects are never followed implicitly. For each 3xx, the gateway resolves and normalizes `Location`, strips every
credential and client authorization value, then re-runs project admission, egress mode, origin, method, and path checks.
It may reinject only a credential independently bound to the new exact origin and scope. Cross-origin redirects,
HTTPS-to-HTTP downgrade, method rewriting (including 301/302/303 POST-to-GET), or a redirect outside the admitted prefix
are returned to the client without following; mirror fetches fail closed instead. At most 5 same-origin redirects are
followed. DNS is resolved after authorization and each connection is pinned to the authorized resolution; redirects and
retries repeat resolution and private/link-local/loopback targets require an explicit exact policy entry.

## Git: coordinator-only project mirrors, never a data-plane protocol

There is no git data-plane endpoint. Only the host-side coordinator may request a mirror; a workspace, sandbox token, or
sandbox process cannot invoke the control verb. The coordinator supplies the bound project identity and canonical remote
URL. The gateway verifies the stable `repo_id`, requires the trusted project policy to admit that exact repository or
namespace, and stores/fetches only within that project's mirror scope. A mirror admitted for one project is not thereby
visible or authorized for another project, even when content storage deduplicates identical objects.

The gateway performs `git fetch` with gateway-owned config, hooks disabled, protocol restricted to HTTPS, redirects and
credential scope checked as above, and credentials selected only after exact project+origin+repository-path admission.
The resulting bare mirror is sandbox-readable and never sandbox-writable. Pushes and all real-origin mutation remain
coordinator-side; the data plane supplies neither git credentials nor a push path.

## Control plane (Unix socket + optional 7644)

The control plane provides status and audit to host tools, a project-bound repo-mirror operation to coordinators, the
host's disk-lifecycle lease to every process that runs a disk tool (below), and the nudge of the released-image cleanup
to every process that releases an image ("Deleting released images"). Peer credentials on the Unix socket (and
equivalent local authentication on TCP) must identify an authorized host process; the data-plane token is never accepted
on the control plane. The Unix accept loop records listener failure, unreadable peer credentials, unauthorized UID,
connection-capacity refusal, connection-task failure and shutdown; an admission refusal is never a silent return.

Workspace sessions are installed and removed over the control plane, and the gateway's session table is a cache of host
inventory, never an authority. <a id="smoo/cowshed!n/every-attach-advances"></a>Each session carries its workspace's
effective grant revision, which every grant change and every attach advances. The process that attaches advances it,
under the workspace's image lock and before it mounts, from the record as it stands then: one that dies between the two
leaves an advance nothing attached for, which costs a reinstall, where the other order would leave a mount no revision
recorded, fenced by its session's tombstone. A verb that finds the workspace mounted under the lock attached nothing and
advances nothing, whatever it read before it waited, and a defragment or resize that puts a workspace back on its mount
attaches it like any other. An install must exceed the revision of its identity's installed session or tombstone — a
removal leaves its revision behind as a tombstone — and a removal must name the installed revision; either refusal is
`revision-fence`, and a removal of a session that is already gone is `not-installed`. Only installed sessions count
against `max_sessions`; tombstones count against no limit and live until the gateway process ends, as every fork,
restore and re-adoption names a new identity whose removal buries one more. A tombstone fences a reconcile still in
flight from before its removal, which a restart also ends, since that reconcile's install then fails.

A workspace whose mount is unproven (01a_apfs.md, "Ownership, identity, and the volume label") is held by the inventory
that found it: reconciliation installs no session for it and removes none of its sessions, at any incarnation. A held
workspace's session holding an endpoint another project claims counts as live, so that conflict is reported rather than
evicted.

A resident exec checks only its own installed revision with
`{"op":"session-current","workspaceId":"<identity>","revision":<u64>}`. The authenticated host control plane answers
`{"ok":true,"current":true|false}` directly from the installed session table: false for an absent identity or a
different revision, including a removed session whose revision remains only as a tombstone. This is the same
instantaneous observation as filtering status, not a reservation against a later rotation. It neither builds a host-wide
census nor keeps a second revision inventory. Status remains the host's full diagnostic view; a failed single-session
query leaves resident admission to the existing controller path.

Core's project runtime owns workspace gateway preparation: after the decoded route's `AdmissionSource::admit` and live
workspace-incarnation validation, and before exec, session opening or checked-land work, it reconciles only the selected
workspace. Both `worker.exec` and trusted `coordinator.exec` use this boundary; connection role never substitutes for
route admission. The scoped inventory revalidates the held incarnation after reading gateway status. A missing or
recreated workspace refuses before gateway installation or removal; it never retargets the request. Jobs read no sibling
session or grants record, evict no foreign session, and never allocate a replacement port block. Job observation, stdin,
logs and status do not prepare gateway sessions. Project-wide reconciliation and port repair belong to lifecycle and
maintenance verbs.

<a id="smoo/cowshed!n/controller-retire-reconcile"></a>**A retire reconciles the project's sessions on every path that
serves it.** `rm`, and a land that retires with the workspaces it folds, are lifecycle verbs: once the retire has
answered its own work, the project's gateway sessions are reconciled against its inventory, which removes the retired
workspaces' sessions, as every CLI verb that changes the project's mounts does. The embedding process's
`cowshed controller` serves the same two operations (`coordinator.destroy`, and `coordinator.land` that retires) and
runs the same reconcile, through the one function the CLI runs, before it answers: a retire it served leaves the gateway
no session for the retired workspace, so a run that forks and retires workspaces through the controller does not
accumulate sessions until some CLI verb reconciles the project. The retire is done by then, so a reconcile the gateway
refuses is said on the controller's stderr and the retire answers as done; the session it left is removed by the
project's next reconcile, and the CLI verb exits with the refusal. A preflight and a retire that refused or failed
reconcile nothing.

The runtime owns one control client constructed from its validated host storage through the existing `GatewayControl`
trait. The CLI supplies the transport at construction; core does not link the daemon or select an ambient control
socket, and no default or no-op client can silently bypass preparation. Workspace operations borrow that client.

Concurrent reconciles read gateway status before their scoped inventory snapshot: every installed session came from an
older snapshot, so a removal never revokes a newer decision, which would leave a tombstone refusing the workspace's own
revision until its next attach. A write refused with `revision-fence` or `not-installed` lost a race to a reconcile that
read a newer snapshot; that decision stands, and the write counts as superseded rather than failing the command that ran
the reconcile.

`{"op":"nx-cache-clear","repoId":"<owner/repo>"}` is one-shot and clears the project's Nx accepted-task store (the
`/nx/v1/cache/{hash}` route's "Clearing the store"). It answers `nxCacheCleared: { repoId, entries }` with the archives
deleted. Nx work of the project in flight, a backend starting or a clear already running is the failure code `busy`,
whose message names that work; any other refusal is `rejected`.

`{"op":"ram-lease","sectors":<n>}` attaches one RAM disk of `n` 512-byte sectors and holds it for the connection that
asked ("RAM disks", below). It answers `ramDisk: { device: "/dev/diskN", registryEntry: "0x<hex>" }`, the whole disk
`hdiutil` printed and the I/O Registry entry the gateway read it as; the client then writes one `{"end":"keep"}` or
`{"end":"release"}` line and half-closes. `{"op":"first-launch"}` is one-shot and measures a fresh executable's first
launch from the daemon's own process ("The gateway host"): a copy of the daemon's executable, signed ad hoc again under
an identifier no launch has used, launched twice with `--version`, each timed from spawn to exit, then removed. It
answers `firstLaunch: { firstMicros, secondMicros }`; a daemon that supplies no probe, or a probe that fails, is
`rejected` with the probe's own words. `{"op":"ram-detach","device":"/dev/diskN","registryEntry":"0x<hex>"}` is one-shot
and detaches the RAM disk that I/O Registry entry registers as that whole disk. It answers `ramDetach`, whose `outcome`
is `terminal`, `not-started` or `unknown` (same section).

Every request is one line. A one-shot request is followed by the client's EOF and answered with one line; a `disk-lease`
or `task-admit` request is held for as long as its client keeps the connection open, and a `ram-lease` until its
client's end line or the connection's end.

## Deadlines

Every wait one cowshed process has on another has a bound sized to its latency class. On expiry the wait ends and
answers a typed failure that names the op, the peer (its socket and pid), the bound, the time waited and the last
progress the waiter saw. The expiry ends the wait, never the peer. Nothing retries around the failure and nothing raises
the bound to pass it: the failure is the diagnosis. The values are `lmao-core`'s (`Deadline`, `Idle`, `Expired`,
`Silent`, `RetryClass`; specs/lmao/01r_transient_errors_and_retry.md, "Rust"). The shell that maps a connection's reads
and writes and the timer onto them is `cowshed-os::deadline` (`PeerStream`, `within`, `establish`). `PeerSocket` is
`PeerStream`'s blocking twin for a client that runs no async runtime: one nonblocking connect, then a poll before each
read or write clipped to the wait's bound, and no socket timeout option, since Darwin refuses `setsockopt` once the peer
has shut down and a kernel timeout restarts on every partial read. Both name the peer by the pid the kernel reports for
the connection (`peer_pid`: `LOCAL_PEERPID` on Darwin, `SO_PEERCRED` on Linux), never by who owns the socket path.

| class        | covers                                                                                                                                                                                             | bound |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----- |
| control      | connecting to a running daemon and sending it one request                                                                                                                                          | 5 s   |
| handshake    | connecting to a peer that should be running, and its hello                                                                                                                                         | 10 s  |
| reap         | a child's exit once its pipes closed or it was killed                                                                                                                                              | 5 s   |
| ffi          | the image lease a disk-image command holds for its run                                                                                                                                             | 120 s |
| ffi          | one launchctl print or bootstrap                                                                                                                                                                   | 10 s  |
| ffi          | a launchctl bootout of an agent whose exit timeout is ET                                                                                                                                           | ET+1  |
| ffi          | a launchctl kickstart -k of that agent                                                                                                                                                             | ET+11 |
| ffi          | one codesign signature or verification of the host binary                                                                                                                                          | 10 s  |
| remote-http  | one request to GitHub, Forgejo or the npm registry, or one `gh` command that makes one, through its whole answer; a stream read as it arrives waits at most this long for each read, with no total | 17 s  |
| bounded-turn | how long a `"class":"bounded"` land or ref turn (`cowshed doc-commit`) may stay held once taken; at expiry the gateway answers `{"turn":"expired","boundMs"}` and closes the turn's connection     | 120 s |

The remote-http bound is measured, not chosen: the slowest kind's p99 × 20, rounded up to the second. Measured
2026-10-25 23:10–23:14 UTC from the macOS development host (18 CPUs, load average 15–28 while other gates ran), each
sample a fresh connection read to the end of its body (`tooling/measure/remote-http-p99.sh 100`; the `gh` kinds with 60
samples): GitHub REST `GET /repos/…/releases` p99 0.59 s, npm registry abbreviated packument p99 0.06 s, Forgejo (the
project's own instance) `GET /api/v1/repos/search` p99 0.22 s, `gh api` one request p99 0.78 s, and `gh secret list` p99
0.82 s, the slowest, which gives 16.4 s. Only reads were measured; a write (a release's create or update, a workflow
dispatch, `gh secret set`'s key read and write) is held to the same bound. A new bound needs a new measurement here.

The bounded-turn bound (`BOUNDED_TURN_DEADLINE = 120 s`, the owner's ruling, 2026-11-25) is measured against loaded
`cowshed doc-commit` runs on 2026-11-25 at host load ~80: a ref-turn hold of 29.1 s and holds of 10 s, 15.5 s and ≤22 s
on three doc commits that day. At roughly 4× the worst observed hold, a loaded `[doc] check` still completes while
bounding the delay a bounded ask can add to a waiting install past the last land ticket. Each ticket's finish line on
the gateway's stderr logs its hold in milliseconds (`after holding the turn <ms> ms`) for ongoing calibration.

A control or handshake bound covers establishing the connection and sending the request, which the kernel completes
whatever the peer's load. The answer itself is bounded by the heartbeat silence below, never by a total, so a saturated
peer that is still working is never failed for being slow. Hello is the exception: the whole hello exchange is inside
the handshake bound.

- **Codes.** `TIMEOUT` is a request past its class's bound. `SILENT` is a long wait whose holder showed no progress for
  its silence bound. `PEER_LOST` means the peer ended the connection before answering, so the outcome is unknown and the
  caller reads state again. These three are terminal. `BLOCKED` means nothing listens at the socket (missing, or
  refusing with nothing attached); it is lmao's `Blocked(service)`, and the caller states its own fallback. A socket
  that refuses while still attached is a live peer that is not accepting (a full queue), never `BLOCKED`.
- **A long wait has no total ceiling; its holder heartbeats.** Some answers take as long as their work: a job's
  terminal, a log follow, a commitments read, an advance, a process event. While such an answer is not ready, the
  workspace supervisor writes
  `{"progress":{"seq":n,"job":{jobId,state,members}|null,"actor":{turns,busy:{turn,forMs}|null,gateActive?}}}` on the
  call's connection every 5 s. The job field is present for a call about a job the supervisor holds and has not
  concluded; `gateActive` is present, and true, only while a land's gate runs. The client connects and sends within the
  control bound, then reads past the heartbeats under a silence bound of 15 s (three heartbeats). A heartbeat is never a
  round trip through the supervisor's actor: it reads what the actor last published, as a controller's heartbeat reads
  its router's `busy` (below). The actor is the one writer of that state: as each of its turns, one command or event
  handled, starts and ends, it swaps an immutable snapshot of the authority it serves, the turns it has completed, the
  turn it is in and when that started, and each job it has not concluded as of its last completed turn or admitted
  since, an admitted job published before its id is answered; a heartbeat loads the latest without a lock (11_shell.md,
  "Supervisor"). A grant advance during the wait therefore changes nothing: the advance publishes its authority before
  it answers. A turn waiting on the blocking pool keeps the heartbeats coming and names itself in them as `busy`, its
  `forMs` rising while `turns` stays put; as with a controller, a heartbeat proves that the process serves, not that its
  actor is not stuck inside one turn. A supervisor that is alive but silent, its process wedged, or whose actor has
  stopped, writes no heartbeat and fails `SILENT`, naming its socket and pid. A heartbeat about a job that is running or
  draining with no process of its group left is not progress. Only a silence the waiter was there to see is judged: a
  waiter whose own turn comes later than the silence bound plus one heartbeat after its last one (its thread was
  blocked, its process stopped, as an in-process controller and its client stall together) did not run to read what the
  holder sent meanwhile, so it gives the holder one heartbeat more from then before it judges. That is a liveness rule,
  not a wider bound: a waiter that runs in time judges the holder at the bound, and a SILENT still names the holder's
  whole silence since its last progress. If that state persists for the silence bound, the wait fails `SILENT`, naming
  the job as stuck between its last process and its end, and the turn its actor is in, if any: that turn may be the one
  ending it. A queued job is progress: resource admission has no total queue-age deadline ("Host scheduling").
- **Cowshed CPU-pool admission has its own policy when that pool is used.** This is the existing non-mbx protocol, not a
  protocol imposed on mbx. Connecting and writing the complete request share the 5 s control bound. After the write
  completes, the client keeps its connection open and reads the queue acknowledgement and grant under the 15 s
  heartbeat-silence bound, never a total queue-age bound. A valid queued answer arriving after 2 s is still accepted:
  the disk lease's 2 s half-close probes a gateway predating that protocol and has no place in CPU admission. While
  requests wait for tokens, the pool actor writes `{"ok":true,"progress":n}` every 5 s. Only an advancing positive
  sequence renews silence, as does the queued acknowledgement, `{"ok":true,"lease":"queued","server":pid}`, which names
  the process the pool runs in. The heartbeat runs on the same event loop that admits and grants, not an independent
  liveness thread, and that loop is the pool's own. An Nx run's pool runs on a worker thread of the process that serves
  the run: that process (the Nx daemon when installed plugins load in it, the Nx CLI without one) hashes tasks and
  builds the project graph in synchronous calls on its main thread, and a pool on that thread fell silent behind a 14.2
  s `hashPlans` while it still worked. A granted `bounded-exec`'s sub-pool runs on its executor's thread, in the task
  process Nx forks for that executor alone, which blocks on nothing longer than milliseconds. A queue that keeps
  heartbeating waits until a token returns; a silent actor fails admission as `SILENT`, naming the socket, the pool's
  pid, bound, elapsed wait and last progress, and a refused `bounded-exec` keeps that failure as the typed `cpuWait` row
  of its verdict record. Expiry ends only this client's wait and releases its connection; it neither runs the command
  unbudgeted nor signals the pool.
- **The gateway control plane heartbeats the same way.** A one-shot request is connected, written and half-closed within
  the control bound. While its answer is not ready, and while an audit-tail follow waits for events, the gateway writes
  `{"ok":true,"progress":n}` every 5 s, once its actor has answered a ping. A heartbeat line, once begun, is written
  whole before the answer. The client reads past those lines. Until the first one arrives it allows the gateway 60 s of
  silence, because a gateway of an earlier build, which a client meets during an install, never heartbeats, and its slow
  answers (`first-launch`, `ram-detach`) still arrive within the minute doctor always gave it. Once a heartbeat has
  arrived, the 15 s silence bound applies. An answer that takes as long as its work (`nx-cache-clear`, `ram-detach`,
  `first-launch`) is therefore never cut off, and a gateway whose actor stopped turning is named `SILENT`. A held
  request (`disk-lease`, `task-admit`, `ram-lease`) keeps its own protocol above.
  - **A child's exit and its output are reap-class waits.** A child cowshed has signalled to end is waited for within
    the reap bound (`cowshed-os::deadline::reap`), its exit watched (`ExitWatch`: `NOTE_EXIT`, a pidfd), never polled.
    Past the bound the wait fails `TIMEOUT` naming the child's pid and the state the kernel shows it in (procinfo
    `run_state`, ../procinfo/01_procinfo.md), so a child stuck in an uninterruptible kernel call, which no signal ends,
    is named as such. Once a child has exited, its piped stdout and stderr are read to their end within the reap bound
    (`OutputPumps`): a pipe still open then is held by a process the child started, and the run fails `TIMEOUT` naming
    the child and the stream. A failed read of either stream is a typed failure, never empty output. In both cases the
    child, and whatever holds its pipe, is left as it is. A disk child's run (`SystemCommandRunner`) takes the exit
    wait, but its output is no pipe: it writes two files, read whole once it has exited, so its output is what it wrote
    before its exit and a process it started that keeps them open (`fsck_apfs`'s helper did, failing a build volume's
    storage past the reap bound) holds no end the run waits for; a failed read of either is the same typed failure. A
    Linux job's retirement after `cgroup.kill` is the same wait over its cgroup: the empty-membership notification and
    each signalled member's pidfd within one reap bound, past which it fails `TIMEOUT` naming every member still alive
    with its pid, image and kernel state (07_api.md, "Complete job accounting and observation reconciliation").
    - **A child whose output or CPU is its progress has a silence bound, not a total.** A long-running command that
      shows its work runs under `cowshed-os::deadline::run_by_progress` (`run_to_log` appends both streams to a log,
      `output_by_progress` collects them), its child a member of a source its caller names, which is authoritative for
      every member wherever it was reparented: on Darwin the child leads a process group of its own, which the kernel
      lists (`proc_listpgrppids`); on Linux a cgroup v2 leaf of this run alone that the child enters before it executes:
      one an after-land job makes for each command inside its own job cgroup, so nothing an earlier command left behind
      is counted as the next one's or takes its `SIGTERM`. A failure to enter the leaf names it and its `cgroup.procs`.
      The members are never read by a census of the host. Its progress is its output or CPU advancing among its members:
      each chunk restarts its silence bound, which its caller names, and once the silence is spent the members' CPU
      (each one's own and its reaped children's on Darwin, the cgroup's `usage_usec` on Linux) is read and compared with
      the last reading, so a hook computing in silence keeps it going. A child its caller names as waiting in line
      behind a live holder is queued, not silent: it keeps waiting, said on stderr. A child that shows none of these for
      its silence fails `SILENT`, naming its pid, the state the kernel shows it in, the bytes it wrote and every running
      member by pid, command and state; the members are sent `SIGTERM`, the child reaped within the reap bound and
      collected later past it. A child that ends its streams is reaped within the reap bound and its status answers. Its
      callers: a repository mirror's transfers (`clone --mirror` and the `fetch --prune` that updates it), with
      `--progress`, their output in the mirror's transfer log; workspace git that runs repository-selected merge
      drivers, filters and hooks (both Darwin's); and a declared land's push and after commands, inside their after-land
      job (02_workspaces.md "A declared land" step 6). Discovery's Cargo instead runs in its canonical workspace job and
      applies the same heartbeat silence (15 s, HEARTBEAT_SILENCE) only after its command starts; waiting on shared
      shell activation does not spend it (11_shell.md, "One spare and a SIEVE cache"). Neither query waits on Cargo's
      package-cache lock, measured, so no holder extends its command silence. Push and after commands have 180 s.
  - **The gateway's drain reaps its Nx backends within one reap bound.** Once nothing is in flight, the drain sends
    `SIGTERM` to every Nx cache backend it started and waits for all of them within one reap bound
    (`cowshed-os::deadline::reap_async`). The actor is therefore parked at most that long, and the drain ends inside
    launchd's kill: the force stop at 20 s (`GATEWAY_DRAIN_WITHIN`), this bound and the audit flush fit in the 30 s exit
    timeout (`GATEWAY_EXIT_TIMEOUT`, "The installed cowshed"). A backend still running past the bound fails the drain
    `TIMEOUT`, naming its pid and the state the kernel shows it in, said on stderr for each such backend; the sessions
    still stop and the audit is still flushed first. The expiry ends the wait, never the backend: its stdin closes,
    which asks it to drain and exit (`--exit-on-stdin-eof`, Nx route), and a task owns it until it exits and collects
    its exit (`cowshed-os::deadline::collect_later_async`), since dropping it would kill it (`kill_on_drop`). If the
    gateway process ends first, its runtime drops that task and the backend's `kill_on_drop` kills it: the process
    ending kills it, not the wait. `drain_names_an_nx_backend_that_ignores_sigterm` pins the bound, the named pid and
    the backend left running.
- **A short lock is a request.** A lock taken for one short critical section is waited for within its class's bound. The
  job records lock (11_shell.md, "Job control") is held for an open's recovery of the records and its scan of the job
  directories that stay, a refresh, one record-sequence allocation and its append. An open reads the records in one
  streaming pass that holds one frame and an index within the retained recovery budget (64 MiB; 11_shell.md, "Exec
  records, stream storage, and tiered authority"), runs the digest pass of every spilled stream it has not verified yet
  (all of them at the first open), and its scan reads one directory entry per job that stays: a hold grows with the
  records and the spilled bytes it verifies, and its wait is control class. A free lock is taken without blocking. A
  held one is waited for on a helper thread that blocks in `flock(2)` and hands the locked descriptor back, so nothing
  polls. At the bound the wait fails `TIMEOUT`, naming the lock path and its holders as the held-lock census reads them
  then (02_workspaces.md, "Held locks"); every caller (the supervisor, doctor's repair, a workspace's lineage read)
  answers it as a wait on another process, never as damage to the store. The holder is never signalled, and a lock the
  helper takes after its waiter left is released at once. A checkout's activation-record fence (one read and write) and
  the lifecycle intent journal's lock (one read and write) are waited for within the control bound the same way. The
  image lease is held for one disk-image command's run, so its wait is class `ffi` bounded by that command's own
  deadline, 120 s (`DISK_CHILD_DEADLINE`), and it names the pid its holder recorded. The shell is
  `cowshed-os::flock::exclusive`.
- **A lock held across its holder's work is queued, not silent.** A waiter behind a holder that keeps the lock for as
  long as its work (an image's lifecycle lock, a project's retirement lock, a build volume's exclusive claim, the
  install slot, the ref lock) has no ceiling: a bound would fail a waiter that is only queued. It keeps its place in the
  kernel's queue on a helper thread and names the holder, as the held-lock census reads it, once per report interval: 10
  s (`HOLDER_REPORT`), and for the image lifecycle lock once per `DISK_CHILD_DEADLINE`, the bound of each disk command
  its holder runs. The holder's release at its work's end, or the kernel's at its exit, ends the wait; nothing signals
  the holder. The shell is `cowshed-os::flock::queued`. A land or ref turn is no lock: it is the gateway's state, waited
  for on its answers ("Land turns"), and the wait names the holder at the same 10 s cadence. Fencing a resumable turn
  for an install uses no new bound — the asker acknowledges `{"turn":"fence"}` with `{"step":"fenced"}` within one
  **`HEARTBEAT`** (5 s), and while fenced on an open connection the gateway heartbeats under **`HEARTBEAT_SILENCE`** (15
  s). Once the old gateway closes a fenced connection on drain, the asker waits out the restart behind the queued
  **`install.lock`** above (`HOLDER_REPORT`, 10 s), then reconnects to `gateway.sock` within **`HANDSHAKE`** (10 s) and
  exchanges `land-turn-resume` within **`CONTROL`** (5 s) / **`HEARTBEAT_SILENCE`** (15 s).
- **A launchctl or codesign call is an ffi call.** Every `launchctl` call cowshed runs as the user (the CLI's
  `LaunchctlCommand` and setup's mount-service probe) and every `codesign` of the gateway host runs to its end within
  its row's bound (`cowshed-os::deadline::output_within`). The calls setup makes through its privileged session
  (`AuthorizationExecuteWithPrivileges`: the mount service's bootout, enable, bootstrap and kickstart) are read from
  that session's pipe, which no bound covers yet. Past its bound a call fails `TIMEOUT` naming the tool's pid and the
  state the kernel shows it in, and the tool is left as it is. A failed call is a failure, never an answer: a probe
  whose launchctl did not answer never reads as "not loaded". The bases, measured 2026-10-26 on an M5 Max (18 cores) at
  load average 17: `print` and `bootstrap` answer from launchd's own state in at most 0.02 s (five `launchctl print`
  runs of the gateway agent and one `bootstrap` of a test agent), so their bound is the 10 s starting value of the
  class. A `bootout` returned in 0.01 s while launchd went on tearing the agent down, but launchctl may wait for the
  process, so its bound is launchd's own deadline for the bootout: ET, the exit timeout `launchctl print` reports for
  the loaded agent, plus the 1 s its unload may trail the kill (`agent_cycle::bootout_deadline`). A `kickstart -k`
  returns only once the old process has exited and the new one has started: 9.03 s at ET 2 s and at ET 6 s (launchd's 10
  s respawn throttle, counted from the old start) and 12.02 s at ET 12 s, a test agent ignoring SIGTERM. So it is
  bounded as that bootout and then one launchctl call. `codesign` signed a copy of the 48 MB gateway host in at most
  0.15 s and verified it in at most 0.06 s (three runs each).
- **A controller connection heartbeats from handshake version 2.** While a call on a version 2 connection is unanswered
  (an open stream counts), the controller writes `{"progress":n,"busy":{method,subject?,forMs}|null}` on it every 5 s.
  `busy` is the op the project's router actor serves now: its method, the workspace it names, and how long it has run.
  The actor publishes it as each route starts and clears it as the route ends; a heartbeat reads it without a lock, and
  it is `null` while the actor serves nothing. The router is serial for every call but a job's own (07_api.md, "A job's
  calls are its supervisor's to answer"), so any other call waits behind whatever op it is busy with, and a call has no
  total bound, which would fail a call that is only queued. The client reads past the heartbeats under the 15 s silence
  bound, measured from when the controller last owed it nothing.
  <a id="smoo/cowshed!n/client-turn-not-controller-silence"></a>That client judges from an actor that does not read the
  connection itself: a reader task hands it each frame, and the controller of a `cowshed exec` runs in the client's own
  process on its one runtime thread, so whatever stops that thread stops the heartbeats and their judge together: a
  relay's write to a consumer that does not read (06_cli.md: a full pipe waits for its reader, with no deadline), a
  stopped process, a host that does not schedule it. So while an answer is owed the actor takes a turn at least every
  heartbeat, and a turn that comes more than half a heartbeat late (7.5 s after the turn before it) is the actor's own
  stall, however far short of the silence bound it ends: the actor gives the controller one heartbeat more from that
  turn before it judges, the liveness rule of a workspace supervisor's waiter above with the lateness a waiter that does
  not read its own connection needs. A late turn's heartbeat is one, not a wider bound: a controller that says nothing
  in it fails SILENT, naming its whole silence. A foreground job that runs, printing or not, whose controller heartbeats
  whenever the client's thread runs, is therefore never silent. Measured 2026-11-16: a foreground gate exec, 770 s into
  a healthy gate of about 25 minutes with 841 tasks passed, stood still after a log read's answer; its silence timer,
  due at 15 s, fired at 18.47 s with the in-process controller's heartbeats unwritten, inside the 20 s only a later turn
  was then taken for a stall, and the land's gate ended SILENT. A controller silent that long fails every waiting call
  `SILENT`, naming it as the socketpair peer with the pid its hello reported (the socketpair's credentials name the
  process that made the pair, not the controller) and the busy op of its last heartbeat. SILENT ends those waits, never
  by itself the connection: a `cowshed controller` exits once its peer closes its end (06_cli.md), and every other op of
  the coordinator shares that connection. The client keeps it, closes each stream whose demand failed, and sends the
  next call on the same connection. A failed call stays owed: an answer or step the controller sends for it late — a
  real one included — is read and dropped, and the call holds its in-flight slot until then. Silence is measured on
  while any such call is owed, and its clock restarts each time it expires, so a call queued behind slots the abandoned
  calls hold fails `SILENT` too, never waits without a bound. A controller silent for a second window in a row with
  every slot held by abandoned calls is lost: the client fails every waiting call with that loss, naming the
  controller's pid and the sample of its last recorded silence, and closes the connection, which ends a
  `cowshed controller` serving it. A heartbeat proves that the controller process and its connection serve, and names
  the op the actor is busy with. It does not prove the actor is not deadlocked: an actor stuck inside one op keeps the
  heartbeats coming, and their `forMs` keeps rising. <a id="smoo/cowshed!n/controller-connection-own-thread"></a>A
  process-external controller (`cowshed controller`, `cowshed host`) serves its connection on a thread of its own, apart
  from its router actor's, so an op that waits in a kernel call on the actor's thread (a disk lease, a disk command, a
  queued image lock, a slow file-system call) keeps those heartbeats coming and is named in them, while each of those
  waits keeps its own bound. Measured 2026-11-23: six controllers of one host test gate, each forking on the one thread
  that also wrote its heartbeats, fell silent within 4 s of each other and failed their calls `SILENT`. An in-process
  pair shares its client's thread, as above. A version 1 connection, an older client's, hears none (07_api.md,
  "Controller handshake"). On that thread the peer's close and an answer's end may be ready together, and the connection
  reads either first. Its result does not depend on which: at the close it reads every answer that has already ended and
  ends in a fatal one's error, and waits for none still running. That is the Bend model `laws/connection_close.bend`,
  proven for every order of answers ending and arms taken (`--verdict`, `close_reports_every_ended_answer`): the
  connection ends in error exactly when a fatal answer has ended, and an Ok end has read every ended answer. The open
  twin `laws/connection_close_open.bend` is the same law over a close that returns at once, which
  `the_old_loop_loses_an_ended_fatal` refutes: one fatal answer ended, the reader taken, Ok.
- **Spans.** A failure reaches the boundary that owns the wait as a value. A `TIMEOUT`, `SILENT` or `PEER_LOST` failure
  carries its facts (`WaitFailure`: code, op, peer and its pid, class, bound, time waited, last progress) on the
  caller's error, inside the process only. An owner that has a span ends it `span-err` with the failure's message. The
  CLI has none: a command that ends in an expired wait seals it, at its one error boundary, as a one-span `cowshed.wait`
  segment in the trace it adopted from `TRACEPARENT` (13_telemetry.md, "Wait spans"). The expiries that carry it come
  from every workspace-supervisor call and from the gateway control requests that reconciliation and the CLI make
  (`status`, session install and removal, `session-current`, `nx-cache-clear`). A `BLOCKED` peer and a failed I/O call
  are not expiries and write no span. Neither does an answered wait, whose time the command owns, nor an expiry the
  caller takes as an answer (doctor's unanswered gateway, a probe of whether a gateway runs). The stderr line stays: the
  command's own report names the failure, and a seal that fails is said there and never changes the outcome. A CLI
  foreground relay that fails SILENT on a workspace supervisor captures that peer's stacks before releasing its job
  hold. On macOS it invokes unprivileged /usr/bin/sample for 2 seconds, within one 10 s ffi bound, without signalling
  the supervisor. <a id="smoo/cowshed!n/late-sampler-report"></a>The sampler writes its report to a private 0600 file of
  its own under the temporary directory. A sampler that has not ended at the bound is left running, and the capture
  failure names that file, which holds the stacks once the sampler ends: a sampler takes as long as the kernel calls it
  makes on the silent peer, 2.2 to 2.4 s for the 2 s sample of a cowshed process at load 25 and more than 10 s beside a
  host whose process listings took 9 to 17 s (both measured 2026-11-16). Within the bound, cowshed reads the report,
  removes that file and retains the report as a private 0600 wait-<uuid>.sample.txt beside the wait span, names it in
  the error, and records its path as wait_stack_sample (or the capture failure as wait_stack_error). A control-class
  `TIMEOUT` on a workspace supervisor or a controller, a call it answers at once left unanswered past its control bound
  (a job `hold`'s), is that peer's silence too, and is sampled the same way where it is recorded. A client whose call on
  a process-external controller connection fails SILENT samples that controller the same way and seals the
  `cowshed.wait` span itself under the host's telemetry root: the controller's own boundaries never see a wait its peer
  gave up on. It samples the pid the hello reported only while that pid's process started at the instant it read at the
  handshake; a pid that ended or was recycled since is not sampled, and why is its wait_stack_error.
  <a id="smoo/cowshed!n/own-process-not-sampled"></a>A controller that runs in the client's own process (its hello
  reports the client's pid) is not sampled either: a process sampling itself shows its one runtime thread waiting for
  the sampler, never where the silence was spent, and holds that thread for the sampler's 2 s and more; its
  wait_stack_error says so. The sample and the seal run off the client's actor, which keeps serving calls, answers and
  stream closes meanwhile; the waiting calls are told once the silence is recorded, and their error names the sample
  (`cowshed controller stacks: …`) and carries the receipt, so an embedder's span names it and a later boundary records
  nothing again. Other command failures use the same final error boundary. The local receipt is reused there: one
  capture and one seal attempt per failure, even when either failed. The wait's expiry timestamp, elapsed time, bound
  and exit code are fixed before sampling; diagnostics neither retry the operation nor renew its silence. An in-process
  controller socketpair retains each typed wait cause in that pair alone, under its response id, before encoding the
  unchanged error frame. Its reader takes and reattaches the cause before delivering Err. The client's pending-call cap
  and the connection's open-stream cap bound retained causes. Process-external connections share no custody and encode
  no private cause. Host exec and a declined resident path therefore retain the same diagnostic facts as a direct
  resident call, without extending the public error wire.
- **Enforcement.** TypeScript: the `deadline/no-unbounded-wait` ESLint rule (`tooling/checks/no-unbounded-wait.ts`,
  wired in `eslint.config.ts` over `packages/*/src`) refuses `fetch` without a `signal`, a socket connect (`net`/`tls`
  `connect`, `createConnection`, `Socket#connect`, `Bun.connect`), a Bun child's `exited`, `events.once` on a child,
  socket or stream without a `signal`, a promise settled only from a child's, socket's or stream's callback, and a
  child_process or `Bun.spawnSync` call that waits for the child without `timeout`. Inside the body of lmao's `deadline`
  or `idle` (specs/lmao/01r_transient_errors_and_retry.md, "TypeScript: deadlines") only a `fetch` without the wait's
  signal and a synchronous child are refused. A kept site carries
  `// eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: <what ends the wait>`, and
  `deadline/unbounded-wait-why` refuses a disable of the rule without that reason. The root `no-unbounded-wait` target
  runs the rule's planted fixtures. Rust: each cowshed crate's `clippy.toml` disallows every wait on another process (a
  child's `wait`/`wait_with_output`, tokio `Child::kill`, `Command::output`/`status`, `fork_lock`'s
  `output_locked`/`status_locked`, a unix-socket `connect`, `libc::flock` and `File::lock`/`lock_shared`,
  `waitpid`/`waitid`/`wait4`), each reason naming its bounded form in `cowshed_os::deadline` (`reap`, `reap_async`,
  `output_within`, `run_by_progress` and its `run_to_log` and `output_by_progress`, `connect_unix`) or
  `cowshed_os::flock` (`exclusive`, `queued`). A kept site allows `clippy::disallowed_methods` for its one item or
  statement beside `// WHY unbounded: <what ends the wait>`, and `cowshed:wait-why` (WAIT-WHY,
  `packages/4-devtools/nx-plugin/src/wait-why-policy.ts`, a dependency of `cowshed:lint`) refuses the allow without it,
  and refuses a reason that records `debt:`: that names a stall the site leaves, not an end, so the site is bounded
  instead. Tests wait through `cowshed_os::test_backstop`'s helpers, bounded by the no-progress backstop; a test keeps a
  raw wait, with its WHY, only where a helper thread would change what it measures.

## Disk-lifecycle lease

Disk-changing tools and descriptor-native unmounts cowshed runs on the host — the CLI's, a supervisor's, the gateway's
own startup pass, and a test's — run under a lease the gateway of their host namespace schedules (01_storage.md, "Host
namespace"): production's gateway leases production's disk work and nothing else, and a test namespace's disk work
leases from the gateway at its root, `<ns root>/gateway.sock`, the RAM fixture gateway where one runs, and otherwise
runs unleased. A test therefore never queues on, holds or spaces out production's disk phases. `storagekitd` is a
physical host resource every attach shares: a test bounds its effect on it by attaching only where an image's behavior
is what the test proves (08_testing.md), never by holding production's lease. One client path takes the lease:
`SystemCommandRunner`, built from a namespace, admits disk children by command class and native `funmount` by namespace
class through the same lease client. Setup uses that client too. Mount and unmount retain a registry-proven raw device
pin across their lease wait and effect. Native unmount resolves and proves its current held root after admission,
including when running unleased. Unpinned detach commands recheck positive exact-image/device registry ownership after
the lease wait, immediately before spawning. An attach spends most of its time in StorageKit's `syncAllDisks`, after its
device already exists, and that sync does not finish while the mount table keeps changing (01a_apfs.md, "How the APFS
host degrades"), so attaches stall beside mount churn and stay fast once the two are kept apart. Attaches among
themselves only queue on `storagekitd`; so the lease is two classes that exclude each other rather than N
interchangeable tokens.

- **Storage**: `diskutil`, `hdiutil`, and `newfs_apfs`. **Namespace**: `mount_apfs`, `umount`, and owned-root native
  `funmount`. Cowshed's image unmount is the native namespace effect, not a DA command. An operator's `diskutil` facade
  remains storage. Read-only operations (`fsck_apfs`, IORegistry and kernel mount reads) take no lease.
- **A label does not change the disk lifecycle.** No disk tool renames a volume: the runner refuses `diskutil rename`
  and `renameVolume` outright, and a volume is named through its held mount root, a kernel attribute write (01a_apfs.md,
  "Ownership, identity, and the volume label"). A name keeps a mounted volume's mount-table position and st_dev, so
  naming takes neither phase and makes no attach wait behind it.
- Members of one class share the running phase, up to 8 at once. A request of the running class with room in the phase
  and nobody waiting enters at once; an idle gateway starts a phase for it. A request asked `alone` takes all 8 places:
  it enters only a phase that has no other member and runs with none beside it.
- Once a member of the other class waits, the running phase admits nobody new, so a steady stream of one class cannot
  starve the other. When the phase drains, the next goes to the other class, whose oldest waiters enter it in arrival
  order up to the cap, none overtaking an older one the phase has no room for; with both classes waiting, phases
  alternate.
- **A stuck holder is bounded.** A holder that keeps its phase 10 s after its grant while the other class waits is
  evicted from the phase: it no longer counts, the phase hands over once its other holders leave, and the gateway's
  stderr names it — `disk-lease evicted a <class> holder after <held> while <class> waited`, with its pid and the
  command line it asked for. Its command may still be running beside the next phase; a hung `umount` costs that one
  overlap, not every attach on the host. A SAFE command (every disk child except a protected disk-image command) owns
  one monotonic caller execution budget for admission and child execution; the gateway adds no command deadline.
  Control-socket establishment uses one nonblocking connect and any pending-connect poll is clipped to that same
  remaining budget; refusal (including a full-backlog EAGAIN) is an immediate unleased fallback, not a timeout or
  authority to retry. Descriptor creation and close-on-exec/nonblocking flag installation alone run under the fork lock,
  never connect or poll. Every failed connection closes its owned descriptor; no connector thread remains alive. Each
  queued acknowledgement, grant and after-half-close wait is clipped to its remaining budget, including old-gateway and
  alone-to-shared retries. Answer reads wait on descriptor readability under those original deadlines and drain bytes
  already received, including a complete refusal followed by peer close. Closing after writing a refusal is valid: the
  client does not require the peer to remain connected while it consumes the answer, nor set receive-timeout socket
  options after the peer can close. The runner checks remaining time before spawn and inside its existing pre-exec
  closure, after any fork-lock wait: exhausted admission never executes the native tool. A failed pre-exec fork stub is
  reaped by the spawn operation; it performs no disk-tool effect. An overrun signals the owned process group and waits
  to reap the child, retaining its actual exit or signal status. A kill failure retains the kill error, exact child pid
  and a nonblocking observation of exited, still running or reap failure; it neither waits without bound nor joins live
  output pipes. A reap failure is distinct and never claims the child was reaped. A protected disk-image command
  (`diskutil image …`, `diskutil eject`, every `hdiutil` verb) instead warns at the caller's configured cadence and is
  never killed, because interruption can leak its device until reboot (01a_apfs.md, "How the APFS host degrades" §2).
  Its detached session, file-backed output and caller-bounded stop-wait policy are unchanged.
- **Wire.** The client writes `{"op":"disk-lease","class":"storage"|"namespace","command":"<argv>"}`, with
  `"share":"alone"` when it asks for the whole phase, and does not half-close. The gateway answers
  `{"ok":true,"lease":"queued"}` at once and `{"ok":true,"lease":"granted"}` when the command may run; the lease lasts
  until the client closes the connection, so a client that dies holding one releases it with its socket, and one that
  closes while queued leaves the queue.
- **The lease spaces commands out; it never decides whether one runs.** The command runs unleased when the control
  socket does not answer (said once per process: the gateway is down or being set up), when the gateway refuses, when
  the caller's admission budget expires before a grant, and when the gateway predates leases. A queue's age alone is not
  an execution timeout, and the gateway adds no fixed grant-wait deadline. An older gateway says nothing until it reads
  EOF, so a client that hears no `queued` within 2 s half-closes, reads that gateway's `invalid-request` refusal, and
  stops asking it for a minute. A gateway that predates `alone` refuses the field as `invalid-request` at once; the
  client asks it shared instead, from that command on, for a minute. These are lease fallbacks, not authority to restart
  a SAFE command's total budget: every fallback and retry keeps the original deadline, and an exhausted budget prevents
  child spawn even when no lease is available.
- **Spans.** The client's lifecycle spans are `disk-lease <class> wait`, from the request to the grant (`status=err`,
  with an `unleased=<reason>` line, when the command runs unleased), and `disk-lease <class> phase`, around the command
  the grant admitted. With `COWSHED_TIMING` set, the gateway prints each phase as it drains: its class, how long it ran,
  its members, and how many it evicted.
- **A test's waits are recorded.** When `COWSHED_LEASE_WAIT_RECORD` names a file, every client also appends each wait's
  start before it asks and its end once the wait is over, so the real-APFS lane can bound a test's code time without the
  host's queue (08_testing.md, "Integration tests (real substrate)"). Nothing on the wire changes.
- **A run's commands are recorded.** When `COWSHED_DISK_COMMAND_RECORD` names a file, cowshed's `leased` also appends
  every disk command as `<class> <argv>` before it runs, leased or not, so a test run counts the images it attached and
  the volumes it mounted (08_testing.md, "Integration tests (real substrate)").

**Disk-lease laws.** `Ledger`, the pure core of the lease scheduler (`cowshed-gateway` `src/disk_lease.rs`: `ask`,
`leave`, `expire`, `settle`, `Phase::admit_waiting`), is the Bend model `laws/disk_lease.bend` over explicit ticks, and
its laws are this section's contract, proven for every sequence of asks, leaves and expires (`--verdict`):

- **Exclusion** (`exclusion`): every holder is of the running phase's class, and the places the holders take (one for a
  shared lease, the cap for an `alone` one) are at most the cap.
- **No phase, no waiters** (`no_phase_no_wait`, `phase_has_holder`): with no phase running nobody waits, and a running
  phase has a holder, so a drained phase hands over or ends in the input that drains it.
- **Arrival order, no overtaking** (`fifo`, `no_overtaking`): the queue is in arrival order, and every holder is older
  than every waiter of its class, so a waiter is granted only when no older waiter of its class still waits. The head of
  a class's queue that has no room, an `alone` lease behind shared holders or a full phase, holds back every waiter
  behind it.
- **No starvation** (`no_starvation`): whatever the next input, if the same phase still runs and a waiter of the other
  class waits, the input admitted nobody into it.
- **Bounded hold** (`bounded_hold`): after an expire at any instant, while the other class waits no holder remains that
  has been held the bound.
- **Definedness**: an ask to an idle ledger is granted at once; the last holder leaving idles the ledger; asks that
  cannot enter wait in arrival order; the running class enters at once with room; a drained full phase grants the oldest
  waiter of its class and only it; a drained phase goes to the waiting class; a waiter of the other class holds the
  running phase shut though it has room; a holder held the bound is evicted at the bound and not a tick before.

The gateway's `disk_lease::laws` runs the model, emitted to Rust, and `Ledger` on the same inputs: the model's
enumerated corpus, its seeded draws and the 1,194 evictions recorded in the gateway's stderr (each
`disk-lease evicted a <class> holder after <held> while <class> waited` line replays as the holder, the waiter and the
clock it names). After every input it compares the two ledgers, the effects and the deadline, and checks every law on
`Ledger`'s own ledger. The `disk-lease <class> wait|phase start|done` lines carry no ticket, share or time, so which
`phase done` ends which grant cannot be recovered from them and they are not replayed. A change to `Ledger` that breaks
a law fails there; changing a law is changing this paragraph.

**Open: a gate's lease never waits behind a background lease** (`gate_io_priority`, `laws/disk_lease_open.bend`). A
proposal for the owner, GATEWAY-IO-PRIORITY, stated and not adopted: it conflicts with "Gates and lands" ("Nothing else
yields to gates": no fork, attach, rebase or removal waits for a gate) and with the I/O-throttle prohibition under
"Classes", and it stays open until the owner rules on GATEWAY-IO-PRIORITY. The kernel refutes it today. `Ledger::ask`
takes a class, a share and a claim and no job class, so a background lease holding the ledger makes a gate's lease of
the other class wait (`gate_io_priority_refuted`), and a drained phase goes to the other class even when an older gate's
lease waits (`gate_older_waits_behind_younger_background`). The law records the measured cost: in the gateway's stderr,
2026-08-17 to 2026-11-09, 483 storage holders and 711 namespace holders (692 of them `mount_apfs`) held a phase 10 s or
more while the other class waited, and each hold cost the waiting class the full bound.

The regression is `cowshed-gateway`'s `contention_attaches_stay_fast_beside_mount_churn_only_under_the_lease`, run by
name with `--ignored`: eight real attach/detach loops beside two real mount loops for 40 s, first through a real
gateway's lease and then unleased: leased attaches stay fast, unleased ones stall behind the mount churn.

## RAM disks

A legacy DiskImages RAM disk lives in the `diskimages-helper` process that `hdiutil attach ram://<n>` forks; the helper
calls `setsid` and serves the disk until it is detached. A job's conclusion retires every member that outlives its
leader, `setsid` lives included (11_shell.md, "Process identity and signal ownership"), so a helper a job forked dies
with that job, and the disk with it, under every other job's use of the disk: open files on it read EIO, and its paths
ENOENT.

The helper of a RAM disk a host-shared volume lives on belongs to the gateway, which no job contains; a job's retirement
must never reach it. `ram-lease` forks `hdiutil attach -nomount ram://<n>` from the gateway, through
`SystemCommandRunner` under the storage class of the gateway's own disk-lifecycle lease, as a protected disk-image
command that is never killed. The request names a size and nothing else; no argv, path or option reaches `hdiutil` from
the wire. `sectors` must be a positive integer whose bytes fit in the host's physical memory (`hw.memsize`): a RAM disk
larger than memory is swap. A request with another field, or a size outside that range, is `invalid-request`; an attach
that fails, or a gateway whose daemon supplied no disk runner, is `rejected` with its reason, `hdiutil`'s exit and
stderr included. A gateway on Linux attaches none.

A volume may be reused only with gateway-creation provenance bound to its exact live IORegistry entry. A mounted legacy
volume is not proof of gateway ownership and is never adopted by the new plugin. The production RAM optimization may
report explicit capability or provenance unavailability and run on owned ordinary temporary storage; an I/O failure,
malformed provenance or unreadable pending authority is still an error. Required RAM boundary fixtures never substitute
another medium.

The attach is a lease the requesting connection holds, and every way it ends settles the disk, so no disk outlives every
owner. The gateway keeps its records in `ram-leases/` beside its control socket (mode 0700); each file is written whole
under a scratch name and renamed into place. Before `hdiutil` spawns, the gateway records the attach's intent,
`<pid>-<n>.intent` holding the sectors asked. Right after `hdiutil` answers, on the blocking thread that ran it, the
gateway reads the disk's I/O Registry entry and records the lease, a file named by that entry and holding its whole
disk, then removes the intent; only then does it answer `ramDisk`. An intent that cannot be recorded refuses the attach
before any spawn. A disk whose lease cannot be recorded is detached by its entry. A disk whose entry cannot be read is
never detached by its name, which proves nothing once the registry could not say whose it is; its intent stays. An
attach that failed keeps its intent too, since it may still have made a disk; one refused before its spawn removes it.
Each of these is `rejected`. The client keeps the connection open and writes one end line, which decides the lease
(`cowshed-gateway`'s `ram_lease` core):

- `{"end":"keep"}`: the disk is the caller's from then on. The gateway removes the record and answers `ok: true`. A
  record it cannot remove would make the next startup scan detach a disk its owner uses, so the gateway then detaches
  the disk and refuses the keep as `rejected`.
- `{"end":"release"}`: the gateway detaches the disk and answers `ramDetach` exactly as `ram-detach` does.
- Any other line: the gateway detaches the disk and answers `invalid-request` naming the detach's outcome.
- No line: the connection ended or broke first, its owner dead, killed or gone past its deadline. The gateway detaches
  the disk; nobody is left to answer.

Each detach is the registry-bound one `ram-detach` runs, on a blocking thread no connection owns. The record goes only
once the entry is no longer registered right after the detach: an entry id is never reused, so only its absence proves
the disk gone. An entry still registered, with or without its whole disk (busy, so the unforced detach failed, or not
started), or a registry that cannot be read, keeps its record. A gateway that stops while it holds a lease, its
connections aborted with it, leaves the record; one that stops mid-attach, aborted, killed or past its drain while
`hdiutil` still runs, leaves the intent. The gateway's startup scan reads every record and intent before its control
socket serves, so each is a previous gateway's, and reads then, for each intent's size, the RAM disks of that size this
user attached that nothing mounts. On a blocking thread it detaches each recorded lease's disk, removing the record by
the same rule, and each such disk no record names; an intent goes once every disk of its size it found has left the
registry. A scratch file a writer died before renaming is removed, and a file that names no lease or intent is said and
left in place. The scan is the only retry: a record or intent waits for the next gateway start, never for a timer. The
gateway says every lease it detaches on its stderr, as
`cowshed: ram-lease <device> entry=<entry> <why>: detach outcome=<outcome>; <record>`.
`cowshed: ram-lease <device> entry=<entry> <why>: detach outcome=<outcome>; <record>`.

A caller reads a `ram-detach` answer past its heartbeats under the silence rule of "Deadlines" (60 s before the first
heartbeat, 15 s after each one) and under no total ceiling, so a creator waiting on a stray's detach waits as long as
the detach runs. A silent gateway ends that wait `SILENT`, naming the socket, the bound, the time waited and the last
progress; the detach's custody stays in the volume's ledger until its late terminal answer or its entry's absence.

A kept disk's caller owns the volume on it and detaches the disk only through `ram-detach` naming its entry and whole
disk. It never detaches one through `disk-command`, and never with `-force`. The helper's own session keeps it out of
the gateway's process group, so a gateway restart leaves a kept disk attached. A volume counts as its own only the disks
of its uid and size that carry its exact volume name at its mountpoint or staging, or whose registry entry its ledger or
a receipt records, the ledger's record of the disk a creator kept included (written before the keep, so a volume
unmounted from under its marker leaves a disk the record still names); it reclaims those strays and ignores every other
disk, so a disk of another namespace, a test's, is never taken for production's.

`ram-detach` is the gateway's other RAM disk mutation and has the kept disk's owner. The gateway forks
`hdiutil detach <device>` through `SystemCommandRunner`'s registry-bound detach under the storage class of its own
disk-lifecycle lease, as a protected disk-image command that is never killed. Inside the grant, immediately before the
spawn, the runner reads `registryEntry` again and spawns only while that entry still registers `device` as its whole
disk, so a name recycled while the request queued is never detached. The request names that pair and nothing else:
`device` is a whole disk, `/dev/disk<N>`, and `registryEntry` a nonzero entry id written `0x` and lowercase hex without
leading zeros. Any other field or form is `invalid-request`, which dispatched nothing. There is no force: a disk still
in use stays attached, and its caller keeps the staging it owns.

Once dispatched, the detach runs on a gateway blocking thread that no connection owns: the requester's disconnect, its
death and its job's retirement never cancel or signal it, and the gateway reaps the exact `hdiutil` child before it
answers. The answer is `ok: true` with `ramDetach`, whose `outcome` says what is known:

- `terminal`: `hdiutil` ran and was reaped. `status` is `{"exit":<code>}` or `{"signal":<number>}`; `stdout` and
  `stderr` are its output as lossy UTF-8, each cut to the 64 KiB inline output frame (`MAX_INLINE_OUTPUT_BYTES`,
  07_api.md) with `stdoutTruncated` and `stderrTruncated` saying whether it was. Only exit 0 detached the disk.
- `not-started` with `reason`: refused before any spawn, so nothing was detached. The entry no longer registers `device`
  or could not be read; Disk Arbitration would put the release behind an administrator prompt or cannot read the disk's
  owner; the spawn failed; the gateway has no disk runner (a gateway on Linux detaches none); or the blocking thread was
  cancelled before it ran.
- `unknown` with `reason`: `hdiutil` may have run, but its end was not observed: a wait or reap failure, an end with
  neither exit status nor signal, or a blocking thread that panicked. The caller fences the disk as possibly detached
  and settles it by the entry's presence in the registry, never by assuming either end.

A requester that receives no answer knows no more than `unknown`. The gateway says every outcome on its stderr, as
`cowshed: ram-detach <device> entry=<entry> outcome=<outcome>` followed by the status or the cause.

The regression is `cowshed-gateway`'s `a_ram_disk_the_gateway_attaches_outlives_the_job_that_asked_for_it`: a fixture
gateway on its own test namespace's socket attaches a disk of a size no other process uses for a job the test's process
monitor owns. When the job concludes, its retirement signals no `diskimages-helper` and the disk stays registered; the
same attach forked inside the job is retired with it and the disk leaves the registry. Only the fixture's own disks are
detached. The detach's are `cowshed-gateway`'s `ram_detach` tests, each on a fixture gateway of its own with disks only
it attached: `a_ram_detach_outlives_the_requester_that_asked_for_it` kills a job's requester and retires its job while
the detach waits behind a namespace phase the test holds; the retirement signals no `hdiutil`, and the disk leaves the
registry once the phase drains. `a_ram_detach_refuses_an_entry_that_does_not_register_the_device` swaps the entries of
two fixture disks, answers `not-started` for both and leaves both registered, then detaches one by its own entry while
the other stays registered under the same whole disk. The lease's decisions are `ram_lease`'s table tests, and its
connection boundary is `control`'s `ram_lease` tests on in-memory disks: an owner gone, kept, released or garbled, and a
startup scan of a previous gateway's record. The actual runs are `cowshed-gateway`'s `ram_lease` tests on real fixture
disks: `a_ram_lease_whose_owner_ends_without_keeping_it_leaves_the_registry` ends a lease with no line and finds the
disk gone once the gateway closes the connection; `the_next_gateway_detaches_a_lease_a_stopped_gateway_held` drains a
gateway holding a lease, finds the disk still registered, and starts the namespace's next gateway, whose startup scan
detaches it.

## The mbx store sweep

mbx's automatic sweep (`mbx gc --automatic`) collects the one store every job's builds share (03_caches.md, "mbx"), so
it is a host-shared resource, never a job member (11_shell.md, "Shell activation and process reuse"). A collector a
build forks leaves the build's process group (`process_group(0)`) but not its job: the job's conclusion retires it with
every member that outlives the leader, and mbx, which stamps a sweep only once it completes, starts the next build's
sweep from the top. On 2026-11-10 one sweep started three times in 23 minutes this way, about 2.0M distinct paths looked
up per start, the host's largest source of vnode churn. So no build in a job starts it: every job's canonical mbx
environment carries `MBX_GC_AUTO=0` (11_shell.md, "Canonical mbx environment"). The gateway runs it instead, as it forks
a RAM disk's helper (above), outside every job.

The gateway's `mbx-sweep` thread runs the installed mbx, the realpath of the `bin/mbx` link setup pins (14_nix.md,
"mbx"), as `mbx gc --automatic`: once when the gateway starts serving, then 5 minutes after each run ends. The run
decides for itself whether a sweep is due. mbx takes its `collector.lock`, and a run that finds it held exits at once;
it then compares its `last-sweep` stamp with `gc.interval`, one `stat` and at most four `statfs` when nothing is due.
Five minutes is mbx's shortest interval, the one it keeps while a disk is short of `gc.min_free_size`
(`LOW_DISK_INTERVAL`), so a sweep that comes due starts at most five minutes late, at the default one-hour interval or
the low-disk one. The run gets nothing of the gateway's environment but `HOME`, so mbx reads the host's own settings,
and an operator's `gc.auto = false` still turns collection off; and the store's spelling in the canonical environment:
`MBX_CACHE_DIR` naming `<build cache>/mbx`, and `MBX_TARGET_VIEWS=1`. The store is named once, when the timer starts: a
gateway that starts with no build-cache volume mounted starts no timer and says so, since without one no job has an mbx
store (15_capabilities.md, "mbx detection"); its next start sweeps. While no mbx is installed, or its link does not
resolve, no run starts; the gateway says why on its stderr once, and again only when the reason changes.

<a id="smoo/cowshed!n/mbx-sweep-own-group"></a>Each run leads a process group of its own, so neither a job's retirement
nor launchd's teardown of the gateway's group (launchd.plist(5), `AbandonProcessGroup`, which the agent leaves unset)
reaches it. Its stdin and stdout are `/dev/null`, and its stderr is appended to mbx's own sweep log,
`<store>/actions/gc/v1/sweep.log`, as mbx's own collector's is. The timer opens the log once, when it starts, and every
run appends through it; a log that cannot be opened leaves every run's stderr discarded, said on the gateway's stderr,
since a full disk is when the sweep matters most. The thread waits for each run's exit before it counts the next five
minutes, so the gateway never starts a run beside a running one. That wait has no bound: the run's own end ends it, and
a run started beside it would find `collector.lock` held and exit. The gateway's stderr names every run,
`cowshed: mbx sweep pid <pid> started: <program> gc --automatic, MBX_CACHE_DIR=<store>`, and its exit status and wall
time.

A gateway restart or an install leaves a run in flight running: it is no member of the gateway's group, and launchd
reaps it once it ends. The next gateway's first run finds `collector.lock` held and exits, and the timer runs again five
minutes later. A run that ends without completing anyway, killed or cut by a reboot, costs only what mbx's phase resume
leaves: the next run within the interval skips the phases the cut one completed (mbx's `gc --automatic`).

The regressions are `cowshed-core`'s `a_build_never_starts_the_automatic_sweep`, the canonical environment's
`MBX_GC_AUTO=0`, and `cowshed-gateway`'s `the_gateway_sweep_belongs_to_no_job_and_never_stacks`: a job runs while the
timer starts a stand-in for the installed mbx behind a fixture home's link. When the job concludes, its retirement
signals no sweep, the sweep runs on with `HOME`, the store and no `MBX_GC_AUTO` in its environment, and its stderr is in
the store's sweep log; the same sweep forked inside a job is retired with it. Each sweep reports whether another of its
store was running when it started, and the next one starts, alone, only once the first has ended. Since each sweep leads
its own group, nothing but its fixture ends one a failed test left waiting: the fixture's store is its fake's release
fifo's only writer, so dropping it, on every way out of a test, closes the fifo, and it kills the group of any sweep
still running after that. `a_failing_body_leaves_no_sweep_behind` panics while a sweep waits for its release and finds
no member of that sweep's group running.

## Host scheduling

The kernel schedules runnable threads and their I/O. Resource admission has one authority: with mbx present on the host,
mbx's machine-wide pool is the CPU and measured-memory ledger; without it, cowshed's existing mechanism is unchanged:
per-job jobservers and the Nx/bounded-exec cpu-pool, not a host token ledger. Class placement still tells the kernel
whose runnable threads take precedence ("Classes"). The owner's ruling, 2026-10-27, selects this boundary. A job that
declares its parallelism is admitted against that same pool as one hold for its life ("Held jobs"); that is no second
ledger. Nor is what a land's gate takes while it runs ("A land's gate takes tokens back"): the supervisors read back the
jobserver tokens of running jobs and give them back when the gate ends. That decides no admission, since mbx still
admits every compile, lease and hold, and it keeps no count of its own, since a fifo's token bytes are the count (the
owner's ruling, 2026-11-25).

### Pool selection and revision

**Present on the host** means the mbx installed with the running cowshed build is available at that build's pinned git
revision (14_nix.md, "mbx"): the host link beside the installed cowshed resolves to its executable. An arbitrary `mbx`
on the operator's PATH does not select the host scheduler. A link that does not resolve is a broken installation: it
gives no project mbx, and doctor and `cowshed setup` report it. An installed mbx that cannot be executed is an admission
failure, not absence. With no installed host mbx, the non-mbx behavior below applies unchanged.

The host decides, and a project never does (15_capabilities.md, "mbx detection"). With no installed mbx, a link that
does not resolve (a collected store path), or a resolving link whose shim directory `cowshed setup` has not provisioned,
a Cargo project gets no mbx contribution and its Cargo runs on the non-mbx mechanism until setup; admission refuses
nothing for it. With a resolving link and its provisioned shim directory, every Cargo project gets the mbx capability
with no opt-in of its own: no project file, devenv pin or shell activation selects or refuses it. An installed mbx that
cannot be executed refuses job admission as `mbx-host-missing`, naming the executable, the cause and the remedy
`cowshed setup`; an installed mbx whose store has no provisioned build-cache volume is refused the same way as
`mbx-build-cache-missing`. Doctor reports those findings and the broken link. Running that Cargo pool beside the non-mbx
mechanism would violate the single-ledger boundary.

The one pool is the pool of the shared store (03_caches.md, "mbx"). All Cargo sessions and external reservations use the
same cache directory and the same host CPU/memory settings, not per-project or per-job copies. mbx owns that pool's
lifecycle; cowshed starts no pool daemon and keeps no second resource ledger. One pool preserves single-flight:
identical compilations in different sheds wait for one producer and restore its result, rather than compile twice. mbx
documents both the pool and in-flight registry as cache-directory scoped
([Machine-wide scheduling](https://mr-boxington.jdx.dev/how-it-works#machine-wide-scheduling)).

The installed mbx's host-global settings retain memory scheduling. `scheduler.memory = "none"` is the typed host finding
`mbx-memory-unscheduled`: doctor reports it and mbx-mode admission refuses with the remedy to set a memory budget. It
never selects a CPU-only pool or cowshed fallback, because that would discard the measured-memory ledger.

The mbx a Cargo project's Cargo runs is the host's, never the project's. The capability's route leads the job's PATH
with the shim directory (11_shell.md, "Canonical mbx environment"), and the shim there runs the installed mbx whatever
mbx the project's devenv holds. A project that pins its own mbx, or carries its own Cargo shim, is therefore admitted
with the installed one winning: nothing compares the two, so no release string, realpath or revision of the project's
refuses it, and it is no finding. Admission never selects another pool or falls back to cowshed's cpu-pool for that
project. A project without the capability (no Cargo convention, the capability disabled, or content freshness on;
15_capabilities.md, "mbx detection") gets no mbx environment merely because the host has mbx; its work uses external
reservations under "Parallelism inside a job".

**Enforced by:** the host-selection, project-pin and one-pool tests under "Required scheduling evidence"; those tests
must exist for Phase 2.

### Classes

A requester names its job's class in the exec request: `ExecClass`, one of `interactive`, `gate`, `background`,
`resident` or `interactive-resident`. The CLI's `cowshed exec --class` and the API's `class` field are that one typed
value (07_api.md, "CLI and API exec parity"), so an embedding executor declares a class exactly as the CLI does. Only
the trusted coordinator/operator route may ask `gate`; a worker that asks it is refused with typed class-not-permitted
before any job or spawn effect. Ordinary commands default to `background`. A class is fixed at the job's birth; no live
transition moves a running job between classes (an interactive job's decay, below, changes the pool band its asks take
and its nice, never its class, its cgroup or its record's class). The table owns kernel placement and the non-mbx
pressure policy. With mbx selected, all classes use its admission and pressure policy ("Memory pressure"). mbx's pool
has three bands, `interactive` before `normal` before `low`, each ordered shortest predicted first with aging ("Held
jobs", Order). The land gate has `MBX_SCHEDULER_PRIORITY=normal`; background and resident work has `low`; interactive
work has `interactive` and decays by how long its job has run since its first admitted ask: its asks are `interactive`
for 120 s from that first admission, then `normal`, the gate's band, until 240 s, then `low`. So a check, lint or test
an agent waits on after an edit runs ahead of the gate's waiting leaves, and a run that turns out long stops crowding
interactive work and then gates — and crowding needs cores, so time spent before a job's first grant does not count
against it (measured: a job 274 s old at its first ask entered at `low` and waited 13 min; replaying the 2026-11-10
calibration with the first-admission clock moves gate span +0.1 % and edit-to-result p95 +0.1 s, within noise). Given
that recorded first admission, the decay is stateless per ask: the supervisor exports an interactive job's start as
`MBX_SCHEDULER_JOB_STARTED_MS` and its incarnation-qualified id (`job-<incarnation>-<id>`, unique across the host's
supervisors) as `MBX_SCHEDULER_JOB_ID` (every other job exports both empty, so a job started inside an interactive one
never inherits its clock); mbx records the job's first admission in its pool state keyed by `(id, start)`, computes each
ask's band from it when the ask enters the queue, and names a decayed band in its decision record, and nothing already
granted is re-ranked, since nothing is preempted. That record expires with the last lease or waiter carrying the job's
key, and a restart of mbx's pool state loses nothing but the band of jobs already running past their bound. The
supervisor's kernel nice step stays on the job's start, since the supervisor sees no mbx grant: it re-nices the job's
process group to the gate's nice at 120 s and to background's at 240 s. A step writes nothing to the job's output: it is
one `info` row of the job's span (`job.decayed.gate`, `job.decayed.background`; 13_telemetry.md, "Job span segments"), a
transition recorded for its own reason, and mbx's decision row names each decayed ask (on Linux, where a job's cgroup
cannot move between class cgroups, the nice step is skipped, its row still recorded, and the pool band alone decays). An
interactive-resident's age says nothing of any one request it serves, so its requests decay, each from its own first
admitted ask: it names a request's start and id to the work that request starts, as `MBX_SCHEDULER_JOB_STARTED_MS` and
`MBX_SCHEDULER_JOB_ID`, and mbx decays that request's asks as it decays an interactive job's, so a long check a live
turn awaits stops outranking a land's gate at the same bounds. Its process's nice does not step, since it goes on to
serve later requests and a nice is never raised again: its decay is the pool band's alone. Interactive work is never
held: like a gate, its leaves are admitted one by one (`cowshed exec --class interactive` refuses `--want`). The owner's
rulings, 2026-11-10: "a coding agent must be able to execute 1 test under interactive, above background", with the decay
through the gate's band to background, at bounds the measurements choose. Measured 2026-11-10 (edit-feedback runs from
agent transcripts replayed through the lane model, 12 configurations of 24 paired seeds): against 30 s and 120 s, 120 s
and 240 s cut the p95 from edit to result by 27 s and raised the share of runs that finish within 240 s, the window a
coder's prompt cache stays warm, from 97.9 to 98.8 %, for 2.8 % more gate span; the p95 is flat for a first bound from
115 to 145 s, and the gate's span prices a second bound past 240 to 280 s. The same mapping supplies
`mbx reserve --priority` and the priority of a leaf's request to its Nx run's reservation endpoint. The supervisor
exports the job's value again as `COWSHED_MBX_SCHEDULER_PRIORITY`, which `.cowshed/env` restores after its own canonical
`low`, so a shell activation inside a gate's command (a `direnv exec` in its script, say) keeps `normal`; on 2026-10-31
every reservation of a downstream land gate entered the pool at `low`. Kernel nice and cgroup placement do not create
another pool.

| Class                  | What runs in it                                                                                                       | Nice | Linux cgroup                                                                 | Without mbx: waits on memory pressure | Without mbx: ended at macOS Critical |
| ---------------------- | --------------------------------------------------------------------------------------------------------------------- | ---- | ---------------------------------------------------------------------------- | ------------------------------------- | ------------------------------------ |
| `interactive`          | work a person or model waits on, declared by the requester that awaits its result                                     | 0    | `interactive`                                                                | never                                 | never                                |
| `gate`                 | a land's gate job, a train's proof and the jobs a land's own steps start ("A land is a gate job"); trusted route only | +5   | `gate`: `memory.low` max                                                     | never                                 | never                                |
| `background`           | every other exec, the default                                                                                         | +10  | `background`: `memory.high` ½ host, `memory.max` ¾ host, `memory.swap.max` 0 | yes                                   | youngest first                       |
| `resident`             | a process idle between the requests it serves: a shed's Nx daemon, a worker that runs each request it is sent         | +10  | `background`                                                                 | never                                 | youngest first                       |
| `interactive-resident` | a resident whose requests a person or model waits on, such as an embedder's feedback Nx worker                        | 0    | `interactive`                                                                | never                                 | never                                |

Nice decides whose runnable threads win a core when more are runnable than there are cores: an interactive thread before
a gate thread, and a gate thread before a background one. On an idle host every class runs at full speed. Nice is never
negative. On macOS, where it is each process's priority, raising one above the supervisor's own takes a privilege no
supervisor holds, so the order is made by lowering it: interactive at the supervisor's own nice, gate five below it,
background ten below it. On Linux the table's value itself is the class cgroup's `cpu.weight.nice`, a weight: one step
is about 55:45, so five steps are about 3:1, and interactive, gate and background share contended cores about 9:3:1. A
resident costs no runnable CPU while idle; with mbx selected, its external reservation still lasts for its admitted
work.

**Linux.** Every job runs in its own cgroup v2, `<class>/job-<incarnation>-<id>` under the supervisor's delegated root
(07_api.md, "Process-tree observations"); the incarnation is in the name because job ids repeat across workspaces. There
is one class cgroup per nice of the table — `gate`, `interactive` (with interactive residents) and `background` (with
residents) — beside the controller's own `controller` leaf, made and written when the supervisor opens its delegation,
and shared by every workspace. The class sits directly under the root because a weight compares siblings only: there the
gate's weight meets all background work together, about 3:1 however many background jobs run, where a level per
workspace would rank a gate in one shed only against its own shed's jobs. The supervisor enables the `cpu`, `memory`,
`io` and `pids` controllers in the `cgroup.subtree_control` of the root and of each class cgroup (`io` for the `io.stat`
accounting of 07_api.md) and writes:

- on each class cgroup, the class's nice as `cpu.weight.nice`; a job writes no weight of its own, so the jobs of one
  class share its weight equally;
- on the `gate` class cgroup and on each gate job, `memory.low` `max`: the gate's pages are reclaimed last, and the
  protection holds exactly the pages the gate holds, nothing idle. Protection flows down only through cgroups that hold
  it (unless cgroup2 is mounted `memory_recursiveprot`), so each job carries it too, and it reaches only as far as the
  delegated root's own `memory.low` (systemd `MemoryLow=`) lets it;
- on the `background` class cgroup, `memory.high` at half the host's physical memory, `memory.max` at three quarters of
  it and `memory.swap.max` 0, bounding background and resident work as a whole. Past `memory.high` the kernel throttles
  and reclaims it and never kills it, so background work does not grow past half the host unchecked; `memory.max` is the
  kernel's kill backstop, inside the background class only, before the host and the gate run out; and background work
  never swaps the host;
- on every job but a gate's, `pids.max` 16384, far above a cargo or nextest tree on a large host, so a fork bomb fails
  with `EAGAIN` inside its own job; a gate is never limited (08_testing.md, "The landing gate is never CPU-limited").

`cpu.max` is never written: a quota strands idle cycles exactly as tokens did. No `io.weight` is written: proportional
I/O control needs `io.cost.qos`, which only root may configure. A controller the delegation lacks, or a file the
supervisor cannot write, refuses the job's admission with a typed error naming it and removes the job's empty cgroup: a
job never runs unplaced (07_api.md). No per-process nice is placed on Linux: inside a cgroup it would order only threads
within that group, and the class cgroup's weight is what the host sees.

What the code establishes on Linux is the static order above: class cgroups as siblings under the delegated root, each
with its class's `cpu.weight.nice`, written once when the delegation opens. A cgroup's weight governs every thread in it
whatever that thread's own nice or policy, so Linux has no counterpart of macOS's QoS-tagged threads. **Open, to be
measured on a delegated Linux host:** whether changing the background class while a gate holds work, by lowering its
`cpu.weight` live or by writing its `cpu.idle` 1 (kernel 5.15 and later), and restoring it when no gate does, gives the
gate more of the contended cores than the static 3:1 without stranding idle cycles, and how fast each change takes
effect on threads already running. Both files are writable inside the delegation without privilege; neither touches I/O.
Until that is measured, the static weights stand.

**macOS.** macOS has no cgroups, so the class is the job's nice, `setpriority(PRIO_PROCESS)` alone, placed on the job's
first process and read back before the command runs (11_shell.md, "Job admission and class placement"). Nice orders only
threads without a QoS class: XNU derives a QoS-tagged thread's priority from its QoS alone (`thread_recompute_priority`,
`osfmk/kern/thread_policy.c`), and every thread measured in a job's processes, main and worker, carried QoS `DEFAULT`,
base priority 31, whatever its process's nice. For a thread without one, the Clutch scheduler runs a higher base
priority first and bounds a lower bucket's lateness, so a background thread at +10 is late but never starved, and +10
(base priority 21) stays in the non-UI band, eligible for performance cores.

**On macOS the order between classes is admission, not OS priority.** Where threads contend, what a gate gets over
background work is decided by who holds capacity: mbx's pool bands where mbx is selected, a job's jobserver tokens where
it is not ("Host scheduling"). No lever the supervisor can apply to another process orders their CPU without throttling
their I/O, which the next paragraph forbids. Measured 2026-11-25 (edb4ffaaa4) at host load 40 to 110: each lever's
effect read first from the kernel (each thread's priority, ceiling and QoS from `PROC_PIDTHREADINFO`, and the effective
disk tier), then a gate's CPU against a background child's, and the child's unlink phase, timed in interleaved pairs
against a baseline, with each arm's host load recorded:

- nice +5 against +10: priority 31 for both threads, CPU 1.0 : 1;
- a `utility` QoS clamp at spawn with disk policy IMPORTANT: priority 20 and CPU 15 : 1, but the clamp's disk tier
  overrides IMPORTANT (`qos_iotier`, `osfmk/kern/task_policy.c`) and the child's unlinks took 26 times as long per file;
- `PRIO_DARWIN_BG` set on a running process: priority 31 to 4 within 0.1 ms and back as fast when cleared, CPU 25 : 1,
  unlinks 105 times as long per file, and 79 times with its I/O at UTILITY, the mildest `IOPOL_SCOPE_DARWIN_BG` accepts
  (IMPORTANT is `EINVAL`);
- throughput and latency tiers (`taskpolicy -t -l`) on a running process: no priority change, CPU 1.0 : 1;
- `PRIO_DARWIN_ROLE`: `ENOTSUP` for a process that is not an application.

A thread can opt itself out of its QoS: `setiopolicy_np(IOPOL_TYPE_DISK, IOPOL_SCOPE_THREAD, IOPOL_IMPORTANT)` strips
it, the thread keeps disk tier 0 and then honours nice (priority 21, CPU 2.7 : 1). Only the process itself can do that.
Two readbacks do not report what the kernel applies, so neither verifies a lever:
`getpriority(PRIO_DARWIN_PROCESS, pid)` reads the caller's own task policy rather than the target process and returns 0
for a process another one backgrounded, and `getiopolicy_np` reports the requested disk policy, not the tier a QoS clamp
imposes. A thread's priority and ceiling from `PROC_PIDTHREADINFO` show both.

**On macOS nothing cowshed starts is throttled for I/O, but for one case.** No process cowshed spawns that opens a path
under the store or a workspace runs under `PRIO_DARWIN_BG`, a QoS clamp (`taskpolicy -b`,
`taskpolicy -c utility|background`) or a disk I/O policy below IMPORTANT, and every cowshed launchd agent is
`ProcessType=Interactive`, except a job that runs on past the tokens a land's gate left it while the host has no idle
core, which is set `PRIO_DARWIN_BG` until a core is idle again or that gate ends ("A land's gate takes tokens back").
Its disk I/O is throttled for that span, 79 to 105 times its unlink wall per file as measured above, and no other job's
is: the cost falls on the job that would not give the gate its cores. Those mechanisms throttle a process's disk I/O
along with its CPU, and a throttled thread sleeps while it holds work other writers wait behind:

- 2026-10-22 (57b1c81bc0): the image-freeing thread under `IOPOL_THROTTLE` slept on 1,213 of 1,963 metadata reads at a
  20.1 ms median; an unlink took 53.1 s against 7.6 s at normal policy, and a probe writer's p50 rose from 0.2 ms to
  10.6 ms (01a_apfs.md, "Freeing an image").
- A launchd `Background` process type made a 0.7 s shell loop take 1 to 30 s and `direnv export json` take 537 s at load
  80; a `utility` clamp made a cold SQLite open take 34.5 to 54.5 s against 2.4 to 2.7 s.
- 2026-10-16: the landing gate took 40 minutes under `taskpolicy -b` with `--parallel=2` against 4m44s at default
  priority (08_testing.md, "The landing gate is never CPU-limited").
- 2026-11-09: a gate-shaped pass (10,000 8 KiB files written, 100 `F_FULLFSYNC`, three `lstat` passes, cold reads,
  unlinks) in one shed, beside six writers in another shed (64 MiB uncached writes with an `F_FULLFSYNC` each, and 4 KiB
  create, `lstat` and unlink churn), four interleaved rounds per arm. Under `IOPOL_THROTTLE` the writers in their shed's
  image kept 102 MB/s, against 85 MB/s at default, because a shed's disk I/O reaches the disk as its image's
  backing-store I/O. The gate took 1.53 times its time alone, against 1.69 times. On the host's own volume, throttle
  held the writers to 37 MB/s against 139 MB/s, and the gate still took 1.26 times against 1.31 times. What it lost was
  its barriers: its `F_FULLFSYNC`s took 1.8 s alone and 3.9 to 4.7 s beside the writers at every tier, because each one
  flushes the whole device. [laws/io_tier.bend](laws/io_tier.bend) models the tiers: under `Tier`, a low request holding
  a lock a gate waits on does not move while the window runs (`throttled_holder_stalls_the_gate`).

<a id="smoo/cowshed!n/a-lands-gate-takes-tokens-back"></a>**A land's gate takes tokens back.** While a land's gate runs,
every supervisor takes the jobserver tokens of the jobs it withdraws from back out of their fifos, and gives them back
when the gate ends. A job that runs on past what it was left is set `PRIO_DARWIN_BG` on macOS, but only while the host
has no idle core, and returns to its class as soon as a core is idle again. Every other job keeps running on what it
has: none waits, is held back, stops or loses its class, and every mbx lease and hold stays as admitted ("Landing gets
priority, never exclusivity"). Why: the gate must finish quickly, so a job that will not give it its cores is
backgrounded while it takes cores the gate needs; and idle cores must never starve other work, so a host with a core to
spare backgrounds nothing. The background tier is starved by any foreground work whatever the idle cores, and a starved
test is killed as wedged at its no-progress bound: measured 2026-11-26, during two land gates on a host about 38 % idle,
about 30 nice-10 test, compile and plugin processes ran at priority 4, and test targets hit their 180 s bound. Class
placement alone does not give the gate the host on macOS ("On macOS the order between classes is admission, not OS
priority"), and the pool admits but never takes back what it admitted.

- **A land's gate, and only a land's.** The span is a gate-class job named by its lander (`COWSHED_LANDER`, which only
  `cowshed land` sets, "Gates and lands"), from its admission to its end, whatever its verdict; a land whose gate runs
  several such jobs has one span while any of them runs. A train's proof, an operator's gate-class run and a land's
  `--check` command carry no lander and start nothing. The supervisor that admits such a job tells the gateway, which
  owns the land turns, at its admission and at its end; the gateway holds the span while any registered job lives, and a
  supervisor whose connection ends drops its registrations with it.
- **Every supervisor hears it.** Each served supervisor holds one watch on the gateway's gate state, a long answer under
  the heartbeats of "A long wait has no total ceiling": a state change is written when it happens, and the state again
  every 5 s. A supervisor that hears no state for the silence bound (15 s), or whose watch ends, takes the state to be
  off. So a gate's end, or the gateway's, gives every token back within one heartbeat of it.
- **Whom it withdraws from.** Every job that is not gate-class: `background` and `resident`, and an `interactive` or
  `interactive-resident` job once its asks have left the `interactive` band. That is the decay's own clock, 120 s from
  the job's first admitted ask (above), read from mbx's record of that admission through its published inspection
  (`mbx stats --scheduler --json` names each job key's first admission); a job mbx has not yet admitted is still inside
  it. A supervisor reads that inspection only during a span, once per heartbeat for all its jobs, never per job, so a
  host with no land's gate running pays nothing for it. An interactive job inside its first band is above the gate in
  §Classes' order and keeps its tokens; one that has decayed is crowding the gate, as the decay itself says, and is
  withdrawn from like background. A gate-class job is never withdrawn from, a train's proof included.
- **The fifo drained by its server, no count beside it.** The supervisor already holds each job's fifo open read-write
  ("The fifo is the job's free count"). To withdraw, it reads every token byte the fifo holds and every one a holder
  returns, and keeps them; at the span's end it writes them all back. Only the implicit first token cannot be taken, so
  a job that respects tokens runs on one core. A count the server checks before refilling would stop only refills: a
  tool gives its tokens back at its own pace either way, and the drain takes each one the moment it comes back, with no
  state but the bytes it holds. Measured 2026-11-24 (1ba9b6448a, a rustc-shaped client of 18 tokens and 36 workers on an
  18-core host): the fifo drained in 84 to 430 ms; with all tokens taken the gate got CPU 162 to 207 : 1 over it, and 1
  : 1 before; given back, the client recovered within 0.52 s; and its unlink phase took at most 1.2 times its time
  untouched (8a11a9bbb4), so the drain throttles no I/O. A nested exec shares its parent's fifo and is withdrawn from
  with it. With mbx, a Cargo leaf reads its job's fifo, so the drain bounds its compiler fan-out too.
- **A job that does not respect tokens, by what it does, while the gate is short of cores.** A tool's use of the
  jobserver is its behaviour, not its name, so it is measured. After a grace of 1 s from the drain's start, over each
  window of 3 s, the job's CPU is the rusage its process tree gained between the supervisor's process-tree samples at
  the window's ends (07_api.md, "Process-tree observations"), never one sample, and the host's idle CPU is the idle time
  the kernel counted across all cores between the same two instants (`HOST_CPU_LOAD_INFO` ticks on macOS), never a load
  average. A job whose CPU over a window exceeds 1.5 cores per token it still holds, the implicit one counted, is set
  `PRIO_DARWIN_BG` if over that same window the host had less than one core idle. A job that never read a token, its
  fifo never below `g − 1` bytes since it started (the server's own descriptor answers how many it holds), holds only
  the implicit one and is judged by the same rule from the span's start. A non-Cargo leaf under an mbx reservation,
  whose runner reads no jobserver, is such a job: its job is set `PRIO_DARWIN_BG` if it runs on its grant while the host
  has less than one core idle, and its lease is untouched. The grace and the window are the measured drain (at most 0.52
  s in five of six runs, 1.5 s in the sixth) with room.
- **`PRIO_DARWIN_BG` on the whole tree, and off again.** The supervisor sets it on each live process of the job's tree,
  and on each process its observer sees start while it holds, since a process spawned before keeps its own policy. Its
  windows go on while it holds, and it clears it on each process of the tree at the end of the first window over which
  the host had at least one core idle, at the span's end, when the job ends, and when the supervisor stops hearing the
  gate state: a process spawned while it was set inherits it and keeps it after its parent's is cleared, so no clear is
  of one process. A job cleared while the span still runs is judged again from its next window. On Linux a job's class
  cgroup weight is unchanged and nothing is set; whether a cgroup's `cpu.idle` should serve there is open with the Linux
  question above.
- **What a crash leaves.** `PRIO_DARWIN_BG` outlives the process that set it. Before setting it on a process, the
  supervisor reads its threads' pre-set priority ceiling from `PROC_PIDTHREADINFO` and appends that life (its pid,
  `p_uniqueid` under `kern.bootsessionuuid`, and pre-set ceiling) to its group ledger (11_shell.md, "Supervisor
  recovery"). A process already reading 4 before any set is not one cowshed backgrounded and is never set, recorded or
  cleared; a child first seen at 4 while its job is backgrounded takes its nearest recorded ancestor's ceiling, or is
  skipped if it has none. A supervisor's start clears it on every recorded `darwinbg` life still running before it
  serves anything, as it reads the same ledger to end a dead supervisor's groups; and the gateway, which sees a dead
  supervisor's watch end, clears those recorded lives at once, so no job of a supervisor that is not started again stays
  backgrounded until it ends. The taken tokens need no recovery: they are bytes the dead supervisor held, its jobs'
  fifos go with it, and its next start ends those jobs.
- **Read back, never assumed.** A set or a clear is checked on each process by its threads' priority ceiling from
  `PROC_PIDTHREADINFO` (`pth_maxpriority` 4 while set, and back at its recorded pre-set ceiling after clearing — not 63,
  because a QoS-clamped process returns to its clamp's ceiling, e.g. 20 under `UTILITY` — or every thread above 4 for a
  ledger life written without a ceiling); `getpriority(PRIO_DARWIN_PROCESS)` and `getiopolicy_np` misreport it (above).
  One that does not read back is a `warn` row of the job's span. The job's span records the span's effects as `info`
  rows: `job.tokens.withdrawn` and `job.tokens.restored` with the bytes taken and given back, `job.darwinbg.set` with
  the window's CPU and the tokens it held, and `job.darwinbg.cleared` (13_telemetry.md, "Job span segments").
- **Enforced by** reds of a background jobserver client whose CPU falls while a land's gate runs and recovers within a
  heartbeat of its end; of a job that reads no token and runs past its share, never set while the host has an idle core,
  and set after its window while the host has none, then cleared at the first window with an idle core and at the gate's
  end, each read back; the same pair for a non-Cargo leaf on its mbx grant; of a supervisor killed while a gate runs,
  whose successor clears every recorded life; and of a gateway gone silent while a gate runs, after which every
  supervisor gives the tokens back and clears.

### Memory pressure

**With mbx, mbx owns memory admission.** Compilers charge CPU and predicted memory independently, using mbx's measured
peak history; those are scheduling estimates, not OS memory limits. Live pressure control holds further admissions, not
running processes. Cowshed adds no pressure queue or Critical-pressure kill loop in this mode. Existing kernel placement
and memory backstops remain as specified under "Classes". External-work charges are specified under "Parallelism inside
a job". The signals and prediction policy belong to
[mbx's scheduling contract](https://mr-boxington.jdx.dev/scheduling#machine-wide-compile-scheduling), not a second
cowshed implementation.

**Without mbx, a background start waits while the host reports memory pressure**: on Linux while `/proc/pressure/memory`
reads `some avg10` above 10.00%, on macOS while `kern.memorystatus_vm_pressure_level` reads Warning or Critical. The
supervisor is told the pressure by the kernel, never polls it ("Admission"): it keeps the job `queued` until the
kernel's report lets it start. A test fixture's supervisor is told by the pressure source its fixture injects
(`CanonicalRoots::fixture`), never the real host's kernel. The wait has no deadline and is never a refusal: it ends when
a report drops below the threshold or the requester kills the job. The job's stderr says so, with the reading, as
`cowshed: jobserver wait start queue=memory pressure=<reading>` and then
`cowshed: jobserver wait done elapsed=<waited> status=ok|err`. A reading that cannot be taken fails the job (`failed`,
failure `cpuAdmission`, naming the file or sysctl and its error): a host whose pressure cannot be read is not shown to
have room. Gate, interactive and either resident never wait; a resident's start is small and its requests are what a
person or the land waits on.

**Without mbx, at Critical, macOS ends background work.** macOS charges no job tree to a group the kernel could reclaim
or kill as one, so the supervisor does it. When the kernel reports Critical, each workspace supervisor ends the youngest
of its own running `background` and `resident` jobs through the ordinary kill, reported `failed` with failure `memory`,
its stderr naming the pressure level and the job's resident sum from its latest sample. A supervisor ends one job at a
time: while a job it ended for memory has not concluded, its grace still running, it ends no other, and once that job
has concluded while the last report is still Critical, it ends the next youngest, so each step sees what the last ending
freed. Gate, interactive and interactive-resident jobs are never ended. Linux runs no such loop: its kernel throttles
the background class at `memory.high`, kills inside it at `memory.max`, and `memory.swap.max` 0 keeps it from swapping
the host.

Measured 2026-10-26: six acceptance runs of one repository started together reached load 23 on 18 cores and put 5.9 of 7
GB in swap; a CPU-only budget did not account for that memory. The non-mbx pressure policy above remains the fallback,
while mbx supplies measured-memory admission when present. An ended run is not retried automatically.

### Admission

A workspace supervisor's admission is one state machine, `cowshed-core`'s `runtime::job_admission`: pure, with no clock,
file or kernel of its own. The supervisor feeds it events, each stamped with the instant it observed, and carries out
the effects it answers, in order.

- **States.** A job is `queued` until the host's pressure is known, `waiting` while memory pressure holds it, `pending`
  while a held job of its own checkout and pool priority waits in mbx's pool ahead of it, `holding` while its own hold
  waits there ("Held jobs"), `admitted` once it may start, `running` from its first process's dispatch,
  `ending for memory` once Critical pressure chose it, and concluded when it ends, which takes it out of the ledger.
- **Events.** A start request (job, class, and its ledger: the jobservers, or mbx with the job's hold, its declared
  count or none), a pressure report, a hold's grant, a hold's refusal, a spawn, a cancel and a job's end. A cancel
  removes a `queued`, `waiting`, `pending` or `holding` job at once; an admitted one leaves at its end.
- **Effects.** Admit (make the jobserver and spawn), reserve (start the job's hold in mbx's pool), release (end it), the
  memory wait's and the host-admission wait's start and end lines, refuse (`cpuAdmission`: an unreadable host, or a hold
  mbx did not grant) and end for memory. A job that reserved is released exactly once, when it leaves the ledger.

The policy it holds:

- **Gate before background.** A gate, interactive work and residents are admitted at once whatever the host reports, and
  are never ended for memory; only a background start waits. With mbx an unheld job of every class is admitted at once,
  and mbx's pool orders its leaves by priority: `normal` for a gate, `low` for everything else ("Classes"). A held job's
  hold carries the same priority, so a gate's hold passes every waiting background hold, and a checkout's gate never
  queues behind its own background holds: each pool priority is a lane of its own.
- **Fairness between checkouts.** An unheld job waits on no other job's tokens, so cowshed has no cross-checkout queue
  to order for it. A drop in pressure releases every waiter of every supervisor that hears it, oldest first within each.
  Contended CPU is shared by the kernel's class weights; with mbx, across checkouts, by mbx's one pool, which admits
  each compile and test. Held jobs queue in that pool: each supervisor keeps its held jobs in request order per lane and
  lets one per lane wait there at a time, so a checkout that submits twenty jobs holds one place in mbx's queue and
  checkouts take turns in ticket order.
- **Long holders.** A job's jobserver holds its own constant count `g`, never a share of a host ledger, so a grant made
  on an idle host cannot hold a later start, however long its holder runs. This closes the 2026-10-19 hole, in which a
  grant made while the host was idle never shrank, for cowshed's ledger in both modes (enforced by
  `a_long_holder_admitted_on_an_idle_host_never_holds_a_later_start`). Inside an mbx project, mbx admits each rustc and,
  with `MBX_SCHEDULER_TESTS=1`, each test process of a Cargo run that builds, so a long `cargo nextest` gives its grant
  back as each one exits. A non-Cargo leaf's reservation, and so a nextest run of prebuilt test binaries ("Parallelism
  inside a job"), holds its grant, at most `g` cores, until the leaf concludes ("Tradeoff" under "Status"). Such a
  holder no longer convoys the pool: mbx starts a waiting reservation on whatever cores are free, and lets later
  requests pass one that cannot start until it has waited its aging bound (30 s in the mbx cowshed pins, which its
  endpoint states; mbx's pool rule,
  [Machine-wide compile scheduling](https://mr-boxington.jdx.dev/scheduling#machine-wide-compile-scheduling)). A held
  job keeps its grant for its life on purpose, bounded by its own declared `g` ("Held jobs", Tradeoff).

**The kernel tells the supervisor the pressure.** Each production supervisor opens one kernel feed
(`host_pressure::Feed`) when it starts: one reading, then a new reading each time the kernel notifies a change; a test
fixture's supervisor opens the feed its fixture injected into its `CanonicalRoots::fixture` store instead. On macOS the
notification is libdispatch's memory-pressure source (`DISPATCH_SOURCE_TYPE_MEMORYPRESSURE`, every level), and each
notification reads `kern.memorystatus_vm_pressure_level` again. On Linux it is a PSI trigger on `/proc/pressure/memory`,
`some 1000000 10000000` (1 s of stall in a 10 s window, the 10% threshold above). PSI notifies a rise only, so while the
last reading holds a start the feed reads again at each window's end, the first moment a drop can show; an unpressured
host is read again only when the trigger fires. A kernel that refuses the subscription leaves a feed whose one reading
names why, which refuses every waiting start. Nothing samples the pressure on a timer.

Enforced by the table tests in `runtime::job_admission`, one per rule above; the admission simulator's property test
`held::held_jobs_across_checkouts_keep_the_pool_contract` (`cowshed-admission-sim`), which drives several checkouts'
admissions against mbx's pool as it admits, the simulator's `POOL_RULE`, through random requests, pool passes, refusals,
cancels, spawns and ends, and holds after each of them that the grants never exceed the pool, every admitted held job
holds a grant of at least one and at most its `g` cores, a checkout waits in the pool at most once per priority, no
background hold starts while a gate's hold waits, the requests of a priority that have not aged are granted in predicted
order, an aged request is passed by nothing younger in its priority, every hold is granted once the holds ahead of it
end, and a released pool grants a later hold of the whole pool whole; and
`a_background_start_waits_for_the_reported_drop_and_a_gate_does_not`, which drives a supervisor through a test's
pressure feed.

**The pool's laws.** mbx's pool decision is stated as a model, [laws/admission.bend](laws/admission.bend), which bend2
checks and its Lean-proven kernel checks again (`bend specs/cowshed/laws/admission.bend --verdict`). The pool is a list
of lanes in priority order, one per band: interactive, the gate's (`normal`), background (`low`). An ask enters its
band's lane; an interactive job's ask enters the lane of its decayed band at its elapsed time (`lane`, `iband`). A lane
is two lists: `old`, the requests that have waited their aging bound, in arrival order, and `new`, the rest, so a
request ages within its band and an aged request never passes a fresh one of a higher band. A decision walks the lanes
in order, each lane's `old` then its `new`. Its laws are the policy's contract, for any number of lanes, under today's
arrival order and under shortest predicted first (`Spt`) alike unless named:

- `conserved`, `never_overcommits`: no step makes or loses a permit, so the grants never exceed the pool.
- `lanes_in_order`, `work_conserving`, `first_in_order_filled` hold for every decision while no waiting request names a
  minimum (`min_le_one_is_today`: any trace without one runs exactly as the policy without minimums): after a decision
  each lane needs nothing or every lane after it is as it was; every lane needs nothing or no permit is free, so landing
  gets priority and never exclusivity; in each list a request is filled or nothing after it changed, and a lane's `new`
  changes only once its `old` is filled.
- A request may name a minimum and a party. `a_gatherer_starts_with_its_minimum`: every request granted from `new` holds
  at least min(minimum, want). `only_a_gather_leaves_permits_free`: after a decision no permit is free, or every request
  still waiting is held back by a gather (it gathers, or is low work or of a gatherer's party behind it).
  `gather_ends_at_the_bound`: aged requests are granted as without minimums, so a gather lasts at most the aging bound.
  `round9_gathers_then_starts_on_its_minimum` and `round9_starts_short_at_the_bound` compute the land gate's case below.
  The model holds back only the party's requests after the gatherer in walk order; mbx also holds a same-party request
  that asked later and sorts ahead, or that aged in a lower lane, and the binding's traces stop where those arise.
- `gate_waits_only_for_admitted_work_or_a_gather`, on the pool's three lanes: after a decision every gate request is
  filled, or the low lane is as it was (`low_never_passes_a_waiting_gate`) and no permit is free or every request still
  waiting is held back by a gather (`only_a_gather_leaves_permits_free`). Without a minimum no gather opens, and
  `lanes_in_order_without_min` with `work_conserving_without_min` give the form a land's latency stood on before
  minimums: every gate request is filled, or the low lane is as it was and no permit is free. A gather refutes that form
  (`gate_waits_only_for_admitted_work_refuted`, round 9's state): a gate request that gathers waits beside a free
  permit, and so does a later gate request of its party.
- `decide_never_preempts`, `arrival_never_preempts`, `finish_takes_only_its_own`, `tick_regroups`: no step takes a
  permit from a request but its own end; a tick moves aged requests to `old` with their grants.
- `tick_bounds_wait`: after a tick every request still in `new` has waited fewer ticks than the aging bound.
- `old_stays_in_arrival_order`: an entry's id is its arrival ticket, and every step keeps each lane's `old` in ticket
  order, so requests that age on the same tick keep their arrival order whatever their predictions
  (`same_tick_ages_by_ticket`).
- `spt_keeps_new_sorted` (Spt): every step keeps each lane's `new` sorted by prediction, so a decision serves the
  request predicted shortest first among those that have not aged.
- `spt_serves_shortest_then_the_aged`: computed cases where today serves the first asker, Spt the shortest, and Spt the
  aged request ahead of a newer, shorter one.
- `decay_never_rises`: an interactive job's later ask is never in a higher band than an earlier one;
  `interactive_decays_through_the_bands` computes the bands at 0, 120 and 240 s, and
  `interactive_before_the_gate_until_it_decays` a fresh interactive leaf admitted ahead of a shorter gate leaf, behind
  it once decayed, and in the low lane past 240 s; `aged_gate_stays_behind_fresh_interactive` a gate request aged into
  its lane's `old` still waiting behind a fresh interactive one.

Together they bound every wait: a request is ordered by its prediction for at most the aging bound, then joins `old` by
its arrival among the requests that aged before it, and every permit an end frees goes to the first request of the
highest lane that needs one, so an aged request waits only for the ends of the work admitted before it and the aged
requests ahead.

**Land latency.** What a land waits for is bounded by laws proven in `laws/`. Its turn wait is the sum of the holds of
the lands asked before it ("Land-turn laws": `one_holder`, `fifo`). After any admission decision, either every gate
request is filled, or no low request gained a permit and either no permit is free or every request still waiting is held
back by a gather (`gate_waits_only_for_admitted_work_or_a_gather`, composed of `low_never_passes_a_waiting_gate` and
`only_a_gather_leaves_permits_free`). A gate leaf therefore waits for permits held by admitted work, for its own gather
while fewer than its minimum are free, or behind a gather of its party opened before it in the decision's walk, and a
gather lasts at most the aging bound (`gather_ends_at_the_bound`). Low work never runs in its place. Without minimums it
waits only for permits held by admitted work, and with no preemption and no reserve that wait is bounded by the
remaining life of those holders. "A ready land completes within its compute chain times a factor" is an open law: it
holds only while no admitted hold outlives a factor of a gate leaf, and a held job keeps its grant for its life ("Held
jobs", Tradeoff).

The code is bound to the model by generated drivers: the model's kernel, emitted by bend-emit into each consumer with
the model's sha256 in its header (a test refuses a kernel whose model moved), and a conformance test that runs seeded
random traces, and in mbx the recorded window of 2026-11-09 21:48-22:40, through the kernel and the code and requires
the same requests granted the same cores after every decision: mbx's `admission_pass` (`scheduler_bend_tests`) and the
simulator's `POOL_RULE` (`cowshed-admission-sim` `bend_driver`). The simulator names no minimum, so its conformance
traces also hold the land-latency form without one after every decision; seeded traces whose requests name minimums and
parties hold `gate_waits_only_for_admitted_work_or_a_gather` through the kernel alone, and round 9's state refutes the
form without minimums there too.

### Held jobs

Agents' heavy jobs overshot the host together: each agent checked that `uptime` read below 30 before it started one,
several started in the same minute, and the host reached load 40 to 60 (four load alerts on 2026-10-30, between 21:02
and 22:26), while the checks themselves cost the agents turns. Leaf admission ("Parallelism inside a job") charges only
the leaves mbx sees: Nx itself, `nx:run-commands` targets, `tsgo` and every runner sized at one run uncharged or above
their charge. So a job that declares its parallelism is admitted whole, against the same pool, and nobody reads the
host's load.

- **Declaration.** In a project with the mbx capability, an exec that declares a hold (the API's `hold`, which the CLI's
  `--want n` sets beside `want`) is a held job: it holds up to `g = min(n, cores)` cores of mbx's pool from its grant to
  its conclusion. An exec that declares none is not held, whatever count it names for its jobserver: its leaves are
  admitted one at a time exactly as "Parallelism inside a job" says, so cowshed's own brief jobs, which name a count of
  one for their jobserver, never wait in the pool. A nested exec, one that names its requester's jobserver, is never
  held: its tokens are its requester's, and a held requester's hold covers it, so it runs with what the hold gives its
  own job ("Inside the hold"). A resident is never held: it idles between requests, and a hold would keep its cores
  while it does. A gate is never held: its leaves are admitted one by one at its class's priority on the host's cores
  ("Gates and lands"), and `cowshed exec --class gate` refuses a `--want` by name. Measured 2026-11-09: a land's proof
  run from an agent shell that set a default want of 4 was held and granted one core, and its whole tree ran on that
  core for 1.5 h. Without mbx a hold declares nothing, and a named want keeps its meaning, the jobserver count alone.
- **What an agent declares.** Every build, test suite, Nx run or gate task an agent starts names `--want n`, `n` being
  the cores it should hold: 4 for a focused suite or one project's targets, up to the host's cores for a run across the
  repository. A brief command (a git query, one file's lint, a status read) names none, and a line that names no
  `--want` holds nothing: a want is never a shell's default, since a default sized every line the shell ran, a land's
  proof and a brief `git commit` alike (the 2026-11-09 measurement above; the owner removed the default, 2026-11-10).
  Agents do not read the host's load, wait for a quiet host, or hold work back for a gate: admission does that.
- **The budget.** The pool's own budget, CPU cores and memory bytes, never a load average: mbx's `scheduler.cpus` less
  `scheduler.reserve_cpus`, and `scheduler.memory`. A hold asks `--cpus g` and is charged the cores it is granted. Its
  memory charge is the job identity's last recorded terminal peak (13_telemetry.md, "Job resource peaks") once
  "External-work peak identity" below names that identity; until then `--memory` is omitted, mbx's zero-byte charge, and
  never estimated. mbx's live pressure control holds a hold's admission while the host's memory is short, as it holds
  every admission.
- **The hold.** The supervisor runs the installed mbx through its host link (14_nix.md, "mbx") as
  `mbx reserve --name <class> --cpus g --priority <priority> -- /bin/sh -c 'printf "%s\\n" "$MBX_RESERVE_CPUS"; read -r _; exit 0'`,
  in a process group of its own, its stdin a pipe whose write end only the supervisor holds, its stdout a pipe the
  supervisor reads, its environment `HOME` and the canonical mbx environment's `MBX_*` values alone, so the hold enters
  the one shared pool. `<class>` is `cowshed:<repo id>:<command class>`, the command class being the base name of the
  job's program and up to two of its following arguments that are no flag and hold no whitespace or `/`
  (`cowshed:acme/widget:bun nx run-many`): mbx predicts the hold's run time from that class's history ("Order"). mbx
  grants as many of the `g` cores as are free, at least one, and starts the held command with that count `k` in
  `MBX_RESERVE_CPUS`; the command's one line is the grant. The job stays `queued` until that line; then the supervisor
  makes the job's jobserver of `k` tokens and spawns it. At the job's conclusion the supervisor closes the pipe: the
  held command ends, and mbx releases the hold. A job withdrawn while its hold waits has the hold's process group
  killed, which gives back its place in the queue. A supervisor that ends closes the pipe with its process, so no grant
  outlives its supervisor: a hold still waiting then is released as soon as mbx grants it, and a job that outlives its
  supervisor runs on unheld.
- **Inside the hold.** The job's command receives `MBX_SCHED_DISABLE=1`, an empty `MBX_SCHED_DIR` and
  `MBX_RESERVE_CPUS=k`, what `mbx reserve` gives its own command: its Cargo compiles and tests take no permits of their
  own, a nested `mbx reserve` runs under the hold on at most `k` cores, and its Nx run serves a run pool of its own,
  since bounded-exec sees no mbx pool. The job's granted count bounds its tree as its count does without mbx: the
  jobserver fifo, `NX_PARALLEL`, `CARGO_BUILD_JOBS` and the run pool all hold `k`, the cores the hold is charged. Its
  compiles still restore from and store to the shared store, but they leave mbx's in-flight registry, so an identical
  compilation another checkout runs at the same moment is compiled twice.
- **Order: shortest predicted first.** mbx's pool rule orders the holds as it orders every request ("Admission", "Long
  holders"): interactive before normal before low ("Classes": a gate's hold `normal`, every other `low`, interactive
  work never held); within a band, a request that has waited 30 s goes first, oldest first, and holds back the requests
  behind it while it cannot start; every other request goes in order of its predicted run time, shortest first, then by
  ticket. The prediction is the median of its class's last recorded run times (a compile's crate and mode, a test's
  binary and name, a held job's class); a class with none takes its kind's median. It starts a waiting hold on whatever
  cores are free, at least one, rather than holding it until all `g` are. The owner's ruling, 2026-11-09: "make the
  scheduling as optimal as you can prove it", keeping work moving and the first asker unpunished. Measured on the gate
  window of 2026-11-09 17:55-18:49 (the recorded observations replayed through the admission model): against arrival
  order, shortest predicted first cut the gate's span 30 to 86% and low work's mean completion 35 to 62%, and finished
  the oldest quarter of low requests 18 to 41% sooner, in 22 of 24 configurations; growing a grant toward its want made
  low work 3 to 6 times slower, and lower niceness for low work changed no gate span, since the gate's threads already
  win their cores. Each supervisor keeps its own held jobs in request order, one lane per pool priority, and lets one
  hold per lane wait in the pool at a time; the next enters when that one is granted, refused or withdrawn. A checkout
  that submits twenty jobs holds one place in the queue, so checkouts take turns, and a gate never waits behind its own
  checkout's background job. An admitted hold is never preempted, and its count never grows: a job granted fewer cores
  than it asked runs on those to its end.

- <a id="smoo/cowshed!n/a-minimum-for-a-whole-suite"></a>**A minimum for a whole suite.** A reservation may name a
  minimum (`min` on the run endpoint's request, `mbx reserve --min`): until it has waited the aging bound it starts only
  once that many cores are free, then takes what is free up to its ask, and while it gathers, low work and the later
  requests of its own party (one run endpoint, or one Cargo build's `mbx reserve`) wait behind it; every other request
  passes it, and two gatherers wait for each other only in the pass order, so none deadlocks. At the aging bound it
  starts on what is free (`gather_ends_at_the_bound`). A whole-suite test leaf names as its minimum the larger of two
  counts over its last recorded test walls, scheduled longest first onto the thread that frees first:
  - **Liveness:** the fewest threads at which no gap longer than its no-progress bound (180 s on the gates measured)
    passes without a test finishing, or its ask or number of tests (whichever is fewer) when no count satisfies it; one
    for a leaf with no such bound.
  - **Wall floor:** when the run's endpoint states the pool's aging bound, the fewest threads at which the suite's LPT
    wall stays within one aging bound of its LPT wall on the full ask (or the fewest threads that achieve the least wall
    within the ask when no count reaches it); one when the endpoint does not state that bound. A repository's land turn
    serializes its lands, so a gate's wall is the land pipeline's bottleneck; a grant never grows, so a suite started
    short stays short; and a gather costs at most one aging bound. Fewer threads than this floor cost more land
    throughput than gathering can cost, while more threads add no throughput beyond that bound.

  The walls are the durations its last run's test results recorded; a leaf with none names no minimum. Measured
  2026-11-10 (the land gate of 07:13-07:32 replayed): a suite started on 2 of its 18 cores ran 693-926 s; with its
  measured minimum of 3-4 it gathered 4 within 0.2 s from its own run's short leaves and ran 349-517 s, and no other
  request waited longer.

- **The fence is admission.** A gate's priority in the pool replaces the fence. A gate, the land gate and a train's
  proof alike, is never held ("Declaration"): its leaves are admitted at `normal` ("A land is a gate job") and pass
  every waiting background hold, and nothing waits for a gate to finish ("Landing gets priority, never exclusivity"):
  background work keeps running on what the gate leaves free.
- **What the caller sees.** A held job's status is `queued` until its grant (11_shell.md, "Job admission and class
  placement"). Its stderr says `cowshed: host admission wait start cpus=<g> priority=<p> ahead=<k>`, `k` being its own
  checkout's held jobs ahead of it in its lane; once its hold has waited a second in the pool,
  `cowshed: host admission queued position=<i> waiters=<w> held_cpus=<c> leases=<l>`, read once from mbx's activity
  report (`mbx stats --scheduler --json --activity`); and
  `cowshed: host admission wait done elapsed=<waited> status=ok cpus=<granted>`, or `status=err`, when it is granted or
  refused. `cowshed gateway status` reads the pool's leases and waiters from the same report ("Status").
- **Failures.** A hold that ends without a grant, because mbx refused the request or could not run, fails the job before
  its command: `failed`, failure `cpuAdmission` (`hostPool`), its stderr naming mbx's exit and its last stderr line. A
  held command's line that is no count from one to `g` fails it the same way, naming the line, and ends the hold. A hold
  that ends while its job runs is said on the job's stderr; the job runs on unheld.
- **Tradeoff.** A hold lasts its job's life however much of it the job uses, so a job that idles keeps its cores. That
  reopens the long-holder hole ("Admission") for declared jobs, bounded by each one's own `g` and life, which its
  requester chose. Leaf admission alone left most of a job's work uncharged; this is what admitting the whole job costs.

### Parallelism inside a job

`g = min(want, cores)`, with `cores` from `std::thread::available_parallelism`, remains cowshed's sizing rule. `want` is
the job's `--want`, or `cores` when absent; every class uses the same rule and a brief command may request fewer.

**With mbx, Cargo and non-Cargo leaves enter the same pool once.** A Cargo leaf that builds runs through mbx under its
job's priority, with `CARGO_BUILD_JOBS=g` as that build's CPU ceiling, not an enclosing resource reservation. It takes
no cowshed host grant; mbx admits the actual compiler and supported test work. It keeps its job's jobserver fifo: the
fifo bounds one build tree's own fan-out at the same `g`, never host capacity, so it is no second ledger, and its bytes
are what a land's gate takes back ("A land's gate takes tokens back"); Cargo reads `MAKEFLAGS` as well as
`CARGO_MAKEFLAGS`, so withholding one would bound nothing. A non-Cargo leaf reserves at most `g` cores at its job's
priority from its Nx run's mbx reservation endpoint, `g` being the job's own count from its `--want`, never a host
figure. The grant is the leaf's admission: its command stays queued until mbx grants it, as soon as one core is free, as
many of the `g` cores as are free then, and bounded-exec sizes the leaf's runner flags and thread variables to that
count as the command starts, so the runner runs on what it holds; a nextest leaf whose cases each start on a core ("A
case starts on a core") is told its ask instead. The memory request is the same task identity's last recorded resource
peak from existing LMAO job/process spans (13_telemetry.md, "Job resource peaks"), passed as the request's `memory`; no
cowshed peak ledger or prediction table exists. [INFERENCE] The task-identity key needed to select that span is not
verified for Nx leaves; until the span carries it, or when no prior peak exists, `memory` is omitted. mbx defines an
omitted memory request as a zero-byte charge, not a measurement or a memory guarantee. This open keying question does
not authorize a second store (AGENTS.md, rule 8).

<a id="smoo/cowshed!n/an-nx-run-serves-its-leaves-one-reservation-endpoint"></a> **An Nx run serves its leaves one
reservation endpoint.** The admission is `mbx reserve`'s: the same pool, priority and order, and each grant held until
its leaf concludes. What changes is the process count. Run as `mbx reserve --cpus g -- /bin/sh -c <command>`, each leaf
started two mbx processes, the CLI and the worker that held its lease; measured 2026-11-01 with `fs_usage`, mbx made
1.15M filesystem operations in 3 s, nearly all dynamic loading for those starts, and kept the host's vnode table
recycling. So the plugin's `preTasksExecution`, in a run with mbx's pool (`MBX_SCHEDULER=1`, no enclosing reservation),
starts one `mbx reservations <socket>`
([Serve reservations to many commands](https://mr-boxington.jdx.dev/scheduling#serve-reservations-to-many-commands)) by
its PATH name, the canonical mbx environment's, which leads with the installed mbx (14_nix.md, "mbx"), on a socket in an
owned directory of the job's socket namespace, waits for its `listening` line or its end, with no bound on its start,
since a process's start takes what the host's load makes it take and "Deadlines" bounds only what the kernel completes
whatever the peer's load, asks it `{"type":"capabilities"}` (learning whether the installed mbx's shim gates test cases,
"A case starts on a core", and the pool's aging bound `aging_ms`, "A minimum for a whole suite"), and publishes the
socket in `MBX_RESERVATIONS_SOCKET`, along with those capabilities, which every task inherits; a leaf whose mbx does not
state `aging_ms` names no wall floor. The endpoint's life in its run is one pure state machine (`endpoint-life.ts`) over
what the run observes of its child and of that question's connection; the run's shell maps those events in and executes
what the machine answers, and decides nothing. Every wait of it ends on an event. The start waits for the child's first
line, the end of its standard output, or its end: `listening` asks the question, any other line is refused and the child
killed, and a child that closes its standard output without a line can say none, so it is refused too. The question
waits for its answer, its connection's end, or the child's end, with no bound on the answer ("Deadlines": an answer is
never bounded by a total): the endpoint is the run's child, whose death the run reads. A child that ends before the
question is answered was never published: the run refuses it by how it ended, as it does one that did not start. The
machine's one timer is the reap bound ("Deadlines"), armed only while the child's end is awaited: once its standard
output ended without a line, once it was killed for its first line, and once the run's `postTasksExecution` closed its
standard input, which ends it with every grant it still serves. A child that outlives the bound is killed and given the
bound once more; one a kill does not end is left as it is, but neither it nor its pipes keep the run alive. The start's
refusal or the run's closing warning names its pid.

A leaf's connection is a second pure machine (`reservation-connection.ts`): every request is answered once, by the pool,
by its own release or by the connection's end, which also loses every grant still held; an answer that is no reply ends
the connection saying so. The endpoint lives as long as the run's client: Nx runs the plugin's task hooks in the process
that runs the tasks, never in a daemon (`patches/README.md`, "A run's task hooks run in its own process"), so the
endpoint is a child of that run that ends with it (14_nix.md, "mbx"), and a daemon that stops under the run
(`patches/README.md`, "A job's client never starts a daemon") takes no endpoint along. Run in the daemon, the endpoint
was the daemon's child and ended with it: a land gate whose daemon stopped mid-run on 2026-11-09 failed each later
reserved leaf with `connect ENOENT …/mbx-r-*/r.sock`. Each task's `bounded-exec` opens one connection to it per process
and asks on it for each reserved leaf, `{"type":"reserve","id":n,"cpus":c,"priority":p}`; the answer is the cores
granted, and the leaf's end releases them (`{"type":"release","id":n}`) once its subtree is retired (11_shell.md, "Job
admission and class placement"). A request carries only the fields the host's installed mbx accepts, since the endpoint
is the host's mbx ("Pool selection and revision"): a field a newer mbx adds enters the plugin's requests once that mbx
is the host's. A connection that closes, its executor dead, releases everything it held and withdraws what still waits.
The leaf's shell asks its executor on descriptor 5, one line naming its count (`c`, at most `g`, the units below), says
`cowshed: mbx reserve wait start cpus=<c> priority=<p>`, with ` min=<m>` after the count when its reservation names a
minimum ("A minimum for a whole suite"), reads back the cores granted, closes the descriptor, and runs its command in
the same shell with `MBX_RESERVE_CPUS` set to that count, `MBX_SCHED_DISABLE=1` and an empty `MBX_SCHED_DIR`, what
`mbx reserve` gives its own command, so no process starts for the reservation and nested work never deadlocks
re-entering the pool. Because `MBX_SCHED_DISABLE=1` disables mbx's dynamic scheduler inside the grant and no jobserver
fifo is served, the leaf's sizing also exports `CARGO_BUILD_JOBS`, `GOMAXPROCS`, `RAYON_NUM_THREADS` and
`TOKIO_WORKER_THREADS` (alongside `BOUNDED_EXEC_CPU_TOKENS` and test-thread variables) capped to the granted count under
any lower inherited ceilings, so child compilers and daemons stay within the reservation. A refusal ends the descriptor
unanswered and fails the leaf with an `operational` verdict whose cause is `reservation-refused`: the endpoint it asked,
the connect error's code (`ENOENT` when the endpoint's socket is gone) and mbx's error; its output says bounded-exec
ended the command and why. A run whose endpoint did not start says why in its own output and publishes the same reason
to its tasks in `BOUNDED_EXEC_RESERVATIONS_UNSERVED`, and its reserved leaves refuse to run, naming
`MBX_RESERVATIONS_SOCKET` and that reason: a gate's failures-only output shows each leaf's refusal, never the run's own
warning. A leaf whose run published neither says so, since then its run's `preTasksExecution` never served it or its
environment never reached the task. No reserved leaf runs beside the pool. A leaf ended before its grant records a
`queued` verdict with its wait on the endpoint. Enforced by the stand-in endpoint cases of `executor.test.ts` (a run of
reserved leaves starts no mbx process and asks over one connection, each runner on its grant; a leaf whose run serves
none names why), `endpoint-life.test.ts` and `reservation-connection.test.ts` (the endpoint's life in its run and a
leaf's connection, each judged over generated orders of the events its shell observes), `mbx-reservations.test.ts` (the
client and the run hook over real processes and sockets), `mbx-reservations-run.test.ts` (a real Nx run of the compiled
plugin whose daemon is killed while its first reserved leaf holds a grant: the next leaf is granted by the same
endpoint, and the endpoint has ended once the run has) and `mbx-pool.test.ts` (the leaf's shell), and by mbx's own suite
for the endpoint.

**A Vitest or Go test leaf enters no pool.** It reserves nothing and runs with its own default workers, uncapped
(owner's ruling, 2026-10-31). Reserved at that default, which sizes to the host (Vitest one worker per core but one, Go
one package per core), each held 17 or 18 of an 18-core pool, and mbx's ordered admission kept every reservation queued
behind it waiting while the pool drained: a downstream gate on 2026-10-31 ran 4.9 of 18 cores busy while 25 of its tasks
queued a minute or more, and a gate's Go test leaf waited 401 s for all 18 cores. Every other leaf keeps the rule above.

**A nextest run of prebuilt test binaries is a reserved leaf.** A native run using its invocation's binaries metadata
(`--binaries-metadata`), or a cross run from `--archive-file`, builds nothing, so it enters the pool as a non-Cargo leaf
does: its run's endpoint admits it once for its whole grant, and its test processes run inside that grant or on a core
each takes for itself ("A case starts on a core"), mbx scheduling none of them beneath the reservation. Admitted one
test process at a time under `MBX_SCHEDULER_TESTS=1`, each queued for a ticket of its own: a downstream gate on
2026-10-30 measured 73.5 s apiece for codec tests of at most 0.25 s, whose 121 tests run in 1.18 s unqueued (owner's
ruling, 2026-10-30).

<a id="smoo/cowshed!n/a-case-starts-on-a-core"></a>**A case starts on a core.** A grant never grows, and a runner's
thread count is fixed when it starts, so a suite granted one core beside its run's short leaves ran its cases in turn
while the cores those leaves freed stood idle. Measured 2026-11-16 on three land gates of one consumer workspace, from
mbx's decision log: its host suite of 69 cases asked for 18 cores and was granted 1, 12 and 1; on 12 it ran 304 s, on 1
it ran 1,067 s and 667 s, and beside those two runs the pool held 6,109 and 8,396 core-seconds no grant used (a mean of
5.7 and 12.6 of its 18 cores). So a reserved nextest leaf's runner starts every thread of its ask, and each case takes a
core before it runs:

- **The gate.** bounded-exec serves the leaf a socket and names it to the command in `MBX_TEST_GATE`. mbx's test shim,
  through which nextest starts every case, connects to it before the case starts, writes one line naming the binary and
  the test, starts the case when a line answers, and keeps the connection until the case has exited: the connection's
  end is the case's end, so a case that is killed gives its core back.
- **The leaf's own cores.** As many cases run on the leaf's grant as it holds cores. They never queue in the pool: a
  suite of small tests runs on its grant as it did before the gate (the 2026-10-30 measurement above stands).
- **A core for one case.** While a case waits and no core of the grant is free, bounded-exec holds one request in its
  name on the run's endpoint: one core at `low`, its class the case (`name`, `nextest:<case id>`), so the pool predicts
  it by that case's own run times and, among such requests, starts the shortest first. A core of the grant that frees
  goes to the waiting case with the longest last recorded wall, and that case's request is withdrawn; a core the pool
  grants is its request's case's and is released when that case ends, so the cores the pool gives come back soonest.
- **What others wait for.** Such a request is an ordinary `low` request: every `interactive` and `normal` request passes
  it, it takes its turn among `low` ones in the pool's order, and the pool's laws hold unchanged ("The pool's laws").
  Nothing is taken back: a request that arrives while a case holds a pool core waits at most until that case ends. The
  leaf's reservation is as it was: admitted once, never preempted, its count never grown.
- **Replayed.** The three windows above and a fourth of 2026-11-17 (the same suite granted 2 cores on a cold gate), each
  replayed through the pool's rule with every other request at its recorded arrival and hold (`cowshed-admission-sim`
  `lend.rs`). Sized to its grant the replayed leaf holds what the record says: 665 s against 667 s, 629 s against 629 s.
  Behind its gate the leaf granted one core beside a mean of 12.6 free ends in 267 s, its longest case (352 s with the
  walls its 13-wide run recorded); where the pool stayed full for 560 s after its grant, 463 s; the leaf granted 12 is
  unchanged; the cold gate's 629 s becomes 504 s, its longest case. No `low` request started later in any window; an
  `interactive` one at most 10.3 s; a `normal` one 4.5 s at most where cores stood free, and 81.5 s at most in the full
  pool, where its run's other requests started 800 s sooner in sum and 674 s later.
- **A case's wall is its run.** nextest times a case from the shim's start, so its own duration includes the wait. The
  result bounded-exec records for the case (`test-results.jsonl`) subtracts the wait its gate measured and names it as
  `waitMs`; the walls that order the cases above, and a suite's minimum, are therefore runs alone.
- **A run that ends early ends its gate first.** When the leaf's run begins to end before its cases have (a bound, a
  failure, a stop), the gate takes its state before the teardown frees any core: a case running then ran, and a case
  still waiting never starts, so no core the teardown frees is handed to it. Its result names its whole wait as `waitMs`
  and no wall (`durationMs` null), so it is never read as a run of the case. Measured 2026-11-21: a land gate's leaf of
  one core ended at its bound with one case on that core and fifteen waiting; the SIGTERM's freed core went to a waiting
  case, recorded as a run of 0.1 s after a 181.6 s wait, and the fifteen others as runs of 180-184 s.
- **Progress.** A case waiting at the gate is not progress and stops no clock: the leaf's no-progress bound runs while
  any case holds a core, as it does for a leaf without a gate, and at least one always does while any waits.
- **Without a gate.** A run whose endpoint does not answer `{"type":"capabilities"}` with `test_gate` (an mbx whose shim
  does not gate) sizes the leaf's runner to its grant, as every other reserved leaf is sized. A shim that is named a
  gate it cannot reach, or whose gate closes before it answers, fails its case by name and starts nothing: a runner
  started on every thread never runs a case no core was taken for.
- **Inside a hold.** A held job's Nx run sees no mbx pool and serves a run pool of the job's `k` cores ("Held jobs",
  Inside the hold; "Without mbx, every Nx run budgets itself"), whose grants are whole and never grow either. Measured
  2026-11-19 in a downstream workspace under `cowshed exec --host --want 8`: a host suite of about 75 cases, 7 min 28 s
  run alone, started beside 28 sibling test targets of one Nx run, was granted 1 of the pool's 8 tokens and ran its
  cases one after another to its end; its siblings had finished minutes earlier and 83% of the host stood idle. So a
  nextest leaf of a run pool that is granted fewer tokens than it asked takes the same gate, decided by the same rule:
  its runner starts every thread of its ask, as many cases run on its grant as it holds tokens, and a waiting case's
  request is one lent token of the pool its leaf's grant came from, released when the case ends or withdrawn when a
  token of the grant frees for it. A lent request waits behind every leaf's request, so a leaf never waits behind a
  case; a leaf that arrives when cases hold every free token waits until the first of them ends, as it waits for any
  holder. A leaf granted its whole ask is served no gate. The run learns that the installed mbx's shim gates as a run
  with mbx's pool does: before its tasks it starts `mbx reservations` once without the hold's `MBX_SCHED_DISABLE` and
  `MBX_SCHED_DIR`, asks `{"type":"capabilities"}`, and ends it; nothing is reserved through it. A run with no mbx, or
  one whose mbx does not answer `test_gate`, sizes the leaf to its grant.
- **What the caller sees.** At its end the leaf says
  `cowshed: mbx reserve cases own=<n> lent=<n> queued=<n> running_at_end=<n> lent_core_s=<s> waited_case_s=<s>`, or
  `cowshed: cpu-pool cases …` with the same fields for a leaf of a run pool: the cases that ran on its grant and on a
  core of their own, those that never started, those running when its run began to end, the core-seconds the cases on a
  core of their own held, and the seconds its cases waited at the gate, each case's wait counted once.
- **Enforced by** `case-gate.test.ts` (the gate's decisions and its socket), the gated-leaf cases of `executor.test.ts`
  (a leaf granted one of six cores starts six threads, its second case on a core reserved in its name; without the
  capability it is sized to its grant; a leaf granted one of a run pool's eight tokens starts a second case on a lent
  token once its siblings release theirs, and a leaf that asks afterwards is granted before any further case),
  `cpu-pool.test.ts` (a lent request waits behind a leaf that asks after it), `endpoint-life.test.ts` (the capability's
  answer), `mbx-reservations.test.ts` (a run under a hold asks it), the replay above, and mbx's own suite for the shim.

<a id="smoo/cowshed!n/build-precedes-reservation"></a>**A leaf's build precedes its reservation.** A reservation holds
cores only while its command can use them. A reserved leaf's fixture (for a native nextest runner, the selected
packages' test build) therefore runs first and outside any reservation, as pooled work like any other build: mbx's
scheduler is on for it and admits its compilers one by one, and while it waits on Cargo's build-directory lock it holds
no core. Only once the fixture has exited 0 does the leaf ask its run's endpoint for cores, and what runs under the
grant is the command alone. A fixture that fails, or that outlives its own ceiling, which starts at spawn, fails the
leaf before anything is reserved. Run inside the reservation, a fixture locks the pool up: the leaf holds its grant
while its Cargo call waits on the build-directory lock, the lock's holder is a pooled build whose compiler waits for one
core, and reserved leaves hold every core. A downstream land gate stood so for 14 minutes at load 1.5, with 864 of its
1,030 tasks done, until it was ended by hand. Enforced by `mbx-pool.test.ts` (the leaf's shell runs its fixture with the
scheduler on before it asks) and `executor.test.ts` (the endpoint hears no request before the fixture has run, and none
from a leaf whose fixture never ends). **A reserved leaf asks for no more than its units.** A leaf whose target names a
`unitsCommand` (the plugin's nextest pieces: the same `nextest list` of the piece's selection and partition, one line
per test) runs that command at the end of its fixture segment, under the fixture's ceiling, before any reservation as
every fixture runs ("A leaf's build precedes its reservation"), then asks for `min(units, g)` cores, at least one. A
piece of two slow tests reserves two cores, not every core its runner could use, so a grant mbx makes from the free
cores is not held idle for the piece's whole run. Units count tests, not nextest's per-test thread slots, so a test with
`threads-required` above one runs on fewer cores than it could use. A count that fails fails the leaf before anything is
reserved. A leaf with no units command, such as a cross-target archive run, asks for its runner's own count `g`, after
its fixture all the same.

<a id="smoo/cowshed!n/native-test-verdicts"></a>**Cache native test verdicts, not test binaries.** The native test leaf
owns the build and run phases. A result hit starts neither phase. On a miss the fixture materializes the selected
packages, Cargo targets and features through mbx in the shared Cargo target directory. Its reuse-build metadata is
private to the invocation and never an Nx output. The nextest phase consumes that metadata and runs the selected cases,
without building or changing the test idle bound. A cross archive remains a separate artifact for another platform. The
boundary of an unheld job is the actual leaf runner (`bounded-exec` and equivalent direct runners), not an enclosing
orchestration command; a held job's boundary is the job itself ("Held jobs"). An Nx run mixing Cargo and non-Cargo
leaves outside a hold holds no reservation of its own: Cargo leaves use mbx, non-Cargo leaves reserve, and local fan-out
consumes only the admitted leaf's grant. A reservation does not discover Cargo children. Reserving around an
orchestrator and then letting its Cargo children acquire again would double-charge and can deadlock, so that path is not
used. Nested non-Cargo work shares its enclosing grant instead of reserving twice. The seven unscheduled Cargo
test-runner cases are an explicit exception with job-local bounds, not another hidden pool (11_shell.md, "Cargo
test-runner boundaries" and "Open questions"). The external-work interface belongs to mbx:
[mbx reserve](https://mr-boxington.jdx.dev/scheduling#reserve-capacity-for-external-work) for one command,
[mbx reservations](https://mr-boxington.jdx.dev/scheduling#serve-reservations-to-many-commands) for many.

**Without mbx, every job receives its own GNU make jobserver fifo**, served by its supervisor at the count `g`, which
only a land's gate lowers, for its span ("A land's gate takes tokens back"). The fifo bounds the compiler and test
threads one build tree starts, not host-wide capacity. Two jobs may each hold `cores` tokens, and the kernel weighs
their runnable threads by class. This non-mbx mechanism remains unchanged. The remaining bullets specify that mechanism
and the local sizing inside an external reservation; they do not add another host grant around mbx Cargo work.

Measured 2026-10-21 under a default of one token: an `nx run-many` under `cowshed exec` handed that one token to its
runners in turn, which waited 261, 473, 664 and 887 s for it, and the run took 21m19s against 5m54s on the host route.

- **Without mbx, Cargo reads its holder's jobserver.** A job's count reaches its children as configuration Cargo and its
  test runners already read; cowshed installs no Cargo interceptor ("The installed cowshed"). The command receives
  `CARGO_MAKEFLAGS` and `MAKEFLAGS` set to `-j --jobserver-auth=fifo:<path>`, `BOUNDED_EXEC_CPU_TOKENS=g`, and
  `RUST_TEST_THREADS` and `NEXTEST_TEST_THREADS` set to `g` where it named neither: libtest and nextest test threads
  take no jobserver token, so without them a `cargo test` still runs one test thread per core. A `--test-threads` count
  the command names outranks them, as a flag outranks the environment. The supervisor sets these over a caller's own
  `CARGO_MAKEFLAGS`, `MAKEFLAGS`, `MFLAGS` and `BOUNDED_EXEC_CPU_*`, which it never passes. It also exports
  `NX_PARALLEL` as `g` (a caller's lower count kept, a percentage replaced) and `COWSHED_NX_PARALLEL`, which
  `.cowshed/env` restores after a devenv shell sets its own, so Nx's task fan-out is the job's too; an explicit
  `--parallel=N` stays the caller's. Measured 2026-10-26: `cowshed exec <ws> -- nx run-many` on 2 tokens ran 11 task
  processes at once (16 GB RSS, host load 39), since the devenv shell's `NX_PARALLEL=100%` let Nx start a task per core.
  Cargo, every build script and every nested `cargo` a test starts inherit these and run rustc only on tokens read from
  that fifo; `cargo metadata` and every query read none, so nothing needs to tell a build from a query.
- **The fifo is the job's free count.** The supervisor creates it as
  `<store>/run/cpu/<base64url-incarnation>/job-<id>.fifo`, mode `0600`, in the workspace's pool directory, which the
  sandbox opens for reading and writing fifos and nothing else (04_sandbox.md). It opens it `O_RDWR`, keeps that
  descriptor for the job's life, so the bytes survive while no reader has it open, and writes `g − 1` token bytes: the
  command holds the implicit first token, as make's protocol has it. While a land's gate runs it reads back the token
  bytes the fifo holds and those returned to it, and writes them back when the gate ends ("A land's gate takes tokens
  back"). At the job's end it closes and unlinks the fifo, and a supervisor's start removes every fifo left in its pool
  directory. A Cargo that outlives the fifo keeps its open descriptor and runs on unbounded until it ends; one started
  after finds no fifo and runs unconfigured. The incarnation component is the unpadded 22-byte base64url encoding of all
  128 bits of the validated workspace incarnation, never a digest or prefix; the sandbox builder and the supervisor
  derive this one layout through the same helper.
- **A nested exec shares its parent's fifo.** A `cowshed exec` from inside a job whose inherited `CARGO_MAKEFLAGS` fifo
  lies in the new job's own workspace pool directory reuses that fifo and its `BOUNDED_EXEC_CPU_TOKENS` count, so a
  test's child build reads the test run's tokens and waits only for a sibling's thread, which is the jobserver's
  intended behaviour inside one tree. An exec into another workspace, or with no inherited fifo, gets its own.
- **No holder, no cowshed jobserver.** A Cargo no job started — a host shell's or rust-analyzer's — receives no job
  count. With the mbx capability it still uses the canonical mbx environment and one shared pool (11_shell.md,
  "Canonical mbx environment"); without it, Cargo's own or a parent make's jobserver behavior applies.
- **A fifo the command cannot open is reported, never silent.** A command that cannot open its fifo — a sandbox profile
  that does not admit it, a fifo gone — runs, and every Cargo it starts runs without the jobserver. Cargo says so itself
  on stderr, `failed to connect to jobserver from environment variable CARGO_MAKEFLAGS=… (os error N)`, naming the fifo
  and the errno, and nothing of cowshed's filters that line. A warm exec host, the first process inside the sandbox,
  opens the fifo read-write and non-blocking once before each command and on failure writes
  `cowshed: the job's CPU jobserver fifo <path> cannot be opened in the sandbox (<error>); Cargo will run without it` on
  the job's stderr; the command still runs. A one-shot child runs no cowshed code inside the sandbox before its command,
  so Cargo's own line is its report.
- **Without mbx, every Nx run budgets itself.** The `@smoothbricks/nx-plugin`'s `preTasksExecution` serves every Nx run
  that inherits no `BOUNDED_EXEC_CPU_POOL` a CPU pool of its own, `min(inherited BOUNDED_EXEC_CPU_TOKENS, cores)`
  tokens, `cores` when it inherits no count: a socket published as `BOUNDED_EXEC_CPU_POOL` beside
  `BOUNDED_EXEC_CPU_TOKENS`, and a make jobserver fifo published as `CARGO_MAKEFLAGS`/`MAKEFLAGS`, in the environment
  every task inherits. Nx still starts the run's targets side by side; their runners queue for the run's tokens instead
  of each taking the host. Measured in nightly 477, `nx run-many -t mutation` under `NX_PARALLEL=100%` with nothing
  budgeting the run: Stryker started 31 workers per package and cargo-mutants a jobserver of one task per core, side by
  side, and Stryker for three packages and a fourth target were SIGKILLed within 20 seconds. The pool serves its own
  FIFO queue, granting the head `min(want, free)` once one token is free, every grant whole: no request holds part of a
  grant while it waits for more, so no two deadlock on each other's tokens. A request may ask as lent (`lend`, one token
  for one test case; "A case starts on a core", Inside a hold) and names its leaf's predicted work left (`left`: the sum
  of the last recorded walls of the leaf's cases, less those of the cases that finished running). Lent requests queue
  behind every other request, the one whose leaf has the most work left first and arrival order among equals, so the
  tokens nobody asks for go to the suite that would otherwise end last. The pool grants a lent request only when no
  leaf's request waits and no leaf's grant has returned within the settle time (3 s): Nx starts a run's next task when
  one ends, and that task's leaf takes what its predecessor freed before any case does; a token a case returns is lent
  again at once. A lent token is charged no memory. A leaf whose cases ask for themselves says so in its own request
  (`gated`). When it closes, a run's pool that granted a leaf fewer tokens than it asked, or lent any, says
  `cowshed: cpu-pool idle beside_starved_core_s=<s> starved=<n> lent=<n>`: the token-seconds no socket grant held while
  an ungated leaf held fewer tokens than it asked or a lent request waited, the count of leaves granted fewer than they
  asked (including gated leaves), and the lent tokens granted. Tokens a Cargo holds from the fifo are not seen and count
  as idle. The rule is `pool-admission.ts` (`place`, `admit`, `IdleBesideStarved`), held by `pool-admission.test.ts` as
  tables and as a property over random arrivals: no lent request is granted while a leaf's request waits or inside the
  settle time, and a granted lent request never has less work left than one left waiting; `cpu-pool.test.ts` holds the
  same over a real socket on a clock the test moves. Its fifo holds the free count: a socket child takes the fifo's
  bytes first and the implicit token last, and its close writes them back, so a Cargo reading the fifo and a nested
  runner holding a grant never count one token twice. A granted `bounded-exec` serves its grant the same way, as a pool
  its own nested runners take from; no runner asks the gateway. A pool's end ends accounting, never work: a command
  whose lending parent exits runs on to its own exit and is judged by that exit alone. The run's pool runs on a thread
  of its own ("Deadlines"); the run's `postTasksExecution` closes it, and a run that dies first takes it with its
  process. The plugin's `run-cpu-pool.test.ts` holds that shape over a real socket: two sweeps each asking 31 of a
  4-token run pool, the first granted 4 and the second queued until the first returned them. Its `cpu-pool.silence.ts`,
  which the `test-pool-silence` target runs, queues a runner in another process on a 1-token run pool and blocks the
  thread that served the run for the silence bound plus a heartbeat (20 s): the runner stays queued and is granted once
  the holder returns its token.

  <a id="smoo/cowshed!n/a-closed-sub-pool-leaves-its-holder-whole"></a>**A closed sub-pool leaves its holder's process
  whole.** A `cargo-zigbuild` task (and any measured macOS `napi build` target routed through `bounded-exec`) serves its
  grant the same way, to the Cargo it starts, and closes that sub-pool before it reads its Cargo resolution in the same
  process, a read that loads Nx's native binding from the workspace. Both `cargo-zigbuild` and sharded native-test
  precompilation share the same measured compiler execution path (`runMeasuredCompile`), deriving canonical Cargo lock
  identifiers from the resolved `(build_directory, target_directory, profile_dir, host/target layout)` without ever
  acquiring Cargo's own `.cargo-build-lock` file. Conflicting Cargo builds wait in the pool holding 0 CPU tokens and 0
  memory until the active lock holder finishes, while disjoint builds proceed concurrently; once admitted, the runnable
  build receives a right-sized grant, its own private jobserver fifo (`CARGO_BUILD_JOBS` set on `cargo-zigbuild`),
  `peak-waiter` measurement, `owned-subtree` teardown on timeout or failure before releasing its grant, structured
  timing logs (queue wait, grant width, compile duration, peak bytes, publication time), and verdict feedback into
  `peakHistory`. Closing removes the sub-pool's socket and fifo, and nothing the holder resolves afterwards depends on
  it: the shell's Node is one whose module resolution does not read the stat of whatever file the process stat'ed last.
  Node before 26.8.0 does (nodejs/node#51142): after a stat of a socket or a fifo its CommonJS resolver returns a path
  unresolved past the first component it has cached, so `nx/src/native` loads from the `node_modules/nx` symlink of an
  isolated install and finds no `@nx/nx-<platform>` package beside it. The plugin's `cargo-zigbuild/executor.test.ts`
  holds this under the shell's Node, with the compiled modules Nx loads.

  The run's pool also charges memory, since leaves whose peaks together exceed the run's memory must not start side by
  side. Each leaf is charged its task's last recorded memory peak, and a leaf is granted only while the charged peaks of
  the leaves holding grants plus its own fit the run's memory: CPU tokens and memory are both required for a grant, and
  the head-of-line rule above holds both, so no request holds part of a grant. The run's memory is the least of the
  host's memory, `MemTotal` from `/proc/meminfo` on Linux and `hw.memsize` on macOS, and, on Linux, every finite
  `memory.max` of the cgroup v2 the run's process is in and of its ancestors up to the root of the mounted hierarchy:
  the kernel holds a cgroup to its ancestors' limits, so a `background` job whose own `memory.max` is `max` has its
  class's three quarters of the host ("Classes"). On Linux inside a mount namespace with no cgroup v2 mount (such as a
  Nix build sandbox without `/sys`), the run's memory is `MemTotal`, while a mounted cgroup v2 hierarchy that omits the
  run's cgroup still fails closed. A run whose memory cannot be read does not start (`preTasksExecution` throws its
  typed error, naming the file or sysctl and the cause): like a pressure reading that cannot be taken ("Memory
  pressure"), it is not shown to have room. A general task with no recorded peak is charged nothing until it has one, as
  mbx's omitted `--memory` is a zero-byte charge (compiler workloads — Rust and Go builds — instead use their bounded
  cold prior until their first credible measurement; "Cold-to-learned workload estimation" below). On a host CI runner a
  scope starts with the records of other pushes: the managed `setup-devenv` action gives a scope a copy of each task's
  last `verdict.json` that the scope holds no record of, from the scope its starting pushes run in, so its leaves are
  charged the peaks those pushes last recorded, and its own runs replace them; the copy is the record, never a second
  store. A pull request starts from the scope its base branch's pushes run in, in the same workflow and job; a workflow
  whose tests are another workflow's (a release's are CI's) names that workflow and job to the action
  (`records-workflow`, `records-job`) and starts from the scope the pushes to its own ref run in there. The optional
  `cache-scope` replaces the job identity for matrix isolation: absent an explicit `records-job`, a shard starts from
  the same identity in the starting push workflow. A scope that never held a record charged every leaf nothing, and its
  first run admitted its leaves on CPU tokens alone. A leaf whose own charge alone exceeds the run's memory is granted
  once nothing else holds memory, so it never starves, and its stderr says so, naming its charge and the run's memory. A
  granted `bounded-exec`'s sub-pool charges no memory: its holder's charge covers its tree.

  **A leaf's memory grows with the parallelism it is lent, so its charge does too.** A Vitest run lent 22 tokens runs 22
  workers, each a process of its own, and a charge of the peak that same task reached on one worker would admit it
  beside leaves that fill the run's memory. The record's `cpu.tokens` is the parallelism its `peakBytes` was measured
  under, and the task's next run asks the pool using an explicit tagged memory model in protocol v2 (`version: 2`,
  rejecting unknown protocol versions; legacy v1 requests carrying `parallelism` remain decoded into the same tagged
  models): wire `memory` carries `{ kind: 'flat', bytes }`, `{ kind: 'proportional', peakBytes, measuredJobs }`, or
  `{ kind: 'affine', baseBytes, perJobBytes }`, together with optional `floorKiB` (in KiB, bounded so `floorKiB × 1024`
  stays within safe integers) and canonical `lockIds`. The proven admission kernel
  (`specs/cowshed/laws/bounded_exec_schedule.bend`, emitted into `pool-kernel.ts` over `Flat { kiB }`,
  `Proportional { peakKiB, measuredJobs }`, and `Affine { baseKiB, perJobKiB }` with overflow-safe dynamic unit scaling
  so no valid v2 frame can overflow 48-bit Nat arithmetic) computes `raw(k)` for `k > 0` as `F` for `Flat`,
  `max(P, ceil(P × k ÷ m))` for `Proportional` (matching the prior `ceil(peak × tokens ÷ measured)` floor at `peak`),
  and `B + S × k` for `Affine`, with final charge `C(k) = max(raw(k), floorKiB)`. A head whose whole ask does not fit is
  lent the most tokens whose charge fits (`Flat` fits all or none; `Proportional` and `Affine` fit the exact maximal
  width under `room`, capped by available CPU, returning `0` whenever `room < floorKiB`), and waits for memory only when
  one token's charge does not fit; the grant carries the bytes it charged (`charged`), and the leaf's wait line adds
  `charged=<bytes>` to `memory=<peak>` when they differ. A peak with no recorded parallelism (a record from a passed run
  that was lent none) is charged `Flat`, and a leaf whose single-token charge `C(1)` alone exceeds the run's memory is
  granted 1 token exclusively only when the holder set is empty (`holders == 0` and `held == 0`) and blocks all
  neighbors until release. Lock-set exclusivity runs in the same admission pass (`admit_queue_locks_disjoint` proves
  every grant in a batch is disjoint from active `held_locks` and pairwise disjoint from every earlier grant in the same
  batch): a waiter whose `lockIds` intersect any active holder's lock set (or an earlier grant in the same admission
  batch) is not runnable and remains queued holding 0 CPU tokens and 0 memory while runnable disjoint peers behind it
  are admitted; the pool removes granted waiters by request ID, never by prefix splice. Skipping a lock-blocked waiter
  preserves both the independent `needs_cpu` FIFO wakeup flag (`admit_lock_skip_keeps_cpu_wake`, so a runnable disjoint
  peer stopped on CPU still arms the jobserver FIFO watcher) and the lending barrier (`admit_lock_skip_blocks_lend`, so
  no lent case behind a waiting ordinary leaf is granted). The pool's protocol also coordinates run-scoped singleflight
  (`join-flight` / `complete-flight`, requiring an explicit `{ ok: true, flight: 'recorded' }` acknowledgement and
  settling the flight as failed on any leader protocol error, oversize frame, or disconnect so followers are never
  stranded) for `nativeTest` precompilation: one leader is elected per run-local flight key (distinct from the reusable
  cross-run cost key), waiting followers hold 0 CPU tokens and 0 memory and receive the terminal result (success or
  failure) over the socket without lock polling, PID lockfiles, or success-only done stamps; compiled fixture artifacts
  (including private promoted executables) live inside the run's pool directory so sibling shards reuse them directly
  without re-invoking Cargo under their test grant, and a real precompile failure or timeout propagates directly instead
  of falling through to a test-sized grant.

  **Cold-to-learned workload estimation.** Compiler and test workloads learn their memory curves from bounded recent
  observations `(jobs, peakBytes, source, enforcedJobs)` stored in the task's `verdict.json` (`peakHistory`), never
  training on cache hits, failed/retired-error/cancelled/partial runs, `rusage-fallback` samples where tree sampling
  failed, or borrowed-token (`enforcedJobs: false`) runs. An unmeasured Rust precompile or build uses its cold prior
  only on the first run (`max(1, floor(capacity / 4 GiB))` jobs, `Flat` `min(52% capacity, 18 GiB)`); an unmeasured Go
  compile caps its cold prior at `<= 4` jobs at `4 GiB/job`. With one credible observation `(m, P)`, the next request
  caps width at `min(demand, max(4, 2 × m))` under `Proportional { peakKiB: P, measuredJobs: m }`, preventing
  single-worker observations from extrapolating linearly to container-wide charges. With two or more comparable widths,
  an upper-envelope affine fit computes `S = max(0, ceil((P_high - P_low) / (k_high - k_low)))` and
  `B = max(0, max_i(P_i - S × k_i))`, applies `9/8` headroom rounding each term up separately, and caps extrapolation at
  `2×` the widest reliable observation. The record each credible passed run leaves updates `peakHistory` alongside
  `peakBytes` and `cpu.tokens`, so the charge corrects itself as runs are measured. Measured on a downstream Linux CI
  runner (32 vCPU, one 32 GiB container per job, no mbx), 2026-11-02 and 03: three runs lost `bun test` leaves to
  SIGKILL (exit 137), two to four of them within one second of each other, while a Vitest leaf of the same repository
  ran beside them; in the one run whose pool lines survive, that leaf was lent 22 of 31 tokens on a charge of 3.4 GB
  taken from a record, and the `bun test` leaves killed beside it were each charged 3 to 5 GB from records. A run in
  which the Vitest leaves ended before the `bun test` leaves began lost none. Those logs held the pool line of a failed
  leaf only. The pool now says every grant on its own stderr, in the Nx run's log:
  `granted <task> <tokens> of <asked> tokens charged <bytes> bytes: holders charged <bytes> of <capacity> bytes, live anon+shmem <bytes> (anon <bytes>, shmem <bytes>, <file>)`.
  The live figure is read from the run's bound: the `memory.stat` beside the cgroup's `memory.max`, or meminfo's
  `AnonPages` and `Shmem` when the host's memory is the bound; a reading that cannot be taken, and macOS, which keeps
  none, say so (`live anon+shmem unread (<reason>)`). What the other holders were charged, what lies outside the leaves
  and what a suite holds beyond its record are therefore measured, not inferred.

  **A dead child keeps its diagnosis.** A memory-bearing grant publishes its immutable charge and the run's typed
  memory-bound reading as `BOUNDED_EXEC_MEMORY_DIAGNOSTICS`, with the installed observer's module URL in
  `BOUNDED_EXEC_DIAGNOSTICS_MODULE`. These are diagnostic facts, never configuration or an admission authority; a target
  cannot override them, and a descendant whose sub-pool charges no memory retains the ancestor's facts. A runtime owner
  observes its child's exit code and signal and writes them with the PID, the last readable RSS sample and its time, the
  grant's charge and bound, and that bound's live anonymous/shared memory at exit. The existing platform readers own
  those measurements; unsupported, malformed and unreadable observations retain their reason, never zero. Linux RSS is
  `/proc/<pid>/status`'s `VmRSS`, sampled every 250 ms while the child lives; exit ends the sampler and retains the last
  readable sample. Node has no macOS per-process RSS reader. This is a leaf's charge, not a new reading of every sibling
  holder. A signal alone does not prove an OOM kill: the kernel's diagnosis does.

  **A leaf the kernel killed for memory runs once more, alone.** Records cannot make admission safe alone: a leaf with
  no record is charged nothing, a suite that has grown holds more than its record, and what lies outside the leaves is
  charged to no one (`pool-sim.property.test.ts` judges each over runs shaped like the downstream test step). The
  executor therefore reads how its command ended. A command that died of a SIGKILL (the signal, or status 137, which a
  shell reports for a killed child) that this executor did not send, and that no bound of its own ended, was killed from
  outside, and in a run's cgroup the one that does is the kernel's OOM killer. What the executor sent is what tells it
  from its own force-kill, which also ends in 137: the executor notes every signal it sends to the command's group
  (`sentSignal`), and a run a bound ended is judged by that bound. The status is never read alone. The run says
  `cowshed: the kernel killed the command for memory (…); running it once more, alone in its run's pool`, gives its
  grant back and asks its parent pool again with `"alone":true`, charged by the record the killed run replaced, not by
  the peak it reached before it died. The pool queues such a request ahead of the leaves that have not run (after others
  killed before it), grants it only while no leaf holds a grant, and grants nothing beside it until it ends. The command
  runs once more: killed again, or ended any other way, its status is its verdict. A run with no parent pool has no
  place to run alone and fails as before. In the simulation this ends every failing run on missing, stale or outside
  memory, at 1.6 to 2.8 times the per-worker makespan, and the kernel still kills one leaf in every such run: the retry
  recovers from an OOM kill, it does not prevent one.

  When a leaf ends, `bounded-exec` writes its peak into the task's record, the `verdict.json` of the task's
  `bounded-exec` directory in the checkout's Nx workspace data, keyed by the task id Nx gives
  (`project:target[:configuration]`) and already carrying the `cpu` grant: `peakBytes`, the largest sum of what the
  leaf's process tree held side by side as its waiter sampled it, never less than the exited command's rusage
  `ru_maxrss` (13_telemetry.md, "Job resource peaks"), null when it could not be measured, never zero. The task's next
  run reads that last record before it clears it, and is charged its peak. A leaf has no cgroup of its own, even under a
  supervisor, whose subtree of the command is an observed fold inside the job's cgroup (07_api.md, `JobSubtreeHandle`),
  so `memory.peak` there would be the whole job's: the leaf's peak is read from its own process tree, on Linux as on
  macOS. The command runs under a Bun waiter (`peak-waiter.ts`). Every 250 ms while the command runs, the waiter sums
  what the command and each descendant the kernel links to it hold: on macOS each process's `ri_phys_footprint` from
  `proc_pid_rusage`, which counts its compressed pages, the tree walked by `proc_listchildpids`; on Linux each process's
  `VmRSS` from `/proc/<pid>/status`, the tree walked by procinfo's `childPids` (each task's `children`). It keeps the
  largest sum. At the exit it takes the larger of that and `Subprocess.resourceUsage().maxRSS` (in bytes from Bun 1.4.0,
  in the kernel's KiB on Linux before it), which a spike between two samples still reaches; Node, which runs the
  executor, reaps a child without its rusage. A tree it could not read is said on the command's stderr, and its peak is
  then the larger of what was read and `ru_maxrss`. The waiter reports the peak on its own descriptor, passes the
  command its stdio and descriptors 3 to 5, and ends as the command did. It leads the leaf's process group and names the
  command's pid on that descriptor when it starts it: the command is the leaf's runner, the one a hang snapshot samples
  (08_testing.md), never the waiter. Measured on macOS arm64 with Bun 1.4.4: 17.4 MB resident and 10 to 20 ms per leaf.
  A descendant that leaves the tree (a daemon that reparents itself) is no longer the leaf's. `ru_maxrss` alone is the
  largest resident set any one process of the tree reached, which charged a leaf whose processes held memory side by
  side less than it took: measured on macOS arm64, a shell whose four `node` children each held 64 MiB at once recorded
  123.7 MB by `ru_maxrss` and records 357.2 MB by the sampled sum. Measured on a downstream Linux CI runner (32 vCPU,
  cgroup `memory.max` 32 GiB, no mbx, no supervisor): a test run across the repository with every target side by side
  started about 32 `bun test` leaves of 3 to 4 GB peak each on CPU tokens alone, and the kernel OOM-killed them
  (exit 137) every run. `pool-admission.test.ts` holds the admission rule in a table, `host-memory.linux.test.ts` the
  Linux reading, `host-memory.test.ts` a tree's sum, `run-cpu-pool.test.ts` a leaf held until a holder returns its
  memory and a leaf lent fewer workers than it asked for when its peak, measured on one worker, is charged per worker,
  `executor.test.ts` a leaf that records its measured peak and whose next run is charged it, and one whose four children
  held memory side by side, recorded at their sum, and `setup-devenv-task-records.test.ts` a pull request's and a
  release workflow's first run starting from the records of the pushes they start from, and a later run taking the
  record of each task its scope lacks.

- **Runners are sized to the count.** The `bounded-exec` executor reads each runner's requested parallelism from the
  runner's own flag rather than assuming the core count, since a runner's flag and its actual concurrency can disagree:
  a `nextest run` names `--test-threads` or defaults to one per core, and one with `--no-capture` (`--nocapture` past
  `--`) runs its tests serially whatever count it names, so it asks for one; `bun test --parallel=N` names N workers, a
  bare `--parallel` defaults to one per core; `stryker run` names `--concurrency`/`-c` N or N% of the cores and defaults
  to one worker per core less one past four cores; `vitest` names `--maxWorkers` N or N% and defaults to one per core
  less one, one with file parallelism off; `go test` names `-p` and defaults to `GOMAXPROCS`; `cargo mutants` asks for
  its own jobserver's tasks, `--jobserver-tasks` or one per core; a cargo build (`cargo build`/`test`/`clippy`/…,
  `nextest archive`, `napi build`) defaults to one job per core; anything else defaults to one. A runner's flag counts
  only in its own invocation's arguments, up to the next `;`, `&`, `|` or parenthesis outside quotes and `$(…)`; a value
  that is no count (`-p="$(nproc)"`) leaves the default. Positive inherited `NEXTEST_TEST_THREADS` and
  `CARGO_BUILD_JOBS` are ceilings on their runners, and `want` is the lesser of the request and its ceiling. The
  executor asks its inherited pool for `want`, and runs its command at `min(want, granted)`: it sets
  `NEXTEST_TEST_THREADS` and rewrites nextest's named `--test-threads=`, rewrites Bun's `--parallel=`, sets
  `RUST_TEST_THREADS` and `NEXTEST_TEST_THREADS` for a cargo runner and any other command under its ceilings, and
  rewrites Stryker's `--concurrency=`, Vitest's `--maxWorkers=` and go's `-p=` where named or adds them right after the
  invocation, so a config file's count cannot outrank it. A Cargo needs no count of its own: it reads the pool's fifo,
  so no `CARGO_BUILD_JOBS` is set. cargo-mutants makes a jobserver of its own and hands it to every cargo it starts, so
  it gets `--jobserver-tasks=` that limit, its named `--jobs` and `CARGO_MUTANTS_JOBS` lowered to at most it, and each
  of its cargo processes `⌊limit / jobs⌋`, at least one, as `CARGO_BUILD_JOBS`, `RUST_TEST_THREADS` and
  `NEXTEST_TEST_THREADS`; `--jobs` is never added, since cargo-mutants refuses it beside `--in-place`. Every command
  receives its count as `BOUNDED_EXEC_CPU_TOKENS`; a target's `options.env` cannot name these variables. The executor's
  `timeoutMs` and `idleTimeoutMs` start when its command starts, after its pool grant: a wait for the pool is not the
  command's time.
- **A runner no jobserver sizes.** A count bounds what reads its fifo and its test variables, nothing else.
  `cargo mutants` hands every cargo it starts a jobserver of its own in place of its holder's fifo; Stryker, Vitest and
  `go test` start their own workers and read no make jobserver at all. Such a runner therefore runs under
  `bounded-exec`, whose runner kinds rewrite its own flag from the count: the plugin's inferred `mutation` target runs
  `cargo mutants` there, and a repository's declared Stryker, Vitest and `go test` targets do the same.
- **Native and ThinLTO links (`cowshed-lld`).** `cowshed setup` installs `cowshed-lld` as a multi-call symlink beside
  `cowshed` (admitted by the sandbox for both the CLI and library consumers). Any linker wrapper (`devenv.smoo.nix`
  cross compilers, `stsc-rust-link`, or direct `go test` / `cargo` invocations that bypass a task runner) invokes
  `cowshed-lld --cc <cc> [--ld <lld>] -- <args>`. Compile-only calls (`-c`, `-E`, `-S`, `--version`) exec the compiler
  directly. Link calls request the host's real physical core count (never hyperthreads, no hardcoded cap) and memory
  (`2GiB` for ThinLTO, `512MiB` for plain links) from the single Bend2-proven `mbx` pool via `mbx reserve`, inheriting
  `MBX_SCHEDULER_PRIORITY` (defaulting to `low` outside `cowshed exec`) and the canonical build-cache `MBX_CACHE_DIR`.
  Once admitted, `cowshed-lld` sizes `-Wl,--threads=<granted>` and `-Wl,--thinlto-jobs=<granted>` to `MBX_RESERVE_CPUS`
  and enables a shared ThinLTO cache under `<MBX_CACHE_DIR>/thinlto/<llvm-major>-<target-triple>` so `rustc` and
  `clang`/`stsc` bitcode formats never collide. When an outer reservation already holds the pool
  (`MBX_SCHED_DISABLE=1`), concurrent ThinLTO sub-links take a per-hold exclusive `flock` so they run one at a time on
  the hold's granted physical cores instead of OOM-thrashing.

### Gates and lands

- **A land is a gate job.** The land turn's holder, a declared land (02_workspaces.md "A declared land"), runs its
  repository's `[land] gate` (`[land] gate_host` in SmoothBricks), the only path that gates a tree before main
  fast-forwards to it, and the gate runs as `cowshed exec <workspace> --class gate --host -- …`. The trusted route alone
  grants the class (class-not-permitted for a worker). The jobs a land's own cowshed steps start are gate-class work
  too, since the land waits on each of them: each `cowshed land --check` command (02_workspaces.md, "`cowshed land`"
  step 2).
- **One land per repository is the land turn's.** A repository's lands are serialized by its land turn ("Land turns"),
  which a land holds from before its gate to its fast-forward; the gateway keeps no gate order of its own. A
  `gate`-class job is not a lock: kernel placement and mbx priority follow "Classes", and only the land turn decides
  which land moves main. Resource admission does not serialize lands of different repositories.
- **A train's proof is gate-class work.** A train is the repository's next land: its owner proves the train's tree
  before asking for the land turn, so the land's own gate replays that proof from the Nx cache. That proof is the land's
  gate run early, and it runs as one: `cowshed exec <train> --class gate [--host] -- <gate command>`, from the trusted
  route that alone grants the class. It takes no land turn, since nothing of it moves main. Run at the host, it also
  runs in the land's environment: a gate-class host exec carries the declared commands' environment (02_workspaces.md
  "The declared commands' environment"), never its caller's shell (07_api.md "Task server scheduling and trusted host
  gates"). Measured 2026-11-09: land-all-2's proof, run from an agent shell carrying a Nix stdenv's variables
  (`NIX_LDFLAGS`, `NIX_BINTOOLS_WRAPPER_TARGET_HOST_*`, `NIX_CC`, `LD=ld`), sent 297 native links past mbx's cache as
  `unportable-native-link`, and the same command sandboxed sent 1; in another repository's shed, one crate sent 16 at
  the host and 0 sandboxed. Ordinary unit work of a shed that is no train stays background.
- **Landing gets priority, never exclusivity.** No fork, attach, rebase, removal, release cleanup or other job waits for
  a gate to finish, and no agent holds work back, reads the host's load or keeps a quiet window for one. With mbx,
  low-priority work, unheld leaves and held jobs alike, continues through the same pool while normal-priority gate work
  waits or runs: every permit that frees goes to waiting interactive work first, then to waiting gate work, and to low
  work whenever both need none ("Held jobs", Order; the laws `lanes_in_order` and `work_conserving`). The admission
  policy belongs to mbx and never preempts an admitted reservation or hold. Without mbx, the existing class placement
  applies. A gate has no quiet window and creates no additional hold. What a land's gate does take, for its span, is CPU
  from work already running: the jobserver tokens of every job it withdraws from, and `PRIO_DARWIN_BG` on macOS for a
  job that runs on past them while the host has no idle core ("A land's gate takes tokens back"). No job waits for it,
  and every lease and hold stays as admitted.
- **A job lives with its requester.** A foreground job's only consumer is the process that asked for it, so when that
  process is gone the job stops. A gate job's verdict moves main only through the `cowshed land` its lander runs next,
  so a gate whose lander is gone authorizes nothing and only loads the host. Measured 2026-10-18: a land of another
  repository stopped while gating left `nx run-many --parallel=18` running at gate class with no lander. The same holds
  for background work. Measured 2026-10-19: an agent's tool timeout killed three `cowshed exec` clients, and their
  sandboxed jobs ran on under the supervisor for 1h04, 61 and 33 minutes, loading a quarter of the host and reading as
  work. So every foreground `cowshed exec`, whatever its class, holds its job for as long as the exec process lives
  (11_shell.md, `hold`): when that process ends before its job — `SIGKILL` included, since the kernel closes its
  connection — the supervisor kills the job. `--timeout` releases the hold before it leaves the job running, and
  `--background` takes none: a caller who asks for an unattended job keeps it. A job that cannot be held is killed and
  its exec fails, rather than run for nobody. <a id="smoo/cowshed!n/gate-ends-with-its-lander"></a>A land's gate has a
  second requester, its lander, and the exec process alone does not stand for it: the gate is a script the land starts,
  and a land that ends (a `kill` of the land alone, `SIGKILL` included) leaves that script and the `cowshed exec` under
  it alive, holding the job and the land turn for a verdict nothing reads. So `cowshed land` names itself to its gate,
  `COWSHED_LANDER=<pid>:<start time>` in the gate's environment, and every foreground `cowshed exec` that inherits the
  name watches that process's exit (`ExitWatch`, never a poll) beside its own signals, on a thread of its own rather
  than a task of the exec's runtime, so an exec that unwinds while its lander runs ends instead of waiting for the
  lander that waits for it. When the lander has ended, or had already ended or lost its pid to another process when the
  exec started, the exec says so on stderr and ends as it does on `SIGTERM`: its hold drops, the supervisor kills the
  job, the gate script's command fails, and the turn passes on once the script has ended. A lander it cannot watch is
  said on stderr and ends nothing. A train's proof, which no land runs, carries no name and is held by its exec alone.
  Measured 2026-11-16, twice: a land ended by hand left its gate running for half an hour at gate class, 18 tasks wide,
  outside every lock.

### Status

`cowshed gateway status` identifies the active mechanism and reads its authority, never reconstructing a second ledger.
With mbx, it reports the host's expected pinned revision, the shared cache directory, and the pool's live leases,
waiters and CPU/memory charges through mbx's published inspection interface (`mbx stats --scheduler --json`). Unknown or
unavailable observations stay unknown and name the error; the gateway neither converts them to zero nor admits work
through a fallback pool. Scheduler estimates and activity remain mbx-owned
([Machine-wide compile scheduling](https://mr-boxington.jdx.dev/scheduling#machine-wide-compile-scheduling)).

In either mode the host reports the 1-, 5- and 15-minute load averages (`getloadavg`), memory pressure (macOS
`kern.memorystatus_vm_pressure_level`; Linux `/proc/pressure/memory` `some avg10`), swap in use against its total (macOS
`vm.swapusage`; Linux `/proc/meminfo`), and jobs by class and state from each live supervisor, as its actor last
published them (the supervisor's `jobs` request, 11_shell.md "Protocol"): never a round trip through that actor, so a
supervisor whose turn waits on the blocking pool still answers at once. Measured 2026-11-11: a status read, normally
0.3-1 s, took 23 s at load 58 while it listed each supervisor's jobs through its actor in turn. It also reports cleanup
entries from their authoritative `.deleting` directories ("Deleting released images"; 16_build_volumes.md, "Garbage
collection") and land turns ("Land turns"). A failed reading names its error, and a supervisor that does not answer is
named with its jobs excluded from counts. `--json` carries the projection as `scheduling` beside `landTurns` (07_api.md,
`GatewayStatus`).

**Tradeoff.** A non-Cargo reservation holds its stated capacity until the owned command concludes, even while it sleeps.
Its last observed peak is not a prediction or an OS limit, and a first or unidentified run has the zero-byte charge
specified above. Cargo's fine-grained measured admissions and single-flight are why cowshed delegates that work instead
of reserving one job-sized envelope around a build. Without mbx, the existing kernel-priority and pressure policy
provides no host-wide CPU reservation.

### Required scheduling evidence

For Phase 2, the following cowshed-owned tests must exist:

- **`host_mbx_selection_uses_the_installed_pin`** distinguishes no host installation, a resolving installed link with
  and without its provisioned shim directory, a dangling link and an unrelated ambient PATH program; absence, a dangling
  link or a missing shim directory contributes no mbx and refuses no job, keeping every project on the non-mbx
  mechanism, and a dangling link is left to doctor and `cowshed setup` to report.
- **`mbx_mode_requires_a_memory_budget`** maps host-global `scheduler.memory = "none"` to `mbx-memory-unscheduled`, the
  set-memory-budget remedy and no spawned work, CPU-only pool or fallback admission.
- **`a_project_pinning_another_mbx_is_admitted_with_the_installed_one`** checks that a project whose own pin or recorded
  discovery names another mbx build is admitted whatever its release string or realpath, and that the contribution still
  names the installed route: no skew finding, no second pool, no fallback and no refused or spawned command.
- **`mbx_priority_follows_the_job_class`** table-checks the Cargo environment and reserve priority against "Classes".
- **`external_work_reserves_its_existing_want`** checks `--want` capping, exactly one `--cpus g` reservation, the last
  matching span's peak as `--memory` or its explicit absence, the bounded jobserver and runner count, and release only
  after the owned command tree concludes. The peak selection reads existing spans and writes no second store.
- **`mixed_nx_leaves_take_one_pool_grant_each`** drives one Cargo leaf and one non-Cargo leaf through the real cowshed
  admission/runner boundary against mbx's published interface; the orchestrator reserves nothing, Cargo uses the
  compiler pool, and the external leaf reserves once. Nested work never reacquires an enclosing external grant.
- **`mbx_status_reads_the_pool_authority`** maps published mbx observations and inspection errors into status without
  gateway-maintained capacity, queue or lease counters.
- **`no_mbx_keeps_existing_jobserver_and_pressure_behavior`** preserves `g`, FIFO inheritance, runner sizing, and the
  existing pure pressure decisions: threshold crossings and youngest eligible Critical-pressure victim.
- **`gate_priority_never_holds_other_lifecycle_work`** interleaves a gate with fork, attach and release cleanup and sees
  no gate-induced admission hold.
- **`a_held_exec_waits_for_its_grant`** drives a workspace supervisor whose installed mbx is a test's program: a held
  exec stays `queued` and spawns nothing until its hold prints its granted count, then runs on that count; a second held
  exec of the same checkout and priority waits one ahead in its lane and enters the pool after the first is granted; the
  first job's end closes its hold; and a hold that ends without a count fails its job `cpuAdmission`. Its siblings
  `an_exec_that_is_not_a_held_job_starts_at_once_and_reserves_nothing` (a count named with no hold, as cowshed's own
  brief jobs name one, a resident, and a nested exec under a held requester, which runs enclosed in that hold) and
  `a_held_exec_killed_while_its_hold_waits_gives_back_its_place` cover the rest. The lane's order itself is proven by
  the admission's table tests and the simulator's pool contract ("Admission").

Exactly one real mbx wiring smoke, **`canonical_cargo_route_reaches_the_pinned_mbx`**, uses two shed roots, the upstream
Cargo shim and the one shared cache directory: it records both sessions' pool identity, priority and published evidence
of shared in-flight work. It proves the common pool wiring, not mbx's deduplication, prediction or OS permit recovery.
Kernel nice/cgroup behavior and mbx's internal scheduling policy remain their owners' tests.

### Open questions

- **External-work peak identity.** The inference under "Parallelism inside a job" is whether existing job/process spans
  identify the same Nx task across runs, and, for a held job ("Held jobs"), which job identity (command, working
  directory, repository) names the same work across checkouts. Inspect that correlation before enabling the span-derived
  memory request; absent or unprovable identity uses the specified zero-byte charge, never a shadow table.
- The known unscheduled Cargo test-runner gap and its closing measurement belong to 11_shell.md, "Open questions".

## The task server schedules work units

Work units admit to the gateway with the facts of their plan — the units they depend on, the owner that runs them, the
serialization windows they hold — and a deterministic scheduler alone decides which ready unit runs next. The order
derives from the logged facts and the host's memory pressure; no operator assignment and no model output chooses which
ready unit acquires a lease. Strong models propose task boundaries and interfaces; they do not schedule.

- **The order.** Aged waiters first: a unit that has waited the configured age bound outranks fresh priority and runs
  among the aged in the order they waited, so a stream of fresh urgent work can never starve a queued unit. Then the
  class order — gate-class work first, interactive and background work behind it, the same on any host; this orders work
  units for their leases, while each unit's leaves enter mbx's pool by its bands ("Classes"), where interactive asks
  precede the gate's — then the coordinator's `urgent` override, the unit's leverage (the distinct units transitively
  depending on it), the cache-domain deadline (known deadlines first, soonest first; an unknown deadline sorts behind
  known ones and is never invented), and finally the stable unit id. The schedule is recomputed at every event and at
  the oldest waiter's age bound; the same facts always produce the same order. Within one unchanged-graph operation,
  selection, ready order and queue status share one leverage observation; an actual post-selection abandonment before
  the queue reply is the sole invalidation, and the reply then takes one fresh leverage pass over the abandoned graph.
- **Ownership.** A unit keeps exactly one live attempt: its admission connection is the attempt, held like a disk lease.
  A second admission of a live unit is refused. A connection that closes without a terminal outcome abandons its
  attempt, and a delayed holder of a settled attempt can never advance a newer one.
- **Serialization classes.** A granted run holds its declared classes from its selection until its terminal fact:
  `cowshed-new` (one `cowshed new` on the host at a time), `image` (a workspace-image mutation window), and
  `land-publication` (the checked land-authority transition). `land-publication` is a publication fence — it serializes
  publication only: gate coordinator groups run concurrently in one class. Lands queue for the fence in one order — the
  first claimant in admission order, behind the aged waiters admitted before them — so an urgent land waits its turn and
  never overtakes an older claimant. These classes bound the windows the operator keeps by hand today; the
  disk-lifecycle lease above still spaces every disk command; leaf resource admission follows "Host scheduling". A
  lease-blocked unit holds up nothing beside it.
- **Caps and bands.** A unit may declare its own parallelism ceiling — the caps its run kind applies to itself
  (`nx parallel`, `CARGO_BUILD_JOBS`, `--test-threads`) — and the grant reports that ceiling as declared; leaf controls
  derive from it, never from a static profile. The grant also names the run's band, its class's nice in "Classes":
  interactive work foreground (0), gate-class work normal (+5) — the land turn's holder included — and background work
  background (+10). Placement is server-owned: the band follows the class alone, and no other caller field raises a band
  or widens a ceiling.
- **Memory admission has the same owner as jobs.** With mbx selected, the task server adds no pressure gate before
  selecting a ready unit; its leaves admit through mbx. Without mbx, a background unit is not selected while the host's
  memory pressure holds a background start ("Memory pressure"), and the scheduler reads pressure again on the same 2 s
  interval; every other class is selected regardless. A failed reading holds a background unit and names why rather than
  failing a unit that is not a job yet. The scheduler holds no CPU counter and mints no CPU grant: selected units' leaf
  runners use "Host scheduling" and "Parallelism inside a job", not another task-server resource ledger. `TaskClass` is
  the work-unit ordering and placement axis; a task band never creates an exclusive gate root per group.
- **Wire.** `task-admit` is held like a disk lease —
  `{"op":"task-admit","unit":…,"owner":…,"incarnation": …,"deps":[…],"leases":[…],"priority":<u32>,"urgent":true,"class":"background","deadline": <epoch-ms>,"command":…}`
  — answered `queued` at once and a granted `taskGrant` (`unit`, `band`, `caps`) when the scheduler selects it.
  `task-terminal` is one-shot — `{"op":"task-terminal","unit":…, "outcome":"landed"|"failed"|"abandoned"}` — the fact
  every dependent reads and the release of the unit's classes; its decision log names the owner and workspace
  incarnation the lifecycle receipts bind to. `task-queue` is one-shot and answers `taskQueue`: the ready units in
  selection order (with any lease class they find full and who holds it, and `memoryWait` when memory holds it:
  `{"kind":"read","pressure":…}`, the reading that held it, or `{"kind":"unread","error":…}`), the waiting units with
  each dependency's outcome, the running units with their leases and caps, and each class's places and holders.
- **Decisions are logged facts.** Every selection and terminal fact is written unconditionally to stderr as
  `cowshed: timing task-server select|terminal`, with unit, owner and incarnation. A selection includes its ticket,
  attempt, numeric `waited_ns` from admission to selection, band, leases, and the admitting client's `command` and
  `pid`. `task-queue` reports the live fold; nothing in the scheduler is a second authority over the plan.

Tests: the scheduler's own regressions pin the policy without an agent in the loop — the exact order over a crafted fact
set, the same order from the same facts however they arrive, a low-priority unit selected at its age bound under a
stream of fresher urgent arrivals, the serial classes with the urgent land behind a turn in progress, one live attempt
per unit, the caps reported as declared, and gate work ordered first — plus `tests/task_server.rs` over a real control
socket: units admitted and advanced by their terminal facts alone, with the caps and the queue view read off the wire.
Gate-band units are granted concurrently; a work-unit class never creates exclusive root-gate admission.

**Task-server laws.** `Ledger`, the pure core of the task server, is the Bend model `laws/task_server.bend`, and its
laws are this section's contract, proven for every sequence of admissions, clock ticks, selection passes and terminal
facts (`--verdict`), with one place per lease class and the age bound the sequence names:

- **Lease exclusion** (`lease_exclusion`): no lease class has more than one holder. A pass takes a unit only when every
  class it declares has a free place, and a unit held back holds up nothing beside it.
- **Aged first** (`aged_first`): the unit a pass takes next, when it is fresh, leaves no aged unit with its places free.
- **Class order among the fresh** (`gate_first`): the unit a pass takes next, when it is neither aged nor a land, is
  gate-class whenever a non-aged gate-class unit has its places free; interactive and background work take a place only
  behind it. A fresh land goes ahead of the class order: lands queue in admission order whatever their class.
- **No starvation** (`no_starve`): in every pass, each grant made while an aged unit has its places free goes to an aged
  unit, never to a fresh one. A stream of fresh work, urgent or not, cannot hold back a unit that has waited the age
  bound.
- **Lands queue behind older aged waiters** (`lands_behind_older_aged`): taking the ready order's units one after
  another, a land is taken only when no aged unit admitted before it is left. The aged run in the order they waited, a
  land among them, and where a land and an aged waiter want the same place the waiter takes it.
- **An omitted class is background** (`omitted_class_is_background`, `named_class_is_kept`): a `task-admit` that omits
  `class` is admitted as background and one that names a class keeps it. `TaskAdmitRequest` leaves the default off the
  wire and writes every other class, gate included.
- **Definedness** (`grants_when_free`, `done_frees`): a pass grants a unit whose places are free, and a unit that is
  done holds no place.

The gateway's `task_server::laws` runs the model, emitted to Rust, and `Ledger` on the same inputs: the model's
enumerated corpus and its seeded draws. After every input it compares the two queues, the ready orders, the running
units, the holders and each pass's grants, and checks the laws on `Ledger`'s own state; the class default is read
through the control socket's own parse of a `task-admit` line. A change to `order_cmp`, `select` or the class default
that breaks a law fails there; changing a law is changing this paragraph. The model leaves out what the order does not
read: dependencies (leverage is a number each unit carries; the driver gives a unit that many dependents), memory
pressure (it changes who is selectable, never who comes first) and `priority`, which the order does not read.

## Credentials

- Secrets use macOS Keychain generic passwords under service `dev.cowshed.gateway`. Records carry protocol, exact HTTPS
  origin, admitted methods, normalized path/package/module scopes, and project `repo_id` where applicable; a bare
  host-only secret record is invalid.
- On Linux the credential store is the directory `credentials` in cowshed's support directory, owned by the user at mode
  0700, holding one record file per binding at mode 0600. `cowshed credential` verbs write it. Enrolment creates the
  directory when it is absent, writes the record to an exclusively created temporary file in that directory, syncs it
  and renames it over the record's name, so a reader sees the old record or the new one; removal unlinks the record. The
  gateway reads the store through `$CREDENTIALS_DIRECTORY`, which its unit sets to that directory, and judges the
  directory and the record again at every lookup. Writer and reader alike refuse a directory that is a symlink, belongs
  to another user, or grants group or other any permission; the reader also refuses a record that is not that user's
  regular file at mode 0600 or 0400. A record's file name is its account key
  `v1|<repo_id>|<protocol>|<base64url exact origin>` with the `/` of `repo_id` written `%2F` and a `%` written `%25`,
  which makes it one file-name component. A binding whose name would exceed 255 bytes is refused at enrolment, never
  truncated; nothing is enrolled under it, so lookup, status and removal find it absent.
- Credential lookup happens only after endpoint identity, token, project admission, CONNECT authority/SNI, method, and
  normalized path checks. Rotation is observed on next use. Values are never logged, cached in telemetry, placed in
  URLs, or returned to clients.
- Each workspace CA private key is controller-owned mode 0600 outside every mount. The matching public certificate is an
  in-image server trust anchor only. Create/fork mint a key; destroy removes it.
- The gateway process is host-side and credential-store access is restricted to that executable identity on macOS; on
  Linux it is restricted to the user that owns the store, by the modes above.

## Startup contract: mains eagerly, sessions on use

The gateway is `RunAtLoad`, so it is the first cowshed process alive after a reboot, and its startup pass is where
mounts are restored. In order:

1. Validate the host store — both dedicated volumes present, mounted, marked, and with canonical flags (01a_apfs.md). A
   store that fails validation stops here and reports; nothing below can be meaningful without it.
2. Take the workspace listeners an install carried across the restart ("An install never refuses a client connection"),
   before anything binds. Adopt any land-turns handoff snapshot beside the control socket matching this boot session —
   re-arming `ExitWatch` on every adopted asker and bound command (`Life::exit`), settling any that exited during the
   gap, and unlinking the snapshot file immediately after adoption ("Land turns") — and sweep any leftover RAM-disk
   leases, all before the control socket accepts. Then count the recorded projects and list the workspace supervisors
   still serving from before this daemon, then serve: the control socket and the supervisor manager answer from the
   first moment. Status answers throughout, and so do the audit, mirror, and simulator requests, none of which reads a
   workspace mount. Once it serves, the daemon starts the `image-cleanup` thread, which lists the released images a
   restart or a crash left, then frees them one at a time, and lists again at every release's nudge for as long as the
   gateway runs ("Deleting released images", below). It reads no mount and waits for neither step 3 nor step 4.
3. Eagerly heal every recorded project's main: attached and mounted at its checkout path. Each step is a lifecycle span
   of its own — `startup-heal discover`, `startup-heal open <repo>`, `startup-heal mount <repo>/main` — so a slow pass
   reads as the step that spent the time. Session workspaces are not attached by the pass: a session the kernel still
   holds (a gateway restart without a reboot) stays attached, and every other session stays detached until a verb uses
   it. The pass takes each main's image lock without waiting. A held lock is a live lifecycle operation's, a fork of
   main or another command's, whose process may itself be waiting on this starting gateway, so a wait would hold the
   start until that process ended. A main that already stands mounted at its checkout is served as it stands under the
   held lock; one that needs healing is reported as left to the holder, and the pass goes on. A background task heals it
   in the shape of startup recovery's wait (01_storage.md, "Lock order"): it waits for that lock alone, holding no
   lease, then takes the project's reader lease, refuses a project whose retirement owns it by then, and mounts main
   without waiting, letting go of the lease to wait again if another process took the lock meanwhile.
4. Restore every attached workspace's session into the gateway. A session whose endpoint an install carried serves on
   that listener, connections queued on it included; any other binds its endpoint. Once every session is restored, each
   carried listener no session claimed is closed, so its queued connections are reset rather than left waiting for
   nobody.

Positively authorized pending project retirements are excluded from the ordinary heal set. After the control socket and
supervisor manager are serving, startup resumes those records through the same owned drain, unforced detach and
preservation transaction as `cowshed forget <repo> --abandon` (02_workspaces.md). It does not infer abandonment from a
missing checkout, marker or process; a failed or busy retirement remains fenced and is reported without cancelling
healthy projects' mount restoration. Startup then removes each project lease an unbinding had to leave because another
process shared it (02_workspaces.md, "unbinding"): one no process holds, with no record beside it and no binding at its
project path. The count it removed is said on stderr; a failure is reported and never stops the heal.

Until step 4 ends, status carries `healing`: `{ mounting: { projects: N } }` with the projects not yet mounted (never 0;
a project counts once its main is mounted or left to its lock's holder), then `restoringSessions`; it is absent once the
pass is over, and `cowshed gateway status`, `doctor` (`gateway-starting`), and `gateway start`'s wait say so in those
words. Everything that depends on what the pass restores is refused by type meanwhile, never reported as an absent
gateway: a session `install` or `remove` on the control socket with failure code `healing`, every command's reconcile
with a `Conflict` carrying `healing` and the `cowshed gateway status` hint, and every supervisor ensure likewise.
Sessions are restored from the attachment facts the pass is still changing, so a session installed or removed before it
ends would race that restore; a supervisor would start in a workspace the pass may not have mounted yet. The supervisors
listed in step 2 are recovered once the control socket is bound, all at once and in the background, alongside steps 3
and 4 (11_shell.md "Supervisor recovery"): while any is still being recovered, status carries
`recovering: { supervisors: N }` (never 0; absent once none is left), and only a command for one of those workspaces is
refused, by the typed recovering refusal.

Serving before the pass ends does not weaken it: the guarantee below is about the checkout path, which no request to the
gateway makes appear any sooner or later, and answering at once is what lets every client tell "still starting" from
"not running".

Eager, not heal-on-contact. Adoption's guarantee is that the checkout path is never absent and never dangling, and a
reboot is the one window that guarantee has to survive as much as the publication transaction does. Without a startup
pass the window is real and user-visible: the checkout is an empty directory showing the self-healing stub — in the
user's editor, in their shell, and in Finder — until first contact heals it. "First contact" is not a moment cowshed
controls, and a user reaching a broken path and then watching it repair is not the same product as the path simply
working.

Heal-on-contact remains, as the fallback for everything that appears after startup: an image published while the gateway
is already running, a gateway restart mid-session, a workspace detached and reattached by hand. The startup pass closes
the reboot window; the stub closes everything else.

Sessions, not mains, heal on contact. A session's path is under the mount root, not a checkout the user's shell, editor
or Finder shows, and every verb that reaches a session (`path`, `exec`, `attach`, a lifecycle verb) opens it, which
attaches a detached one (06_cli.md, "Resident workspaces"). Attaching every session at startup instead cost each shed
two images and six registered IOMedia whether or not anyone used it: on 2026-10-22 the pass re-attached about 154 sheds,
308 images and 931 IOMedia, most of them idle or already landed, which put the host within a hundred of IOKit's 1024
match-notification cap (01a_apfs.md, "The IOMedia match-notification ceiling") before any work began. A session attached
on use costs its media only while it is used, and making room (02_workspaces.md) detaches it again when it idles.

Failures are per-project and never block the gateway from serving healthy ones. A project whose store, image, or mount
cannot be healed is recorded as a finding, surfaced by `cowshed doctor` with its `next:` hint, and skipped; the
remaining projects are healed and the gateway serves. A single unhealable project taking the daemon down with it would
convert one broken checkout into a machine with no gateway at all.

**autofs/automount is declined.** Delegating mount-on-access to the platform would replace the startup pass with a
kernel-driven one, and is rejected for three reasons: its configuration surface is root-owned, which puts a
per-user-project tool's mount table under administrative install rather than the user's own control; macOS 26 adds
attestation friction to automount that cowshed cannot satisfy without further privileged setup; and it introduces a
second mount pathway that every existing invariant — kernel mount facts, marker validation, flag canonicalization,
crash-window classification — would have to be reconciled against, for mounts cowshed did not perform and cannot fence.
One mount pathway cowshed owns end to end is worth more than the eager pass it would save.

## Lost mounts

A volume the gateway holds can lose its mount while the kernel keeps its image attached. On 2026-11-10 at 03:55 +04 a
restart of `fseventsd` (`killall fseventsd`, [01c_macos.md](./01c_macos.md#fseventsd-slows-with-uptime)) did that to
about 100 cowshed volumes, every main and shed of the host. Each stayed unmounted: `doctor` reported every main not
mounted and every shed detached, and an operator released the attachments and ran `mount main` and `attach --all` ten
minutes later. No cowshed verb had made the unmount, so no verb's settle ran, and the startup pass had long ended.

Once its startup pass is over the gateway watches for this (`cowshed-core`'s `lost_mounts`). The kernel signals every
unmount, whoever made it, to a kqueue `EVFILT_FS` filter (`cowshed-apfs`'s `MountTableEvents`); on each signal the watch
reads the mount table (`getfsstat`) and names the mount points that went since its last read. A project is reached when
one of them lies below its checkout, its sessions' mount root or its build volumes' mount root. For each workspace of a
reached project the gateway tries the workspace's image lock and asks whether the kernel still holds its image attached
while its mount is not as `ensure_mounted` leaves it, its volume or the build volume its checkout links mounted nowhere
it belongs (`ApfsExecutionHost::lost_mount`). Such a workspace is mounted again at its recorded mountpoint by the settle
every heal runs, under that lock and with the canonical mount policy (01a_apfs.md, "Mounts" and "Mount and per-volume
policy"). A workspace standing mounted, or detached, is passed over, so a verb's detach is never undone. A workspace
whose image lock a live operation holds is that holder's until it lets go: the watch waits for the lock alone, holding
no lease, as a startup heal left to a holder waits ("Startup contract", step 3), and remounts it only if it is still
lost then. A removal is such a holder from before it unmounts the first build volume the workspace owns until its image
is released (02_workspaces.md, `rm` step 4), so the watch mounts nothing of a workspace being removed. The watch is the
one owner of those waits, one per workspace. When it starts, it makes one pass over every workspace of every recorded
project, for a mount lost while no gateway watched.

On Linux the watch's table and signal are both `/proc/self/mountinfo` (`lost_mounts/linux.rs`): the table is the file's
text, and the signal is its poll readiness, since the kernel raises `POLLPRI | POLLERR` on an open `mountinfo` whenever
a mount or unmount changed the namespace since that descriptor's last poll. The inventory, the startup pass and this
watch all run on the platform's native execution host (`runtime::native_host`): the APFS image host on macOS, and on
Linux the directory host, which keeps each payload as a ZFS dataset when the store is a cowshed `store` dataset and as a
plain directory otherwise. A plain directory is no kernel mount, so it has none to lose
(`DirectoryExecutionHost::lost_mount`). A dataset has one: a pool import that mounted nothing, or a `zfs unmount` no
cowshed verb made, leaves its mount record (the symlink at its image path, naming the mountpoint) standing while the
kernel has nothing of the cowshed root mounted there. `lost_mount` answers that dataset, the one `zfs list` shows with
that `mountpoint`, for the workspace's own dataset and for the build volume its checkout links; it reads the record, the
kernel and `zfs list` and changes nothing. The settle then mounts the dataset again from its own `mountpoint` through
the helper's `mount` verb (`ZfsPayloads::settle`, which `heal_mount` runs before the tree at the mountpoint is judged,
since an unmounted mountpoint is an empty directory that carries no marker), and the stderr line below names the dataset
where an image's device stands.

A workspace whose image lock is gone has nothing to remount: the remount, and the wait for a holder, take only a lock
that exists (01_storage.md, "Lock order"), so a pass that runs after `unadopt` unbound the project recreates neither the
lock nor the project's directory. The mount table decides, because it is the authority for what is mounted where
(01_storage.md, "Runtime state: derived, never stored"). Disk Arbitration's disappeared callback fires when a disk
leaves, not when a volume of a disk that stays attached unmounts; its description-changed callback reports the volume
path only once `diskarbitrationd`, which serializes every client on the host (01c_macos.md), has processed the change,
and cowshed's mounts are `mount_apfs` mounts Disk Arbitration did not make. Nor is the session table the ledger: it is a
cache of host inventory, never an authority ("Control plane"), and holds no main.

The gateway says every lost mount on its stderr:
`cowshed: <repo>: <ws> lost its mount while its image stayed attached as <device>; remounted at <mountpoint>`, or that
its image lock is held and it is remounted once the holder lets go, or why it was not remounted, followed by
`next: cowshed doctor`. Each reached project's check is the lifecycle span `lost-mounts check <repo>`. `doctor` reports
a workspace whose image is attached with nothing mounted as `mount-lost`, an error naming the device, rather than as
detached. A watch that cannot start, or whose kernel events fail, says so on stderr; the gateway serves on, and a lost
mount then waits for a verb or the next start.

A RAM temp volume is no held workspace: its disk is its keeping caller's ("RAM disks"), and a lost mount of it is
settled through its leases (`packages/4-devtools/nx-plugin/README.md`, RAM temp).

The regression is `cowshed-cli`'s `real_apfs_a_removal_under_the_lost_mount_watch_leaves_a_held_build_detach_unpinned`.
One real fixture proves that the watch remounts its independently unmounted shed at the recorded path, leaves the shed's
build volume alone while removal holds the image lock across a raw-device dissent, and heals an independently unmounted
main after the removal. Both remounts are `nobrowse` with owners honoured and their markers in place.

## Deleting released images

A released image is freed by the gateway. Every image a cowshed operation removes is released, never unlinked by the
verb: a retirement (`rm`), the volume and seed a land replaces, a compaction move's previous volume, a superseded volume
a job's end releases, a fork's seed refresh, the staged clone a failed creation leaves, a staged copy a re-adoption
leaves, and what `gc` collects (a retired workspace's trash, an orphan session or staging image ). The operation commits
the release with one `rename(2)` of the detached image, never replacing a file, into a `.deleting` directory beside it:
`build/.deleting/<id>.dmg` for a build volume, and for any other image of the project `sessions/.deleting/`, a removed
workspace's as `<ws>-<incarnation>.dmg` and any other as `reclaimed-<fresh 32-hex>.dmg`. It syncs the directories it
touched (16_build_volumes.md, "Garbage collection"; 02_workspaces.md, `rm` step 5). The commit never opens the image, so
it reads none of its bytes and needs no access to it. No verb frees the bytes itself, because a verb that frees holds
its turn and its locks, a land its land turn and an `rm` its workspace's locks, for as long as the free takes. No
releasing process ever truncates an image, and none starts a process to do it: lands, forks and rebases never wait for a
deletion. Measured 2026-10-25: two deletion children of a land, started under its land turn, held the repository's land
turn after the land exited, until their frees ended, and nine children truncating released images at once saturated the
store's container, with lsof, git, forks and execs in uninterruptible waits behind them.

- **The rename is the commit, and the `.deleting` directories are the queue** (the owner's ruling, 2026-10-26). That is
  what makes a release crash-safe with eventual cleanup: whatever stops between the rename and the free, the next
  listing finds the entry. Any separate record of what `.deleting` holds — a hand-over message's contents, an extent
  count in a sidecar, an in-memory queue taken as truth — can diverge from the directories across a crash or a restart,
  so there is none. The gateway's only inputs are a listing of the directories and a nudge on each release, and the
  nudge carries nothing the listing does not.
- **Every release ends with a nudge, sent once its rename is durable.** The releasing process holds no image lock while
  it renames and syncs, and returns at once. It writes one one-shot control request, `{"op":"released"}`, to the gateway
  of its host namespace (01_storage.md, "Host namespace") and half-closes; the gateway answers `{"ok":true}` and lists
  its store again. If the gateway is absent, does not answer within the 2 s every admission's acknowledgement has
  ("Disk-lifecycle lease"), or refuses, the releaser says so once on stderr, and the entry waits for the gateway's next
  listing: its rename is the release, so the verb still answers. A nudge that arrives before the cleanup has started is
  refused as `rejected`; the cleanup's first listing finds the entry.
- **One thread, `image-cleanup`, frees what the directories hold.** The gateway starts it when it starts serving
  ("Startup contract", step 2), so neither a listing nor a free delays its readiness. Each pass lists every entry in the
  store: each project's `build/.deleting` and `sessions/.deleting`, the same two directories of every archived project
  (`.retired-projects/<operation-id>/`, where `forget` renamed the project's tree with its released images in it,
  02_workspaces.md; the receipt files beside an archive are skipped), and the store's own `<store>/.deleting`. A project
  is `<store>/<owner>/<repo>` with both named as encoded components (`repository::is_encoded_component`), which never
  start with `.`, so the volume's own system directories (`.Spotlight-V100`, `.Trashes`) are never read. A stray or a
  non-regular file is named on stderr at the gateway's start and left untouched; a directory that cannot be read is
  named at every pass that finds it so. The listing takes each entry's type from the directory read (`d_type`) and never
  stats or opens an entry, so neither it nor `cowshed gateway status`, which counts the same listing, waits on the entry
  a cut holds (the first cut of a clone still sharing its extent map measured 32 to 81 s in one call, 2026-10-26). It
  looks nowhere else and does no sync: an archive's released images are no evidence, they were released before the
  archive's rename, and nothing else in an archive is opened. The thread frees every entry the pass listed, then waits
  for a nudge; the nudges heard during a pass start one more pass. It has no timer and carries nothing from one pass to
  the next.
- **Oldest first.** A pass frees its entries by the change time (`st_ctime`) their release's rename set, then by path;
  an entry `stat` cannot read goes last, where its free says why. A cut changes an entry's change time, so one a
  previous gateway cut short goes after the rest. Ordering by an image's cost or yield would need what a listing and
  `stat` do not give, its extents and the bytes it shares with its source, so nothing orders by them.
- **One cut at a time, beside gate work too** (2026-10-26, the owner's ruling: the queue serializes cuts, and never
  waits for gates). The thread frees one entry at a time, so one release cut runs per gateway, and therefore per
  container on a host. It cuts the entry it reaches at once: nothing in it asks for CPU or waits for a gate; the kernel
  schedules it. While it frees an entry it holds only that entry's own `flock`, never an image lock (`main.dmg.lock`,
  `sessions/<ws>.dmg.lock`; 01_storage.md, "Lock order").
- **One entry's free.** The thread `flock`s the entry without waiting. An entry another process holds is left, and said
  on stderr: its holder is another cleanup or deleter still cutting it. A busy entry, like one whose free fails, waits
  for the next pass, which the next release's nudge or the next gateway start begins. Before the first cut the thread
  syncs the entry's directory and that directory's parent, because a releaser may have died between its rename and the
  rename's syncs. It then cuts from the end of the file, each entry starting at 1,024 physical runs per `ftruncate` and
  each next cut sized from the rate the one before it took, toward 250 ms (01a_apfs.md, "Freeing an image"), at normal
  disk priority (16_build_volumes.md, "Garbage collection"; `IOPOL_THROTTLE` stays rejected, 01a_apfs.md, "Freeing an
  image"), unlinks the empty file and syncs the directory. The file's length is the journal: a cut ends on a run
  boundary, so an entry cut short is finished from its length. The thread says on stderr each entry it frees, with its
  bytes and cuts. An entry that is gone when its turn comes (freed already, or moved by a final unbinding) needs
  nothing; one whose free fails is said with its cause and stays in `.deleting` for the next pass.
- **Under pressure, one unlink per entry** (the owner's ruling, 2026-10-28: when space runs out, progress stalls
  anyway). Before each entry the thread reads the store's free space and capacity (`statfs`); when free space is under
  the store's floor, 10% of capacity, plus a 5% margin, and an entry waits, it frees that entry by one `unlink` instead
  of cuts (`release::drain_pace`, a pure function of free space, capacity and the entries left). Per-extent cost does
  not shrink with the cut size, and two frees at once only slow each other on one container, so skipping the cuts is the
  one faster path: one unlink freed the 131,072-extent clone in 7.6 to 29 s against 35 to 62 s in cuts, while other
  writers stalled for seconds (01a_apfs.md, "Freeing an image"). It says on stderr each change between paced and
  pressured draining. The floor is one constant cowshed owns (`release::STORE_FLOOR_PERCENT`): `cowshed gateway status`
  reports it with the store's free share and the pace (`imageCleanup.floorPercent`, `freePercent`, `pressure`), and a
  watchdog that judges the store reads the floor there rather than keeping a copy.
- **A restart finishes what it cut.** An install's restart stops the thread mid-entry, and the next gateway's first
  listing finishes what it left: so a gateway restart or a reboot (the gateway is `RunAtLoad`) frees every entry left,
  an image cut short mid-free included.
- **What is never done.** No verb or other releasing process truncates an image, starts a process to free one, or holds
  an image lock through a free. The gateway keeps no record of an entry and reads no count from a releaser, applies no
  `IOPOL_THROTTLE`, and no environment variable drives the cleanup.

Space lags. Until the cleanup frees an entry the store's container still holds its allocation, so free-space figures and
extent counts lag the commit by the entry's wait for its pass and the free's own duration, and an entry no gateway was
nudged for waits for the next listing. Nothing references an entry: no record, link, hold or mount names it, and nothing
mounts, forks or reads it.

Two cases nudge nothing. A store whose configuration names no gateway (a fixture store no test gave one) says so on
stderr once per process, and its entries wait in `.deleting` for a gateway's start. A directory store, the test
substrate, only renames: its release moves the payload into `<project>/sessions/.deleting/<name>` (a build volume into
`build/.deleting`), the verb deletes nothing and nudges nothing (said once per process), and a released payload stays in
`.deleting` until its test store goes, because a tree can be freed only with the directory host's holder census, which
runs in-process; `DirectoryExecutionHost::finish_build_releases` can finish build-volume trees, leaving one a process
still holds (16_build_volumes.md, "Garbage collection").

A project's final unbinding (`cowshed unadopt`, 02_workspaces.md, "Checkout layouts") frees nothing either. Its store
tree goes with it, so it moves each image its terminal storage holds, released images from `build/.deleting` and
`sessions/.deleting` among them, into `<store>/.deleting/<fresh id>.dmg` and nudges like any release, once the whole of
that storage is judged by the store inventory (02_workspaces.md, "Checkout layouts"). A cut the gateway is making moves
with its entry, which the cleanup holds open, and the next pass lists it under its new name; anything there cowshed does
not write refuses the unbinding before anything moves.

## Availability and offline behavior

Two distinct situations, not to be conflated:

- **Gateway absent** (daemon not running): there is no local process to serve anything — registry requests fail until it
  starts. `cowshed doctor` exits 5 with the kickstart command in the `next:` hint. Builds that need no new packages
  still work: the shared bun cache covers locked, previously-installed dependencies.
- **Gateway up, upstream offline**: mirror cache hits are served without upstream — anything previously seen installs on
  a plane. Misses fail fast with a `cowshed:` note distinguishing "offline" from "denied" so agents don't request grants
  to fix a network outage.

## Audit events

One audit event per decision, written as **Arrow segments** under `/private/cowshed/store/telemetry/` (schema, flush
policy, and durability window in 13_telemetry.md) — on the store volume, denied to every sandbox (04_sandbox.md),
because this is the authoritative egress record. There is no separate audit file and no separate gateway log file: audit
events and gateway operational events are rows in the same telemetry store, distinguished by `kind`.

Read it with `cowshed audit` (06_cli.md) — human tables by default, `--json`/`--ndjson` to pipe. The same events,
rendered:

```
$ cowshed audit --ws raven --ndjson | head -5
{"ts":"2026-07-11T12:34:56.789Z","ws":"raven","port":40960,"rev":7,"kind":"npm","name":"react","status":200,"bytes":31245,"cache":"hit","traceId":"4bf92f…"}
{"ts":"…","ws":"raven","port":40960,"rev":7,"kind":"intercept","host":"api.example.com","method":"POST","path":"/v1/run","status":200,"bytes":8123,"traceId":"4bf92f…"}
{"ts":"…","ws":"raven","port":40960,"rev":7,"kind":"opaque","host":"pinned.example.com:443","status":200,"bytes":51200}
{"ts":"…","ws":"raven","port":40960,"rev":7,"kind":"connect","host":"api.example.net:443","status":"denied"}
{"ts":"…","ws":"raven","port":40960,"rev":7,"kind":"repo-mirror","url":"https://github.com/tinylibs/tinybench","status":200,"bytes":184201}
{"ts":"…","ws":"raven","port":40960,"rev":7,"kind":"sim","verb":"openurl","target":"booted","status":"ok","traceId":"4bf92f…"}
```

Intercepted requests carry request-granular fields (`method`, `path`); an `--opaque` tunnel is host-only by
construction. `traceId`/`spanId` columns tie each event to the trace that caused it (13_telemetry.md). Every denial
names the grant that would permit it — the audit store doubles as the debugging tool for "why can't my agent reach X".

## Tradeoffs

**Per-workspace CA interception.** A workspace-scoped CA limits a signing-key compromise to one workspace and lives with
the gateway, which already mediates upstream credentials. The explicit costs are per-tool trust-anchor wiring, opaque
fallback for pinned clients, and gateway visibility into intercepted plaintext. A single machine-wide CA trusted inside
every workspace is rejected: one key whose compromise silently breaks all transport security, shared by every workspace.
A MITM broker that substitutes placeholder tokens at that shared boundary is the same design and is rejected for the
same reason.

**Registry mirrors retained.** Protocol-aware mirrors provide digest validation, fleet-wide deduplication, bounded cache
storage, and offline reads that generic interception cannot.

**Git data-plane protocol rejected.** Host-granularity egress cannot constrain repository mutation. Coordinator-only,
project-scoped mirror fetches make the no-push boundary structural.

**Platform-specific data-plane identity.** macOS uses a port block because it lacks per-process network namespaces;
Linux uses a private netns, one per-incarnation Unix socket, and its namespace-local compatibility connector, allocating
no port block. A host-shared listener or token-only identity is rejected because endpoint isolation, not a bearer
secret, must select the workspace.
