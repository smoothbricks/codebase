//! Nx's state inside a build volume: who holds its task database open, its daemon, and the
//! run summary stock Nx writes after every run (16_build_volumes.md, "The adoption needs the
//! target's Nx database closed", Land steps 4 to 7).
//!
//! Who holds a file, a tree or a volume is read from the platform's process table (`linux.rs`:
//! procfs; `macos.rs`: libproc), selected here and nowhere else: each lists the live pids and a
//! pid's lineage, names a pid's executable, and answers the descriptor, inode, tree and volume
//! censuses over the processes a census asks about.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use serde::Deserialize;

use super::BuildVolumeState;
use crate::api::dto::UnattributedRun;

/// Where Nx keeps its daemon's record inside `workspace-data` (pinned Nx 24.1.1,
/// `daemon/tmp-dir.js`). It names one checkout's process and socket, so it never travels.
pub const DAEMON_DIRECTORY: &str = "d";
const DAEMON_RECORD: &str = "server-process.json";
/// Prefix and extension of Nx's native file-hash archive (`nx_files_v2.nxt` in 24.0.x,
/// `nx_files_v3.nxt` in 24.1.1) inside `workspace-data` (`native/workspace/files_archive.rs`).
/// An archive belongs to the checkout whose walk produced it, so it never travels to another.
pub const FILE_ARCHIVE_PREFIX: &str = "nx_files";
pub const FILE_ARCHIVE_EXTENSION: &str = ".nxt";
/// The run summary Nx's `StoreRunInformationLifeCycle` writes into its cache directory after
/// every `run`/`run-many` (pinned Nx 24.1.1, `tasks-runner/life-cycles/store-run-information-life-cycle.js`).
pub const RUN_SUMMARY: &str = "run.json";
/// How long a stopped daemon gets to exit after `SIGTERM`, as `nx daemon --stop` sends it.
pub(crate) const DAEMON_EXIT_GRACE: Duration = Duration::from_secs(10);

use cowshed_os::process::Holder;
use procinfo::DescriptorName;

use crate::census::{CensusScope, Listed};

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(target_os = "macos")]
use macos as platform;

use platform::{all_pids, daemon_is_sandboxed, descriptor_holders, executable, lineage_of};
pub(crate) use platform::{census_pids, inode_holders};
pub use platform::{tree_holds, volume_holders};

/// Whether a Linux process's observed sandbox signals place it inside cowshed's sandbox: either
/// its user or network namespace differs from this controller's (`sandbox/linux/launcher.rs`
/// unshares both), or it runs in a job cgroup (`runtime/job_cgroup.rs`). Any unread or exited
/// signal (`None`) fails closed as sandboxed.
#[cfg(any(target_os = "linux", test))]
fn linux_process_is_sandboxed(
    own_user_ns: &std::ffi::OsStr,
    own_net_ns: &std::ffi::OsStr,
    process_user_ns: Option<&std::ffi::OsStr>,
    process_net_ns: Option<&std::ffi::OsStr>,
    in_job_cgroup: Option<bool>,
) -> bool {
    match (process_user_ns, process_net_ns, in_job_cgroup) {
        (Some(user_ns), Some(net_ns), Some(in_cgroup)) => {
            user_ns != own_user_ns || net_ns != own_net_ns || in_cgroup
        }
        _ => true,
    }
}

/// Processes, each as `pid <n> (<argv>)`, joined by `; `.
pub struct Holders<'a>(pub &'a [Holder]);

impl std::fmt::Display for Holders<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, holder) in self.0.iter().enumerate() {
            if index > 0 {
                formatter.write_str("; ")?;
            }
            write!(formatter, "{holder}")?;
        }
        Ok(())
    }
}

/// What a process holds inside a tree: the first hold the census found, cheapest first. A
/// process can hold a tree several ways at once; one is proof enough that it holds it, and
/// naming one keeps the census to one look per process.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Hold {
    /// Its working directory is in the tree.
    WorkingDirectory(PathBuf),
    /// Its root directory (`chroot`) is in the tree.
    RootDirectory(PathBuf),
    /// It runs an executable from the tree.
    Executable(PathBuf),
    /// It has a file of the tree open. Event-only opens (`O_EVTONLY`) hold nothing.
    OpenFile(PathBuf),
    /// It maps a file of the tree (procfs `maps`; Darwin's census reads no mappings).
    MappedFile(PathBuf),
}

impl Hold {
    pub fn path(&self) -> &Path {
        match self {
            Self::WorkingDirectory(path)
            | Self::RootDirectory(path)
            | Self::Executable(path)
            | Self::OpenFile(path)
            | Self::MappedFile(path) => path,
        }
    }
}

impl std::fmt::Display for Hold {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WorkingDirectory(path) => {
                write!(formatter, "working directory {}", path.display())
            }
            Self::RootDirectory(path) => write!(formatter, "root directory {}", path.display()),
            Self::Executable(path) => write!(formatter, "executable {}", path.display()),
            Self::OpenFile(path) => write!(formatter, "open file {}", path.display()),
            Self::MappedFile(path) => write!(formatter, "mapped file {}", path.display()),
        }
    }
}

/// A process holding a tree, with the hold that shows it: `pid <n> (<argv>), <hold>`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TreeHold {
    pub holder: Holder,
    pub hold: Hold,
}

impl std::fmt::Display for TreeHold {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}, {}", self.holder, self.hold)
    }
}

/// Every process holding anything inside the directory tree at `root` ([`tree_holds`]),
/// without what it holds.
pub fn tree_holders(census: &CensusScope, root: &Path) -> io::Result<Vec<Holder>> {
    Ok(tree_holds(census, root)?
        .into_iter()
        .map(|held| held.holder)
        .collect())
}
/// Every Nx task database in the volume rooted at `volume`: each `*.db` file directly in a
/// `workspace-data` directory the volume holds.
pub fn task_databases(volume: &Path, state: &BuildVolumeState) -> io::Result<Vec<PathBuf>> {
    let mut databases = Vec::new();
    for data in state.nx_workspace_data() {
        databases.extend(task_databases_in(&volume.join(data))?);
    }
    Ok(databases)
}

/// Delete every daemon record in the volume: a record names another checkout's process and
/// socket (rule "One Nx state per checkout").
pub fn discard_daemon_records(volume: &Path, state: &BuildVolumeState) -> io::Result<()> {
    for data in state.nx_workspace_data() {
        match fs::remove_dir_all(volume.join(data).join(DAEMON_DIRECTORY)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Delete every Nx native file-hash archive (`nx_files*.nxt`) in the volume: on Unix Nx caches
/// each file's hash beside its whole-second mtime (without size or nanoseconds), so an archive
/// built against one checkout's tree must never travel to another (rule "One Nx state per
/// checkout"). Leaves `nx_files.lock`, task databases and other `workspace-data` files intact.
pub fn discard_file_archives(volume: &Path, state: &BuildVolumeState) -> io::Result<()> {
    for data in state.nx_workspace_data() {
        let directory = volume.join(data);
        let entries = match fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if !name.starts_with(FILE_ARCHIVE_PREFIX) || !name.ends_with(FILE_ARCHIVE_EXTENSION) {
                continue;
            }
            match fs::remove_file(entry.path()) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok(())
}

/// Copy into the volume rooted at `into` the record of each live daemon the volume rooted at
/// `from` names, when that daemon runs outside every sandbox, for a checkout whose build link
/// moves from `from` to `into` with no task database of `from` open ([`held`], under
/// [`hold_opens`]). Nx's daemon exits once the record no longer names it (stock Nx 24.0.3 checks
/// every 20 ms, `daemon/server/server.js`; the pinned patch on the record's watch event, on each
/// request and on a 5 s poll, `daemon/server/restart-checks.js`), so a daemon the move left without
/// its record dies under its clients, and a client that writes to it then fails
/// (`write EPIPE`). A host daemon with no task database open resolves every other path of its
/// state through the link when it opens it, as its clients do, so it serves the checkout on
/// `into` as it did on `from`. A sandboxed daemon (a workspace keeper's) is left to exit: its
/// grant names `from` alone, and its keeper starts the next one with a grant naming `into`.
pub fn hand_over_daemon_records(
    from: &Path,
    state: &BuildVolumeState,
    into: &Path,
) -> io::Result<()> {
    for data in state.nx_workspace_data() {
        let record = from.join(data).join(DAEMON_DIRECTORY).join(DAEMON_RECORD);
        let Some(live) = crate::runtime::nx_daemon::live_record(&record) else {
            continue;
        };
        if daemon_is_sandboxed(live.pid)? {
            continue;
        }
        let directory = into.join(data).join(DAEMON_DIRECTORY);
        fs::create_dir_all(&directory)?;
        fs::write(directory.join(DAEMON_RECORD), &live.bytes)?;
    }
    Ok(())
}

/// Why a volume's Nx state could not be closed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Busy {
    /// Processes other than the daemon hold a task database open.
    Held {
        database: PathBuf,
        holders: Vec<Holder>,
    },
    /// The daemon did not exit within its hang guard after `SIGTERM`.
    DaemonStayed { daemon: Holder },
}

impl std::fmt::Display for Busy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held { database, holders } => {
                write!(formatter, "{} is open in ", database.display())?;
                for (index, holder) in holders.iter().enumerate() {
                    if index > 0 {
                        formatter.write_str(", ")?;
                    }
                    write!(formatter, "{holder}")?;
                }
                Ok(())
            }
            Self::DaemonStayed { daemon } => write!(
                formatter,
                "the Nx daemon {daemon} did not exit within {}s of SIGTERM",
                DAEMON_EXIT_GRACE.as_secs()
            ),
        }
    }
}

/// Close the Nx state of the volume rooted at `volume`: when no process but the checkout's live
/// daemon holds a task database open, stop that daemon as stock `nx daemon --stop` does
/// (`SIGTERM` to the pid its record names, `daemon/client/client.js` `stop`), wait for its exit,
/// and ask once more. Any holder then is [`Busy`]; nothing is stopped except a daemon already
/// asked to.
pub fn close(
    census: &CensusScope,
    volume: &Path,
    state: &BuildVolumeState,
) -> io::Result<Result<(), Busy>> {
    for data in state.nx_workspace_data() {
        if let Err(busy) = close_workspace_data(census, &volume.join(data))? {
            return Ok(Err(busy));
        }
    }
    Ok(Ok(()))
}

/// [`close`] for one `workspace-data` directory, wherever it lives: in a build volume, or in a
/// checkout that links none. A directory that does not exist holds nothing.
pub fn close_workspace_data(census: &CensusScope, data: &Path) -> io::Result<Result<(), Busy>> {
    let daemon = live_daemon(data);
    let databases = task_databases_in(data)?;
    if let Some(busy) = first_held(census, &databases, daemon)? {
        return Ok(Err(busy));
    }
    if let Some(pid) = daemon
        && let Err(busy) = stop_live_daemon(pid)?
    {
        return Ok(Err(busy));
    }
    Ok(first_held(census, &databases, None)?.map_or(Ok(()), Err))
}

/// Stop the live daemon the `workspace-data` directory `data` records, as stock `nx daemon
/// --stop` does, and wait for its exit; `None` when none is live. It asks nothing of any other
/// process, so it reads no process table: an idle shed's keeper stops its daemon this way once
/// the supervisor's ledger has held no job and no session for the idle interval (04_sandbox.md,
/// "The Nx daemon stays on").
pub fn stop_recorded_daemon(data: &Path) -> io::Result<Result<Option<i32>, Busy>> {
    let Some(pid) = live_daemon(data) else {
        return Ok(Ok(None));
    };
    Ok(stop_live_daemon(pid)?.map(|()| Some(pid)))
}

/// `SIGTERM` the live daemon `pid` and wait for its exit ([`stop_daemon`]); one that outlives
/// its grace is [`Busy::DaemonStayed`].
fn stop_live_daemon(pid: i32) -> io::Result<Result<(), Busy>> {
    if stop_daemon(pid)? {
        return Ok(Ok(()));
    }
    Ok(Err(Busy::DaemonStayed {
        daemon: Holder {
            pid,
            command: command_line(pid),
        },
    }))
}

/// The first of `databases` that a process other than `daemon` holds open, with its holders:
/// one descriptor census for all of them ([`descriptor_holders`]).
fn first_held(
    census: &CensusScope,
    databases: &[PathBuf],
    daemon: Option<i32>,
) -> io::Result<Option<Busy>> {
    Ok(databases
        .iter()
        .zip(descriptor_holders(census, databases)?)
        .find_map(|(database, holders)| {
            let holders: Vec<Holder> = holders
                .into_iter()
                .filter(|holder| Some(holder.pid) != daemon)
                .collect();
            (!holders.is_empty()).then(|| Busy::Held {
                database: database.clone(),
                holders,
            })
        }))
}

/// Whether any process holds one `workspace-data` directory's task databases open. This never
/// reads a daemon record, connects to its socket or signals a process.
pub(crate) fn held_workspace_data(
    census: &CensusScope,
    data: &Path,
) -> io::Result<Result<(), Busy>> {
    Ok(first_held(census, &task_databases_in(data)?, None)?.map_or(Ok(()), Err))
}

/// Whether any process holds one of the volume's task databases open, without stopping
/// anything: the second look [`close`] takes, for a caller that has to know nothing opened one
/// since.
pub fn held(
    census: &CensusScope,
    volume: &Path,
    state: &BuildVolumeState,
) -> io::Result<Result<(), Busy>> {
    for data in state.nx_workspace_data() {
        if let Err(busy) = held_workspace_data(census, &volume.join(data))? {
            return Ok(Err(busy));
        }
    }
    Ok(Ok(()))
}

/// Nx's open locks on a volume's task databases, held by this process until dropped. Stock Nx
/// opens a task database only while it holds that database's open lock: the database's path
/// with the `lock` extension, locked exclusively (`flock`) before the database is opened and let
/// go once it is (pinned Nx 24.0.6, `native/db/mod.rs` `connect_to_nx_db`,
/// `native/db/initialize.rs` `create_lock_file`). So while these are held no Nx process opens
/// one of the databases: an opener waits on the lock, then opens the database by its path, so
/// through whatever the checkout's build link names once they are let go. Fenced (`fork_lock`):
/// Nx gets them back when this is dropped, whatever this process is spawning.
#[must_use]
pub struct Opens {
    _locks: Vec<cowshed_os::fork_lock::Fenced<fs::File>>,
}

/// A task database an Nx process is opening: the processes that have its open lock open, the
/// one holding it and any waiting on it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Opening {
    pub database: PathBuf,
    pub holders: Vec<Holder>,
}

/// Take, without waiting, the open lock of each task database the volume rooted at `volume`
/// holds and of each one `next` holds at the same place, which an Nx process opening through
/// the checkout's link would create in `volume` while the link still names it. For mounted
/// capture, `next` is `volume` and the returned guards stay alive through publication.
/// Answers the held locks, or the first database an Nx process is opening right now, after
/// letting go of the rest. While the locks are held, a final [`held`] check distinguishes
/// existing database holders from openers waiting until these guards are dropped.
pub fn hold_opens(
    census: &CensusScope,
    volume: &Path,
    state: &BuildVolumeState,
    next: &Path,
) -> io::Result<Result<Opens, Opening>> {
    let mut locks = Vec::new();
    for data in state.nx_workspace_data() {
        let mut names = std::collections::BTreeSet::new();
        for root in [volume, next] {
            names.extend(
                task_databases_in(&root.join(data))?
                    .into_iter()
                    .filter_map(|database| database.file_name().map(ToOwned::to_owned)),
            );
        }
        if names.is_empty() {
            continue;
        }
        let directory = volume.join(data);
        fs::create_dir_all(&directory)?;
        for name in names {
            let database = directory.join(name);
            let lock = database.with_extension("lock");
            let file = fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&lock)
                .map(cowshed_os::fork_lock::Fenced::new)?;
            match file.try_lock() {
                Ok(()) => locks.push(file),
                Err(fs::TryLockError::WouldBlock) => {
                    drop(file);
                    drop(locks);
                    return Ok(Err(Opening {
                        database,
                        holders: holders(census, &lock)?,
                    }));
                }
                Err(fs::TryLockError::Error(error)) => return Err(error),
            }
        }
    }
    Ok(Ok(Opens { _locks: locks }))
}

/// SQLite's write lock on each task database of a volume, held by this process until dropped
/// (16_build_volumes.md, "Fork" step 3). While it is held no row commits: every Nx writer waits
/// on it and retries (pinned Nx 24.0.6, `native/db/connection.rs`
/// `retry_db_operation_when_busy`), and readers keep reading. Nx commits a cache row only after
/// writing that entry's outputs and deletes a row before its outputs (`native/cache/cache.rs`
/// `put`, `ensure_cache_size_within_limit`), so a volume synced and cloned under these locks
/// holds every committed row with complete outputs and no row without them. Dropping it closes
/// each connection, which rolls its empty transaction back.
#[must_use]
pub struct Writes {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    _transactions: Vec<super::sqlite::Connection>,
}

/// A task database whose write lock another connection still held when the wait for it ended,
/// with the processes that have the database open.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriteBusy {
    pub database: PathBuf,
    pub bound: Duration,
    pub holders: Vec<Holder>,
}

impl std::fmt::Display for WriteBusy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} stayed write-locked for {} ms",
            self.database.display(),
            self.bound.as_millis()
        )?;
        for (index, holder) in self.holders.iter().enumerate() {
            let separator = if index == 0 { "; open in " } else { ", " };
            write!(formatter, "{separator}{holder}")?;
        }
        Ok(())
    }
}

/// Take [`Writes`] on every task database of the volume rooted at `volume`, waiting up to
/// `bound` for each as SQLite's busy timeout allows. A volume without Nx state opens nothing.
/// One still locked at its bound is [`WriteBusy`], after letting go of the rest.
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub fn hold_writes(
    census: &CensusScope,
    volume: &Path,
    state: &BuildVolumeState,
    bound: Duration,
) -> io::Result<Result<Writes, WriteBusy>> {
    let mut transactions = Vec::new();
    for data in state.nx_workspace_data() {
        for database in task_databases_in(&volume.join(data))? {
            let connection = super::sqlite::Connection::open(&database)?;
            connection.busy_timeout(bound)?;
            if !connection.begin_immediate()? {
                drop(connection);
                drop(transactions);
                return Ok(Err(WriteBusy {
                    holders: holders(census, &database)?,
                    database,
                    bound,
                }));
            }
            transactions.push(connection);
        }
    }
    Ok(Ok(Writes {
        _transactions: transactions,
    }))
}

/// [`hold_writes`] where cowshed links no SQLite: build volumes live on APFS or ZFS
/// (16_build_volumes.md, "Substrate"), so only unsupported hosts reach this, and a task database
/// there refuses rather than being cloned unguarded.
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn hold_writes(
    _census: &CensusScope,
    volume: &Path,
    state: &BuildVolumeState,
    _bound: Duration,
) -> io::Result<Result<Writes, WriteBusy>> {
    unlinked_sqlite(volume, state)?;
    Ok(Ok(Writes {}))
}

/// Fork step 4 (16_build_volumes.md): delete Nx's running-task rows from each task database of a
/// fork's own volume. Each names a process of the checkout the volume was cloned from, which stock
/// Nx takes as running the fork's task when its pid, command and working directory still match,
/// all the source's (pinned Nx 24.0.6, `native/tasks/running_tasks_service.rs`
/// `is_task_running`), and then shares that process instead of starting the fork's own
/// continuous task (`tasks-runner/task-orchestrator.js`). A database without those tables, an
/// empty one, holds none.
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub fn forget_running_tasks(volume: &Path, state: &BuildVolumeState) -> io::Result<()> {
    for data in state.nx_workspace_data() {
        for database in task_databases_in(&volume.join(data))? {
            let connection = super::sqlite::Connection::open(&database)?;
            let mut tables = Vec::new();
            {
                let mut rows = connection.prepare(
                    "SELECT name FROM sqlite_master WHERE type = 'table' \
                     AND name IN ('running_tasks', 'running_task_readiness')",
                )?;
                while rows.step()? {
                    tables.push(rows.text(0));
                }
            }
            for table in tables {
                connection.execute(&format!("DELETE FROM {table}"), &[])?;
            }
        }
    }
    Ok(())
}

/// [`forget_running_tasks`] where cowshed links no SQLite ([`hold_writes`]).
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn forget_running_tasks(volume: &Path, state: &BuildVolumeState) -> io::Result<()> {
    unlinked_sqlite(volume, state)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn unlinked_sqlite(volume: &Path, state: &BuildVolumeState) -> io::Result<()> {
    for data in state.nx_workspace_data() {
        if let Some(database) = task_databases_in(&volume.join(data))?.into_iter().next() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "{} is an Nx task database, and cowshed links SQLite on macOS and Linux only",
                    database.display()
                ),
            ));
        }
    }
    Ok(())
}

fn task_databases_in(data: &Path) -> io::Result<Vec<PathBuf>> {
    let mut databases = Vec::new();
    let entries = match fs::read_dir(data) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(databases),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "db") && path.is_file() {
            databases.push(path);
        }
    }
    databases.sort();
    Ok(databases)
}

/// The pid of the daemon `workspace-data`'s record names, when that daemon is live, from the one
/// read of the record that verified it: its process runs and its socket accepts a connection.
pub(crate) fn live_daemon(data: &Path) -> Option<i32> {
    crate::runtime::nx_daemon::live_pid(&data.join(DAEMON_DIRECTORY).join(DAEMON_RECORD))
}

/// `SIGTERM` `pid` and wait for its exit on the kernel's exit event, then end the plugin workers
/// it forked, held from before the signal while they were still its children
/// ([`crate::runtime::daemon_watch`]): `true` once it has exited, `false` when it outlived
/// [`DAEMON_EXIT_GRACE`], which guards only against a hang. The daemon's own termination handler
/// removes its socket and record. A worker that could not be ended is said on stderr, and the mount
/// census names it while it holds the checkout.
fn stop_daemon(pid: i32) -> io::Result<bool> {
    let Some(daemon) = crate::runtime::job_groups::process_record(pid)? else {
        return Ok(true);
    };
    let Some(watch) = crate::runtime::daemon_watch::DaemonWatch::of(daemon.life())? else {
        return Ok(true);
    };
    // A daemon gone since the watch takes no signal, and its exit already waits on the watch.
    watch.terminate()?;
    match watch.await_exit(DAEMON_EXIT_GRACE)? {
        Ok(orphans) => {
            for said in orphans.end(DAEMON_EXIT_GRACE) {
                cowshed_os::eprintln!("cowshed: {said}");
            }
            Ok(true)
        }
        Err(_running) => Ok(false),
    }
}

/// Process-table walks this process has begun: every listing of all pids a holder census starts
/// from ([`census_pids`]). Never on an interval and never in a supervisor's actor
/// (02_workspaces.md, "Holders cowshed does not run"), but for the one exception that section
/// admits: a land-turn head naming who has its outside lock open, once per 90 s report
/// (`land_turn::take`). Tests read the count through [`process_table_walks`].
static PROCESS_TABLE_WALKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many process-table walks this process has begun ([`PROCESS_TABLE_WALKS`]).
pub fn process_table_walks() -> u64 {
    PROCESS_TABLE_WALKS.load(std::sync::atomic::Ordering::Relaxed)
}

fn walk_begins() {
    PROCESS_TABLE_WALKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// Every process with a descriptor open on the file at `path` ([`descriptor_holders`]). A missing
/// file has none.
pub fn holders(census: &CensusScope, path: &Path) -> io::Result<Vec<Holder>> {
    Ok(descriptor_holders(census, &[path.to_owned()])?
        .into_iter()
        .flatten()
        .collect())
}

/// One process holding a kernel object a census asked about ([`object_holders`]): the process,
/// the kernel's identity of its life ([`crate::runtime::job_groups::life_of`]), and each of its
/// descriptors on one of the objects, in descriptor order, with the caller's key for that object.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectHold<K> {
    pub holder: Holder,
    pub life: u64,
    pub descriptors: Vec<(i32, K)>,
}

/// What a census of descriptor holders found ([`object_holders`]).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectCensus<K> {
    /// Every process it read that holds one of the objects, in pid listing order.
    pub holds: Vec<ObjectHold<K>>,
    /// The processes whose descriptors were not read: those the kernel withheld from this user
    /// (another user's, unless the census runs as root) and, on Darwin, those a cowshed lifecycle
    /// operation runs in, which the census never asks. Any of them may hold an object, so they are
    /// counted, never reported as holding none.
    pub uninspected: u32,
}

/// Every process with a descriptor on one of `objects`, each named as
/// [`procinfo::descriptor_name`] names it (lsof's `d` or `i`), with the caller's key
/// for it. One pass over the processes `census` asks ([`census_pids`]), reading only the names the
/// objects need ([`NameKinds`]). A process found holding one is confirmed: its life is read, its
/// descriptors read again, then its life again, so the descriptors reported are that life's and
/// never a later process's given the pid. A process that exits during the census holds nothing;
/// one whose descriptors or life the kernel withholds is counted in `uninspected`, and so, on
/// Darwin, is one a cowshed lifecycle operation of the census's store runs in, whose descriptors
/// are never read: a fork's first mount of its new image holds that vnode for minutes
/// ([`inode_holders`]).
pub fn object_holders<K: Copy>(
    census: &CensusScope,
    objects: &[(DescriptorName, K)],
) -> io::Result<ObjectCensus<K>> {
    use crate::runtime::job_groups::life_of;
    use procinfo::{NameKinds, Unread, descriptor_names};

    let kinds = NameKinds {
        devices: objects
            .iter()
            .any(|(name, _)| matches!(name, DescriptorName::Device(_))),
        inodes: objects
            .iter()
            .any(|(name, _)| matches!(name, DescriptorName::Inode(_))),
    };
    let on_objects = |pid| -> io::Result<Result<Vec<(i32, K)>, Unread>> {
        Ok(descriptor_names(pid, kinds)?.map(|named| {
            named
                .into_iter()
                .filter_map(|(descriptor, name)| {
                    objects
                        .iter()
                        .find(|(object, _)| *object == name)
                        .map(|(_, key)| (descriptor, *key))
                })
                .collect()
        }))
    };
    let life = |pid| -> io::Result<Result<Option<u64>, Unread>> {
        match life_of(pid) {
            Ok(life) => Ok(Ok(life)),
            Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
                Ok(Err(Unread::Withheld))
            }
            Err(error) => Err(io::Error::new(
                error.kind(),
                format!("the life of process {pid} cannot be read: {error}"),
            )),
        }
    };
    let mut holds = Vec::new();
    let mut uninspected = 0_usize;
    let mut unread = |unread: Unread| uninspected += usize::from(unread == Unread::Withheld);
    let asked = census_pids(census)?;
    for pid in asked.pids {
        match on_objects(pid)? {
            Ok(held) if held.is_empty() => continue,
            Ok(_) => {}
            Err(why) => {
                unread(why);
                continue;
            }
        }
        let before = match life(pid)? {
            Ok(Some(before)) => before,
            Ok(None) => continue,
            Err(why) => {
                unread(why);
                continue;
            }
        };
        let descriptors = match on_objects(pid)? {
            Ok(descriptors) => descriptors,
            Err(why) => {
                unread(why);
                continue;
            }
        };
        match life(pid)? {
            Ok(after) if after == Some(before) && !descriptors.is_empty() => {}
            Ok(_) => continue,
            Err(why) => {
                unread(why);
                continue;
            }
        }
        holds.push(ObjectHold {
            holder: Holder {
                pid,
                command: command_line(pid),
            },
            life: before,
            descriptors,
        });
    }
    Ok(ObjectCensus {
        holds,
        uninspected: u32::try_from(uninspected + asked.passed_over).map_err(io::Error::other)?,
    })
}

/// Every live pid ([`all_pids`]), each with its lineage when `census`'s reach needs it
/// ([`lineage_of`]).
fn listed(census: &CensusScope) -> io::Result<Vec<Listed>> {
    let lineage = census.reach().needs_lineage();
    Ok(all_pids()?
        .into_iter()
        .map(|pid| Listed {
            pid,
            lineage: if lineage { lineage_of(pid) } else { None },
        })
        .collect())
}

/// `pid`'s argument vector joined by spaces, or its executable path, or a placeholder naming that
/// neither could be read.
fn command_line(pid: libc::pid_t) -> String {
    if let Ok(arguments) = procinfo::process_arguments(pid)
        && !arguments.argv.is_empty()
    {
        return arguments
            .argv
            .iter()
            .map(|argument| String::from_utf8_lossy(argument))
            .collect::<Vec<_>>()
            .join(" ");
    }
    executable(pid).map_or_else(
        || "command unreadable".to_owned(),
        |path| path.display().to_string(),
    )
}

/// The line in which an Nx daemon reports that it stopped because its watcher probe did not come
/// back, or `None` when `report` holds no such stop. `report` is what a command printed (the
/// carried patch's daemon tells it "The Nx daemon stopped: <reason>. This command continues without
/// it.") or the daemon's own log (its stdout, or `d/daemon.log` for a daemon a client started:
/// "Server stopped because: ..."). A daemon whose probe is lost stops this way, and under host load
/// fseventsd fails to post events, a probe among them (specs/cowshed/16_build_volumes.md, "A daemon
/// answers from the files as they are"): a test that uses a real daemon accepts exactly this stop
/// where it needs the daemon's answer.
#[cfg(test)]
pub(crate) fn daemon_stopped_for_watcher(report: &str) -> Option<&str> {
    report.lines().find(|line| {
        line.contains("watcher stream stopped")
            && (line.contains("This command continues without it.")
                || line.contains("Server stopped because:"))
    })
}

/// Take the opened file's lock once the kernel grants it, with no deadline of its own: a wait
/// that never returns is ended by the test runner's no-progress bound (08_testing.md, "Every
/// test target ... is bounded by progress alone"). First it says on stderr what the wait is for
/// and every process with a descriptor on the inode, by pid, command and descriptors, so the
/// run that bound ends names the process that kept the lock. A census that cannot be read is
/// said as such, and the wait is still taken.
#[cfg(test)]
pub(crate) fn hold_announced(
    census: &CensusScope,
    opened: crate::held_lock::Opened,
    awaited: &str,
) -> io::Result<crate::held_lock::HeldLock> {
    let inode = opened.inode();
    let own = std::process::id();
    let holders = match inode_holders(census, (inode.dev.get(), inode.ino.get())) {
        Ok(holders) => holders
            .iter()
            .map(|(holder, descriptors)| {
                let waiter = if u32::try_from(holder.pid).is_ok_and(|pid| pid == own) {
                    " (this waiter)"
                } else {
                    ""
                };
                format!("{holder} on descriptors {descriptors:?}{waiter}")
            })
            .collect::<Vec<_>>()
            .join("; "),
        Err(error) => format!("unread: {error}"),
    };
    cowshed_os::eprintln!(
        "waiting for {awaited} to let go of {} (inode {inode}); its holders now: [{holders}]",
        opened.path().display()
    );
    opened.hold()
}

/// The last Nx run recorded in a cache directory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Run {
    /// `nx <arguments>`, as Nx records its own command line.
    pub command: String,
    pub tasks: Vec<RunTask>,
}

/// One task of a run, as Nx's run summary records it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RunTask {
    pub task_id: String,
    pub project: String,
    pub target: String,
    pub hash: String,
    pub cache: CacheStatus,
    pub code: i32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CacheStatus {
    LocalHit,
    RemoteHit,
    Miss,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunSummaryWire {
    run: RunWire,
    tasks: Vec<RunTaskWire>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunWire {
    command: String,
    start_time: String,
    end_time: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunTaskWire {
    task_id: String,
    target: String,
    project_name: String,
    hash: String,
    cache_status: String,
    status: i32,
}

/// Whether the run summary in `cache` is the one `check` wrote.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Attribution {
    Ours(Run),
    Unattributed(UnattributedRun),
}

/// Attribute the run summary in `cache` to `check`, spawned at `spawned` and exited at `exited`
/// (16_build_volumes.md, Land step 7 source capture). Stock Nx writes it once, at the end of a run, and
/// a check's Nx writes it before the check exits, so the summary is the check's when Nx's own
/// `run.startTime` is not before the spawn, its `run.endTime` is not after the exit, its command
/// is one the check spells, and it has a task for every target that command names. A run that
/// ended inside the window before the check's own was overwritten by it; any other summary is
/// [`Attribution::Unattributed`] with the reason, never counted.
pub fn attribute(
    cache: &Path,
    check: &str,
    spawned: SystemTime,
    exited: SystemTime,
) -> Attribution {
    let path = cache.join(RUN_SUMMARY);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Attribution::Unattributed(UnattributedRun::NoSummary);
        }
        Err(error) => return unreadable(format!("{}: {error}", path.display())),
    };
    let summary: RunSummaryWire = match serde_json::from_slice(&bytes) {
        Ok(summary) => summary,
        Err(error) => return unreadable(format!("{}: {error}", path.display())),
    };
    let (Some(run_started), Some(run_ended)) = (
        parse_utc_millis(&summary.run.start_time),
        parse_utc_millis(&summary.run.end_time),
    ) else {
        return unreadable(format!(
            "{} records unreadable times {:?}..{:?}",
            path.display(),
            summary.run.start_time,
            summary.run.end_time
        ));
    };
    // Nx stamps milliseconds; the window is widened to the millisecond it truncates to.
    let millis = |at: SystemTime| {
        at.duration_since(SystemTime::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis())
            .unwrap_or(0)
    };
    if run_started < millis(spawned) {
        return Attribution::Unattributed(UnattributedRun::BeganBeforeCheck {
            start: summary.run.start_time,
        });
    }
    if run_ended > millis(exited) + 1 || run_ended < run_started {
        return Attribution::Unattributed(UnattributedRun::EndedAfterCheck {
            end: summary.run.end_time,
        });
    }
    let Some(named) = spelled_by(check, &summary.run.command) else {
        return Attribution::Unattributed(UnattributedRun::ForeignCommand {
            command: summary.run.command,
        });
    };
    let mut tasks = Vec::with_capacity(summary.tasks.len());
    for task in summary.tasks {
        let cache = match task.cache_status.as_str() {
            "local-cache-hit" => CacheStatus::LocalHit,
            "remote-cache-hit" => CacheStatus::RemoteHit,
            "cache-miss" => CacheStatus::Miss,
            other => {
                return unreadable(format!(
                    "{} records unknown cache status {other:?}",
                    path.display()
                ));
            }
        };
        tasks.push(RunTask {
            task_id: task.task_id,
            project: task.project_name,
            target: task.target,
            hash: task.hash,
            cache,
            code: task.status,
        });
    }
    let uncovered: Vec<String> = named
        .into_iter()
        .filter(|target| !tasks.iter().any(|task| task.target == *target))
        .collect();
    if !uncovered.is_empty() {
        return Attribution::Unattributed(UnattributedRun::Uncovered { targets: uncovered });
    }
    Attribution::Ours(Run {
        command: summary.run.command,
        tasks,
    })
}

fn unreadable(error: String) -> Attribution {
    Attribution::Unattributed(UnattributedRun::Unreadable { error })
}

/// The targets `command` (as Nx records it: the stem of its script, then its arguments joined by
/// spaces) names, when `check` spells that command: the script's stem as a word of the check,
/// followed by exactly those arguments and then the end of a shell command. `None` when the
/// check does not spell it.
pub(crate) fn spelled_by(check: &str, command: &str) -> Option<Vec<String>> {
    const SEPARATORS: [&str; 6] = [";", "&&", "||", "|", ")", "&"];
    let mut recorded = command.split_whitespace();
    let script = recorded.next()?;
    let arguments: Vec<&str> = recorded.collect();
    let mut words: Vec<&str> = Vec::new();
    for word in check.split_whitespace() {
        let word = word.trim_matches(|c| c == '\'' || c == '"');
        match word.strip_suffix(';') {
            Some(word) => words.extend([word, ";"]),
            None => words.push(word),
        }
    }
    let stem = |word: &str| {
        let name = word.rsplit('/').next().unwrap_or(word);
        name.strip_suffix(".js").unwrap_or(name).to_owned()
    };
    let end = arguments.len() + 1;
    let spelled = (0..words.len()).any(|at| {
        stem(words[at]) == script
            && words.get(at + 1..at + end) == Some(arguments.as_slice())
            && words
                .get(at + end)
                .is_none_or(|next| SEPARATORS.contains(next))
    });
    if !spelled {
        return None;
    }
    let mut targets = Vec::new();
    let mut naming = false;
    for argument in &arguments {
        if let Some(value) = ["--targets=", "--target=", "-t="]
            .iter()
            .find_map(|flag| argument.strip_prefix(flag))
        {
            targets.extend(
                value
                    .split(',')
                    .filter(|t| !t.is_empty())
                    .map(str::to_owned),
            );
            naming = false;
        } else if matches!(*argument, "-t" | "--targets" | "--target") {
            naming = true;
        } else if argument.starts_with('-') {
            naming = false;
        } else if naming {
            targets.extend(
                argument
                    .split(',')
                    .filter(|t| !t.is_empty())
                    .map(str::to_owned),
            );
        }
    }
    Some(targets)
}

/// What `nx show target inputs <task> --json` prints (pinned Nx 24.0.6,
/// `command-line/show/show-target/inputs.js` `renderInputs`): the task's project and target and
/// the raw hash inputs of its plan, by category. Its `printJson` (show-target/utils.js) leaves out
/// every empty list, so a category the task has nothing in is absent, not `[]`: a task with no
/// runtime input prints no `runtime`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TaskInputsWire {
    project: String,
    target: String,
    #[serde(default)]
    external: Vec<String>,
    #[serde(default)]
    runtime: Vec<String>,
    #[serde(default)]
    environment: Vec<String>,
    #[serde(default)]
    files: Vec<String>,
    #[serde(default)]
    dep_outputs: Vec<String>,
}

/// The hash inputs of `task` (`project:target` or `project:target:configuration`) by Nx's own
/// category names, from what `nx show target inputs <task> --json` printed. Anything but that
/// exact shape, for that task, is an error naming what was read: a custom hasher's warning
/// object, an unknown category, another task. A category Nx left out as empty is empty.
pub fn task_inputs(
    task: &str,
    stdout: &[u8],
) -> Result<std::collections::BTreeMap<String, Vec<String>>, String> {
    let wire: TaskInputsWire = serde_json::from_slice(stdout).map_err(|error| {
        format!(
            "nx show target inputs {task} printed no hash inputs ({error}): {}",
            String::from_utf8_lossy(&stdout[..stdout.len().min(512)])
        )
    })?;
    let named = format!("{}:{}", wire.project, wire.target);
    if task != named && !task.starts_with(&format!("{named}:")) {
        return Err(format!(
            "nx show target inputs {task} described {named} instead"
        ));
    }
    Ok([
        ("external", wire.external),
        ("runtime", wire.runtime),
        ("environment", wire.environment),
        ("files", wire.files),
        ("depOutputs", wire.dep_outputs),
    ]
    .into_iter()
    .map(|(category, entries)| (category.to_owned(), entries))
    .collect())
}

/// A successful check's attributed Nx run, kept only for this land's bounded restoration.
#[derive(serde::Serialize)]
pub struct CheckedRun {
    pub check: String,
    pub cache: PathBuf,
    pub command: String,
    pub tasks: std::collections::BTreeMap<String, String>,
}

/// The cache-only helper never executes a task, including on a missing or uncacheable result.
pub const RESTORE_OUTPUTS_SCRIPT: &str = include_str!("restore_outputs.js");

/// Enumerate every declared output file, including targets the landing check did not select.
pub const SOURCE_PATHS_SCRIPT: &str = include_str!("source_paths.js");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoredOutputs {
    pub hits: u64,
    pub misses: Vec<OutputMiss>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputMiss {
    pub task: String,
    pub hash: String,
    pub reason: String,
}

/// A land's publish (05_gateway.md "`/nx/v1/cache/{hash}`"): `<runtime> - <root> <JSON hashes>` with
/// this on stdin, run as a job of the landing workspace, stores each named task result of that
/// checkout's Nx cache to the project's store (`nx_publish.js` says how).
pub fn publish_script() -> bytes::Bytes {
    static SCRIPT: std::sync::LazyLock<bytes::Bytes> =
        std::sync::LazyLock::new(|| super::cache_adapter::script(include_str!("nx_publish.js")));
    SCRIPT.clone()
}

/// What one publish stored, found already stored, and skipped: a task Nx does not cache, or one
/// whose result failed, has no entry to share.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Published {
    pub published: u64,
    pub existing: u64,
    pub skipped: u64,
}

impl std::fmt::Display for Published {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} stored, {} already stored, {} not cacheable",
            self.published, self.existing, self.skipped
        )
    }
}

/// The count [`publish_script`] printed; anything else is an error naming what was read.
pub fn published(stdout: &[u8]) -> Result<Published, String> {
    serde_json::from_slice(stdout).map_err(|error| {
        format!(
            "the publish printed no count ({error}): {}",
            String::from_utf8_lossy(stdout)
        )
    })
}

/// Milliseconds since the epoch of `YYYY-MM-DDTHH:MM:SS.mmmZ`, as JavaScript's
/// `Date.prototype.toISOString` writes it.
fn parse_utc_millis(value: &str) -> Option<u128> {
    let bytes = value.as_bytes();
    if bytes.len() != 24
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || bytes[19] != b'.'
        || bytes[23] != b'Z'
    {
        return None;
    }
    let number = |range: std::ops::Range<usize>| value.get(range)?.parse::<u64>().ok();
    let days = crate::storage::days_from_civil(number(0..4)?, number(5..7)?, number(8..10)?)?;
    let (hour, minute, second, millis) = (
        number(11..13)?,
        number(14..16)?,
        number(17..19)?,
        number(20..23)?,
    );
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let seconds = days * 86_400 + hour * 3_600 + minute * 60 + second;
    Some(u128::from(seconds) * 1_000 + u128::from(millis))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::BuildStatePath;
    use cowshed_os::fork_lock::Spawn as _;
    use cowshed_os::test_backstop::ChildBackstop as _;
    use cowshed_os::test_backstop::UnixStreamBackstop as _;

    #[cfg(target_os = "linux")]
    mod linux;
    #[cfg(target_os = "macos")]
    mod macos;
    #[cfg(target_os = "linux")]
    use linux as platform;
    #[cfg(target_os = "macos")]
    use macos as platform;

    use platform::Events;

    /// What an [`Events`] queue reports: a watched file's write, extend or attribute change, or
    /// a watched process's exit.
    #[derive(Debug, PartialEq, Eq)]
    enum Event {
        File,
        Exit,
    }

    pub(super) fn scratch(label: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "cowshed-build-nx-{label}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        fs::create_dir_all(&root).unwrap();
        root
    }

    fn state() -> BuildVolumeState {
        BuildVolumeState {
            paths: vec![
                BuildStatePath::new(".nx/cache", "nx/cache").unwrap(),
                BuildStatePath::new(".nx/workspace-data", "nx/workspace-data").unwrap(),
            ],
            fingerprint: None,
            mbx: None,
            mbx_targets: None,
        }
    }

    fn summary(command: &str, start: &str, end: &str) -> String {
        format!(
            r#"{{"run":{{"command":"{command}","startTime":"{start}","endTime":"{end}","inner":false}},
               "tasks":[
                 {{"taskId":"a:build","target":"build","projectName":"a","hash":"1","startTime":"x","endTime":"y","params":"","cacheStatus":"local-cache-hit","status":0}},
                 {{"taskId":"b:test","target":"test","projectName":"b","hash":"2","startTime":"x","endTime":"y","params":"","cacheStatus":"cache-miss","status":0}}]}}"#
        )
    }

    fn at(millis: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_millis(millis)
    }

    /// The check's own summary is attributed to it; every summary a foreign run planted in the
    /// target's cache is unattributed with its reason and counts nothing.
    #[test]
    fn only_the_checks_own_run_summary_is_attributed_to_it() {
        let root = scratch("run");
        let check = "bun nx run-many -t build test --outputStyle=static-failures-only";
        let ours = "nx run-many -t build test --outputStyle=static-failures-only";
        // 2026-10-03T16:19:43.794Z .. 16:19:44.292Z
        let (spawned, exited) = (at(1_791_044_383_794), at(1_791_044_384_292));
        let plant = |command: &str, start: &str, end: &str| {
            fs::write(root.join(RUN_SUMMARY), summary(command, start, end)).unwrap();
            attribute(&root, check, spawned, exited)
        };
        assert_eq!(
            attribute(&root, check, spawned, exited),
            Attribution::Unattributed(UnattributedRun::NoSummary)
        );
        let Attribution::Ours(run) =
            plant(ours, "2026-10-03T16:19:43.794Z", "2026-10-03T16:19:44.292Z")
        else {
            panic!("the check's own summary is its own");
        };
        assert_eq!(run.command, ours);
        assert_eq!(
            run.tasks.iter().map(|task| task.cache).collect::<Vec<_>>(),
            [CacheStatus::LocalHit, CacheStatus::Miss]
        );
        assert_eq!(run.tasks[1].task_id, "b:test");
        // A foreign run of the same command that began before the check wrote last: the check
        // ran no Nx here, or its summary was overwritten.
        assert_eq!(
            plant(ours, "2026-10-03T16:19:43.793Z", "2026-10-03T16:19:44.000Z"),
            Attribution::Unattributed(UnattributedRun::BeganBeforeCheck {
                start: "2026-10-03T16:19:43.793Z".to_owned()
            })
        );
        // One that began inside the check and ended after it.
        assert_eq!(
            plant(ours, "2026-10-03T16:19:43.900Z", "2026-10-03T16:19:44.294Z"),
            Attribution::Unattributed(UnattributedRun::EndedAfterCheck {
                end: "2026-10-03T16:19:44.294Z".to_owned()
            })
        );
        // A different command wholly inside the check.
        assert_eq!(
            plant(
                "nx run-many -t lint",
                "2026-10-03T16:19:43.900Z",
                "2026-10-03T16:19:44.000Z"
            ),
            Attribution::Unattributed(UnattributedRun::ForeignCommand {
                command: "nx run-many -t lint".to_owned()
            })
        );
        // The check's command, but the summary has no task of a target it names.
        let wider = "nx run-many -t build lint";
        fs::write(
            root.join(RUN_SUMMARY),
            summary(
                wider,
                "2026-10-03T16:19:43.900Z",
                "2026-10-03T16:19:44.000Z",
            ),
        )
        .unwrap();
        assert_eq!(
            attribute(&root, "nx run-many -t build lint", spawned, exited),
            Attribution::Unattributed(UnattributedRun::Uncovered {
                targets: vec!["lint".to_owned()]
            })
        );
        assert!(matches!(
            plant(ours, "yesterday", "today"),
            Attribution::Unattributed(UnattributedRun::Unreadable { .. })
        ));
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_check_spells_the_command_nx_records_and_names_its_targets() {
        let targets = |check, command| spelled_by(check, command);
        assert_eq!(
            targets(
                "direnv exec . bun nx run-many -t lint test build -p 'a,b' && echo done",
                "nx run-many -t lint test build -p a,b"
            ),
            Some(vec!["lint".into(), "test".into(), "build".into()])
        );
        assert_eq!(
            targets(
                "node node_modules/nx/bin/nx.js run-many --targets=lint,test",
                "nx run-many --targets=lint,test"
            ),
            Some(vec!["lint".into(), "test".into()])
        );
        assert_eq!(
            targets("nx run a:build; cargo test", "nx run a:build"),
            Some(vec![])
        );
        assert_eq!(targets("nx run-many -t build", "nx run-many -t lint"), None);
        assert_eq!(
            targets("nx run-many -t build -p a", "nx run-many -t build"),
            None,
            "a run of fewer arguments than the check spells is another command"
        );
        assert_eq!(targets("cargo test", "nx run-many -t build"), None);
    }

    #[test]
    fn task_inputs_read_a_category_stock_nx_omits_as_empty() {
        // Nx 24.0.3's `nx show target inputs a:test --json` for a task whose only inputs are its
        // project's files: printJson drops the empty external, runtime, environment and depOutputs.
        let printed = br#"{
  "project": "a",
  "target": "test",
  "files": [
    "a/project.json",
    "a/src.txt"
  ]
}"#;
        let inputs = task_inputs("a:test", printed).unwrap();
        assert_eq!(inputs["files"], ["a/project.json", "a/src.txt"]);
        for category in ["external", "runtime", "environment", "depOutputs"] {
            assert_eq!(inputs[category], Vec::<String>::new(), "{category}");
        }
        assert_eq!(inputs.len(), 5);
    }

    #[test]
    fn task_inputs_read_only_stock_nxs_exact_shape_for_that_task() {
        let stock = br#"{"project":"a","target":"build","external":["npm:x"],"runtime":["node -v"],
            "environment":["HOME"],"files":["a/src/x.ts"],"depOutputs":["dist/b"]}"#;
        let inputs = task_inputs("a:build", stock).unwrap();
        assert_eq!(inputs["files"], ["a/src/x.ts"]);
        assert_eq!(inputs["depOutputs"], ["dist/b"]);
        assert_eq!(inputs.len(), 5);
        assert!(task_inputs("a:build:production", stock).is_ok());
        assert!(
            task_inputs("b:build", stock)
                .unwrap_err()
                .contains("described a:build")
        );
        let hasher =
            br#"{"project":"a","target":"build","warning":"This target uses a custom hasher."}"#;
        assert!(task_inputs("a:build", hasher).is_err());
        assert!(task_inputs("a:build", b"{}").is_err());
        let unknown = br#"{"project":"a","target":"build","external":[],"runtime":[],
            "environment":[],"files":[],"depOutputs":[],"extra":[]}"#;
        assert!(task_inputs("a:build", unknown).is_err());
        assert!(
            task_inputs(
                "a:build",
                br#"{"project":"a","target":"build","files":[{"x":1}]}"#
            )
            .is_err()
        );
    }

    #[test]
    fn daemon_records_are_discarded_and_databases_found() {
        let root = scratch("records");
        fs::create_dir_all(root.join("nx/workspace-data/d")).unwrap();
        fs::write(root.join("nx/workspace-data/d/server-process.json"), b"{}").unwrap();
        fs::write(root.join("nx/workspace-data/ABC-v3.db"), b"").unwrap();
        fs::write(root.join("nx/workspace-data/ABC-v3.db-wal"), b"").unwrap();
        assert_eq!(
            task_databases(&root, &state()).unwrap(),
            [root.join("nx/workspace-data/ABC-v3.db")]
        );
        discard_daemon_records(&root, &state()).unwrap();
        assert!(!root.join("nx/workspace-data/d").exists());
        discard_daemon_records(&root, &state()).unwrap();
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn file_archives_are_discarded_without_touching_locks_or_databases() {
        let root = scratch("file-archives");
        let data = root.join("nx/workspace-data");
        fs::create_dir_all(&data).unwrap();
        fs::write(data.join("nx_files_v2.nxt"), b"stale-archive-v2").unwrap();
        fs::write(data.join("nx_files_v3.nxt"), b"stale-archive-v3").unwrap();
        fs::write(data.join("nx_files.lock"), b"").unwrap();
        fs::write(data.join("ABC-v3.db"), b"db").unwrap();
        fs::write(data.join("other.nxt"), b"keep").unwrap();

        discard_file_archives(&root, &state()).unwrap();
        assert!(!data.join("nx_files_v2.nxt").exists());
        assert!(!data.join("nx_files_v3.nxt").exists());
        assert!(data.join("nx_files.lock").exists());
        assert!(data.join("ABC-v3.db").exists());
        assert!(data.join("other.nxt").exists());
        // Idempotent when archives or workspace-data are already absent.
        discard_file_archives(&root, &state()).unwrap();
        fs::remove_dir_all(&data).unwrap();
        discard_file_archives(&root, &state()).unwrap();
        fs::remove_dir_all(&root).unwrap();
    }

    /// Read a holder child's `ready`: it says so only after the descriptor it holds is
    /// open or the directory it works in is its own, so the census that follows reads a
    /// settled fact once. The child's exit closes the pipe, which the empty line names.
    pub(super) fn holder_ready(child: &mut std::process::Child) {
        use std::io::BufRead as _;
        let mut line = String::new();
        std::io::BufReader::new(child.stdout.as_mut().expect("piped stdout"))
            .read_line(&mut line)
            .unwrap();
        assert_eq!(line, "ready\n", "the holder child announced its readiness");
    }

    #[test]
    fn an_open_database_names_its_holder_and_a_closed_one_none() {
        let root = scratch("holders");
        fs::create_dir_all(root.join("nx/workspace-data")).unwrap();
        let database = root.join("nx/workspace-data/T-v3.db");
        fs::write(&database, b"").unwrap();
        assert_eq!(holders(&crate::census::this_test(), &database).unwrap(), []);
        assert_eq!(
            close(&crate::census::this_test(), &root, &state()).unwrap(),
            Ok(())
        );
        let mut child = std::process::Command::new("/bin/sh")
            .arg("-c")
            .arg("exec 3<\"$0\"; echo ready; read _")
            .arg(&database)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn_locked()
            .unwrap();
        let pid = child.id() as i32;
        holder_ready(&mut child);
        let held = holders(&crate::census::this_test(), &database).unwrap();
        assert_eq!(
            held.iter().map(|holder| holder.pid).collect::<Vec<_>>(),
            [pid]
        );
        assert!(held[0].command.contains("sh"), "{held:?}");
        match close(&crate::census::this_test(), &root, &state()).unwrap() {
            Err(Busy::Held { holders, .. }) => assert_eq!(holders[0].pid, pid),
            other => panic!("expected the open database to refuse: {other:?}"),
        }
        drop(child.stdin.take());
        child.wait_bounded().unwrap();
        assert_eq!(
            close(&crate::census::this_test(), &root, &state()).unwrap(),
            Ok(())
        );
        fs::remove_dir_all(&root).unwrap();
    }

    /// One census answers every database at once, each with its own holders: the shell holding
    /// the second database is named for it alone, and a database that vanished has none.
    #[test]
    fn one_census_names_each_databases_own_holders() {
        let root = scratch("census");
        let data = root.join("nx/workspace-data");
        fs::create_dir_all(&data).unwrap();
        let [idle, open, gone] = ["A-v3.db", "B-v3.db", "C-v3.db"].map(|name| data.join(name));
        for database in [&idle, &open] {
            fs::write(database, b"").unwrap();
        }
        let mut child = std::process::Command::new("/bin/sh")
            .arg("-c")
            .arg("exec 3<\"$0\"; echo ready; read _")
            .arg(&open)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn_locked()
            .unwrap();
        let pid = child.id() as i32;
        let databases = [idle.clone(), open.clone(), gone];
        holder_ready(&mut child);
        let held = descriptor_holders(&crate::census::this_test(), &databases).unwrap();
        let pids = |holders: &[Holder]| holders.iter().map(|holder| holder.pid).collect::<Vec<_>>();
        assert_eq!(
            held.iter().map(|holders| pids(holders)).collect::<Vec<_>>(),
            [vec![], vec![pid], vec![]]
        );
        match held_workspace_data(&crate::census::this_test(), &data).unwrap() {
            Err(Busy::Held { database, holders }) => {
                assert_eq!((database, pids(&holders)), (open, vec![pid]));
            }
            other => panic!("expected the open database to be named: {other:?}"),
        }
        drop(child.stdin.take());
        child.wait_bounded().unwrap();
        assert_eq!(
            held_workspace_data(&crate::census::this_test(), &data).unwrap(),
            Ok(())
        );
        fs::remove_dir_all(&root).unwrap();
    }

    /// A busy detach names what holds the volume. The holder a checkout most often has is a
    /// process whose working directory is in it -- an Nx daemon, a shell -- with no file open,
    /// which a per-file query never sees.
    #[test]
    fn a_process_whose_cwd_is_on_a_volume_is_one_of_its_holders() {
        let root = scratch("volume-holders");
        // Deeper than the queried path: only the volume, not the path itself, is in common.
        let nested = root.join("checkout/packages/tool");
        fs::create_dir_all(&nested).unwrap();
        let mut child = std::process::Command::new("/bin/sh")
            .arg("-c")
            .arg("echo ready; read _")
            .current_dir(&nested)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn_locked()
            .unwrap();
        let pid = child.id() as i32;
        holder_ready(&mut child);
        let held = volume_holders(&crate::census::this_test(), &root).unwrap();
        drop(child.stdin.take());
        child.wait_bounded().unwrap();
        let ours = held.iter().find(|holder| holder.pid == pid);
        assert!(
            ours.is_some_and(|holder| holder.command.contains("sh")),
            "pid {pid} (cwd {}) is not named among the {} holders of {}'s volume",
            nested.display(),
            held.len(),
            root.display()
        );
        fs::remove_dir_all(&root).unwrap();
    }

    /// A plain checkout's holders are the processes inside its tree, which `volume_holders`
    /// cannot name: a process working in a subdirectory of the tree, with no file open, is one of
    /// them; a process working in a sibling tree is not.
    #[test]
    fn a_process_working_inside_a_plain_tree_is_one_of_its_holders() {
        let root = scratch("tree-holders");
        let sub = root.join("checkout/sub");
        fs::create_dir_all(&sub).unwrap();
        let sibling = scratch("tree-holders-sibling");
        let mut child = std::process::Command::new("/bin/sh")
            .arg("-c")
            .arg("read _")
            .current_dir(&sub)
            .stdin(std::process::Stdio::piped())
            .spawn_locked()
            .unwrap();
        let pid = i32::try_from(child.id()).unwrap();
        // Asked while the child blocks reading the stdin this test holds; it is released before
        // anything is asserted.
        let inside = tree_holders(&crate::census::this_test(), &root).unwrap();
        let outside = tree_holders(&crate::census::this_test(), &sibling).unwrap();
        let missing = tree_holders(&crate::census::this_test(), &root.join("missing")).unwrap();
        drop(child.stdin.take());
        child.wait_bounded().unwrap();
        assert!(
            inside.iter().any(|holder| holder.pid == pid),
            "pid {pid} (cwd {}) is not among the {} holders of {}",
            sub.display(),
            inside.len(),
            root.display()
        );
        assert!(
            !outside.iter().any(|holder| holder.pid == pid),
            "pid {pid} is among the holders of the sibling tree {}",
            sibling.display()
        );
        assert!(
            missing.is_empty(),
            "a missing root has holders: {missing:?}"
        );
        fs::remove_dir_all(&root).unwrap();
        fs::remove_dir_all(&sibling).unwrap();
    }

    /// A checkout of the repository's own stock Nx, its daemon enabled, under a scratch root,
    /// whose teardown ends every process working in it, the daemon with the rest, whatever ends
    /// the test.
    struct StockNx {
        nx: PathBuf,
        checkout: PathBuf,
    }

    impl StockNx {
        fn new(root: &Path) -> Self {
            let package = repository()
                .join("node_modules/nx")
                .canonicalize()
                .expect("the repository's own Nx is installed");
            let checkout = root.to_path_buf();
            fixture_checkout(&checkout, &package, r#"{"useDaemonProcess":true}"#);
            Self {
                nx: package.join("dist/bin/nx.js"),
                checkout,
            }
        }

        /// `nx <args>` in the checkout as a host shell runs it: without the caller's `NX_*` or
        /// `CI`, so no setting of the shell running the test decides what Nx does.
        fn command(&self, args: &[&str]) -> std::process::Command {
            let mut command = std::process::Command::new("node");
            command.arg(&self.nx).args(args).current_dir(&self.checkout);
            without_caller_nx(&mut command);
            command
        }

        /// Run `nx daemon <verb>` in the checkout as [`Self::run`] does.
        fn daemon(&self, verb: &str) -> String {
            self.run(&["daemon", verb])
        }

        /// Run [`Self::command`]; it must exit 0. Answers what it printed.
        fn run(&self, args: &[&str]) -> String {
            let output = self
                .command(args)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn_locked()
                .and_then(std::process::Child::wait_with_output_bounded)
                .expect("node runs");
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(output.status.success(), "nx {args:?}: {text}");
            text
        }

        fn workspace_data(&self) -> PathBuf {
            self.checkout.join(".nx/workspace-data")
        }

        fn record(&self) -> PathBuf {
            self.workspace_data().join("d/server-process.json")
        }
    }

    /// The daemon a test's own Nx client may start in a checkout's `workspace-data`, stopped as
    /// stock `nx daemon --stop` stops it ([`stop_recorded_daemon`]) however the test ends. The
    /// client detaches the daemon, so where no scratch root's teardown ends it nothing else does.
    struct RecordedDaemon(PathBuf);

    impl Drop for RecordedDaemon {
        fn drop(&mut self) {
            let failure = match stop_recorded_daemon(&self.0) {
                Ok(Ok(_)) => return,
                Ok(Err(busy)) => format!("{busy:?}"),
                Err(error) => error.to_string(),
            };
            let said = format!(
                "stop the test's Nx daemon in {}: {failure}",
                self.0.display()
            );
            // A second panic while unwinding would abort the run; the failing test already fails.
            if std::thread::panicking() {
                cowshed_os::eprintln!("{said}");
            } else {
                panic!("{said}");
            }
        }
    }

    /// The checkout's Nx state reached through a build link, as cowshed lays it out
    /// (`.nx/workspace-data` -> `.cowshed/build/nx/workspace-data`), and two volumes the link
    /// can name: `from`, which it names, and `into`.
    struct Linked {
        from: PathBuf,
        into: PathBuf,
        state: BuildVolumeState,
    }

    impl Linked {
        fn new(root: &crate::scratch_directory::ScratchRoot, stock: &StockNx) -> Self {
            let [from, into] = ["from", "into"].map(|name| root.path().join("volumes").join(name));
            for volume in [&from, &into] {
                fs::create_dir_all(volume.join("nx/workspace-data")).unwrap();
            }
            // The volumes sit under the checkout only because the scratch root is the checkout.
            fs::write(stock.checkout.join(".nxignore"), "volumes\n").unwrap();
            fs::create_dir_all(stock.checkout.join(".cowshed")).unwrap();
            fs::create_dir_all(stock.checkout.join(".nx")).unwrap();
            std::os::unix::fs::symlink(
                "../.cowshed/build/nx/workspace-data",
                stock.checkout.join(".nx/workspace-data"),
            )
            .unwrap();
            super::super::link::point(&stock.checkout, &from).unwrap();
            Self {
                from,
                into,
                state: BuildVolumeState {
                    paths: vec![
                        BuildStatePath::new(".nx/workspace-data", "nx/workspace-data").unwrap(),
                    ],
                    fingerprint: None,
                    mbx: None,
                    mbx_targets: None,
                },
            }
        }
    }

    /// A process that opens the checkout's task database the way every Nx process does (the
    /// native `connectToNxDb` Nx's own clients and daemon call) and keeps it open until its
    /// stdin closes, after printing `open`. The connection stays referenced, as Nx keeps its
    /// own: a collected one closes the database.
    fn nx_opener(stock: &StockNx) -> std::process::Child {
        let native = stock
            .nx
            .parent()
            .and_then(Path::parent)
            .expect("nx.js sits in dist/bin")
            .join("src/native");
        std::process::Command::new("node")
            .arg("-e")
            .arg(
                "globalThis.db = require(process.argv[1]).connectToNxDb(process.argv[2]);\
                 process.stdout.write('open\\n'); process.stdin.resume();",
            )
            .arg(native)
            .arg(stock.checkout.join(".nx/workspace-data"))
            .current_dir(&stock.checkout)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn_locked()
            .expect("node runs")
    }

    /// Read the opener's `open`: it opened the task database.
    fn opened(opener: &mut std::process::Child) {
        use std::io::BufRead as _;
        let mut line = String::new();
        std::io::BufReader::new(opener.stdout.as_mut().expect("piped stdout"))
            .read_line(&mut line)
            .unwrap();
        assert_eq!(line, "open\n", "the opener opened the task database");
    }

    /// An Nx process that opens the task database while [`hold_opens`] holds its lock waits,
    /// and once the lock is let go opens the database the checkout's link names then: never the
    /// one the link named when it started opening. Without the lock it opened `from`'s and kept
    /// it after the link moved, while every later process (its next daemon included) opened
    /// `into`'s.
    #[test]
    fn an_nx_opener_waits_out_held_opens_and_opens_the_database_the_moved_link_names() {
        let root = crate::scratch_directory::ScratchRoot::new("nx-opens").expect("scratch root");
        let stock = StockNx::new(root.path());
        let linked = Linked::new(&root, &stock);
        // Each volume holds the task database a first Nx process made there.
        for volume in [&linked.into, &linked.from] {
            super::super::link::point(&stock.checkout, volume).unwrap();
            let mut first = nx_opener(&stock);
            opened(&mut first);
            drop(first.stdin.take());
            first.wait_bounded().unwrap();
        }
        let [database]: [PathBuf; 1] = task_databases_in(&linked.from.join("nx/workspace-data"))
            .unwrap()
            .try_into()
            .expect("one task database");
        let name = database.file_name().unwrap().to_owned();
        let moved = linked.into.join("nx/workspace-data").join(&name);
        let lock = database.with_extension("lock");
        // Nx makes the lock with `File::create`, truncating it: a byte in it tells the opening.
        fs::write(&lock, b"x").unwrap();

        let mut events = Events::new();
        events.file(&lock);
        let opens = hold_opens(
            &crate::census::this_test(),
            &linked.from,
            &linked.state,
            &linked.into,
        )
        .unwrap()
        .expect("no Nx process is opening");
        let mut opener = nx_opener(&stock);
        events.exit(opener.id());
        assert_eq!(
            events.next(),
            Event::File,
            "the opener reached `from`'s lock before it could exit"
        );
        super::super::link::point(&stock.checkout, &linked.into).unwrap();
        drop(opens);
        opened(&mut opener);

        let pid = opener.id() as i32;
        let on_moved = holders(&crate::census::this_test(), &moved).unwrap();
        let on_previous = holders(&crate::census::this_test(), &database).unwrap();
        assert!(
            on_moved.iter().any(|holder| holder.pid == pid)
                && !on_previous.iter().any(|holder| holder.pid == pid),
            "opener {pid} holds the database the link names now ({}: {on_moved:?}), never the one \
             it named when the opening began ({}: {on_previous:?})",
            moved.display(),
            database.display()
        );
        drop(opener.stdin.take());
        opener.wait_bounded().unwrap();
    }

    /// A taken open lock is an Nx process opening its database: [`hold_opens`] answers that
    /// database and the process, and holds nothing.
    #[test]
    fn hold_opens_names_an_nx_process_that_is_opening() {
        let root = scratch("opening");
        let data = root.join("nx/workspace-data");
        fs::create_dir_all(&data).unwrap();
        let database = data.join("T-v3.db");
        fs::write(&database, b"").unwrap();
        let lock = database.with_extension("lock");
        fs::write(&lock, b"").unwrap();
        let next = scratch("opening-next");
        let state = BuildVolumeState {
            paths: vec![BuildStatePath::new(".nx/workspace-data", "nx/workspace-data").unwrap()],
            fingerprint: None,
            mbx: None,
            mbx_targets: None,
        };
        // The host's lock program takes the lock as Nx does (`flock`), then runs its command.
        let mut opening = crate::lock_program::holding(&lock)
            .args(["/bin/sh", "-c", "echo held; read _"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn_locked()
            .unwrap();
        {
            use std::io::BufRead as _;
            let mut line = String::new();
            std::io::BufReader::new(opening.stdout.as_mut().unwrap())
                .read_line(&mut line)
                .unwrap();
            assert_eq!(line, "held\n");
        }
        let pid = opening.id() as i32;
        match hold_opens(&crate::census::this_test(), &root, &state, &next).unwrap() {
            Err(Opening {
                database: named,
                holders,
            }) => {
                assert_eq!(named, database);
                assert!(
                    holders.iter().any(|holder| holder.pid == pid
                        && holder.command.starts_with(crate::lock_program::NAME)),
                    "{holders:?}"
                );
            }
            Ok(_) => panic!("a taken open lock is an opening"),
        }
        drop(opening.stdin.take());
        opening.wait_bounded().unwrap();
        drop(
            hold_opens(&crate::census::this_test(), &root, &state, &next)
                .unwrap()
                .expect("nothing is opening"),
        );
        fs::remove_dir_all(&root).unwrap();
        fs::remove_dir_all(&next).unwrap();
    }

    /// A host daemon whose record is handed over keeps serving the checkout after its build
    /// link moves, and a client finds it there. The same move without the record ends the
    /// daemon by its own check that the record names it.
    #[test]
    fn a_host_daemon_whose_record_is_handed_over_serves_on_across_the_move() {
        let root =
            crate::scratch_directory::ScratchRoot::new("nx-hand-over").expect("scratch root");
        let stock = StockNx::new(root.path());
        let linked = Linked::new(&root, &stock);
        stock.daemon("--start");
        let daemon = crate::runtime::nx_daemon::live_pid(&stock.record()).expect("a live daemon");
        assert!(!daemon_is_sandboxed(daemon).unwrap());

        hand_over_daemon_records(&linked.from, &linked.state, &linked.into).unwrap();
        super::super::link::point(&stock.checkout, &linked.into).unwrap();
        let status = stock.run(&["daemon"]);
        assert!(status.contains("currently running"), "{status}");
        assert_eq!(
            crate::runtime::nx_daemon::live_pid(&stock.record()),
            Some(daemon),
            "the daemon serves on through the moved link: {status}"
        );

        // Back to `from`, its record gone as a land leaves the landing volume's: the daemon
        // finds no record naming it and exits.
        discard_daemon_records(&linked.from, &linked.state).unwrap();
        let events = Events::new();
        events.exit(daemon as u32);
        super::super::link::point(&stock.checkout, &linked.from).unwrap();
        assert_eq!(events.next(), Event::Exit);
        assert!(!procinfo::running(daemon).unwrap());
    }

    /// A Linux process counts as sandboxed when its user or network namespace differs from the
    /// controller's or it runs in a job cgroup, and fails closed when any reading is missing.
    #[test]
    fn linux_sandbox_classification_distinguishes_host_daemons_from_cowshed_sandboxes() {
        use std::ffi::OsStr;

        let own_user = OsStr::new("user:[4026531837]");
        let own_net = OsStr::new("net:[4026531840]");
        let other_user = OsStr::new("user:[4026532200]");
        let other_net = OsStr::new("net:[4026532201]");

        for (label, user, net, cgroup, expected) in [
            (
                "host daemon shares namespaces and sits in no job cgroup",
                Some(own_user),
                Some(own_net),
                Some(false),
                false,
            ),
            (
                "different user namespace is sandboxed",
                Some(other_user),
                Some(own_net),
                Some(false),
                true,
            ),
            (
                "different network namespace is sandboxed",
                Some(own_user),
                Some(other_net),
                Some(false),
                true,
            ),
            (
                "job cgroup is sandboxed even in the same namespaces",
                Some(own_user),
                Some(own_net),
                Some(true),
                true,
            ),
            (
                "unreadable user namespace fails closed",
                None,
                Some(own_net),
                Some(false),
                true,
            ),
            (
                "unreadable network namespace fails closed",
                Some(own_user),
                None,
                Some(false),
                true,
            ),
            (
                "exited process with unreadable cgroup fails closed",
                Some(own_user),
                Some(own_net),
                None,
                true,
            ),
        ] {
            assert_eq!(
                linux_process_is_sandboxed(own_user, own_net, user, net, cgroup),
                expected,
                "{label}"
            );
        }
    }

    /// Land 5.3's output enumeration (16_build_volumes.md): a root whose package graph resolves no
    /// `@smoothbricks/nx-plugin` answers `null`, no policy naming its outputs, and a plugin that is
    /// there but cannot answer — its policy module missing — is a failure, never read as absent.
    #[test]
    fn source_paths_answer_null_only_for_a_root_without_the_plugin() {
        let root =
            crate::scratch_directory::ScratchRoot::new("nx-source-paths").expect("scratch root");
        let stock = StockNx::new(root.path());
        let enumerate = || enumerate_source_paths("node", &stock.checkout);

        let absent = enumerate();
        assert!(
            absent.status.success(),
            "{}",
            String::from_utf8_lossy(&absent.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&absent.stdout), "null\n");

        let plugin = stock.checkout.join("node_modules/@smoothbricks/nx-plugin");
        fs::create_dir_all(&plugin).unwrap();
        fs::write(
            plugin.join("package.json"),
            r#"{"name":"@smoothbricks/nx-plugin","exports":{"./package.json":"./package.json","./build-state-output-policy":"./missing.js"}}"#,
        )
        .unwrap();
        let broken = enumerate();
        assert!(!broken.status.success(), "a broken plugin read as absent");
        assert!(broken.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&broken.stderr).contains("missing.js"),
            "{}",
            String::from_utf8_lossy(&broken.stderr)
        );
    }

    //#region smoo/cowshed!n/land-helper-runtime
    /// Land 5.3's output enumeration (16_build_volumes.md) runs under the runtime the landing
    /// workspace's jobs reach: Node, or Bun in a shell-less Bun workspace. Both answer the same
    /// bytes on stdout, even when the plugin logs to the console as it answers: Bun's console
    /// writes to the descriptor, not through `process.stdout.write`.
    #[test]
    fn source_paths_answer_the_same_bytes_under_node_and_bun() {
        let root = crate::scratch_directory::ScratchRoot::new("nx-source-paths-runtimes")
            .expect("scratch root");
        let stock = StockNx::new(root.path());
        let plugin = stock.checkout.join("node_modules/@smoothbricks/nx-plugin");
        fs::create_dir_all(&plugin).unwrap();
        fs::write(
            plugin.join("package.json"),
            r#"{"name":"@smoothbricks/nx-plugin","exports":{"./package.json":"./package.json","./build-state-output-policy":"./policy.mjs"}}"#,
        )
        .unwrap();
        fs::write(
            plugin.join("policy.mjs"),
            "export function existingOutputFiles() {\n  console.log('the policy logs');\n  console.info('and informs');\n  console.debug('and debugs');\n  return ['dist/a.txt', 'b/out.json'];\n}\n",
        )
        .unwrap();

        let answers = ["node", "bun"].map(|runtime| {
            let output = enumerate_source_paths(runtime, &stock.checkout);
            assert!(
                output.status.success(),
                "{runtime}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            output.stdout
        });
        assert_eq!(
            String::from_utf8_lossy(&answers[0]),
            "[\"dist/a.txt\",\"b/out.json\"]\n"
        );
        assert_eq!(
            String::from_utf8_lossy(&answers[1]),
            String::from_utf8_lossy(&answers[0]),
            "Bun answers the bytes Node does"
        );
    }
    //#endregion smoo/cowshed!n/land-helper-runtime

    /// The source-path helper as the land runs it: `<runtime> -` with the program on stdin, in its
    /// own process (no daemon), without the caller's `NX_*` or `CI`.
    #[test]
    fn source_paths_reuses_fresh_cached_project_graph_and_falls_back_when_stale() {
        let root = crate::scratch_directory::ScratchRoot::new("nx-source-paths-cached")
            .expect("scratch root");
        let stock = StockNx::new(root.path());
        let plugin = stock.checkout.join("node_modules/@smoothbricks/nx-plugin");
        fs::create_dir_all(&plugin).unwrap();
        fs::write(
            plugin.join("package.json"),
            r#"{"name":"@smoothbricks/nx-plugin","exports":{"./package.json":"./package.json","./build-state-output-policy":"./policy.mjs"}}"#,
        )
        .unwrap();
        // Echo the node names from the received graph so we can prove whether the cached graph or
        // createProjectGraphAsync supplied the graph.
        fs::write(
            plugin.join("policy.mjs"),
            "export function existingOutputFiles(graph) {\n  return Object.keys(graph.nodes ?? {}).sort();\n}\n",
        )
        .unwrap();

        let workspace_data = stock.checkout.join(".nx/workspace-data");
        fs::create_dir_all(&workspace_data).unwrap();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        fs::write(
            workspace_data.join("project-graph.json"),
            format!(
                r#"{{"nodes":{{"cached-sentinel":{{}}}},"dependencies":{{}},"errors":[],"computedAt":{now_ms}}}"#
            ),
        )
        .unwrap();

        // 1. Fresh cache (min_ms <= mtime and computedAt) -> reuses project-graph.json directly.
        let fresh = enumerate_source_paths_with_min_ms(
            "node",
            &stock.checkout,
            Some(now_ms.saturating_sub(5_000)),
        );
        assert!(
            fresh.status.success(),
            "{}",
            String::from_utf8_lossy(&fresh.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&fresh.stdout),
            "[\"cached-sentinel\"]\n"
        );

        // 2. Stale cache (min_ms in the future) -> ignores cache and falls back to live graph.
        let stale =
            enumerate_source_paths_with_min_ms("node", &stock.checkout, Some(now_ms + 60_000));
        assert!(
            stale.status.success(),
            "{}",
            String::from_utf8_lossy(&stale.stderr)
        );
        assert_ne!(
            String::from_utf8_lossy(&stale.stdout),
            "[\"cached-sentinel\"]\n"
        );

        // 3. Cached graph with errors -> ignores cache and falls back to live graph.
        fs::write(
            workspace_data.join("project-graph.json"),
            format!(
                r#"{{"nodes":{{"cached-sentinel":{{}}}},"dependencies":{{}},"errors":["broken"],"computedAt":{now_ms}}}"#
            ),
        )
        .unwrap();
        let errored = enumerate_source_paths_with_min_ms(
            "node",
            &stock.checkout,
            Some(now_ms.saturating_sub(5_000)),
        );
        assert!(
            errored.status.success(),
            "{}",
            String::from_utf8_lossy(&errored.stderr)
        );
        assert_ne!(
            String::from_utf8_lossy(&errored.stdout),
            "[\"cached-sentinel\"]\n"
        );
    }

    fn enumerate_source_paths(runtime: &str, checkout: &Path) -> std::process::Output {
        enumerate_source_paths_with_min_ms(runtime, checkout, None)
    }

    fn enumerate_source_paths_with_min_ms(
        runtime: &str,
        checkout: &Path,
        min_ms: Option<u128>,
    ) -> std::process::Output {
        use std::io::Write as _;

        let mut helper = std::process::Command::new(runtime);
        let mut args = vec![
            "-".to_owned(),
            checkout.to_str().expect("a UTF-8 checkout").to_owned(),
        ];
        if let Some(ms) = min_ms {
            args.push(ms.to_string());
        }
        helper
            .args(&args)
            .current_dir(checkout)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        without_caller_nx(&mut helper);
        helper.env("NX_DAEMON", "false");
        let mut child = helper.spawn_locked().expect("the runtime runs");
        child
            .stdin
            .take()
            .expect("piped stdin")
            .write_all(SOURCE_PATHS_SCRIPT.as_bytes())
            .unwrap();
        child.wait_with_output_bounded().expect("the helper ends")
    }

    /// The repository this test binary was built from. Read at run time: `env!` would compile
    /// this checkout's path into the test binary, and a test binary built in one checkout must
    /// not reach another's files.
    fn repository() -> PathBuf {
        PathBuf::from(
            std::env::var_os("CARGO_MANIFEST_DIR")
                .expect("cargo and nextest export CARGO_MANIFEST_DIR to the test process"),
        )
        .join("../../../../..")
    }

    /// A fixture checkout at `checkout` of the installed Nx package `nx`, configured by `nx_json`.
    fn fixture_checkout(checkout: &Path, nx: &Path, nx_json: &str) {
        fs::write(
            checkout.join("package.json"),
            r#"{"name":"fixture","private":true}"#,
        )
        .unwrap();
        fs::write(checkout.join("nx.json"), nx_json).unwrap();
        fs::create_dir_all(checkout.join("node_modules")).unwrap();
        std::os::unix::fs::symlink(nx, checkout.join("node_modules/nx")).unwrap();
    }

    /// `command` without the caller's `NX_*` or `CI`, so no setting of the shell running the test
    /// decides what Nx does.
    fn without_caller_nx(command: &mut std::process::Command) {
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("NX_") || key == "CI" {
                command.env_remove(key);
            }
        }
    }

    /// `node` in `checkout` without the caller's `NX_*` or `CI`: no daemon, no Nx Cloud, plugins
    /// loaded in process, and Nx's cache and task database in the checkout (`.nx/`).
    fn checkout_node(checkout: &Path) -> std::process::Command {
        let mut node = std::process::Command::new("node");
        node.current_dir(checkout)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        without_caller_nx(&mut node);
        node.env("NX_DAEMON", "false")
            .env("NX_NO_CLOUD", "true")
            .env("NX_TUI", "false")
            .env("NX_ISOLATE_PLUGINS", "false")
            .env("NX_CACHE_DIRECTORY", checkout.join(".nx/cache"))
            .env(
                "NX_WORKSPACE_DATA_DIRECTORY",
                checkout.join(".nx/workspace-data"),
            );
        node
    }

    /// Run `node` with `stdin` as its whole input; what it exited with and printed.
    fn node_output(mut node: std::process::Command, stdin: &[u8]) -> std::process::Output {
        use std::io::Write as _;
        let mut child = node.spawn_locked().expect("node runs");
        child
            .stdin
            .take()
            .expect("piped stdin")
            .write_all(stdin)
            .unwrap();
        child.wait_with_output_bounded().expect("node ends")
    }

    /// Land step 7 (16_build_volumes.md) under the Nx `version` the repository installs at
    /// `installed`: `nx run a:build` caches `a:build` and the `a:prep` it depends on, their
    /// outputs are removed, and the helper restores both from the checkout's own cache, the
    /// dependency first.
    fn restore_outputs_restores_a_dependency_under(version: &str, installed: &str) {
        const PROJECT: &str = r#"{"name":"a","targets":{
            "prep":{"executor":"nx:run-commands","cache":true,"inputs":["{projectRoot}/src.txt"],"outputs":["{projectRoot}/prep.txt"],"options":{"command":"node -e \"require('fs').writeFileSync('a/prep.txt','prep')\""}},
            "build":{"executor":"nx:run-commands","cache":true,"dependsOn":["prep"],"inputs":["{projectRoot}/src.txt"],"outputs":["{projectRoot}/build.txt"],"options":{"command":"node -e \"require('fs').writeFileSync('a/build.txt','build')\""}}}}"#;
        let nx = repository()
            .join(installed)
            .canonicalize()
            .expect("the repository installs this Nx");
        let manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(nx.join("package.json")).unwrap()).unwrap();
        assert_eq!(manifest["version"], version, "{}", nx.display());
        let root = crate::temp_root::TempRoot::new_in(
            &std::env::temp_dir().canonicalize().unwrap(),
            "restore-outputs",
        );
        let checkout = root.to_path_buf();
        fixture_checkout(
            &checkout,
            &nx,
            r#"{"cacheDirectory":".nx/cache","maxCacheSize":"1GB"}"#,
        );
        fs::create_dir_all(checkout.join("a")).unwrap();
        fs::write(checkout.join("a/src.txt"), "source\n").unwrap();
        fs::write(checkout.join("a/project.json"), PROJECT).unwrap();

        let mut run = checkout_node(&checkout);
        run.arg(nx.join("dist/bin/nx.js")).args(["run", "a:build"]);
        let ran = node_output(run, b"");
        assert!(
            ran.status.success(),
            "nx run a:build: {}{}",
            String::from_utf8_lossy(&ran.stdout),
            String::from_utf8_lossy(&ran.stderr)
        );
        let summary: serde_json::Value = serde_json::from_slice(
            &fs::read(checkout.join(".nx/cache").join(RUN_SUMMARY)).unwrap(),
        )
        .unwrap();
        let tasks: std::collections::BTreeMap<String, String> = summary["tasks"]
            .as_array()
            .expect("the run summary lists its tasks")
            .iter()
            .map(|task| {
                (
                    task["taskId"].as_str().unwrap().to_owned(),
                    task["hash"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        assert_eq!(
            tasks.keys().map(String::as_str).collect::<Vec<_>>(),
            ["a:build", "a:prep"]
        );
        for output in ["a/prep.txt", "a/build.txt"] {
            fs::remove_file(checkout.join(output)).unwrap();
        }

        let checked = CheckedRun {
            check: "nx run a:build".to_owned(),
            cache: checkout.join(".nx/cache"),
            command: "nx run a:build".to_owned(),
            tasks,
        };
        let mut restore = checkout_node(&checkout);
        restore
            .arg("-")
            .arg(&checkout)
            .arg(serde_json::to_string(&checked).unwrap());
        let restored = node_output(restore, RESTORE_OUTPUTS_SCRIPT.as_bytes());
        assert!(
            restored.status.success(),
            "restoration: {}",
            String::from_utf8_lossy(&restored.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&restored.stdout),
            "{\"hits\":2,\"misses\":[]}\n"
        );
        assert_eq!(
            fs::read_to_string(checkout.join("a/prep.txt")).unwrap(),
            "prep"
        );
        assert_eq!(
            fs::read_to_string(checkout.join("a/build.txt")).unwrap(),
            "build"
        );
    }

    /// Nx 23.2.1 lists a task's dependency by its id.
    #[test]
    fn restore_outputs_restores_a_dependency_under_nx_23_2_1() {
        restore_outputs_restores_a_dependency_under(
            "23.2.1",
            "packages/4-devtools/nx-23.2.1/node_modules/nx-23.2.1",
        );
    }

    /// Nx 24.1.1 lists a task's dependency as an edge naming it in `id`.
    #[test]
    fn restore_outputs_restores_a_dependency_under_nx_24_1_1() {
        restore_outputs_restores_a_dependency_under("24.1.1", "node_modules/nx");
    }

    /// A root whose Nx is a version `restore_outputs.js` does not declare is refused by name before
    /// any module of that Nx loads: the `yargs` it would load first marks a load, and none happens.
    #[test]
    fn restore_outputs_refuses_an_undeclared_nx_before_loading_it() {
        let root = crate::temp_root::TempRoot::new_in(
            &std::env::temp_dir().canonicalize().unwrap(),
            "restore-outputs-refusal",
        );
        let checkout = root.to_path_buf();
        fs::create_dir_all(checkout.join("node_modules/nx")).unwrap();
        fs::create_dir_all(checkout.join("node_modules/yargs")).unwrap();
        fs::write(checkout.join("package.json"), "{}").unwrap();
        fs::write(
            checkout.join("node_modules/nx/package.json"),
            r#"{"name":"nx","version":"24.0.4"}"#,
        )
        .unwrap();
        fs::write(
            checkout.join("node_modules/yargs/index.js"),
            "require('fs').writeFileSync(require('path').join(__dirname, 'loaded'), '');",
        )
        .unwrap();
        let mut restore = checkout_node(&checkout);
        restore
            .arg("-")
            .arg(&checkout)
            .arg(r#"{"command":"nx run a:build","tasks":{}}"#);
        let refused = node_output(restore, RESTORE_OUTPUTS_SCRIPT.as_bytes());
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(!refused.status.success(), "{stderr}");
        assert!(
            stderr.contains(
                "cache-only restoration supports exactly Nx 23.2.1 or 24.0.3 or 24.0.6 or 24.1.1, not 24.0.4"
            ),
            "{stderr}"
        );
        assert!(refused.stdout.is_empty());
        assert!(
            !checkout.join("node_modules/yargs/loaded").exists(),
            "a refused Nx loads no module"
        );
    }
    /// Stopping the daemon natively is exactly stock `nx daemon --stop` (`SIGTERM` to the
    /// recorded pid): a real Nx daemon exits on it, and `nx daemon --start` afterwards starts a
    /// new one cleanly. If stock Nx ever needs more than the signal, this fails.
    #[test]
    fn a_stock_nx_daemon_stopped_natively_restarts_cleanly() {
        let root = crate::scratch_directory::ScratchRoot::new("nx-daemon").expect("scratch root");
        let stock = StockNx::new(root.path());
        let state = BuildVolumeState {
            paths: vec![BuildStatePath::new(".nx/workspace-data", ".nx/workspace-data").unwrap()],
            fingerprint: None,
            mbx: None,
            mbx_targets: None,
        };
        let record = stock.record();
        stock.daemon("--start");
        let first = crate::runtime::nx_daemon::live_pid(&record).expect("a live daemon");
        let socket = PathBuf::from(
            serde_json::from_slice::<serde_json::Value>(&fs::read(&record).unwrap()).unwrap()
                ["socketPath"]
                .as_str()
                .unwrap(),
        );
        assert!(socket.exists());
        assert_eq!(
            close(&crate::census::this_test(), &stock.checkout, &state).unwrap(),
            Ok(())
        );
        // Exited, though its parent may not have reaped it yet: a zombie, which `kill(pid, 0)`
        // still reaches.
        assert!(!procinfo::running(first).unwrap(), "the daemon exited");
        // The daemon's own shutdown ran: it removed its record and its socket, as after
        // `nx daemon --stop`. A signal Nx did not handle would leave both behind.
        assert!(!record.exists(), "the daemon removed its record");
        assert!(!socket.exists(), "the daemon removed its socket");
        let restarted = stock.daemon("--start");
        assert!(
            !restarted.to_lowercase().contains("stale") && !restarted.contains("EADDRINUSE"),
            "{restarted}"
        );
        let second = crate::runtime::nx_daemon::live_pid(&record).expect("a new live daemon");
        assert_ne!(first, second);
        assert_eq!(
            close(&crate::census::this_test(), &stock.checkout, &state).unwrap(),
            Ok(())
        );
    }

    /// A real Nx client handed a held lock through the one held-command boundary
    /// ([`crate::held_lock::prepare_command_environment`], then [`crate::held_lock::hand_to`], as
    /// `lock` and `land-turn` spawn their commands) starts no daemon, and once it has ended only
    /// its own descendants hold the lock (02_workspaces.md "Held locks"). The client is `nx show
    /// projects`, which computes the project graph through the daemon and starts one when none
    /// runs. `NX_DAEMON=true` keeps a CI host or a container from switching the daemon off, so the
    /// boundary's policy is all that differs between the two runs. Without it the same client
    /// starts a daemon: the control fails if the environment makes both arms daemonless.
    /// Whether Node passes the descriptor on to its daemon is a runtime implementation detail,
    /// not a Linux/Darwin contract. Direct descriptor custody is proved at `held_lock::hand_to`.
    #[test]
    fn an_nx_client_holding_a_lock_starts_no_daemon_that_would_keep_it() {
        let scratch =
            crate::scratch_directory::ScratchRoot::new("nx-held-lock").expect("scratch root");
        let root = scratch.path();
        let stock = StockNx::new(root);
        fs::create_dir_all(stock.checkout.join("p")).unwrap();
        fs::write(
            stock.checkout.join("p/project.json"),
            r#"{"name":"p","targets":{"build":{"executor":"nx:noop","cache":true}}}"#,
        )
        .unwrap();
        // Declared after the root and before any client, so whichever run starts a daemon, it is
        // stopped before the root goes.
        let _daemon = RecordedDaemon(stock.workspace_data());
        let lock = root.join("held.lock");
        let take = || {
            crate::held_lock::Opened::open(&lock)
                .expect("open the lock")
                .try_hold()
                .expect("take the lock")
                .expect("a free lock")
        };
        let client = || {
            let mut command = stock.command(&["show", "projects", "--json"]);
            command.env("NX_DAEMON", "true");
            command
        };
        let show = |mut command: std::process::Command| {
            let output = command
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn_locked()
                .and_then(std::process::Child::wait_with_output_bounded)
                .expect("node runs");
            let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
            assert!(output.status.success(), "nx show projects: {stderr}");
            let projects: Vec<String> =
                serde_json::from_slice(&output.stdout).expect("nx prints the projects as JSON");
            assert!(
                projects.iter().any(|project| project == "p"),
                "{projects:?}: {stderr}"
            );
            stderr
        };
        let holders = |held: &crate::held_lock::HeldLock| {
            let inode = held.inode();
            inode_holders(
                &crate::census::everywhere(),
                (inode.dev.get(), inode.ino.get()),
            )
            .expect("the lock's holders")
        };

        // Under the policy, in a checkout no daemon ever served.
        let held = take();
        let mut command = client();
        crate::held_lock::prepare_command_environment(&mut command).expect("the held policy");
        crate::held_lock::hand_to(&mut command, vec![held.descriptor()]);
        show(command);
        assert_eq!(
            crate::runtime::nx_daemon::live_pid(&stock.record()),
            None,
            "the held client started a daemon"
        );
        let after = holders(&held);
        drop(held);
        let own = i32::try_from(std::process::id()).unwrap();
        let others: Vec<_> = after
            .iter()
            .filter(|(holder, _)| holder.pid != own)
            .collect();
        #[cfg(target_os = "macos")]
        assert!(
            others.is_empty(),
            "the held client's processes kept the lock: {others:?}"
        );
        // Linux hands the client's detached plugin workers the descriptor; each ends once it sees
        // its host gone, and holds the lock as the command's descendant until then.
        #[cfg(target_os = "linux")]
        assert!(
            others
                .iter()
                .all(|(holder, _)| holder.command.contains("plugin-worker")),
            "a process other than the client's plugin workers kept the lock: {others:?}"
        );
        drop(
            hold_announced(
                &crate::census::everywhere(),
                crate::held_lock::Opened::open(&lock).expect("open the lock"),
                "the held client's descendants",
            )
            .expect("the lock is granted once the client's descendants have ended"),
        );

        // The control: the descriptor alone, without the policy.
        let held = take();
        let mut command = client();
        crate::held_lock::hand_to(&mut command, vec![held.descriptor()]);
        let said = show(command);
        // A probe fseventsd drops under host load stops the daemon this client started, which tells
        // the client so (specs/cowshed/16_build_volumes.md, "A daemon answers from the files as
        // they are"): the client did start its daemon, and the daemon stopped itself.
        let daemon = daemon_stopped_for_watcher(&said).is_none().then(|| {
            crate::runtime::nx_daemon::live_pid(&stock.record())
                .expect("the client without the policy started its daemon")
        });
        drop(held);
        if let Some(daemon) = daemon {
            assert_eq!(
                stop_recorded_daemon(&stock.workspace_data()).expect("stop the daemon"),
                Ok(Some(daemon))
            );
        }
        drop(
            hold_announced(
                &crate::census::everywhere(),
                crate::held_lock::Opened::open(&lock).expect("open the lock"),
                "the stopped daemon and its workers",
            )
            .expect("the lock is granted once the daemon and its workers have ended"),
        );
    }

    /// A test that fails while its stock Nx daemon runs leaves no daemon behind. The daemon
    /// detaches from the `nx daemon --start` that started it, so nothing but the fixture's own
    /// teardown ever ends it: a failed assertion between `--start` and [`close`] left it running
    /// in a deleted directory, watching files, for good.
    #[test]
    fn a_test_that_fails_with_a_live_nx_daemon_leaves_none_under_its_root() {
        let root =
            crate::scratch_directory::ScratchRoot::new("nx-daemon-failed").expect("scratch root");
        let path = root.path().to_path_buf();
        let daemon = std::cell::Cell::new(None);
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let root = root;
            let stock = StockNx::new(root.path());
            stock.daemon("--start");
            daemon.set(crate::runtime::nx_daemon::live_pid(&stock.record()));
            panic!("the test fails while its Nx daemon runs");
        }));
        assert!(failed.is_err(), "the test failed");
        let daemon = daemon
            .get()
            .expect("the daemon was live when the test failed");
        let left = crate::scratch_directory::processes_in(&path)
            .expect("list the processes working under the root");
        assert_eq!(
            left,
            [],
            "daemon {daemon} or another process outlived the test"
        );
        assert!(!path.exists(), "{} was removed", path.display());
    }
    /// `held` answers from the task databases' open locks alone. A daemon record rewritten after a
    /// snapshot to name a foreign live process changes nothing it answers, signals nothing, and
    /// leaves that process running.
    #[test]
    fn held_reads_task_databases_only_and_a_rewritten_daemon_record_signals_nothing() {
        let scratch = crate::temp_root::TempRoot::new("nx-held-record");
        let data = scratch.join("nx/workspace-data");
        fs::create_dir_all(data.join(DAEMON_DIRECTORY)).unwrap();
        fs::write(data.join("T-v3.db"), b"").unwrap();
        let state = BuildVolumeState {
            paths: vec![BuildStatePath::new(".nx/workspace-data", "nx/workspace-data").unwrap()],
            fingerprint: None,
            mbx: None,
            mbx_targets: None,
        };
        let mut foreign = std::process::Command::new("/bin/sh")
            .arg("-c")
            .arg("read _")
            .stdin(std::process::Stdio::piped())
            .spawn_locked()
            .unwrap();
        let record = data.join(DAEMON_DIRECTORY).join(DAEMON_RECORD);
        fs::write(
            &record,
            b"{\"processId\":0,\"socketPath\":\"/nonexistent.sock\"}",
        )
        .unwrap();
        assert!(
            held(&crate::census::this_test(), &scratch, &state)
                .unwrap()
                .is_ok(),
            "no database is held"
        );
        let socket = scratch.join("live.sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        fs::write(
            &record,
            serde_json::json!({
                "processId": foreign.id(),
                "socketPath": socket,
            })
            .to_string(),
        )
        .unwrap();
        assert!(
            held(&crate::census::this_test(), &scratch, &state)
                .unwrap()
                .is_ok(),
            "the record is not read"
        );
        assert!(
            std::os::unix::net::UnixStream::connect_bounded(&socket).is_ok(),
            "held neither closes nor disturbs the live socket"
        );
        assert!(
            foreign.try_wait().unwrap().is_none(),
            "the foreign process is untouched"
        );
        drop(listener);
        drop(foreign.stdin.take());
        foreign.wait_bounded().unwrap();
    }

    /// A taken open lock is an opening whoever took it: [`hold_opens`] answers its database and
    /// the process holding the lock, here this one through an open of its own, and takes the lock
    /// once that hold is let go.
    #[test]
    fn hold_opens_names_the_holder_of_a_taken_open_lock() {
        let root = scratch("opening-held");
        let data = root.join("nx/workspace-data");
        fs::create_dir_all(&data).unwrap();
        let database = data.join("T-v3.db");
        fs::write(&database, b"").unwrap();
        let next = scratch("opening-held-next");
        let state = BuildVolumeState {
            paths: vec![BuildStatePath::new(".nx/workspace-data", "nx/workspace-data").unwrap()],
            fingerprint: None,
            mbx: None,
            mbx_targets: None,
        };
        // Nx takes the lock with `flock`, which holds it per open: the open `hold_opens` makes
        // waits behind this one as it would behind another process's.
        let taken = cowshed_os::fork_lock::Fenced::new(
            fs::File::create(database.with_extension("lock")).unwrap(),
        );
        taken.try_lock().unwrap();
        let own = i32::try_from(std::process::id()).unwrap();
        match hold_opens(&crate::census::this_test(), &root, &state, &next).unwrap() {
            Err(Opening {
                database: named,
                holders,
            }) => {
                assert_eq!(named, database);
                assert!(
                    holders.iter().any(|holder| holder.pid == own),
                    "{holders:?}"
                );
            }
            Ok(_) => panic!("a taken open lock is an opening"),
        }
        drop(taken);
        drop(
            hold_opens(&crate::census::this_test(), &root, &state, &next)
                .unwrap()
                .expect("nothing is opening"),
        );
        fs::remove_dir_all(&root).unwrap();
        fs::remove_dir_all(&next).unwrap();
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn task_database(root: &Path) -> (BuildVolumeState, PathBuf) {
        let database = root.join("nx/workspace-data/T-v6.db");
        fs::create_dir_all(database.parent().unwrap()).unwrap();
        fs::write(&database, b"").unwrap();
        let connection = super::super::sqlite::Connection::open(&database).unwrap();
        for sql in [
            "PRAGMA journal_mode=WAL",
            "CREATE TABLE task_history (hash TEXT NOT NULL)",
            "CREATE TABLE running_tasks (task_id TEXT PRIMARY KEY NOT NULL, pid INTEGER NOT NULL)",
            "CREATE TABLE running_task_readiness (task_id TEXT PRIMARY KEY NOT NULL)",
            "INSERT INTO task_history VALUES ('1')",
            "INSERT INTO running_tasks VALUES ('p:serve', 1)",
            "INSERT INTO running_task_readiness VALUES ('p:serve')",
        ] {
            connection.execute(sql, &[]).unwrap();
        }
        (state(), database)
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn writer(database: &Path) -> super::super::sqlite::Connection {
        let connection = super::super::sqlite::Connection::open(database).unwrap();
        connection.busy_timeout(Duration::ZERO).unwrap();
        connection
    }

    /// While a capture holds the task databases' write locks no other connection commits, as an
    /// Nx writer would, and once they are let go it does.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn held_writes_keep_every_other_writer_out_until_dropped() {
        let root = scratch("writes");
        let (state, database) = task_database(&root);
        let writes = hold_writes(&crate::census::this_test(), &root, &state, Duration::ZERO)
            .unwrap()
            .expect("nothing else writes");
        let nx = writer(&database);
        assert!(
            !nx.begin_immediate().unwrap(),
            "no row commits under the lock"
        );
        drop(writes);
        assert!(
            nx.begin_immediate().unwrap(),
            "the lock is let go with them"
        );
        nx.execute("ROLLBACK", &[]).unwrap();
        drop(nx);
        fs::remove_dir_all(&root).unwrap();
    }

    /// A write lock another connection still holds at the bound is a busy capture naming the
    /// database and the processes that have it open, never a capture without it.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn a_write_lock_held_past_the_bound_names_the_database_and_its_holders() {
        let root = scratch("writes-busy");
        let (state, database) = task_database(&root);
        let nx = writer(&database);
        assert!(nx.begin_immediate().unwrap());
        let bound = Duration::from_millis(20);
        let Err(busy) = hold_writes(&crate::census::this_test(), &root, &state, bound).unwrap()
        else {
            panic!("a held write lock is busy");
        };
        assert_eq!(
            (busy.database.as_path(), busy.bound),
            (database.as_path(), bound)
        );
        let own = i32::try_from(std::process::id()).unwrap();
        assert!(
            busy.holders.iter().any(|holder| holder.pid == own),
            "{busy}"
        );
        drop(nx);
        fs::remove_dir_all(&root).unwrap();
    }

    /// A project without Nx has no task database, so the capture takes no SQLite step: even a
    /// file SQLite could not read is never opened.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn a_volume_without_nx_state_opens_no_database() {
        let root = scratch("writes-none");
        fs::create_dir_all(root.join("nx/workspace-data")).unwrap();
        fs::write(root.join("nx/workspace-data/T-v6.db"), b"not a database").unwrap();
        let without = BuildVolumeState {
            paths: vec![BuildStatePath::new(".nx/cache", "nx/cache").unwrap()],
            ..state()
        };
        drop(
            hold_writes(&crate::census::this_test(), &root, &without, Duration::ZERO)
                .unwrap()
                .expect("nothing to lock"),
        );
        forget_running_tasks(&root, &without).unwrap();
        fs::remove_dir_all(&root).unwrap();
    }

    /// A fork's own task database keeps its task history and names no running task: those name
    /// the source checkout's processes. A database without the tables is left as it is.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn a_forks_task_database_names_no_running_task() {
        let root = scratch("running-tasks");
        let (state, database) = task_database(&root);
        fs::write(root.join("nx/workspace-data/E-v6.db"), b"").unwrap();
        forget_running_tasks(&root, &state).unwrap();
        let connection = super::super::sqlite::Connection::open(&database).unwrap();
        let count = |table: &str| {
            let mut rows = connection
                .prepare(&format!("SELECT count(*) FROM {table}"))
                .unwrap();
            assert!(rows.step().unwrap());
            rows.integer(0)
        };
        assert_eq!(
            (
                count("task_history"),
                count("running_tasks"),
                count("running_task_readiness")
            ),
            (1, 0, 0)
        );
        drop(connection);
        fs::remove_dir_all(&root).unwrap();
    }
}
