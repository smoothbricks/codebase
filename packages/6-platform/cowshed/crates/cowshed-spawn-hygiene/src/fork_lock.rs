//! The fork lock: no spawn of this process carries a descriptor another of its threads is
//! releasing.
//!
//! Spawning a child copies every descriptor of this process into it, and the child holds those
//! copies until its `exec` closes the close-on-exec ones. A thread that closes a listening socket
//! or a file holding an `flock` lease while another thread is spawning has therefore not released
//! it: the child's copy keeps the socket attached to its file, so a client still connects and then
//! reads end of stream, and keeps the lease held, so a peer's try-lock reports a conflict with an
//! owner that is gone. Go's `syscall.ForkLock` is this lock, for this reason.
//!
//! The contract, process-wide:
//!
//! - Every child is spawned through [`Spawn`], [`Run`], or (with the `tokio` feature) `RunAsync`.
//!   They hold the lock *shared* across the spawn call and nothing else -- never across a wait
//!   for the child -- so spawns proceed together.
//! - Every descriptor whose release a peer observes is held in a [`Fenced`] from the moment it
//!   is opened. Dropping one takes the lock *exclusive* around the close alone: it waits for the
//!   spawns in flight, and for nothing else.
//! - Such a descriptor that is not close-on-exec from the system call that made it -- a socket on
//!   Darwin, which has no `SOCK_CLOEXEC` -- is also created exclusive ([`Fenced::create`]). A
//!   child forked between the `socket` and the `fcntl` that marks it would otherwise keep it past
//!   `exec`, for the child's whole life, where no release can reach it.
//! - So is every other descriptor this process makes in two steps, whatever its release
//!   ([`create`]): a job's pipe on Darwin, which has no `pipe2`, would otherwise hold the job's
//!   end of stream open for as long as an unrelated child that inherited its writer lives.
//!
//! Neither guard is held across an `.await`. A thread holding the shared guard runs only the spawn
//! call, which drops no [`Fenced`]; a [`Fenced`] never holds another one, so its drop never asks
//! for the exclusive guard it already holds; a [`Fenced::create`] closure makes one descriptor.

use std::fmt;
use std::io;
use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::os::fd::{AsFd, BorrowedFd};
use std::process::{ExitStatus, Output, Stdio};
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Shared by spawns, exclusive to a release. It guards no data: a panic under it leaves nothing
/// inconsistent, so poisoning is ignored.
static FORK_LOCK: RwLock<()> = RwLock::new(());

fn spawning() -> RwLockReadGuard<'static, ()> {
    FORK_LOCK.read().unwrap_or_else(PoisonError::into_inner)
}

fn releasing() -> RwLockWriteGuard<'static, ()> {
    FORK_LOCK.write().unwrap_or_else(PoisonError::into_inner)
}

/// Process-wide reader-writer lock guarding child spawns against concurrent descriptor creation
/// and release.
///
/// Most callers use [`Spawn`], [`Fenced`], and [`create`] rather than taking guards directly.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ForkLock;

impl ForkLock {
    /// Acquire the process-wide fork lock shared across a spawn call.
    pub fn spawning() -> RwLockReadGuard<'static, ()> {
        spawning()
    }

    /// Acquire the process-wide fork lock exclusive across two-step descriptor creation or release.
    pub fn releasing() -> RwLockWriteGuard<'static, ()> {
        releasing()
    }
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for std::process::Command {}
    #[cfg(feature = "tokio")]
    impl Sealed for tokio::process::Command {}
}

/// Spawn a child under the fork lock.
pub trait Spawn: sealed::Sealed {
    type Child;

    /// The command's own `spawn`, holding the fork lock shared until the child has run `exec` or
    /// failed to.
    ///
    /// # Errors
    ///
    /// Returns any I/O error reported by spawning the command.
    fn spawn_locked(&mut self) -> io::Result<Self::Child>;
}

impl Spawn for std::process::Command {
    type Child = std::process::Child;

    fn spawn_locked(&mut self) -> io::Result<Self::Child> {
        let _spawning = spawning();
        #[cfg(any(test, feature = "test-hooks"))]
        spawn_count::record(self.get_program());
        self.spawn()
    }
}

#[cfg(feature = "tokio")]
impl Spawn for tokio::process::Command {
    type Child = tokio::process::Child;

    fn spawn_locked(&mut self) -> io::Result<Self::Child> {
        let _spawning = spawning();
        #[cfg(any(test, feature = "test-hooks"))]
        spawn_count::record(self.as_std().get_program());
        self.spawn()
    }
}

/// `std`'s `output` and `status`, spawning under the fork lock and waiting outside it.
pub trait Run: Spawn {
    /// Like `output`: stdin is null and stdout and stderr are collected. Unlike `output`, which
    /// applies those only to streams the command left unset, they replace whatever was set.
    ///
    /// # Errors
    ///
    /// Returns any I/O error reported while spawning or collecting output from the child.
    fn output_locked(&mut self) -> io::Result<Output>;

    /// Like `status`: the child inherits every stream the command left unset.
    ///
    /// # Errors
    ///
    /// Returns any I/O error reported while spawning or waiting for the child.
    fn status_locked(&mut self) -> io::Result<ExitStatus>;
}

impl Run for std::process::Command {
    fn output_locked(&mut self) -> io::Result<Output> {
        self.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn_locked()?
            .wait_with_output()
    }

    fn status_locked(&mut self) -> io::Result<ExitStatus> {
        self.spawn_locked()?.wait()
    }
}

/// `tokio`'s `output` and `status`, spawning under the fork lock before the returned future
/// first runs, and waiting in it, outside the lock.
#[cfg(feature = "tokio")]
pub trait RunAsync: Spawn {
    /// Exactly `output`: stdout and stderr are collected, replacing whatever was set.
    fn output_locked(&mut self) -> impl Future<Output = io::Result<Output>> + Send;

    /// Exactly `status`: the child's piped streams are closed before it is waited for.
    fn status_locked(&mut self) -> impl Future<Output = io::Result<ExitStatus>> + Send;
}

#[cfg(feature = "tokio")]
impl RunAsync for tokio::process::Command {
    fn output_locked(&mut self) -> impl Future<Output = io::Result<Output>> + Send {
        let child = self
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn_locked();
        async move { child?.wait_with_output().await }
    }

    fn status_locked(&mut self) -> impl Future<Output = io::Result<ExitStatus>> + Send {
        let child = self.spawn_locked();
        async move {
            let mut child = child?;
            // A child blocked on a pipe this process holds would never exit.
            drop(child.stdin.take());
            drop(child.stdout.take());
            drop(child.stderr.take());
            child.wait().await
        }
    }
}

/// A descriptor whose release a peer observes -- a listening socket a client connects to, a file
/// holding an `flock` lease a peer takes -- closed under the exclusive fork lock: the drop waits
/// for the spawns in flight and for nothing else, so the close lands between spawns, never inside
/// one, and a child forked before it has run `exec` once the drop returns. It does not wait out
/// what a spawn's return leaves behind, a transient copy the kernel closes moments later or a copy
/// handed across `exec` on purpose: a peer judges the release by a waiter's grant, never by a
/// probe at the drop's return.
pub struct Fenced<T>(ManuallyDrop<T>);

impl<T: AsFd> Fenced<T> {
    /// A descriptor created close-on-exec in the system call that created it: `open` with
    /// `O_CLOEXEC`, which `std` always passes.
    pub const fn new(descriptor: T) -> Self {
        Self(ManuallyDrop::new(descriptor))
    }

    /// A descriptor `make` creates in two steps, the second marking it close-on-exec: Darwin
    /// has no `SOCK_CLOEXEC`, so `std` and `tokio` create a socket and then set the flag. A child
    /// forked between the two would hold it past its `exec`, for its whole life; creating it
    /// under the exclusive lock leaves no spawn in flight to fork there.
    ///
    /// # Errors
    ///
    /// Returns any I/O error produced by `make`.
    pub fn create(make: impl FnOnce() -> io::Result<T>) -> io::Result<Self> {
        create(make).map(Self::new)
    }

    /// Transform the wrapped descriptor type without closing the underlying OS descriptor (for
    /// example, converting a `tokio::net::UnixStream` to a `std::os::unix::net::UnixStream` to
    /// move it across runtimes). If `convert` fails, `T` is dropped inside `convert`.
    ///
    /// # Errors
    ///
    /// Returns any error produced by `convert`.
    pub fn try_map<U: AsFd, E>(
        mut self,
        convert: impl FnOnce(T) -> Result<U, E>,
    ) -> Result<Fenced<U>, E> {
        // SAFETY: `self.0` is taken once and `self` is forgotten so `Drop::drop` does not run on
        // the moved-out value.
        let inner = unsafe { ManuallyDrop::take(&mut self.0) };
        std::mem::forget(self);
        convert(inner).map(Fenced::new)
    }
}

/// Make descriptors in two steps -- create, then mark close-on-exec -- under the exclusive lock,
/// so no spawn forks between the steps and carries one past its `exec`. A descriptor whose release
/// a peer observes is then held in a [`Fenced`] ([`Fenced::create`]).
///
/// # Errors
///
/// Returns any I/O error produced by `make`.
pub fn create<T>(make: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
    let _creating = releasing();
    make()
}

/// Whether a release or a [`create`] holds the fork lock exclusive right now: a spawn asked for
/// meanwhile waits for it.
#[cfg(any(test, feature = "test-hooks"))]
#[must_use]
pub fn held_exclusive() -> bool {
    matches!(
        FORK_LOCK.try_read(),
        Err(std::sync::TryLockError::WouldBlock)
    )
}

/// Whether at least one spawn currently holds the fork lock shared (or an exclusive holder does).
#[cfg(any(test, feature = "test-hooks"))]
#[must_use]
pub fn held_shared() -> bool {
    matches!(
        FORK_LOCK.try_write(),
        Err(std::sync::TryLockError::WouldBlock)
    )
}

/// Holds the process-wide fork lock exclusive until dropped, so a test can stall concurrent
/// spawns and prove that a runtime thread stays responsive while they wait.
#[cfg(any(test, feature = "test-hooks"))]
#[derive(Debug)]
#[must_use = "the fork lock is released the moment this guard is dropped"]
pub struct ExclusiveHold {
    _guard: RwLockWriteGuard<'static, ()>,
}

/// Acquire the fork lock exclusive for a test; every [`Spawn`] waits until the returned guard
/// drops.
#[cfg(any(test, feature = "test-hooks"))]
pub fn hold_exclusive() -> ExclusiveHold {
    ExclusiveHold {
        _guard: releasing(),
    }
}

/// The children this thread has spawned through [`Spawn`], by the program each command names.
///
/// Every spawn goes through [`Spawn`], so a count here is every process a test's own thread
/// started. A test reads [`spawned`] before and after the fixture it fences and asserts the
/// difference: a fixture that starts more processes fails by the count, never by wall time. The
/// count is the thread's own, so tests running beside it on other threads of one process move none
/// of it.
#[cfg(any(test, feature = "test-hooks"))]
pub mod spawn_count {
    use std::cell::RefCell;
    use std::ffi::{OsStr, OsString};
    use std::sync::{Mutex, PoisonError};

    thread_local! {
        static SPAWNED: RefCell<Vec<(OsString, usize)>> = const { RefCell::new(Vec::new()) };
    }

    static ALL_SPAWNED: Mutex<Vec<OsString>> = Mutex::new(Vec::new());

    pub(super) fn record(program: &OsStr) {
        SPAWNED.with_borrow_mut(|spawned| {
            match spawned.iter_mut().find(|(named, _)| named == program) {
                Some((_, count)) => *count += 1,
                None => spawned.push((program.to_owned(), 1)),
            }
        });
        ALL_SPAWNED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(program.to_owned());
    }

    /// How many children this thread has spawned whose command names `program`, as the command
    /// spelled it (`Command::new("git")` counts under `"git"`).
    #[must_use]
    pub fn spawned(program: impl AsRef<OsStr>) -> usize {
        let program = program.as_ref();
        SPAWNED.with_borrow(|spawned| {
            spawned
                .iter()
                .find(|(named, _)| named == program)
                .map_or(0, |(_, count)| *count)
        })
    }

    /// Process-wide cursor into every program spelling passed to [`super::Spawn`] across all
    /// threads (including `spawn_blocking` workers), complementing the thread-local [`spawned`].
    #[derive(Debug)]
    pub struct ProcessSpawns {
        from: usize,
    }

    impl ProcessSpawns {
        /// Start observing every subsequent spawn across all threads of this process.
        #[must_use]
        pub fn start() -> Self {
            let from = ALL_SPAWNED
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len();
            Self { from }
        }

        /// The program spellings passed to [`super::Spawn`] on any thread since [`Self::start`].
        #[must_use]
        pub fn programs(&self) -> Vec<OsString> {
            ALL_SPAWNED.lock().unwrap_or_else(PoisonError::into_inner)[self.from..].to_vec()
        }
    }
}

impl<T> Deref for Fenced<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: AsFd> AsFd for Fenced<T> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

impl<T: fmt::Debug> fmt::Debug for Fenced<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("Fenced").field(&*self.0).finish()
    }
}

impl<T> Drop for Fenced<T> {
    fn drop(&mut self) {
        let _releasing = releasing();
        // SAFETY: the descriptor is dropped exactly once, here, and `self` is never used again.
        unsafe { ManuallyDrop::drop(&mut self.0) }
    }
}

#[cfg(feature = "tokio")]
impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Fenced<T> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut *self.get_mut().0).poll_read(cx, buffer)
    }
}

#[cfg(feature = "tokio")]
impl<T: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Fenced<T> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut *self.get_mut().0).poll_write(cx, bytes)
    }
    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut *self.get_mut().0).poll_write_vectored(cx, bytes)
    }
    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut *self.get_mut().0).poll_flush(cx)
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut *self.get_mut().0).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read as _, Write as _};
    use std::os::fd::{AsRawFd as _, OwnedFd};
    use std::os::unix::process::CommandExt as _;
    use std::process::Command;

    use super::*;

    struct ParkedSpawn {
        go: std::io::PipeWriter,
        spawn: std::thread::JoinHandle<io::Result<std::process::Child>>,
    }

    impl ParkedSpawn {
        fn start() -> Self {
            let (mut started, started_writer) = std::io::pipe().unwrap();
            let (go_reader, go) = std::io::pipe().unwrap();
            let (started_fd, go_fd) = (started_writer.as_raw_fd(), go_reader.as_raw_fd());
            let go_writer_fd = go.as_raw_fd();
            let mut command = Command::new("/bin/sh");
            command.args(["-c", ":"]);
            // SAFETY: async-signal-safe close/write/read only on descriptors kept open by parent.
            unsafe {
                command.pre_exec(move || {
                    let mut byte = 0_u8;
                    if libc::close(go_writer_fd) != 0
                        || libc::write(started_fd, (&raw const byte).cast(), 1) != 1
                        || libc::read(go_fd, (&raw mut byte).cast(), 1) != 1
                    {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let spawn = std::thread::spawn(move || {
                let child = command.spawn_locked();
                drop((started_writer, go_reader));
                child
            });
            started.read_exact(&mut [0]).unwrap();
            Self { go, spawn }
        }

        fn finish(mut self) {
            self.go.write_all(&[0]).unwrap();
            let mut child = self.spawn.join().unwrap().unwrap();
            assert!(child.wait().unwrap().success());
        }
    }

    #[test]
    fn a_fenced_descriptor_closes_under_the_exclusive_lock() {
        struct Witness {
            descriptor: OwnedFd,
            exclusive: std::sync::mpsc::Sender<bool>,
        }
        impl AsFd for Witness {
            fn as_fd(&self) -> BorrowedFd<'_> {
                self.descriptor.as_fd()
            }
        }
        impl Drop for Witness {
            fn drop(&mut self) {
                self.exclusive.send(held_exclusive()).unwrap();
            }
        }
        let (exclusive, witnessed) = std::sync::mpsc::channel();
        let (reader, _writer) = std::io::pipe().unwrap();
        drop(Fenced::new(Witness {
            descriptor: reader.into(),
            exclusive,
        }));
        assert!(witnessed.recv().unwrap());
    }

    #[test]
    fn a_fenced_descriptor_is_created_under_the_exclusive_lock() {
        let mut exclusive = false;
        let created = Fenced::create(|| {
            exclusive = held_exclusive();
            std::io::pipe().map(|(reader, _writer)| reader)
        });
        drop(created.unwrap());
        assert!(exclusive);
    }

    #[test]
    fn fork_lock_guards_report_shared_and_exclusive_state() {
        let shared = ForkLock::spawning();
        assert!(held_shared());
        drop(shared);

        let exclusive = ForkLock::releasing();
        assert!(held_exclusive());
        drop(exclusive);
    }

    #[test]
    fn a_release_waits_for_a_spawn_in_flight() {
        let (reader, _writer) = std::io::pipe().unwrap();
        let fenced = Fenced::new(reader);
        let in_flight = ParkedSpawn::start();
        assert!(held_shared(), "a spawn in flight holds the fork lock");
        let (dropped, was_dropped) = std::sync::mpsc::channel();
        let release = std::thread::spawn(move || {
            drop(fenced);
            dropped.send(()).unwrap();
        });
        let unfenced = loop {
            if was_dropped.try_recv().is_ok() {
                break true;
            }
            if held_exclusive() {
                break false;
            }
            std::thread::yield_now();
        };
        in_flight.finish();
        release.join().unwrap();
        assert!(
            !unfenced,
            "the release was not fenced: its drop returned before the spawn in flight did"
        );
    }

    #[test]
    fn spawn_count_records_programs_per_thread_and_process_wide() {
        let before = spawn_count::spawned("/bin/sh");
        let cursor = spawn_count::ProcessSpawns::start();
        let status = Command::new("/bin/sh")
            .args(["-c", ":"])
            .status_locked()
            .unwrap();
        assert!(status.success());
        assert_eq!(spawn_count::spawned("/bin/sh"), before + 1);
        assert!(cursor.programs().iter().any(|program| program == "/bin/sh"));
    }
}
