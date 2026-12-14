//! The fork lock: no spawn of this process carries a descriptor another of its threads is
//! releasing.
//!
//! Implemented in [`cowshed_spawn_hygiene::fork_lock`] and re-exported here so every cowshed layer
//! shares one process-wide lock without changing existing import paths.

#[cfg(any(test, feature = "test-hooks"))]
pub use cowshed_spawn_hygiene::fork_lock::{
    ExclusiveHold, held_exclusive, held_shared, hold_exclusive, spawn_count,
};
pub use cowshed_spawn_hygiene::fork_lock::{Fenced, ForkLock, Run, RunAsync, Spawn, create};

/// A spawn this crate's tests hold in flight, for any lease's release to be tried against.
#[cfg(any(test, feature = "test-hooks"))]
pub mod in_flight {
    use std::io::{self, Read as _, Write as _};
    use std::os::fd::AsRawFd as _;
    use std::os::unix::process::CommandExt as _;
    use std::process::Command;

    use super::Spawn as _;
    use crate::test_backstop::ChildBackstop as _;

    /// A spawn held in flight: its child is parked in `pre_exec`, after the fork and before the
    /// `exec`, holding a copy of every descriptor of this process, until [`InFlight::finish`].
    pub struct InFlight {
        go: std::io::PipeWriter,
        spawn: std::thread::JoinHandle<io::Result<std::process::Child>>,
    }

    impl InFlight {
        pub fn start() -> Self {
            Self::park(|command| command.spawn_locked())
        }

        /// A spawn held in flight outside the fork lock: its parked child keeps a copy of every
        /// descriptor of this process while a [`super::Fenced`] drop returns at once, as a
        /// transient kernel copy a spawn leaves past its return does.
        #[expect(
            clippy::disallowed_methods,
            reason = "a copy beyond the fork lock's reach, as a spawn's transient kernel copies are"
        )]
        pub fn unlocked() -> Self {
            Self::park(|command| command.spawn())
        }

        fn park(
            run: impl FnOnce(&mut Command) -> io::Result<std::process::Child> + Send + 'static,
        ) -> Self {
            let (mut started, started_writer) = std::io::pipe().unwrap();
            let (go_reader, go) = std::io::pipe().unwrap();
            let (started_fd, go_fd) = (started_writer.as_raw_fd(), go_reader.as_raw_fd());
            let go_writer_fd = go.as_raw_fd();
            // `/bin/sh` is the one program path every supported host has: NixOS keeps no
            // `/usr/bin/true`, and its absence there made the spawn itself fail with ENOENT.
            let mut command = Command::new("/bin/sh");
            command.args(["-c", ":"]);
            // SAFETY: the closure runs in the forked child before `exec`, calling only `close`,
            // `write` and `read`, which are async-signal-safe, on descriptors this test keeps open
            // until the spawn has returned. The child closes its own copy of the writer first, so
            // a test that panics before `finish` ends the wait instead of leaving the child parked.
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
                let child = run(&mut command);
                drop((started_writer, go_reader));
                child
            });
            started.read_exact(&mut [0]).unwrap();
            Self { go, spawn }
        }

        /// Let the parked child run `exec`, the spawn return, and the child exit: it is reaped, so
        /// every copy it held is closed once this returns, which the spawn's return alone does not
        /// promise.
        pub fn finish(mut self) {
            self.go.write_all(&[0]).unwrap();
            let mut child = self.spawn.join().unwrap().unwrap();
            assert!(child.wait_bounded().unwrap().success());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::process::{Command, Stdio};

    use super::in_flight::InFlight;
    use super::*;
    use crate::test_backstop::{CommandBackstop as _, FileBackstop as _};

    fn lease_path() -> PathBuf {
        std::env::temp_dir().join(format!(
            "cowshed-fork-lock-{}.lock",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        ))
    }

    fn open(path: &Path) -> std::fs::File {
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .unwrap()
    }

    /// A release waits for the spawn in flight: it takes the fork lock exclusive, so its drop does
    /// not return while a spawn that copied the lease is parked before `exec`, and the lease is the
    /// waiter's once that spawn is done.
    #[test]
    fn a_release_waits_for_the_spawn_in_flight() {
        let path = lease_path();
        let lease = Fenced::new(open(&path));
        lease.try_lock().unwrap();
        let in_flight = InFlight::start();
        assert!(held_shared(), "a spawn in flight holds the fork lock");
        let (dropped, was_dropped) = std::sync::mpsc::channel();
        let release = std::thread::spawn(move || {
            drop(lease);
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
        open(&path)
            .lock_bounded()
            .expect("a released lease is the waiter's once the spawn that copied it is done");
        std::fs::remove_file(path).unwrap();
    }

    /// Names the process [`spawns_do_not_wait_for_each_other`] runs
    /// [`two_spawns_are_in_flight_at_once`] in.
    const ALONE: &str = "COWSHED_TEST_FORK_LOCK_ALONE";

    /// Spawns hold the fork lock shared: two are in flight at once.
    #[test]
    fn spawns_do_not_wait_for_each_other() {
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "fork_lock::tests::two_spawns_are_in_flight_at_once",
                "--ignored",
            ])
            .env(ALONE, "1")
            .stdout(Stdio::null())
            .status_bounded()
            .unwrap();
        assert!(status.success());
    }

    /// Not a test alone: the process [`spawns_do_not_wait_for_each_other`] starts.
    #[test]
    #[ignore = "helper process of spawns_do_not_wait_for_each_other"]
    fn two_spawns_are_in_flight_at_once() {
        if std::env::var_os(ALONE).is_none() {
            return;
        }
        let first = InFlight::start();
        let second = InFlight::start();
        second.finish();
        first.finish();
    }
}
