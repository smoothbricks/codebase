//! The released-image cleanup (05_gateway.md, "Deleting released images").
//!
//! A release is one rename into a `.deleting` directory: that rename is the commit, and the
//! `.deleting` directories are the queue. This gateway frees what they hold on one thread of its
//! own, `image-cleanup`, one entry at a time, so one release cut runs on the store's container at
//! once. Its only inputs are a listing of those directories and a nudge: each pass lists them and
//! frees every entry, oldest first, and a releaser's `released` request, which carries nothing,
//! starts the next pass. The thread keeps no record of what an entry holds, so nothing it knows can
//! disagree with the directories across a crash or a restart. Measured 2026-10-25: nine deletion
//! children each truncating a released image at once saturated the container, and lsof, git,
//! forks and execs sat in uninterruptible waits behind them.

use std::path::{Path, PathBuf};
use std::sync::mpsc;

use cowshed_core::storage::cleanup::{DrainPace, drain_pass};

/// A handle to the cleanup thread: nudges it to list the store again.
#[derive(Clone, Debug)]
pub(crate) struct ImageCleanup {
    nudges: mpsc::Sender<()>,
}

/// The nudges an [`ImageCleanup`] handle sends, heard by the thread [`ImageCleanup::start`] starts.
pub(crate) struct Heard(mpsc::Receiver<()>);

impl ImageCleanup {
    /// A handle the gateway publishes before the thread starts, and what the thread hears: every
    /// nudge sent once the handle is published reaches a pass that lists after it.
    pub(crate) fn new() -> (Self, Heard) {
        let (nudges, heard) = mpsc::channel();
        (Self { nudges }, Heard(heard))
    }

    /// Start the cleanup of the store at `store`: its thread lists what is released there, frees
    /// it, and lists again at every nudge its handle sends.
    pub(crate) fn start(store: PathBuf, heard: Heard) -> std::io::Result<()> {
        std::thread::Builder::new()
            .name("image-cleanup".to_owned())
            .spawn(move || run(&store, &heard.0))
            .map(|_| ())
    }

    /// Something was released: list the store again once the pass under way ends.
    pub(crate) fn nudge(&self) -> Result<(), String> {
        self.nudges
            .send(())
            .map_err(|_| "the released-image cleanup has stopped".to_owned())
    }
}

fn run(store: &Path, heard: &mpsc::Receiver<()>) {
    let mut first = true;
    let mut pace = DrainPace::Paced;
    loop {
        drain_pass(store, &mut first, &mut pace);
        // Every nudge heard during the pass is one more pass.
        if heard.recv().is_err() {
            return;
        }
        while heard.try_recv().is_ok() {}
    }
}
