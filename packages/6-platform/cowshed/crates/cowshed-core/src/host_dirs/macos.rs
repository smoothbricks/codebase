//! macOS keeps a user's rebuildable caches under `~/Library/Caches`, its installed support state
//! under `~/Library/Application Support`, and pre-tracer service logs under `~/Library/Logs`.

use std::path::{Path, PathBuf};

pub const SUPPORT_DIRECTORY_DISPLAY: &str = "~/Library/Application Support/dev.cowshed";
pub const DAEMON_STDERR_LOG_DISPLAY: &str = "~/Library/Logs/cowshed/daemon-stderr.log";

pub fn cache_directory(home: &Path) -> PathBuf {
    home.join("Library/Caches/dev.cowshed")
}

pub fn default_config_home(home: &Path) -> PathBuf {
    home.join("Library/Application Support")
}

pub fn support_directory(home: &Path) -> PathBuf {
    home.join("Library/Application Support/dev.cowshed")
}

pub fn state_directory(home: &Path) -> PathBuf {
    support_directory(home)
}

pub fn logs_directory(home: &Path) -> PathBuf {
    home.join("Library/Logs/cowshed")
}
