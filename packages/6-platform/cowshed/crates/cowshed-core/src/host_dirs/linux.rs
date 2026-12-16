//! Linux follows the XDG Base Directory layout: rebuildable caches under `$XDG_CACHE_HOME/cowshed`
//! (`~/.cache/cowshed`), installed service artifacts and credentials under `~/.local/share/cowshed`,
//! land-turn records and daemon logs under `~/.local/state/cowshed`, and user settings under
//! `~/.config`.

use std::path::{Path, PathBuf};

pub const SUPPORT_DIRECTORY_DISPLAY: &str = "~/.local/share/cowshed";
pub const DAEMON_STDERR_LOG_DISPLAY: &str = "~/.local/state/cowshed/logs/daemon-stderr.log";

pub fn cache_directory(home: &Path) -> PathBuf {
    std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .unwrap_or_else(|| home.join(".cache"))
        .join("cowshed")
}

/// The XDG config home of a process whose environment names none: `~/.config`.
pub fn default_config_home(home: &Path) -> PathBuf {
    home.join(".config")
}

/// Installed service binaries, install lock, credentials, and mbx GC root: `~/.local/share/cowshed`.
pub fn support_directory(home: &Path) -> PathBuf {
    home.join(".local/share/cowshed")
}

/// Persistent host state and logs (`land-turn/`, `logs/`): `~/.local/state/cowshed`.
pub fn state_directory(home: &Path) -> PathBuf {
    home.join(".local/state/cowshed")
}

/// Service manager stderr logs: `~/.local/state/cowshed/logs`.
pub fn logs_directory(home: &Path) -> PathBuf {
    state_directory(home).join("logs")
}
