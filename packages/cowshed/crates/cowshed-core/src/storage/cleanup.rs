//! Substrate- and platform-aware cleanup of released payloads waiting in `.deleting` directories.
//!
//! Platform specifics live in [`linux`] and [`macos`]:
//! - On Linux, released payloads are ZFS datasets (destroyed via `cowshed-helper`) or plain
//!   directory trees, never APFS `.dmg` files.
//! - On macOS, released APFS images are regular `.dmg` files freed with paced truncation or
//!   pressure unlink, while released ZFS datasets on OpenZFS projects are destroyed via
//!   `cowshed-helper`.

use std::ffi::OsStr;
use std::fs::{self, FileType};
use std::io;
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(target_os = "macos")]
use macos as platform;

pub use crate::storage::apfs::deleter::nudge;
pub use crate::storage::apfs::release::{
    DrainPace, Left, Listing, STORE_FLOOR_PERCENT, Why, drain_pace, store_space,
};

use crate::build_volume::{IMAGES_DIRECTORY, is_image_name};
use crate::repository::{SESSIONS_DIRECTORY, is_encoded_component};
use crate::storage::apfs::deleter::store_deleting;
use crate::storage::apfs::is_deleting_image_name;
use crate::storage::apfs::release::DELETING_DIRECTORY;
use crate::storage::bootstrap::RETIRED_PROJECTS_NAMESPACE;

/// Every released payload waiting in the store's `.deleting` directories (each project's
/// `build/.deleting` and `sessions/.deleting`, the same two under `.retired-projects/`, and the
/// store's own `.deleting`), with strays and unreadable directories recorded in `left`.
pub fn leftovers(store: &Path) -> Listing {
    platform::leftovers(store)
}

/// Run one cleanup pass over `store`, freeing every released payload found in `.deleting`,
/// oldest first. `first` controls whether non-error strays are logged (logged once at gateway
/// start; read errors are logged on every pass).
pub fn drain_pass(store: &Path, first: &mut bool, pace: &mut DrainPace) {
    platform::drain_pass(store, first, pace);
}

/// Log strays (on the first pass) and read errors (on every pass) from `listing`.
pub(super) fn report_left(listing: &Listing, first: &mut bool) {
    for left in listing
        .left
        .iter()
        .filter(|left| *first || matches!(left.why, Why::Failed(_)))
    {
        cowshed_os::eprintln!("cowshed: {left}");
    }
    *first = false;
}

/// Order `entries` oldest released first: by the change time the release's rename set, then by
/// path. An entry that cannot be inspected goes last, where its cleanup step reports why.
pub(super) fn oldest_first(entries: Vec<PathBuf>) -> Vec<PathBuf> {
    let mut dated: Vec<((i64, i64), PathBuf)> = entries
        .into_iter()
        .map(|entry| {
            let changed = fs::symlink_metadata(&entry)
                .map(|metadata| (metadata.ctime(), metadata.ctime_nsec()))
                .unwrap_or((i64::MAX, i64::MAX));
            (changed, entry)
        })
        .collect();
    dated.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
    dated.into_iter().map(|(_, entry)| entry).collect()
}

/// Scan every `.deleting` directory in `store`, accepting entries whose name matches the
/// directory's payload grammar and whose `FileType` satisfies `accept_kind`.
pub(super) fn scan_store(store: &Path, accept_kind: impl Fn(&FileType) -> bool) -> Listing {
    let mut listing = scan_store_namespace(
        store,
        IMAGES_DIRECTORY,
        DELETING_DIRECTORY,
        is_image_name,
        &accept_kind,
    );
    listing.add(scan_store_namespace(
        store,
        SESSIONS_DIRECTORY,
        DELETING_DIRECTORY,
        is_deleting_image_name,
        &accept_kind,
    ));
    let deleting = store_deleting(store);
    match scan_directory(&deleting, is_image_name, &accept_kind) {
        Ok(store_level) => listing.add(store_level),
        Err(error) => listing.left.push(Left {
            path: deleting,
            why: Why::Failed(error.to_string()),
        }),
    }
    listing
}

fn scan_directory(
    directory: &Path,
    is_entry: impl Fn(&str) -> bool,
    accept_kind: &impl Fn(&FileType) -> bool,
) -> io::Result<Listing> {
    // Open with O_NOFOLLOW | O_DIRECTORY so a symlink planted in place of `.deleting` refuses.
    let _held = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY | libc::O_CLOEXEC)
        .open(directory)
    {
        Ok(held) => held,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Listing::default()),
        Err(error) => return Err(error),
    };
    let mut listing = Listing::default();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        let file_type = entry.file_type()?;
        let accepted = entry.file_name().to_str().is_some_and(&is_entry) && accept_kind(&file_type);
        if accepted {
            listing.entries.push(path);
        } else {
            listing.left.push(Left {
                path,
                why: Why::NotImage,
            });
        }
    }
    Ok(listing)
}

fn holds_projects(path: &Path) -> bool {
    is_encoded_entry(path)
        || path
            .file_name()
            .is_some_and(|name| name == OsStr::new(RETIRED_PROJECTS_NAMESPACE))
}

fn is_encoded_entry(path: &Path) -> bool {
    path.file_name()
        .and_then(OsStr::to_str)
        .is_some_and(is_encoded_component)
}

fn scan_store_namespace(
    store: &Path,
    images: &str,
    namespace: &str,
    is_entry: impl Fn(&str) -> bool,
    accept_kind: &impl Fn(&FileType) -> bool,
) -> Listing {
    let mut pass = Listing::default();
    let failed = |path: &Path, error: io::Error| Left {
        path: path.to_owned(),
        why: Why::Failed(error.to_string()),
    };
    let owners = match fs::read_dir(store) {
        Ok(owners) => owners,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return pass,
        Err(error) => {
            pass.left.push(failed(store, error));
            return pass;
        }
    };
    for owner in owners {
        let owner = match owner {
            Ok(owner) if !holds_projects(&owner.path()) => continue,
            Ok(owner) => owner.path(),
            Err(error) => {
                pass.left.push(failed(store, error));
                continue;
            }
        };
        let repos = match fs::read_dir(&owner) {
            Ok(repos) => repos,
            Err(error) if error.raw_os_error() == Some(libc::ENOTDIR) => continue,
            Err(error) => {
                pass.left.push(failed(&owner, error));
                continue;
            }
        };
        for repo in repos {
            let repo = match repo.and_then(|repo| Ok((repo.file_type()?, repo.path()))) {
                Ok((kind, repo)) if !kind.is_dir() || !is_encoded_entry(&repo) => continue,
                Ok((_, repo)) => repo,
                Err(error) => {
                    pass.left.push(failed(&owner, error));
                    continue;
                }
            };
            let directory = repo.join(images).join(namespace);
            match scan_directory(&directory, &is_entry, accept_kind) {
                Ok(project) => pass.add(project),
                Err(error) => pass.left.push(failed(&directory, error)),
            }
        }
    }
    pass
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::build_volume::BuildVolumeId;

    #[test]
    fn scan_store_finds_directory_payloads_and_ignores_strays() {
        let root = std::env::temp_dir().join(format!(
            "cowshed-cleanup-test-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let build_deleting = root.join("acme/widget/build/.deleting");
        let sessions_deleting = root.join("acme/widget/sessions/.deleting");
        fs::create_dir_all(&build_deleting).unwrap();
        fs::create_dir_all(&sessions_deleting).unwrap();

        let build_entry = build_deleting.join(format!("{}.dmg", BuildVolumeId::mint()));
        let session_entry = sessions_deleting.join(format!("raven-{}.dmg", "a".repeat(32)));
        let stray = build_deleting.join("notes.txt");
        fs::create_dir(&build_entry).unwrap();
        fs::create_dir(&session_entry).unwrap();
        fs::write(&stray, b"stray").unwrap();

        let listing = scan_store(&root, FileType::is_dir);
        assert_eq!(listing.entries, vec![build_entry, session_entry]);
        assert_eq!(listing.left.len(), 1);
        assert_eq!(listing.left[0].path, stray);
        assert_eq!(listing.left[0].why, Why::NotImage);

        fs::remove_dir_all(&root).unwrap();
    }
}
