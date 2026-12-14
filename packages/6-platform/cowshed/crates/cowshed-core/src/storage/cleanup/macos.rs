//! macOS released-payload cleanup: APFS regular `.dmg` files freed with paced truncation or
//! pressure unlink, plus OpenZFS dataset payloads when present.

use std::fs::{self, FileType};
use std::path::Path;
use std::sync::Arc;

use cowshed_os::namespace::HostNamespace;

use super::{DrainPace, Listing, oldest_first, report_left, scan_store};
use crate::census::CensusScope;
use crate::storage::apfs::release::{Released, drain_pace, free_committed, store_space};
use crate::storage::directory::confirmed_tree_holders;
use crate::storage::directory::zfs::ZfsPayloads;

pub(super) fn leftovers(store: &Path) -> Listing {
    scan_store(store, |kind: &FileType| kind.is_file() || kind.is_dir())
}

pub(super) fn drain_pass(store: &Path, first: &mut bool, pace: &mut DrainPace) {
    let listing = leftovers(store);
    report_left(&listing, first);
    let entries = oldest_first(listing.entries);
    let total = entries.len();
    let mut zfs_roots: Option<Vec<ZfsPayloads>> = None;
    let census = CensusScope::new(HostNamespace::Production, Arc::from(store));

    for (index, entry) in entries.into_iter().enumerate() {
        let is_dir = fs::symlink_metadata(&entry).is_ok_and(|metadata| metadata.is_dir());
        if is_dir {
            let roots = zfs_roots.get_or_insert_with(|| {
                let beside = std::env::current_exe()
                    .and_then(fs::canonicalize)
                    .ok()
                    .and_then(|exe| exe.parent().map(Path::to_path_buf))
                    .unwrap_or_default();
                ZfsPayloads::serving(store, &beside).unwrap_or_default()
            });
            if confirmed_tree_holders(&census, &entry).is_ok_and(|holders| !holders.is_empty()) {
                cowshed_os::eprintln!(
                    "cowshed: released dataset {} is held by another process; it waits for the next pass",
                    entry.display()
                );
                continue;
            }
            let mut destroyed = false;
            for datasets in roots.iter() {
                match datasets.destroy(&entry) {
                    Ok(Some(bytes)) => {
                        cowshed_os::eprintln!(
                            "cowshed: freed released dataset {} ({bytes} bytes)",
                            entry.display()
                        );
                        destroyed = true;
                        break;
                    }
                    Ok(None) => {
                        cowshed_os::eprintln!(
                            "cowshed: released dataset {} still has dependent clones; it waits for the next pass",
                            entry.display()
                        );
                        destroyed = true;
                        break;
                    }
                    Err(_) => continue,
                }
            }
            if !destroyed {
                cowshed_os::eprintln!(
                    "cowshed: released dataset {} stays in .deleting for the next pass",
                    entry.display()
                );
            }
            continue;
        }

        // The store's free space is read again before every APFS image: an entry freed, or
        // anything else written, moves it. A store whose space cannot be read is drained paced.
        let next = store_space(store).map_or(DrainPace::Paced, |(free, capacity)| {
            drain_pace(free, capacity, (total - index) as u64)
        });
        if next != *pace {
            cowshed_os::eprintln!(
                "cowshed: image cleanup drains {}",
                match next {
                    DrainPace::Pressure =>
                        "under pressure: the store is under its free-space floor plus margin, so each released image goes by one unlink",
                    DrainPace::Paced =>
                        "paced again: the store is above its free-space floor plus margin",
                }
            );
            *pace = next;
        }
        match free_committed(&entry, *pace) {
            Ok(Released::Freed { bytes, steps }) => cowshed_os::eprintln!(
                "cowshed: freed released image {} ({bytes} bytes, {steps} cuts)",
                entry.display()
            ),
            Ok(Released::Absent) => {}
            Ok(Released::Busy) => cowshed_os::eprintln!(
                "cowshed: released image {} is held by another process (its releaser, or a gateway still cutting it); it waits for the next pass",
                entry.display()
            ),
            Err(error) => cowshed_os::eprintln!(
                "cowshed: released image {} stays in .deleting for the next pass, which the next release or gateway start begins: {error}",
                entry.display()
            ),
        }
    }
}
