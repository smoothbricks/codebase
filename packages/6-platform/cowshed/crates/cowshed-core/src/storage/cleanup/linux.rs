//! Linux released-payload cleanup: ZFS datasets (destroyed through `cowshed-helper`) and plain
//! directory store trees. Never expects macOS APFS regular `.dmg` files.

use std::fs::{self, FileType};
use std::io;
use std::path::Path;
use std::sync::Arc;

use cowshed_os::namespace::HostNamespace;

use super::{DrainPace, Listing, oldest_first, report_left, scan_store};
use crate::census::CensusScope;
use crate::storage::directory::zfs::ZfsPayloads;
use crate::storage::directory::{allocated_tree_bytes, confirmed_tree_holders};

/// Remove a plain directory payload tree after confirming no process holds it open.
fn remove_directory_payload(census: &CensusScope, entry: &Path) -> Result<Option<u64>, String> {
    let holders = confirmed_tree_holders(census, entry).map_err(|error| error.to_string())?;
    if !holders.is_empty() {
        return Ok(None);
    }
    let bytes = allocated_tree_bytes(entry).unwrap_or(0);
    match fs::remove_dir_all(entry) {
        Ok(()) => Ok(Some(bytes)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Some(0)),
        Err(error) => Err(error.to_string()),
    }
}

pub(super) fn leftovers(store: &Path) -> Listing {
    scan_store(store, FileType::is_dir)
}

pub(super) fn drain_pass(store: &Path, first: &mut bool, _pace: &mut DrainPace) {
    let zfs = match ZfsPayloads::of_store(store) {
        Ok(datasets) => datasets,
        Err(error) => {
            cowshed_os::eprintln!(
                "cowshed: cleanup could not inspect ZFS store {}: {error}",
                store.display()
            );
            None
        }
    };
    if let Some(datasets) = &zfs {
        match datasets.unmount_store_homed_datasets() {
            Ok(0) => {}
            Ok(tidied) => cowshed_os::eprintln!(
                "cowshed: sent {tidied} store-mounted ZFS dataset(s) home (mountpoint=none)"
            ),
            Err(error) => {
                cowshed_os::eprintln!("cowshed: could not tidy store-mounted ZFS datasets: {error}")
            }
        }
    }

    let listing = leftovers(store);
    report_left(&listing, first);
    let entries = oldest_first(listing.entries);
    if entries.is_empty() {
        return;
    }

    let census = CensusScope::new(HostNamespace::Production, Arc::from(store));
    for entry in entries {
        if let Some(datasets) = &zfs {
            match confirmed_tree_holders(&census, &entry) {
                Ok(holders) if !holders.is_empty() => {
                    cowshed_os::eprintln!(
                        "cowshed: released dataset {} is held by {} process(es); it waits for the next pass",
                        entry.display(),
                        holders.len()
                    );
                    continue;
                }
                Ok(_) => {}
                Err(error) => {
                    cowshed_os::eprintln!(
                        "cowshed: released dataset {} stays in .deleting for the next pass: {error}",
                        entry.display()
                    );
                    continue;
                }
            }
            match datasets.destroy(&entry) {
                Ok(Some(bytes)) => cowshed_os::eprintln!(
                    "cowshed: freed released dataset {} ({bytes} bytes)",
                    entry.display()
                ),
                Ok(None) => cowshed_os::eprintln!(
                    "cowshed: released dataset {} still has dependent clones; it waits for the next pass",
                    entry.display()
                ),
                Err(error) => cowshed_os::eprintln!(
                    "cowshed: released dataset {} stays in .deleting for the next pass: {error}",
                    entry.display()
                ),
            }
        } else {
            match remove_directory_payload(&census, &entry) {
                Ok(Some(bytes)) => cowshed_os::eprintln!(
                    "cowshed: freed released directory {} ({bytes} bytes)",
                    entry.display()
                ),
                Ok(None) => cowshed_os::eprintln!(
                    "cowshed: released directory {} is held by another process; it waits for the next pass",
                    entry.display()
                ),
                Err(error) => cowshed_os::eprintln!(
                    "cowshed: released directory {} stays in .deleting for the next pass: {error}",
                    entry.display()
                ),
            }
        }
    }
}
