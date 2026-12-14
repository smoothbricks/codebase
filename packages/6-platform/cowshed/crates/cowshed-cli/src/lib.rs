pub mod agent_cycle;
pub mod args;
pub mod await_turns;
pub mod build_record;
pub mod build_state;
pub mod build_volume_collection;
pub mod capabilities;
pub mod code_signing;
pub mod controller_service;
pub mod credential_service;
pub mod declared_land;
pub mod disk_command;
mod doc_commit;
mod fd_holders;
pub mod first_launch;
pub mod forget;
pub mod gateway_host;
pub mod gateway_service;
pub mod help;
pub mod hold;
pub mod host_service;
pub mod identity_service;
pub mod install_basis;
pub mod land_after;
pub mod land_turn;
mod lander;
pub mod launchd;
pub mod lock;
pub mod mount_main;
pub mod output;
pub mod path_entry;
pub mod probe;
pub mod resident;
pub mod run;
pub mod runtime;
pub mod sandbox_command;
pub mod seed_compaction;
pub mod setup_service;
pub mod skill;
mod subtree;
pub mod tree_holders;
pub mod volume_name;
pub mod workspace_supervisor;
pub mod zfs_helper;

#[cfg(all(test, target_os = "linux"))]
#[path = "../../cowshed-core/tests/support/sandbox_launcher.rs"]
mod sandbox_launcher;
#[cfg(test)]
#[path = "../../cowshed-core/tests/support/sealed_segments.rs"]
mod sealed_segments;
#[cfg(test)]
#[path = "../../cowshed-core/tests/support/temp_parent.rs"]
mod temp_parent;
#[cfg(test)]
#[path = "../../cowshed-core/tests/support/temp_root.rs"]
mod temp_root;
