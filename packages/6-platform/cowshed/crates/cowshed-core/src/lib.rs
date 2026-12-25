//! Warm, copy-on-write workspaces with explicit controller authority.

pub mod api;
pub mod build_volume;
pub mod caches_retirement;
pub mod capabilities;
pub mod census;
pub mod checkout;
pub mod copy;
pub mod declared_land;
pub mod developer_links;
pub mod doctor;
pub mod ephemeral_sandbox;
pub mod error;
pub mod exec;
pub mod gate_watch;
mod gateway_inventory;
pub mod gateway_sessions;
pub mod git;
mod git_preservation;
mod held_change;
pub mod held_lock;
#[cfg(target_os = "macos")]
pub mod host_cpu;
pub mod host_dirs;
pub mod host_load;
pub mod host_path;
pub mod host_pressure;
pub mod host_readings;
mod inherited_daemons;
mod inherited_git_locks;
pub mod inherited_links;
mod input_memo;
pub mod land_turn;
pub mod landing;
pub mod lease_holder;
pub mod lld;
pub mod lost_mounts;
pub mod manifest_prune;
pub mod media_room;
pub mod metadata;
pub mod port_zero;
pub mod project_policy;
pub mod project_retirement;
pub mod repository;
pub mod resident;
pub mod runtime;
pub mod sandbox;
pub mod script;
pub mod secrets;
pub mod storage;
pub mod vnodes;
pub mod workspace_clients;
pub mod workspace_credentials;
pub mod workspace_environment;
pub mod workspace_git_fetch;

// Every real-image fixture in the lib test binary shares this one scratch-root protocol: one
// sweep, one sequence, whichever module attaches the image; and one blank image template.
#[cfg(all(test, target_os = "macos"))]
use cowshed_apfs::image::ImageCapacity;
#[cfg(all(test, target_os = "macos"))]
use cowshed_apfs::template::blank_template;
#[cfg(all(test, target_os = "macos"))]
use cowshed_apfs::{
    ApfsBackend, CommandRunner, DiskImageSource, ImageCapture, MacOsApfsBackend,
    SystemCommandRunner,
};
#[cfg(test)]
extern crate self as cowshed_core;
#[cfg(test)]
#[path = "../tests/support/alloc_census.rs"]
mod alloc_census;
#[cfg(all(test, target_os = "macos"))]
#[path = "../../cowshed-apfs/tests/support/blank_image.rs"]
mod blank_image;
#[cfg(test)]
#[path = "../tests/support/calm_pressure.rs"]
pub(crate) mod calm_pressure;
#[cfg(test)]
#[path = "../tests/support/lock_program.rs"]
mod lock_program;
#[cfg(test)]
#[path = "../tests/support/sandbox_launcher.rs"]
mod sandbox_launcher;
#[cfg(all(test, target_os = "macos"))]
#[path = "../../cowshed-apfs/tests/support/scratch_apfs.rs"]
mod scratch_apfs;
#[cfg(test)]
#[path = "../tests/support/scratch_directory.rs"]
mod scratch_directory;
#[cfg(all(test, target_os = "macos"))]
#[path = "../../cowshed-apfs/tests/support/scratch_namespace.rs"]
mod scratch_namespace;
#[cfg(test)]
#[path = "../tests/support/sealed_segments.rs"]
mod sealed_segments;
#[cfg(test)]
#[path = "../tests/support/temp_parent.rs"]
mod temp_parent;
#[cfg(test)]
#[path = "../tests/support/temp_root.rs"]
mod temp_root;

pub use error::{
    AdmissionRefusal, CowshedError, ErrorCode, FenceRefusal, MAX_FENCE_PATHS, OtherBuild,
    RemovalRefusal, Result, Retry, StdinRefusal,
};
pub use gateway_inventory::{
    AdoptedProject, AttachedInventory, GatewayInventoryError, GatewaySessionFact,
    GatewayStoreBackend, HeldWorkspace, LostMount, NativeGatewayInventory, ProjectHealOutcome,
    RemountScope, StartupHealState, UnreachableMain, forming_re_adoption_checkout,
};
pub use project_retirement::ProjectRetirementReport;
pub use storage::bootstrap::ValidatedHostStorage;
pub use storage::bootstrap::native::validate_existing_host_storage;
pub use workspace_credentials::GatewayWorkspaceCredentials;

pub use api::{
    Adopted, Coordinator, CoordinatorToken, Cowshed, EventStream, Host, JobAttachment, JobHandle,
    JobStdin, JobStream, Project, RawByteStream, Session, WorkspaceHandle, WorkspaceRef,
};
