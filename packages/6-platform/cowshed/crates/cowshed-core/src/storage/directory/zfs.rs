//! ZFS datasets as the payloads of a directory store (specs/cowshed/01b_zfs.md).
//!
//! A payload is one dataset, mounted only at its active bind place (its checkout or workspace /
//! build mountpoint) and kept unmounted (`mountpoint=none`, `canmount=noauto`) while it is home
//! in the store (idle seeds, unattached workspaces, `.trash` / `.deleting`). While mounted, the
//! store entry is a symlink naming its mountpoint; while home, the store entry is an empty
//! directory naming the dataset by place. Everything else the store keeps (sidecars, locks,
//! mount records, the trash grammar) is unchanged, so the directory lifecycle runs over datasets
//! as it runs over directories; only making, cloning, moving and destroying a payload differ.
//!
//! Which dataset a payload is comes from the kernel: the source of the mount at its active
//! directory ([`cowshed_helper::host::mounted_dataset`]), or the dataset named by its home
//! placeholder. Nothing records it. Reads (`zfs get`, `zfs list`) run unprivileged; every
//! mutation goes through `cowshed-helper` (09_substrates.md, "Privileged helper").

use std::fs::{self, File};
use std::io;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime};

use cowshed_helper::name::{Dataset, Root};
use cowshed_os::deadline::{self, Bound, LatencyClass};

use super::{MountPointState, Payload, clear_move_sibling, mount_point_state, move_sibling};
use crate::repository::SESSIONS_DIRECTORY;
use crate::storage::apfs::native::sync_parent_path;
use crate::storage::apfs::{ApfsStorageError, DatasetMountHolder, combine_cleanup};
use cowshed_apfs::image::IMAGE_EXTENSION;

/// One `zfs` command, or one helper invocation: a metadata transaction on the pool. A destroy
/// frees its blocks in the background (01b_zfs.md, "Destroy does not stall the pool"), so none of
/// them walks data.
const ZFS: Bound = Bound::new(LatencyClass::Ffi, Duration::from_secs(60));

const HELPER: &str = "cowshed-helper";

/// How the helper gets its privilege.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Elevation {
    /// The helper is installed setuid root.
    Setuid,
    /// Through `sudo -n`, by the sudoers entry that names the helper.
    Sudo,
}

/// A root-owned file with the setuid bit elevates itself; anything else is run through `sudo`.
fn elevation(owner: u32, mode: u32) -> Elevation {
    if owner == 0 && mode & 0o4000 != 0 {
        Elevation::Setuid
    } else {
        Elevation::Sudo
    }
}

/// The helper that serves, of the helper files there are in search order (the root-owned
/// system directory, beside cowshed, then each `PATH` directory) with how each gets its
/// privilege: the first that elevates itself, an administrator's install that needs nothing
/// more, else the first there is, which `sudo` must admit (09_substrates.md, "Privileged
/// helper").
fn choose_helper<P>(candidates: impl IntoIterator<Item = (P, Elevation)>) -> Option<P> {
    let mut first = None;
    for (candidate, elevation) in candidates {
        if elevation == Elevation::Setuid {
            return Some(candidate);
        }
        first.get_or_insert(candidate);
    }
    first
}

/// The helper files in `directories`, in order, each with how it gets its privilege. A relative
/// directory is passed over: neither `sudo` nor a daemon's working directory resolves it.
fn helpers_in(
    directories: impl IntoIterator<Item = PathBuf>,
) -> impl Iterator<Item = (PathBuf, Elevation)> {
    directories
        .into_iter()
        .filter(|directory| directory.is_absolute())
        .filter_map(|directory| {
            let candidate = directory.join(HELPER);
            let metadata = fs::metadata(&candidate)
                .ok()
                .filter(fs::Metadata::is_file)?;
            let elevation = elevation(metadata.uid(), metadata.permissions().mode());
            Some((candidate, elevation))
        })
}

/// Whether `name`, a dataset or snapshot listed below the project container `project`, is one of
/// the project's containers: the project's own, `ws` and `build`, and the `.`-named ones inside
/// those (`.trash`, `.deleting`), which no payload is named like ([`place_name`]: a workspace or
/// build volume never starts with `.`). Snapshots and every payload are not.
fn is_project_container(project: &str, name: &str) -> bool {
    if name.contains('@') {
        return false;
    }
    let Some(below) = name.strip_prefix(project) else {
        return false;
    };
    match below.split('/').collect::<Vec<_>>().as_slice() {
        [""] => true,
        ["", "ws" | "build"] => true,
        ["", "ws" | "build", inner] => inner.starts_with('.'),
        _ => false,
    }
}

/// The dataset name of the payload at `project_relative`, below its project's container: the
/// payload's place in the store, with the store's `sessions` directory named `ws` and no image
/// extension (01b_zfs.md, "One pool, one root"). `main.dmg` is `main`, `sessions/raven.dmg` is
/// `ws/raven`, `sessions/.trash/raven-<incarnation>.dmg` is `ws/.trash/raven-<incarnation>` and
/// `build/<id>.dmg` is `build/<id>`. A dataset is therefore found by name from the path that
/// names its payload, and `zfs list` reads as the store does.
fn place_name(project_relative: &Path) -> Option<Vec<String>> {
    let mut parts: Vec<String> = project_relative
        .components()
        .map(|part| part.as_os_str().to_str().map(dataset_component))
        .collect::<Option<_>>()?;
    let last = parts.pop()?;
    let stem = last.strip_suffix(&format!(".{IMAGE_EXTENSION}"))?;
    if stem.is_empty() {
        return None;
    }
    if let Some(first) = parts.first_mut()
        && first == SESSIONS_DIRECTORY
    {
        *first = "ws".to_owned();
    }
    parts.push(stem.to_owned());
    Some(parts)
}

/// A store path component as a dataset name component. The store's encoding escapes with `%`,
/// which a dataset name cannot hold and `:` can; the encoding never emits `:` itself.
fn dataset_component(encoded: &str) -> String {
    encoded.replace('%', ":")
}

/// The owner and repository of the store's project whose payload `image` is, each as a dataset
/// name component, and the payload's place in that project: `<store>/<owner>/<repo>/<place>`.
fn project_of<'a>(store_root: &Path, image: &'a Path) -> Option<(String, String, &'a Path)> {
    let mut parts = image.strip_prefix(store_root).ok()?.components();
    let mut component = || parts.next()?.as_os_str().to_str().map(dataset_component);
    let (owner, repo) = (component()?, component()?);
    Some((owner, repo, parts.as_path()))
}

fn host(context: impl std::fmt::Display, cause: impl std::fmt::Display) -> ApfsStorageError {
    ApfsStorageError::Host(format!("{context}: {cause}"))
}

fn io_error(operation: &'static str, path: &Path, source: io::Error) -> ApfsStorageError {
    ApfsStorageError::Io {
        operation,
        path: path.to_owned(),
        source,
    }
}

fn path_text(path: &Path) -> Result<&str, ApfsStorageError> {
    path.to_str()
        .ok_or_else(|| host("a ZFS mountpoint must be UTF-8", path.display()))
}

/// Transient scratch directory under a ZFS store dataset where a freshly created empty dataset
/// is mounted once so the helper can hand its root to this user before it goes home unmounted.
const HANDOVER_DIRECTORY: &str = ".zfs-handover";

/// The datasets of one cowshed root, as payloads of the store at `store_root`.
///
/// Every payload is unmounted while at home (`mountpoint=none`, `canmount=noauto`), with its
/// store entry as an empty placeholder directory naming it by place, and mounts only at its
/// active bind place (checkout or mount root). `scratch` is the user-owned directory where a
/// freshly created dataset is mounted once so the helper hands its root to this user before it
/// goes home.
#[derive(Clone, Debug)]
pub struct ZfsPayloads {
    root: Root,
    store_root: PathBuf,
    helper: PathBuf,
    scratch: PathBuf,
    census: crate::census::CensusScope,
}

/// The directory of this executable, through the links that name it: the helper is installed
/// beside the executable itself.
fn beside_this_executable() -> Option<PathBuf> {
    std::env::current_exe()
        .and_then(fs::canonicalize)
        .ok()
        .and_then(|executable| Some(executable.parent()?.to_owned()))
}

/// The root helper beside this executable ([`super::build_root_helper`]).
pub(super) fn build_root_helper() -> Option<PathBuf> {
    Some(beside_this_executable()?.join(HELPER)).filter(|helper| helper.is_file())
}

/// [`super::roots_awaiting_root_helper`].
pub(super) fn roots_awaiting_root_helper(
    sha256: &str,
    created: &[String],
) -> Result<Vec<String>, ApfsStorageError> {
    if !zfs_installed() {
        return Ok(Vec::new());
    }
    let (_, roots) = roots_serving_this_user()?;
    if roots.is_empty() && created.is_empty() {
        return Ok(Vec::new());
    }
    let system = Path::new(cowshed_helper::host::SYSTEM_DIRECTORY).join(HELPER);
    let current = match super::file_sha256(&system) {
        Ok(digest) => digest == sha256,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(io_error("hash the system root helper", &system, error)),
    };
    let mut awaiting = roots
        .into_iter()
        .filter(|root| {
            if !current {
                return true;
            }
            let mut command = Command::new("sudo");
            command
                .args(["-n", "-k"])
                .arg(&system)
                .args([root.dataset().as_str(), "check"]);
            run("cowshed-helper check", command).is_err()
        })
        .map(|root| root.dataset().to_string())
        .collect::<Vec<_>>();
    if !current {
        awaiting.extend(created.iter().cloned());
    }
    Ok(awaiting)
}

fn run(role: &'static str, mut command: Command) -> Result<String, ApfsStorageError> {
    let described = format!("{command:?}");
    let output = deadline::output_within(role, &mut command, &deadline::start(role, ZFS))
        .map_err(|error| host(&described, error))?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(host(
            format_args!("{described} ended {}", output.status),
            String::from_utf8_lossy(&output.stderr).trim_end(),
        ))
    }
}

/// Whether `stderr` from `zfs` / `cowshed-helper` reports an `EBUSY` dataset refusal.
pub(crate) fn is_zfs_busy_stderr(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("dataset is busy")
        || lower.contains("pool or dataset is busy")
        || lower.contains("target is busy")
}

/// Unescape octal escapes (`\040`, `\011`, `\012`, `\134`) in a Linux `/proc/<pid>/mountinfo`
/// path field.
#[cfg(any(target_os = "linux", test))]
fn unescape_mountinfo_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && (b'0'..=b'3').contains(&bytes[i + 1])
            && (b'0'..=b'7').contains(&bytes[i + 2])
            && (b'0'..=b'7').contains(&bytes[i + 3])
        {
            let octal =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(octal);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Find `target_dataset` in Linux `/proc/<pid>/mountinfo` text, returning `(mount_point, is_slave)`
/// where `is_slave` is true only when every matching mount in that namespace carries `master:<id>`
/// (meaning host unmounts propagate into it). Any private mount (`!is_slave`) takes precedence.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn find_zfs_mount_in_mountinfo(
    mountinfo: &str,
    target_dataset: &str,
) -> Option<(PathBuf, bool)> {
    let mut matched: Option<(PathBuf, bool)> = None;
    for line in mountinfo.lines() {
        let Some((before, after)) = line.split_once(" - ") else {
            continue;
        };
        let mut right = after.split(' ');
        let Some(fs_type) = right.next() else {
            continue;
        };
        let Some(mount_source) = right.next() else {
            continue;
        };
        if fs_type != "zfs" || mount_source != target_dataset {
            continue;
        }
        let mut left = before.split(' ');
        let (_id, _parent, _dev, _root, Some(raw_mount), _opts) = (
            left.next(),
            left.next(),
            left.next(),
            left.next(),
            left.next(),
            left.next(),
        ) else {
            continue;
        };
        let is_slave = left.any(|field| field.starts_with("master:"));
        let mount_point = PathBuf::from(unescape_mountinfo_path(raw_mount));
        if !is_slave {
            return Some((mount_point, false));
        }
        if matched.is_none() {
            matched = Some((mount_point, true));
        }
    }
    matched
}

/// Pick the most informative representative `(pid, command)` among processes sharing one foreign
/// mount namespace: prefer a concrete script/tool invocation over a generic `bash -s` / `sh -c`
/// wrapper when both live in the same namespace.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn choose_namespace_representative(
    candidates: &[(u32, String)],
) -> Option<(u32, String)> {
    let is_generic_wrapper = |cmd: &str| {
        let trimmed = cmd.trim_start();
        for shell in ["bash", "/bin/bash", "sh", "/bin/sh"] {
            if let Some(rest) = trimmed.strip_prefix(shell)
                && (rest.starts_with(" -s") || rest.starts_with(" -c"))
            {
                return true;
            }
        }
        false
    };
    candidates
        .iter()
        .find(|(_, cmd)| !cmd.is_empty() && !is_generic_wrapper(cmd))
        .or_else(|| candidates.iter().find(|(_, cmd)| !cmd.is_empty()))
        .or_else(|| candidates.first())
        .cloned()
}

#[cfg(target_os = "linux")]
fn format_proc_command(pid: u32) -> Option<String> {
    let cmdline = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let joined = cmdline
        .split(|byte| *byte == 0)
        .filter(|part| !part.is_empty())
        .map(|part| String::from_utf8_lossy(part).into_owned())
        .collect::<Vec<_>>()
        .join(" ");
    let text = if joined.is_empty() {
        fs::read_to_string(format!("/proc/{pid}/comm"))
            .ok()?
            .trim()
            .to_owned()
    } else {
        joined
    };
    if text.is_empty() {
        return None;
    }
    const MAX_CHARS: usize = 200;
    let truncated = match text.char_indices().nth(MAX_CHARS) {
        Some((idx, _)) => format!("{}...", &text[..idx]),
        None => text,
    };
    Some(truncated)
}

/// Scan `/proc/<pid>/mountinfo` across the processes in `census`'s reach whose mount namespace
/// differs from `/proc/self/ns/mnt`. When `private_only` is true, `MS_SLAVE` namespaces
/// (`master:<id>`) are skipped because host `zfs unmount` propagates into them automatically.
#[cfg(target_os = "linux")]
fn scan_foreign_mount_holders(
    census: &crate::census::CensusScope,
    target_dataset: &str,
    private_only: bool,
) -> Vec<DatasetMountHolder> {
    use std::collections::BTreeMap;
    let Ok(self_ns) = fs::read_link("/proc/self/ns/mnt") else {
        return Vec::new();
    };
    let Ok(asked) = crate::build_volume::nx::census_pids(census) else {
        return Vec::new();
    };
    let mut by_ns: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    for raw_pid in asked.pids {
        let Ok(pid) = u32::try_from(raw_pid) else {
            continue;
        };
        let Ok(ns) = fs::read_link(format!("/proc/{pid}/ns/mnt")) else {
            continue;
        };
        if ns == self_ns {
            continue;
        }
        by_ns
            .entry(ns.to_string_lossy().into_owned())
            .or_default()
            .push(pid);
    }
    let mut holders = Vec::new();
    for (ns, mut pids) in by_ns {
        pids.sort_unstable();
        let mut found_mount: Option<(PathBuf, bool)> = None;
        for &pid in &pids {
            if let Ok(mountinfo) = fs::read_to_string(format!("/proc/{pid}/mountinfo")) {
                found_mount = find_zfs_mount_in_mountinfo(&mountinfo, target_dataset);
                break;
            }
        }
        let Some((mount_point, is_slave)) = found_mount else {
            continue;
        };
        if private_only && is_slave {
            continue;
        }
        let candidates: Vec<(u32, String)> = pids
            .iter()
            .copied()
            .filter_map(|pid| format_proc_command(pid).map(|cmd| (pid, cmd)))
            .take(16)
            .collect();
        if let Some((pid, command)) = choose_namespace_representative(&candidates) {
            holders.push(DatasetMountHolder {
                pid,
                mount_namespace: ns,
                mount_point,
                command,
            });
        }
    }
    holders
}

#[cfg(not(target_os = "linux"))]
fn scan_foreign_mount_holders(
    _census: &crate::census::CensusScope,
    _target_dataset: &str,
    _private_only: bool,
) -> Vec<DatasetMountHolder> {
    Vec::new()
}

/// [`super::root_evidence`]: one `zfs get` of the root's owner and, when `apple`, its four
/// com.apple properties. Only `zfs` saying the dataset does not exist reads as
/// [`RootEvidence::Absent`](crate::storage::bootstrap::zfs_root::RootEvidence::Absent), or as
/// [`RootEvidence::Orphan`](crate::storage::bootstrap::zfs_root::RootEvidence::Orphan) when it
/// says so of the root's parent too; every other failure is the read's error.
pub(super) fn root_evidence(
    root: &Root,
    apple: bool,
) -> Result<crate::storage::bootstrap::zfs_root::RootEvidence, ApfsStorageError> {
    use crate::storage::bootstrap::zfs_root::{ROOT_APPLE_PROPERTIES, Read, RootEvidence};
    let owner = crate::storage::bootstrap::ZFS_OWNER_PROPERTY;
    let mut properties = vec![owner];
    if apple {
        properties.extend(ROOT_APPLE_PROPERTIES);
    }
    let mut command = Command::new("zfs");
    command
        .args(["get", "-H", "-p", "-o", "property,value,source"])
        .arg(properties.join(","))
        .arg(root.dataset().as_str())
        .env("PATH", cowshed_helper::host::TRUSTED_PATH)
        .env("LC_ALL", "C");
    let described = format!("{command:?}");
    let output =
        deadline::output_within("zfs read", &mut command, &deadline::start("zfs read", ZFS))
            .map_err(|error| host(&described, error))?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        if !stderr.contains("dataset does not exist") {
            return Err(host(
                format_args!("{described} ended {}", output.status),
                stderr.trim_end(),
            ));
        }
        let parent = root
            .dataset()
            .as_str()
            .rsplit_once('/')
            .map_or("", |(parent, _)| parent);
        let mut command = Command::new("zfs");
        command
            .args(["list", "-H", "-o", "name", parent])
            .env("PATH", cowshed_helper::host::TRUSTED_PATH)
            .env("LC_ALL", "C");
        let described = format!("{command:?}");
        let output =
            deadline::output_within("zfs read", &mut command, &deadline::start("zfs read", ZFS))
                .map_err(|error| host(&described, error))?;
        let stderr = String::from_utf8_lossy(&output.stderr);
        return if output.status.success() {
            Ok(RootEvidence::Absent)
        } else if stderr.contains("dataset does not exist") {
            Ok(RootEvidence::Orphan)
        } else {
            Err(host(
                format_args!("{described} ended {}", output.status),
                stderr.trim_end(),
            ))
        };
    }
    let listed = String::from_utf8_lossy(&output.stdout);
    // An unset user property reads `-` with source `-`: none.
    let read = |property: &str| {
        listed
            .lines()
            .filter_map(|line| {
                let mut fields = line.splitn(3, '\t');
                Some((fields.next()?, fields.next()?, fields.next()?))
            })
            .find(|(name, _, _)| *name == property)
            .filter(|(_, value, source)| (*value, *source) != ("-", "-"))
            .map(|(_, value, source)| Read {
                value: value.to_owned(),
                source: source.to_owned(),
            })
    };
    Ok(RootEvidence::Present {
        owner: read(owner),
        apple: ROOT_APPLE_PROPERTIES.map(|property| if apple { read(property) } else { None }),
    })
}

/// An unprivileged `zfs` read. `zfs` is the one the helper runs
/// ([`cowshed_helper::host::TRUSTED_PATH`]): a daemon's `PATH` need not hold it.
fn read_zfs(arguments: &[&str]) -> Result<String, ApfsStorageError> {
    let mut command = Command::new("zfs");
    command
        .args(arguments)
        .env("PATH", cowshed_helper::host::TRUSTED_PATH);
    run("zfs read", command)
}

/// Whether `path_list` holds a `zfs` executable.
fn zfs_in(path_list: &str) -> bool {
    std::env::split_paths(path_list).any(|directory| directory.join("zfs").is_file())
}

/// Whether this host has a `zfs` to ask.
pub(super) fn zfs_installed() -> bool {
    zfs_in(cowshed_helper::host::TRUSTED_PATH)
}

/// This process's real uid and the cowshed roots that name it as their owner. A host with no `zfs`
/// has none.
pub(super) fn roots_serving_this_user() -> Result<(u32, Vec<Root>), ApfsStorageError> {
    // SAFETY: reads this process's real uid.
    let uid = unsafe { libc::getuid() };
    if !zfs_installed() {
        return Ok((uid, Vec::new()));
    }
    let property = crate::storage::bootstrap::ZFS_OWNER_PROPERTY;
    let listed = read_zfs(&[
        "get",
        "-H",
        "-t",
        "filesystem",
        "-o",
        "name,value,source",
        property,
    ])?;
    Ok((uid, serving_roots(&listed, uid)))
}

/// This process's real uid and the cowshed roots that name it and hold the main dataset of the
/// project whose main entry in the store is `main`, `<root>/projects/<owner>/<repo>/main`, by
/// name. A host with no `zfs` has none.
fn roots_holding(store_root: &Path, main: &Path) -> Result<(u32, Vec<Root>), ApfsStorageError> {
    let (owner, repo, _) = project_of(store_root, main)
        .ok_or_else(|| host("not a payload of a project in the store", main.display()))?;
    if !zfs_installed() {
        // SAFETY: reads this process's real uid.
        return Ok((unsafe { libc::getuid() }, Vec::new()));
    }
    let (uid, roots) = roots_serving_this_user()?;
    let holds = |root: &Root| {
        let name = format!("{}/projects/{owner}/{repo}/main", root.dataset());
        read_zfs(&["list", "-H", "-o", "name", &name]).is_ok()
    };
    Ok((uid, roots.into_iter().filter(holds).collect()))
}

/// What `ask` answers of the directory at `place`; a place that does not exist holds nothing.
fn dataset_at(
    place: &Path,
    ask: impl FnOnce(&File) -> io::Result<Option<String>>,
) -> Result<Option<String>, ApfsStorageError> {
    let opened = match File::open(place) {
        Ok(opened) => opened,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error("open payload directory", place, error)),
    };
    ask(&opened).map_err(|error| io_error("read the mount at", place, error))
}

/// The dataset ZFS is to mount at `place`: the one whose `mountpoint` property names it, asked
/// of ZFS when nothing is mounted there (a reboot or an import that did not mount). A host with
/// no `zfs` has none.
fn assigned_to(place: &Path) -> Result<Option<String>, ApfsStorageError> {
    assigned_to_with(place, zfs_installed(), || {
        read_zfs(&["list", "-H", "-o", "name,mountpoint", "-t", "filesystem"])
    })
}

fn assigned_to_with(
    place: &Path,
    installed: bool,
    list: impl FnOnce() -> Result<String, ApfsStorageError>,
) -> Result<Option<String>, ApfsStorageError> {
    if !installed {
        return Ok(None);
    }
    let listed = list()?;
    Ok(assigned_in(&listed, path_text(place)?).map(str::to_owned))
}

/// The name in `listed` (`zfs list -H -o name,mountpoint`) whose mountpoint is `place`.
fn assigned_in<'a>(listed: &'a str, place: &str) -> Option<&'a str> {
    listed
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .find_map(|(name, mountpoint)| (mountpoint == place).then_some(name))
}

/// The cowshed roots in `listed` (`zfs get -H -o name,value,source cowshed:owner`) whose owner is
/// set on them, locally, to `uid`: the property on the root itself is the whole authorization, and
/// an inherited or received one names no root (09_substrates.md, "Privileged helper").
fn serving_roots(listed: &str, uid: u32) -> Vec<Root> {
    let uid = uid.to_string();
    listed
        .lines()
        .filter_map(|line| {
            let mut fields = line.splitn(3, '\t');
            Some((fields.next()?, fields.next()?, fields.next()?))
        })
        .filter(|(_, owner, source)| *owner == uid && *source == "local")
        .filter_map(|(name, _, _)| Root::parse(name).ok())
        .collect()
}

/// The cowshed root a main workspace's dataset, `<root>/projects/<owner>/<repo>/main`, lies in.
fn root_of_main(dataset: &str) -> Option<Root> {
    let mut parts = dataset.rsplitn(5, '/');
    match (
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
    ) {
        ("main", _repo, _owner, "projects", root) => Root::parse(root).ok(),
        _ => None,
    }
}

/// What a project's entry for main in the store says (09_substrates.md, selection), as the store
/// reads it.
#[derive(Clone, Debug, Eq, PartialEq)]
enum MainEntry {
    /// A regular file: a disk image.
    File,
    /// A place a dataset is mounted at, or that a dataset's `mountpoint` names while nothing is
    /// mounted there: that dataset.
    Place(String),
    /// A place no dataset is mounted at or assigned to: a main at home, its dataset unmounted.
    Home,
    /// No entry: the project is not adopted yet.
    Absent,
}

/// Why no single cowshed root serves a project's datasets.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Unserved {
    /// Adoption asks for datasets and no root names the user.
    NoRoot { uid: u32 },
    /// More than one root would serve: cowshed never picks one.
    Several { uid: u32, roots: Vec<Root> },
    /// The root the project's `.cowshed.toml` declares does not name the user: cowshed never
    /// serves another's root, nor falls back to one it was not told.
    DeclaredNotServing { root: Root, uid: u32 },
}

impl From<Unserved> for ApfsStorageError {
    fn from(unserved: Unserved) -> Self {
        match unserved {
            Unserved::NoRoot { uid } => {
                let property = crate::storage::bootstrap::ZFS_OWNER_PROPERTY;
                host(
                    format_args!("no cowshed ZFS root names uid {uid} as its owner"),
                    format_args!(
                        "whoever administers a pool creates one: zfs create -o mountpoint=none -o {property}={uid} <pool>/cowshed"
                    ),
                )
            }
            Unserved::Several { uid, roots } => host(
                format_args!("several cowshed ZFS roots name uid {uid} as their owner"),
                roots
                    .iter()
                    .map(|root| root.dataset().as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
            Unserved::DeclaredNotServing { root, uid } => {
                let property = crate::storage::bootstrap::ZFS_OWNER_PROPERTY;
                host(
                    format_args!(
                        "the cowshed ZFS root {} that .cowshed.toml declares does not name uid {uid} as its owner",
                        root.dataset()
                    ),
                    format_args!(
                        "cowshed setup creates it where it is absent; whoever administers its parent sets an existing one: zfs set {property}={uid} {}",
                        root.dataset()
                    ),
                )
            }
        }
    }
}

/// The one root of `roots`, `None` for none, refused for several.
fn the_one(uid: u32, roots: Vec<Root>) -> Result<Option<Root>, Unserved> {
    let mut roots = roots.into_iter();
    match (roots.next(), roots.next()) {
        (None, _) => Ok(None),
        (Some(root), None) => Ok(Some(root)),
        (Some(first), Some(second)) => Err(Unserved::Several {
            uid,
            roots: [first, second].into_iter().chain(roots).collect(),
        }),
    }
}

/// The cowshed root a project's datasets lie below, or `None` for a project that keeps disk
/// images (09_substrates.md, selection; proven in specs/cowshed/laws/zfs_substrate.bend). A
/// regular file is a disk image. A mounted or assigned dataset names its root
/// ([`root_of_main`]). A main at home is kept on the one serving root that holds its main dataset
/// by name, and keeps no datasets when none does. An absent main is not adopted yet: it keeps
/// datasets only when `adopt_datasets`: below the root the project declares (`declared`) when it
/// is among the roots that name the user, refused when it is not, and with nothing declared below
/// the one root that names the user. `serving` reads the roots that name the user and `holding`
/// those of them that hold the project's main dataset, each only for the entry that needs it.
fn select<E: From<Unserved>>(
    main: MainEntry,
    adopt_datasets: bool,
    declared: Option<Root>,
    serving: impl FnOnce() -> Result<(u32, Vec<Root>), E>,
    holding: impl FnOnce() -> Result<(u32, Vec<Root>), E>,
) -> Result<Option<Root>, E> {
    match main {
        MainEntry::File => Ok(None),
        MainEntry::Place(dataset) => Ok(root_of_main(&dataset)),
        MainEntry::Home => {
            let (uid, roots) = holding()?;
            Ok(the_one(uid, roots)?)
        }
        MainEntry::Absent if adopt_datasets => {
            let (uid, roots) = serving()?;
            match declared {
                Some(root) if roots.contains(&root) => Ok(Some(root)),
                Some(root) => Err(Unserved::DeclaredNotServing { root, uid }.into()),
                None => Ok(Some(the_one(uid, roots)?.ok_or(Unserved::NoRoot { uid })?)),
            }
        }
        MainEntry::Absent => Ok(None),
    }
}

impl ZfsPayloads {
    /// The payloads of the store at `store_root`, when that directory is the mounted root of the
    /// `store` dataset of a cowshed root (`<parent>/cowshed/store`; 09_substrates.md, "Fixed
    /// dataset hierarchy"): the kernel's mount table names the root, and nothing else does. The
    /// helper is the one beside this executable or on `PATH` ([`choose_helper`]), resolved here
    /// because `sudo` does not search the caller's `PATH`.
    pub(crate) fn of_store(store_root: &Path) -> Result<Option<Self>, ApfsStorageError> {
        Self::of_store_beside(store_root, beside_this_executable())
    }

    /// The payloads of one project, whatever filesystem holds the store. `main` is the store's
    /// entry for its main workspace, and that entry says what the project keeps:
    ///
    /// - A regular file is a disk image: no datasets.
    /// - Any other entry is a mount record or a home payload: the dataset mounted where it
    ///   says, or, with nothing mounted there, the one whose `mountpoint` names the place, is
    ///   `<root>/projects/<owner>/<repo>/main`, which names the root. With neither, the main is
    ///   at home and its dataset unmounted: the one root that names this user and holds that
    ///   dataset by name is the project's.
    /// - With no entry the project is not adopted yet and keeps what its adoption asks for:
    ///   datasets only when `adopt_datasets`, below the root `declared` names (the parent the
    ///   project's `.cowshed.toml` declares) when that root names this user, else below the one
    ///   cowshed root that names this user.
    ///
    /// The choice is [`select`]'s; this reads what it needs.
    pub(super) fn of_project(
        store_root: &Path,
        main: &Path,
        adopt_datasets: bool,
        scratch: &Path,
        declared: Option<&str>,
    ) -> Result<Option<Self>, ApfsStorageError> {
        let entry = match fs::symlink_metadata(main) {
            Ok(metadata) if metadata.is_file() => MainEntry::File,
            Ok(metadata) => {
                let place = if metadata.file_type().is_symlink() {
                    fs::read_link(main)
                        .map_err(|error| io_error("read mount record", main, error))?
                } else {
                    main.to_owned()
                };
                let dataset = match dataset_at(&place, cowshed_helper::host::mounted_dataset)? {
                    Some(mounted) => Some(mounted),
                    None => assigned_to(&place)?,
                };
                dataset.map_or(MainEntry::Home, MainEntry::Place)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => MainEntry::Absent,
            Err(error) => return Err(io_error("inspect main payload", main, error)),
        };
        let declared = crate::storage::bootstrap::zfs_root::named_parent(None, declared)
            .map_err(|error| host(format_args!("the project's .cowshed.toml"), error))?;
        let root = select(
            entry,
            adopt_datasets,
            declared,
            roots_serving_this_user,
            || roots_holding(store_root, main),
        )?;
        match root {
            Some(root) => {
                Self::with_root(root, store_root, beside_this_executable(), scratch).map(Some)
            }
            None => Ok(None),
        }
    }

    /// Every root whose datasets the cowshed installed in `beside` may come to change from the
    /// store at `store_root`: the store's own root when the store is a dataset, else each root
    /// that names this user, which a project is adopted onto by asking
    /// ([`Self::of_project`]). A host with no `zfs` has none.
    pub(crate) fn serving(store_root: &Path, beside: &Path) -> Result<Vec<Self>, ApfsStorageError> {
        if let Some(own) = Self::of_store_beside(store_root, Some(beside.to_owned()))? {
            return Ok(vec![own]);
        }
        if !zfs_installed() {
            return Ok(Vec::new());
        }
        let (_, roots) = roots_serving_this_user()?;
        let scratch = store_root.join(HANDOVER_DIRECTORY);
        roots
            .into_iter()
            .map(|root| Self::with_root(root, store_root, Some(beside.to_owned()), &scratch))
            .collect()
    }

    /// [`Self::of_store`] for the cowshed whose executable lies in `beside`: the payloads as that
    /// cowshed reaches them, whichever executable asks.
    pub(super) fn of_store_beside(
        store_root: &Path,
        beside: Option<PathBuf>,
    ) -> Result<Option<Self>, ApfsStorageError> {
        let opened = File::open(store_root)
            .map_err(|error| io_error("open store root", store_root, error))?;
        let mounted = cowshed_helper::host::mounted_dataset(&opened)
            .map_err(|error| io_error("read the mount at", store_root, error))?;
        let Some(root) = mounted
            .as_deref()
            .and_then(|dataset| dataset.strip_suffix("/store"))
            .and_then(|root| Root::parse(root).ok())
        else {
            return Ok(None);
        };
        let scratch = store_root.join(HANDOVER_DIRECTORY);
        Self::with_root(root, store_root, beside, &scratch).map(Some)
    }

    fn with_root(
        root: Root,
        store_root: &Path,
        beside: Option<PathBuf>,
        scratch: &Path,
    ) -> Result<Self, ApfsStorageError> {
        let searched = std::env::var_os("PATH")
            .into_iter()
            .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>());
        let system = PathBuf::from(cowshed_helper::host::SYSTEM_DIRECTORY);
        let helper = choose_helper(helpers_in(
            std::iter::once(system).chain(beside).chain(searched),
        ))
        .ok_or_else(|| {
            host(
                format_args!("{} is a cowshed ZFS root", root.dataset().as_str()),
                "cowshed-helper is installed neither by cowshed setup, beside cowshed nor on PATH",
            )
        })?;
        Ok(Self {
            root,
            census: crate::census::CensusScope::new(
                cowshed_os::namespace::HostNamespace::Production,
                std::sync::Arc::from(store_root),
            ),
            store_root: store_root.to_owned(),
            helper,
            scratch: scratch.to_owned(),
        })
    }

    /// Scope foreign mount-namespace holder attribution to `census` (fixture tree vs. production host).
    pub(super) fn with_census(mut self, census: crate::census::CensusScope) -> Self {
        self.census = census;
        self
    }

    /// The cowshed root these payloads lie below.
    pub(super) fn root(&self) -> &Root {
        &self.root
    }

    /// The helper every mutation of these payloads goes through.
    pub(super) fn helper_path(&self) -> &Path {
        &self.helper
    }

    fn run(&self, role: &'static str, command: Command) -> Result<String, ApfsStorageError> {
        run(role, command)
    }

    /// An unprivileged `zfs` read.
    fn zfs(&self, arguments: &[&str]) -> Result<String, ApfsStorageError> {
        read_zfs(arguments)
    }

    /// The helper's command line up to its verb, elevated as the helper is installed. `sudo`
    /// never prompts (`-n`) and takes `sudo_flags` besides.
    fn elevated(&self, sudo_flags: &[&str]) -> Command {
        let installed = fs::metadata(&self.helper)
            .map(|metadata| elevation(metadata.uid(), metadata.permissions().mode()))
            .unwrap_or(Elevation::Sudo);
        let mut command = match installed {
            Elevation::Setuid => Command::new(&self.helper),
            Elevation::Sudo => {
                let mut sudo = Command::new("sudo");
                sudo.arg("-n").args(sudo_flags).arg(&self.helper);
                sudo
            }
        };
        command.arg(self.root.dataset().as_str());
        command
    }

    /// One helper verb on this root.
    fn helper(&self, arguments: &[&str]) -> Result<(), ApfsStorageError> {
        let mut command = self.elevated(&[]);
        command.args(arguments);
        self.run("cowshed-helper", command).map(drop)
    }

    /// One helper verb on `dataset` (for `payload`), classifying OpenZFS `dataset is busy`
    /// refusals into [`ApfsStorageError::DatasetBusy`] with foreign mount-namespace attribution.
    fn helper_for_dataset(
        &self,
        payload: &Path,
        dataset: &str,
        operation: &'static str,
        arguments: &[&str],
    ) -> Result<(), ApfsStorageError> {
        let mut command = self.elevated(&[]);
        command.args(arguments);
        let described = format!("{command:?}");
        let output = deadline::output_within(
            "cowshed-helper",
            &mut command,
            &deadline::start("cowshed-helper", ZFS),
        )
        .map_err(|error| host(&described, error))?;
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        let trimmed = stderr.trim_end();
        if is_zfs_busy_stderr(trimmed) {
            return Err(ApfsStorageError::DatasetBusy {
                payload: payload.to_owned(),
                dataset: dataset.to_owned(),
                operation,
                holders: scan_foreign_mount_holders(&self.census, dataset, false),
            });
        }
        Err(host(
            format_args!("{described} ended {}", output.status),
            trimmed,
        ))
    }

    /// Whether `image` names a dataset in its project's `build` container (including
    /// `build/.deleting`).
    pub(crate) fn is_build_payload(&self, image: &Path) -> bool {
        self.placed(image).is_ok_and(|(_, name)| {
            name.strip_prefix(self.root.dataset().as_str())
                .is_some_and(|below| below.split('/').nth(4) == Some("build"))
        })
    }

    /// Refuse before unmounting on the host when `image`'s dataset is pinned in a foreign
    /// `MS_PRIVATE` Linux mount namespace: host `zfs unmount` cannot propagate into a private
    /// mount namespace, so OpenZFS keeps `dsl_dataset_long_held` and refuses both `zfs destroy`
    /// and `zfs rename`.
    pub(crate) fn check_not_pinned_in_private_mount_ns(
        &self,
        image: &Path,
        operation: &'static str,
    ) -> Result<(), ApfsStorageError> {
        let place = match fs::symlink_metadata(image) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                fs::read_link(image).map_err(|error| io_error("read mount record", image, error))?
            }
            Ok(_) => image.to_owned(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(io_error("inspect payload", image, error)),
        };
        let dataset = match self.mounted_at(&place)? {
            Some(mounted) => mounted,
            None => match self.at_home(image)? {
                Some(home) => home,
                None => return Ok(()),
            },
        };
        let holders = scan_foreign_mount_holders(&self.census, dataset.as_str(), true);
        if !holders.is_empty() {
            return Err(ApfsStorageError::DatasetBusy {
                payload: image.to_owned(),
                dataset: dataset.as_str().to_owned(),
                operation,
                holders,
            });
        }
        Ok(())
    }

    /// Prove, changing nothing, that the helper acts as root on this root: its `check` verb
    /// answers only when it runs as root and the root's `cowshed:owner` names this user. Through
    /// `sudo` the credentials a terminal cached are set aside (`-k`), so only a standing sudoers
    /// entry passes: a daemon has no terminal a password was typed at.
    pub(super) fn prove_helper(&self) -> Result<(), ApfsStorageError> {
        let mut command = self.elevated(&["-k"]);
        command.arg("check");
        self.run("cowshed-helper check", command).map(drop)
    }

    fn exists(&self, name: &str) -> bool {
        self.zfs(&["list", "-H", "-o", "name", name]).is_ok()
    }

    /// One property of a dataset or snapshot, machine-readable.
    fn property(&self, name: &str, property: &str) -> Result<String, ApfsStorageError> {
        self.zfs(&["get", "-H", "-p", "-o", "value", property, name])
            .map(|value| value.trim_end().to_owned())
    }

    /// Make the container `name` when it does not exist: a dataset that never mounts and only
    /// holds others. Two creators may race; the loser finds it made.
    fn ensure_container(&self, name: &str) -> Result<(), ApfsStorageError> {
        if self.exists(name) {
            return Ok(());
        }
        match self.helper(&["create", name, "mountpoint=none", "canmount=off"]) {
            Err(_) if self.exists(name) => Ok(()),
            made => made,
        }
    }

    /// The dataset name of the payload at `image`, `<root>/projects/<owner>/<repo>/<place>`
    /// ([`place_name`]), with the names of the containers above it, outermost first.
    fn placed(&self, image: &Path) -> Result<(Vec<String>, String), ApfsStorageError> {
        let outside = || host("not a payload of a project in the store", image.display());
        let (owner, repo, rest) = project_of(&self.store_root, image).ok_or_else(outside)?;
        let mut place = place_name(rest).ok_or_else(outside)?;
        let leaf = place.pop().ok_or_else(outside)?;
        let mut containers = Vec::new();
        let mut name = self.root.dataset().to_string();
        for part in ["projects".to_owned(), owner, repo]
            .into_iter()
            .chain(place)
        {
            name = format!("{name}/{part}");
            Dataset::parse(&name).map_err(|error| host(&name, error))?;
            containers.push(name.clone());
        }
        let name = format!("{name}/{leaf}");
        Dataset::parse(&name).map_err(|error| host(&name, error))?;
        Ok((containers, name))
    }

    /// The dataset name of the payload at `image` ([`Self::placed`]), its containers made first.
    fn named(&self, image: &Path) -> Result<String, ApfsStorageError> {
        let (containers, name) = self.placed(image)?;
        if containers.last().is_some_and(|leaf| self.exists(leaf)) {
            return Ok(name);
        }
        for container in &containers {
            self.ensure_container(container)?;
        }
        Ok(name)
    }

    /// The dataset mounted at `directory`, when it is one of this root's.
    fn mounted_at(&self, directory: &Path) -> Result<Option<Dataset>, ApfsStorageError> {
        let opened = match File::open(directory) {
            Ok(opened) => opened,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io_error("open payload directory", directory, error)),
        };
        let source = cowshed_helper::host::mounted_dataset(&opened)
            .map_err(|error| io_error("read the mount at", directory, error))?;
        Ok(source
            .and_then(|name| Dataset::parse(&name).ok())
            .filter(|dataset| self.root.holds(dataset)))
    }

    /// The payload at `directory`: the dataset of this root mounted there, or, for a payload at
    /// home in a store that is not a dataset, the one its image path names when it exists.
    fn payload_at(&self, directory: &Path) -> Result<Dataset, ApfsStorageError> {
        if let Some(mounted) = self.mounted_at(directory)? {
            return Ok(mounted);
        }
        if let Some(home) = self.at_home(directory)? {
            return Ok(home);
        }
        Err(host(
            "no dataset of this cowshed root is mounted at",
            directory.display(),
        ))
    }

    /// The dataset the store path `image` names, when `image` is a directory inside the store
    /// and that dataset exists and is not mounted.
    fn at_home(&self, image: &Path) -> Result<Option<Dataset>, ApfsStorageError> {
        if !image.starts_with(&self.store_root) {
            return Ok(None);
        }
        if !fs::symlink_metadata(image).is_ok_and(|metadata| metadata.is_dir()) {
            return Ok(None);
        }
        let (_, name) = self.placed(image)?;
        if self.property(&name, "mounted").ok().as_deref() != Some("no") {
            return Ok(None);
        }
        Dataset::parse(&name)
            .map(Some)
            .map_err(|error| host(&name, error))
    }

    /// O(1) last-write observation for a ZFS dataset payload without walking its filesystem tree.
    ///
    /// Returns `(clock, dirty)`: `dirty` is `true` when `written > 0` on the dataset itself
    /// (bytes written since its latest snapshot, or since creation when it has no snapshots);
    /// `clock` is the newest snapshot `creation` with `written > 0` (or the dataset's `creation`).
    pub(super) fn written_clock(
        &self,
        directory: &Path,
    ) -> Result<(SystemTime, bool), ApfsStorageError> {
        let dataset = self.payload_at(directory)?;
        let listed = self.zfs(&[
            "list",
            "-H",
            "-p",
            "-t",
            "filesystem,snapshot",
            "-o",
            "name,creation,written",
            "-d",
            "1",
            dataset.as_str(),
        ])?;
        parse_zfs_written_clock(dataset.as_str(), &listed)
    }

    /// Whether a payload's dataset is mounted at `directory`.
    pub(super) fn is_mounted(&self, directory: &Path) -> Result<bool, ApfsStorageError> {
        Ok(self.mounted_at(directory)?.is_some())
    }

    /// The cap of the payload mounted at `directory`: its dataset's `refquota` in bytes, which
    /// `statfs` on the mountpoint reports as the filesystem's size. `None` for a dataset an
    /// operator left uncapped.
    pub(super) fn capacity(&self, directory: &Path) -> Result<Option<u64>, ApfsStorageError> {
        let dataset = self.payload_at(directory)?;
        let quota = self.property(dataset.as_str(), "refquota")?;
        let bytes = quota
            .parse::<u64>()
            .map_err(|error| host(format_args!("refquota {quota:?} of {dataset}"), error))?;
        Ok((bytes != 0).then_some(bytes))
    }

    /// Cap the payload mounted at `directory` at `bytes`, in place: a dataset's `refquota`
    /// changes while it is mounted and in use. ZFS refuses a cap below what the dataset holds.
    pub(super) fn set_capacity(
        &self,
        directory: &Path,
        bytes: u64,
    ) -> Result<(), ApfsStorageError> {
        let dataset = self.payload_at(directory)?;
        self.helper(&["set", dataset.as_str(), &format!("refquota={bytes}")])
    }

    /// Make an empty home payload at `directory`, which must not exist, capped at `refquota`
    /// bytes. Mounted once in `self.scratch` so the helper hands its root to this user, then
    /// left unmounted (`canmount=noauto`, `mountpoint=none`).
    pub(super) fn create(
        &self,
        directory: &Path,
        refquota: Option<u64>,
    ) -> Result<(), ApfsStorageError> {
        self.create_unmounted(directory, refquota, &self.scratch)
    }

    /// Clone the payload at `source` to a new unmounted home payload at `destination`, which must
    /// not exist: one snapshot of the source, transactionally atomic, and one clone of it
    /// (09_substrates.md, "The clone-origin dependency"). The clone keeps the source's
    /// `refquota`, which a clone does not inherit, and stays unmounted (`canmount=noauto`,
    /// `mountpoint=none`) until bound. A failed clone leaves neither.
    pub(super) fn clone_to(
        &self,
        source: &Path,
        destination: &Path,
    ) -> Result<(), ApfsStorageError> {
        let origin = self.payload_at(source)?;
        let name = self.named(destination)?;
        // One origin snapshot per clone, named for it (09_substrates.md, "The clone-origin
        // dependency").
        let fork = name.rsplit('/').next().unwrap_or_default();
        let snapshot = format!("{origin}@cowshed:fork-{fork}");
        let quota = self.property(origin.as_str(), "refquota")?;
        fs::create_dir(destination)
            .map_err(|error| io_error("create clone payload", destination, error))?;
        let quota = (quota != "0").then(|| format!("refquota={quota}"));
        let mut arguments = vec![
            "clone",
            snapshot.as_str(),
            name.as_str(),
            "canmount=noauto",
            "mountpoint=none",
        ];
        arguments.extend(quota.as_deref());
        let cloned = self
            .helper(&["snapshot", &snapshot])
            .and_then(|()| self.helper(&arguments));
        cloned.inspect_err(|_| {
            let _ = self.helper(&["destroy", &snapshot]);
            let _ = fs::remove_dir(destination);
        })
    }

    /// The dataset of this root whose `mountpoint` is `directory`, mounted or not.
    fn assigned_to(&self, directory: &Path) -> Result<Option<String>, ApfsStorageError> {
        let wanted = path_text(directory)?;
        let listed = self.zfs(&[
            "list",
            "-H",
            "-p",
            "-r",
            "-t",
            "filesystem",
            "-o",
            "name,mountpoint",
            self.root.dataset().as_str(),
        ])?;
        Ok(listed
            .lines()
            .filter_map(|line| line.split_once('\t'))
            .find_map(|(name, mountpoint)| (mountpoint == wanted).then(|| name.to_owned())))
    }

    /// The dataset that lost its mount at `directory`: the one of this root whose `mountpoint`
    /// is `directory` while nothing of this root is mounted there, as a pool import that mounted
    /// nothing or a `zfs unmount` leaves it. `None` while a payload is mounted there, and when no
    /// dataset has that mountpoint. A read: nothing is mounted.
    pub(super) fn lost_at(&self, directory: &Path) -> Result<Option<String>, ApfsStorageError> {
        if self.is_mounted(directory)? {
            return Ok(None);
        }
        self.assigned_to(directory)
    }

    /// Mount the dataset whose `mountpoint` is `directory`, when one of this root's has it and
    /// is not mounted: a mount lost to a reboot or a pool import that did not mount. Answers
    /// whether a payload is mounted there afterwards. `before_mount` runs right before the mount
    /// is issued, and only then: a workspace's heal advances its revision there.
    pub(super) fn remount(
        &self,
        directory: &Path,
        before_mount: &mut dyn FnMut() -> Result<(), ApfsStorageError>,
    ) -> Result<bool, ApfsStorageError> {
        if self.is_mounted(directory)? {
            return Ok(true);
        }
        let Some(dataset) = self.assigned_to(directory)? else {
            return Ok(false);
        };
        before_mount()?;
        self.helper(&["mount", &dataset])?;
        self.is_mounted(directory)
    }

    /// The snapshots of `dataset`, each with the clones that depend on it.
    fn snapshots(&self, dataset: &Dataset) -> Result<Vec<(String, Vec<String>)>, ApfsStorageError> {
        let listed = self.zfs(&[
            "list",
            "-H",
            "-p",
            "-d",
            "1",
            "-t",
            "snapshot",
            "-o",
            "name,clones",
            dataset.as_str(),
        ])?;
        Ok(listed
            .lines()
            .filter_map(|line| line.split_once('\t'))
            .map(|(name, clones)| {
                let clones = clones
                    .split(',')
                    .filter(|clone| !clone.is_empty() && *clone != "-")
                    .map(str::to_owned)
                    .collect();
                (name.to_owned(), clones)
            })
            .collect())
    }

    /// The datasets cloned from a snapshot of the payload at `directory` (home or mounted via
    /// mount-record symlink): its forks.
    pub(super) fn dependents(&self, directory: &Path) -> Result<Vec<String>, ApfsStorageError> {
        let place = match fs::symlink_metadata(directory) {
            Ok(metadata) if metadata.file_type().is_symlink() => fs::read_link(directory)
                .map_err(|error| io_error("read mount record", directory, error))?,
            _ => directory.to_owned(),
        };
        let dataset = self.payload_at(&place)?;
        Ok(self
            .snapshots(&dataset)?
            .into_iter()
            .flat_map(|(_, clones)| clones)
            .collect())
    }

    /// Destroy the containers of the project whose main payload is `main`, once it is being
    /// unbound and every payload of it is reclaimed: `ws`, `build` and the `.`-named containers in
    /// them (`.trash`, `.deleting`), then the project's own, then its owner's when no other
    /// project is left in it. Deepest first, each with a plain `destroy`, so ZFS itself refuses one
    /// that still holds anything; a dataset or snapshot below the project that is no container
    /// refuses before anything goes, named.
    pub(super) fn destroy_project_containers(&self, main: &Path) -> Result<(), ApfsStorageError> {
        let (containers, _) = self.placed(main)?;
        let [.., owner, project] = containers.as_slice() else {
            return Err(host("no project container above", main.display()));
        };
        if !self.exists(project) {
            return Ok(());
        }
        let listed = self.zfs(&["list", "-H", "-r", "-t", "all", "-o", "name", project])?;
        let mut names = listed.lines().collect::<Vec<_>>();
        let payloads = names
            .iter()
            .filter(|name| !is_project_container(project, name))
            .copied()
            .collect::<Vec<_>>();
        if !payloads.is_empty() {
            return Err(host(
                format_args!("{project} still holds what is no container"),
                payloads.join(", "),
            ));
        }
        names.sort_by_key(|name| std::cmp::Reverse(name.matches('/').count()));
        for name in names {
            self.helper(&["destroy", name])?;
        }
        let siblings = self.zfs(&["list", "-H", "-d", "1", "-o", "name", owner])?;
        if siblings.lines().all(|name| name == owner) {
            self.helper(&["destroy", owner])?;
        }
        Ok(())
    }
    /// Destroy the payload at `directory` and remove the directory: its dataset, the snapshots it
    /// holds and then its origin snapshot, clone before origin (09_substrates.md). A build dataset
    /// whose snapshot is another's origin first hands its lineage to that clone by `zfs promote`
    /// (01b_zfs.md, "Retiring a build dataset"). A workspace dataset is never promoted over, so
    /// one that still has a fork is kept, mounted as it was, and the answer is `None`; otherwise
    /// it is the bytes the dataset held (`used`), read before it went. When the destroyed dataset
    /// was the last child of a `.deleting` container (`build/.deleting` or `ws/.deleting`), that
    /// empty container is destroyed too.
    pub(crate) fn destroy(&self, directory: &Path) -> Result<Option<u64>, ApfsStorageError> {
        let dataset = self.payload_at(directory)?;
        // Any dataset in the project's `build` container, a released one in `build/.deleting`
        // included.
        let build = dataset
            .as_str()
            .strip_prefix(self.root.dataset().as_str())
            .is_some_and(|below| below.split('/').nth(4) == Some("build"));
        if build {
            // Each promote takes the promoted clone's origin and every older snapshot with it, so
            // one pass per remaining pinned snapshot ends with none.
            while let Some(clone) = self
                .snapshots(&dataset)?
                .into_iter()
                .find_map(|(_, clones)| clones.into_iter().next())
            {
                self.helper(&["promote", &clone])?;
            }
        }
        let snapshots = self.snapshots(&dataset)?;
        if snapshots.iter().any(|(_, clones)| !clones.is_empty()) {
            return Ok(None);
        }
        // Read after any promote: a promoted-over dataset is now a clone of its former clone.
        let origin = self.property(dataset.as_str(), "origin")?;
        let used = self.property(dataset.as_str(), "used")?;
        let used = used
            .parse()
            .map_err(|error| host(format_args!("`used` of {dataset} is {used:?}"), error))?;
        if self.property(dataset.as_str(), "mounted")? == "yes" {
            self.helper_for_dataset(
                directory,
                dataset.as_str(),
                "unmounted",
                &["unmount", dataset.as_str(), "--force"],
            )?;
        }
        for (snapshot, _) in &snapshots {
            self.helper_for_dataset(
                directory,
                dataset.as_str(),
                "destroyed",
                &["destroy", snapshot],
            )?;
        }
        self.helper_for_dataset(
            directory,
            dataset.as_str(),
            "destroyed",
            &["destroy", dataset.as_str()],
        )?;
        if origin != "-" {
            // Deferred: an origin another clone still depends on goes with its last clone.
            self.helper(&["destroy", &origin, "--defer"])?;
        }
        self.prune_empty_deleting_container(dataset.as_str());
        fs::remove_dir(directory).map_err(|error| {
            io_error("remove a destroyed payload's directory", directory, error)
        })?;
        Ok(Some(used))
    }

    /// If `dataset`'s parent is a `.deleting` container (`.../build/.deleting` or
    /// `.../ws/.deleting`) and now holds no children, destroy that empty container so `zfs list`
    /// stays clean. Best-effort: a concurrent release creating a child races harmlessly.
    fn prune_empty_deleting_container(&self, dataset: &str) {
        let Some((parent, _)) = dataset.rsplit_once('/') else {
            return;
        };
        if !parent.ends_with("/.deleting") {
            return;
        }
        let Ok(children) = self.zfs(&["list", "-H", "-d", "1", "-o", "name", parent]) else {
            return;
        };
        if children.lines().all(|name| name == parent) {
            let _ = self.helper(&["destroy", parent]);
        }
    }

    /// Send any legacy dataset still mounted inside `store_root` (e.g. an older `build/<id>.dmg`
    /// seed mounted at home) back to unmounted (`canmount=noauto`, `mountpoint=none`). Returns
    /// how many datasets were tidied.
    pub(crate) fn unmount_store_homed_datasets(&self) -> Result<usize, ApfsStorageError> {
        let projects = format!("{}/projects", self.root.dataset().as_str());
        if !self.exists(&projects) {
            return Ok(0);
        }
        let store_prefix = format!("{}/", path_text(&self.store_root)?.trim_end_matches('/'));
        let listed = self.zfs(&[
            "list",
            "-H",
            "-p",
            "-r",
            "-t",
            "filesystem",
            "-o",
            "name,mountpoint",
            &projects,
        ])?;
        let mut tidied = 0;
        for line in listed.lines() {
            let Some((name, mountpoint)) = line.split_once('\t') else {
                continue;
            };
            if mountpoint.starts_with(&store_prefix) {
                self.send_home(name, false)?;
                tidied += 1;
            }
        }
        Ok(tidied)
    }
}

/// The unified mount protocol over ZFS datasets. The record is the directory store's: while a
/// payload is mounted its store entry is a symlink naming its bind place, and while it is home
/// its store entry is an empty directory and its dataset, the one that path names, is unmounted
/// with `mountpoint=none` and `canmount=noauto`. A move writes the new record beside the store
/// entry (its move sibling) first, then moves the dataset, then lets the record take the store
/// entry's place; the kernel's mount table decides a move a crash interrupted.
impl ZfsPayloads {
    /// Make the empty home payload at `image`, capped at `refquota` bytes: created mounted once in
    /// `scratch`, where the helper hands its root to this user, then sent home.
    fn create_unmounted(
        &self,
        image: &Path,
        refquota: Option<u64>,
        scratch: &Path,
    ) -> Result<(), ApfsStorageError> {
        let name = self.named(image)?;
        fs::create_dir(image).map_err(|error| io_error("create payload", image, error))?;
        let leaf = name.rsplit('/').next().unwrap_or_default();
        let handover = scratch.join(format!("{leaf}-{}", uuid::Uuid::new_v4().simple()));
        let made = fs::create_dir_all(&handover)
            .map_err(|error| io_error("create a new dataset's handover place", &handover, error))
            .and_then(|()| {
                let mountpoint = format!("mountpoint={}", path_text(&handover)?);
                let quota = refquota.map(|bytes| format!("refquota={bytes}"));
                let mut arguments = vec!["create", name.as_str(), mountpoint.as_str()];
                arguments.extend(quota.as_deref());
                self.helper(&arguments)
            })
            .and_then(|()| self.send_home(&name, false));
        let cleared = fs::remove_dir(&handover);
        if scratch
            .file_name()
            .is_some_and(|dir| dir == HANDOVER_DIRECTORY)
        {
            let _ = fs::remove_dir(scratch);
        }
        if let Err(primary) = made {
            if self.exists(&name) {
                let _ = self.helper(&["destroy", &name]);
            }
            let _ = fs::remove_dir(image);
            return Err(primary);
        }
        cleared.map_err(|error| io_error("clear a new dataset's handover place", &handover, error))
    }

    /// Unmount `dataset`, out from under whoever holds it when `force`, and keep it unmountable
    /// where it is: home.
    fn send_home(&self, dataset: &str, force: bool) -> Result<(), ApfsStorageError> {
        if self.property(dataset, "mounted")? == "yes" {
            let mut arguments = vec!["unmount", dataset];
            arguments.extend(force.then_some("--force"));
            self.helper(&arguments)?;
        }
        self.helper(&["set", dataset, "canmount=noauto", "mountpoint=none"])
    }

    /// Mount `dataset` at `mount_point`, made when absent.
    fn mount_at(&self, dataset: &str, mount_point: &Path) -> Result<(), ApfsStorageError> {
        match fs::create_dir(mount_point) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(io_error("create mountpoint", mount_point, error)),
        }
        let mountpoint = format!("mountpoint={}", path_text(mount_point)?);
        self.helper(&["set", dataset, "canmount=on", &mountpoint])?;
        // Setting the property mounts a dataset that may mount; one already mounted remounts.
        if !self.is_mounted(mount_point)? {
            self.helper(&["mount", dataset])?;
        }
        Ok(())
    }

    /// Where `image`'s payload is, after completing a move a crash interrupted and mounting a
    /// dataset a reboot left unmounted. Any legacy dataset still mounted at `image` is sent home
    /// (`canmount=noauto`, `mountpoint=none`).
    pub(super) fn settle(
        &self,
        image: &Path,
        before_mount: &mut dyn FnMut() -> Result<(), ApfsStorageError>,
    ) -> Result<Payload, ApfsStorageError> {
        let sibling = move_sibling(image);
        let metadata = match fs::symlink_metadata(image) {
            Ok(metadata) => Some(metadata),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(io_error("inspect payload", image, error)),
        };
        if let Some(metadata) = &metadata
            && metadata.file_type().is_symlink()
        {
            let mount_point = fs::read_link(image)
                .map_err(|error| io_error("read mount record", image, error))?;
            if !mount_point.is_absolute() {
                return Err(host(
                    "a mount record names a relative path",
                    image.display(),
                ));
            }
            return if self.remount(&mount_point, before_mount)? {
                Ok(Payload::Mounted(mount_point))
            } else {
                Err(host(
                    format_args!(
                        "mount record {} names a mountpoint no dataset has",
                        image.display()
                    ),
                    mount_point.display(),
                ))
            };
        }
        if metadata.as_ref().is_some_and(|metadata| !metadata.is_dir()) {
            return Err(host(
                "payload is neither a home record nor a mount record",
                image.display(),
            ));
        }
        let (_, name) = self.placed(image)?;
        // A record waiting beside the image path names where a move in flight was taking the
        // payload: it is there when the dataset is mounted there.
        if mount_point_state(&sibling)? == MountPointState::Link {
            let mount_point = fs::read_link(&sibling)
                .map_err(|error| io_error("read mount record", &sibling, error))?;
            if self.is_mounted(&mount_point)? {
                if metadata.is_some() {
                    fs::remove_dir(image)
                        .map_err(|error| io_error("clear a moved payload's home", image, error))?;
                }
                fs::rename(&sibling, image)
                    .map_err(|error| io_error("record mount", image, error))?;
                sync_parent_path(image)?;
                return Ok(Payload::Mounted(mount_point));
            }
        }
        if !self.exists(&name) {
            return Err(host(
                "no dataset is named by the payload at",
                image.display(),
            ));
        }
        // Anything else is home: the dataset goes, or stays, unmounted and unmountable, and the
        // image path is its home record again.
        self.send_home(&name, false)?;
        if metadata.is_none() {
            fs::create_dir(image)
                .map_err(|error| io_error("restore a payload's home", image, error))?;
        }
        if mount_point_state(&sibling)? == MountPointState::Link {
            clear_move_sibling(&sibling)?;
        }
        sync_parent_path(image)?;
        Ok(Payload::Home)
    }

    /// Mount the home payload `image` at `mount_point`, a vacant or absent path the caller
    /// checked.
    pub(super) fn bind(&self, image: &Path, mount_point: &Path) -> Result<(), ApfsStorageError> {
        let dataset = self.payload_at(image)?;
        if self.is_mounted(image)? {
            self.send_home(dataset.as_str(), false)?;
        }
        let sibling = move_sibling(image);
        clear_move_sibling(&sibling)?;
        std::os::unix::fs::symlink(mount_point, &sibling)
            .map_err(|error| io_error("create mount record", &sibling, error))?;
        if let Err(primary) = self.mount_at(dataset.as_str(), mount_point) {
            let back = self.send_home(dataset.as_str(), false);
            return combine_cleanup(
                "mount payload",
                primary,
                back.and_then(|()| {
                    fs::remove_file(&sibling)
                        .map_err(|error| io_error("remove unused mount record", &sibling, error))
                }),
            );
        }
        fs::remove_dir(image)
            .map_err(|error| io_error("clear a mounted payload's home", image, error))?;
        fs::rename(&sibling, image).map_err(|error| io_error("record mount", image, error))?;
        sync_parent_path(image)
    }

    /// Bring the payload mounted at `mount_point` home to `image` (`canmount=noauto`,
    /// `mountpoint=none`) and leave the empty directory an unmounted mountpoint is.
    pub(super) fn move_home(
        &self,
        image: &Path,
        mount_point: &Path,
        force: bool,
    ) -> Result<(), ApfsStorageError> {
        let dataset = self.payload_at(mount_point)?;
        let sibling = move_sibling(image);
        clear_move_sibling(&sibling)?;
        fs::rename(image, &sibling)
            .map_err(|error| io_error("set a mount record aside", image, error))?;
        if let Err(primary) = self.send_home(dataset.as_str(), force) {
            let rollback = fs::rename(&sibling, image)
                .map_err(|error| io_error("restore mount record", image, error));
            return combine_cleanup("unmount payload", primary, rollback);
        }
        fs::create_dir(image)
            .map_err(|error| io_error("restore a payload's home", image, error))?;
        fs::remove_file(&sibling)
            .map_err(|error| io_error("remove released mount record", &sibling, error))?;
        sync_parent_path(image)
    }

    /// Move the home payload at `from` to `to`, which must not exist: what a rename is to a
    /// directory payload. The dataset takes the name of its new place while unmounted, then its
    /// empty home placeholder moves to `to`.
    pub(super) fn rename(&self, from: &Path, to: &Path) -> Result<(), ApfsStorageError> {
        if fs::symlink_metadata(to).is_ok() {
            return Err(host("a payload's new place already exists", to.display()));
        }
        let dataset = self.payload_at(from)?;
        if self.property(dataset.as_str(), "mounted")? == "yes" {
            self.send_home(dataset.as_str(), false)?;
        }
        let renamed = self.named(to)?;
        self.rename_dataset(from, dataset.as_str(), &renamed)?;
        fs::rename(from, to).map_err(|error| io_error("move a payload's home", from, error))?;
        sync_parent_path(to)?;
        sync_parent_path(from)
    }

    /// Give `dataset` the name `renamed`, and its fork's origin snapshot the fork's new name,
    /// which leaves the old name free for the next fork of that name.
    fn rename_dataset(
        &self,
        payload: &Path,
        dataset: &str,
        renamed: &str,
    ) -> Result<(), ApfsStorageError> {
        if dataset == renamed {
            return Ok(());
        }
        self.helper_for_dataset(payload, dataset, "renamed", &["rename", dataset, renamed])?;
        let leaf = |name: &str| name.rsplit('/').next().unwrap_or_default().to_owned();
        let origin = self.property(renamed, "origin")?;
        if let Some((source, snapshot)) = origin.split_once('@')
            && snapshot == format!("cowshed:fork-{}", leaf(dataset))
        {
            let followed = format!("{source}@cowshed:fork-{}", leaf(renamed));
            self.helper_for_dataset(payload, renamed, "renamed", &["rename", &origin, &followed])?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod laws;

fn parse_zfs_written_clock(
    dataset: &str,
    listed: &str,
) -> Result<(SystemTime, bool), ApfsStorageError> {
    let mut fs_creation: Option<SystemTime> = None;
    let mut dirty = false;
    let mut latest_snap: Option<SystemTime> = None;
    let snap_prefix = format!("{dataset}@");

    for line in listed.lines().filter(|line| !line.is_empty()) {
        let mut columns = line.split('\t');
        let (Some(name), Some(creation_raw), Some(written_raw), None) = (
            columns.next(),
            columns.next(),
            columns.next(),
            columns.next(),
        ) else {
            return Err(host("unexpected zfs list output for written clock", line));
        };
        let creation_secs = creation_raw.parse::<u64>().map_err(|error| {
            host(
                "invalid zfs creation timestamp",
                format!("{creation_raw}: {error}"),
            )
        })?;
        let written_bytes = written_raw.parse::<u64>().map_err(|error| {
            host(
                "invalid zfs written byte count",
                format!("{written_raw}: {error}"),
            )
        })?;
        let creation = SystemTime::UNIX_EPOCH + Duration::from_secs(creation_secs);
        if name == dataset {
            fs_creation = Some(creation);
            dirty = written_bytes > 0;
        } else if name.starts_with(&snap_prefix) && written_bytes > 0 {
            latest_snap = Some(latest_snap.map_or(creation, |prev| prev.max(creation)));
        }
    }

    let base = fs_creation.ok_or_else(|| {
        host(
            "zfs list omitted dataset when reading written clock",
            dataset,
        )
    })?;
    Ok((latest_snap.map_or(base, |snap| snap.max(base)), dirty))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_zfs_written_clock_reports_dirty_and_latest_written_snapshot() {
        let dataset = "z/cowshed/projects/o/r/build/abc";
        let clean = format!(
            "{dataset}\t1700000000\t0\n{dataset}@cowshed:fork-1\t1700000100\t4096\n{dataset}@cowshed:fork-2\t1700000200\t0\n"
        );
        let (clock, dirty) = parse_zfs_written_clock(dataset, &clean).unwrap();
        assert!(!dirty);
        assert_eq!(
            clock,
            SystemTime::UNIX_EPOCH + Duration::from_secs(1700000100)
        );

        let dirty_out =
            format!("{dataset}\t1700000000\t8192\n{dataset}@cowshed:fork-1\t1700000100\t4096\n");
        let (clock2, dirty2) = parse_zfs_written_clock(dataset, &dirty_out).unwrap();
        assert!(dirty2);
        assert_eq!(
            clock2,
            SystemTime::UNIX_EPOCH + Duration::from_secs(1700000100)
        );
    }

    /// A project's main dataset names its cowshed root, and only a main dataset does; a lost
    /// mount is found by the exact mountpoint ZFS holds for it.
    #[test]
    fn a_projects_main_dataset_names_its_root() {
        for (dataset, root) in [
            (
                "tank/cowshed/projects/acme/widget/main",
                Some("tank/cowshed"),
            ),
            (
                "tank/a/b/cowshed/projects/acme/widget/main",
                Some("tank/a/b/cowshed"),
            ),
            ("tank/cowshed/projects/acme/widget/ws/raven", None),
            ("tank/cowshed/projects/acme/widget", None),
            ("tank/other/projects/acme/widget/main", None),
            ("tank/cowshed/store", None),
            ("main", None),
        ] {
            assert_eq!(
                root_of_main(dataset).map(|root| root.dataset().as_str().to_owned()),
                root.map(str::to_owned),
                "{dataset}"
            );
        }
        let listed = "tank/cowshed\tnone\n\
                      tank/cowshed/projects/acme/widget/main\t/Users/u/widget\n\
                      tank/cowshed/projects/acme/widget/ws/raven\t/Users/u/widget-raven\n";
        assert_eq!(
            assigned_in(listed, "/Users/u/widget"),
            Some("tank/cowshed/projects/acme/widget/main")
        );
        assert_eq!(assigned_in(listed, "/Users/u"), None);
        assert_eq!(assigned_in(listed, "none"), Some("tank/cowshed"));
        // `zfs get -H -o name,value,source cowshed:owner`: only an owner set on the root itself
        // makes it one; a dataset named `cowshed` that inherits its owner from a root above it is a
        // dataset of that root, never a second root.
        let owners = "tank/cowshed\t501\tlocal\ntank/x/cowshed\t502\tlocal\ntank/y/cowshed\t-\t-\n\
                      tank/cowshed/store\t501\tinherited from tank/cowshed\ntank/z\t501\tlocal\n\
                      tank/cowshed/projects/t/unowned/cowshed\t501\tinherited from tank/cowshed\n\
                      tank/r/cowshed\t501\treceived\n";
        let names = |uid| {
            serving_roots(owners, uid)
                .iter()
                .map(|root| root.dataset().to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(501), ["tank/cowshed"]);
        assert!(names(500).is_empty());
    }

    /// A project no root serves is refused naming the user, with the command that makes a root;
    /// one several roots would serve is refused naming each.
    #[test]
    fn an_unserved_project_names_the_user_and_every_root() {
        let roots = ["tank/cowshed", "tank/b/cowshed"].map(|name| Root::parse(name).unwrap());
        assert_eq!(
            ApfsStorageError::from(Unserved::NoRoot { uid: 501 }).to_string(),
            ApfsStorageError::Host(
                "no cowshed ZFS root names uid 501 as its owner: whoever administers a pool \
                 creates one: zfs create -o mountpoint=none -o cowshed:owner=501 <pool>/cowshed"
                    .to_owned()
            )
            .to_string()
        );
        assert_eq!(
            ApfsStorageError::from(Unserved::Several {
                uid: 501,
                roots: roots.to_vec(),
            })
            .to_string(),
            ApfsStorageError::Host(
                "several cowshed ZFS roots name uid 501 as their owner: tank/cowshed, tank/b/cowshed"
                    .to_owned()
            )
            .to_string()
        );
    }

    #[test]
    fn the_helper_elevates_itself_only_when_it_is_setuid_root() {
        for (owner, mode, expected) in [
            (0, 0o104755, Elevation::Setuid),
            (0, 0o100755, Elevation::Sudo),
            (1000, 0o104755, Elevation::Sudo),
            (1000, 0o100755, Elevation::Sudo),
        ] {
            assert_eq!(elevation(owner, mode), expected, "{owner} {mode:o}");
        }
    }

    #[test]
    fn a_helper_that_elevates_itself_serves_before_one_sudo_must_admit() {
        use Elevation::{Setuid, Sudo};
        type Case<'a> = (&'a [(&'a str, Elevation)], Option<&'a str>);
        let cases: [Case<'_>; 6] = [
            (&[], None),
            (&[("beside", Sudo)], Some("beside")),
            (&[("beside", Setuid)], Some("beside")),
            // An administrator's setuid install on `PATH` needs no sudoers entry, so it serves
            // although the user's own install comes first.
            (&[("beside", Sudo), ("wrappers", Setuid)], Some("wrappers")),
            (&[("beside", Sudo), ("usr", Sudo)], Some("beside")),
            (
                &[("beside", Sudo), ("wrappers", Setuid), ("usr", Setuid)],
                Some("wrappers"),
            ),
        ];
        for (candidates, expected) in cases {
            assert_eq!(
                choose_helper(candidates.iter().copied()),
                expected,
                "{candidates:?}"
            );
        }
    }

    /// A project's unbinding destroys its containers and nothing else: no payload, retired or
    /// not, and no snapshot.
    #[test]
    fn only_a_projects_containers_are_released_with_it() {
        let project = "tank/cowshed/projects/acme/widget";
        for container in [
            "",
            "/ws",
            "/build",
            "/ws/.trash",
            "/build/.trash",
            "/build/.deleting",
        ] {
            assert!(super::is_project_container(
                project,
                &format!("{project}{container}")
            ));
        }
        for payload in [
            "/main",
            "/ws/raven",
            "/build/0a1b",
            "/ws/.trash/raven-1",
            "/build/.trash/0a1b",
            "/main@cowshed:fork-raven",
            "/ws@x",
            "-other",
        ] {
            assert!(!super::is_project_container(
                project,
                &format!("{project}{payload}")
            ));
        }
        assert!(!super::is_project_container(
            project,
            "tank/cowshed/projects/acme"
        ));
    }
    #[test]
    fn a_dataset_is_named_for_its_payloads_place_in_the_project() {
        for (relative, expected) in [
            ("main.dmg", Some("main")),
            ("sessions/raven.dmg", Some("ws/raven")),
            ("sessions/.trash/raven-1f.dmg", Some("ws/.trash/raven-1f")),
            (
                "sessions/.deleting/reclaimed-2a.dmg",
                Some("ws/.deleting/reclaimed-2a"),
            ),
            (".staging/main.dmg", Some(".staging/main")),
            ("build/7.dmg", Some("build/7")),
            ("build/.deleting/7.dmg", Some("build/.deleting/7")),
            ("sessions/raven", None),
            ("sessions/.dmg", None),
            ("", None),
        ] {
            assert_eq!(
                place_name(Path::new(relative))
                    .map(|parts| parts.join("/"))
                    .as_deref(),
                expected,
                "{relative}"
            );
        }
        assert_eq!(dataset_component("acme%2Fwidget"), "acme:2Fwidget");
    }

    /// A host with no `zfs` reports no assigned dataset without trying to spawn `zfs`.
    #[test]
    fn no_zfs_installed_reports_no_assigned_dataset_without_running_zfs() {
        assert_eq!(
            assigned_to_with(Path::new("/tmp/main"), false, || {
                panic!("assigned_to must not invoke zfs when zfs is not installed");
            })
            .unwrap(),
            None
        );
        let listed = "tank/cowshed/projects/acme/widget/main\t/Users/u/widget\n";
        assert_eq!(
            assigned_to_with(Path::new("/Users/u/widget"), true, || Ok(listed.to_owned())).unwrap(),
            Some("tank/cowshed/projects/acme/widget/main".to_owned())
        );
        assert_eq!(
            assigned_to_with(Path::new("/Users/u/other"), true, || Ok(listed.to_owned())).unwrap(),
            None
        );

        let scratch = crate::temp_root::TempRoot::new_in(&std::env::temp_dir(), "zfs-in");
        assert!(!zfs_in(""));
        assert!(!zfs_in(scratch.to_str().unwrap()));
        fs::write(scratch.join("zfs"), b"").unwrap();
        assert!(zfs_in(scratch.to_str().unwrap()));
    }

    /// OpenZFS `dataset is busy` detection, Linux `/proc/<pid>/mountinfo` private vs. slave
    /// attribution, and substrate-neutral host error formatting.
    #[test]
    fn zfs_busy_mountinfo_attribution_distinguishes_private_and_slave_mounts() {
        assert!(is_zfs_busy_stderr(
            "cowshed-helper: `zfs destroy tank/cowshed/projects/acme/widget/ws/foo` failed (exit status: 1): cannot destroy 'tank/cowshed/projects/acme/widget/ws/foo': dataset is busy"
        ));
        assert!(!is_zfs_busy_stderr("dataset does not exist"));

        let target = "z/cowshed/projects/acme/widget/ws/topic";
        let private_mountinfo = "5728 5727 0:57 / / rw,noatime - zfs z/root rw,xattr
6563 6007 0:177 / /mnt/cowshed/acme/widget/topic\\040copy rw,noatime - zfs z/cowshed/projects/acme/widget/ws/topic rw,xattr,noacl
";
        assert_eq!(
            find_zfs_mount_in_mountinfo(private_mountinfo, target),
            Some((PathBuf::from("/mnt/cowshed/acme/widget/topic copy"), false))
        );

        let slave_mountinfo = "6563 6007 0:177 / /mnt/cowshed/acme/widget/topic rw,noatime master:1253 - zfs z/cowshed/projects/acme/widget/ws/topic rw,xattr,noacl
";
        assert_eq!(
            find_zfs_mount_in_mountinfo(slave_mountinfo, target),
            Some((PathBuf::from("/mnt/cowshed/acme/widget/topic"), true))
        );

        assert_eq!(
            choose_namespace_representative(&[
                (264508, "bash -s -- d1834fd5 fix/review".to_owned()),
                (275154, "bash /opt/ci-worker/bin/gate.sh full".to_owned()),
            ]),
            Some((275154, "bash /opt/ci-worker/bin/gate.sh full".to_owned()))
        );

        let host_err = ApfsStorageError::Host("zfs failed".to_owned()).to_string();
        assert_eq!(host_err, "storage host operation failed: zfs failed");
        assert!(!host_err.contains("APFS"));
    }
}
