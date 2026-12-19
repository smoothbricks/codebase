use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::ThreadId;

use async_trait::async_trait;
use cowshed_core::storage::bootstrap::*;
use cowshed_core::storage::fstab::FstabPin;
use proptest::prelude::*;

fn apfs_evidence() -> StatFsEvidence {
    StatFsEvidence::Apfs {
        mount_source: PathBuf::from("/dev/disk3s1"),
        container: Some("disk3".to_owned()),
    }
}

fn explicit_zfs(parent: &str) -> SubstrateConfig {
    parse_cowshed_config(&format!(
        "[substrate]\nkind = \"zfs\"\nparent = \"{parent}\"\n"
    ))
    .unwrap()
    .substrate()
    .unwrap()
    .clone()
}

fn absent_apfs_storage() -> BootstrapEvidence {
    BootstrapEvidence::Apfs {
        store: ExistingStorage::Absent,
        caches: ExistingStorage::Absent,
    }
}

/// The root `tank/cowshed` as its administrator made it, with nothing of cowshed's below it yet.
fn absent_zfs_storage() -> BootstrapEvidence {
    BootstrapEvidence::Zfs {
        root: ExistingStorage::mounted_valid("tank/cowshed"),
        store: ExistingStorage::Absent,
        caches: ExistingStorage::Absent,
        projects: Box::new(ExistingStorage::Absent),
    }
}

fn mounted_apfs_storage() -> BootstrapEvidence {
    BootstrapEvidence::Apfs {
        store: ExistingStorage::mounted_valid("disk8s7"),
        caches: ExistingStorage::mounted_valid("disk8s8"),
    }
}

fn mounted_zfs_storage(pool: &str) -> BootstrapEvidence {
    BootstrapEvidence::Zfs {
        root: ExistingStorage::mounted_valid(format!("{pool}/cowshed")),
        store: ExistingStorage::mounted_valid(format!("{pool}/cowshed/store")),
        caches: ExistingStorage::mounted_valid(format!("{pool}/cowshed/caches")),
        projects: Box::new(ExistingStorage::existing_unmounted(
            format!("{pool}/cowshed/projects"),
            VolumeMarker::new(VolumeRole::Projects, SubstrateKind::Zfs),
        )),
    }
}

fn selected_zfs(pool: &str) -> SelectedSubstrate {
    select_substrate(
        StatFsEvidence::Other {
            fs_type: "ext4".to_owned(),
        },
        Some(&explicit_zfs(pool)),
    )
    .unwrap()
}

fn mutates_host(operation: &HostOperation) -> bool {
    matches!(
        operation,
        HostOperation::EnsureDirectory(_)
            | HostOperation::EnsureOwnedDirectory { .. }
            | HostOperation::ReclaimMountpoint(_)
            | HostOperation::MountApfsVolume { .. }
            | HostOperation::ProvisionApfsVolumes { .. }
            | HostOperation::RunCommand(_)
            | HostOperation::WriteMarkerAtomic { .. }
    )
}

fn command_line(operation: &HostOperation) -> Option<String> {
    match operation {
        HostOperation::RunCommand(command) => Some(
            std::iter::once(command.program().to_owned())
                .chain(command.args().iter().cloned())
                .collect::<Vec<_>>()
                .join(" "),
        ),
        HostOperation::MountApfsVolume { mountpoint, volume } => {
            let VolumeRef::ExistingExact(identifier) = volume;
            Some(format!(
                "/usr/sbin/diskutil mount -nobrowse -mountPoint {} {identifier}",
                mountpoint.display()
            ))
        }
        _ => None,
    }
}

#[test]
fn cowshed_config_parser_accepts_only_complete_known_sections() {
    let config = parse_cowshed_config(
        "# project settings\n[substrate] # deliberate override\nkind = \"zfs\"\nparent = \"tank/dev\" # no scan\n",
    )
    .unwrap();
    assert_eq!(config.substrate().unwrap().parent(), "tank/dev");

    for section in ["repository", "devenv"] {
        // Cowshed has no devenv backend: a project activates devenv through its own `.envrc`.
        let error = parse_cowshed_config(&format!("[{section}]\nname = \"widget\"\n")).unwrap_err();
        assert!(
            matches!(
                &error,
                ConfigError::Malformed { line: Some(1), message }
                    if message.contains(&format!("unknown field `{section}`"))
            ),
            "{error}"
        );
    }
    let invalid = [
        ("[substrate]\nparent = \"tank\"\n", "missing field `kind`"),
        ("[substrate]\nkind = \"zfs\"\n", "missing field `parent`"),
        (
            "[substrate]\nkind = \"apfs\"\nparent = \"tank\"\n",
            "at line 2: unknown variant `apfs`, expected `zfs`",
        ),
        (
            "[substrate]\nkind = \"zfs\"\nparent = \"tank/child dataset\"\n",
            "invalid ZFS parent dataset",
        ),
        (
            "[substrate]\nkind = \"zfs\"\nparent = \"tank\"\npool = \"tank\"\n",
            "at line 4: unknown field `pool`",
        ),
        (
            "[substrate]\nkind = \"zfs\"\nkind = \"zfs\"\nparent = \"tank\"\n",
            "at line 3: duplicate key",
        ),
        (
            "[substrate]\nkind = \"zfs\"\nparent = tank\n",
            "malformed configuration at line 3",
        ),
        (
            "[substrate]\nkind = \"zfs\"\nparent = \"tank\"\n[substrate]\nkind = \"zfs\"\nparent = \"tank\"\n",
            "at line 4: duplicate key",
        ),
        ("top = \"level\"\n", "at line 1: unknown field `top`"),
    ];
    for (source, message) in invalid {
        let error = parse_cowshed_config(source).unwrap_err();
        assert!(error.to_string().contains(message), "{source:?}: {error}");
    }
    for source in [
        "[substrate]\nmalformed\n",
        "[substrate]\nkind = \"zfs\nparent = \"tank\"\n",
        "[substrate]\nkind = zfs\"\nparent = \"tank\"\n",
    ] {
        assert!(
            matches!(
                parse_cowshed_config(source),
                Err(ConfigError::Malformed { line: Some(2), .. })
            ),
            "{source:?}"
        );
    }
    // A `#` inside a string is part of it, not a comment.
    for (source, kind) in [
        (
            "[substrate]\nkind = \"z#fs\" # outside comment\nparent = \"tank\"\n",
            "z#fs",
        ),
        (
            r##"[substrate]
kind = "z\"#fs" # outside comment
parent = "tank"
"##,
            "z\"#fs",
        ),
    ] {
        let error = parse_cowshed_config(source).unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("unknown variant `{kind}`")),
            "{error}"
        );
    }
    for pool in ["1tank", "-tank", "1tank/dev"] {
        assert!(matches!(
            parse_cowshed_config(&format!(
                "[substrate]\nkind = \"zfs\"\nparent = \"{pool}\"\n"
            )),
            Err(ConfigError::InvalidParent(DatasetNameError::InvalidPool))
        ));
    }
    // The parent is the pool or any dataset in it, in the helper's own grammar.
    for dataset in ["tank//dev", "tank/..", "tank/dev@snap", "tank/-r", "tank/"] {
        assert!(matches!(
            parse_cowshed_config(&format!("[substrate]\nkind = \"zfs\"\nparent = \"{dataset}\"\n")),
            Err(ConfigError::InvalidParent(DatasetNameError::InvalidDataset(name))) if name == dataset
        ));
    }
}

/// `.cowshed.toml` is TOML: an array may span lines, end in a comma and carry comments between
/// its entries, and a literal string is a string. Each entry error names its own line.
#[test]
fn cowshed_config_arrays_follow_the_toml_grammar() {
    use cowshed_core::capabilities::{BuildStatePath, DeclaredState};
    let config = parse_cowshed_config(
        r#"[sandbox]
deny = [
  ".runtime", # runtime secrets
  'a/./b',
]

[build]
state = [
  # an upstream checkout and its build tree
  "vendor/upstream",
  "tools/.pin",

]

[caches]
home = [ ".cache/ttsc",
         "Library/Caches/tool", ]
"#,
    )
    .unwrap();
    assert_eq!(
        config.sandbox_deny(),
        [PathBuf::from(".runtime"), PathBuf::from("a/b")]
    );
    assert_eq!(
        config.build_state(),
        [
            DeclaredState::Path(BuildStatePath::declared("tools/.pin").unwrap()),
            DeclaredState::Path(BuildStatePath::declared("vendor/upstream").unwrap()),
        ]
    );
    assert_eq!(
        config.caches_home(),
        [
            PathBuf::from(".cache/ttsc"),
            PathBuf::from("Library/Caches/tool")
        ]
    );

    let invalid = [
        (
            "[build]\nstate = [\n  \"vendor\",\n  \"/abs\",\n]\n",
            "[build] state entry \"/abs\" at line 4 must be a nonempty normalized checkout-relative path",
        ),
        (
            "[build]\nstate = [\n  \"a\",\n  # nested\n  \"a/b\",\n]\n",
            "[build] state at line 5 declares a/b inside a",
        ),
        (
            "[caches]\nhome = [\n  \".cache/ok\",\n  \"../other-user\",\n]\n",
            "[caches] home entry \"../other-user\" at line 4 must be a non-empty HOME-relative path",
        ),
        (
            "[build]\nstate = [\n  \"a\",\n  7,\n]\n",
            "malformed configuration at line 4: invalid type: integer `7`, expected a string",
        ),
        (
            "[build]\nstate = [\n  \"a\"\n  \"b\"\n]\n",
            "malformed configuration at line 4",
        ),
        ("[build]\nstate = [\n  \"a\",\n", "malformed configuration"),
    ];
    for (source, message) in invalid {
        let error = parse_cowshed_config(source).unwrap_err();
        assert!(error.to_string().contains(message), "{source:?}: {error}");
    }
}

/// `land` runs nothing in its target, so `[land]` declares the land route alone: a file that
/// still declares the old `warm` step is refused, never read as if that step ran.
#[test]
fn a_land_section_with_the_old_warm_step_is_refused() {
    let error = parse_cowshed_config("[land]\nwarm = [\"tooling/warm-main\"]\n").unwrap_err();
    assert!(
        matches!(
            &error,
            ConfigError::Malformed { message, .. } if message.contains("unknown field `warm`")
        ),
        "{error}"
    );
}

/// `[sandbox] deny` is an array of workspace-relative paths, normalized, sorted and
/// deduplicated; anything that could name a path outside the workspace is refused.
#[test]
fn sandbox_deny_is_an_array_of_workspace_relative_paths() {
    let config = parse_cowshed_config(
        "# operator-owned denies\n[sandbox]\n# runtime secrets\ndeny = [\".runtime\", \"a/./b\", \".runtime\"] # trailing\n",
    )
    .unwrap();
    assert_eq!(
        config.sandbox_deny(),
        [PathBuf::from(".runtime"), PathBuf::from("a/b")]
    );
    assert!(
        parse_cowshed_config("[substrate]\nkind = \"zfs\"\nparent = \"tank\"\n")
            .unwrap()
            .sandbox_deny()
            .is_empty()
    );
    assert!(
        parse_cowshed_config("[sandbox]\ndeny = []\n")
            .unwrap()
            .sandbox_deny()
            .is_empty()
    );

    let invalid = [
        ("[sandbox]\n", "missing field `deny`"),
        (
            "[sandbox]\ndeny = \".runtime\"\n",
            "at line 2: invalid type: string \".runtime\", expected a sequence",
        ),
        ("[sandbox]\ndeny = [1]\n", "expected a string"),
        ("[sandbox]\ndeny = [\"\"]\n", "workspace-relative"),
        ("[sandbox]\ndeny = [\"/etc\"]\n", "workspace-relative"),
        ("[sandbox]\ndeny = [\"../main\"]\n", "workspace-relative"),
        ("[sandbox]\ndeny = [\"a/../../b\"]\n", "workspace-relative"),
        (
            "[sandbox]\ndeny = [\"a\"]\ndeny = [\"b\"]\n",
            "at line 3: duplicate key",
        ),
        ("[sandbox]\nread = [\"a\"]\n", "unknown field `read`"),
    ];
    for (source, message) in invalid {
        let error = parse_cowshed_config(source).unwrap_err();
        assert!(error.to_string().contains(message), "{source:?}: {error}");
    }
}

/// `[build] capacity` sets the capacity of a build volume created from nothing; without it a
/// project gets 100 GiB. The value is an image capacity, so it refuses what an image refuses.
#[test]
fn build_capacity_defaults_to_100_gibibytes_and_is_an_image_capacity() {
    use cowshed_apfs::image::ImageCapacity;
    assert_eq!(
        parse_cowshed_config("").unwrap().build_capacity(),
        ImageCapacity::from_gibibytes(100)
    );
    assert_eq!(
        parse_cowshed_config("[build]\ncapacity = \"250g\" # cap on build-cache growth\n")
            .unwrap()
            .build_capacity(),
        ImageCapacity::from_gibibytes(250)
    );
    let invalid = [
        ("[build]\n", "the [build] section sets nothing"),
        ("[build]\ncapacity = 100\n", "expected a string"),
        (
            "[build]\ncapacity = \"lots\"\n",
            "[build] capacity at line 2",
        ),
        ("[build]\ncapacity = \"1k\"\n", "[build] capacity at line 2"),
        (
            "[build]\ncapacity = \"1g\"\ncapacity = \"2g\"\n",
            "duplicate key",
        ),
        ("[build]\ncapacity = \"1g\"\n[build]\n", "duplicate key"),
        ("[build]\nsize = \"1g\"\n", "unknown field `size`"),
    ];
    for (source, message) in invalid {
        let error = parse_cowshed_config(source).unwrap_err();
        assert!(error.to_string().contains(message), "{source:?}: {error}");
    }
}

/// `[nx] daemon_idle` sets how long a shed goes unused before its supervisor stops the Nx daemon
/// it keeps; without it a shed gets five minutes. A bound is a whole number of seconds, minutes or
/// hours above zero.
#[test]
fn nx_daemon_idle_defaults_to_five_minutes_and_is_a_positive_whole_duration() {
    use cowshed_core::runtime::supervisor::NxDaemonIdle;
    use std::time::Duration;
    assert_eq!(
        parse_cowshed_config("").unwrap().nx_daemon_idle(),
        NxDaemonIdle::DEFAULT
    );
    assert_eq!(NxDaemonIdle::DEFAULT.get(), Duration::from_secs(300));
    for (value, seconds) in [("90s", 90), ("10m", 600), ("2h", 7200)] {
        assert_eq!(
            parse_cowshed_config(&format!("[nx]\ndaemon_idle = \"{value}\"\n"))
                .unwrap()
                .nx_daemon_idle()
                .get(),
            Duration::from_secs(seconds),
            "{value}"
        );
    }
    let invalid = [
        ("[nx]\n", "the [nx] section sets nothing"),
        ("[nx]\ndaemon_idle = 300\n", "expected a string"),
        (
            "[nx]\ndaemon_idle = \"0m\"\n",
            "[nx] daemon_idle \"0m\" at line 2",
        ),
        (
            "[nx]\ndaemon_idle = \"5\"\n",
            "[nx] daemon_idle \"5\" at line 2",
        ),
        (
            "[nx]\ndaemon_idle = \"m\"\n",
            "[nx] daemon_idle \"m\" at line 2",
        ),
        (
            "[nx]\ndaemon_idle = \"-5m\"\n",
            "[nx] daemon_idle \"-5m\" at line 2",
        ),
        (
            "[nx]\ndaemon_idle = \"5 m\"\n",
            "[nx] daemon_idle \"5 m\" at line 2",
        ),
        (
            "[nx]\ndaemon_idle = \"5d\"\n",
            "[nx] daemon_idle \"5d\" at line 2",
        ),
        (
            "[nx]\ndaemon_idle = \"99999999999999999999h\"\n",
            "[nx] daemon_idle \"99999999999999999999h\" at line 2",
        ),
        ("[nx]\nidle = \"5m\"\n", "unknown field `idle`"),
    ];
    for (source, message) in invalid {
        let error = parse_cowshed_config(source).unwrap_err();
        assert!(error.to_string().contains(message), "{source:?}: {error}");
    }
}

#[test]
fn nx_remote_cache_defaults_to_builtin_and_accepts_external() {
    use cowshed_core::storage::bootstrap::NxRemoteCacheMode;
    assert_eq!(
        parse_cowshed_config("").unwrap().nx_remote_cache(),
        NxRemoteCacheMode::Builtin
    );
    assert_eq!(
        parse_cowshed_config("[nx]\nremote_cache = \"builtin\"\n")
            .unwrap()
            .nx_remote_cache(),
        NxRemoteCacheMode::Builtin
    );
    assert_eq!(
        parse_cowshed_config("[nx]\nremote_cache = \"external\"\n")
            .unwrap()
            .nx_remote_cache(),
        NxRemoteCacheMode::External
    );
    let combined =
        parse_cowshed_config("[nx]\ndaemon_idle = \"10m\"\nremote_cache = \"external\"\n").unwrap();
    assert_eq!(
        combined.nx_daemon_idle().get(),
        std::time::Duration::from_secs(600)
    );
    assert_eq!(combined.nx_remote_cache(), NxRemoteCacheMode::External);
    for source in [
        "[nx]\nremote_cache = \"local\"\n",
        "[nx]\nremote_cache = true\n",
    ] {
        assert!(parse_cowshed_config(source).is_err(), "{source:?}");
    }
}

#[test]
fn nx_daemon_mode_defaults_to_builtin_and_accepts_external() {
    use cowshed_core::storage::bootstrap::{NxDaemonMode, NxRemoteCacheMode};
    assert_eq!(
        parse_cowshed_config("").unwrap().nx_daemon_mode(),
        NxDaemonMode::Builtin
    );
    assert_eq!(
        parse_cowshed_config("[nx]\ndaemon = \"builtin\"\n")
            .unwrap()
            .nx_daemon_mode(),
        NxDaemonMode::Builtin
    );
    assert_eq!(
        parse_cowshed_config("[nx]\ndaemon = \"external\"\n")
            .unwrap()
            .nx_daemon_mode(),
        NxDaemonMode::External
    );
    let combined = parse_cowshed_config(
        "[nx]\ndaemon_idle = \"10m\"\nremote_cache = \"external\"\ndaemon = \"external\"\n",
    )
    .unwrap();
    assert_eq!(combined.nx_remote_cache(), NxRemoteCacheMode::External);
    assert_eq!(combined.nx_daemon_mode(), NxDaemonMode::External);
    for source in ["[nx]\ndaemon = \"disabled\"\n", "[nx]\ndaemon = false\n"] {
        assert!(parse_cowshed_config(source).is_err(), "{source:?}");
    }
}

/// `[caches] home` reuses `[sandbox] deny`'s parsing: an array of HOME-relative paths of
/// plain components, normalized, sorted and deduplicated; an empty, absolute or escaping entry is
/// refused, and so is a section without its key.
#[test]
fn caches_home_is_an_array_of_home_relative_paths() {
    let config = parse_cowshed_config(
        "[caches]\n# the TypeScript plugin cache\nhome = [\".cache/ttsc\", \"Library/Caches/./tool\", \".cache/ttsc\"]\n",
    )
    .unwrap();
    assert_eq!(
        config.caches_home(),
        [
            PathBuf::from(".cache/ttsc"),
            PathBuf::from("Library/Caches/tool")
        ]
    );
    assert!(config.sandbox_deny().is_empty());
    assert!(
        parse_cowshed_config("[sandbox]\ndeny = [\".runtime\"]\n")
            .unwrap()
            .caches_home()
            .is_empty()
    );
    assert!(
        parse_cowshed_config("[caches]\nhome = []\n")
            .unwrap()
            .caches_home()
            .is_empty()
    );

    let invalid = [
        ("[caches]\n", "missing field `home`"),
        (
            "[caches]\nhome = \".cache/ttsc\"\n",
            "malformed configuration at line 2: invalid type: string \".cache/ttsc\", expected a sequence",
        ),
        ("[caches]\nhome = [7]\n", "expected a string"),
        ("[caches]\nhome = [\"\"]\n", "HOME-relative"),
        ("[caches]\nhome = [\"/etc\"]\n", "HOME-relative"),
        ("[caches]\nhome = [\"..\"]\n", "HOME-relative"),
        ("[caches]\nhome = [\"../other-user\"]\n", "HOME-relative"),
        (
            "[caches]\nhome = [\".cache/../../escape\"]\n",
            "HOME-relative",
        ),
        (
            "[caches]\nhome = [\"a\"]\nhome = [\"b\"]\n",
            "duplicate key",
        ),
        ("[caches]\n[caches]\n", "duplicate key"),
        ("[caches]\nshared = [\"a\"]\n", "unknown field `shared`"),
    ];
    for (source, message) in invalid {
        let error = parse_cowshed_config(source).unwrap_err();
        assert!(error.to_string().contains(message), "{source:?}: {error}");
    }
}

/// `[build] state` declares build state no capability detects: checkout-relative, normalized,
/// never Git's or cowshed's own, and never one path inside another. The volume keeps each under
/// its own `declared/` namespace.
#[test]
fn build_state_declares_disjoint_checkout_relative_paths() {
    use cowshed_core::capabilities::{BuildStatePath, DeclaredState};
    assert_eq!(parse_cowshed_config("").unwrap().build_state(), []);
    let config = parse_cowshed_config(
        "[build]\nstate = [\"vendor/upstream\", \"tools/.pin\", \"packages/*/.cache/lmao\", \"vendor/upstream\"] # rebuildable\n",
    )
    .unwrap();
    assert_eq!(
        config.build_state(),
        [
            DeclaredState::Path(BuildStatePath::declared("tools/.pin").unwrap()),
            DeclaredState::Path(BuildStatePath::declared("vendor/upstream").unwrap()),
            DeclaredState::Pattern {
                selector: "packages/*".into(),
                state: ".cache/lmao".into(),
                keep: false,
            },
        ]
    );
    assert_eq!(
        BuildStatePath::declared("tools/.pin")
            .unwrap()
            .volume
            .as_path(),
        Path::new("declared/tools/.pin")
    );
    let invalid = [
        ("[build]\nstate = \"a\"\n", "expected a sequence"),
        (
            "[build]\nstate = [\"/abs\"]\n",
            "normalized checkout-relative",
        ),
        (
            "[build]\nstate = [\"a/../b\"]\n",
            "normalized checkout-relative",
        ),
        (
            "[build]\nstate = [\"sub/.git\"]\n",
            "must not name Git metadata",
        ),
        (
            "[build]\nstate = [\".cowshed/x\"]\n",
            "must not be inside cowshed's own",
        ),
        (
            "[build]\nstate = [\"a\", \"a/b\"]\n",
            "declares a/b inside a; declare only the outer path",
        ),
        ("[build]\nstate = []\nstate = []\n", "duplicate key"),
        (
            "[build]\nstate = [\"packages/*\"]\n",
            "must end in a literal name",
        ),
        (
            "[build]\nstate = [\"packages/*/.cache\", \"packages/*/.cache/lmao\"]\n",
            "declares packages/*/.cache/lmao inside packages/*/.cache",
        ),
    ];
    for (source, message) in invalid {
        let error = parse_cowshed_config(source).unwrap_err();
        assert!(error.to_string().contains(message), "{source:?}: {error}");
    }
}

/// `[build] keep` names the `[build] state` entries that hold work, spelled as `[build] state`
/// spells them: each is kept, every other declared entry is a cache, and a keep entry naming no
/// state entry is refused rather than whitelisting nothing (16_build_volumes.md, "Declared build
/// state").
#[test]
fn build_keep_marks_the_state_entries_it_names_and_refuses_any_other() {
    use cowshed_core::capabilities::{BuildStatePath, DeclaredState};
    let config = parse_cowshed_config(
        "[build]\nstate = [\"packages/pin/.bun-pin\", \".cache/lmao\", \"packages/*/.cache/linked\"]\nkeep = [\"packages/*/.cache/linked\", \"packages/pin/.bun-pin\"]\n",
    )
    .unwrap();
    assert_eq!(
        config.build_state(),
        [
            DeclaredState::Path(BuildStatePath::declared(".cache/lmao").unwrap()),
            DeclaredState::Path(
                BuildStatePath::declared("packages/pin/.bun-pin")
                    .unwrap()
                    .kept()
            ),
            DeclaredState::Pattern {
                selector: "packages/*".into(),
                state: ".cache/linked".into(),
                keep: true,
            },
        ]
    );
    for (source, line, path) in [
        (
            "[build]\nstate = [\".cache/lmao\"]\nkeep = [\n  \".bun-pin\",\n]\n",
            4,
            ".bun-pin",
        ),
        (
            "[build]\nkeep = [\"vendor/upstream\"]\n",
            2,
            "vendor/upstream",
        ),
    ] {
        let error = parse_cowshed_config(source).unwrap_err();
        assert_eq!(
            error,
            ConfigError::KeepNotDeclared {
                line,
                path: path.to_owned()
            },
            "{source:?}"
        );
        assert!(
            error.to_string().contains(&format!(
                "[build] keep entry {path:?} at line {line} is not a [build] state entry"
            )),
            "{error}"
        );
    }
}

/// Main's `.cowshed.toml` is the only source of `[sandbox] deny` and `[caches] home`: an absent
/// file declares nothing, and an invalid one refuses rather than run without the deny.
#[test]
fn main_cowshed_config_reads_main_and_refuses_an_invalid_file() {
    let main = std::env::temp_dir().join(format!(
        "cowshed-main-config-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&main).unwrap();
    let absent = main_cowshed_config(&main).unwrap();
    std::fs::write(
        main.join(".cowshed.toml"),
        "[sandbox]\n# runtime secrets live here\ndeny = [\".runtime\"]\n[caches]\nhome = [\".cache/ttsc\"]\n",
    )
    .unwrap();
    let declared = main_cowshed_config(&main).unwrap();
    std::fs::write(main.join(".cowshed.toml"), "[caches]\nhome = [\"../x\"]\n").unwrap();
    let invalid = main_cowshed_config(&main).expect_err("escaping cache refused");
    std::fs::remove_dir_all(&main).unwrap();

    assert!(absent.sandbox_deny().is_empty() && absent.caches_home().is_empty());
    assert_eq!(declared.sandbox_deny(), [PathBuf::from(".runtime")]);
    assert_eq!(declared.caches_home(), [PathBuf::from(".cache/ttsc")]);
    assert_eq!(invalid.code.as_str(), "usage");
}
#[test]
fn capability_overrides_are_strict_convention_overrides() {
    use cowshed_core::capabilities::CapabilityId;
    for id in CapabilityId::ALL {
        let config = parse_cowshed_config(&format!(
            "[{}]\ndisabled = true\ndirectory = \"tools/project\"\n",
            id.section_name(),
        ))
        .unwrap();
        let override_ = config.capabilities().get(&id).unwrap();
        assert!(override_.disabled);
        assert_eq!(
            override_.directory.as_deref(),
            Some(Path::new("tools/project"))
        );
    }
    let config = parse_cowshed_config("[capabilities.nx]\n").unwrap();
    let override_ = config.capabilities().get(&CapabilityId::Nx).unwrap();
    assert!(!override_.disabled);
    assert!(override_.directory.is_none());
    for source in [
        "[capabilities.missing]\n",
        "[capabilities.nx]\nenabled = true\n",
        "[capabilities.nx]\ndisabled = \"true\"\n",
        "[capabilities.nx]\ndisabled = 1\n",
        "[capabilities.nx]\ndisabled = false\ndisabled = true\n",
        "[capabilities.nx]\ndirectory = \"tools\"\ndirectory = \"other\"\n",
        "[capabilities.nx]\n[capabilities.nx]\n",
        "[capabilities.nx]\ndirectory = \"../outside\"\n",
        "[capabilities.nx]\ndirectory = \"/outside\"\n",
        "[capabilities.nx]\ndirectory = \"\"\n",
        "[capabilities.nx]\ndirectory = \"a//b\"\n",
    ] {
        assert!(parse_cowshed_config(source).is_err(), "{source:?}");
    }
}

#[test]
fn selection_matrix_uses_evidence_without_guessing() {
    let apfs = select_substrate(apfs_evidence(), None).unwrap();
    assert!(matches!(
        apfs,
        SelectedSubstrate::Apfs { ref container, .. } if container == "disk3"
    ));
    assert!(matches!(
        apfs.evidence(),
        [SelectionEvidence::ApfsStatFs { mount_source, container }]
            if mount_source == Path::new("/dev/disk3s1") && container == "disk3"
    ));

    assert!(matches!(
        select_substrate(
            StatFsEvidence::Apfs {
                mount_source: PathBuf::from("/dev/disk3s1"),
                container: None,
            },
            None,
        ),
        Err(SelectionError::MissingApfsContainer)
    ));
    for container in ["", "   "] {
        assert_eq!(
            select_substrate(
                StatFsEvidence::Apfs {
                    mount_source: PathBuf::from("/dev/disk3s1"),
                    container: Some(container.to_owned()),
                },
                None,
            )
            .unwrap_err(),
            SelectionError::MissingApfsContainer
        );
    }

    // A root that serves the caller from the dataset chain is selected by its parent, which need
    // not be the pool.
    for (parent, containing) in [("tank", "tank/home"), ("tank/home", "tank/home")] {
        let delegated = DelegatedZfsDataset::new(containing, Some(parent.to_owned())).unwrap();
        let zfs = select_substrate(
            StatFsEvidence::Zfs {
                containing_dataset: Some(delegated),
            },
            None,
        )
        .unwrap();
        assert!(matches!(
            zfs,
            SelectedSubstrate::Zfs { parent: ref selected, .. } if selected == parent
        ));
        assert!(matches!(
            zfs.evidence(),
            [SelectionEvidence::DelegatedContainingDataset { dataset, parent: selected }]
                if dataset == containing && selected == parent
        ));
    }
    for outside in ["other", "tank/homestead", "tank/home/deeper"] {
        assert!(
            DelegatedZfsDataset::new("tank/home", Some(outside.to_owned())).is_err(),
            "{outside} is neither tank/home nor above it"
        );
    }

    // Anything else holds a directory store, whatever its filesystem.
    for (plain, fs_type) in [
        (
            StatFsEvidence::Zfs {
                containing_dataset: None,
            },
            "zfs",
        ),
        (
            StatFsEvidence::Zfs {
                containing_dataset: Some(DelegatedZfsDataset::new("tank/home", None).unwrap()),
            },
            "zfs",
        ),
        (
            StatFsEvidence::Other {
                fs_type: "ext4".to_owned(),
            },
            "ext4",
        ),
    ] {
        let selected = select_substrate(plain, None).unwrap();
        assert_eq!(selected.kind(), SubstrateKind::Directory);
        assert_eq!(
            selected.evidence(),
            [SelectionEvidence::DirectoryStatFs {
                fs_type: fs_type.to_owned()
            }]
        );
    }
}

#[test]
fn explicit_zfs_is_exact_and_conflicting_evidence_is_ambiguous() {
    let configured = explicit_zfs("work/dev");
    let selected = select_substrate(
        StatFsEvidence::Other {
            fs_type: "ext4".to_owned(),
        },
        Some(&configured),
    )
    .unwrap();
    assert!(matches!(
        selected,
        SelectedSubstrate::Zfs { ref parent, .. } if parent == "work/dev"
    ));
    assert_eq!(
        selected.evidence(),
        [SelectionEvidence::ExplicitConfig {
            parent: "work/dev".to_owned()
        }]
    );

    let same_parent = select_substrate(
        StatFsEvidence::Zfs {
            containing_dataset: Some(
                DelegatedZfsDataset::new("work/dev/home", Some("work/dev".to_owned())).unwrap(),
            ),
        },
        Some(&configured),
    )
    .unwrap();
    assert_eq!(same_parent.evidence().len(), 2);

    // A containing dataset no root serves from adds no evidence and no conflict.
    let unserved = select_substrate(
        StatFsEvidence::Zfs {
            containing_dataset: Some(DelegatedZfsDataset::new("other/home", None).unwrap()),
        },
        Some(&configured),
    )
    .unwrap();
    assert_eq!(unserved.evidence().len(), 1);

    assert_eq!(
        select_substrate(
            StatFsEvidence::Zfs {
                containing_dataset: Some(
                    DelegatedZfsDataset::new("work/home", Some("work".to_owned())).unwrap()
                ),
            },
            Some(&configured),
        )
        .unwrap_err(),
        SelectionError::AmbiguousParents {
            configured: "work/dev".to_owned(),
            containing: "work".to_owned(),
        }
    );
}

/// A fresh APFS host gets the store alone: the caches volume is retired and never created.
#[test]
fn apfs_plan_has_exact_roots_commands_markers_and_store_first_order() {
    let selected = select_substrate(apfs_evidence(), None).unwrap();
    let plan = plan_bootstrap(selected, Path::new("/Users/alice"), absent_apfs_storage()).unwrap();
    assert_eq!(plan.home(), Path::new("/Users/alice"));
    assert_eq!(plan.roots().store(), Path::new("/private/cowshed/store"));

    assert!(matches!(
        &plan.operations()[0],
        HostOperation::GuardMountpoint { path, role: VolumeRole::Store, substrate: SubstrateKind::Apfs }
            if path == Path::new("/private/cowshed/store")
    ));
    let HostOperation::ProvisionApfsVolumes { container, volumes } = &plan.operations()[1] else {
        panic!("absent APFS storage must use one provisioning batch");
    };
    assert_eq!(plan.operations().len(), 2);
    assert_eq!(container, "disk3");
    assert_eq!(volumes.len(), 1);
    assert_eq!(volumes[0].name(), APFS_STORE_VOLUME);
    assert_eq!(volumes[0].mountpoint(), Path::new("/private/cowshed/store"));
    assert_eq!(volumes[0].role(), VolumeRole::Store);
    assert!(matches!(volumes[0].kind(), ApfsProvisionKind::Create));
}

#[test]
fn zfs_plan_has_exact_fixed_sibling_hierarchy_and_store_first_order() {
    let configured = explicit_zfs("tank");
    let selected = select_substrate(
        StatFsEvidence::Other {
            fs_type: "ext4".to_owned(),
        },
        Some(&configured),
    )
    .unwrap();
    let plan = plan_bootstrap(selected, Path::new("/home/alice"), absent_zfs_storage()).unwrap();

    assert!(matches!(
        &plan.operations()[0],
        HostOperation::VerifyZfsDelegation { parent, required_root }
            if parent == "tank" && required_root == "tank/cowshed"
    ));
    let commands: Vec<_> = plan.operations().iter().filter_map(command_line).collect();
    // Every mutation is one helper run on a dataset below the root; the root itself is never an
    // argument, and nothing runs `zfs` or names a pool tool.
    assert_eq!(
        commands,
        [
            "cowshed-helper tank/cowshed create tank/cowshed/store mountpoint=/private/cowshed/store cowshed:version=2 cowshed:role=store",
            "cowshed-helper tank/cowshed create tank/cowshed/projects mountpoint=none cowshed:version=1 cowshed:role=projects",
        ]
    );
    assert!(commands.iter().all(|command| !command.contains("zpool")));
    // The caches dataset is retired: a fresh root never gets one.
    assert!(commands.iter().all(|command| !command.contains("caches")));

    let store_marker = plan
        .operations()
        .iter()
        .position(|operation| matches!(operation, HostOperation::WriteMarkerAtomic { marker, .. } if marker.role() == VolumeRole::Store))
        .unwrap();
    let projects_create = plan
        .operations()
        .iter()
        .position(|operation| {
            command_line(operation)
                .is_some_and(|command| command.contains(" create tank/cowshed/projects "))
        })
        .unwrap();
    assert!(store_marker < projects_create);

    // The root is `<parent>/cowshed` for any parent dataset, and the administrator's to create.
    let nested = plan_bootstrap(
        selected_zfs("tank/dev/zoned"),
        Path::new("/home/alice"),
        BootstrapEvidence::Zfs {
            root: ExistingStorage::mounted_valid("tank/dev/zoned/cowshed"),
            store: ExistingStorage::Absent,
            caches: ExistingStorage::Absent,
            projects: Box::new(ExistingStorage::Absent),
        },
    )
    .unwrap();
    assert!(
        nested
            .operations()
            .iter()
            .filter_map(command_line)
            .all(|command| command.starts_with(
                "cowshed-helper tank/dev/zoned/cowshed create tank/dev/zoned/cowshed/"
            ))
    );
    assert_eq!(
        plan_bootstrap(
            selected_zfs("tank"),
            Path::new("/home/alice"),
            BootstrapEvidence::Zfs {
                root: ExistingStorage::Absent,
                store: ExistingStorage::Absent,
                caches: ExistingStorage::Absent,
                projects: Box::new(ExistingStorage::Absent),
            },
        )
        .unwrap_err(),
        PlanError::MissingZfsRoot {
            root: "tank/cowshed".to_owned()
        }
    );
}
#[test]
fn create_or_heal_uses_only_exact_existing_storage_evidence() {
    let apfs = select_substrate(apfs_evidence(), None).unwrap();
    let first = plan_bootstrap(
        apfs.clone(),
        Path::new("/Users/alice"),
        absent_apfs_storage(),
    )
    .unwrap();
    let batches: Vec<_> = first
        .operations()
        .iter()
        .filter_map(|operation| match operation {
            HostOperation::ProvisionApfsVolumes { volumes, .. } => Some(volumes),
            _ => None,
        })
        .collect();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].len(), 1);

    let repeated = plan_bootstrap(
        apfs.clone(),
        Path::new("/Users/alice"),
        mounted_apfs_storage(),
    )
    .unwrap();
    assert!(
        repeated
            .operations()
            .iter()
            .all(|operation| !mutates_host(operation))
    );
    assert_eq!(repeated.operations().len(), 2);

    let healed = plan_bootstrap(
        apfs,
        Path::new("/Users/alice"),
        BootstrapEvidence::Apfs {
            store: ExistingStorage::existing_unmounted(
                "disk9s11",
                VolumeMarker::new(VolumeRole::Store, SubstrateKind::Apfs),
            ),
            caches: ExistingStorage::existing_unmounted(
                "disk9s12",
                VolumeMarker::new(VolumeRole::Caches, SubstrateKind::Apfs),
            ),
        },
    )
    .unwrap();
    let healed_commands: Vec<_> = healed
        .operations()
        .iter()
        .filter_map(command_line)
        .collect();
    assert_eq!(
        healed_commands,
        [
            "/usr/sbin/diskutil mount -nobrowse -mountPoint /private/cowshed/store disk9s11",
            "/usr/sbin/diskutil mount -nobrowse -mountPoint /private/cowshed/caches disk9s12",
        ]
    );
    assert!(
        healed_commands
            .iter()
            .all(|command| !command.contains("addVolume"))
    );

    let zfs = selected_zfs("tank");
    let repeated = plan_bootstrap(
        zfs.clone(),
        Path::new("/home/alice"),
        mounted_zfs_storage("tank"),
    )
    .unwrap();
    assert!(
        repeated
            .operations()
            .iter()
            .all(|operation| !mutates_host(operation))
    );
    assert!(matches!(
        repeated.operations(),
        [
            HostOperation::VerifyZfsDelegation { .. },
            HostOperation::GuardMountpoint {
                role: VolumeRole::Store,
                ..
            },
            HostOperation::GuardMountpoint {
                role: VolumeRole::Caches,
                ..
            }
        ]
    ));

    let healed = plan_bootstrap(
        zfs,
        Path::new("/home/alice"),
        BootstrapEvidence::Zfs {
            root: ExistingStorage::mounted_valid("tank/cowshed"),
            store: ExistingStorage::existing_unmounted(
                "tank/cowshed/store",
                VolumeMarker::new(VolumeRole::Store, SubstrateKind::Zfs),
            ),
            caches: ExistingStorage::existing_unmounted(
                "tank/cowshed/caches",
                VolumeMarker::new(VolumeRole::Caches, SubstrateKind::Zfs),
            ),
            projects: Box::new(ExistingStorage::existing_unmounted(
                "tank/cowshed/projects",
                VolumeMarker::new(VolumeRole::Projects, SubstrateKind::Zfs),
            )),
        },
    )
    .unwrap();
    let healed_commands: Vec<_> = healed
        .operations()
        .iter()
        .filter_map(command_line)
        .collect();
    assert_eq!(
        healed_commands,
        [
            "cowshed-helper tank/cowshed set tank/cowshed/store mountpoint=/private/cowshed/store",
            "cowshed-helper tank/cowshed mount tank/cowshed/store",
            "cowshed-helper tank/cowshed mount tank/cowshed/caches",
        ]
    );
    assert!(
        healed_commands
            .iter()
            .all(|command| !command.contains(" create "))
    );
    let first_mutation = healed.operations().iter().position(mutates_host).unwrap();
    assert!(
        healed.operations()[..first_mutation]
            .iter()
            .all(|operation| {
                matches!(
                    operation,
                    HostOperation::VerifyZfsDelegation { .. }
                        | HostOperation::GuardMountpoint { .. }
                )
            })
    );
    assert_eq!(
        healed.operations()[..first_mutation]
            .iter()
            .filter(|operation| matches!(operation, HostOperation::GuardMountpoint { .. }))
            .count(),
        1
    );
}

#[test]
fn bootstrap_evidence_must_match_the_selected_exact_storage() {
    let apfs = select_substrate(apfs_evidence(), None).unwrap();
    assert!(matches!(
        plan_bootstrap(apfs, Path::new("/Users/alice"), absent_zfs_storage()),
        Err(PlanError::EvidenceSubstrateMismatch {
            selected: SubstrateKind::Apfs,
            evidence: SubstrateKind::Zfs,
        })
    ));

    let zfs = selected_zfs("tank");
    assert!(matches!(
        plan_bootstrap(zfs.clone(), Path::new("/home/alice"), absent_apfs_storage()),
        Err(PlanError::EvidenceSubstrateMismatch {
            selected: SubstrateKind::Zfs,
            evidence: SubstrateKind::Apfs,
        })
    ));
    assert!(matches!(
        plan_bootstrap(
            zfs,
            Path::new("/home/alice"),
            BootstrapEvidence::Zfs {
                root: ExistingStorage::mounted_valid("other/cowshed"),
                store: ExistingStorage::Absent,
                caches: ExistingStorage::Absent,
                projects: Box::new(ExistingStorage::Absent),
            }
        ),
        Err(PlanError::UnexpectedStorageIdentifier { expected, actual })
            if expected == "tank/cowshed" && actual == "other/cowshed"
    ));
}
#[test]
fn unmounted_existing_storage_requires_a_current_exact_marker() {
    let apfs = select_substrate(apfs_evidence(), None).unwrap();
    let zfs = selected_zfs("tank");
    for invalid in [
        ExistingMarkerEvidence::Missing,
        ExistingMarkerEvidence::Invalid,
        ExistingMarkerEvidence::UnsupportedVersion(3),
        ExistingMarkerEvidence::Valid(VolumeMarker::new(VolumeRole::Caches, SubstrateKind::Apfs)),
    ] {
        assert!(matches!(
            plan_bootstrap(
                apfs.clone(),
                Path::new("/Users/alice"),
                BootstrapEvidence::Apfs {
                    store: ExistingStorage::ExistingUnmounted {
                        exact_identifier: "disk9s11".to_owned(),
                        marker: invalid,
                    },
                    caches: ExistingStorage::Absent,
                },
            ),
            Err(PlanError::InvalidExistingStorageMarker {
                expected_role: VolumeRole::Store,
                expected_substrate: SubstrateKind::Apfs,
                ..
            })
        ));
    }

    for invalid in [
        ExistingMarkerEvidence::Missing,
        ExistingMarkerEvidence::Invalid,
        ExistingMarkerEvidence::UnsupportedVersion(3),
        ExistingMarkerEvidence::Valid(VolumeMarker::new(VolumeRole::Caches, SubstrateKind::Zfs)),
    ] {
        assert!(matches!(
            plan_bootstrap(
                zfs.clone(),
                Path::new("/home/alice"),
                BootstrapEvidence::Zfs {
                    root: ExistingStorage::mounted_valid("tank/cowshed"),
                    store: ExistingStorage::ExistingUnmounted {
                        exact_identifier: "tank/cowshed/store".to_owned(),
                        marker: invalid,
                    },
                    caches: ExistingStorage::Absent,
                    projects: Box::new(ExistingStorage::Absent),
                },
            ),
            Err(PlanError::InvalidExistingStorageMarker {
                expected_role: VolumeRole::Store,
                expected_substrate: SubstrateKind::Zfs,
                ..
            })
        ));
    }
}

#[test]
fn sibling_volume_roots_plan_independently_but_zfs_children_still_require_their_root() {
    let apfs = select_substrate(apfs_evidence(), None).unwrap();
    for (store, caches) in [
        (
            ExistingStorage::Absent,
            ExistingStorage::mounted_valid("disk9s12"),
        ),
        (
            ExistingStorage::existing_unmounted(
                "disk9s11",
                VolumeMarker::new(VolumeRole::Store, SubstrateKind::Apfs),
            ),
            ExistingStorage::mounted_valid("disk9s12"),
        ),
    ] {
        plan_bootstrap(
            apfs.clone(),
            Path::new("/Users/alice"),
            BootstrapEvidence::Apfs { store, caches },
        )
        .expect("sibling APFS volume roots do not impose a nested mount topology");
    }

    assert!(matches!(
        plan_bootstrap(
            selected_zfs("tank"),
            Path::new("/home/alice"),
            BootstrapEvidence::Zfs {
                root: ExistingStorage::Absent,
                store: ExistingStorage::mounted_valid("tank/cowshed/store"),
                caches: ExistingStorage::Absent,
                projects: Box::new(ExistingStorage::Absent),
            },
        ),
        Err(PlanError::MissingZfsRoot { root }) if root == "tank/cowshed"
    ));
}

fn role_strategy() -> impl Strategy<Value = VolumeRole> {
    prop_oneof![
        Just(VolumeRole::Store),
        Just(VolumeRole::Caches),
        Just(VolumeRole::Projects),
        Just(VolumeRole::BuildCache),
    ]
}

fn substrate_strategy() -> impl Strategy<Value = SubstrateKind> {
    prop_oneof![
        Just(SubstrateKind::Apfs),
        Just(SubstrateKind::Zfs),
        Just(SubstrateKind::Directory)
    ]
}

proptest! {
    #[test]
    fn markers_round_trip_for_every_role_and_substrate(
        role in role_strategy(),
        substrate in substrate_strategy(),
    ) {
        let marker = VolumeMarker::new(role, substrate);
        let bytes = marker.to_json().unwrap();
        prop_assert_eq!(VolumeMarker::from_json(&bytes).unwrap(), marker);
        prop_assert!(require_mounted_marker(Some(&bytes), role, substrate).is_ok());
    }

    #[test]
    fn every_unsupported_marker_version_is_rejected(
        version in any::<u32>().prop_filter("version one is supported", |version| *version != 1),
        role in role_strategy(),
        substrate in substrate_strategy(),
    ) {
        let role = match role {
            VolumeRole::Store => "store",
            VolumeRole::Caches => "caches",
            VolumeRole::Projects => "projects",
            VolumeRole::BuildCache => "build-cache",
        };
        let substrate = match substrate {
            SubstrateKind::Apfs => "apfs",
            SubstrateKind::Zfs => "zfs",
            SubstrateKind::Directory => "directory",
        };
        let bytes = format!(
            r#"{{"version":{version},"role":"{role}","substrate":"{substrate}"}}"#
        );
        prop_assert!(matches!(
            VolumeMarker::from_json(bytes.as_bytes()),
            Err(MarkerError::UnsupportedVersion(actual)) if actual == version
        ));
    }

    #[test]
    fn successful_apfs_bootstrap_converges_to_a_mutation_free_repeat(
        store_state in 0_u8..3,
        caches_state in 0_u8..3,
    ) {
        fn state(value: u8, identifier: &str, role: VolumeRole) -> ExistingStorage {
            match value {
                0 => ExistingStorage::Absent,
                1 => ExistingStorage::existing_unmounted(
                    identifier,
                    VolumeMarker::new(role, SubstrateKind::Apfs),
                ),
                2 => ExistingStorage::mounted_valid(identifier),
                _ => unreachable!(),
            }
        }
        prop_assume!(store_state != 0 || caches_state == 0);
        prop_assume!(store_state == 2 || caches_state != 2);

        let selected = select_substrate(apfs_evidence(), None).unwrap();
        let first = plan_bootstrap(
            selected.clone(),
            Path::new("/Users/alice"),
            BootstrapEvidence::Apfs {
                store: state(store_state, "disk9s11", VolumeRole::Store),
                caches: state(caches_state, "disk9s12", VolumeRole::Caches),
            },
        )
        .unwrap();
        let provisioned: Vec<_> = first
            .operations()
            .iter()
            .filter_map(|operation| match operation {
                HostOperation::ProvisionApfsVolumes { volumes, .. } => Some(volumes),
                _ => None,
            })
            .flatten()
            .collect();
        // Only the store is ever created; a retired caches volume is at most mounted again.
        prop_assert_eq!(
            provisioned
                .iter()
                .filter(|volume| matches!(volume.kind(), ApfsProvisionKind::Create))
                .count(),
            usize::from(store_state == 0)
        );
        let commands: Vec<_> = first.operations().iter().filter_map(command_line).collect();
        prop_assert_eq!(
            commands
                .iter()
                .filter(|command| command.contains("/usr/sbin/diskutil mount "))
                .count(),
            usize::from(store_state == 1) + usize::from(caches_state == 1)
        );

        let repeated = plan_bootstrap(
            selected,
            Path::new("/Users/alice"),
            mounted_apfs_storage(),
        )
        .unwrap();
        prop_assert!(repeated.operations().iter().all(|operation| !mutates_host(operation)));
    }
}

#[test]
fn plans_reject_noncanonical_home_paths() {
    let selected = select_substrate(apfs_evidence(), None).unwrap();
    assert!(matches!(
        plan_bootstrap(
            selected.clone(),
            Path::new("relative/home"),
            absent_apfs_storage()
        ),
        Err(PlanError::NonCanonicalHome(_))
    ));
    assert!(matches!(
        plan_bootstrap(
            selected,
            Path::new("/Users/alice/../bob"),
            absent_apfs_storage()
        ),
        Err(PlanError::NonCanonicalHome(_))
    ));
}

#[test]
fn marker_round_trip_and_missing_or_wrong_markers_refuse_access() {
    let marker = VolumeMarker::new(VolumeRole::Store, SubstrateKind::Apfs);
    let bytes = marker.to_json().unwrap();
    assert_eq!(VolumeMarker::from_json(&bytes).unwrap(), marker);
    assert!(matches!(
        require_mounted_marker(None, VolumeRole::Store, SubstrateKind::Apfs),
        Err(MountGuardError::MissingMarker)
    ));
    assert!(matches!(
        require_mounted_marker(Some(&bytes), VolumeRole::Caches, SubstrateKind::Apfs),
        Err(MountGuardError::WrongMarker { .. })
    ));
    let future = br#"{"version":3,"role":"store","substrate":"apfs"}"#;
    assert!(matches!(
        VolumeMarker::from_json(future),
        Err(MarkerError::UnsupportedVersion(3))
    ));
}

struct SpyHost {
    effects: AtomicUsize,
    mutations: AtomicUsize,
    inside_lane: AtomicBool,
    observed_off_caller: AtomicBool,
    caller: ThreadId,
    mountpoint: MountpointState,
    creates: AtomicUsize,
}

impl SpyHost {
    fn new(mountpoint: MountpointState) -> Self {
        Self {
            effects: AtomicUsize::new(0),
            mutations: AtomicUsize::new(0),
            inside_lane: AtomicBool::new(false),
            observed_off_caller: AtomicBool::new(false),
            caller: std::thread::current().id(),
            mountpoint,
            creates: AtomicUsize::new(0),
        }
    }

    fn record(&self, mutation: bool) {
        assert!(
            self.inside_lane.load(Ordering::SeqCst),
            "host effect escaped blocking lane"
        );
        self.effects.fetch_add(1, Ordering::SeqCst);
        if mutation {
            self.mutations.fetch_add(1, Ordering::SeqCst);
        }
        if std::thread::current().id() != self.caller {
            self.observed_off_caller.store(true, Ordering::SeqCst);
        }
    }
}

impl BootstrapHost for SpyHost {
    fn verify_zfs_delegation(&self, _pool: &str, _required_root: &str) -> Result<(), HostError> {
        self.record(false);
        Ok(())
    }

    fn inspect_mountpoint(&self, _path: &Path) -> Result<MountpointState, HostError> {
        self.record(false);
        Ok(self.mountpoint.clone())
    }

    fn create_dir_all(&self, _path: &Path) -> Result<(), HostError> {
        self.record(true);
        Ok(())
    }

    fn reclaim_mountpoint(&self, _path: &Path) -> Result<(), HostError> {
        self.record(true);
        Ok(())
    }

    fn run_command(&self, command: &HostCommand) -> Result<HostCommandOutput, HostError> {
        self.record(true);
        let stdout = if command
            .args()
            .starts_with(&["apfs".to_owned(), "addVolume".to_owned()])
        {
            let slice = self.creates.fetch_add(1, Ordering::SeqCst) + 8;
            format!("Created new APFS Volume disk3s{slice}\n").into_bytes()
        } else if command
            .args()
            .starts_with(&["info".to_owned(), "-plist".to_owned()])
        {
            let identifier = &command.args()[2];
            let name = if identifier == "disk3s8" {
                "cowshed.store"
            } else {
                "cowshed.caches"
            };
            format!(
                "<?xml version=\"1.0\"?><plist version=\"1.0\"><dict>\
                 <key>DeviceIdentifier</key><string>{identifier}</string>\
                 <key>APFSContainerReference</key><string>disk3</string>\
                 <key>VolumeName</key><string>{name}</string>\
                 <key>FilesystemType</key><string>apfs</string>\
                 <key>MountPoint</key><string></string>\
                 <key>APFSSnapshot</key><false/>\
                 </dict></plist>"
            )
            .into_bytes()
        } else {
            Vec::new()
        };
        Ok(HostCommandOutput::success(stdout))
    }

    fn provision_apfs_volumes(
        &self,
        _container: &str,
        _volumes: &[ApfsVolumeProvision],
    ) -> Result<(), HostError> {
        self.record(true);
        Ok(())
    }

    fn write_file_atomic(&self, _path: &Path, _contents: &[u8]) -> Result<(), HostError> {
        self.record(true);
        Ok(())
    }

    fn pin_volumes_in_fstab(&self, _pins: &[FstabPin]) -> Result<(), HostError> {
        self.record(true);
        Ok(())
    }
}
struct TransitionHost {
    post_store: MountpointState,
    caches: MountpointState,
    store_inspections: AtomicUsize,
    sequence: AtomicUsize,
    store_publication: AtomicUsize,
    caches_guard: AtomicUsize,
    caches_mutations: AtomicUsize,
    relabels: AtomicUsize,
}

impl TransitionHost {
    fn new(post_store: MountpointState, caches: MountpointState) -> Self {
        Self {
            post_store,
            caches,
            store_inspections: AtomicUsize::new(0),
            sequence: AtomicUsize::new(0),
            store_publication: AtomicUsize::new(0),
            caches_guard: AtomicUsize::new(0),
            caches_mutations: AtomicUsize::new(0),
            relabels: AtomicUsize::new(0),
        }
    }

    fn next_sequence(&self) -> usize {
        self.sequence.fetch_add(1, Ordering::SeqCst) + 1
    }
}

impl BootstrapHost for TransitionHost {
    fn verify_zfs_delegation(&self, _pool: &str, _required_root: &str) -> Result<(), HostError> {
        self.next_sequence();
        Ok(())
    }

    fn inspect_mountpoint(&self, path: &Path) -> Result<MountpointState, HostError> {
        let sequence = self.next_sequence();
        if path.ends_with("caches") {
            self.caches_guard.store(sequence, Ordering::SeqCst);
            return Ok(self.caches.clone());
        }
        let inspection = self.store_inspections.fetch_add(1, Ordering::SeqCst);
        if inspection == 0 {
            Ok(MountpointState::EmptyDirectory)
        } else {
            Ok(self.post_store.clone())
        }
    }

    fn create_dir_all(&self, path: &Path) -> Result<(), HostError> {
        self.next_sequence();
        if path.ends_with("caches") {
            self.caches_mutations.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }

    fn reclaim_mountpoint(&self, path: &Path) -> Result<(), HostError> {
        self.next_sequence();
        if path.ends_with("caches") {
            self.caches_mutations.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }

    fn run_command(&self, command: &HostCommand) -> Result<HostCommandOutput, HostError> {
        let sequence = self.next_sequence();
        let line = command.args().join(" ");
        if line.contains("disk9s12") || line.contains("cowshed/caches") {
            self.caches_mutations.fetch_add(1, Ordering::SeqCst);
        } else if line.contains("disk9s11") || line.contains("cowshed/store") {
            self.store_publication.store(sequence, Ordering::SeqCst);
        }
        if line.contains("cowshed:version") {
            self.relabels.fetch_add(1, Ordering::SeqCst);
        }
        Ok(HostCommandOutput::default())
    }

    fn provision_apfs_volumes(
        &self,
        _container: &str,
        _volumes: &[ApfsVolumeProvision],
    ) -> Result<(), HostError> {
        self.next_sequence();
        Ok(())
    }

    fn write_file_atomic(&self, _path: &Path, _contents: &[u8]) -> Result<(), HostError> {
        self.next_sequence();
        self.relabels.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn pin_volumes_in_fstab(&self, _pins: &[FstabPin]) -> Result<(), HostError> {
        self.next_sequence();
        Ok(())
    }
}

struct InlineLane;

#[async_trait]
impl BlockingLane for InlineLane {
    async fn dispatch(&self, job: BlockingJob) -> Result<(), BootstrapExecutionError> {
        job()
    }
}

fn existing_unmounted_plan(zfs: bool, caches: ExistingStorage) -> BootstrapPlan {
    if zfs {
        plan_bootstrap(
            selected_zfs("tank"),
            Path::new("/home/alice"),
            BootstrapEvidence::Zfs {
                root: ExistingStorage::mounted_valid("tank/cowshed"),
                store: ExistingStorage::existing_unmounted(
                    "tank/cowshed/store",
                    VolumeMarker::new(VolumeRole::Store, SubstrateKind::Zfs),
                ),
                caches,
                projects: Box::new(ExistingStorage::Absent),
            },
        )
        .unwrap()
    } else {
        plan_bootstrap(
            select_substrate(apfs_evidence(), None).unwrap(),
            Path::new("/Users/alice"),
            BootstrapEvidence::Apfs {
                store: ExistingStorage::existing_unmounted(
                    "disk9s11",
                    VolumeMarker::new(VolumeRole::Store, SubstrateKind::Apfs),
                ),
                caches,
            },
        )
        .unwrap()
    }
}

#[tokio::test]
async fn nested_caches_guard_observes_the_published_store_before_cache_mutation() {
    for zfs in [false, true] {
        let substrate = if zfs {
            SubstrateKind::Zfs
        } else {
            SubstrateKind::Apfs
        };
        let caches = ExistingStorage::existing_unmounted(
            if zfs {
                "tank/cowshed/caches"
            } else {
                "disk9s12"
            },
            VolumeMarker::new(VolumeRole::Caches, substrate),
        );
        let plan = existing_unmounted_plan(zfs, caches);
        let store_marker = VolumeMarker::new(VolumeRole::Store, substrate)
            .to_json()
            .unwrap();
        let host = Arc::new(TransitionHost::new(
            MountpointState::Mounted {
                marker: Some(store_marker),
            },
            MountpointState::NonEmptyDirectoryWithoutMount,
        ));

        let error = execute_bootstrap(&plan, Arc::clone(&host), &InlineLane)
            .await
            .unwrap_err();
        assert!(matches!(error, BootstrapExecutionError::MaskedData(_)));
        let publication = host.store_publication.load(Ordering::SeqCst);
        let caches_guard = host.caches_guard.load(Ordering::SeqCst);
        assert!(publication > 0 && publication < caches_guard);
        assert_eq!(host.store_inspections.load(Ordering::SeqCst), 2);
        assert_eq!(host.caches_mutations.load(Ordering::SeqCst), 0);
        assert_eq!(host.relabels.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn post_mount_marker_mismatch_refuses_without_relabeling_existing_storage() {
    for zfs in [false, true] {
        let substrate = if zfs {
            SubstrateKind::Zfs
        } else {
            SubstrateKind::Apfs
        };
        let future = format!(
            r#"{{"version":3,"role":"store","substrate":"{}"}}"#,
            if zfs { "zfs" } else { "apfs" }
        )
        .into_bytes();
        let wrong = VolumeMarker::new(VolumeRole::Caches, substrate)
            .to_json()
            .unwrap();
        for marker in [None, Some(future), Some(wrong)] {
            let plan = existing_unmounted_plan(zfs, ExistingStorage::Absent);
            let host = Arc::new(TransitionHost::new(
                MountpointState::Mounted { marker },
                MountpointState::Missing,
            ));

            let error = execute_bootstrap(&plan, Arc::clone(&host), &InlineLane)
                .await
                .unwrap_err();
            assert!(matches!(error, BootstrapExecutionError::MountGuard { .. }));
            assert_eq!(host.store_inspections.load(Ordering::SeqCst), 2);
            assert_eq!(host.caches_guard.load(Ordering::SeqCst), 0);
            assert_eq!(host.relabels.load(Ordering::SeqCst), 0);
        }
    }
}

struct AssertingLane {
    dispatches: AtomicUsize,
    host: Arc<SpyHost>,
}

#[async_trait]
impl BlockingLane for AssertingLane {
    async fn dispatch(&self, job: BlockingJob) -> Result<(), BootstrapExecutionError> {
        self.dispatches.fetch_add(1, Ordering::SeqCst);
        assert!(!self.host.inside_lane.swap(true, Ordering::SeqCst));
        let result = job();
        self.host.inside_lane.store(false, Ordering::SeqCst);
        result
    }
}

#[test]
fn pure_planning_has_no_host_effects() {
    let host = SpyHost::new(MountpointState::EmptyDirectory);
    let selected = select_substrate(apfs_evidence(), None).unwrap();
    let first = plan_bootstrap(
        selected.clone(),
        Path::new("/Users/alice"),
        absent_apfs_storage(),
    )
    .unwrap();
    let second =
        plan_bootstrap(selected, Path::new("/Users/alice"), absent_apfs_storage()).unwrap();
    assert_eq!(first, second);
    assert_eq!(host.effects.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn every_host_effect_crosses_the_injected_blocking_lane() {
    let host = Arc::new(SpyHost::new(MountpointState::EmptyDirectory));
    let lane = AssertingLane {
        dispatches: AtomicUsize::new(0),
        host: Arc::clone(&host),
    };
    let selected = select_substrate(apfs_evidence(), None).unwrap();
    let plan = plan_bootstrap(selected, Path::new("/Users/alice"), absent_apfs_storage()).unwrap();

    execute_bootstrap(&plan, Arc::clone(&host), &lane)
        .await
        .unwrap();
    assert_eq!(
        lane.dispatches.load(Ordering::SeqCst),
        plan.operations().len()
    );
    assert_eq!(host.effects.load(Ordering::SeqCst), plan.operations().len());
}

#[tokio::test]
async fn marker_version_and_masking_refuse_before_any_mutation() {
    let unsupported = br#"{"version":3,"role":"store","substrate":"apfs"}"#;
    for state in [
        MountpointState::Mounted { marker: None },
        MountpointState::Mounted {
            marker: Some(unsupported.to_vec()),
        },
        MountpointState::NonEmptyDirectoryWithoutMount,
    ] {
        for zfs in [false, true] {
            let host = Arc::new(SpyHost::new(state.clone()));
            let lane = AssertingLane {
                dispatches: AtomicUsize::new(0),
                host: Arc::clone(&host),
            };
            let (selected, home, evidence, observations_before_guard) = if zfs {
                (
                    selected_zfs("tank"),
                    Path::new("/home/alice"),
                    absent_zfs_storage(),
                    2,
                )
            } else {
                (
                    select_substrate(apfs_evidence(), None).unwrap(),
                    Path::new("/Users/alice"),
                    absent_apfs_storage(),
                    1,
                )
            };
            let plan = plan_bootstrap(selected, home, evidence).unwrap();
            let error = execute_bootstrap(&plan, Arc::clone(&host), &lane)
                .await
                .unwrap_err();
            assert!(matches!(
                error,
                BootstrapExecutionError::MountGuard { .. } | BootstrapExecutionError::MaskedData(_)
            ));
            assert_eq!(
                lane.dispatches.load(Ordering::SeqCst),
                observations_before_guard
            );
            assert_eq!(
                host.effects.load(Ordering::SeqCst),
                observations_before_guard
            );
            assert_eq!(host.mutations.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn tokio_lane_moves_platform_work_off_the_async_worker() {
    let host = Arc::new(SpyHost::new(MountpointState::EmptyDirectory));
    host.inside_lane.store(true, Ordering::SeqCst);
    let selected = select_substrate(apfs_evidence(), None).unwrap();
    let plan = plan_bootstrap(selected, Path::new("/Users/alice"), absent_apfs_storage()).unwrap();

    execute_bootstrap(&plan, Arc::clone(&host), &TokioBlockingLane)
        .await
        .unwrap();
    assert_eq!(host.effects.load(Ordering::SeqCst), plan.operations().len());
    assert!(host.observed_off_caller.load(Ordering::SeqCst));
}

/// `[land]` declares the land route and `[doc]` the doc lane, from main's copy: a turn whose ref
/// turn is a queue too, commands whose programs are literal and whose slots are their own, a git
/// remote name, and documentation patterns; `[doc]` needs `[land]`.
#[test]
fn land_and_doc_declare_the_route_and_refuse_what_it_could_not_run() {
    let config = parse_cowshed_config(
        "[land]\nturn = \"acme\"\ngate = [\"sh\", \"tooling/land-host.sh\", \"--gate\", \"{workspace}\"]\npush = \"origin-https\"\nafter = [[\"sh\", \"install.sh\", \"{before}\", \"{head}\"]]\n[doc]\npaths = [\"*.md\"]\ncheck = [\"prettier\", \"--write\"]\n",
    )
    .unwrap();
    let land = config.land().expect("the land is declared");
    assert_eq!(land.turn().as_str(), "acme");
    assert_eq!(land.ref_turn().as_str(), "acme.ref");
    assert_eq!(
        land.gate().expect("legacy host gate").argv("topic"),
        ["sh", "tooling/land-host.sh", "--gate", "topic"].map(std::ffi::OsString::from)
    );
    assert_eq!(
        land.push().map(|remote| remote.as_str()),
        Some("origin-https")
    );
    assert_eq!(land.after().len(), 1);
    let doc = config.doc().expect("the doc lane is declared");
    assert!(doc.admits("specs/cowshed/02_workspaces.md"));
    assert!(!doc.admits("src/lib.rs"));
    assert_eq!(
        doc.check.as_deref(),
        Some(&["prettier".to_owned(), "--write".to_owned()][..])
    );
    assert!(parse_cowshed_config("").unwrap().land().is_none());

    let invalid = [
        (
            "[land]\nturn = \"acme\"\n",
            "declare `gate`, or at least one of `gate_sandbox` and `gate_host`",
        ),
        (
            "[land]\nturn = \"acme.ref\"\ngate = [\"true\"]\n",
            "[land] turn at line 2",
        ),
        (
            "[land]\nturn = \"../up\"\ngate = [\"true\"]\n",
            "[land] turn at line 2",
        ),
        (
            "[land]\nturn = \"acme\"\ngate = []\n",
            "[land] gate at line 3",
        ),
        (
            "[land]\nturn = \"acme\"\ngate = [\"{workspace}\"]\n",
            "the program must be literal text",
        ),
        (
            "[land]\nturn = \"acme\"\ngate = [\"sh\", \"{head}\"]\n",
            "{head} is not a slot",
        ),
        (
            "[land]\nturn = \"acme\"\ngate = [\"true\"]\npush = \"--force\"\n",
            "[land] push at line 4",
        ),
        (
            "[land]\nturn = \"acme\"\ngate = [\"true\"]\nafter = [[\"sh\", \"{workspace}\"]]\n",
            "[land] after at line 4",
        ),
        ("[doc]\npaths = [\"*.md\"]\n", "[doc] needs [land]"),
        (
            "[land]\nturn = \"acme\"\ngate = [\"true\"]\n[doc]\npaths = []\n",
            "the [doc] section sets nothing",
        ),
        (
            "[land]\nturn = \"acme\"\ngate = [\"true\"]\n[doc]\npaths = [\"/abs.md\"]\n",
            "[doc] paths at line 5",
        ),
        (
            "[land]\nturn = \"acme\"\ngate = [\"true\"]\n[doc]\npaths = [\"*.md\"]\ncheck = []\n",
            "[doc] check at line 6",
        ),
    ];
    for (input, expected) in invalid {
        let error = parse_cowshed_config(input).expect_err(input).to_string();
        assert!(error.contains(expected), "{input:?}: {error}");
    }
}

#[test]
fn scratch_provider_declaration_accepts_literal_argv_and_refuses_slots_or_empty() {
    let config = parse_cowshed_config(
        "[scratch]\nprovider = [\"bun\", \"packages/tool/scratch-provider.js\"]\n",
    )
    .unwrap();
    let scratch = config.scratch().expect("[scratch] parsed");
    assert_eq!(
        scratch.provider(),
        ["bun", "packages/tool/scratch-provider.js"]
    );
    assert!(parse_cowshed_config("").unwrap().scratch().is_none());

    for (input, expected) in [
        ("[scratch]\nprovider = []\n", "at least its program"),
        ("[scratch]\nprovider = [\"\"]\n", "must not be empty"),
        (
            "[scratch]\nprovider = [\"sh\", \"{workspace}\"]\n",
            "takes no slots",
        ),
        ("[scratch]\nunknown = 1\n", "unknown field `unknown`"),
    ] {
        let error = parse_cowshed_config(input).expect_err(input).to_string();
        assert!(error.contains(expected), "{input:?}: {error}");
    }
}

#[test]
fn gateway_services_declaration_validates_loopback_upstreams_bearer_files_and_env() {
    let config = parse_cowshed_config(
        r#"
[gateway.services.daemon]
upstream = "http://127.0.0.1:8769"
bearer_token_file = "/run/daemon-secret"
env = { DAEMON_WS_URL = "ws://{gateway}/svc/daemon/ws" }

[gateway.services.cache]
upstream = "http://127.0.0.1:8765"
env = { CACHE_URL = "http://{gateway}/svc/cache" }
"#,
    )
    .unwrap();
    assert_eq!(config.host_services().len(), 2);
    let cache = config
        .host_services()
        .iter()
        .find(|svc| svc.name() == "cache")
        .expect("cache service");
    assert_eq!(cache.upstream_port(), 8765);
    assert!(cache.bearer_token_file().is_none());
    let daemon = config
        .host_services()
        .iter()
        .find(|svc| svc.name() == "daemon")
        .expect("daemon service");
    assert_eq!(daemon.upstream_port(), 8769);
    assert_eq!(
        daemon.bearer_token_file(),
        Some(Path::new("/run/daemon-secret"))
    );
    assert_eq!(
        daemon.env().get("DAEMON_WS_URL").map(String::as_str),
        Some("ws://{gateway}/svc/daemon/ws")
    );
    let route = daemon.to_gateway_route().expect("gateway route");
    assert_eq!(route.name, "daemon");
    assert_eq!(route.target.port, 8769);

    for (input, expected) in [
        ("[gateway]\n", "the [gateway] section sets nothing"),
        (
            "[gateway.services.nx]\nupstream = \"http://127.0.0.1:8769\"\n",
            "not reserved",
        ),
        (
            "[gateway.services.BadName]\nupstream = \"http://127.0.0.1:8769\"\n",
            "lowercase",
        ),
        (
            "[gateway.services.daemon]\nupstream = \"http://10.0.0.1:8769\"\n",
            "http://127.0.0.1:<port>",
        ),
        (
            "[gateway.services.daemon]\nupstream = \"http://127.0.0.1:0\"\n",
            "non-zero",
        ),
        (
            "[gateway.services.daemon]\nupstream = \"http://127.0.0.1:8769/path\"\n",
            "no path or suffix",
        ),
        (
            "[gateway.services.daemon]\nupstream = \"http://127.0.0.1:8769\"\nbearer_token_file = \"relative/secret\"\n",
            "absolute path",
        ),
        (
            "[gateway.services.daemon]\nupstream = \"http://127.0.0.1:8769\"\nenv = { \"1BAD\" = \"x\" }\n",
            "environment variable name \"1BAD\" is invalid",
        ),
        (
            "[gateway.services.daemon]\nupstream = \"http://127.0.0.1:8769\"\nunknown = 1\n",
            "unknown field `unknown`",
        ),
    ] {
        let error = parse_cowshed_config(input).expect_err(input).to_string();
        assert!(error.contains(expected), "{input:?}: {error}");
    }
}

#[test]
fn land_section_parses_exec_gates_and_rejects_invalid_combinations() {
    use cowshed_core::declared_land::DeclaredGate;

    let both = parse_cowshed_config(
        r#"
[land]
turn = "repo"
gate_sandbox = ["nx", "run", "root:gate-sandbox"]
gate_host = ["direnv", "exec", ".", "nx", "run", "root:host-e2e"]
"#,
    )
    .expect("both exec gates parse");
    let land = both.land().expect("land section");
    assert!(land.gate().is_none());
    match land.declared_gate() {
        DeclaredGate::Exec { sandbox, host } => {
            assert_eq!(
                sandbox.as_ref().expect("sandbox").argv_strings("topic"),
                vec!["nx", "run", "root:gate-sandbox"]
            );
            assert_eq!(
                host.as_ref().expect("host").argv_strings("topic"),
                vec!["direnv", "exec", ".", "nx", "run", "root:host-e2e"]
            );
        }
        other => panic!("expected DeclaredGate::Exec, got {other:?}"),
    }

    let sandbox_only = parse_cowshed_config(
        r#"
[land]
turn = "repo"
gate_sandbox = ["nx", "run", "root:gate-sandbox"]
"#,
    )
    .expect("sandbox-only exec gate parses");
    assert_eq!(
        sandbox_only.land().expect("land").declared_gate().label(),
        "nx (sandbox)"
    );

    for (input, expected) in [
        (
            r#"[land]
turn = "repo"
"#,
            "declare `gate`, or at least one of `gate_sandbox` and `gate_host`",
        ),
        (
            r#"[land]
turn = "repo"
gate = ["sh", "gate.sh"]
gate_sandbox = ["nx", "run", "gate"]
"#,
            "cannot combine `gate` with `gate_sandbox` or `gate_host`",
        ),
        (
            r#"[land]
turn = "repo"
gate = ["sh", "gate.sh"]
gate_host = ["nx", "run", "host"]
"#,
            "cannot combine `gate` with `gate_sandbox` or `gate_host`",
        ),
    ] {
        let error = parse_cowshed_config(input).expect_err(input).to_string();
        assert!(error.contains(expected), "{input:?}: {error}");
    }
}
