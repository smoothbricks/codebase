use super::test_support::Fixture;
use super::*;

#[test]
fn a_plain_repository_has_only_the_core_executable_probes() {
    let fixture = Fixture::new();
    let detected = detect(&fixture.context(), &BTreeMap::new()).unwrap();
    let core = fixture.core_programs();
    assert!(detected.active.is_empty());
    assert_eq!(
        detected.contribution.bootstrap_programs,
        core.bootstrap_programs
    );
    let mut grants = vec![CapabilityGrant {
        path: crate::host_dirs::support_directory(&fixture.home).join("bin/cowshed"),
        scope: GrantScope::Literal,
        access: GrantAccess::Read,
    }];
    grants.extend(core.grants);
    // Detection hands its grants back sorted and deduplicated.
    grants.sort();
    grants.dedup();
    assert_eq!(detected.contribution.grants, grants);
}

/// The Cargo discovery driver runs `cat`, `mktemp` and `rm` beside the repository's own `cargo`. A
/// job whose shell supplies none of them, on a host whose fixed system directories hold none
/// (NixOS), still runs it because core links each the way it links `bash`.
#[test]
fn the_programs_the_cargo_discovery_driver_runs_are_core_bootstraps() {
    let fixture = Fixture::new();
    let detected = detect(&fixture.context(), &BTreeMap::new()).unwrap();
    for name in build_state_discovery::DRIVER_PROGRAMS {
        let target = bootstrap_program(name, &fixture.program_directories)
            .unwrap()
            .unwrap_or_else(|| {
                panic!("every supported host installs {name} in a conventional directory")
            });
        assert!(
            detected
                .contribution
                .bootstrap_programs
                .contains(&BootstrapProgram { name, target }),
            "{name}: {:?}",
            detected.contribution.bootstrap_programs
        );
    }
}

/// A job without shell activation runs on the bootstrap PATH alone, and NixOS keeps no bash in
/// its fixed system directories: so `#!/usr/bin/env bash` resolves only because core detection
/// links one bash from the host's conventional installation directories, with that resolution's
/// own read grants and nothing else.
#[test]
fn bash_is_a_core_bootstrap_resolved_from_the_host_program_directories() {
    let fixture = Fixture::new();
    let detected = detect(&fixture.context(), &BTreeMap::new()).unwrap();
    let bash = bootstrap_program("bash", &fixture.program_directories)
        .unwrap()
        .expect("every supported host installs a bash in a conventional directory");
    assert!(
        detected
            .contribution
            .bootstrap_programs
            .contains(&BootstrapProgram {
                name: "bash",
                target: bash.clone()
            }),
        "{:?}",
        detected.contribution.bootstrap_programs
    );
    assert!(detected.contribution.grants.contains(&CapabilityGrant {
        path: bash,
        scope: GrantScope::Literal,
        access: GrantAccess::Read,
    }));
}

#[test]
fn the_installed_cowshed_is_a_core_bootstrap_without_controller_data_authority() {
    let fixture = Fixture::new();
    let bin = crate::host_dirs::support_directory(&fixture.home).join("bin");
    fs::create_dir_all(&bin).unwrap();
    let program = bin.join("cowshed-build");
    fs::write(&program, "#!/bin/sh\n").unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).unwrap();
    std::os::unix::fs::symlink("cowshed-build", bin.join("cowshed")).unwrap();

    let detected = detect(&fixture.context(), &BTreeMap::new()).unwrap();
    assert!(
        detected.active.is_empty(),
        "core bootstrap needs no project capability"
    );
    let core = fixture.core_programs();
    let mut programs = vec![BootstrapProgram {
        name: "cowshed",
        target: program.clone(),
    }];
    programs.extend(core.bootstrap_programs);
    // Detection hands its programs back sorted, like its grants.
    programs.sort();
    assert_eq!(detected.contribution.bootstrap_programs, programs);
    let mut grants = [bin.join("cowshed"), program]
        .map(|path| CapabilityGrant {
            path,
            scope: GrantScope::Literal,
            access: GrantAccess::Read,
        })
        .to_vec();
    grants.extend(core.grants);
    grants.sort();
    grants.dedup();
    assert_eq!(detected.contribution.grants, grants);
    assert!(detected.contribution.shared_caches.is_empty());
}

/// Preparation mirrors the installed `cowshed` bootstrap into the job's private HOME so the npm
/// launcher finds it through `~` without adding any filesystem grant beyond the stable link and
/// its resolved executable; when no install exists nothing is created, and after an install is
/// removed the next preparation removes the stale link (15_capabilities.md, "Bootstrap
/// executables").
#[test]
fn preparation_links_the_installed_cowshed_into_the_private_home_without_extra_grants() {
    let fixture = Fixture::new();
    let private_home = fixture.environment.join("home");
    let private_install =
        crate::host_dirs::installed_binary_directory(&private_home).join("cowshed");

    let without_install = detect(&fixture.context(), &BTreeMap::new()).unwrap();
    crate::runtime::supervisor::prepare_private_environment(
        &fixture.root,
        &fixture.environment,
        None,
        &without_install.contribution,
    )
    .unwrap();
    assert!(
        fs::read_dir(&private_home).unwrap().next().is_none(),
        "no host install creates nothing in the private HOME"
    );

    let bin = crate::host_dirs::installed_binary_directory(&fixture.home);
    fs::create_dir_all(&bin).unwrap();
    let program = bin.join("cowshed-build");
    fs::write(&program, "#!/bin/sh\n").unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).unwrap();
    let stable = bin.join("cowshed");
    std::os::unix::fs::symlink("cowshed-build", &stable).unwrap();

    let with_install = detect(&fixture.context(), &BTreeMap::new()).unwrap();
    let mut expected_grants = [stable.clone(), program.clone()]
        .map(|path| CapabilityGrant {
            path,
            scope: GrantScope::Literal,
            access: GrantAccess::Read,
        })
        .to_vec();
    expected_grants.extend(fixture.core_programs().grants);
    expected_grants.sort();
    expected_grants.dedup();
    assert_eq!(with_install.contribution.grants, expected_grants);
    assert!(with_install.contribution.shared_caches.is_empty());

    crate::runtime::supervisor::prepare_private_environment(
        &fixture.root,
        &fixture.environment,
        None,
        &with_install.contribution,
    )
    .unwrap();
    assert_eq!(fs::read_link(&private_install).unwrap(), program);
    assert_eq!(fs::canonicalize(&private_install).unwrap(), program);

    fs::remove_file(&stable).unwrap();
    let after_removal = detect(&fixture.context(), &BTreeMap::new()).unwrap();
    crate::runtime::supervisor::prepare_private_environment(
        &fixture.root,
        &fixture.environment,
        None,
        &after_removal.contribution,
    )
    .unwrap();
    assert!(
        fs::symlink_metadata(&private_install).is_err(),
        "a removed host install leaves no stale private HOME link"
    );
}

#[test]
fn a_detector_conflicting_with_the_core_program_returns_a_typed_conflict() {
    let mut output = CapabilityContribution {
        bootstrap_programs: vec![BootstrapProgram {
            name: "cowshed",
            target: PathBuf::from("/installed/cowshed"),
        }],
        ..CapabilityContribution::default()
    };
    let mut owners =
        BTreeMap::from([(ContributionKey::Program("cowshed"), ContributionOwner::Core)]);
    let error = merge(
        &mut output,
        &mut owners,
        CapabilityId::Nx,
        CapabilityContribution {
            bootstrap_programs: vec![BootstrapProgram {
                name: "cowshed",
                target: PathBuf::from("/different/cowshed"),
            }],
            ..CapabilityContribution::default()
        },
    )
    .unwrap_err();
    assert_eq!(error.code, crate::ErrorCode::Conflict);
    assert!(error.message.contains("core") && error.message.contains("nx"));
    assert!(error.message.contains("cowshed"));
}

#[test]
fn an_override_cannot_enable_an_absent_convention() {
    let fixture = Fixture::new();
    let overrides = BTreeMap::from([(
        CapabilityId::Nx,
        CapabilityOverride {
            disabled: false,
            directory: Some(PathBuf::from("frontend")),
        },
    )]);
    assert!(
        detect(&fixture.context(), &overrides)
            .unwrap()
            .active
            .is_empty()
    );
    fixture.files(&["nx.json"]);
    assert!(
        detect(&fixture.context(), &overrides)
            .unwrap()
            .active
            .is_empty()
    );
    fixture.files(&["frontend/nx.json"]);
    let detected = detect(&fixture.context(), &overrides).unwrap();
    assert_eq!(detected.active, [CapabilityId::Nx]);
    assert_eq!(
        detected.contribution.env.get("NX_WORKSPACE_ROOT_PATH"),
        Some(&EnvAction::Own(
            fixture.root.join("frontend").into_os_string()
        ))
    );
    assert!(
        detected
            .contribution
            .daemon_isolation
            .discard_at_mint
            .contains(&PathBuf::from("frontend/.nx/workspace-data/d"))
    );
}

#[test]
fn a_disabled_capability_does_not_inspect_its_convention() {
    let fixture = Fixture::new();
    std::os::unix::fs::symlink("/etc/hosts", fixture.root.join("nx.json")).unwrap();
    let overrides = BTreeMap::from([(
        CapabilityId::Nx,
        CapabilityOverride {
            disabled: true,
            directory: None,
        },
    )]);
    assert!(
        detect(&fixture.context(), &overrides)
            .unwrap()
            .active
            .is_empty()
    );
    assert!(detect(&fixture.context(), &BTreeMap::new()).is_err());
}

#[test]
fn conventions_and_override_directories_cannot_escape_the_workspace() {
    let fixture = Fixture::new();
    std::os::unix::fs::symlink("/etc/hosts", fixture.root.join("nx.json")).unwrap();
    assert!(detect(&fixture.context(), &BTreeMap::new()).is_err());
    fs::remove_file(fixture.root.join("nx.json")).unwrap();
    std::os::unix::fs::symlink("/etc", fixture.root.join("outside")).unwrap();
    let overrides = BTreeMap::from([(
        CapabilityId::Nx,
        CapabilityOverride {
            disabled: false,
            directory: Some(PathBuf::from("outside")),
        },
    )]);
    assert!(detect(&fixture.context(), &overrides).is_err());
    for invalid in [
        "",
        "/tmp",
        "../outside",
        "a/../b",
        "./a",
        "a//b",
        "a/./b",
        "a/",
        "a\0b",
    ] {
        assert!(validate_override_directory(invalid).is_err(), "{invalid:?}");
    }
    assert_eq!(
        validate_override_directory("tools/project").unwrap(),
        Path::new("tools/project")
    );
}

#[test]
fn a_convention_must_be_a_regular_file_and_missing_is_not_an_error() {
    let fixture = Fixture::new();
    assert!(!convention_file(&fixture.root, &fixture.root.join("nx.json")).unwrap());
    fs::create_dir(fixture.root.join("nx.json")).unwrap();
    assert!(convention_file(&fixture.root, &fixture.root.join("nx.json")).is_err());
}

#[test]
fn convention_checks_accept_symlinked_workspace_roots_and_still_reject_escapes() {
    use cowshed_os::test_backstop::CommandBackstop as _;
    let scratch = crate::temp_root::TempRoot::new_in(&std::env::temp_dir(), "symlink-workspace");
    let real_workspace = scratch.join("real/repo");
    let link_parent = scratch.join("link");
    let linked_workspace = link_parent.join("repo");
    let outside = scratch.join("outside.toml");
    fs::create_dir_all(real_workspace.join("packages/app")).unwrap();
    fs::create_dir_all(&link_parent).unwrap();
    fs::write(
        real_workspace.join("Cargo.toml"),
        "[package]\nname = \"demo\"\n",
    )
    .unwrap();
    fs::write(&outside, "secret").unwrap();
    std::os::unix::fs::symlink(&real_workspace, &linked_workspace).unwrap();
    std::os::unix::fs::symlink(&outside, real_workspace.join("escape.toml")).unwrap();

    // A convention file or project directory reached through a symlinked workspace root
    // (such as macOS `/var/folders/...` -> `/private/var/folders/...`) stays inside the workspace.
    assert!(convention_file(&linked_workspace, &linked_workspace.join("Cargo.toml")).unwrap());
    validate_project_directory(&linked_workspace, &linked_workspace.join("packages/app")).unwrap();

    // A symlink inside the workspace pointing outside it is still refused as SandboxDenied.
    let escaped =
        convention_file(&linked_workspace, &linked_workspace.join("escape.toml")).unwrap_err();
    assert_eq!(escaped.code, crate::ErrorCode::SandboxDenied);
    assert!(escaped.message.contains("escapes workspace"), "{escaped}");

    // `tracked_manifest_fingerprint` works cleanly when rooted through the symlink.
    let output = crate::git::git_command_at(&linked_workspace)
        .args(["init", "--quiet"])
        .output_bounded()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let output = crate::git::git_command_at(&linked_workspace)
        .args(["add", "--", "Cargo.toml"])
        .output_bounded()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let linked_fp = tracked_manifest_fingerprint(&linked_workspace).unwrap();
    let real_fp = tracked_manifest_fingerprint(&real_workspace).unwrap();
    assert_eq!(linked_fp, real_fp);

    // Non-existent synthetic workspaces must not fail capability detection eagerly.
    let absent_workspace = scratch.join("never-created/repo");
    let absent_env = absent_workspace.join(".cowshed");
    let absent_runtime = absent_env.join("run");
    assert!(!convention_file(&absent_workspace, &absent_workspace.join("Cargo.toml")).unwrap());
    validate_project_directory(&absent_workspace, &absent_workspace.join("packages/app")).unwrap();
    let detected = detect_for_workspace(&DetectionContext {
        workspace_root: &absent_workspace,
        project_root: &absent_workspace,
        command_cwd: &absent_workspace,
        home: &scratch,
        repository_caches: &[],
        environment_root: &absent_env,
        runtime_dir: &absent_runtime,
        trust_bundle: None,
        program_directories: &[],
        build_cache: None,
    })
    .unwrap();
    assert!(detected.active.is_empty(), "{detected:?}");
}

fn merge_environment(
    first: (&'static str, EnvAction),
    second: (&'static str, EnvAction),
) -> Result<CapabilityContribution> {
    let mut output = CapabilityContribution::default();
    let mut owners = BTreeMap::new();
    for (id, (name, action)) in [(CapabilityId::Cargo, first), (CapabilityId::Go, second)] {
        merge(
            &mut output,
            &mut owners,
            id,
            CapabilityContribution {
                env: BTreeMap::from([(name, action)]),
                ..Default::default()
            },
        )?;
    }
    Ok(output)
}

#[test]
fn environment_conflicts_name_both_providers_and_equal_values_coalesce() {
    let error = merge_environment(
        ("TOOL_CACHE", EnvAction::Own("one".into())),
        ("TOOL_CACHE", EnvAction::Own("two".into())),
    )
    .unwrap_err()
    .to_string();
    for word in ["cargo", "go", "TOOL_CACHE"] {
        assert!(error.contains(word), "{error}");
    }
    let output = merge_environment(
        ("TOOL_CACHE", EnvAction::Unset),
        ("TOOL_CACHE", EnvAction::Unset),
    )
    .unwrap();
    assert_eq!(output.env.len(), 1);
    assert!(
        merge_environment(
            ("HOME", EnvAction::Own("host".into())),
            ("HOME", EnvAction::Unset)
        )
        .is_err()
    );
}

#[test]
fn conflicting_executables_and_cache_targets_fail_without_order_dependence() {
    for reverse in [false, true] {
        let sources = if reverse {
            ["two", "one"]
        } else {
            ["one", "two"]
        };
        for executable in [false, true] {
            let mut output = CapabilityContribution::default();
            let mut owners = BTreeMap::new();
            for (index, source) in sources.into_iter().enumerate() {
                let mut contribution = CapabilityContribution::default();
                if executable {
                    contribution.bootstrap_programs.push(BootstrapProgram {
                        name: "tool",
                        target: PathBuf::from(source),
                    });
                } else {
                    contribution.shared_caches.push(SharedCache {
                        path: PathBuf::from(source),
                        private_link: Some(PathBuf::from("cache/tool")),
                        access: crate::capabilities::GrantAccess::ReadWrite,
                    });
                }
                let result = merge(
                    &mut output,
                    &mut owners,
                    if index == 0 {
                        CapabilityId::Cargo
                    } else {
                        CapabilityId::Go
                    },
                    contribution,
                );
                if index == 0 {
                    result.unwrap();
                } else {
                    let error = result.unwrap_err().to_string();
                    assert!(error.contains("cargo") && error.contains("go"), "{error}");
                }
            }
        }
    }
}

#[test]
fn normalization_coalesces_grants_without_broadening_literals() {
    let grant = |path: &str, scope, access| CapabilityGrant {
        path: path.into(),
        scope,
        access,
    };
    let mut contribution = CapabilityContribution {
        grants: vec![
            grant("/cache", GrantScope::Subtree, GrantAccess::ReadWrite),
            grant("/cache/child", GrantScope::Literal, GrantAccess::Read),
            grant(
                "/cache/child",
                GrantScope::Literal,
                GrantAccess::ReadMetadata,
            ),
            grant("/cache", GrantScope::Subtree, GrantAccess::ReadWrite),
            grant("/other", GrantScope::Literal, GrantAccess::ReadWrite),
            grant("/other", GrantScope::Subtree, GrantAccess::Read),
            grant("/other", GrantScope::Subtree, GrantAccess::ReadMetadata),
            grant("/lookup", GrantScope::Subtree, GrantAccess::ReadMetadata),
        ],
        ..Default::default()
    };
    normalize(&mut contribution);
    assert_eq!(contribution.grants.len(), 4);
    assert!(
        contribution
            .grants
            .contains(&grant("/other", GrantScope::Subtree, GrantAccess::Read))
    );
}

/// A Nix profile link resolves through generation links beneath HOME before it leaves for the
/// store, and the sandboxed search refuses the whole lookup unless every one is named. Each link
/// a bootstrap candidate follows beneath HOME is granted as a literal, and so is where a lookup
/// ends beneath HOME; nothing the lookup only passes through, and nothing past HOME.
#[test]
fn a_bootstrap_candidate_grants_each_home_link_its_lookup_follows() {
    let fixture = Fixture::new();
    let home = &fixture.home;
    let profiles = home.join(".local/state/nix/profiles");
    let store = fixture.root.join("store/profile");
    fs::create_dir_all(&profiles).unwrap();
    fs::create_dir_all(store.join("bin")).unwrap();
    let program = store.join("bin/direnv");
    fs::write(&program, "#!/bin/sh\n").unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).unwrap();
    let link = |link: &Path, target: &Path| std::os::unix::fs::symlink(target, link).unwrap();
    link(&home.join(".nix-profile"), &profiles.join("profile"));
    link(&profiles.join("profile"), Path::new("profile-1-link"));
    link(&profiles.join("profile-1-link"), &store);
    // A second profile whose generation is gone ends its lookup beneath HOME.
    link(
        &home.join(".local/state/nix/profile"),
        Path::new("profiles/missing"),
    );
    let directories = [
        home.join(".nix-profile/bin"),
        home.join(".local/state/nix/profile/bin"),
    ];

    let mut contribution = CapabilityContribution::default();
    add_bootstrap(
        &mut contribution,
        &fixture.context(),
        "direnv",
        &directories,
    )
    .unwrap();

    let granted: std::collections::BTreeSet<_> = contribution
        .grants
        .iter()
        .inspect(|grant| {
            assert_eq!(
                (grant.scope, grant.access),
                (GrantScope::Literal, GrantAccess::Read),
                "{grant:?}"
            );
        })
        .map(|grant| grant.path.clone())
        .collect();
    assert_eq!(
        granted,
        [
            home.join(".nix-profile/bin/direnv"),
            home.join(".nix-profile"),
            profiles.join("profile"),
            profiles.join("profile-1-link"),
            home.join(".local/state/nix/profile/bin/direnv"),
            home.join(".local/state/nix/profile"),
            profiles.join("missing"),
            program.clone(),
        ]
        .into_iter()
        .collect()
    );
    assert_eq!(
        contribution.bootstrap_programs,
        [BootstrapProgram {
            name: "direnv",
            target: program,
        }]
    );
}

/// A lookup that leaves HOME is resolved on outside it, since a link or directory there may lead
/// back beneath HOME: each HOME link it re-enters through is recorded, and so is where it ends
/// when that is beneath HOME. Nothing outside HOME is recorded.
#[test]
fn a_lookup_that_leaves_home_records_the_home_links_it_reenters_through() {
    let fixture = Fixture::new();
    let home = &fixture.home;
    let outside = fixture.root.join("outside");
    let store = fixture.root.join("store/profile");
    let profiles = home.join(".local/state/nix/profiles");
    for directory in [outside.join("tree"), profiles.clone(), store.join("bin")] {
        fs::create_dir_all(directory).unwrap();
    }
    fs::write(store.join("bin/direnv"), "").unwrap();
    let link = |link: &Path, target: &Path| std::os::unix::fs::symlink(target, link).unwrap();
    // Out through a link, back in through another.
    link(&home.join(".nix-profile"), &outside.join("profile"));
    link(&outside.join("profile"), &profiles.join("profile-2-link"));
    link(&profiles.join("profile-2-link"), &store);
    // Out to a directory, back in through a link inside it.
    link(&home.join(".tools"), &outside.join("tree"));
    link(&outside.join("tree/bin"), &home.join(".local/bin-link"));
    link(&home.join(".local/bin-link"), &store.join("bin"));
    // Out, back in, and ending beneath HOME at a generation that is gone.
    link(&home.join(".gone"), &outside.join("gone"));
    link(&outside.join("gone"), &profiles.join("profile-3-link"));

    for (candidate, expected) in [
        (
            home.join(".nix-profile/bin/direnv"),
            vec![home.join(".nix-profile"), profiles.join("profile-2-link")],
        ),
        (
            home.join(".tools/bin/direnv"),
            vec![home.join(".tools"), home.join(".local/bin-link")],
        ),
        (
            home.join(".gone/bin/direnv"),
            vec![home.join(".gone"), profiles.join("profile-3-link")],
        ),
    ] {
        assert_eq!(
            home_lookup_trail(home, &candidate).unwrap(),
            expected,
            "{}",
            candidate.display()
        );
    }
}

/// The walk refuses a lookup exactly where the kernel does: a chain of the platform's bound of
/// links resolves in both, and one link more is `ELOOP` in both.
#[test]
fn the_lookup_walk_follows_as_many_links_as_the_kernel() {
    let fixture = Fixture::new();
    for length in [MAX_FOLLOWED_LINKS, MAX_FOLLOWED_LINKS + 1] {
        let directory = fixture.home.join(format!("chain-{length}"));
        fs::create_dir_all(&directory).unwrap();
        fs::write(directory.join("program"), "").unwrap();
        for index in 0..length {
            let target = if index + 1 == length {
                PathBuf::from("program")
            } else {
                PathBuf::from((index + 1).to_string())
            };
            std::os::unix::fs::symlink(target, directory.join(index.to_string())).unwrap();
        }
        let start = directory.join("0");
        let kernel = fs::metadata(&start)
            .map(|_| ())
            .map_err(|error| error.raw_os_error());
        let walked = home_lookup_trail(&fixture.home, &start);
        if length == MAX_FOLLOWED_LINKS {
            assert_eq!(kernel, Ok(()), "the kernel follows {length} links");
            assert_eq!(
                walked.unwrap().len(),
                length + 1,
                "every link and the program"
            );
        } else {
            assert_eq!(
                kernel,
                Err(Some(libc::ELOOP)),
                "the kernel refuses {length} links"
            );
            assert!(walked.is_err(), "the walk refuses {length} links");
        }
    }
}

#[test]
fn overlapping_build_state_contributions_are_refused_and_identical_ones_coalesce() {
    let path = |checkout, volume| BuildStatePath::new(checkout, volume).unwrap();
    for conflicting in [
        path("target/debug", "other"),
        path("other", "target/debug"),
        path("target", "different"),
        path("different", "target"),
    ] {
        for reverse in [false, true] {
            let mut paths = vec![path("target", "target"), conflicting.clone()];
            if reverse {
                paths.reverse();
            }
            let mut output = CapabilityContribution::default();
            let first = paths.remove(0);
            merge_build_state(&mut output.build_state, vec![first]).unwrap();
            assert!(merge_build_state(&mut output.build_state, paths).is_err());
        }
    }
    let mut output = CapabilityContribution::default();
    merge_build_state(
        &mut output.build_state,
        vec![path("target", "target"), path("target", "target")],
    )
    .unwrap();
    normalize(&mut output);
    assert_eq!(output.build_state, vec![path("target", "target")]);
}

/// A shared tool home names the host's own directories: the cache directories as read-write
/// shared caches, a split root as a literal read beside its state files, and the variable as the
/// host path a caller's own value cannot replace.
#[test]
fn a_shared_tool_home_is_carved_back_at_the_host_path() {
    static WHOLE: SharedToolHome = SharedToolHome {
        variable: Some("TEST_CACHE"),
        home: ".test-cache",
        layout: SharedLayout::Whole,
    };
    static SPLIT: SharedToolHome = SharedToolHome {
        variable: None,
        home: ".tool",
        layout: SharedLayout::Split {
            caches: &["cache"],
            state_files: &[".lock"],
        },
    };
    let fixture = Fixture::new();
    let mut contribution = CapabilityContribution::default();
    add_shared_tool_home(&mut contribution, &fixture.home, &WHOLE);
    add_shared_tool_home(&mut contribution, &fixture.home, &SPLIT);
    let whole = fixture.home.join(".test-cache");
    let split = fixture.home.join(".tool");
    assert_eq!(
        contribution.env,
        BTreeMap::from([("TEST_CACHE", EnvAction::Own(whole.clone().into()))])
    );
    assert_eq!(
        contribution.shared_caches,
        vec![
            SharedCache {
                path: whole,
                private_link: None,
                access: crate::capabilities::GrantAccess::ReadWrite,
            },
            SharedCache {
                path: split.join("cache"),
                private_link: None,
                access: crate::capabilities::GrantAccess::ReadWrite,
            },
        ]
    );
    assert_eq!(
        contribution.grants,
        vec![
            CapabilityGrant {
                path: split.clone(),
                scope: GrantScope::Literal,
                access: GrantAccess::Read,
            },
            CapabilityGrant {
                path: split.join(".lock"),
                scope: GrantScope::Literal,
                access: GrantAccess::ReadWrite,
            },
        ]
    );
}

/// `[caches] home` entries from main's configuration are shared where the host keeps them and
/// linked from the private HOME, so `$HOME/<path>` reaches the same bytes in every sandbox.
#[test]
fn repository_caches_are_shared_and_linked_from_the_private_home() {
    let fixture = Fixture::new();
    let declared = [PathBuf::from(".cache/ttsc")];
    let context = DetectionContext {
        repository_caches: &declared,
        ..fixture.context()
    };
    let detected = detect(&context, &BTreeMap::new()).unwrap();
    assert!(detected.active.is_empty());
    assert_eq!(
        detected.contribution.shared_caches,
        vec![SharedCache {
            path: fixture.home.join(".cache/ttsc"),
            private_link: Some(fixture.environment.join("home/.cache/ttsc")),
            access: crate::capabilities::GrantAccess::ReadWrite,
        }]
    );
}
