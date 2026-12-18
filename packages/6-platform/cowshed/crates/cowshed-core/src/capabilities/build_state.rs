//! The build-state contribution contract of spec 16: tools keep their own paths, while one
//! checkout link selects the volume holding them. Neither spelling may escape its root.
//!
//! Capability detection contributes the paths of the tools it recognizes; a repository declares
//! the rest in `.cowshed.toml` `[build] state` ([`DeclaredState`]): tool state no capability can
//! detect, such as a patch-development checkout of an upstream project and its build tree, or a
//! per-package trace store. Both are the same contract and travel the same way.

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

use crate::{CowshedError, Result};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct RelPath(PathBuf);

impl RelPath {
    pub fn new(value: &str) -> Result<Self> {
        super::validate_override_directory(value)
            .map(Self)
            .map_err(|reason| {
                CowshedError::integrity(
                    format!("invalid build-state path {value:?}: {reason}"),
                    "repair the capability build-state contribution",
                )
            })
    }

    pub fn as_path(&self) -> &Path {
        &self.0
    }

    pub fn into_path_buf(self) -> PathBuf {
        self.0
    }
}

/// The volume namespace of declared build state: `<checkout path>` lives at
/// `declared/<checkout path>`, apart from every tool's own volume names.
const DECLARED: &str = "declared";

/// Whether a capability's per-tree state travels into an mbx seed.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum SeedRetention {
    /// A legacy state record needs canonical rediscovery before a seed can discard anything.
    #[default]
    Unrecorded,
    Rebuild,
    Retain,
}

/// One build-state entry: a checkout path and where the volume holds it. A declared entry
/// ([`Self::declared`]) may be a pattern ([`Self::pattern`]), which names one path under each
/// directory it selects; a build volume's state records the entry as declared, and the paths it
/// names are read from the repository each time (16_build_volumes.md, "Declared build state").
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildStatePath {
    pub checkout: RelPath,
    pub volume: RelPath,
    pub retention: SeedRetention,
    pub clone_invalid: Vec<RelPath>,
    /// Declared build state a refresh moves aside intact when it finds a real directory at its
    /// path: `.cowshed.toml` `[build] keep`, the declared paths that hold work, such as a patch
    /// worktree. Every other path, declared or a capability's, is a cache the refresh discards.
    pub keep: bool,
}

impl BuildStatePath {
    pub fn new(checkout: &str, volume: &str) -> Result<Self> {
        Ok(Self {
            checkout: RelPath::new(checkout)?,
            volume: RelPath::new(volume)?,
            retention: SeedRetention::Rebuild,
            clone_invalid: Vec::new(),
            keep: false,
        })
    }

    pub fn from_paths(checkout: &Path, volume: &Path) -> Result<Self> {
        fn utf8(path: &Path) -> Result<&str> {
            path.to_str().ok_or_else(|| {
                CowshedError::integrity(
                    format!("build-state path {} is not UTF-8", path.display()),
                    "use a UTF-8 capability directory",
                )
            })
        }
        Self::new(utf8(checkout)?, utf8(volume)?)
    }

    /// The build state a repository declares at the checkout-relative `checkout`
    /// (`.cowshed.toml` `[build] state`), held on the volume at `declared/<checkout>`: a cache,
    /// linked like a capability's, unless [`Self::kept`]. Refuses a path that is not a
    /// normalized relative name, and one naming Git's metadata or cowshed's own checkout
    /// namespace.
    pub fn declared(checkout: &str) -> std::result::Result<Self, &'static str> {
        let path = super::validate_override_directory(checkout)
            .map_err(|_| "must be a nonempty normalized checkout-relative path")?;
        if path.components().any(|part| part.as_os_str() == ".git") {
            return Err("must not name Git metadata");
        }
        if path.starts_with(".cowshed") {
            return Err("must not be inside cowshed's own .cowshed directory");
        }
        Ok(Self {
            volume: RelPath(Path::new(DECLARED).join(&path)),
            checkout: RelPath(path),
            retention: SeedRetention::Retain,
            clone_invalid: Vec::new(),
            keep: false,
        })
    }

    /// This declared path holds work (`[build] keep`): a real directory a refresh finds at it is
    /// moved aside intact, never discarded. Only declared build state is kept: calling this on a
    /// capability's path is a programmer error.
    pub fn kept(mut self) -> Self {
        assert!(
            self.is_declared(),
            "only declared build state is kept, not {}",
            self.checkout.as_path().display()
        );
        self.keep = true;
        self
    }

    /// Keep this capability-owned subtree in a seed instead of rebuilding it.
    pub fn retain(mut self) -> Self {
        self.retention = SeedRetention::Retain;
        self
    }

    pub fn retained(&self) -> bool {
        self.retention == SeedRetention::Retain
    }

    /// A process-identity file relative to this path, removed only from a new clone.
    pub fn discard_on_clone(mut self, relative: &str) -> Result<Self> {
        self.clone_invalid.push(RelPath::new(relative)?);
        Ok(self)
    }

    /// Whether this is declared build state ([`Self::declared`]) rather than a capability's.
    pub fn is_declared(&self) -> bool {
        self.volume.as_path().strip_prefix(DECLARED) == Ok(self.checkout.as_path())
    }

    /// The selector and the literal state of a pattern entry, `<selector>/<state>`: the leading
    /// components up to the last one holding `*`, `?` or `[`, and the literal name after them
    /// ([`DeclaredState::Pattern`]). None for a literal path.
    pub fn pattern(&self) -> Option<(PathBuf, PathBuf)> {
        let parts: Vec<&std::ffi::OsStr> = self
            .checkout
            .as_path()
            .components()
            .map(|part| part.as_os_str())
            .collect();
        let last = parts.iter().rposition(|part| is_glob(part))?;
        Some((
            parts[..=last].iter().collect(),
            parts[last + 1..].iter().collect(),
        ))
    }

    /// The path this pattern entry names at `checkout`, one of its matches: declared there, with
    /// this entry's `[build] keep` and seed policy.
    pub(crate) fn at(&self, checkout: &Path) -> std::result::Result<Self, &'static str> {
        let mut path = Self::declared(checkout.to_str().ok_or("is not UTF-8")?)?;
        path.retention = self.retention;
        path.clone_invalid.clone_from(&self.clone_invalid);
        path.keep = self.keep;
        Ok(path)
    }
}

/// Whether a path component is a pattern level: it holds `*`, `?` or `[`.
pub(crate) fn is_glob(part: &std::ffi::OsStr) -> bool {
    part.to_str()
        .is_some_and(|part| part.contains(['*', '?', '[']))
}

/// Whether the directory `name` is what the selector component `pattern` reads: itself, or a
/// match of its `*`, `?` and `[...]` (`fnmatch(3)`), as Git's glob pathspec reads one level.
pub(crate) fn level_matches(pattern: &std::ffi::OsStr, name: &std::ffi::OsStr) -> bool {
    use std::os::unix::ffi::OsStrExt as _;
    let (Ok(pattern), Ok(name)) = (
        std::ffi::CString::new(pattern.as_bytes()),
        std::ffi::CString::new(name.as_bytes()),
    ) else {
        return false;
    };
    // SAFETY: both are NUL-terminated strings that outlive the call, which only reads them.
    unsafe { libc::fnmatch(pattern.as_ptr(), name.as_ptr(), 0) == 0 }
}

/// One `.cowshed.toml` `[build] state` entry.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum DeclaredState {
    /// A literal checkout path.
    Path(BuildStatePath),
    /// `<selector>/<state>`, e.g. `packages/*/.cache/lmao`. The selector's components hold
    /// `*`, `?` or `[...]` (one directory level each, as Git's glob pathspec reads them) and
    /// select each directory the checkout tracks files under; `state` is the literal path
    /// beneath every selected directory. Expanded against the repository at every refresh
    /// (`build_state_discovery::expand`), so a newly tracked package joins. `keep` is
    /// whether `[build] keep` names it ([`BuildStatePath::kept`]).
    Pattern {
        selector: PathBuf,
        state: PathBuf,
        keep: bool,
    },
}

impl DeclaredState {
    /// The entry `value` spells: a pattern when any component holds `*`, `?` or `[`.
    pub fn parse(value: &str) -> std::result::Result<Self, &'static str> {
        let glob = |part: &std::ffi::OsStr| {
            part.to_str()
                .is_some_and(|part| part.contains(['*', '?', '[']))
        };
        if !value.contains(['*', '?', '[']) {
            return BuildStatePath::declared(value).map(Self::Path);
        }
        let path = super::validate_override_directory(value)
            .map_err(|_| "must be a nonempty normalized checkout-relative path")?;
        if value.contains("**") {
            return Err("must not use `**`: each pattern component selects one directory level");
        }
        let parts: Vec<&std::ffi::OsStr> = path.components().map(|part| part.as_os_str()).collect();
        let last = parts
            .iter()
            .rposition(|part| glob(part))
            .expect("a pattern holds a glob component");
        if last + 1 == parts.len() {
            return Err(
                "must end in a literal name: the pattern selects directories, the name after it \
                 is the state",
            );
        }
        if parts.iter().any(|part| *part == ".git") {
            return Err("must not name Git metadata");
        }
        if parts[0] == ".cowshed" {
            return Err("must not be inside cowshed's own .cowshed directory");
        }
        Ok(Self::Pattern {
            selector: parts[..=last].iter().collect(),
            state: parts[last + 1..].iter().collect(),
            keep: false,
        })
    }

    /// This entry as `[build] keep` whitelists it.
    pub fn kept(self) -> Self {
        match self {
            Self::Path(path) => Self::Path(path.kept()),
            Self::Pattern {
                selector, state, ..
            } => Self::Pattern {
                selector,
                state,
                keep: true,
            },
        }
    }

    /// The entry as `.cowshed.toml` spells it.
    pub fn spelling(&self) -> PathBuf {
        match self {
            Self::Path(path) => path.checkout.as_path().to_owned(),
            Self::Pattern {
                selector, state, ..
            } => selector.join(state),
        }
    }

    /// The build-state entry this declares, a pattern as one entry ([`BuildStatePath::pattern`]).
    pub fn entry(&self) -> BuildStatePath {
        match self {
            Self::Path(path) => path.clone(),
            Self::Pattern {
                selector,
                state,
                keep,
            } => {
                let entry = selector
                    .join(state)
                    .to_str()
                    .ok_or("is not UTF-8")
                    .and_then(BuildStatePath::declared)
                    .expect("a parsed pattern is a valid declared name");
                if *keep { entry.kept() } else { entry }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_state_paths_are_normalized_nonempty_relative_names() {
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
            assert!(
                BuildStatePath::new(invalid, "target").is_err(),
                "{invalid:?}"
            );
            assert!(
                BuildStatePath::new("target", invalid).is_err(),
                "{invalid:?}"
            );
        }
        let state = BuildStatePath::new("apps/web/.nx/cache", "apps/web/nx/cache").unwrap();
        assert_eq!(state.checkout.as_path(), Path::new("apps/web/.nx/cache"));
        assert_eq!(state.volume.as_path(), Path::new("apps/web/nx/cache"));
    }

    #[test]
    fn declared_state_lives_in_its_own_volume_namespace_and_never_names_git_or_cowshed() {
        for invalid in [
            "",
            "/tmp",
            "../outside",
            "a/./b",
            "a/",
            ".git",
            "vendor/.git",
            "vendor/.git/modules",
            ".cowshed",
            ".cowshed/build",
        ] {
            assert!(BuildStatePath::declared(invalid).is_err(), "{invalid:?}");
        }
        let state = BuildStatePath::declared("packages/upstream/.pin").unwrap();
        assert_eq!(
            state.checkout.as_path(),
            Path::new("packages/upstream/.pin")
        );
        assert_eq!(
            state.volume.as_path(),
            Path::new("declared/packages/upstream/.pin")
        );
        assert!(state.is_declared());
        assert!(
            !BuildStatePath::new("target", "target")
                .unwrap()
                .is_declared()
        );
        // A capability directory override can put a tool's state under `declared/`; its volume
        // name is never `declared/` and then its own checkout path.
        assert!(
            !BuildStatePath::new("declared/.codegraph", "declared/codegraph")
                .unwrap()
                .is_declared()
        );
    }

    #[test]
    fn a_pattern_selects_directories_and_names_literal_state_beneath_them() {
        assert_eq!(
            DeclaredState::parse("packages/*/.cache/lmao").unwrap(),
            DeclaredState::Pattern {
                selector: PathBuf::from("packages/*"),
                state: PathBuf::from(".cache/lmao"),
                keep: false,
            }
        );
        assert_eq!(
            DeclaredState::parse("apps/web-[ab]/x?/out").unwrap(),
            DeclaredState::Pattern {
                selector: PathBuf::from("apps/web-[ab]/x?"),
                state: PathBuf::from("out"),
                keep: false,
            }
        );
        assert_eq!(
            DeclaredState::parse(".cache/lmao").unwrap(),
            DeclaredState::Path(BuildStatePath::declared(".cache/lmao").unwrap())
        );
        for (invalid, reason) in [
            ("packages/*", "must end in a literal name"),
            ("packages/*/.cache/*", "must end in a literal name"),
            ("packages/**/.cache", "must not use `**`"),
            ("*/.git/x", "must not name Git metadata"),
            (".cowshed/*/x", "inside cowshed's own"),
            ("/abs/*/x", "normalized checkout-relative"),
            ("a/../*/x", "normalized checkout-relative"),
        ] {
            let error = DeclaredState::parse(invalid).unwrap_err();
            assert!(error.contains(reason), "{invalid:?}: {error}");
        }
        assert_eq!(
            DeclaredState::parse("packages/*/.cache/lmao")
                .unwrap()
                .spelling(),
            Path::new("packages/*/.cache/lmao")
        );
    }
}
