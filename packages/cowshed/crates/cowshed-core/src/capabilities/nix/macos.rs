//! macOS-specific Nix capability grants and TLS wiring.

use std::path::Path;

use super::{CapabilityContribution, EnvAction};

/// Nix store and system configuration directories read by sandboxed Nix clients on macOS
/// (`/etc` is a symlink to `/private/etc`).
pub(super) const CONFIG_PATHS: &[&str] = &["/nix", "/etc/nix", "/private/etc/nix"];

/// Point the sandboxed Nix client at the workspace trust bundle. On macOS, `/etc/nix/nix.conf`
/// commonly pins `ssl-cert-file`, which outranks `NIX_SSL_CERT_FILE`, so `NIX_CONFIG` overrides
/// it while preserving any caller-supplied lines.
pub(super) fn apply_trust_bundle(contribution: &mut CapabilityContribution, bundle: &Path) {
    contribution.env.insert(
        "NIX_SSL_CERT_FILE",
        EnvAction::Default(bundle.as_os_str().to_owned()),
    );
    contribution.env.insert(
        "NIX_CONFIG",
        EnvAction::Append(format!("ssl-cert-file = {}", bundle.display())),
    );
}
