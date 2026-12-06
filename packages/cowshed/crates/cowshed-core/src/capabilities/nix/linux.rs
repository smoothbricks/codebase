//! Linux-specific Nix capability grants and TLS wiring.

use std::path::Path;

use super::{CapabilityContribution, EnvAction};

/// Nix store and system configuration directories read by sandboxed Nix clients on Linux.
pub(super) const CONFIG_PATHS: &[&str] = &["/nix", "/etc/nix"];

/// Point the sandboxed Nix client at the workspace trust bundle without poisoning a host
/// `nix-daemon`: on Linux, standard `nix.conf` files do not pin `ssl-cert-file`, whereas
/// `NIX_CONFIG` marks `ssl-cert-file` as overridden and sends the workspace-local path to
/// `nix-daemon` over `wopSetOptions`, breaking daemons in another mount namespace (such as
/// host-mounted container daemons or systemd-isolated daemons).
pub(super) fn apply_trust_bundle(contribution: &mut CapabilityContribution, bundle: &Path) {
    contribution.env.insert(
        "NIX_SSL_CERT_FILE",
        EnvAction::Default(bundle.as_os_str().to_owned()),
    );
}
