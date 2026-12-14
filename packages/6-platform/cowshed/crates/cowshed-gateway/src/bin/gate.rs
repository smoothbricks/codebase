//! The bound-command gate of this crate's integration tests (05_gateway.md "Land turns"): a test
//! process links `cowshed-core` and is not the cowshed binary, so it names this executable
//! (`cowshed_core::land_turn::name_gate`), which Cargo builds for those tests.

fn main() {
    std::process::exit(cowshed_core::land_turn::dispatch_gate().unwrap_or(64));
}
