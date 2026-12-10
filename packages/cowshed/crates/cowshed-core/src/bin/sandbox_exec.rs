//! `cowshed-sandbox-exec`: what the cowshed binary is to itself, for a program that links
//! `cowshed-core` and is not the cowshed binary: the sandbox launcher (04_sandbox.md, "Linux
//! enforcement", "The launcher") and a bound command's gate (05_gateway.md "Land turns",
//! `cowshed_core::land_turn::name_gate`). Either is one thread with no argument of its own.

fn main() {
    if let Some(code) = cowshed_core::land_turn::dispatch_gate() {
        std::process::exit(code);
    }
    std::process::exit(cowshed_core::sandbox::launcher_main());
}
