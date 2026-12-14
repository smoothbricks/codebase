//! `cowshed sandbox --dir <path> [--cwd <rel>] [--read <path>]... [--env <KEY=VALUE>]... [--ro] [--loopback-any] -- <cmd...>`:
//! run one argv command in an ephemeral directory sandbox without adopting a project or contacting
//! the cowshed daemon.

use std::io::Write;
use std::os::unix::process::ExitStatusExt as _;

use cowshed_core::CowshedError;
use cowshed_core::ephemeral_sandbox::{self, EphemeralSandboxRequest};

use crate::args::SandboxArgs;
use crate::output::Output;

/// Convert parsed CLI arguments into a [`cowshed_core::ephemeral_sandbox::EphemeralSandboxRequest`].
#[must_use]
pub fn request(args: &SandboxArgs) -> EphemeralSandboxRequest {
    EphemeralSandboxRequest {
        dir: args.dir.clone(),
        cwd: args.cwd.clone(),
        read: args.read.clone(),
        env: args.env.clone(),
        mode: args.mode,
        loopback_any: args.loopback_any,
        argv: args.argv.clone(),
    }
}

/// Run the sandboxed command and answer its exit code. Wrapper and sandbox-policy failures are
/// reported on stderr and exit with the wrapper codes `exec` uses (100–106).
pub async fn dispatch<W, E>(args: &SandboxArgs, output: &mut Output<W, E>) -> i32
where
    W: Write + Send,
    E: Write + Send,
{
    let req = request(args);
    let outcome = tokio::task::spawn_blocking(move || ephemeral_sandbox::run(&req))
        .await
        .map_err(|error| {
            CowshedError::internal(format!(
                "the ephemeral sandbox runner thread failed: {error}"
            ))
        })
        .and_then(|result| result);

    match outcome {
        Ok(ran) => match (ran.status.code(), ran.status.signal()) {
            (Some(code), _) => code,
            (None, Some(signal)) => 128 + signal,
            (None, None) => {
                let error = CowshedError::internal(
                    "the sandboxed command ended, but the kernel reported neither its exit code nor its signal",
                );
                let _ = output
                    .error(&error.message)
                    .and_then(|()| output.hint(&error.hint));
                i32::from(error.exec_wrapper_exit_code())
            }
        },
        Err(error) => {
            let code = i32::from(error.exec_wrapper_exit_code());
            let _ = output
                .error(&error.message)
                .and_then(|()| output.hint(&error.hint));
            code
        }
    }
}
