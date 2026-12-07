use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, ExitCode, Stdio};

const USAGE: &str = "usage: cowshed-api-gen <write|check> <cowshed-project-path>, ir-model <cowshed-core-crate-root> <cowshed-gateway-types-crate-root>, or <ir-types|ir-validators> <types-module>";

fn run() -> Result<(), String> {
    let mut arguments = std::env::args_os().skip(1);
    let mode = arguments.next().ok_or(USAGE)?;
    if mode == "ir-types" || mode == "ir-validators" {
        let module = arguments
            .next()
            .ok_or("missing IR types module specifier")?
            .into_string()
            .map_err(|_| "IR types module specifier is not UTF-8")?;
        if arguments.next().is_some() {
            return Err("IR type emission takes one module specifier".into());
        }
        let output = cowshed_api_gen::ir_types(&module)?;
        let text = if mode == "ir-types" {
            output.types
        } else {
            output.validators
        };
        return std::io::stdout()
            .lock()
            .write_all(text.as_bytes())
            .map_err(|error| format!("writing public IR declarations: {error}"));
    }
    if mode == "ir-model" {
        let core = PathBuf::from(arguments.next().ok_or("missing cowshed-core crate root")?);
        let gateway_types = PathBuf::from(
            arguments
                .next()
                .ok_or("missing cowshed-gateway-types crate root")?,
        );
        if arguments.next().is_some() {
            return Err(format!("unexpected argument; {USAGE}"));
        }
        let crates = cowshed_api_gen::OwnerCrates {
            core,
            gateway_types,
        };
        let model = cowshed_api_gen::collect(&crates)?;
        return serde_json::to_writer(std::io::stdout().lock(), &model)
            .map_err(|error| format!("writing public declaration IR: {error}"));
    }
    let project = PathBuf::from(arguments.next().ok_or("missing cowshed project path")?);
    if arguments.next().is_some() {
        return Err(format!("unexpected argument; {USAGE}"));
    }
    let mut files = cowshed_api_gen::generate(&project)?;
    for file in &mut files {
        format_generated(file)?;
    }
    if mode == "write" {
        cowshed_api_gen::write(&files)
    } else if mode == "check" {
        cowshed_api_gen::check(&files)
    } else {
        Err("mode must be write, check, ir-model, ir-types or ir-validators".to_owned())
    }
}

// Write and check compare the same formatted bytes, not a raw emitter against formatter output.
fn format_generated(file: &mut cowshed_api_gen::GeneratedFile) -> Result<(), String> {
    let mut command = match file
        .path
        .extension()
        .and_then(|extension| extension.to_str())
    {
        Some("ts") => {
            let tidy = std::env::var("SMOO_TIDY")
                .ok()
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| "tidy".to_owned());
            let mut stdin_flag = std::ffi::OsString::from("--stdin=");
            stdin_flag.push(file.path.as_os_str());
            let mut command = Command::new(tidy);
            command.arg("up").arg(stdin_flag);
            command
        }
        Some("rs") => {
            let mut command = Command::new("rustfmt");
            command.args(["--edition", "2024", "--emit", "stdout"]);
            command
        }
        _ => return Ok(()),
    };
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("format {}: {error}", file.path.display()))?;
    child
        .stdin
        .take()
        .ok_or("formatter did not open stdin")?
        .write_all(file.contents.as_bytes())
        .map_err(|error| format!("send {} to formatter: {error}", file.path.display()))?;
    let output = child
        .wait_with_output()
        .map_err(|error| format!("format {}: {error}", file.path.display()))?;
    if !output.status.success() {
        return Err(format!(
            "format {} failed ({}): {}",
            file.path.display(),
            output.status,
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    if !output.stderr.is_empty() {
        std::io::stderr()
            .write_all(&output.stderr)
            .map_err(|error| format!("report formatter diagnostics: {error}"))?;
    }
    file.contents = String::from_utf8(output.stdout).map_err(|error| {
        format!(
            "formatter emitted non-UTF-8 for {}: {error}",
            file.path.display()
        )
    })?;
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("cowshed-api-gen: {error}");
            ExitCode::FAILURE
        }
    }
}
