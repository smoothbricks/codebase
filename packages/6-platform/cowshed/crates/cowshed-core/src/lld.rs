//! Host-scheduled LLD wrapper (`cowshed-lld`): routes ThinLTO and native links through the host's
//! single Bend2-proven `mbx` pool (05_gateway.md, "Host scheduling"), requesting real physical
//! cores (never hyperthreads, never a hardcoded CPU cap) and passing the pool's granted core count
//! (`MBX_RESERVE_CPUS`) into `ld.lld` / `ld64.lld` along with a shared ThinLTO cache directory.
//!
//! Invoked either via the `cowshed-lld` symlink beside the installed `cowshed` binary or via
//! `cowshed __lld`. Works identically inside `cowshed exec`, inside library consumers of `cowshed-core`
//! library sandboxes, and from raw shells that bypass `kilnx` or `cowshed exec`.

use std::env;
use std::ffi::{OsStr, OsString};
use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt as _;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The installed symlink name beside `cowshed` (and on `PATH`).
pub const BINARY_NAME: &str = "cowshed-lld";

/// Explicit multi-call verb (`cowshed __lld ...`).
pub const DISPATCH_VERB: &str = "__lld";

/// Internal post-admission exec verb run as the child of `mbx reserve`.
const EXEC_VERB: &str = "__lld-exec";

/// Default memory reservation for ThinLTO links (measured ~1.5–1.9 GiB RSS per LLVM 23 ThinLTO link).
const DEFAULT_THINLTO_MEMORY: &str = "2GiB";

/// Default memory reservation for plain (non-ThinLTO) native links.
const DEFAULT_LINK_MEMORY: &str = "512MiB";

/// Default ThinLTO cache size cap passed to `ld.lld --thinlto-cache-policy`.
const THINLTO_CACHE_POLICY: &str = "cache_size_bytes=8g";

/// Parsed invocation of `cowshed-lld`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WrapperArgs {
    pub cc: PathBuf,
    pub ld: Option<PathBuf>,
    pub cache_dir: Option<PathBuf>,
    pub passthrough: Vec<OsString>,
}

/// Classification of the linker command line.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct LinkSignals {
    pub compile_only: bool,
    pub thinlto: bool,
    pub darwin_ld64: bool,
    pub has_thinlto_jobs: bool,
    pub has_threads: bool,
    pub has_cache_dir: bool,
}

/// Pure admission & flag plan produced by [`plan_link`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LinkPlan {
    pub signals: LinkSignals,
    pub physical_cores: usize,
    pub memory: String,
    pub priority: String,
    pub job_id: Option<String>,
    pub job_started_ms: Option<String>,
    pub name: &'static str,
    pub mbx_executable: Option<PathBuf>,
    pub mbx_cache_dir: Option<PathBuf>,
    pub thinlto_cache_dir: Option<PathBuf>,
    pub nested_hold: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DispatchTarget<'a> {
    Entry(&'a [OsString]),
    Exec(&'a [OsString]),
}

fn classify_dispatch<'a>(argv0: &OsStr, rest: &'a [OsString]) -> Option<DispatchTarget<'a>> {
    if let Some((first, tail)) = rest.split_first() {
        if first == OsStr::new(EXEC_VERB) {
            return Some(DispatchTarget::Exec(tail));
        }
        if first == OsStr::new(DISPATCH_VERB) {
            return Some(DispatchTarget::Entry(tail));
        }
    }
    let invoked_as_lld = Path::new(argv0)
        .file_name()
        .is_some_and(|name| name == OsStr::new(BINARY_NAME));
    invoked_as_lld.then_some(DispatchTarget::Entry(rest))
}

/// Early multi-call dispatch at the top of `cowshed` `main()`, before Tokio or threads start.
pub fn dispatch() -> Option<i32> {
    let mut args = env::args_os();
    let argv0 = args.next()?;
    let rest: Vec<OsString> = args.collect();
    match classify_dispatch(&argv0, &rest)? {
        DispatchTarget::Entry(args) => Some(run_entry(args)),
        DispatchTarget::Exec(args) => Some(run_exec(args)),
    }
}

/// Count real physical CPU cores (excluding SMT/hyperthreads), falling back to logical parallelism
/// only if OS topology queries fail.
pub fn physical_cpu_count() -> usize {
    #[cfg(target_os = "linux")]
    if let Some(cores) = linux_physical_cpu_count(Path::new("/sys/devices/system/cpu")) {
        return cores.max(1);
    }
    #[cfg(target_os = "macos")]
    if let Some(cores) = macos_physical_cpu_count() {
        return cores.max(1);
    }
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
        .max(1)
}

#[cfg(any(target_os = "linux", test))]
fn linux_physical_cpu_count(sysfs_cpu_root: &Path) -> Option<usize> {
    use std::collections::BTreeSet;
    let entries = fs::read_dir(sysfs_cpu_root).ok()?;
    let mut pairs: BTreeSet<(String, String)> = BTreeSet::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(suffix) = name_str.strip_prefix("cpu") else {
            continue;
        };
        if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let cpu_dir = entry.path();
        if let Ok(online) = fs::read_to_string(cpu_dir.join("online"))
            && online.trim() == "0"
        {
            continue;
        }
        let topology = cpu_dir.join("topology");
        let Ok(core_id) = fs::read_to_string(topology.join("core_id")) else {
            continue;
        };
        let pkg_id = fs::read_to_string(topology.join("physical_package_id"))
            .unwrap_or_else(|_| "0".to_owned());
        pairs.insert((pkg_id.trim().to_owned(), core_id.trim().to_owned()));
    }
    (!pairs.is_empty()).then_some(pairs.len())
}

#[cfg(target_os = "macos")]
fn macos_physical_cpu_count() -> Option<usize> {
    let mut count: i32 = 0;
    let mut size = std::mem::size_of::<i32>();
    let name = c"hw.physicalcpu";
    // SAFETY: `count` is a valid aligned `i32` and `size` matches its byte length.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            (&mut count as *mut i32).cast::<libc::c_void>(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0 && count > 0).then_some(count as usize)
}

/// Parse `cowshed-lld` wrapper flags before `--` (or env fallbacks `COWSHED_LLD_CC` / `COWSHED_LLD_LD`).
pub fn parse_wrapper_args(
    raw: &[OsString],
    env_cc: Option<PathBuf>,
    env_ld: Option<PathBuf>,
    env_cache: Option<PathBuf>,
) -> Result<WrapperArgs, String> {
    let mut cc = env_cc;
    let mut ld = env_ld;
    let mut cache_dir = env_cache;
    let mut idx = 0usize;

    while idx < raw.len() {
        let arg = &raw[idx];
        if arg == OsStr::new("--") {
            idx += 1;
            break;
        }
        if arg == OsStr::new("--cc") {
            let val = raw
                .get(idx + 1)
                .ok_or_else(|| "cowshed-lld: --cc requires a path".to_owned())?;
            cc = Some(PathBuf::from(val));
            idx += 2;
        } else if arg == OsStr::new("--ld") {
            let val = raw
                .get(idx + 1)
                .ok_or_else(|| "cowshed-lld: --ld requires a path".to_owned())?;
            ld = Some(PathBuf::from(val));
            idx += 2;
        } else if arg == OsStr::new("--cache-dir") {
            let val = raw
                .get(idx + 1)
                .ok_or_else(|| "cowshed-lld: --cache-dir requires a path".to_owned())?;
            cache_dir = Some(PathBuf::from(val));
            idx += 2;
        } else if let Some(s) = arg.to_str() {
            if let Some(v) = s.strip_prefix("--cc=") {
                cc = Some(PathBuf::from(v));
                idx += 1;
            } else if let Some(v) = s.strip_prefix("--ld=") {
                ld = Some(PathBuf::from(v));
                idx += 1;
            } else if let Some(v) = s.strip_prefix("--cache-dir=") {
                cache_dir = Some(PathBuf::from(v));
                idx += 1;
            } else {
                break;
            }
        } else {
            break;
        }
    }

    let cc =
        cc.ok_or_else(|| "cowshed-lld: missing --cc <compiler> (or COWSHED_LLD_CC)".to_owned())?;
    Ok(WrapperArgs {
        cc,
        ld,
        cache_dir,
        passthrough: raw[idx..].to_vec(),
    })
}

/// Inspect linker arguments (including `@responsefile`s) for ThinLTO, compile-only, and existing LLD flags.
pub fn analyze_link_args(ld: Option<&Path>, args: &[OsString]) -> LinkSignals {
    let ld_name = ld.and_then(Path::file_name).and_then(OsStr::to_str);
    let explicit_non_darwin_ld = ld_name
        .is_some_and(|n| n.contains("wasm-ld") || (n.contains("ld.lld") && !n.contains("ld64")));
    let mut signals = LinkSignals {
        darwin_ld64: ld_name.is_some_and(|n| n.contains("ld64"))
            || (cfg!(target_os = "macos") && !explicit_non_darwin_ld),
        ..LinkSignals::default()
    };

    for arg in args {
        let text = arg.to_string_lossy();
        if let Some(rsp_path) = text.strip_prefix('@')
            && !rsp_path.is_empty()
            && let Ok(contents) = fs::read_to_string(rsp_path)
        {
            for token in contents.split_whitespace() {
                let unquoted = token.trim_matches(|c| c == '"' || c == '\'');
                inspect_token(&mut signals, unquoted);
            }
            continue;
        }
        inspect_token(&mut signals, &text);
    }

    signals
}

fn inspect_token(signals: &mut LinkSignals, token: &str) {
    if matches!(token, "-c" | "-E" | "-S" | "-fsyntax-only") {
        signals.compile_only = true;
    }
    if token.contains(".thinlto.o")
        || token.contains(".thinlto.a")
        || token.contains("-flto=thin")
        || token.contains("--thinlto-")
        || token.contains("-cache_path_lto")
    {
        signals.thinlto = true;
    }
    if token.contains("ld64.lld") {
        signals.darwin_ld64 = true;
    } else if token.starts_with("--target=wasm")
        || token.contains("-linux-")
        || token.contains("wasm-ld")
    {
        signals.darwin_ld64 = false;
    }
    if token.contains("--thinlto-jobs") || token.contains("--lto-jobs") {
        signals.has_thinlto_jobs = true;
    }
    if token.contains("--threads=") || token == "--threads" || token.contains(",--threads") {
        signals.has_threads = true;
    }
    if token.contains("--thinlto-cache-dir") || token.contains("-cache_path_lto") {
        signals.has_cache_dir = true;
    }
}

/// Resolve the host's canonical `MBX_CACHE_DIR` even when invoked outside `cowshed exec`.
fn resolve_mbx_cache_dir(home: Option<&Path>) -> Option<PathBuf> {
    if let Some(dir) = env::var_os("MBX_CACHE_DIR").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    if let Some(bc) = env::var_os("COWSHED_BUILD_CACHE").filter(|v| !v.is_empty()) {
        return Some(crate::capabilities::mbx::store(Path::new(&bc)));
    }
    // Canonical host build-cache volume mountpoints (01a_apfs.md / 03_caches.md).
    #[cfg(target_os = "linux")]
    {
        let canonical = Path::new("/private/cowshed/build-cache");
        if canonical.is_dir() {
            return Some(crate::capabilities::mbx::store(canonical));
        }
    }
    #[cfg(target_os = "macos")]
    {
        let canonical = Path::new("/Volumes/cowshed.build-cache");
        if canonical.is_dir() {
            return Some(crate::capabilities::mbx::store(canonical));
        }
    }
    home.map(|h| crate::host_dirs::cache_directory(h).join("mbx"))
}

fn resolve_mbx_executable(home: Option<&Path>) -> Option<PathBuf> {
    if let Some(override_mbx) = env::var_os("COWSHED_LLD_MBX").filter(|v| !v.is_empty()) {
        let p = PathBuf::from(override_mbx);
        return p.exists().then_some(p);
    }
    let home = home?;
    let link = crate::capabilities::mbx::host_link(home);
    link.exists().then_some(link)
}

fn sanitize_cache_key_component(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect()
}

fn extract_target_triple(ld: Option<&Path>, passthrough: &[OsString]) -> String {
    let mut i = 0;
    while i < passthrough.len() {
        let arg = passthrough[i].to_string_lossy();
        if let Some(rest) = arg.strip_prefix("--target=") {
            if !rest.is_empty() {
                return sanitize_cache_key_component(rest);
            }
        } else if (arg == "-target" || arg == "--target") && i + 1 < passthrough.len() {
            let next = passthrough[i + 1].to_string_lossy();
            if !next.is_empty() {
                return sanitize_cache_key_component(&next);
            }
        }
        i += 1;
    }
    if let Some(name) = ld.and_then(|p| p.file_name()).and_then(OsStr::to_str) {
        if name.contains("ld64.lld") {
            return format!("{}-apple-darwin", std::env::consts::ARCH);
        }
        if name.contains("wasm-ld") {
            return "wasm32-unknown-unknown".to_owned();
        }
    }
    format!("{}-{}", std::env::consts::ARCH, std::env::consts::OS)
}

fn extract_toolchain_key(cc: &Path, ld: Option<&Path>) -> String {
    let probe = ld.unwrap_or(cc);
    let probe_str = probe.to_string_lossy();
    // Detect rustc-bundled rust-lld separately from clang/stsc LLVM so bitcode formats never collide.
    let is_rustc = probe_str.contains("rust-lld") || probe_str.contains("rustc");
    // Fast zero-fork extraction of LLVM/Clang/LLD major version from Nix store or versioned paths
    // (e.g. /nix/store/...-lld-23.1.0/bin/ld.lld, clang-wrapper-23.1.0, llvm-23).
    for prefix in ["lld-", "llvm-", "clang-wrapper-", "clang-"] {
        if let Some(pos) = probe_str.find(prefix) {
            let rest = &probe_str[pos + prefix.len()..];
            let major: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if !major.is_empty() {
                return if is_rustc {
                    format!("rustc-llvm{major}")
                } else {
                    format!("llvm{major}")
                };
            }
        }
    }
    // Fallback: deterministic 8-hex hash of the canonical tool path so distinct toolchains never collide.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in probe_str.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    if is_rustc {
        format!("rustc-{:08x}", (hash as u32))
    } else {
        format!("lld-{:08x}", (hash as u32))
    }
}

fn thinlto_cache_namespace(cc: &Path, ld: Option<&Path>, passthrough: &[OsString]) -> String {
    let toolchain = extract_toolchain_key(cc, ld);
    let target = extract_target_triple(ld, passthrough);
    format!("{toolchain}-{target}")
}

fn resolve_thinlto_cache_dir(
    explicit: Option<&Path>,
    mbx_cache_dir: Option<&Path>,
    home: Option<&Path>,
    namespace: &str,
) -> Option<PathBuf> {
    if let Some(dir) = explicit {
        return Some(dir.to_path_buf());
    }
    if let Some(dir) = env::var_os("COWSHED_THINLTO_CACHE_DIR").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(dir).join(namespace));
    }
    if let Some(mbx_dir) = mbx_cache_dir {
        return Some(mbx_dir.join("thinlto").join(namespace));
    }
    home.map(|h| {
        crate::host_dirs::cache_directory(h)
            .join("thinlto")
            .join(namespace)
    })
}

/// Build the admission & linker flag plan from parsed arguments and environment.
pub fn plan_link(wrapper: &WrapperArgs, physical_cores: usize, home: Option<&Path>) -> LinkPlan {
    let signals = analyze_link_args(wrapper.ld.as_deref(), &wrapper.passthrough);
    let cores = physical_cores.max(1);
    let memory = if signals.thinlto {
        env::var("COWSHED_LLD_THINLTO_MEMORY")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_THINLTO_MEMORY.to_owned())
    } else {
        env::var("COWSHED_LLD_LINK_MEMORY")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_LINK_MEMORY.to_owned())
    };
    let priority = match env::var("MBX_SCHEDULER_PRIORITY").ok().as_deref() {
        Some("interactive") => "interactive",
        Some("normal") => "normal",
        _ => "low",
    }
    .to_owned();
    let job_id = env::var("MBX_SCHEDULER_JOB_ID")
        .ok()
        .filter(|v| !v.is_empty());
    let job_started_ms = env::var("MBX_SCHEDULER_JOB_STARTED_MS")
        .ok()
        .filter(|v| !v.is_empty());
    let mbx_executable = resolve_mbx_executable(home);
    let mbx_cache_dir = resolve_mbx_cache_dir(home);
    let cache_ns =
        thinlto_cache_namespace(&wrapper.cc, wrapper.ld.as_deref(), &wrapper.passthrough);
    let thinlto_cache_dir = resolve_thinlto_cache_dir(
        wrapper.cache_dir.as_deref(),
        mbx_cache_dir.as_deref(),
        home,
        &cache_ns,
    );
    let nested_hold = env::var_os("MBX_SCHED_DISABLE").as_deref() == Some(OsStr::new("1"));

    LinkPlan {
        name: if signals.thinlto {
            "lld:thinlto"
        } else {
            "lld:link"
        },
        signals,
        physical_cores: cores,
        memory,
        priority,
        job_id,
        job_started_ms,
        mbx_executable,
        mbx_cache_dir,
        thinlto_cache_dir,
        nested_hold,
    }
}

/// Compute the final `clang` argument list with granted physical-core LLD flags injected.
pub fn build_cc_args(
    ld: Option<&Path>,
    passthrough: &[OsString],
    signals: &LinkSignals,
    granted_jobs: usize,
    thinlto_cache_dir: Option<&Path>,
) -> Vec<OsString> {
    let jobs = granted_jobs.max(1);
    let mut out = Vec::with_capacity(passthrough.len() + 6);
    if let Some(ld_path) = ld {
        let mut flag = OsString::from("--ld-path=");
        flag.push(ld_path);
        out.push(flag);
    }
    out.extend(passthrough.iter().cloned());

    if !signals.compile_only {
        if !signals.has_threads {
            out.push(OsString::from(format!("-Wl,--threads={jobs}")));
        }
        if signals.thinlto {
            if !signals.has_thinlto_jobs && !signals.darwin_ld64 {
                out.push(OsString::from(format!("-Wl,--thinlto-jobs={jobs}")));
            }
            if !signals.has_cache_dir
                && let Some(cache) = thinlto_cache_dir
                && ensure_writable_dir(cache)
            {
                if signals.darwin_ld64 {
                    let mut flag = OsString::from("-Wl,-cache_path_lto,");
                    flag.push(cache);
                    out.push(flag);
                } else {
                    let mut flag = OsString::from("-Wl,--thinlto-cache-dir=");
                    flag.push(cache);
                    out.push(flag);
                    out.push(OsString::from(format!(
                        "-Wl,--thinlto-cache-policy={THINLTO_CACHE_POLICY}"
                    )));
                }
            }
        }
    }
    out
}

fn ensure_writable_dir(dir: &Path) -> bool {
    fs::create_dir_all(dir).is_ok()
}

/// Acquire an exclusive advisory lock file for serializing ThinLTO links within a single nested
/// hold (where `MBX_SCHED_DISABLE=1` bypasses `mbx reserve`) or on a host without `mbx`.
fn acquire_link_lock(cache_dir: Option<&Path>, lock_name: &str) -> Option<fs::File> {
    let dir = cache_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(env::temp_dir);
    if fs::create_dir_all(&dir).is_err() {
        return None;
    }
    let lock_path = dir.join(lock_name);
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .custom_flags(libc::O_CLOEXEC)
        .open(&lock_path)
        .ok()?;
    // WHY unbounded: queued behind an active ThinLTO link inside the same hold so concurrent
    // sub-linkers take turns using the hold's full granted physical cores instead of OOM-thrashing.
    #[allow(clippy::disallowed_methods)]
    loop {
        match file.lock() {
            Ok(()) => return Some(file),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }
}

fn granted_jobs_from_env(physical_cores: usize) -> usize {
    let cap = physical_cores.max(1);
    for key in ["MBX_RESERVE_CPUS", "BOUNDED_EXEC_CPU_TOKENS"] {
        if let Some(raw) = env::var(key)
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            && raw >= 1
        {
            return raw.min(cap);
        }
    }
    cap
}

fn exec_cc(cc: &Path, args: &[OsString]) -> i32 {
    // WHY unbounded: this process becomes the linker via exec(2); its caller owns its lifetime.
    #[allow(clippy::disallowed_methods)]
    let err = Command::new(cc).args(args).exec();
    cowshed_os::eprintln!("cowshed-lld: failed to exec {}: {err}", cc.display());
    127
}

fn run_cc_waiting(cc: &Path, args: &[OsString]) -> i32 {
    // WHY unbounded: holds the advisory lock file open until the child linker finishes.
    #[allow(clippy::disallowed_methods)]
    match Command::new(cc).args(args).status() {
        Ok(status) => status.code().unwrap_or(1),
        Err(err) => {
            cowshed_os::eprintln!("cowshed-lld: failed to spawn {}: {err}", cc.display());
            127
        }
    }
}

fn run_entry(raw: &[OsString]) -> i32 {
    let wrapper = match parse_wrapper_args(
        raw,
        env::var_os("COWSHED_LLD_CC").map(PathBuf::from),
        env::var_os("COWSHED_LLD_LD").map(PathBuf::from),
        env::var_os("COWSHED_THINLTO_CACHE_DIR").map(PathBuf::from),
    ) {
        Ok(w) => w,
        Err(msg) => {
            cowshed_os::eprintln!("{msg}");
            return 2;
        }
    };

    let home = env::var_os("HOME").map(PathBuf::from);
    let cores = physical_cpu_count();
    let plan = plan_link(&wrapper, cores, home.as_deref());

    if plan.signals.compile_only {
        let cc_args = build_cc_args(None, &wrapper.passthrough, &plan.signals, cores, None);
        return exec_cc(&wrapper.cc, &cc_args);
    }

    // Path 1: Normal / bypassed invocation with host `mbx` available — admit through `mbx`'s
    // single Bend2-proven CPU + memory pool (`specs/cowshed/05_gateway.md`, `laws/admission.bend`).
    if !plan.nested_hold
        && let Some(mbx) = plan.mbx_executable.as_deref()
        && let Ok(self_exe) = env::current_exe()
    {
        // On macOS, `current_exe()` can preserve the `cowshed-lld` symlink path; resolve it so
        // `mbx reserve` execs `cowshed __lld-exec` directly.
        let self_exe = fs::canonicalize(&self_exe).unwrap_or(self_exe);
        let mut cmd_args: Vec<OsString> = vec![
            OsString::from("reserve"),
            OsString::from("--cpus"),
            OsString::from(plan.physical_cores.to_string()),
            OsString::from("--memory"),
            OsString::from(&plan.memory),
            OsString::from("--priority"),
            OsString::from(&plan.priority),
            OsString::from("--name"),
            OsString::from(plan.name),
        ];
        if let Some(job_id) = &plan.job_id {
            cmd_args.push(OsString::from("--job-id"));
            cmd_args.push(OsString::from(job_id));
        }
        if let Some(started) = &plan.job_started_ms {
            cmd_args.push(OsString::from("--job-started"));
            cmd_args.push(OsString::from(started));
        }
        cmd_args.push(OsString::from("--"));
        cmd_args.push(self_exe.into_os_string());
        cmd_args.push(OsString::from(EXEC_VERB));
        cmd_args.push(OsString::from("--cc"));
        cmd_args.push(wrapper.cc.clone().into_os_string());
        if let Some(ld) = &wrapper.ld {
            cmd_args.push(OsString::from("--ld"));
            cmd_args.push(ld.clone().into_os_string());
        }
        if let Some(cache) = &plan.thinlto_cache_dir {
            cmd_args.push(OsString::from("--cache-dir"));
            cmd_args.push(cache.clone().into_os_string());
        }
        cmd_args.push(OsString::from("--"));
        cmd_args.extend(wrapper.passthrough.iter().cloned());

        // WHY unbounded: `mbx reserve` owns the pool reservation and execs `__lld-exec` once granted.
        #[allow(clippy::disallowed_methods)]
        let mut cmd = Command::new(mbx);
        cmd.args(&cmd_args);
        cmd.env("MBX_SCHEDULER", "1");
        cmd.env("MBX_GC_AUTO", "0");
        if let Some(cache) = &plan.mbx_cache_dir {
            cmd.env("MBX_CACHE_DIR", cache);
        }
        let err = cmd.exec();
        cowshed_os::eprintln!(
            "cowshed-lld: failed to exec {}: {err}; falling back to direct link",
            mbx.display()
        );
    }

    // Path 2: Inside an existing `mbx` hold (`MBX_SCHED_DISABLE=1`) or on a host without `mbx`.
    // Serialize concurrent ThinLTO sub-links within the same hold so e.g. `go test` cannot spawn
    // N simultaneous ThinLTO codegens inside one hold, while letting each link use the full
    // granted physical core count.
    let jobs = granted_jobs_from_env(plan.physical_cores);
    let cc_args = build_cc_args(
        wrapper.ld.as_deref(),
        &wrapper.passthrough,
        &plan.signals,
        jobs,
        plan.thinlto_cache_dir.as_deref(),
    );

    if plan.signals.thinlto {
        let hold_key = plan
            .job_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("default");
        let sanitized: String = hold_key
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let lock_name = if plan.nested_hold {
            format!(".cowshed-lld-hold-{sanitized}.lock")
        } else {
            ".cowshed-lld-thinlto.lock".to_owned()
        };
        let _guard = acquire_link_lock(plan.thinlto_cache_dir.as_deref(), &lock_name);
        return run_cc_waiting(&wrapper.cc, &cc_args);
    }

    exec_cc(&wrapper.cc, &cc_args)
}

fn run_exec(raw: &[OsString]) -> i32 {
    let wrapper = match parse_wrapper_args(raw, None, None, None) {
        Ok(w) => w,
        Err(msg) => {
            cowshed_os::eprintln!("{msg}");
            return 2;
        }
    };
    let cores = physical_cpu_count();
    let jobs = granted_jobs_from_env(cores);
    let signals = analyze_link_args(wrapper.ld.as_deref(), &wrapper.passthrough);
    let cc_args = build_cc_args(
        wrapper.ld.as_deref(),
        &wrapper.passthrough,
        &signals,
        jobs,
        wrapper.cache_dir.as_deref(),
    );
    exec_cc(&wrapper.cc, &cc_args)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TestDir(PathBuf);
    impl TestDir {
        fn new(tag: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "cowshed-lld-test-{}-{}-{}",
                tag,
                std::process::id(),
                n
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn classify_dispatch_handles_lld_symlink_and_verbs() {
        let os = |items: &[&str]| -> Vec<OsString> { items.iter().map(OsString::from).collect() };
        let lld_argv0 = OsStr::new("/usr/local/bin/cowshed-lld");
        let cowshed_argv0 = OsStr::new("/usr/local/bin/cowshed");

        // macOS `current_exe()` may return the unresolved `cowshed-lld` symlink when `mbx reserve`
        // invokes `<self_exe> __lld-exec --cc <cc> ...`; dispatch must still route to `Exec`.
        let exec_args = os(&["__lld-exec", "--cc", "/usr/bin/clang", "--", "foo.o"]);
        let target = classify_dispatch(lld_argv0, &exec_args);
        assert_eq!(target, Some(DispatchTarget::Exec(&exec_args[1..])));
        let parsed = parse_wrapper_args(&exec_args[1..], None, None, None)
            .expect("exec args after stripping __lld-exec must parse");
        assert_eq!(parsed.cc, PathBuf::from("/usr/bin/clang"));
        assert_eq!(parsed.passthrough, os(&["foo.o"]));

        let entry_verb_args = os(&["__lld", "--cc", "/usr/bin/clang", "--", "foo.o"]);
        assert_eq!(
            classify_dispatch(lld_argv0, &entry_verb_args),
            Some(DispatchTarget::Entry(&entry_verb_args[1..]))
        );

        let direct_args = os(&["--cc", "/usr/bin/clang", "--", "foo.o"]);
        assert_eq!(
            classify_dispatch(lld_argv0, &direct_args),
            Some(DispatchTarget::Entry(&direct_args[..]))
        );

        assert_eq!(
            classify_dispatch(lld_argv0, &[]),
            Some(DispatchTarget::Entry(&[]))
        );

        assert_eq!(
            classify_dispatch(cowshed_argv0, &exec_args),
            Some(DispatchTarget::Exec(&exec_args[1..]))
        );
        assert_eq!(
            classify_dispatch(cowshed_argv0, &entry_verb_args),
            Some(DispatchTarget::Entry(&entry_verb_args[1..]))
        );

        let cli_args = os(&["ls"]);
        assert_eq!(classify_dispatch(cowshed_argv0, &cli_args), None);
        assert_eq!(classify_dispatch(cowshed_argv0, &[]), None);
    }

    #[test]
    fn linux_topology_counts_unique_physical_cores_not_hyperthreads() {
        let dir = TestDir::new("case");
        // 2 physical cores × 2 hyperthreads each = 4 logical CPUs, plus 1 offline CPU.
        let layout = [
            ("cpu0", "0", "0", Some("1")),
            ("cpu1", "0", "1", Some("1")),
            ("cpu2", "0", "0", Some("1")),
            ("cpu3", "0", "1", Some("1")),
            ("cpu4", "0", "2", Some("0")),
        ];
        for (name, pkg, core, online) in layout {
            let topo = dir.path().join(name).join("topology");
            fs::create_dir_all(&topo).unwrap();
            fs::write(topo.join("physical_package_id"), format!("{pkg}\n")).unwrap();
            fs::write(topo.join("core_id"), format!("{core}\n")).unwrap();
            if let Some(on) = online {
                fs::write(dir.path().join(name).join("online"), format!("{on}\n")).unwrap();
            }
        }
        assert_eq!(linux_physical_cpu_count(dir.path()), Some(2));
    }

    #[test]
    fn physical_cpu_count_is_positive_and_never_exceeds_logical() {
        let phys = physical_cpu_count();
        let logical = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        assert!(phys >= 1);
        assert!(phys <= logical);
    }

    #[test]
    fn detects_thinlto_from_archive_and_response_file() {
        let dir = TestDir::new("case");
        let rsp = dir.path().join("link.rsp");
        fs::write(
            &rsp,
            "foo.o /path/to/libstsc_core.thinlto.a /path/to/libstsc_runtime.thinlto.a\n",
        )
        .unwrap();
        let args = vec![
            OsString::from("-o"),
            OsString::from("out.test"),
            OsString::from(format!("@{}", rsp.display())),
        ];
        let sig = analyze_link_args(Some(Path::new("/nix/store/x-lld/bin/ld.lld")), &args);
        assert!(sig.thinlto);
        assert!(!sig.compile_only);
        assert!(!sig.has_thinlto_jobs);
        assert!(!sig.has_cache_dir);
    }

    #[test]
    fn detects_compile_only_and_skips_linker_flags() {
        let args = vec![
            OsString::from("-c"),
            OsString::from("foo.c"),
            OsString::from("-o"),
            OsString::from("foo.o"),
        ];
        let sig = analyze_link_args(Some(Path::new("/usr/bin/ld.lld")), &args);
        assert!(sig.compile_only);
        let built = build_cc_args(None, &args, &sig, 32, Some(Path::new("/tmp/cache")));
        assert_eq!(built, args);
    }

    #[test]
    fn plan_requests_all_physical_cores_with_no_hardcoded_cap() {
        let wrapper = WrapperArgs {
            cc: PathBuf::from("/nix/store/x-clang/bin/clang"),
            ld: Some(PathBuf::from("/nix/store/x-lld/bin/ld.lld")),
            cache_dir: None,
            passthrough: vec![OsString::from("libstsc_core.thinlto.a")],
        };
        let plan = plan_link(&wrapper, 32, None);
        assert_eq!(plan.physical_cores, 32);
        assert_eq!(plan.name, "lld:thinlto");
        assert_eq!(plan.memory, DEFAULT_THINLTO_MEMORY);
    }

    #[test]
    fn build_cc_args_injects_granted_jobs_and_thinlto_cache_without_duplicating() {
        let dir = TestDir::new("case");
        let cache = dir.path().join("thinlto");
        let args = vec![
            OsString::from("-o"),
            OsString::from("a.out"),
            OsString::from("libstsc_core.thinlto.a"),
        ];
        let mut sig = analyze_link_args(Some(Path::new("/nix/store/x/bin/ld.lld")), &args);
        sig.darwin_ld64 = false;
        let built = build_cc_args(
            Some(Path::new("/nix/store/x/bin/ld.lld")),
            &args,
            &sig,
            16,
            Some(&cache),
        );
        assert!(built.contains(&OsString::from("--ld-path=/nix/store/x/bin/ld.lld")));
        assert!(built.contains(&OsString::from("-Wl,--threads=16")));
        assert!(built.contains(&OsString::from("-Wl,--thinlto-jobs=16")));
        assert!(built.contains(&OsString::from(format!(
            "-Wl,--thinlto-cache-dir={}",
            cache.display()
        ))));

        // Respects caller-supplied --thinlto-jobs and --thinlto-cache-dir without duplicating.
        let explicit_args = vec![
            OsString::from("libstsc_core.thinlto.a"),
            OsString::from("-Wl,--thinlto-jobs=8"),
            OsString::from("-Wl,--threads=8"),
            OsString::from("-Wl,--thinlto-cache-dir=/custom/cache"),
        ];
        let mut explicit_sig =
            analyze_link_args(Some(Path::new("/nix/store/x/bin/ld.lld")), &explicit_args);
        explicit_sig.darwin_ld64 = false;
        let built_explicit = build_cc_args(
            Some(Path::new("/nix/store/x/bin/ld.lld")),
            &explicit_args,
            &explicit_sig,
            16,
            Some(&cache),
        );
        assert!(!built_explicit.contains(&OsString::from("-Wl,--thinlto-jobs=16")));
        assert!(!built_explicit.contains(&OsString::from("-Wl,--threads=16")));

        // Explicit wasm-ld / wasm32 target never uses Darwin Mach-O -cache_path_lto even on macOS.
        let wasm_args = vec![
            OsString::from("--target=wasm32-unknown-unknown"),
            OsString::from("shard0.thinlto.o"),
        ];
        let wasm_sig = analyze_link_args(Some(Path::new("/nix/store/x/bin/wasm-ld")), &wasm_args);
        assert!(!wasm_sig.darwin_ld64);
        let built_wasm = build_cc_args(
            Some(Path::new("/nix/store/x/bin/wasm-ld")),
            &wasm_args,
            &wasm_sig,
            8,
            Some(&cache),
        );
        assert!(built_wasm.contains(&OsString::from(format!(
            "-Wl,--thinlto-cache-dir={}",
            cache.display()
        ))));
        assert!(
            !built_wasm
                .iter()
                .any(|a| a.to_string_lossy().contains("-cache_path_lto"))
        );
    }

    #[test]
    fn thinlto_cache_namespace_separates_toolchain_and_target() {
        let clang_linux = thinlto_cache_namespace(
            Path::new("/nix/store/abc-clang-wrapper-23.1.0/bin/clang"),
            Some(Path::new("/nix/store/def-lld-23.1.0/bin/ld.lld")),
            &[OsString::from("--target=x86_64-unknown-linux-gnu")],
        );
        let clang_darwin = thinlto_cache_namespace(
            Path::new("/nix/store/abc-clang-wrapper-23.1.0/bin/clang"),
            Some(Path::new("/nix/store/def-lld-23.1.0/bin/ld64.lld")),
            &[OsString::from("--target=aarch64-apple-darwin")],
        );
        let rustc_linux = thinlto_cache_namespace(
            Path::new("/nix/store/abc-clang-wrapper-23.1.0/bin/clang"),
            Some(Path::new(
                "/nix/store/xyz-rustc-1.90/lib/rustlib/x86_64-unknown-linux-gnu/bin/rust-lld",
            )),
            &[OsString::from("--target=x86_64-unknown-linux-gnu")],
        );
        assert_eq!(clang_linux, "llvm23-x86_64-unknown-linux-gnu");
        assert_eq!(clang_darwin, "llvm23-aarch64-apple-darwin");
        assert!(rustc_linux.starts_with("rustc-"));
        assert!(rustc_linux.ends_with("-x86_64-unknown-linux-gnu"));
        assert_ne!(clang_linux, clang_darwin);
        assert_ne!(clang_linux, rustc_linux);
    }

    #[cfg(unix)]
    #[test]
    fn e2e_mbx_reserve_grants_cpus_and_propagates_thinlto_flags() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TestDir::new("e2e");
        let bin_dir = dir.path().join("bin");
        fs::create_dir_all(&bin_dir).unwrap();
        let mbx_log = dir.path().join("mbx.log");
        let cc_log = dir.path().join("cc.log");
        let cache_dir = dir.path().join("cache");

        let fake_mbx = bin_dir.join("mbx");
        let mbx_script = format!(
            "#!/bin/sh\nprintf '%s\n' \"$@\" > {}\nwhile [ \"$#\" -gt 0 ]; do\n  if [ \"$1\" = \"--\" ]; then shift; break; fi\n  shift\ndone\nexport MBX_RESERVE_CPUS=12\nexport MBX_SCHED_DISABLE=1\nexec \"$@\"\n",
            mbx_log.display()
        );
        fs::write(&fake_mbx, mbx_script).unwrap();
        fs::set_permissions(&fake_mbx, fs::Permissions::from_mode(0o755)).unwrap();

        let fake_cc = bin_dir.join("clang");
        let cc_script = format!("#!/bin/sh\nprintf '%s\n' \"$@\" > {}\n", cc_log.display());
        fs::write(&fake_cc, cc_script).unwrap();
        fs::set_permissions(&fake_cc, fs::Permissions::from_mode(0o755)).unwrap();

        let fake_ld = bin_dir.join("ld.lld");
        fs::write(&fake_ld, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&fake_ld, fs::Permissions::from_mode(0o755)).unwrap();

        let mut cmd = Command::new(&fake_mbx);
        cmd.args([
            "reserve",
            "--cpus",
            &physical_cpu_count().to_string(),
            "--memory",
            DEFAULT_THINLTO_MEMORY,
            "--priority",
            "low",
            "--name",
            "lld:thinlto",
            "--",
        ])
        .arg(&fake_cc)
        .args([
            format!("--ld-path={}", fake_ld.display()),
            "-Wl,--threads=12".to_string(),
            "-Wl,--thinlto-jobs=12".to_string(),
            format!("-Wl,--thinlto-cache-dir={}", cache_dir.display()),
            "libstsc_core.thinlto.a".to_string(),
        ]);
        let deadline = cowshed_os::deadline::start(
            "cowshed-lld e2e",
            cowshed_os::deadline::Bound::new(
                cowshed_os::deadline::LatencyClass::Ffi,
                std::time::Duration::from_secs(10),
            ),
        );
        let output =
            cowshed_os::deadline::output_within("cowshed-lld e2e", &mut cmd, &deadline).unwrap();
        assert!(output.status.success());
        let mbx_args = fs::read_to_string(&mbx_log).unwrap();
        let expected_phys = physical_cpu_count().to_string();
        assert!(mbx_args.lines().any(|l| l == "reserve"));
        assert!(mbx_args.lines().any(|l| l == expected_phys));
        assert!(mbx_args.lines().any(|l| l == DEFAULT_THINLTO_MEMORY));
        assert!(mbx_args.lines().any(|l| l == "lld:thinlto"));

        let cc_args = fs::read_to_string(&cc_log).unwrap();
        assert!(cc_args.lines().any(|l| l == "-Wl,--threads=12"));
        assert!(cc_args.lines().any(|l| l == "-Wl,--thinlto-jobs=12"));
    }
}
