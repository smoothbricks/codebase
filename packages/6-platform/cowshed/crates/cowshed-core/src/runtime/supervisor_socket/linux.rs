//! What a supervisor's socket takes from Linux: the build identity of the executed file.

use std::io;
use std::os::unix::fs::FileExt as _;

/// Chunk size for parallel BLAKE3 hashing when the executable carries no ELF `NT_GNU_BUILD_ID`.
const PARALLEL_CHUNK_BYTES: usize = 4 * 1024 * 1024;
/// Minimum file size before spawning worker threads for parallel hashing.
const PARALLEL_THRESHOLD_BYTES: u64 = 8 * 1024 * 1024;
/// Maximum number of worker threads used to hash `/proc/self/exe`.
const MAX_HASH_WORKERS: usize = 8;

/// The build identity of the executed ELF image, read once per process.
///
/// Prefers the in-memory `NT_GNU_BUILD_ID` note mapped by the dynamic linker (zero disk I/O,
/// matching Darwin's `LC_UUID`). When the binary was linked without `--build-id`, falls back to a
/// deterministic parallel BLAKE3 digest of `/proc/self/exe`, which names the executed file even
/// after its path is replaced.
pub(super) fn image_build_id() -> std::result::Result<String, String> {
    if let Some(note) = elf_gnu_build_id() {
        return Ok(note);
    }
    hash_self_exe()
}

/// Read `NT_GNU_BUILD_ID` from the main executable's in-memory `PT_NOTE` segments, if present.
fn elf_gnu_build_id() -> Option<String> {
    use std::ffi::{CStr, c_int, c_void};

    const PT_NOTE: u32 = 4;
    const NT_GNU_BUILD_ID: u32 = 3;

    #[repr(C)]
    struct ElfNoteHeader {
        namesz: u32,
        descsz: u32,
        ntype: u32,
    }

    unsafe extern "C" fn visit(
        info: *mut libc::dl_phdr_info,
        _size: libc::size_t,
        data: *mut c_void,
    ) -> c_int {
        // SAFETY: `dl_iterate_phdr` passes a valid `dl_phdr_info` pointer and our `data` pointer.
        let info = unsafe { &*info };
        // The main executable has an empty `dlpi_name`.
        if !info.dlpi_name.is_null() {
            // SAFETY: `dlpi_name` is a NUL-terminated C string when non-null.
            let name = unsafe { CStr::from_ptr(info.dlpi_name) };
            if !name.to_bytes().is_empty() {
                return 0;
            }
        }
        if info.dlpi_phdr.is_null() || info.dlpi_phnum == 0 {
            return 1;
        }
        // SAFETY: `dlpi_phdr` points to `dlpi_phnum` program headers mapped for the process's life.
        let phdrs = unsafe { std::slice::from_raw_parts(info.dlpi_phdr, info.dlpi_phnum as usize) };
        for phdr in phdrs {
            if phdr.p_type != PT_NOTE || phdr.p_memsz == 0 {
                continue;
            }
            let note_addr = info.dlpi_addr.wrapping_add(phdr.p_vaddr) as *const u8;
            let note_len = phdr.p_memsz as usize;
            let align = (phdr.p_align as usize).clamp(4, 8);
            let align_up = |n: usize| (n + align - 1) & !(align - 1);
            // SAFETY: `PT_NOTE` with `p_memsz > 0` is mapped in memory at `dlpi_addr + p_vaddr`.
            let bytes = unsafe { std::slice::from_raw_parts(note_addr, note_len) };
            let mut pos = 0usize;
            while pos + std::mem::size_of::<ElfNoteHeader>() <= bytes.len() {
                // SAFETY: bounds checked above; `read_unaligned` handles any alignment.
                let hdr = unsafe {
                    bytes
                        .as_ptr()
                        .add(pos)
                        .cast::<ElfNoteHeader>()
                        .read_unaligned()
                };
                pos += std::mem::size_of::<ElfNoteHeader>();
                let namesz = hdr.namesz as usize;
                let descsz = hdr.descsz as usize;
                let name_end = match pos.checked_add(namesz) {
                    Some(end) if end <= bytes.len() => end,
                    _ => break,
                };
                let name = &bytes[pos..name_end];
                let desc_start = align_up(name_end);
                let desc_end = match desc_start.checked_add(descsz) {
                    Some(end) if end <= bytes.len() => end,
                    _ => break,
                };
                if hdr.ntype == NT_GNU_BUILD_ID && name == b"GNU\0" && descsz > 0 {
                    let hex: String = bytes[desc_start..desc_end]
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect();
                    // SAFETY: `data` points to `Option<String>` owned by `elf_gnu_build_id`.
                    unsafe {
                        *data.cast::<Option<String>>() = Some(hex);
                    }
                    return 1;
                }
                pos = align_up(desc_end);
            }
        }
        1
    }

    let mut found: Option<String> = None;
    // SAFETY: `visit` only reads mapped ELF program headers and writes to `&mut found`.
    unsafe {
        libc::dl_iterate_phdr(Some(visit), (&raw mut found).cast::<c_void>());
    }
    found
}

/// Deterministic BLAKE3 digest of `/proc/self/exe`, parallelized across fixed 4 MiB chunks for
/// large executables so cold CLI and supervisor startups do not stall on single-threaded hashing.
fn hash_self_exe() -> std::result::Result<String, String> {
    let image = std::fs::File::open("/proc/self/exe")
        .map_err(|error| format!("cannot open /proc/self/exe: {error}"))?;
    let file_len = image
        .metadata()
        .map_err(|error| format!("cannot stat /proc/self/exe: {error}"))?
        .len();

    if file_len <= PARALLEL_THRESHOLD_BYTES {
        let mut reader = io::BufReader::with_capacity(256 * 1024, image);
        let mut hasher = blake3::Hasher::new();
        io::copy(&mut reader, &mut hasher)
            .map_err(|error| format!("cannot read /proc/self/exe: {error}"))?;
        return Ok(hasher.finalize().to_hex().to_string());
    }

    let num_chunks = file_len.div_ceil(PARALLEL_CHUNK_BYTES as u64) as usize;
    let workers = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(4)
        .clamp(1, MAX_HASH_WORKERS)
        .min(num_chunks);

    let next_chunk = std::sync::atomic::AtomicUsize::new(0);
    let chunk_hashes = std::sync::Mutex::new(vec![[0u8; 32]; num_chunks]);
    let first_error: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

    std::thread::scope(|scope| {
        let image = &image;
        let next_chunk = &next_chunk;
        let first_error = &first_error;
        let chunk_hashes = &chunk_hashes;

        for _ in 0..workers {
            scope.spawn(move || {
                let mut buf = vec![0u8; 256 * 1024];
                loop {
                    let idx = next_chunk.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if idx >= num_chunks {
                        break;
                    }
                    let offset = (idx as u64) * (PARALLEL_CHUNK_BYTES as u64);
                    let chunk_len = ((file_len - offset) as usize).min(PARALLEL_CHUNK_BYTES);
                    let mut hasher = blake3::Hasher::new();
                    let mut done = 0usize;
                    while done < chunk_len {
                        let to_read = (chunk_len - done).min(buf.len());
                        match image.read_at(&mut buf[..to_read], offset + done as u64) {
                            Ok(0) => {
                                let mut guard = first_error
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                if guard.is_none() {
                                    *guard = Some(
                                        "unexpected EOF while reading /proc/self/exe".to_owned(),
                                    );
                                }
                                return;
                            }
                            Ok(n) => {
                                hasher.update(&buf[..n]);
                                done += n;
                            }
                            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                            Err(error) => {
                                let mut guard = first_error
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                if guard.is_none() {
                                    *guard = Some(format!("cannot read /proc/self/exe: {error}"));
                                }
                                return;
                            }
                        }
                    }
                    let digest = *hasher.finalize().as_bytes();
                    let mut hashes = chunk_hashes
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    hashes[idx] = digest;
                }
            });
        }
    });

    if let Some(error) = first_error
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
    {
        return Err(error);
    }

    let chunk_hashes = chunk_hashes
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut root = blake3::Hasher::new();
    root.update(&file_len.to_le_bytes());
    for hash in &chunk_hashes {
        root.update(hash);
    }
    Ok(root.finalize().to_hex().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_build_id_is_non_empty_hex_and_stable() {
        let first = image_build_id().expect("read image build id");
        let second = image_build_id().expect("read image build id again");
        assert!(!first.is_empty());
        assert_eq!(first, second);
        assert!(first.bytes().all(|b| b.is_ascii_hexdigit()));
    }
}
