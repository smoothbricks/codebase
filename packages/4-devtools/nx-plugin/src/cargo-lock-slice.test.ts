import { describe, expect, it } from 'bun:test';
import {
  computeCargoLockSliceDigest,
  extractWorkspaceCargoDeps,
  parseCargoLock,
  parseCargoLockSliceArgs,
  selectLockedPackages,
} from './cargo-lock-slice.js';

const SAMPLE_LOCK = `
version = 3

[[package]]
name = "app"
version = "0.1.0"
dependencies = ["mid"]

[[package]]
name = "mid"
version = "1.0.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "aaaa"
dependencies = ["leaf"]

[[package]]
name = "leaf"
version = "2.0.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "bbbb"

[[package]]
name = "unrelated"
version = "9.0.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "cccc"
`;

const SAMPLE_MANIFEST = `
[workspace.dependencies]
leaf = { version = "2.0.0", features = ["std"] }
unrelated = "9.0.0"
`;

describe('cargo-lock-slice', () => {
  it('parses Cargo.lock strictly and refuses unknown fields', () => {
    const ok = parseCargoLock(SAMPLE_LOCK);
    expect(ok.ok).toBe(true);
    if (ok.ok) expect(ok.value).toHaveLength(4);
    expect(parseCargoLock('unknown_field = 1\n').ok).toBe(false);
    expect(parseCargoLock('[[package]]\nname = "a"\nversion = "1.0.0"\nextra = 1\n').ok).toBe(false);
  });

  it('selects exact entries without dependencies and transitive closures with --crate', () => {
    const parsed = parseCargoLock(SAMPLE_LOCK);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    const exact = selectLockedPackages(parsed.value, ['mid'], []);
    expect(exact.ok && exact.value.map((p) => p.name)).toEqual(['mid']);
    const closure = selectLockedPackages(parsed.value, [], ['app']);
    expect(closure.ok && closure.value.map((p) => p.name)).toEqual(['app', 'leaf', 'mid']);
  });

  it('digest moves when selected crate or manifest dep changes and ignores unrelated crates', () => {
    const a = computeCargoLockSliceDigest(SAMPLE_LOCK, [], ['app'], SAMPLE_MANIFEST, ['leaf']);
    const b = computeCargoLockSliceDigest(
      SAMPLE_LOCK.replace('9.0.0', '9.1.0'),
      [],
      ['app'],
      SAMPLE_MANIFEST.replace('9.0.0', '9.1.0'),
      ['leaf'],
    );
    const c = computeCargoLockSliceDigest(SAMPLE_LOCK.replace('bbbb', 'dddd'), [], ['app'], SAMPLE_MANIFEST, ['leaf']);
    expect(a.ok && b.ok && c.ok).toBe(true);
    if (a.ok && b.ok && c.ok) {
      expect(a.value).toBe(b.value);
      expect(a.value).not.toBe(c.value);
    }
  });

  it('extracts workspace dependencies and validates CLI args', () => {
    expect(extractWorkspaceCargoDeps(SAMPLE_MANIFEST, ['leaf']).ok).toBe(true);
    expect(extractWorkspaceCargoDeps(SAMPLE_MANIFEST, ['missing']).ok).toBe(false);
    expect(parseCargoLockSliceArgs(['--crate', 'app', '--exact', 'leaf']).ok).toBe(true);
    expect(parseCargoLockSliceArgs([]).ok).toBe(false);
    expect(parseCargoLockSliceArgs(['--crate']).ok).toBe(false);
    expect(parseCargoLockSliceArgs(['--bogus', 'x']).ok).toBe(false);
  });
});
