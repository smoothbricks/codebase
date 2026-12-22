import { describe, expect, it } from 'bun:test';
import { fingerprintIdentity, readCargoFingerprint } from './cargo-retention.js';
import { hashText } from './cargo-retention/exact-json.js';
import { scanCargoFingerprintFast } from './cargo-retention/fast-fingerprint.js';

function slowParseForScan(pkg: string, kind: string, text: string) {
  const fp = readCargoFingerprint(text);
  if (!fp.ok) return null;
  const deps = fp.value.deps.map((d) => ({ hash: hashText(d[3]), name: d[1] }));
  const witnesses = fp.value.local?.filter(
    (entry) => entry.CheckDepInfo !== undefined || entry.RerunIfChanged !== undefined,
  );
  return {
    identity: fingerprintIdentity(pkg, kind, fp.value),
    deps,
    ...(witnesses !== undefined && witnesses.length > 0 ? { local: witnesses } : {}),
  };
}

describe('scanCargoFingerprintFast differential parity', () => {
  it('matches readCargoFingerprint + fingerprintIdentity bit-for-bit on u64 boundaries, escapes, sysroot stripping, and local witnesses', () => {
    const cases = [
      JSON.stringify({
        rustc: 17329481729384719283n.toString(),
        features: '["default","serde_json","alloc"]',
        declared_features: '["default","serde_json","alloc","std"]',
        target: 0,
        profile: 18446744073709551615n.toString(),
        path: 42,
        deps: [
          [0, 'serde', false, 0],
          [1, 'syn-ext', true, '18446744073709551615'],
          [999999999999999999n.toString(), 'quote', false, '12345678901234567890'],
        ],
        local: [
          { CheckDepInfo: { dep_info: 'debug/build/demo/0123456789abcdef/dep-lib-demo' } },
          { Precalculated: '1.86.0 (05f9846f8 2025-03-31)' },
          { RerunIfEnvChanged: { var: 'RUSTC_BOOTSTRAP', val: null } },
          { RerunIfEnvChanged: { var: 'CC', val: 'clang' } },
          { RerunIfChanged: { output: 'debug/build/demo/0123456789abcdef/output' } },
        ],
        rustflags: [
          '-C',
          ' force-frame-pointers=yes',
          '--sysroot',
          '/nix/store/abc-rustc',
          '--sysroot=/other',
          '-Dwarnings',
        ],
        config: 0,
        compile_kind: 0,
      }).replace(/"(\d{16,20})"/g, '$1'),
      '{"deps":[[7,"core_lib",false,255]],"negative_zero":-0,"unicode":"\\u0041\\/B\\n\\t\\\\\\"","rustflags":["--sysroot"]}',
    ];

    for (const raw of cases) {
      const fast = scanCargoFingerprintFast('my-crate', 'lib-my_crate', raw);
      const slow = slowParseForScan('my-crate', 'lib-my_crate', raw);
      expect(fast).not.toBeNull();
      expect(fast).toEqual(slow);
    }
  });

  it('bails cleanly (returning null) on uint64 overflow, malformed tuples, duplicate keys, __proto__, and invalid JSON', () => {
    const invalidOrFallback = [
      '{"deps":[[0,"a",false,18446744073709551616]]}',
      '{"deps":[[0,"a",false,-1]]}',
      '{"deps":[[0,"a",false,1,2]]}',
      '{"deps":[[0,"a","not_bool",1]]}',
      '{"deps":[],"local":[{"CheckDepInfo":{"dep_info":123}}]}',
      '{"deps":[],"local":[{"RerunIfEnvChanged":{"var":"X"}}]}',
      '{"deps":[],"a":1,"a":2}',
      '{"deps":[],"__proto__":1}',
      '{"deps":[],"nested":{"b":2,"a":1}}',
      '{"no_deps":1}',
      '{"deps":[]} trailing',
    ];
    for (const raw of invalidOrFallback) {
      expect(scanCargoFingerprintFast('pkg', 'lib-pkg', raw)).toBeNull();
    }
  });
});
