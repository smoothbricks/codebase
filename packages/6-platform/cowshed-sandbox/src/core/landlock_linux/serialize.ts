// Deterministic canonical JSON serializer for Linux Landlock `LinuxProfile`.
// 100% pure static-tier STS, zero Node I/O, zero throws, zero Map/Set.

import type { CheckFree, Int32 } from '@smoothbricks/aspects';
import type { LinuxProfile } from './compile.js';

/** @checkfree */
function escapeJsonString(raw: string): CheckFree<string> {
  const len: Int32 = raw.length | 0;
  let needsEscape = false;
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const code: Int32 = raw.charCodeAt(i) | 0;
    if (code < 0x20 || code === 0x22 || code === 0x5c) {
      needsEscape = true;
      break;
    }
  }
  if (!needsEscape) {
    return `"${raw}"`;
  }
  let out = '"';
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const code: Int32 = raw.charCodeAt(i) | 0;
    if (code === 0x22) {
      out += '\\"';
    } else if (code === 0x5c) {
      out += '\\\\';
    } else if (code === 0x0a) {
      out += '\\n';
    } else if (code === 0x0d) {
      out += '\\r';
    } else if (code === 0x09) {
      out += '\\t';
    } else if (code < 0x20) {
      const hex = code.toString(16);
      out += hex.length === 1 ? `\\u000${hex}` : `\\u00${hex}`;
    } else {
      out += raw.charAt(i);
    }
  }
  out += '"';
  return out;
}

/** @checkfree */
function serializeStringArray(items: readonly string[]): CheckFree<string> {
  let out = '[';
  for (let i: Int32 = 0; i < (items.length | 0); i = (i + 1) | 0) {
    if (i > 0) out += ',';
    out += escapeJsonString(items[i]);
  }
  out += ']';
  return out;
}

/**
 * Deterministic canonical JSON serialization of a `LinuxProfile` matching the Rust `Profile` wire shape.
 */
/** @checkfree */
export function serializeLinuxProfile(profile: LinuxProfile): CheckFree<string> {
  let rulesJson = '[';
  for (let i: Int32 = 0; i < (profile.rules.length | 0); i = (i + 1) | 0) {
    if (i > 0) rulesJson += ',';
    const r = profile.rules[i];
    rulesJson += `{"path":${escapeJsonString(r.path)},"scope":${escapeJsonString(r.scope)},"access":${escapeJsonString(r.access)}}`;
  }
  rulesJson += ']';

  const gatewayJson = profile.gateway === null ? 'null' : escapeJsonString(profile.gateway);
  return (
    `{"build":${escapeJsonString(profile.build)},` +
    `"exec":${escapeJsonString(profile.exec)},` +
    `"rules":${rulesJson},` +
    `"build_volume":${profile.build_volume ? 'true' : 'false'},` +
    `"scratch_dir":${profile.scratch_dir ? 'true' : 'false'},` +
    `"masks":${serializeStringArray(profile.masks)},` +
    `"deny":${serializeStringArray(profile.deny)},` +
    `"deny_write":${serializeStringArray(profile.deny_write)},` +
    `"sockets":${serializeStringArray(profile.sockets)},` +
    `"gateway":${gatewayJson}}`
  );
}
