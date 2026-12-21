/**
 * Retention of unused Cargo build outputs: the superseded unit generations under a Cargo
 * target directory's new build-dir layout, `<profile>/build/<package>/<META>/`.
 *
 * Cargo never deletes a generation a later build superseded (rust-lang/cargo#13062: "we
 * aren't garbage collecting build-dirs yet"), so a busy checkout's target directory grows
 * without bound. Age alone cannot tell a superseded generation from a current one, and this
 * volume is mounted `noatime`. The selector therefore reads Cargo's own records only:
 *
 * - Every `fingerprint/<kind>.json` names its unit's identity (every field but `deps`, `local` and the
 *   toolchain, which is `rustc` and the `--sysroot` flag; unknown fields included) and its dependency edges
 *   (`deps[i][3]`, the dependency's fingerprint hash). Integers are kept exact: {@link parseExactJson} reads every
 *   integer as a bigint from its digits, so a u64 is never rounded through a double.
 * - The hash file beside it (`fingerprint/<kind>`) holds that unit's own fingerprint hash as
 *   the 16 hex digits of the u64's little-endian bytes; an edge resolves to every unit whose
 *   hash file holds it. Cargo stamps the hash file's mtime on every use when `-Zmtime-on-use` is on (cowshed
 *   exports it), and `invoked.timestamp` marks the unit's last compile. A hash file newer than its compile by
 *   more than {@link RECENT_USE_MS} proves the stamping; a root whose units show none reports `recency-unknown`,
 *   because a unit's last use is then only its last compile.
 * - Roots are the newest generation of each identity of a workspace member package, whichever toolchain built
 *   it (a newer toolchain supersedes an older one, ordered by last use), and every unit used within
 *   {@link RECENT_USE_MS} of now. Kept is the transitive dependency
 *   closure of the roots across every profile of the target directory: a cross build's
 *   build scripts and proc macros live in the host profile. An edge whose hash no unit holds
 *   keeps every unit whose kind could carry the dependency's name. A generation is reclaimed
 *   only when none of its units is kept.
 *
 * No fingerprint graph is read or changed unless every profile's Cargo locks are held: an
 * exclusive non-blocking flock(2) on each profile's `.cargo-lock` (every Cargo build holds it
 * shared), `.cargo-build-lock` and, where Cargo created it, `.cargo-artifact-lock`. A held
 * lock makes the pass `busy` and leaves the directory as it was; the pass never waits behind
 * a build. Under that one hold the pass plans and renames each reclaimed generation into the
 * profile's `.smoo-retention-trash/<pass>/`, listing its device and inode in a manifest
 * first; it unlinks the trash after letting go of the Cargo locks, under the target's own
 * retention lock, and deletes only manifest entries whose inode matches. Anything this
 * selector cannot read (an unreadable fingerprint, a profile whose only unit records are a legacy layout's,
 * a profile without `build/` or without Cargo's locks) refuses the whole pass: its edges are unknowable. So does
 * a lock that cannot be attempted at all (nothing that could hold it starts here, its file will
 * not open): nothing was read or changed, and the reason is a value, because a maintenance pass
 * never fails the run it follows. A profile holding a legacy layout beside the current one is read for the
 * current one alone: the legacy entries are reported retained as `legacy-layout`, and nothing is reclaimed from them.
 *
 * A pass unlinks synchronously on purpose (one native census and recursive removal per generation, below), so it never
 * runs on a thread that serves anyone else. The Nx hook's thread does: Nx awaits `postTasksExecution`, in its daemon when
 * one serves the run, and a pass freeing 80 trashed generations on a loaded APFS volume, whose unlinks wait in the
 * kernel, held a land gate's daemon, and every client waiting on it, for more than thirty minutes. So the hook calls
 * {@link startRetentionPass}: the gate answers there (not due, the retention lock busy or unattemptable) and lets go of
 * the retention lock, and a due pass runs in this package's Node CLI (`--apply --automatic`), started detached by
 * `launch-node.ts`. That process goes through the gate again and takes every lock itself, as any pass does: no lock or
 * descriptor crosses into it, so nothing the run leaves behind holds one. It records its outcome, a failure included, in
 * {@link RETENTION_RECEIPT}. While it frees its trash it holds the retention lock, so the next run's gate answers `busy`
 * and starts no second pass over the same trash.
 *
 * A Cargo target root nested inside the target directory (`target/cargo-lint`, `target/cargo-lint-cross`, each
 * built with its own `--target-dir`) is a target directory of its own; units never depend across roots. The
 * target directory's scan finds it: it locks and reads the nested root's depth-two profile like
 * its own, and that profile's root-relative fingerprint paths prove the root. A pass busy or
 * refused there reaches no nested root. Each nested root then gets this same pass over its own
 * profiles, host and cross, under only their Cargo locks and the target's one retention lock, so
 * one that is busy or refused is left as it was and holds up no other. Only generations are
 * reclaimed, never a root or a profile, and a nested root holding no unit of a workspace member
 * has nothing proving it ours: it is kept whole, as `foreign-root`.
 *
 * Each profile's `incremental/<crate>-<id>/` directories are reclaimed in the same pass, under the same Cargo
 * hold: rustc keeps one per build variant (`-C metadata`) and never removes the one a feature, profile or flag change
 * superseded. Each holds sessions `s-<start µs, base 36>-<random>-<svh>`; one is kept while it holds an unfinished
 * (`-working`) session or no finished session this selector can read, while its newest session started within
 * {@link RECENT_USE_MS} of now, or while that session started inside the compile window (`invoked.timestamp` to the
 * hash file's last write) of a kept unit of the same profile and crate. Fingerprints never read `incremental/`, so a
 * wrong reclaim costs one non-incremental compile of that crate.
 *
 * Not reclaimed here: the split-debuginfo objects rustc keeps inside current units (rust-lang/rust#161824).
 *
 * Native build: scriptc compiles the emitted JavaScript, where a parameter carries no type. It infers one from the
 * call sites, and where that fails (an `any` reaching an overloaded Node API, a Stats handed to a parameter) the code
 * is shaped so the type is plain: a JSDoc `@param {type}` on the function, a number rather than a Stats. A call with
 * spread arguments on a typed array (`list.push(...more)`) traps at run time, so a loop pushes each element.
 */
import { spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { closeSync, lstatSync, openSync, readdirSync, readFileSync, rmSync, statfsSync, writeSync } from 'node:fs';
import { lstat, mkdir, readdir, readFile, realpath, rename, rmdir, unlink } from 'node:fs/promises';
import { homedir } from 'node:os';
import { dirname, join, normalize, relative, resolve, sep } from 'node:path';
import typia, { type tags } from 'typia';
import { CARGO_ANCESTOR_INPUTS } from './cargo-ancestor-inputs.js';
import { describeCause, errorCode, type Result } from './errors.js';
import type { Hold, LockProvider } from './locks.js';

export type { Result } from './errors.js';

export type RetentionError =
  | { readonly kind: 'cargo-metadata'; readonly cwd: string; readonly detail: string }
  | { readonly kind: 'target-not-cargo'; readonly targetDir: string; readonly detail: string }
  | { readonly kind: 'io'; readonly operation: string; readonly path: string; readonly detail: string };

export type ReclaimReason = 'superseded-generation' | 'superseded-incremental';
export type KeepReason =
  | 'newest-of-identity'
  | 'recently-used'
  | 'dependency-of-kept'
  | 'dangling-dependency'
  | 'no-fingerprint'
  | 'not-a-unit'
  | 'incomplete-fingerprint'
  | 'unproven-trash-entry'
  | 'foreign-root'
  | 'legacy-layout'
  | 'incremental-of-kept'
  | 'incremental-recent'
  | 'incremental-unproven';

/** A reclaimed (or, planned, reclaimable) generation: `bytes` free with it, `linkedBytes` stay linked elsewhere. */
export interface Reclaimable {
  readonly path: string;
  readonly bytes: number;
  readonly linkedBytes: number;
  readonly reason: ReclaimReason;
}
export interface Retained {
  readonly path: string;
  readonly reason: KeepReason;
  readonly detail?: string;
}
/**
 * Whether Cargo recorded the use of a root's units. `-Zmtime-on-use` stamps a unit's hash file on every use, so a
 * hash file newer than its compile by more than {@link RECENT_USE_MS} proves it; without any, a unit's last use is
 * its last compile, and "recently used" only means "recently compiled".
 */
export type Recency =
  | { readonly kind: 'use-stamped' }
  | { readonly kind: 'recency-unknown'; readonly reason: 'mtime-on-use off' }
  | { readonly kind: 'no-units' };

/** What one root's pass did: planned or reclaimed generations, a skip behind a held lock, or a refusal. */
export type PassOutcome =
  | {
      readonly kind: 'planned' | 'reclaimed';
      readonly reclaim: readonly Reclaimable[];
      readonly reclaimedBytes: number;
      readonly linkedBytes: number;
      readonly retained: readonly Retained[];
      readonly recency: Recency;
    }
  | { readonly kind: 'busy'; readonly lock: string }
  | { readonly kind: 'refused'; readonly profile: string; readonly reason: string };
export type RetentionOutcome =
  | PassOutcome
  | { readonly kind: 'not-due'; readonly nextDueAt: number }
  /** An applied pass that failed past its gate: the receipt says so, as the detached pass has nobody else to tell. */
  | { readonly kind: 'failed'; readonly reason: string };
/** A Cargo target root nested inside the target directory, passed under its own profiles' Cargo locks. */
export interface NestedRoot {
  readonly root: string;
  readonly outcome: PassOutcome;
}
export interface RetentionReport {
  readonly workspaceRoot: string;
  readonly targetDir: string;
  readonly nestedRoots: readonly NestedRoot[];
  readonly outcome: RetentionOutcome;
  /** Scheduling evidence only, never a cached selection or proof about later outputs. */
  readonly completed?: { readonly at: number; readonly configuration: string };
}
export interface RetentionOptions {
  readonly apply: boolean;
  /** Only the automatic hook opts into the successful receipt's maintenance interval. */
  readonly automatic?: boolean;
  /**
   * The clock {@link RECENT_USE_MS} counts back from, in milliseconds since the epoch. The shell reads the ambient clock
   * once and passes it in; the core never does, so a pass is a function of its inputs.
   */
  readonly now: number;
}

/** A unit used this recently is a root whatever its generation: one working day of alternating commands. */
export const RECENT_USE_MS = 24 * 60 * 60 * 1000;
export const AUTOMATIC_INTERVAL_MS = 24 * 60 * 60 * 1000;
const SCHEDULE_VERSION = 1;
const validateRetentionReport = typia.createValidate<RetentionReport>();
export const RETENTION_RECEIPT = '.smoo-cargo-retention.json';
const RETENTION_LOCK = '.smoo-cargo-retention.lock';
const TRASH = '.smoo-retention-trash';
/** Cargo's optional backup tag; not created when the target directory already exists (`paths::create_dir_all_excluded_from_backups_atomic`). */
const CACHEDIR_SIGNATURE = 'Signature: 8a477f597d28d172789f06886806bc55';
/** Cargo holds `.cargo-lock` shared and `.cargo-build-lock` exclusively for every build of a profile. */
const REQUIRED_LOCKS = ['.cargo-lock', '.cargo-build-lock'] as const;
/** Created only by builds that take it (a `cargo check` without `--timings` never does). */
const OPTIONAL_LOCKS = ['.cargo-artifact-lock'] as const;
const LEGACY_MARKERS = ['.fingerprint', 'deps'] as const;
const META_NAME = /^[0-9a-f]{16}$/;
/** The old layout's build script directory: `build/<crate>-<hash>`. */
const LEGACY_SCRIPT_NAME = /-[0-9a-f]{16}$/;
const HASH_TEXT = /^[0-9a-f]{16}$/;
const INTEGER = /^-?(?:0|[1-9]\d*)$/;
const MANIFEST_NAME = /^([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.json$/;
const SECTOR = 512;

type U64 = bigint & tags.Type<'uint64'>;
/** One `fingerprint/<kind>.json`: Cargo's `Fingerprint`, integers exact. Additive: unknown fields enter the identity. */
export interface CargoFingerprint {
  readonly deps: readonly (readonly [U64, string, boolean, U64])[];
  readonly local?: readonly {
    readonly CheckDepInfo?: { readonly dep_info: string };
    readonly RerunIfChanged?: { readonly output: string };
    readonly RerunIfEnvChanged?: { readonly var: string; readonly val: string | null };
  }[];
  readonly [field: string]: unknown;
}
// smoo-lint-ignore NO-TYPIA-ON-OPEN-BAG -- Cargo internal .fingerprint JSON carries arbitrary toolchain fields
const validateFingerprint = typia.createValidate<CargoFingerprint>();

interface CargoMetadata {
  readonly target_directory: string;
  readonly workspace_root: string;
  readonly packages: readonly { readonly name: string }[];
}
const validateMetadata = typia.createValidate<CargoMetadata>();

interface TrashManifest {
  readonly version: 1;
  readonly entries: readonly {
    readonly from: string;
    readonly dev: string;
    readonly ino: string;
    /** Absent in manifests from before incremental collection: a unit generation. */
    readonly reason?: ReclaimReason;
  }[];
}
const validateManifest = typia.createValidate<TrashManifest>();

// ---- Exact JSON ----
//
// Cargo writes fingerprint hashes as bare u64 integers, which a double cannot hold, and the native build of this
// selector has no `JSON.parse` reviver source text to recover their digits from. So fingerprints are read by this
// parser: every integer is a bigint from its digits, and any other number is refused rather than rounded. What it
// returns is checked afterwards by the generated validator, never by hand.

interface JsonReader {
  readonly text: string;
  at: number;
}

const MAX_JSON_DEPTH = 64;

function jsonError(reader: JsonReader, what: string): Error {
  return new Error(`${what} at offset ${reader.at}`);
}

function skipJsonSpace(reader: JsonReader): void {
  while (reader.at < reader.text.length) {
    const code = reader.text.charCodeAt(reader.at);
    if (code !== 0x20 && code !== 0x09 && code !== 0x0a && code !== 0x0d) return;
    reader.at += 1;
  }
}

/** The string at the cursor: unescaped printable strings slice directly; escapes/control bytes defer to `JSON.parse`. */
function readJsonString(reader: JsonReader): string {
  const start = reader.at;
  const text = reader.text;
  const len = text.length;
  let at = start + 1;
  let needsParse = false;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code === 0x22) {
      reader.at = at + 1;
      if (!needsParse) return text.slice(start + 1, at);
      const decoded: unknown = JSON.parse(text.slice(start, reader.at));
      if (typeof decoded !== 'string') throw jsonError(reader, 'a string was expected');
      return decoded;
    }
    if (code === 0x5c) {
      needsParse = true;
      at += 2;
    } else {
      if (code < 0x20) needsParse = true;
      at += 1;
    }
  }
  reader.at = at;
  throw jsonError(reader, 'a string is not closed');
}

function readJsonInteger(reader: JsonReader): bigint {
  const text = reader.text;
  const len = text.length;
  const start = reader.at;
  let at = start;
  const neg = text.charCodeAt(at) === 0x2d;
  if (neg) at += 1;
  const digitStart = at;
  let acc = 0;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code < 0x30 || code > 0x39) break;
    if (at - digitStart < 15) acc = acc * 10 + (code - 0x30);
    at += 1;
  }
  reader.at = at;
  const next = text.charCodeAt(at);
  if (next === 0x2e || next === 0x65 || next === 0x45) throw jsonError(reader, 'a non-integer number');
  const digitLen = at - digitStart;
  if (digitLen === 0 || (digitLen > 1 && text.charCodeAt(digitStart) === 0x30)) {
    const digits = text.slice(start, at);
    if (!INTEGER.test(digits)) throw jsonError(reader, `a malformed number ${digits}`);
  }
  if (digitLen <= 15) {
    return BigInt(neg ? -acc : acc);
  }
  return BigInt(text.slice(start, at));
}

function readJsonLiteral(reader: JsonReader, word: string, value: boolean | null): boolean | null {
  if (!reader.text.startsWith(word, reader.at)) throw jsonError(reader, 'an unexpected character');
  reader.at += word.length;
  return value;
}

function readJsonArray(reader: JsonReader, depth: number): unknown[] {
  reader.at += 1;
  const items: unknown[] = [];
  skipJsonSpace(reader);
  if (reader.text.charCodeAt(reader.at) === 0x5d) {
    reader.at += 1;
    return items;
  }
  for (;;) {
    items.push(readJsonValue(reader, depth + 1));
    skipJsonSpace(reader);
    const next = reader.text.charCodeAt(reader.at);
    reader.at += 1;
    if (next === 0x5d) return items;
    if (next !== 0x2c) throw jsonError(reader, 'a comma or a closing bracket was expected');
  }
}

/** A later duplicate of a name wins, as in `JSON.parse`; `Object.fromEntries` also keeps `__proto__` an own property. */
function readJsonObject(reader: JsonReader, depth: number): unknown {
  reader.at += 1;
  const entries: [string, unknown][] = [];
  skipJsonSpace(reader);
  if (reader.text.charCodeAt(reader.at) === 0x7d) {
    reader.at += 1;
    return Object.fromEntries(entries);
  }
  for (;;) {
    skipJsonSpace(reader);
    if (reader.text.charCodeAt(reader.at) !== 0x22) throw jsonError(reader, 'a property name was expected');
    const name = readJsonString(reader);
    skipJsonSpace(reader);
    if (reader.text.charCodeAt(reader.at) !== 0x3a) throw jsonError(reader, 'a colon was expected');
    reader.at += 1;
    entries.push([name, readJsonValue(reader, depth + 1)]);
    skipJsonSpace(reader);
    const next = reader.text.charCodeAt(reader.at);
    reader.at += 1;
    if (next === 0x7d) return Object.fromEntries(entries);
    if (next !== 0x2c) throw jsonError(reader, 'a comma or a closing brace was expected');
  }
}

function readJsonValue(reader: JsonReader, depth: number): unknown {
  if (depth >= MAX_JSON_DEPTH) throw jsonError(reader, 'nesting is too deep');
  skipJsonSpace(reader);
  const code = reader.text.charCodeAt(reader.at);
  switch (code) {
    case 0x7b:
      return readJsonObject(reader, depth);
    case 0x5b:
      return readJsonArray(reader, depth);
    case 0x22:
      return readJsonString(reader);
    case 0x74:
      return readJsonLiteral(reader, 'true', true);
    case 0x66:
      return readJsonLiteral(reader, 'false', false);
    case 0x6e:
      return readJsonLiteral(reader, 'null', null);
    default:
      if (code === 0x2d || (code >= 0x30 && code <= 0x39)) return readJsonInteger(reader);
      throw jsonError(reader, 'an unexpected character');
  }
}

/** The JSON document in `text` with every number a bigint; a non-integer number or any malformed text is an error. */
export function parseExactJson(text: string): Result<unknown, string> {
  const reader: JsonReader = { text, at: 0 };
  try {
    const value = readJsonValue(reader, 0);
    skipJsonSpace(reader);
    if (reader.at !== text.length) throw jsonError(reader, 'unexpected text after the document');
    return { ok: true, value };
  } catch (error) {
    return { ok: false, error: describeCause(error) };
  }
}

export function readCargoFingerprint(text: string): Result<CargoFingerprint, string> {
  const parsed = parseExactJson(text);
  if (!parsed.ok) return { ok: false, error: `unreadable fingerprint JSON: ${parsed.error}` };
  const checked = validateFingerprint(parsed.value);
  if (!checked.success) {
    return {
      ok: false,
      error: `unexpected fingerprint shape: ${checked.errors.map((e) => `${e.path} expected ${e.expected}`).join('; ')}`,
    };
  }
  return { ok: true, value: checked.data };
}

/** Tagged canonical text: a string, an integer and a boolean never spell the same. */
function canonical(value: unknown): string {
  switch (typeof value) {
    case 'bigint':
      return `n${value}`;
    case 'string':
      return `s${JSON.stringify(value)}`;
    case 'boolean':
      return `b${value}`;
    case 'object':
      if (value === null) return 'z';
      if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
      return `{${Object.keys(value)
        .sort()
        .map((key) => `${JSON.stringify(key)}:${canonical(Reflect.get(value, key))}`)
        .join(',')}}`;
    default:
      throw new Error(`a JSON value cannot be ${typeof value}`);
  }
}

/** Fingerprint fields that are not a unit's identity: its edges, its source state and the compiler that built it. */
const NOT_IDENTITY: ReadonlySet<string> = new Set(['deps', 'local', 'rustc']);

/** `rustflags` without the `--sysroot <path>` (or `--sysroot=<path>`) that names the toolchain it ran against. */
function withoutSysroot(flags: readonly unknown[]): unknown[] {
  const kept: unknown[] = [];
  for (let index = 0; index < flags.length; index += 1) {
    const flag = flags[index];
    if (flag === '--sysroot') index += 1;
    else if (typeof flag !== 'string' || !flag.startsWith('--sysroot=')) kept.push(flag);
  }
  return kept;
}

/**
 * Package, kind and every fingerprint field but its edges (`deps`), its source state (`local`) and its toolchain
 * (`rustc`, and the sysroot in `rustflags`): the same unit built by another toolchain is another generation of it,
 * and the newest generation, by last use, is the one kept.
 */
export function fingerprintIdentity(pkg: string, kind: string, fingerprint: CargoFingerprint): string {
  const fields = Object.keys(fingerprint)
    .filter((field) => !NOT_IDENTITY.has(field))
    .sort()
    .map((field) => {
      const value = fingerprint[field];
      const flags = field === 'rustflags' && Array.isArray(value) ? withoutSysroot(value) : value;
      return `${JSON.stringify(field)}=${canonical(flags)}`;
    });
  return [JSON.stringify(pkg), JSON.stringify(kind), ...fields].join('\u0000');
}

const HEX_DIGITS = '0123456789abcdef';
const HEX_LUT: readonly string[] = Array.from(
  { length: 256 },
  (_, b) => (HEX_DIGITS[b >>> 4] ?? '0') + (HEX_DIGITS[b & 15] ?? '0'),
);

/** The hash file's spelling of a fingerprint hash: its little-endian bytes in hex (Cargo's `util::to_hex`). */
function hashText(hash: bigint): string {
  const lo = Number(hash & 0xffff_ffffn) >>> 0;
  const hi = Number((hash >> 32n) & 0xffff_ffffn) >>> 0;
  return (
    (HEX_LUT[lo & 0xff] ?? '00') +
    (HEX_LUT[(lo >>> 8) & 0xff] ?? '00') +
    (HEX_LUT[(lo >>> 16) & 0xff] ?? '00') +
    (HEX_LUT[(lo >>> 24) & 0xff] ?? '00') +
    (HEX_LUT[hi & 0xff] ?? '00') +
    (HEX_LUT[(hi >>> 8) & 0xff] ?? '00') +
    (HEX_LUT[(hi >>> 16) & 0xff] ?? '00') +
    (HEX_LUT[(hi >>> 24) & 0xff] ?? '00')
  );
}

/**
 * Create `path`, failing if it exists, and write `text` into it.
 *
 * @param {string} path
 * @param {string} text
 */
function writeNew(path: string, text: string): void {
  const fd = openSync(path, 'wx');
  try {
    writeSync(fd, text);
  } finally {
    closeSync(fd);
  }
}
/**
 * @param {string} path
 */
async function lstatOrUndefined(path: string) {
  try {
    return await lstat(path);
  } catch (error) {
    if (errorCode(error) === 'ENOENT') return undefined;
    throw error;
  }
}

function ioError(operation: string, path: string, error: unknown): RetentionError {
  return { kind: 'io', operation, path, detail: describeCause(error) };
}

// ---- The target directory's profiles ----

interface TargetLayout {
  readonly profiles: readonly string[];
}

async function isFile(path: string): Promise<boolean> {
  return (await lstatOrUndefined(path))?.isFile() === true;
}

async function subdirectories(path: string): Promise<string[]> {
  const found: string[] = [];
  for (const name of (await readdir(path)).sort()) {
    if ((await lstatOrUndefined(join(path, name)))?.isDirectory() === true) found.push(join(path, name));
  }
  return found;
}

/**
 * Candidate profiles hold Cargo's `.cargo-lock` at depth one or two. A nested target
 * can have the same shape as a cross profile, and rustc's cache file is optional.
 * The locked scan proves their root from Cargo's own root-relative local paths.
 */
async function discoverLayout(targetDir: string): Promise<Result<TargetLayout, RetentionError>> {
  try {
    const tag = join(targetDir, 'CACHEDIR.TAG');
    const tagStats = await lstatOrUndefined(tag);
    if (
      tagStats !== undefined &&
      (!tagStats.isFile() || !(await readFile(tag, 'utf8')).startsWith(CACHEDIR_SIGNATURE))
    ) {
      return { ok: false, error: { kind: 'target-not-cargo', targetDir, detail: `${tag} is not Cargo's cache tag` } };
    }
    const profiles: string[] = [];
    for (const directory of await subdirectories(targetDir)) {
      if (await isFile(join(directory, '.cargo-lock'))) {
        profiles.push(directory);
      } else {
        for (const inner of await subdirectories(directory)) {
          if (await isFile(join(inner, '.cargo-lock'))) profiles.push(inner);
        }
      }
    }
    if (profiles.length === 0) {
      return { ok: false, error: { kind: 'target-not-cargo', targetDir, detail: 'no Cargo profile locks' } };
    }
    return { ok: true, value: { profiles: profiles.sort() } };
  } catch (error) {
    return { ok: false, error: ioError('discover profiles', targetDir, error) };
  }
}

// ---- Units ----

interface Unit {
  readonly meta: Meta;
  readonly kind: string;
  /** Absent while a compile of the unit is unfinished: Cargo empties the hash file before compiling a dirty unit. */
  readonly hash: string | undefined;
  readonly identity: string;
  readonly deps: readonly { readonly hash: string; readonly name: string }[];
  readonly lastUse: number;
  /** When Cargo last started compiling the unit (`invoked.timestamp`), and last wrote its hash file. */
  readonly invoked: number;
  readonly hashed: number;
}
interface Meta {
  readonly profile: string;
  readonly pkg: string;
  readonly path: string;
  readonly units: Unit[];
}
/** One `<profile>/incremental/<crate>-<id>/`: the crate it is for and its newest finished session's start. */
interface IncrementalDir {
  readonly profile: string;
  readonly path: string;
  readonly crate: string;
  /** Milliseconds since the epoch; `undefined` when no finished session's name can be read. */
  readonly start: number | undefined;
  /** An unfinished (`-working`) session is in it. */
  readonly working: boolean;
}
interface ProfileScan {
  readonly root: string | undefined;
  readonly metas: readonly Meta[];
  readonly anomalies: readonly Retained[];
  /** Units whose hash file is newer than their compile by more than {@link RECENT_USE_MS}: Cargo stamped a use. */
  readonly stamped: number;
  readonly incremental: readonly IncrementalDir[];
}

/**
 * The modification time of the regular file at `path` in whole milliseconds, or `undefined` when there is none.
 *
 * @param {string} path
 */
function mtimeMs(path: string): number | undefined {
  const stats = lstatSync(path, { throwIfNoEntry: false });
  return stats?.isFile() === true ? Math.floor(stats.mtimeMs) : undefined;
}

/** Directory types already returned by the kernel; never follow a symbolic link to classify an entry. */
function directoryEntries(path: string) {
  return readdirSync(path, { withFileTypes: true }).sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
}

/** A profile whose only unit records are a legacy layout's: this selector cannot read their edges. */
function legacyOnly(markers: readonly string[]): string {
  return `legacy target layout: ${markers.join(', ')} hold the only unit records`;
}

/**
 * A refusal names why; nothing in the pass is touched. Small metadata reads are synchronous:
 * sequential libuv dispatch cost more than the reads. The enclosing pass already holds Cargo's
 * locks, and every invocation still reads the current fingerprints, including in-place changes.
 */
function scanProfile(profile: string, targetDir: string): Result<ProfileScan, string> {
  let root: string | undefined;
  const ownPrefix = relative(targetDir, join(profile, 'build')) + sep;
  const nestedRoot = dirname(profile);
  const nestedPrefix = relative(nestedRoot, join(profile, 'build')) + sep;
  const profileEntries = directoryEntries(profile);
  const legacy = LEGACY_MARKERS.filter((marker) => profileEntries.some((entry) => entry.name === marker));
  const build = join(profile, 'build');
  if (!profileEntries.some((entry) => entry.name === 'build' && entry.isDirectory())) {
    return { ok: false, error: legacy.length > 0 ? legacyOnly(legacy) : 'no build directory' };
  }
  const metas: Meta[] = [];
  let stamped = 0;
  const anomalies: Retained[] = [];
  for (const pkgEntry of directoryEntries(build)) {
    const pkg = pkgEntry.name;
    const pkgPath = join(build, pkg);
    if (!pkgEntry.isDirectory()) {
      anomalies.push({ path: pkgPath, reason: 'not-a-unit', detail: 'not a directory' });
      continue;
    }
    const children = directoryEntries(pkgPath);
    if (LEGACY_SCRIPT_NAME.test(pkg) && !children.some((child) => META_NAME.test(child.name))) {
      anomalies.push({ path: pkgPath, reason: 'legacy-layout', detail: 'an old-layout build script directory' });
      continue;
    }
    for (const entry of children) {
      const name = entry.name;
      const path = join(pkgPath, name);
      if (!entry.isDirectory()) {
        anomalies.push({
          path,
          reason: 'not-a-unit',
          detail: entry.isSymbolicLink() ? 'symbolic link' : 'not a directory',
        });
        continue;
      }
      if (!META_NAME.test(name)) {
        anomalies.push({ path, reason: 'not-a-unit', detail: 'not a 16-hex unit directory' });
        continue;
      }
      const contents = directoryEntries(path);
      const fingerprintDir = join(path, 'fingerprint');
      const fingerprintEntry = contents.find((entry) => entry.name === 'fingerprint');
      if (fingerprintEntry === undefined) {
        anomalies.push({ path, reason: 'no-fingerprint' });
        continue;
      }
      if (!fingerprintEntry.isDirectory()) {
        anomalies.push({ path, reason: 'not-a-unit', detail: 'fingerprint is not a directory' });
        continue;
      }
      const files = directoryEntries(fingerprintDir);
      const jsonFiles = files.filter((file) => file.name.endsWith('.json'));
      if (jsonFiles.length === 0) {
        anomalies.push({ path, reason: 'no-fingerprint' });
        continue;
      }
      // Cargo 1.102+ writes per-unit `<kind>.timestamp` inside `fingerprint/`; older
      // Cargo wrote a shared `fingerprint/invoked.timestamp` or `run/invoked.timestamp`.
      const legacyInvoked = Math.max(
        files.some((file) => file.name === 'invoked.timestamp' && file.isFile())
          ? (mtimeMs(join(fingerprintDir, 'invoked.timestamp')) ?? 0)
          : 0,
        contents.some((entry) => entry.name === 'run' && entry.isDirectory())
          ? (mtimeMs(join(path, 'run', 'invoked.timestamp')) ?? 0)
          : 0,
      );
      const meta: Meta = { profile, pkg, path, units: [] };
      for (const jsonFile of jsonFiles) {
        const kind = jsonFile.name.slice(0, -'.json'.length);
        const jsonPath = join(fingerprintDir, jsonFile.name);
        const hashPath = join(fingerprintDir, kind);
        if (!jsonFile.isFile() || !files.some((file) => file.name === kind && file.isFile())) {
          return { ok: false, error: `unreadable fingerprint ${jsonPath}: it or its hash file is not a regular file` };
        }
        const hash = readFileSync(hashPath, 'utf8');
        if (hash !== '' && !HASH_TEXT.test(hash))
          return { ok: false, error: `unreadable fingerprint hash ${hashPath}` };
        const fingerprint = readCargoFingerprint(readFileSync(jsonPath, 'utf8'));
        if (!fingerprint.ok) return { ok: false, error: `${jsonPath}: ${fingerprint.error}` };
        // LocalFingerprint paths are anchored at Cargo's target_root, not the package
        // (cargo/src/compiler/fingerprint/mod.rs). Check every witness under the lock.
        for (const local of fingerprint.value.local ?? []) {
          for (const name of [local.CheckDepInfo?.dep_info, local.RerunIfChanged?.output]) {
            if (name === undefined) continue;
            const path = normalize(name);
            const observed = path.startsWith(ownPrefix)
              ? targetDir
              : nestedRoot !== targetDir && path.startsWith(nestedPrefix)
                ? nestedRoot
                : undefined;
            if (observed === undefined || (root !== undefined && root !== observed)) {
              return { ok: false, error: `unproven or mixed build root in ${jsonPath}: ${name}` };
            }
            root = observed;
          }
        }
        const timestampName = `${kind}.timestamp`;
        const invoked = files.some((file) => file.name === timestampName && file.isFile())
          ? (mtimeMs(join(fingerprintDir, timestampName)) ?? 0)
          : legacyInvoked;
        const hashTime = mtimeMs(hashPath) ?? 0;
        if (invoked > 0 && hashTime - invoked > RECENT_USE_MS) stamped += 1;
        meta.units.push({
          meta,
          kind,
          hash: hash === '' ? undefined : hash,
          identity: fingerprintIdentity(pkg, kind, fingerprint.value),
          deps: fingerprint.value.deps.map(([, depName, , depHash]) => ({ hash: hashText(depHash), name: depName })),
          lastUse: Math.max(hashTime, invoked),
          invoked,
          hashed: hashTime,
        });
      }
      metas.push(meta);
    }
  }
  if (root === undefined && nestedRoot !== targetDir) {
    return { ok: false, error: 'no fingerprint local path proves this depth-two profile belongs to the target' };
  }
  if (legacy.length > 0 && metas.length === 0) return { ok: false, error: legacyOnly(legacy) };
  for (const marker of legacy) {
    anomalies.push({
      path: join(profile, marker),
      reason: 'legacy-layout',
      detail: 'old-layout unit records; this selector reads the current layout only',
    });
  }
  return { ok: true, value: { root, metas, anomalies, stamped, incremental: scanIncremental(profile) } };
}

/** rustc's `s-<start µs, base 36>-<random>-<svh>`, or `-working` in the svh's place while the session is unfinished. */
const SESSION_NAME = /^s-([0-9a-z]+)-[0-9a-z]+-([0-9a-z]+)$/;
// Cargo <=1.101 named incremental dirs `<crate>-<hash>`; Cargo 1.102+ appends a slot suffix (e.g. `-main`).
const INCREMENTAL_NAME = /^([^-]+)-[0-9a-z]+(?:-[0-9a-z_]+)?$/;

/**
 * Every `<profile>/incremental/<crate>-<id>/` and what its session names say. A profile without `incremental/` has none.
 *
 * @param {string} profile
 */
function scanIncremental(profile: string): IncrementalDir[] {
  const root = join(profile, 'incremental');
  const dirs: IncrementalDir[] = [];
  if (lstatSync(root, { throwIfNoEntry: false })?.isDirectory() !== true) return dirs;
  for (const entry of directoryEntries(root)) {
    const crate = INCREMENTAL_NAME.exec(entry.name)?.[1];
    if (!entry.isDirectory() || crate === undefined) continue;
    const path = join(root, entry.name);
    let start: number | undefined;
    let working = false;
    for (const session of directoryEntries(path)) {
      const parsed = SESSION_NAME.exec(session.name);
      if (!session.isDirectory() || parsed === null) continue;
      if (parsed[2] === 'working') {
        working = true;
        continue;
      }
      const micros = Number.parseInt(parsed[1] ?? '', 36);
      if (!Number.isFinite(micros)) continue;
      const ms = Math.floor(micros / 1000);
      if (start === undefined || ms > start) start = ms;
    }
    dirs.push({ profile, path, crate, start, working });
  }
  return dirs;
}

/**
 * No slack around a unit's compile window: Cargo writes `invoked.timestamp` before it starts rustc, rustc names the
 * session at its start, and the hash file is written after rustc ends, all on the one wall clock. A rebuild seconds
 * after the variant it supersedes would otherwise claim that variant's sessions.
 */
const WINDOW_SLACK_MS = 0;

/**
 * Which incremental directories go: each whose newest finished session falls in no kept unit's compile window, is older
 * than {@link RECENT_USE_MS} and is not unfinished. `kept` are the units of the profile's kept generations.
 */
function selectIncremental(
  dirs: readonly IncrementalDir[],
  kept: readonly Unit[],
  now: number,
): { readonly reclaim: readonly IncrementalDir[]; readonly kept: readonly Retained[] } {
  const reclaim: IncrementalDir[] = [];
  const keptDirs: Retained[] = [];
  for (const dir of dirs) {
    const start = dir.start;
    if (dir.working || start === undefined) {
      keptDirs.push({ path: dir.path, reason: 'incremental-unproven' });
      continue;
    }
    if (now - start < RECENT_USE_MS) {
      keptDirs.push({ path: dir.path, reason: 'incremental-recent' });
      continue;
    }
    const suffix = `_${dir.crate.replaceAll('-', '_')}`;
    const owned = kept.some(
      (unit) =>
        unit.meta.profile === dir.profile &&
        unit.kind.replaceAll('-', '_').endsWith(suffix) &&
        start >= unit.invoked - WINDOW_SLACK_MS &&
        start <= unit.hashed + WINDOW_SLACK_MS,
    );
    if (owned) keptDirs.push({ path: dir.path, reason: 'incremental-of-kept' });
    else reclaim.push(dir);
  }
  return { reclaim, kept: keptDirs };
}

// ---- Selection ----

const KEEP_PRIORITY: readonly KeepReason[] = [
  'newest-of-identity',
  'recently-used',
  'dependency-of-kept',
  'dangling-dependency',
];

interface Selection {
  readonly reclaim: readonly Meta[];
  readonly kept: readonly Retained[];
}

function select(metas: readonly Meta[], members: ReadonlySet<string>, now: number): Selection {
  const units = metas.flatMap((meta) => meta.units);
  const byHash = new Map<string, Unit[]>();
  const byIdentity = new Map<string, Unit[]>();
  for (const unit of units) {
    if (unit.hash !== undefined) {
      const sameHash = byHash.get(unit.hash);
      if (sameHash === undefined) byHash.set(unit.hash, [unit]);
      else sameHash.push(unit);
    }
    if (!members.has(unit.meta.pkg)) continue;
    const generations = byIdentity.get(unit.identity);
    if (generations === undefined) byIdentity.set(unit.identity, [unit]);
    else generations.push(unit);
  }
  const kept = new Map<Unit, KeepReason>();
  const pending: Unit[] = [];
  const keep = (unit: Unit, reason: KeepReason) => {
    const prior = kept.get(unit);
    if (prior === undefined) pending.push(unit);
    if (prior === undefined || KEEP_PRIORITY.indexOf(reason) < KEEP_PRIORITY.indexOf(prior)) kept.set(unit, reason);
  };
  for (const generations of byIdentity.values()) {
    const newest = Math.max(...generations.map((unit) => unit.lastUse));
    for (const unit of generations) if (unit.lastUse === newest) keep(unit, 'newest-of-identity');
  }
  for (const unit of units) if (now - unit.lastUse < RECENT_USE_MS) keep(unit, 'recently-used');
  const danglingCache = new Map<string, readonly Unit[]>();
  const carriersOf = (name: string): readonly Unit[] => {
    const suffix = `_${name.replaceAll('-', '_')}`;
    let found = danglingCache.get(suffix);
    if (found === undefined) {
      found = units.filter((unit) => unit.kind.replaceAll('-', '_').endsWith(suffix));
      danglingCache.set(suffix, found);
    }
    return found;
  };
  for (let unit = pending.pop(); unit !== undefined; unit = pending.pop()) {
    for (const dep of unit.deps) {
      const resolved = byHash.get(dep.hash);
      if (resolved === undefined) for (const carrier of carriersOf(dep.name)) keep(carrier, 'dangling-dependency');
      else for (const target of resolved) keep(target, 'dependency-of-kept');
    }
  }
  const reclaim: Meta[] = [];
  const keptMetas: Retained[] = [];
  for (const meta of metas) {
    const reasons = meta.units.flatMap((unit) => kept.get(unit) ?? []);
    const reason =
      KEEP_PRIORITY.find((candidate) => reasons.includes(candidate)) ??
      (meta.units.some((unit) => unit.hash === undefined) ? 'incomplete-fingerprint' : undefined);
    if (reason === undefined) reclaim.push(meta);
    else keptMetas.push({ path: meta.path, reason });
  }
  return { reclaim, kept: keptMetas };
}

// ---- Bytes ----

interface Bytes {
  bytes: number;
  linkedBytes: number;
}

/** A filesystem census counts names, not copies of an inode's allocation. */
export interface CountedInode {
  seen: number;
  readonly nlink: number;
  readonly blocks: number;
}

/**
 * Census without following symlinks or dispatching per-file async work.
 *
 * @param {string} path
 */
function censusTree(path: string): Map<string, CountedInode> {
  const inodes = new Map<string, CountedInode>();
  /** @param {string} entry */
  const walk = (entry: string): void => {
    const stats = lstatSync(entry);
    if (stats.isDirectory()) {
      for (const name of readdirSync(entry)) walk(join(entry, name));
      return;
    }
    const key = `${stats.dev}:${stats.ino}`;
    const known = inodes.get(key);
    if (known === undefined) inodes.set(key, { seen: 1, nlink: stats.nlink, blocks: stats.blocks });
    else known.seen += 1;
  };
  walk(path);
  return inodes;
}

/**
 * Bytes that unlinking this census frees or leaves linked elsewhere, counting each inode once.
 * Preview omits the pass ledger; after successful removal the shell supplies it, so a later
 * generation's last link removes the inode from the pass's still-linked total.
 */
export function accountInodes(
  inodes: ReadonlyMap<string, Readonly<CountedInode>>,
  linked?: Map<string, number>,
): Bytes {
  let bytes = 0;
  let linkedBytes = 0;
  for (const [key, inode] of inodes) {
    const allocated = inode.blocks * SECTOR;
    if (inode.seen >= inode.nlink) {
      bytes += allocated;
      linked?.delete(key);
    } else {
      linkedBytes += allocated;
      linked?.set(key, allocated);
    }
  }
  return { bytes, linkedBytes };
}

/**
 * One native recursive removal, outside the Cargo hold; publish accounting only after it succeeds.
 *
 * @param {string} path
 */
function removeTree(path: string, expected: Moved, linked: Map<string, number>): Result<Bytes, 'unproven-trash-entry'> {
  const inodes = censusTree(path);
  // The census precedes the native removal: prove the manifest's root again immediately before deleting it.
  const stats = lstatSync(path);
  const identity = exactIdentity(stats.dev, stats.ino);
  if (!stats.isDirectory() || identity?.dev !== expected.dev || identity?.ino !== expected.ino) {
    return { ok: false, error: 'unproven-trash-entry' };
  }
  rmSync(path, { recursive: true });
  return { ok: true, value: accountInodes(inodes, linked) };
}

// ---- Trash ----

/**
 * A generation's device and inode as the trash manifest spells them, or `undefined` when a double cannot hold either
 * exactly: the manifest proves a generation by those digits, so a rounded number proves nothing.
 */
export function exactIdentity(dev: number, ino: number): { readonly dev: string; readonly ino: string } | undefined {
  return Number.isSafeInteger(dev) && Number.isSafeInteger(ino) ? { dev: String(dev), ino: String(ino) } : undefined;
}

interface Moved {
  readonly from: string;
  readonly dev: string;
  readonly ino: string;
  readonly reason?: ReclaimReason;
}

/**
 * The volume's free space, in percent of its capacity, under which a pass deletes in place instead of moving to trash:
 * cowshed's store floor (10%) plus its pressure margin (5%), the line under which its image cleanup unlinks whole.
 */
const PRESSURE_PERCENT = 15;

/** Whether the volume holding `path` is under {@link PRESSURE_PERCENT} free; a volume that cannot be read is not. */
function underPressure(path: string): boolean {
  try {
    const space = statfsSync(path);
    return space.bavail * 100 < space.blocks * PRESSURE_PERCENT;
  } catch {
    return false;
  }
}

/**
 * Under the Cargo hold: manifest first, then each rename, so every trash entry has a proven origin. `no-space` when
 * the volume refused the trash's manifest or directory (ENOSPC): the one write the move needs is the one a full volume
 * cannot take, and the caller deletes the victims where they lie instead. A manifest written before the refusal names
 * no pass directory, which the purge skips.
 *
 * @param {string} profile
 * @param {readonly { readonly path: string; readonly reason: string }[]} victims
 */
async function moveToTrash(
  profile: string,
  victims: readonly { readonly path: string; readonly reason: ReclaimReason }[],
): Promise<Result<'moved' | 'no-space', RetentionError>> {
  const trash = join(profile, TRASH);
  try {
    const trashStats = await lstatOrUndefined(trash);
    if (trashStats === undefined) await mkdir(trash);
    else if (!trashStats.isDirectory()) {
      return { ok: false, error: { kind: 'io', operation: 'use trash', path: trash, detail: 'not a directory' } };
    }
    const pass = randomUUID();
    const entries: Moved[] = [];
    for (const victim of victims) {
      const victimStats = await lstat(victim.path);
      const identity = exactIdentity(victimStats.dev, victimStats.ino);
      if (identity === undefined) {
        const detail = 'its device or inode number is not an exact integer';
        return {
          ok: false,
          error: { kind: 'io', operation: 'identify superseded generation', path: victim.path, detail },
        };
      }
      entries.push({ from: victim.path, ...identity, reason: victim.reason });
    }
    const manifest: TrashManifest = { version: 1, entries };
    writeNew(join(trash, `${pass}.json`), JSON.stringify(manifest));
    await mkdir(join(trash, pass));
    for (const [index, entry] of entries.entries()) await rename(entry.from, join(trash, pass, String(index)));
    return { ok: true, value: 'moved' };
  } catch (error) {
    if (errorCode(error) === 'ENOSPC') return { ok: true, value: 'no-space' };
    return { ok: false, error: ioError('move superseded generations to trash', trash, error) };
  }
}

interface Purged {
  readonly reclaimed: readonly Reclaimable[];
  readonly retained: readonly Retained[];
}

/**
 * Under the retention lock: delete every trash entry a manifest proves this selector moved
 * (a real directory with the manifest's device and inode), whichever pass moved it. Anything
 * else in the trash is retained and reported, never deleted.
 */
async function purgeTrash(profile: string, linked: Map<string, number>): Promise<Result<Purged, RetentionError>> {
  const trash = join(profile, TRASH);
  const reclaimed: Reclaimable[] = [];
  const retained: Retained[] = [];
  try {
    const trashStats = await lstatOrUndefined(trash);
    if (trashStats === undefined) return { ok: true, value: { reclaimed, retained } };
    if (!trashStats.isDirectory()) {
      return { ok: true, value: { reclaimed, retained: [{ path: trash, reason: 'unproven-trash-entry' }] } };
    }
    const names = await readdir(trash);
    const proven = new Set<string>();
    for (const name of names) {
      const id = MANIFEST_NAME.exec(name)?.[1];
      if (id === undefined) continue;
      const manifestPath = join(trash, name);
      const passDir = join(trash, id);
      if (!(await isFile(manifestPath)) || (await lstatOrUndefined(passDir))?.isDirectory() !== true) continue;
      let parsed: unknown;
      try {
        parsed = JSON.parse(await readFile(manifestPath, 'utf8'));
      } catch {
        continue;
      }
      const manifest = validateManifest(parsed);
      if (!manifest.success) continue;
      proven.add(name).add(id);
      for (const [index, entry] of manifest.data.entries.entries()) {
        const moved = join(passDir, String(index));
        const stats = await lstatOrUndefined(moved);
        if (stats === undefined) continue;
        const identity = exactIdentity(stats.dev, stats.ino);
        if (!stats.isDirectory() || identity?.dev !== entry.dev || identity?.ino !== entry.ino) {
          retained.push({
            path: moved,
            reason: 'unproven-trash-entry',
            detail: `not the generation moved from ${entry.from}`,
          });
          continue;
        }
        const removed = removeTree(moved, entry, linked);
        if (!removed.ok) {
          retained.push({ path: moved, reason: removed.error, detail: `not the generation moved from ${entry.from}` });
          continue;
        }
        reclaimed.push({ path: entry.from, ...removed.value, reason: entry.reason ?? 'superseded-generation' });
      }
      const left = await readdir(passDir);
      for (const name of left) {
        const path = join(passDir, name);
        if (!retained.some((entry) => entry.path === path)) {
          retained.push({ path, reason: 'unproven-trash-entry', detail: 'not in its manifest' });
        }
      }
      if (left.length === 0) {
        await rmdir(passDir);
        await unlink(manifestPath);
      }
    }
    for (const name of names) {
      if (!proven.has(name)) retained.push({ path: join(trash, name), reason: 'unproven-trash-entry' });
    }
    if ((await readdir(trash)).length === 0) await rmdir(trash);
    return { ok: true, value: { reclaimed, retained } };
  } catch (error) {
    return { ok: false, error: ioError('purge trash', trash, error) };
  }
}

// ---- The pass ----

/**
 * Cargo's own answer for the workspace `cwd` is in: its root, its target directory (physical) and its member
 * packages. A refusal is a `cargo-metadata` error naming `cwd`.
 */
export async function cargoWorkspace(
  cwd: string,
): Promise<Result<{ workspaceRoot: string; targetDir: string; members: ReadonlySet<string> }, RetentionError>> {
  const args = ['--frozen', 'metadata', '--no-deps', '--format-version', '1'];
  const child = spawn('cargo', args, { cwd, stdio: ['ignore', 'pipe', 'pipe'] });
  const stdout: Buffer[] = [];
  const stderr: Buffer[] = [];
  child.stdout.on('data', (chunk: Buffer) => stdout.push(chunk));
  child.stderr.on('data', (chunk: Buffer) => stderr.push(chunk));
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: cargo reads the workspace's manifests and resolves nothing (--frozen --no-deps), so it takes no package-cache lock and waits on no other process; the operator's interrupt ends a hung one
  const status = await new Promise<Result<number | null, string>>((resolve) => {
    child.once('error', (error) => resolve({ ok: false, error: error.message }));
    child.once('close', (code) => resolve({ ok: true, value: code }));
  });
  if (!status.ok || status.value !== 0) {
    const detail = status.ok
      ? `exited ${String(status.value)}: ${Buffer.concat(stderr).toString('utf8').trim()}`
      : status.error;
    return { ok: false, error: { kind: 'cargo-metadata', cwd, detail: `cargo ${args.join(' ')} ${detail}` } };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.concat(stdout).toString('utf8'));
  } catch (error) {
    return { ok: false, error: { kind: 'cargo-metadata', cwd, detail: describeCause(error) } };
  }
  const metadata = validateMetadata(parsed);
  if (!metadata.success) {
    const detail = metadata.errors.map((e) => `${e.path} expected ${e.expected}`).join('; ');
    return { ok: false, error: { kind: 'cargo-metadata', cwd, detail } };
  }
  try {
    return {
      ok: true,
      value: {
        workspaceRoot: metadata.data.workspace_root,
        targetDir: await realpath(metadata.data.target_directory),
        members: new Set(metadata.data.packages.map((pkg) => pkg.name)),
      },
    };
  } catch (error) {
    return { ok: false, error: ioError('resolve target directory', metadata.data.target_directory, error) };
  }
}

/** The lock files of every profile, in order, or the profile that lacks one Cargo always creates. */
async function profileLocks(
  profiles: readonly string[],
): Promise<Result<string[], { profile: string; reason: string }>> {
  const locks: string[] = [];
  for (const profile of profiles) {
    for (const name of REQUIRED_LOCKS) {
      if (!(await isFile(join(profile, name)))) return { ok: false, error: { profile, reason: `no ${name}` } };
      locks.push(join(profile, name));
    }
    for (const name of OPTIONAL_LOCKS) if (await isFile(join(profile, name))) locks.push(join(profile, name));
  }
  return { ok: true, value: locks };
}

/**
 * Identity of the scheduling policy, Cargo configuration, workspace and actual target directory.
 *
 * @param {string} workspaceRoot
 * @param {string} targetDir
 */
function schedulingConfiguration(
  workspaceRoot: string,
  targetDir: string,
  members: ReadonlySet<string>,
): Result<string, RetentionError> {
  try {
    const target = lstatSync(targetDir);
    const hash = createHash('sha256').update(
      JSON.stringify({
        version: SCHEDULE_VERSION,
        interval: AUTOMATIC_INTERVAL_MS,
        recentUse: RECENT_USE_MS,
        workspaceRoot,
        targetDir,
        dev: String(target.dev),
        ino: String(target.ino),
        members: [...members].sort(),
      }),
    );
    const files = new Set<string>([join(workspaceRoot, 'Cargo.lock'), join(targetDir, 'CACHEDIR.TAG')]);
    for (let directory = workspaceRoot; ; directory = dirname(directory)) {
      for (const input of [...CARGO_ANCESTOR_INPUTS, 'rust-toolchain', 'rust-toolchain.toml'])
        files.add(join(directory, input));
      if (dirname(directory) === directory) break;
    }
    const cargoHome = resolve(process.env.CARGO_HOME ?? join(homedir(), '.cargo'));
    files.add(join(cargoHome, 'config'));
    files.add(join(cargoHome, 'config.toml'));
    for (const file of [...files].sort()) {
      hash.update(file).update('\0');
      try {
        const bytes = readFileSync(file);
        hash.update(String(bytes.length)).update('\0').update(bytes);
      } catch (error) {
        if (errorCode(error) !== 'ENOENT') throw error;
        hash.update('missing');
      }
      hash.update('\0');
    }
    for (const key of [
      'CARGO_BUILD_TARGET',
      'CARGO_BUILD_DIR',
      'CARGO_TARGET_DIR',
      'CARGO_ENCODED_RUSTFLAGS',
      'RUSTFLAGS',
      'RUSTC',
      'RUSTC_WRAPPER',
      'RUSTC_WORKSPACE_WRAPPER',
      'RUSTUP_TOOLCHAIN',
    ]) {
      hash
        .update(key)
        .update('\0')
        .update(process.env[key] ?? '')
        .update('\0');
    }
    return { ok: true, value: hash.digest('hex') };
  } catch (error) {
    return { ok: false, error: ioError('read scheduling configuration', workspaceRoot, error) };
  }
}

/** Whether any root's pass refused: nothing was changed there, and the report names its profile and reason. */
export function refusedAnywhere(report: RetentionReport): boolean {
  return report.outcome.kind === 'refused' || report.nestedRoots.some((nested) => nested.outcome.kind === 'refused');
}

/** An invalid, foreign, busy, refused or backward-clock receipt never postpones maintenance. */
function nextAutomaticPass(
  workspaceRoot: string,
  targetDir: string,
  configuration: string,
  now: number,
): number | undefined {
  try {
    const receipt = join(targetDir, RETENTION_RECEIPT);
    if (lstatSync(receipt, { throwIfNoEntry: false })?.isFile() !== true) return undefined;
    const parsed = validateRetentionReport(JSON.parse(readFileSync(receipt, 'utf8')));
    if (!parsed.success) return undefined;
    const previous = parsed.data;
    const completed = previous.completed;
    if (
      previous.workspaceRoot !== workspaceRoot ||
      previous.targetDir !== targetDir ||
      previous.outcome.kind !== 'reclaimed' ||
      completed?.configuration !== configuration
    )
      return undefined;
    if (!Number.isFinite(completed.at) || completed.at < 0 || now < completed.at) return undefined;
    const due = completed.at + AUTOMATIC_INTERVAL_MS;
    return now < due ? due : undefined;
  } catch {
    // A missing or unreadable receipt is not evidence of a completed pass; the due path reads current Cargo state.
    return undefined;
  }
}
/** What a pass's gate answers: a report it settles itself (not due, busy, refused), or the pass it admits. */
type Admission =
  | { readonly kind: 'answered'; readonly report: RetentionReport }
  | {
      readonly kind: 'admitted';
      readonly workspaceRoot: string;
      readonly targetDir: string;
      readonly members: ReadonlySet<string>;
      readonly configuration: string;
      readonly profiles: readonly string[];
      /** The target's retention lock, which an applied pass holds and a plan never takes. */
      readonly retention: Hold | undefined;
    };

/**
 * Every pass's gate, in order: the clock, Cargo's own answer for the workspace, the schedule an automatic pass keeps,
 * the target's layout and, applied, the retention lock, with the schedule read again under it.
 */
async function admit(
  cargoWorkspaceRoot: string,
  options: RetentionOptions,
  provider: LockProvider,
): Promise<Result<Admission, RetentionError>> {
  if (!Number.isFinite(options.now)) {
    return {
      ok: false,
      error: {
        kind: 'io',
        operation: 'read retention clock',
        path: cargoWorkspaceRoot,
        detail: 'clock is not a finite instant',
      },
    };
  }
  const metadataStarted = performance.now();
  const workspace = await cargoWorkspace(cargoWorkspaceRoot);
  performance.measure('cargoRetention:metadata', { start: metadataStarted });
  if (!workspace.ok) return workspace;
  const { workspaceRoot, targetDir, members } = workspace.value;
  const scheduling = schedulingConfiguration(workspaceRoot, targetDir, members);
  if (!scheduling.ok) return scheduling;
  const configuration = scheduling.value;
  const answer = (outcome: RetentionOutcome): Result<Admission, RetentionError> => ({
    ok: true,
    value: { kind: 'answered', report: { workspaceRoot, targetDir, nestedRoots: [], outcome } },
  });
  const nextDue = (): number | undefined =>
    options.apply && options.automatic
      ? nextAutomaticPass(workspaceRoot, targetDir, configuration, options.now)
      : undefined;
  const notYet = nextDue();
  if (notYet !== undefined) return answer({ kind: 'not-due', nextDueAt: notYet });
  const layoutStarted = performance.now();
  const layout = await discoverLayout(targetDir);
  performance.measure('cargoRetention:layout', { start: layoutStarted });
  if (!layout.ok) return layout;
  let retention: Hold | undefined;
  if (options.apply) {
    const attempt = await provider.tryHold([join(targetDir, RETENTION_LOCK)], 'create');
    if (attempt.kind === 'busy') return answer({ kind: 'busy', lock: attempt.lock });
    if (attempt.kind === 'unavailable') return answer(lockRefusal(targetDir, 'the retention lock', attempt.reason));
    // Another automatic caller may have completed between the first check and our lock acquisition.
    const completedMeanwhile = nextDue();
    if (completedMeanwhile !== undefined) {
      await attempt.hold.release();
      return answer({ kind: 'not-due', nextDueAt: completedMeanwhile });
    }
    retention = attempt.hold;
  }
  return {
    ok: true,
    value: {
      kind: 'admitted',
      workspaceRoot,
      targetDir,
      members,
      configuration,
      profiles: layout.value.profiles,
      retention,
    },
  };
}

/** Publish `report` as the target's receipt: written beside it, then renamed over it, so a reader sees one whole report. */
async function writeReceipt(targetDir: string, report: RetentionReport): Promise<Result<undefined, RetentionError>> {
  const receipt = join(targetDir, RETENTION_RECEIPT);
  const staging = `${receipt}.${randomUUID()}.tmp`;
  try {
    writeNew(staging, `${JSON.stringify(report, null, 2)}\n`);
    await rename(staging, receipt);
    return { ok: true, value: undefined };
  } catch (error) {
    return { ok: false, error: ioError('write retention receipt', receipt, error) };
  }
}

/**
 * One retention pass over the Cargo workspace at `cargoWorkspaceRoot`, with its locks taken by `provider`: `nodeLocks` from
 * Node, `ffiLocks` in the compiled CLI. It runs on the caller's thread, unlinks included, so only a process of its own
 * calls it, the CLI; the Nx hook starts that process through {@link startRetentionPass}. An applied pass records what
 * became of it in the receipt, a failure too.
 */
export async function retainCargoWorkspace(
  cargoWorkspaceRoot: string,
  options: RetentionOptions,
  provider: LockProvider,
): Promise<Result<RetentionReport, RetentionError>> {
  const admission = await admit(cargoWorkspaceRoot, options, provider);
  if (!admission.ok) return admission;
  if (admission.value.kind === 'answered') return { ok: true, value: admission.value.report };
  const { workspaceRoot, targetDir, members, configuration, profiles, retention } = admission.value;
  const failed = (reason: string): Promise<Result<undefined, RetentionError>> =>
    writeReceipt(targetDir, { workspaceRoot, targetDir, nestedRoots: [], outcome: { kind: 'failed', reason } });
  try {
    let result: Awaited<ReturnType<typeof passRoots>>;
    try {
      result = await passRoots(targetDir, profiles, members, options, provider);
    } catch (error) {
      // Only a bug throws here. It propagates, and an applied pass's receipt says it first.
      if (!options.apply) throw error;
      const recorded = await failed(
        `unexpected failure: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`,
      );
      if (recorded.ok) throw error;
      throw new Error(`${describeCause(error)}; the receipt cannot say so: ${describeRetentionError(recorded.error)}`, {
        cause: error,
      });
    }
    if (!result.ok) {
      if (!options.apply) return result;
      const recorded = await failed(describeRetentionError(result.error));
      if (recorded.ok) return result;
      const detail = `${result.error.detail}; the receipt cannot say so: ${describeRetentionError(recorded.error)}`;
      return { ok: false, error: { ...result.error, detail } };
    }
    const done: RetentionReport = {
      workspaceRoot,
      targetDir,
      ...result.value,
      // A receipt schedules only a pass that reclaimed in every root: a busy or refused one is retried next run.
      ...(options.apply &&
      result.value.outcome.kind === 'reclaimed' &&
      result.value.nestedRoots.every((nested) => nested.outcome.kind === 'reclaimed')
        ? { completed: { at: options.now, configuration } }
        : {}),
    };
    if (options.apply) {
      const written = await writeReceipt(targetDir, done);
      if (!written.ok) return written;
    }
    return { ok: true, value: done };
  } finally {
    await retention?.release();
  }
}

/**
 * Starts the process an automatic pass runs in, for the Cargo workspace at `workspaceRoot`, and answers its pid once it
 * runs, or why it could not start. `launch-node.ts` starts this package's Node CLI.
 */
export type PassLauncher = (workspaceRoot: string) => Promise<Result<number, string>>;

/** What starting an automatic pass did: the gate's own report (not due, busy, refused), or the pass it started. */
export type RetentionStart =
  | { readonly kind: 'answered'; readonly report: RetentionReport }
  | { readonly kind: 'started'; readonly workspaceRoot: string; readonly targetDir: string; readonly pid: number };

/**
 * The Nx hook's automatic pass, kept off the caller's thread: the gate runs here, and a due pass runs in the process
 * `launch` starts, which goes through the gate again, holds every lock itself and records its outcome in the receipt.
 * The retention lock this gate took is let go before the launch, so no lock crosses into that process; should another
 * pass take the lock in between, the started one answers `busy` and leaves the work to it.
 */
export async function startRetentionPass(
  cargoWorkspaceRoot: string,
  now: number,
  provider: LockProvider,
  launch: PassLauncher,
): Promise<Result<RetentionStart, RetentionError>> {
  const admission = await admit(cargoWorkspaceRoot, { apply: true, automatic: true, now }, provider);
  if (!admission.ok) return admission;
  if (admission.value.kind === 'answered') return { ok: true, value: admission.value };
  const { workspaceRoot, targetDir, retention } = admission.value;
  await retention?.release();
  const launched = await launch(workspaceRoot);
  if (!launched.ok) {
    const operation = 'start the automatic retention pass';
    return { ok: false, error: { kind: 'io', operation, path: workspaceRoot, detail: launched.error } };
  }
  return { ok: true, value: { kind: 'started', workspaceRoot, targetDir, pid: launched.value } };
}

/** A nested root's pass; a root whose tag or profile locks cannot be read refuses, as one of its profiles would. */
async function passNested(
  root: string,
  members: ReadonlySet<string>,
  options: RetentionOptions,
  provider: LockProvider,
): Promise<Result<PassReport, RetentionError>> {
  const layout = await discoverLayout(root);
  if (layout.ok) return pass(root, layout.value.profiles, members, options, provider, true);
  if (layout.error.kind !== 'target-not-cargo') return layout;
  return {
    ok: true,
    value: { outcome: { kind: 'refused', profile: root, reason: layout.error.detail }, nestedRoots: [] },
  };
}

/**
 * The target directory's pass, then the pass of each Cargo root it found nested, and of theirs, one
 * after another: each root holds only its own profiles' Cargo locks, so a busy nested root waits on
 * no other and holds none up. A target directory pass that is busy or refused found no nested roots.
 */
async function passRoots(
  targetDir: string,
  profiles: readonly string[],
  members: ReadonlySet<string>,
  options: RetentionOptions,
  provider: LockProvider,
): Promise<Result<{ readonly outcome: PassOutcome; readonly nestedRoots: readonly NestedRoot[] }, RetentionError>> {
  const own = await pass(targetDir, profiles, members, options, provider, false);
  if (!own.ok) return own;
  const { outcome } = own.value;
  const nestedRoots: NestedRoot[] = [];
  if (outcome.kind === 'planned' || outcome.kind === 'reclaimed') {
    const pending = [...own.value.nestedRoots];
    for (let root = pending.pop(); root !== undefined; root = pending.pop()) {
      const passed = await passNested(root, members, options, provider);
      if (!passed.ok) return passed;
      nestedRoots.push({ root, outcome: passed.value.outcome });
      for (const found of passed.value.nestedRoots) pending.push(found);
    }
  }
  nestedRoots.sort((a, b) => (a.root < b.root ? -1 : a.root > b.root ? 1 : 0));
  return { ok: true, value: { outcome, nestedRoots } };
}

interface PassReport {
  readonly outcome: PassOutcome;
  /** The roots nested in this one, proven by its depth-two profiles' fingerprints and passed after it. */
  readonly nestedRoots: readonly string[];
}
/** One Cargo target root's pass: the target directory's own, or (`nested`) a root found nested inside it. */
async function pass(
  targetDir: string,
  profiles: readonly string[],
  members: ReadonlySet<string>,
  options: RetentionOptions,
  provider: LockProvider,
  nested: boolean,
): Promise<Result<PassReport, RetentionError>> {
  const nestedRoots = new Set<string>();
  const complete = (outcome: PassOutcome): Result<PassReport, RetentionError> => ({
    ok: true,
    value: { outcome, nestedRoots: [...nestedRoots].sort() },
  });
  const ownedProfiles: string[] = [];
  const containers = new Map<string, string>();
  const locks = await profileLocks(profiles);
  if (!locks.ok) return complete({ kind: 'refused', ...locks.error });
  const lockStarted = performance.now();
  const attempt = await provider.tryHold(locks.value, 'existing');
  performance.measure('cargoRetention:locks', { start: lockStarted });
  if (attempt.kind === 'busy') return complete({ kind: 'busy', lock: attempt.lock });
  if (attempt.kind === 'unavailable') return complete(lockRefusal(targetDir, "Cargo's locks", attempt.reason));
  const cargo = attempt.hold;
  const metas: Meta[] = [];
  let stamped = 0;
  const anomalies: Retained[] = [];
  const incremental: IncrementalDir[] = [];
  let selection: Selection;
  // Deleted in place under the Cargo hold, when the volume was full or under pressure (deleteInPlace).
  const deletedInPlace: Reclaimable[] = [];
  const linkedInPlace = new Map<string, number>();
  let incrementalSelection: ReturnType<typeof selectIncremental> = { reclaim: [], kept: [] };
  try {
    const scanStarted = performance.now();
    for (const profile of profiles) {
      let scanned: Result<ProfileScan, string>;
      try {
        scanned = scanProfile(profile, targetDir);
      } catch (error) {
        scanned = { ok: false, error: `cannot read it: ${describeCause(error)}` };
      }
      if (!scanned.ok) return complete({ kind: 'refused', profile, reason: scanned.error });
      const root = scanned.value.root ?? targetDir;
      const container = dirname(profile);
      const previous = containers.get(container);
      if (previous !== undefined && previous !== root) {
        return complete({
          kind: 'refused',
          profile,
          reason: 'profiles in this directory disagree about their build root',
        });
      }
      containers.set(container, root);
      if (root !== targetDir) {
        nestedRoots.add(root);
        continue;
      }
      ownedProfiles.push(profile);
      for (const meta of scanned.value.metas) metas.push(meta);
      for (const anomaly of scanned.value.anomalies) anomalies.push(anomaly);
      stamped += scanned.value.stamped;
      for (const dir of scanned.value.incremental) incremental.push(dir);
    }
    performance.measure('cargoRetention:scan', { start: scanStarted });
    const selectionStarted = performance.now();
    // Cargo's own metadata makes the target directory the workspace's; a nested root is ours only by
    // holding a member's unit. Without one the selection has no roots, and would reclaim everything.
    selection =
      nested && metas.length > 0 && !metas.some((meta) => members.has(meta.pkg))
        ? { reclaim: [], kept: [{ path: targetDir, reason: 'foreign-root', detail: 'no unit of a workspace member' }] }
        : select(metas, members, options.now);
    performance.measure('cargoRetention:select', { start: selectionStarted });
    // A foreign root keeps everything, its incremental directories included.
    if (!selection.kept.some((entry) => entry.reason === 'foreign-root')) {
      const reclaimed = new Set(selection.reclaim);
      const keptUnits: Unit[] = [];
      for (const meta of metas) if (!reclaimed.has(meta)) for (const unit of meta.units) keptUnits.push(unit);
      incrementalSelection = selectIncremental(incremental, keptUnits, options.now);
    }
    if (options.apply) {
      for (const profile of ownedProfiles) {
        const victims: { path: string; reason: ReclaimReason }[] = [];
        for (const meta of selection.reclaim) {
          if (meta.profile === profile) victims.push({ path: meta.path, reason: 'superseded-generation' });
        }
        for (const dir of incrementalSelection.reclaim) {
          if (dir.profile === profile) victims.push({ path: dir.path, reason: 'superseded-incremental' });
        }
        if (victims.length === 0) continue;
        // A full volume, or one under pressure, deletes in place, under this hold: a build waits for the deletion,
        // as cowshed's image cleanup unlinks whole under pressure, but no write is needed to free the space.
        let inPlace = underPressure(profile);
        if (!inPlace) {
          const moved = await moveToTrash(profile, victims);
          if (!moved.ok) return { ok: false, error: moved.error };
          inPlace = moved.value === 'no-space';
        }
        if (inPlace) {
          for (const victim of victims) {
            try {
              const inodes = censusTree(victim.path);
              rmSync(victim.path, { recursive: true });
              const freed = accountInodes(inodes, linkedInPlace);
              deletedInPlace.push({
                path: victim.path,
                bytes: freed.bytes,
                linkedBytes: freed.linkedBytes,
                reason: victim.reason,
              });
            } catch (error) {
              return { ok: false, error: ioError('delete a superseded generation in place', victim.path, error) };
            }
          }
        }
      }
    }
  } finally {
    await cargo.release();
  }
  if (!options.apply) {
    const reclaim: Reclaimable[] = [];
    const measured: { path: string; reason: ReclaimReason }[] = [];
    for (const meta of selection.reclaim) measured.push({ path: meta.path, reason: 'superseded-generation' });
    for (const dir of incrementalSelection.reclaim) measured.push({ path: dir.path, reason: 'superseded-incremental' });
    for (const entry of measured) {
      try {
        reclaim.push({ path: entry.path, ...accountInodes(censusTree(entry.path)), reason: entry.reason });
      } catch (error) {
        return { ok: false, error: ioError('measure', entry.path, error) };
      }
    }
    const linkedBytes = reclaim.reduce((sum, entry) => sum + entry.linkedBytes, 0);
    return complete(
      outcome(
        'planned',
        reclaim,
        linkedBytes,
        [...selection.kept, ...incrementalSelection.kept, ...anomalies],
        recencyOf(metas, stamped),
      ),
    );
  }
  const linked = new Map<string, number>();
  const reclaim: Reclaimable[] = deletedInPlace.slice();
  const retained: Retained[] = [...selection.kept, ...incrementalSelection.kept, ...anomalies];
  for (const profile of ownedProfiles) {
    const purged = await purgeTrash(profile, linked);
    if (!purged.ok) return purged;
    for (const entry of purged.value.reclaimed) reclaim.push(entry);
    for (const entry of purged.value.retained) retained.push(entry);
  }
  let linkedBytes = 0;
  for (const blocks of linked.values()) linkedBytes += blocks;
  for (const blocks of linkedInPlace.values()) linkedBytes += blocks;
  return complete(outcome('reclaimed', reclaim, linkedBytes, retained, recencyOf(metas, stamped)));
}

/** A pass that could not even attempt a lock changed nothing: it is refused, naming why on one line. */
function lockRefusal(targetDir: string, lock: string, reason: string): PassOutcome {
  return {
    kind: 'refused',
    profile: targetDir,
    reason: `cannot attempt ${lock}: ${reason.replace(/\s+/g, ' ').trim()}`,
  };
}

/** What a root's units say of Cargo's recording of use. */
function recencyOf(metas: readonly Meta[], stamped: number): Recency {
  if (metas.length === 0) return { kind: 'no-units' };
  return stamped > 0 ? { kind: 'use-stamped' } : { kind: 'recency-unknown', reason: 'mtime-on-use off' };
}

/** `linkedBytes`: planned, the candidates' bytes linked outside them; reclaimed, the inodes still linked after the pass. */
function outcome(
  kind: 'planned' | 'reclaimed',
  reclaim: readonly Reclaimable[],
  linkedBytes: number,
  retained: readonly Retained[],
  recency: Recency,
): PassOutcome {
  return {
    kind,
    reclaim,
    reclaimedBytes: reclaim.reduce((sum, entry) => sum + entry.bytes, 0),
    linkedBytes,
    retained,
    recency,
  };
}

// ---- Reporting ----

function gib(bytes: number): string {
  return `${(bytes / 2 ** 30).toFixed(2)} GiB`;
}

/** Empty when Cargo's stamping of use is evident, or there is nothing to judge it by. */
function describeRecency(recency: Recency): string {
  switch (recency.kind) {
    case 'use-stamped':
    case 'no-units':
      return '';
    case 'recency-unknown':
      return `; recency unknown: ${recency.reason}, so a unit's last use is its last compile`;
  }
}

function describeOutcome(subject: string, outcome: RetentionOutcome): string {
  switch (outcome.kind) {
    case 'planned':
    case 'reclaimed': {
      const verb = outcome.kind === 'planned' ? 'would reclaim' : 'reclaimed';
      return (
        `${subject}: ${verb} ${gib(outcome.reclaimedBytes)} in ${outcome.reclaim.length} superseded unit generations ` +
        `(${gib(outcome.linkedBytes)} more stays linked elsewhere); ${outcome.retained.length} retained${describeRecency(
          outcome.recency,
        )}`
      );
    }
    case 'not-due':
      return `${subject}: automatic maintenance not due until ${new Date(outcome.nextDueAt).toISOString()}; no scan or cleanup ran`;
    case 'busy':
      return `${subject}: skipped, ${outcome.lock} is held`;
    case 'refused':
      return `${subject}: refused, ${outcome.profile}: ${outcome.reason}; nothing was changed`;
    case 'failed':
      return `${subject}: failed: ${outcome.reason}`;
  }
}

/** One line: the target directory's outcome, then each nested root's. */
export function describeRetention(report: RetentionReport): string {
  return [
    describeOutcome(`Cargo retention ${report.targetDir}`, report.outcome),
    ...report.nestedRoots.map((nested) => describeOutcome(`nested ${nested.root}`, nested.outcome)),
  ].join('; ');
}

/** One line: the gate's own report, or the pass it started and where that pass records its outcome. */
export function describeRetentionStart(start: RetentionStart): string {
  switch (start.kind) {
    case 'answered':
      return describeRetention(start.report);
    case 'started':
      return (
        `Cargo retention ${start.targetDir}: due; its pass runs detached in pid ${start.pid}, ` +
        `which records its outcome in ${join(start.targetDir, RETENTION_RECEIPT)}`
      );
  }
}

export function describeRetentionError(error: RetentionError): string {
  switch (error.kind) {
    case 'cargo-metadata':
      return `cargo metadata in ${error.cwd} failed: ${error.detail}`;
    case 'target-not-cargo':
      return `${error.targetDir} is not a Cargo target directory: ${error.detail}`;
    case 'io':
      return `cannot ${error.operation} ${error.path}: ${error.detail}`;
  }
}
