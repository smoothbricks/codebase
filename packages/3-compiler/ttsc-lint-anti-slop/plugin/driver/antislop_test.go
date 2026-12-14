package antislop

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/samchon/ttsc/packages/ttsc/driver"
)

const ambientTestEnvDts = `
declare const process: { env: Record<string, string | undefined> };
declare const Bun: {
  env: Record<string, string | undefined>;
  sleep(ms: number): Promise<void>;
};
declare function setTimeout(cb: () => void, ms?: number): number;
declare function setInterval(cb: () => void, ms?: number): number;
declare function expect(actual: unknown): {
  toBe(expected: unknown): void;
  toBeLessThan(expected: number): void;
  toBeLessThanOrEqual(expected: number): void;
};
declare namespace typia {
  function is<T>(input: unknown): input is T;
  function createIs<T>(): (input: unknown) => input is T;
  function assert<T>(input: unknown): T;
  function validate<T>(input: unknown): { success: boolean };
  namespace json {
    function assertParse<T>(input: string): T;
  }
}
declare function jsonStsCreateIsParse<T>(): (input: string) => T | null;
declare class TextEncoder {
  encode(input?: string): Uint8Array;
}
declare const Buffer: {
  byteLength(string: string | Uint8Array, encoding?: string): number;
};
`

func analyzeFixture(t *testing.T, files map[string]string) []Finding {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "package.json"), []byte(`{"name":"fixture-pkg"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "ambient.d.ts"), []byte(ambientTestEnvDts), 0o644); err != nil {
		t.Fatal(err)
	}

	var tsFiles []string
	tsFiles = append(tsFiles, "ambient.d.ts")
	for rel, content := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(rel, ".ts") || strings.HasSuffix(rel, ".tsx") || strings.HasSuffix(rel, ".mts") {
			tsFiles = append(tsFiles, rel)
		}
	}

	var quoted []string
	for _, f := range tsFiles {
		quoted = append(quoted, `"`+f+`"`)
	}
	tsconfig := `{"compilerOptions":{"target":"ES2022","module":"ESNext","moduleResolution":"Bundler","strict":true,"noEmit":true},"files":[` + strings.Join(quoted, ",") + `]}`
	if err := os.WriteFile(filepath.Join(root, "tsconfig.json"), []byte(tsconfig), 0o644); err != nil {
		t.Fatal(err)
	}

	prog, diags, err := driver.LoadProgram(root, "tsconfig.json", driver.LoadProgramOptions{})
	if err != nil {
		t.Fatalf("LoadProgram failed: %v (diags=%v)", err, diags)
	}
	defer prog.Close()

	// Verify both ApplyProgram and CheckProgram parity via read-only Check().
	findings := AnalyzeProgram(prog, root)
	return findings
}

func hasRule(findings []Finding, rule string) bool {
	for _, f := range findings {
		if f.Rule == rule {
			return true
		}
	}
	return false
}

func hasRuleWithSubstr(findings []Finding, rule, substr string) bool {
	for _, f := range findings {
		if f.Rule == rule && strings.Contains(f.Message, substr) {
			return true
		}
	}
	return false
}

func countRule(findings []Finding, rule string) int {
	n := 0
	for _, f := range findings {
		if f.Rule == rule {
			n++
		}
	}
	return n
}

func TestValidateEntryConfig(t *testing.T) {
	if err := validateEntryConfig(map[string]any{"transform": PluginName, "enabled": true}); err != nil {
		t.Fatalf("reserved keys rejected: %v", err)
	}
	err := validateEntryConfig(map[string]any{"transform": PluginName, "zeta": 1, "alpha": 2})
	want := `AS0001 @smoothbricks/ttsc-lint-anti-slop unsupported configuration option "alpha"`
	if err == nil || err.Error() != want {
		t.Fatalf("got %v, want %q", err, want)
	}
}

func TestCoreTypedAstLinterRules(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/bad.ts": `
export function coreViolations(x: any, maybe: string | null, unionVal: string | number) {
  debugger;
  var legacy = 1;
  eval("1 + 1");
  const a = isNaN(legacy);
  const b = isFinite(legacy);
  const c = parseInt("10", 10);
  const d = parseFloat("1.5");
  const bang = maybe!;
  const angle = <number>unionVal;
  const objAs = { k: 1 } as { k: number };
  const unsafeNarrow = unionVal as number;
  try {
    return a || b || c || d || bang || angle || objAs || unsafeNarrow;
  } catch (err) {
  }
}
`,
		"src/good.ts": `
export interface Point { readonly x: number; readonly y: number; }
export function clean(maybe: string | null): number {
  const n = Number.parseInt("10", 10);
  const f = Number.parseFloat("1.5");
  if (Number.isNaN(n) || !Number.isFinite(f)) return 0;
  const pt = { x: n, y: f } satisfies Point;
  const upcast: string | number = n as string | number;
  const lit = { ok: true } as const;
  try {
    return maybe !== null && lit.ok && upcast !== "" ? pt.x : 0;
  } catch {
    // intentional fallback documented
    return 0;
  }
}
`,
	})

	for _, rule := range []string{
		RuleNoExplicitAny,
		RuleNoDebugger,
		RuleNoVar,
		RuleNoEval,
		RuleNoRestrictedGlobals,
		RuleNoNonNullAssertion,
		RuleConsistentTypeAsserts,
		RuleNoUnsafeTypeAssertion,
		RuleNoEmptyCatch,
	} {
		if !hasRule(findings, rule) {
			t.Errorf("expected rule %s in src/bad.ts, got findings: %v", rule, findings)
		}
	}
	if got := countRule(findings, RuleNoRestrictedGlobals); got != 4 {
		t.Errorf("expected 4 NO-RESTRICTED-GLOBALS findings, got %d (%v)", got, findings)
	}
	for _, f := range findings {
		if f.File == "src/good.ts" {
			t.Errorf("unexpected finding in src/good.ts: %s", f)
		}
	}
}

func TestNoTimerTestWaits(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/wait.test.ts": `
export async function testWaits() {
  setTimeout(() => {}, 10);
  await Bun.sleep(5);
  const elapsed = 3;
  expect(elapsed).toBeLessThan(100);
}
`,
		"src/runtime.ts": `
export async function runtimeTimer() {
  setTimeout(() => {}, 10);
  await Bun.sleep(5);
}
`,
	})
	if got := countRule(findings, RuleNoTimerTestWaits); got != 3 {
		t.Fatalf("expected 3 NO-TIMER-TEST-WAITS in wait.test.ts, got %d: %v", got, findings)
	}
	for _, f := range findings {
		if f.File == "src/runtime.ts" && f.Rule == RuleNoTimerTestWaits {
			t.Fatalf("NO-TIMER-TEST-WAITS must not fire on non-test file: %s", f)
		}
	}
}

func TestRule101CrossFileTypeAliasAndGenericWrapperChasing(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/types.ts": `
export type OpenDict = Record<string, unknown>;
export type Wrapped<T> = { readonly payload: T };
export type OpenMapAlias = Map<string, unknown>;
export type ClosedUser = { readonly id: number; readonly name: string };
`,
		"src/consumer.ts": `
import type { OpenDict, Wrapped, OpenMapAlias, ClosedUser } from "./types";

export function badAlias(d: OpenDict): number { return Object.keys(d).length; }
export function badGeneric(w: Wrapped<OpenDict>): number { return Object.keys(w.payload).length; }
export function badUnion(u: ClosedUser | OpenDict): boolean { return u !== null; }
export function badMap(m: OpenMapAlias): number { return m.size; }
export interface BadIndex { [k: string]: unknown; }

export function goodBoundary(raw: unknown): boolean { return raw !== null; }
export function goodClosed(u: ClosedUser): number { return u.id; }
`,
		"src/consumer.test.ts": `
import type { OpenDict } from "./types";
export function testUsesOpenBag(bag: OpenDict): number { return Object.keys(bag).length; }
`,
	})

	if !hasRule(findings, RuleNoAnyOrUnknownBag) {
		t.Fatalf("expected NO-ANY-OR-UNKNOWN-BAG findings, got none")
	}
	// Verify cross-file alias caught in consumer.ts AND consumer.test.ts
	consumerHits := 0
	testHits := 0
	for _, f := range findings {
		if f.Rule == RuleNoAnyOrUnknownBag {
			switch f.File {
			case "src/consumer.ts":
				consumerHits++
			case "src/consumer.test.ts":
				testHits++
			}
		}
		if f.File == "src/consumer.ts" && strings.Contains(f.Message, "goodBoundary") {
			t.Errorf("bare unknown boundary parameter should not trigger 101: %s", f)
		}
	}
	if consumerHits < 5 {
		t.Errorf("expected >= 5 NO-ANY-OR-UNKNOWN-BAG hits in src/consumer.ts (alias, generic wrapper, union, map, index sig), got %d: %v", consumerHits, findings)
	}
	if testHits < 1 {
		t.Errorf("expected NO-ANY-OR-UNKNOWN-BAG to also fire in *.test.ts, got 0: %v", findings)
	}
}

func TestRule102TypiaOnOpenBag(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/schemas.ts": `
export type HiddenBag = { readonly meta: Record<string, unknown> };
export interface ClosedSchema { readonly id: string; readonly count: number; }
`,
		"src/validate.ts": `
import type { HiddenBag, ClosedSchema } from "./schemas";

export function checkAll(raw: unknown, jsonText: string) {
  const a = typia.is<HiddenBag>(raw);
  const b = typia.createIs<unknown>()(raw);
  const c = typia.json.assertParse<Record<string, unknown>>(jsonText);
  const d = jsonStsCreateIsParse<HiddenBag>()(jsonText);
  const good1 = typia.is<ClosedSchema>(raw);
  const good2 = jsonStsCreateIsParse<ClosedSchema>()(jsonText);
  return { a, b, c, d, good1, good2 };
}
`,
	})
	if got := countRule(findings, RuleNoTypiaOnOpenBag); got != 4 {
		t.Fatalf("expected exactly 4 NO-TYPIA-ON-OPEN-BAG findings, got %d: %v", got, findings)
	}
}

func TestRule103TypeLaunderingFlowAndMultiStatementSSA(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/launder.ts": `
export interface Target { readonly id: number; }
export interface Concrete { readonly name: string; }

export function doubleCast(c: Concrete): Target {
  return c as unknown as Target;
}

export function jsonParseCast(raw: string): Target {
  return JSON.parse(raw) as Target;
}

export function multiHopWidenedFlow(concrete: Concrete): Target {
  const u: unknown = concrete;
  const v = u;
  const w = v;
  return w as Target;
}

export function openBagFlow(bag: Record<string, unknown>): Target {
  const val = bag["target"];
  const alias = val;
  return alias as Target;
}

export function cleanPass(t: Target): Target {
  return t;
}
`,
	})
	if !hasRuleWithSubstr(findings, RuleTypeLaunderingFlow, "double assertion") {
		t.Errorf("expected double assertion TYPE-LAUNDERING-FLOW, got: %v", findings)
	}
	if !hasRuleWithSubstr(findings, RuleTypeLaunderingFlow, "JSON.parse") {
		t.Errorf("expected JSON.parse TYPE-LAUNDERING-FLOW, got: %v", findings)
	}
	if !hasRuleWithSubstr(findings, RuleTypeLaunderingFlow, "widened-flow") {
		t.Errorf("expected multi-hop SSA widened-flow TYPE-LAUNDERING-FLOW, got: %v", findings)
	}
	if !hasRuleWithSubstr(findings, RuleTypeLaunderingFlow, "open-bag-flow") {
		t.Errorf("expected open-bag-flow TYPE-LAUNDERING-FLOW, got: %v", findings)
	}
}

func TestRule104KnownValueWidening(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/widen.ts": `
export interface User { readonly id: number; }
function acceptUnknown(x: unknown): boolean { return x !== null; }
function acceptClosed(u: User): number { return u.id; }

/** @establish */
function mintBoundary(raw: unknown): boolean { return raw !== null; }

export function caller(user: User, raw: unknown) {
  acceptUnknown(user);
  acceptUnknown(user as unknown);
  // Allowed: passing unknown to unknown, concrete to closed, concrete to typia/establish
  acceptUnknown(raw);
  acceptClosed(user);
  mintBoundary(user);
  typia.is<User>(user);
}
`,
	})
	if got := countRule(findings, RuleNoKnownValueWidening); got != 2 {
		t.Fatalf("expected 2 NO-KNOWN-VALUE-WIDENING findings (param widening + as unknown arg), got %d: %v", got, findings)
	}
}

func TestRule105HandrolledTypeguardAndEstablishMint(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/guards.ts": `
export interface Foo { readonly x: number; }

export function isFoo(v: unknown): v is Foo {
  return typeof v === "object" && v !== null;
}

export function isRecord(v: unknown): boolean {
  return v !== null;
}

export function caller(v: unknown): boolean {
  return isRecord(v);
}

/** @establish mint for Foo */
export function establishFoo(v: unknown): v is Foo {
  return typeof v === "object" && v !== null;
}

export function envCheck(): boolean {
  return typeof process === "object" && process !== null;
}
`,
	})
	// Expected in non-establish code:
	// 1. `v is Foo` in isFoo
	// 2. `typeof v === "object" && v !== null` in isFoo
	// 3. `function isRecord` declaration
	// 4. `isRecord(v)` call
	// Zero findings inside `establishFoo` and `envCheck`!
	if got := countRule(findings, RuleNoHandrolledTypeguard); got != 4 {
		t.Fatalf("expected 4 NO-HANDROLLED-TYPEGUARD findings, got %d: %v", got, findings)
	}
}

func TestRule106HtsUnbrandedBoundary(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/brands.ts": `
declare const brandSym: unique symbol;
export type NetworkPort = number & { readonly [brandSym]: "NetworkPort" };
export type SafePath = string & { readonly __brand: "SafePath" };
export type RawPathAlias = string;
`,
		"src/api.ts": `
import type { NetworkPort, SafePath, RawPathAlias } from "./brands";

export function badEndpoint(
  port: number,
  durationMs: number,
  byteCount: number,
  jwtToken: string,
  blake3Hex: string,
  sha256Hex: string,
  configPath: RawPathAlias,
  blobDigest: Uint8Array,
  targetUrl: string,
): void {
  void [port, durationMs, byteCount, jwtToken, blake3Hex, sha256Hex, configPath, blobDigest, targetUrl];
}

export interface BadConfig {
  readonly port: number;
  readonly rootPath: string;
}

export function goodEndpoint(port: NetworkPort, configPath: SafePath, label: string): void {
  void [port, configPath, label];
}
`,
	})
	// 9 bad params in badEndpoint + 2 bad fields in BadConfig = 11 findings; 0 in goodEndpoint!
	if got := countRule(findings, RuleHtsUnbrandedBoundary); got != 11 {
		t.Fatalf("expected 11 HTS-UNBRANDED-BOUNDARY findings, got %d: %v", got, findings)
	}
}

func TestRule107ManualTagDispatch(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/dispatch.ts": `
export type Ev =
  | { readonly _tag: "A"; readonly a: number }
  | { readonly _tag: "B"; readonly b: number }
  | { readonly _tag: "C"; readonly c: number };

export function badDispatch(ev: Ev): number {
  if (ev._tag === "A") {
    return ev.a;
  } else if (ev._tag === "B") {
    return ev.b;
  } else if (ev._tag === "C") {
    return ev.c;
  }
  return 0;
}

export function goodTwoBranches(ev: Ev): number {
  if (ev._tag === "A") {
    return ev.a;
  } else if (ev._tag === "B") {
    return ev.b;
  }
  return 0;
}

export function goodSwitch(ev: Ev): number {
  switch (ev._tag) {
    case "A": return ev.a;
    case "B": return ev.b;
    case "C": return ev.c;
  }
}
`,
	})
	if got := countRule(findings, RuleNoManualTagDispatch); got != 1 {
		t.Fatalf("expected 1 NO-MANUAL-TAG-DISPATCH finding, got %d: %v", got, findings)
	}
}

func TestStratumVIIEnvRules701_702_703AndInvariantPolicy(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		// Top-level module-scope read does NOT trigger 701 (owned by bun/no-env-at-module-scope),
		// but function-body read outside config.ts/cli.ts/env.ts/main.ts DOES trigger 701!
		"src/service.ts": `
export const TOP_LEVEL = process.env.SERVICE_MODE;
export function readInService(): string | undefined {
  return process.env.SERVICE_TIMEOUT;
}
export function readWithInvariant(): string | undefined {
  // invariant: documented bootstrap exception for diagnostic dump
  return Bun.env.DIAG_TRACE_ID;
}
`,
		// Pure/core layer rejects function-body env reads even inside config.ts!
		"packages/3-compiler/core/src/config.ts": `
export function readInPureCore(): string | undefined {
  return process.env.COMPILER_MODE;
}
`,
		// Allowed config boundary with 702 escape-hatch env vars (even with // invariant: — MUST NOT suppress!)
		// plus 4 distinct non-secret env vars for 703 (secrets excluded).
		"src/config.ts": `
export function loadConfig() {
  // invariant: attempt to waive binary override must be ignored for 702
  const oxlint = process.env.SMOO_OXLINT;
  // invariant: attempt to waive _BIN override must be ignored for 702
  const customBin = process.env.RUSTC_BIN;
  const skipFlag = Bun.env.SKIP_CHECKS;
  const legacy = process.env.USE_LEGACY_PARSER;
  const secret1 = process.env.STRIPE_API_KEY;
  const secret2 = process.env.JWT_SECRET;
  const host = process.env.APP_HOST;
  const port = process.env.APP_PORT;
  const level = process.env.APP_LOG_LEVEL;
  const region = process.env.APP_REGION;
  return { oxlint, customBin, skipFlag, legacy, secret1, secret2, host, port, level, region };
}
`,
	})

	// 701: service.ts readInService (1) + packages/3-compiler/core/src/config.ts readInPureCore (1) = 2
	// (TOP_LEVEL is module-scope, readWithInvariant is suppressed by // invariant:, src/config.ts is allowed boundary)
	if got := countRule(findings, RuleSlopEnvOutsideBoundary); got != 2 {
		t.Errorf("expected 2 SLOP-ENV-READ-OUTSIDE-CONFIG-BOUNDARY findings, got %d: %v", got, findings)
	}

	// 702: SMOO_OXLINT, RUSTC_BIN, SKIP_CHECKS, USE_LEGACY_PARSER = 4 (even with // invariant:!)
	if got := countRule(findings, RuleSlopUndeclaredEnvVar); got != 4 {
		t.Errorf("expected 4 SLOP-UNDECLARED-OR-ESCAPE-ENV-VAR findings (unsuppressible), got %d: %v", got, findings)
	}

	// 703: package reads >= 4 distinct non-secret env vars -> fires!
	if !hasRule(findings, RuleSlopEnvSprawl) {
		t.Errorf("expected SLOP-ENV-SPRAWL-PREFER-CONFIG-FILE finding for >= 4 non-secret env vars, got: %v", findings)
	}
	// Secrets must NOT appear in 703 sprawl list
	for _, f := range findings {
		if f.Rule == RuleSlopEnvSprawl && (strings.Contains(f.Message, "STRIPE_API_KEY") || strings.Contains(f.Message, "JWT_SECRET")) {
			t.Errorf("secret env var should be excluded from 703 sprawl: %s", f)
		}
	}
}

func TestInvariantWalkUpSuppressionAndReadOnlyCheckProgram(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/waived.ts": `
export function waivedExamples(x: string | number): number {
  // invariant: hot FFI boundary requires narrowing verified union discriminant
  const n = x as number;
  return n;
}
export function bareInvariantDoesNotSuppress(x: string | number): number {
  // invariant:
  const n = x as number;
  return n;
}
`,
	})
	if got := countRule(findings, RuleNoUnsafeTypeAssertion); got != 1 {
		t.Fatalf("expected 1 finding (bare `// invariant:` without reason must not suppress, reasoned one must suppress), got %d: %v", got, findings)
	}
}

func TestCheckProgramAndApplyProgramReadOnlyParity(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "package.json"), []byte(`{"name":"parity-pkg"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "ambient.d.ts"), []byte(ambientTestEnvDts), 0o644); err != nil {
		t.Fatal(err)
	}
	src := "export type RawBytes = Uint8Array;\nexport function hash(blobDigest: RawBytes): number { return blobDigest.byteLength; }\n"
	if err := os.WriteFile(filepath.Join(root, "main.ts"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	tsconfig := `{"compilerOptions":{"target":"ES2022","module":"ESNext","moduleResolution":"Bundler","strict":true,"noEmit":true},"files":["ambient.d.ts","main.ts"]}`
	if err := os.WriteFile(filepath.Join(root, "tsconfig.json"), []byte(tsconfig), 0o644); err != nil {
		t.Fatal(err)
	}

	prog, diags, err := driver.LoadProgram(root, "tsconfig.json", driver.LoadProgramOptions{})
	if err != nil || driver.CountErrors(diags) != 0 {
		t.Fatalf("LoadProgram failed: err=%v diags=%v", err, diags)
	}
	defer prog.Close()

	ctx := driver.PluginContext{
		Cwd:      root,
		Tsconfig: "tsconfig.json",
		Program:  prog,
		Entry: driver.PluginEntry{
			Name:   PluginName,
			Stage:  "transform",
			Config: map[string]any{"transform": PluginName + "/ttsc-plugin"},
		},
	}
	var p plugin
	checkErr := p.CheckProgram(prog, ctx)
	applyErr := p.ApplyProgram(prog, ctx)
	if checkErr == nil || applyErr == nil {
		t.Fatalf("expected both CheckProgram and ApplyProgram to report HTS-UNBRANDED-BOUNDARY for Uint8Array alias, got check=%v apply=%v", checkErr, applyErr)
	}
	if checkErr.Error() != applyErr.Error() {
		t.Fatalf("CheckProgram and ApplyProgram diverged:\ncheck=%s\napply=%s", checkErr, applyErr)
	}
	if !strings.Contains(checkErr.Error(), RuleHtsUnbrandedBoundary) {
		t.Fatalf("expected %s in error, got: %s", RuleHtsUnbrandedBoundary, checkErr)
	}
	lintDiags := Diagnostics(prog, root)
	if len(lintDiags) != 1 || lintDiags[0].Code != CodeHtsUnbrandedBoundary || !lintDiags[0].IsError() {
		t.Fatalf("unexpected driver diagnostics: %+v", lintDiags)
	}
}

const aspectBrandModule = `
declare const ASPECT_BRAND: unique symbol;

export interface AspectMarker<Tags extends string> {
  readonly [ASPECT_BRAND]: { readonly [K in Tags]: true };
}

export type Aspect<T, Tags extends string> = T & AspectMarker<Tags>;
export type WithAspect<T, Tag extends string> = T & AspectMarker<Tag>;

export type Ascii = 'Ascii';
export type Utf8 = 'Utf8';
export type HexLower = 'HexLower';
export type NoAsciiUpper = 'NoAsciiUpper';
export type NonEmpty = 'NonEmpty';
export type Pow2Length = 'Pow2Length';
export type NonZero = 'NonZero';
export type CompactJws = 'CompactJws';
export type ValidSemVer = 'ValidSemVer';
export type SortOrder = 'asc' | 'desc';
export type Sorted<Order extends SortOrder = 'asc', Key extends string = 'self'> = ` + "`Sorted(${Order},${Key})`" + `;
export type StrictlySorted<Order extends SortOrder = 'asc', Key extends string = 'self'> = ` + "`StrictlySorted(${Order},${Key})`" + `;
export type BoundedInt<Min extends number, Max extends number> = ` + "`BoundedInt(${Min},${Max})`" + `;
export type ExactByteLength<N extends number> = ` + "`ExactByteLength(${N})`" + `;

export type JwtToken = Aspect<string, Ascii | Utf8 | NonEmpty | CompactJws>;
export type SemVer = Aspect<string, Ascii | Utf8 | NonEmpty | ValidSemVer>;
export type NetworkPort = Aspect<number, BoundedInt<1, 65535> | NonZero>;
export type Digest32Bytes = Aspect<Uint8Array, ExactByteLength<32> | NonEmpty>;
export type CheckFree<T> = T;
export type Steady<T> = T;
`

func TestRule801ProAspectParseDontValidate(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/aspects.ts": aspectBrandModule,
		"src/validators_bad.ts": `
const HEX64_RE = /^[0-9a-f]{64}$/;

export function isDigest32(buf: Uint8Array): boolean {
  return buf.length === 32;
}

export function ensureDigest32(buf: Uint8Array): Uint8Array {
  if (buf.byteLength !== 32) {
    throw new Error("expected 32 bytes");
  }
  return buf;
}

export function isHex64Inline(s: string): boolean {
  return /^[0-9a-fA-F]{64}$/.test(s);
}

export function ensureHex64Const(s: string): string {
  if (!HEX64_RE.test(s)) {
    throw new Error("bad hex64");
  }
  return s;
}

export function isValidPort(port: number): boolean {
  return Number.isInteger(port) && port >= 1 && port <= 65535;
}

export function parseRawPort(raw: string): number {
  const port = Number(raw);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error("bad port");
  }
  return port;
}

export function isPow2(n: number): boolean {
  return n > 0 && (n & (n - 1)) === 0;
}

export function isNonEmptyStr(s: string): boolean {
  return s.length > 0;
}

export function requireNonEmpty(s: string): string {
  if (s.trim().length === 0) {
    throw new Error("empty");
  }
  return s;
}

export function isAsciiText(s: string): boolean {
  for (let i = 0; i < s.length; i++) {
    if (s.charCodeAt(i) >= 0x80) return false;
  }
  return true;
}

export function isAsciiRegex(s: string): boolean {
  return /^[\x00-\x7f]*$/.test(s);
}

export const isAsciiBytesRaw = (b: Uint8Array): boolean => {
  for (let i = 0; i < b.length; i++) {
    if ((b[i] & 0x80) !== 0) return false;
  }
  return true;
};
`,
		"src/validators_good.ts": `
import type { Aspect, Ascii, NetworkPort, Pow2Length } from "./aspects";

/** @establish NetworkPort */
export function isNetworkPort(port: number): port is NetworkPort {
  return Number.isInteger(port) && port >= 1 && port <= 65535;
}

export function parsePortSafe(raw: number): NetworkPort | null {
  if (!isNetworkPort(raw)) return null;
  return raw;
}

export function parsePortResult(raw: number): { readonly ok: true; readonly value: NetworkPort } | { readonly ok: false; readonly error: string } {
  if (!isNetworkPort(raw)) return { ok: false, error: "bad port" };
  return { ok: true, value: raw };
}

/** @establish Ascii */
export function isAsciiMint(s: string): s is Aspect<string, Ascii> {
  for (let i = 0; i < s.length; i++) {
    if (s.charCodeAt(i) >= 0x80) return false;
  }
  return true;
}

/** @establish Pow2Length */
export function isPow2Mint(n: number): n is Aspect<number, Pow2Length> {
  return n > 0 && (n & (n - 1)) === 0;
}

// Closed union narrowing must NOT trigger 801 or 105!
export function isClosedUnionString(x: string | number): boolean {
  return typeof x === "string";
}

// Normal business logic with empty early-return must NOT trigger 801.
export function sumAll(xs: readonly number[]): number {
  if (xs.length === 0) return 0;
  let total = 0;
  for (let i = 0; i < xs.length; i++) {
    total += xs[i];
  }
  return total;
}

// Inline callback predicates must NOT trigger 801.
export function filterNonEmpty(items: readonly string[]): readonly string[] {
  return items.filter((s) => s.length > 0);
}
`,
	})

	if got := countRule(findings, RuleProAspectParseDontValidate); got != 12 {
		t.Fatalf("expected 12 PRO-ASPECT-PARSE-DONT-VALIDATE findings in validators_bad.ts, got %d: %v", got, findings)
	}
	for _, f := range findings {
		if f.File == "src/validators_good.ts" {
			t.Errorf("unexpected finding in src/validators_good.ts: %s", f)
		}
		if f.Rule == RuleProAspectParseDontValidate && f.Code != CodeProAspectParseDontValidate {
			t.Errorf("expected code %d, got %d", CodeProAspectParseDontValidate, f.Code)
		}
	}
}

func TestRule802ProAspectNoBrandStripping(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/aspects.ts": aspectBrandModule,
		"src/internal.ts": `
import type { Aspect, Ascii, Digest32Bytes, JwtToken, NetworkPort, Sorted } from "./aspects";

export function consumeString(s: string): number { return s.length; }
export function consumeNumber(n: number): number { return n + 1; }
export function consumeBytes(b: Uint8Array): number { return b.byteLength; }
export function consumeArray(xs: readonly number[]): number { return xs.length; }

export function preserveAscii(s: Aspect<string, Ascii>): number { return s.length; }
export function preservePort(p: NetworkPort): number { return p; }
export function genericPreserve<T extends string>(s: T): T { return s; }

export interface RawSocket {
  write(data: Uint8Array): void;
}
export function writeFile(path: string, data: string): void {
  void [path, data];
}

export function testCalls(
  jwt: JwtToken,
  port: NetworkPort,
  digest: Digest32Bytes,
  sorted: Aspect<readonly number[], Sorted<'asc'>>,
  plainStr: string,
  plainNum: number,
  socket: RawSocket,
): void {
  // Bad: strips [ASPECT_BRAND] into internal workspace functions taking bare primitives
  consumeString(jwt);
  consumeNumber(port);
  consumeBytes(digest);
  consumeArray(sorted);

  // Good: preserves brand, uses generic, uses raw I/O sink, or passes unbranded arg
  preserveAscii(jwt);
  preservePort(port);
  genericPreserve(jwt);
  socket.write(digest);
  writeFile("out.txt", jwt);
  consumeString(plainStr);
  consumeNumber(plainNum);
}
`,
	})

	if got := countRule(findings, RuleProAspectNoBrandStripping); got != 4 {
		t.Fatalf("expected 4 PRO-ASPECT-NO-BRAND-STRIPPING findings (string, number, Uint8Array, readonly T[]), got %d: %v", got, findings)
	}
	for _, f := range findings {
		if f.Rule == RuleProAspectNoBrandStripping && f.Code != CodeProAspectNoBrandStripping {
			t.Errorf("expected code %d, got %d", CodeProAspectNoBrandStripping, f.Code)
		}
	}
}

func TestRule803ProAspectSortedAlgorithmicBypass(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/aspects.ts": aspectBrandModule,
		"src/sorted.ts": `
import type { Aspect, Sorted, StrictlySorted } from "./aspects";

export function badSortedScans(
  sorted: Aspect<readonly number[], Sorted<'asc'>>,
  strict: Aspect<readonly number[], StrictlySorted<'asc'>>,
  raw: number[],
  target: number,
) {
  const a = sorted.find((x) => x === target);
  const b = sorted.findIndex((x) => x === target);
  const c = strict.includes(target);
  const d = strict.indexOf(target);
  const e = Math.min(...sorted);
  const f = Math.max(...strict);

  // Unbranded .sort() / .toSorted() scanned linearly
  const g = raw.slice().sort((x, y) => x - y).find((x) => x === target);
  const copied = raw.slice().sort((x, y) => x - y);
  const h = copied.includes(target);
  const k = Math.min(...copied);

  raw.sort((x, y) => x - y);
  const m = raw.indexOf(target);

  return { a, b, c, d, e, f, g, h, k, m };
}

export function goodScans(
  sorted: Aspect<readonly number[], Sorted<'asc'>>,
  unsorted: number[],
  target: number,
) {
  // Unsorted array linear scans are fine
  const a = unsorted.find((x) => x === target);
  const b = unsorted.includes(target);
  const c = Math.min(...unsorted);
  const d = Math.min(1, target);

  // O(1) boundary read and O(log n) binary search on Sorted array are fine
  const first = sorted[0];
  let lo = 0;
  let hi = sorted.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (sorted[mid] === target) return mid;
    if (sorted[mid] < target) lo = mid + 1;
    else hi = mid - 1;
  }
  return { a, b, c, d, first };
}
`,
	})

	if got := countRule(findings, RuleProAspectSortedAlgoBypass); got != 10 {
		t.Fatalf("expected 10 PRO-ASPECT-SORTED-ALGORITHMIC-BYPASS findings, got %d: %v", got, findings)
	}
	for _, f := range findings {
		if f.Rule == RuleProAspectSortedAlgoBypass && f.Code != CodeProAspectSortedAlgoBypass {
			t.Errorf("expected code %d, got %d", CodeProAspectSortedAlgoBypass, f.Code)
		}
	}
}

func TestRule804ProAspectAsciiUtf8Bypass(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/aspects.ts": aspectBrandModule,
		"src/ascii.ts": `
import type { Aspect, Ascii, HexLower, JwtToken, NoAsciiUpper, SemVer, Utf8 } from "./aspects";

export function badAsciiOps(
  ascii: Aspect<string, Ascii>,
  hexLower: Aspect<string, HexLower>,
  noUpper: Aspect<string, NoAsciiUpper>,
  jwt: JwtToken,
  ver: SemVer,
) {
  const enc = new TextEncoder();
  const b1 = new TextEncoder().encode(ascii);
  const b2 = enc.encode(jwt);
  const b3 = enc.encode(ver);
  const b4 = enc.encode(hexLower);

  const l1 = Buffer.byteLength(ascii);
  const l2 = Buffer.byteLength(jwt, "utf8");
  const l3 = Buffer.byteLength(ver);
  const l4 = Buffer.byteLength(hexLower);

  const eq1 = noUpper.toLowerCase() === "abc";
  const eq2 = hexLower.toLowerCase() === "deadbeef";
  const eq3 = ascii.toLowerCase() === "ok";
  const eq4 = jwt.toLowerCase() === "tok";
  const eq5 = ver.toLowerCase() === "1.0.0";

  return { b1, b2, b3, b4, l1, l2, l3, l4, eq1, eq2, eq3, eq4, eq5 };
}

export function goodUtf8AndPlainOps(
  plain: string,
  utf8Only: Aspect<string, Utf8>,
  hexLower: Aspect<string, HexLower>,
) {
  const enc = new TextEncoder();
  const b1 = enc.encode(plain);
  const b2 = enc.encode(utf8Only);
  const l1 = Buffer.byteLength(plain);
  const l2 = Buffer.byteLength(utf8Only);
  // Non-UTF8 hex decoding length is distinct from string.length
  const l3 = Buffer.byteLength(hexLower, "hex");
  const eq1 = plain.toLowerCase() === "abc";
  const eq2 = utf8Only.toLowerCase() === "abc";
  return { b1, b2, l1, l2, l3, eq1, eq2 };
}
`,
	})

	if got := countRule(findings, RuleProAspectAsciiUtf8Bypass); got != 13 {
		t.Fatalf("expected 13 PRO-ASPECT-ASCII-UTF8-BYPASS findings, got %d: %v", got, findings)
	}
	for _, f := range findings {
		if f.Rule == RuleProAspectAsciiUtf8Bypass && f.Code != CodeProAspectAsciiUtf8Bypass {
			t.Errorf("expected code %d, got %d", CodeProAspectAsciiUtf8Bypass, f.Code)
		}
	}
}

func TestRule805ProAspectNumericPow2NonZero(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/aspects.ts": aspectBrandModule,
		"src/numeric.ts": `
import type { Aspect, CheckFree, NetworkPort, NonEmpty, NonZero, Pow2Length } from "./aspects";

export function badInLoop(cap: number, b: number, buf: Uint8Array, n: number): number {
  let acc = 0;
  for (let i = 0; i < n; i++) {
    acc += i % cap;
    acc += i % buf.length;
    acc += (i / b) | 0;
    acc += Math.trunc(i / b);
  }
  return acc;
}

/** @steady */
export function badSteady(a: number, cap: number, b: number): number {
  return (a % cap) + ((a / b) | 0);
}

/** @checkfree */
export function badCheckfree(a: number, b: number): number {
  return Math.trunc(a / b);
}

export function badCheckFreeWrapper(a: number, cap: number): CheckFree<number> {
  return a % cap;
}

export function goodBrandedAndCold(
  capPow2: Aspect<number, Pow2Length>,
  bufPow2: Aspect<Uint8Array, Pow2Length>,
  nonZero: Aspect<number, NonZero>,
  port: NetworkPort,
  nonEmptyBuf: Aspect<Uint8Array, NonEmpty>,
  unbrandedCap: number,
  unbrandedDiv: number,
  n: number,
): number {
  let acc = 0;
  for (let i = 0; i < n; i++) {
    acc += i % capPow2;
    acc += i % bufPow2.length;
    acc += i % 16;
    acc += i % 10;
    acc += (i / nonZero) | 0;
    acc += (i / port) | 0;
    acc += Math.trunc(i / nonEmptyBuf.length);
    acc += Math.trunc(i / 4);
  }
  // Cold path outside loop / @steady / @checkfree is allowed
  const coldMod = n % unbrandedCap;
  const coldDiv = (n / unbrandedDiv) | 0;
  const coldTrunc = Math.trunc(n / unbrandedDiv);
  return acc + coldMod + coldDiv + coldTrunc;
}
`,
	})

	// badInLoop (4) + badSteady (2) + badCheckfree (1) + badCheckFreeWrapper (1) = 8 findings; 0 in goodBrandedAndCold!
	if got := countRule(findings, RuleProAspectNumericPow2NonZero); got != 8 {
		t.Fatalf("expected 8 PRO-ASPECT-NUMERIC-POW2-NONZERO findings, got %d: %v", got, findings)
	}
	for _, f := range findings {
		if f.Rule == RuleProAspectNumericPow2NonZero && f.Code != CodeProAspectNumericPow2NonZero {
			t.Errorf("expected code %d, got %d", CodeProAspectNumericPow2NonZero, f.Code)
		}
	}
}

func TestCheckerCleanlinessClosedUnionsAndNoIdSuffixGuessing(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/clean.ts": `
export interface Box { readonly value: number; }

// Closed union narrowing must NOT trigger NO-HANDROLLED-TYPEGUARD (105) or PRO-ASPECT-PARSE-DONT-VALIDATE (801).
export function narrowClosedUnion(x: string | Box | null): number {
  if (typeof x === "object" && x !== null) {
    return x.value;
  }
  if (typeof x === "string") {
    return x.length;
  }
  return 0;
}

// Generic *Id names must NOT trigger HTS-UNBRANDED-BOUNDARY (106).
export function lookupByIds(userId: string, sessionId: string, requestId: number): string {
  return userId + ":" + sessionId + ":" + String(requestId);
}
`,
	})

	if len(findings) != 0 {
		t.Fatalf("expected 0 findings for closed union narrowing and non-boundary *Id params, got %d: %v", len(findings), findings)
	}
}
