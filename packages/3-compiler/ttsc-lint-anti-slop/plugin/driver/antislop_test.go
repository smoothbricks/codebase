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
