package antislop

import (
	"strings"
	"testing"
)

func TestParityInferredTypiaOpenBagHollowBrandsUnreadPromisesAndJoinInLoop(t *testing.T) {
	findings := analyzeFixture(t, map[string]string{
		"src/typia-json.d.ts": `
declare namespace typia {
  namespace json {
    function isParse<T>(input: string): T | null;
    function createIsParse<T>(): (input: string) => T | null;
  }
}
`,
		"src/evasions.ts": `
export interface ClosedUser { readonly id: string; readonly count: number; }
declare function jsonStsTypiaIsParse<T>(raw: string, check: (input: unknown) => input is T): T | null;
declare function customCreateIsParse<T>(guard: (input: unknown) => input is T): (raw: string) => T | null;
declare const isBagGuard: (input: unknown) => input is { readonly [k: string]: unknown };
declare const isClosedGuard: (input: unknown) => input is ClosedUser;

// 1. Inferred NO-TYPIA-ON-OPEN-BAG without explicit TypeArguments
export function parseInferred(raw: string, knownBag: { readonly meta: { readonly [k: string]: unknown } }) {
  const a = jsonStsTypiaIsParse(raw, isBagGuard);
  const b = customCreateIsParse(isBagGuard);
  const c = typia.is(knownBag);
  const okA = jsonStsTypiaIsParse(raw, isClosedGuard);
  const okB = typia.json.createIsParse<ClosedUser>()(raw);
  return { a, b, c, okA, okB };
}

// 2. Hollow brands & compound *File roles on exported boundaries
type HollowEmpty = string & {};
type HollowStrBrand = string & { readonly __brand: string };
type HollowNumBrand = number & { readonly __brand: number };
type HollowBoolBrand = string & { readonly _brand: boolean };
type HollowObjBrand = string & { readonly ASPECT_BRAND: object };
declare const uniqueTag: unique symbol;
type SolidPath = string & { readonly __brand: 'PosixAbsPath' };
type SolidRelPath = string & { readonly [uniqueTag]: 'RelPath' };
type SolidPort = number & { readonly __brand: 8080 };

export function copyArtifacts(
  sourceFile: HollowEmpty,
  targetFile: HollowStrBrand,
  walFile: HollowBoolBrand,
  lockFile: HollowObjBrand,
  port: HollowNumBrand,
  pidFile: string,
  tmpFile: string,
  absFile: SolidPath,
  relFile: SolidRelPath,
  goodPort: SolidPort,
): void {
  void [sourceFile, targetFile, walFile, lockFile, port, pidFile, tmpFile, absFile, relFile, goodPort];
}

// 3. NO-FLOATING-PROMISES on unread local PromiseLike VariableDeclaration
declare function saveCheckpointAsync(): Promise<void>;
export async function runPipeline(): Promise<void> {
  const unreadPromise = saveCheckpointAsync();
  const awaitedPromise = saveCheckpointAsync();
  await awaitedPromise;
  const shorthandPromise = saveCheckpointAsync();
  void { shorthandPromise };
  void saveCheckpointAsync();
}

// 4. QUAD-LINEAR-IN-LOOP on join-tainted string receivers
export function scanJoinedInLoop(items: readonly string[], needles: readonly string[], plainHeader: string): number {
  const joined = items.join(',');
  let hits = 0;
  for (const needle of needles) {
    if (joined.includes(needle)) hits++;
    if (items.join('|').indexOf(needle) >= 0) hits++;
    if (plainHeader.includes(needle)) hits++;
    const norm = plainHeader.split('\\').join('/');
    if (norm.indexOf('.') >= 0) hits++;
  }
  return hits;
}
`,
	})

	if got := countRule(findings, RuleNoTypiaOnOpenBag); got != 3 {
		t.Fatalf("expected 3 inferred NO-TYPIA-ON-OPEN-BAG findings, got %d: %v", got, findings)
	}
	if !hasRuleWithSubstr(findings, RuleNoTypiaOnOpenBag, "typia.json.createIsParse<ClosedType>()") {
		t.Errorf("expected NO-TYPIA-ON-OPEN-BAG hint to prescribe typia.json.createIsParse<ClosedType>(), got: %v", findings)
	}
	if got := countRule(findings, RuleUnbrandedBoundary); got != 7 {
		t.Fatalf("expected 7 UNBRANDED-BOUNDARY findings (5 hollow brands + pidFile + tmpFile), got %d: %v", got, findings)
	}
	if got := countRule(findings, RuleNoFloatingPromises); got != 1 {
		t.Fatalf("expected 1 NO-FLOATING-PROMISES finding on unreadPromise, got %d: %v", got, findings)
	}
	if got := countRule(findings, RuleQuadLinearInLoop); got != 2 {
		t.Fatalf("expected 2 QUAD-LINEAR-IN-LOOP findings on join-tainted scans (plainHeader exempt), got %d: %v", got, findings)
	}
	for _, f := range findings {
		if strings.Contains(f.Message, "invariant[") || strings.Contains(f.Message, "jsonStsCreateIsParse") {
			t.Errorf("diagnostic message leaked internal helper or waiver bait: %s", f.Message)
		}
	}
}
