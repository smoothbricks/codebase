package lmao

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/samchon/ttsc/packages/ttsc/driver"
)

const testTraceLintDecls = `
export interface SpanContext<T = Record<string, unknown>> {
  ok<V>(value: V): { readonly ok: true; readonly value: V };
  err(code: string, detail?: string): { readonly ok: false; readonly code: string };
  span(name: string, fn: (ctx: SpanContext<T>) => unknown): unknown;
}
export class NoOpTracer {
  trace<R>(fn: (ctx: SpanContext) => R): R { return null as unknown as R; }
}
export declare function createNoOpTracer(): NoOpTracer;
export declare const NOOP_TRACER: NoOpTracer;
export class TestTracer {
  readonly rootBuffers: readonly unknown[] = [];
  trace<R>(fn: (ctx: SpanContext) => R): R { return null as unknown as R; }
}
export declare function createTestTracer(): TestTracer;
export declare function extractFacts(tracer: TestTracer): readonly string[];
export declare function querySpan(tracer: TestTracer, op: string): readonly string[];
`

const testHarnessAmbient = `
declare function test(name: string, fn: () => unknown): void;
declare function it(name: string, fn: () => unknown): void;
declare function expect(value: unknown): {
  toBe(v: unknown): void;
  toThrow(re?: unknown): void;
  toThrowError(re?: unknown): void;
  readonly not: { toThrow(re?: unknown): void };
  readonly rejects: { toThrow(re?: unknown): Promise<void> };
};
`

func runTestTraceLintFixture(t *testing.T, relFileName string, body string) error {
	t.Helper()
	root := t.TempDir()
	inputPath := filepath.Join(root, relFileName)
	if err := os.MkdirAll(filepath.Dir(inputPath), 0o755); err != nil {
		t.Fatal(err)
	}
	declarationDir := filepath.Join(root, "node_modules", "@smoothbricks", "lmao")
	if err := os.MkdirAll(declarationDir, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		inputPath: testHarnessAmbient + "\n" + body,
		filepath.Join(root, "tsconfig.json"): `{
  "compilerOptions": {
    "target": "esnext",
    "module": "esnext",
    "moduleResolution": "node",
    "strict": true
  },
  "files": [` + `"` + filepath.ToSlash(relFileName) + `"` + `]
}`,
		filepath.Join(declarationDir, "index.d.ts"):   testTraceLintDecls,
		filepath.Join(declarationDir, "package.json"): `{"name":"@smoothbricks/lmao","types":"index.d.ts"}`,
	}
	for name, content := range files {
		if err := os.WriteFile(name, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	configPath := filepath.Join(root, "tsconfig.json")
	program, _, err := driver.LoadProgram(root, configPath, driver.LoadProgramOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = program.Close() })
	t.Setenv("NODE_ENV", "test")
	return CheckProgram(program, driver.PluginContext{
		Program:  program,
		Cwd:      root,
		Tsconfig: configPath,
		Entry:    driver.PluginEntry{},
	})
}

func TestLmaoTestNoOpTracerRejectedInTestFilesAndAllowedInBenchOrExempt(t *testing.T) {
	badBody := `
import { NoOpTracer, createNoOpTracer, NOOP_TRACER } from '@smoothbricks/lmao';
test('uses noop', () => {
  const a = new NoOpTracer();
  const b = createNoOpTracer();
  const c = NOOP_TRACER;
  expect(a).toBe(b);
  expect(c).toBe(a);
});
`
	err := runTestTraceLintFixture(t, "src/handler.test.ts", badBody)
	if err == nil {
		t.Fatalf("expected LMAO_TEST_NOOP_TRACER diagnostic, got nil")
	}
	if !strings.Contains(err.Error(), "LMAO_TEST_NOOP_TRACER") {
		t.Fatalf("expected LMAO_TEST_NOOP_TRACER, got: %v", err)
	}
	if strings.Count(err.Error(), "LMAO_TEST_NOOP_TRACER") != 3 {
		t.Fatalf("expected 3 LMAO_TEST_NOOP_TRACER diagnostics, got: %v", err)
	}

	// Benchmarks and NoOpTracer's own unit test are skipped.
	if err := runTestTraceLintFixture(t, "src/handler.bench.ts", badBody); err != nil {
		t.Fatalf("bench file should be exempt, got: %v", err)
	}
	if err := runTestTraceLintFixture(t, "src/__tests__/NoOpTracer.test.ts", badBody); err != nil {
		t.Fatalf("NoOpTracer.test.ts should be exempt, got: %v", err)
	}
	// Non-test production file is not checked by the test-trace pass.
	if err := runTestTraceLintFixture(t, "src/handler.ts", badBody); err != nil {
		t.Fatalf("non-test file should not trigger test-trace lint, got: %v", err)
	}
	// Explicit invariant discharge is honored.
	exemptBody := `
import { NoOpTracer } from '@smoothbricks/lmao';
test('benchmark baseline', () => {
  // invariant[LMAO_TEST_NOOP_TRACER]: API overhead baseline comparison
  const a = new NoOpTracer();
  expect(a).toBe(a);
});
`
	if err := runTestTraceLintFixture(t, "src/handler.test.ts", exemptBody); err != nil {
		t.Fatalf("explicit invariant discharge should pass, got: %v", err)
	}
}

func TestLmaoTestThrowOverSpanErrUsesCheckerTypeResolution(t *testing.T) {
	// Sync callback calling a SpanContext-taking function -> rejected.
	syncBad := `
import { TestTracer, extractFacts, type SpanContext } from '@smoothbricks/lmao';
declare function validateFrame(ctx: SpanContext, bytes: Uint8Array): void;
test('rejects invalid frame', () => {
  const tracer = new TestTracer();
  expect(() => tracer.trace((ctx) => validateFrame(ctx, new Uint8Array(0)))).toThrow(/bad/);
  expect(extractFacts(tracer)).toBe(0);
});
`
	err := runTestTraceLintFixture(t, "src/frame.test.ts", syncBad)
	if err == nil || !strings.Contains(err.Error(), "LMAO_TEST_THROW_OVER_SPAN_ERR") {
		t.Fatalf("expected LMAO_TEST_THROW_OVER_SPAN_ERR on sync toThrow, got: %v", err)
	}

	// Async rejects.toThrow calling a SpanContext-taking function -> rejected.
	asyncBad := `
import { TestTracer, querySpan, type SpanContext } from '@smoothbricks/lmao';
declare function submitOp(ctx: SpanContext, id: string): Promise<void>;
test('rejects async op', async () => {
  const tracer = new TestTracer();
  await expect(tracer.trace((ctx) => submitOp(ctx, 'x'))).rejects.toThrow('denied');
  expect(querySpan(tracer, 'submit')).toBe(0);
});
`
	err = runTestTraceLintFixture(t, "src/op.spec.ts", asyncBad)
	if err == nil || !strings.Contains(err.Error(), "LMAO_TEST_THROW_OVER_SPAN_ERR") {
		t.Fatalf("expected LMAO_TEST_THROW_OVER_SPAN_ERR on rejects.toThrow, got: %v", err)
	}

	// Pure helper NOT taking SpanContext -> allowed!
	pureOk := `
declare function parseStrict(raw: string): number;
test('pure parser throws on malformed', () => {
  expect(() => parseStrict('bad')).toThrow('malformed');
});
`
	if err := runTestTraceLintFixture(t, "src/pure.test.ts", pureOk); err != nil {
		t.Fatalf("non-SpanContext function should be allowed with toThrow, got: %v", err)
	}

	// Negated .not.toThrow() on SpanContext call -> allowed!
	notThrowOk := `
import { TestTracer, extractFacts, type SpanContext } from '@smoothbricks/lmao';
declare function runSafe(ctx: SpanContext): void;
test('does not throw', () => {
  const tracer = new TestTracer();
  expect(() => tracer.trace((ctx) => runSafe(ctx))).not.toThrow();
  expect(extractFacts(tracer)).toBe(0);
});
`
	if err := runTestTraceLintFixture(t, "src/safe.test.ts", notThrowOk); err != nil {
		t.Fatalf(".not.toThrow() should be allowed, got: %v", err)
	}
}

func TestLmaoTestUnobservedTracerFlagsUnreadTestTracerAndAllowsObserved(t *testing.T) {
	unobserved := `
import { TestTracer, type SpanContext } from '@smoothbricks/lmao';
declare function runOp(ctx: SpanContext): number;
test('runs op without observing tracer', () => {
  const tracer = new TestTracer();
  const out = tracer.trace((ctx) => runOp(ctx));
  expect(out).toBe(1);
});
`
	err := runTestTraceLintFixture(t, "src/unobserved.test.ts", unobserved)
	if err == nil || !strings.Contains(err.Error(), "LMAO_TEST_UNOBSERVED_TRACER") {
		t.Fatalf("expected LMAO_TEST_UNOBSERVED_TRACER, got: %v", err)
	}

	observedViaRootBuffers := `
import { TestTracer, type SpanContext } from '@smoothbricks/lmao';
declare function runOp(ctx: SpanContext): number;
test('observes rootBuffers', () => {
  const tracer = new TestTracer();
  const out = tracer.trace((ctx) => runOp(ctx));
  expect(out).toBe(1);
  expect(tracer.rootBuffers).toBe(1);
});
`
	if err := runTestTraceLintFixture(t, "src/obs-buffers.test.ts", observedViaRootBuffers); err != nil {
		t.Fatalf("observed rootBuffers should pass, got: %v", err)
	}

	observedViaExtractFacts := `
import { createTestTracer, extractFacts, type SpanContext } from '@smoothbricks/lmao';
declare function runOp(ctx: SpanContext): number;
test('observes extractFacts', () => {
  const tracer = createTestTracer();
  const out = tracer.trace((ctx) => runOp(ctx));
  expect(out).toBe(1);
  expect(extractFacts(tracer)).toBe(1);
});
`
	if err := runTestTraceLintFixture(t, "src/obs-facts.test.ts", observedViaExtractFacts); err != nil {
		t.Fatalf("observed extractFacts should pass, got: %v", err)
	}
}

func TestLmaoTestTraceLintPreservesAliasesAndHelperReturnTypes(t *testing.T) {
	aliasedNoOp := `
import { NoOpTracer } from '@smoothbricks/lmao';
const LocalAlias = NoOpTracer;
test('uses aliased noop', () => {
  const a = new LocalAlias();
  expect(a).toBe(a);
});
`
	err := runTestTraceLintFixture(t, "src/alias-noop.test.ts", aliasedNoOp)
	if err == nil || !strings.Contains(err.Error(), "LMAO_TEST_NOOP_TRACER") {
		t.Fatalf("expected LMAO_TEST_NOOP_TRACER for aliased constructor, got: %v", err)
	}

	helperUnobserved := `
import { TestTracer, type SpanContext } from '@smoothbricks/lmao';
declare function runOp(ctx: SpanContext): number;
function makeHelperTracer(): TestTracer { return new TestTracer(); }
test('uses helper tracer unobserved', () => {
  const tracer = makeHelperTracer();
  const out = tracer.trace((ctx) => runOp(ctx));
  expect(out).toBe(1);
});
`
	err = runTestTraceLintFixture(t, "src/helper-unobserved.test.ts", helperUnobserved)
	if err == nil || !strings.Contains(err.Error(), "LMAO_TEST_UNOBSERVED_TRACER") {
		t.Fatalf("expected LMAO_TEST_UNOBSERVED_TRACER for helper returning TestTracer, got: %v", err)
	}
}

func TestProgramCompilationCacheIsPerProgram(t *testing.T) {
	p1 := &driver.Program{}
	p2 := &driver.Program{}
	opts := compilerOptions{cwd: "/tmp/a", tsconfig: "/tmp/a/tsconfig.json", trace: traceEntriesKept}
	c1 := &programCompilation{}
	c2 := &programCompilation{}
	storeProgramCompilation(p1, opts, c1)
	storeProgramCompilation(p2, opts, c2)
	if got := takeProgramCompilation(p1, opts); got != c1 {
		t.Fatalf("takeProgramCompilation(p1) = %p, want %p (concurrent program entry was clobbered)", got, c1)
	}
	if got := takeProgramCompilation(p2, opts); got != c2 {
		t.Fatalf("takeProgramCompilation(p2) = %p, want %p", got, c2)
	}
	if got := takeProgramCompilation(p1, opts); got != nil {
		t.Fatalf("second takeProgramCompilation(p1) = %p, want nil", got)
	}
}
