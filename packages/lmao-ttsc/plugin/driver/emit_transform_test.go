package lmao

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	shimast "github.com/microsoft/typescript-go/shim/ast"
	shimprinter "github.com/microsoft/typescript-go/shim/printer"
	"github.com/samchon/ttsc/packages/ttsc/driver"
)

func loadEmitTestProgramWithConfig(
	t *testing.T,
	body string,
	declarations string,
	importLine string,
	tsconfig string,
) (string, string, *driver.Program, *shimast.SourceFile) {
	t.Helper()
	root := t.TempDir()
	inputPath := filepath.Join(root, "input.ts")
	declarationDir := filepath.Join(root, "node_modules", "@smoothbricks", "lmao")
	if err := os.MkdirAll(declarationDir, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		inputPath:                                     importLine + body,
		filepath.Join(root, "tsconfig.json"):          tsconfig,
		filepath.Join(declarationDir, "index.d.ts"):   declarations,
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
	// Read TSProgram.SourceFiles directly (not program.SourceFiles(), which
	// triggers ApplyLinkedPlugins()) so callers can inspect the untouched AST
	// before ApplyLinkedPlugins runs.
	for _, sourceFile := range program.TSProgram.SourceFiles() {
		if sourceFile != nil && filepath.Clean(string(sourceFile.FileName())) == filepath.Clean(inputPath) {
			return root, configPath, program, sourceFile
		}
	}
	t.Fatal("emit test input source was not loaded")
	return "", "", nil, nil
}

func loadEmitTestProgram(t *testing.T, body string, declarations string, importLine string) (string, string, *driver.Program, *shimast.SourceFile) {
	t.Helper()
	return loadEmitTestProgramWithConfig(
		t,
		body,
		declarations,
		importLine,
		`{"compilerOptions":{"target":"esnext","module":"esnext","moduleResolution":"node"},"files":["input.ts"]}`,
	)
}

func emitSourceFileText(sf *shimast.SourceFile, ec *shimprinter.EmitContext) string {
	printer := shimprinter.NewPrinter(shimprinter.PrinterOptions{}, shimprinter.PrintHandlers{}, ec)
	return shimprinter.EmitSourceFile(printer, sf)
}

func assertNoNegativePositions(t *testing.T, root *shimast.Node) {
	t.Helper()
	var visit func(*shimast.Node)
	visit = func(node *shimast.Node) {
		if node == nil {
			return
		}
		if node.Pos() < 0 {
			t.Fatalf("parse tree contains synthesized node with negative pos (%d) of kind %s", node.Pos(), node.Kind)
		}
		node.ForEachChild(func(child *shimast.Node) bool {
			visit(child)
			return false
		})
	}
	visit(root)
}

// TestApplyProgramLeavesParseTreeUntouchedAndEmitTransformRewrites verifies that
// ApplyProgram is strictly read-only (leaving Program parse trees untouched so
// pre-emit type checking and sibling emit transforms never see synthesized pos -1
// nodes), records the tracked NODE_ENV input, and performs all AST rewrites via a
// pure, repeatable EmitTransform pass.
func TestApplyProgramLeavesParseTreeUntouchedAndEmitTransformRewrites(t *testing.T) {
	t.Setenv("NODE_ENV", "production")
	t.Setenv(driver.LinkedPluginsEnv, `[{"transform":"@smoothbricks/lmao-ttsc/ttsc-plugin"}]`)

	body := `
declare const fetchOp: Op;
export const mod = defineModule({ name: 'emit-contract' });
export const opA = defineOp('op-a', async (ctx: SpanContext) => {
  ctx.tag.alpha('v');
  ctx.log.trace('elided-trace');
  ctx.log.info('kept-info').beta(7);
  await ctx.span('child', fetchOp);
  return ctx.ok(1).beta(2);
});
export const opB = op(async ({ span, log }) => {
  log.info('destructured-log');
  await span('sub', fetchOp);
});
`
	_, _, program, inputSource := loadEmitTestProgram(t, body, corpusDeclarations, corpusImportLine)

	// Confirm ApplyLinkedPlugins has not run yet when the baseline is captured.
	if envBefore := program.PluginEnvironmentInputs(); len(envBefore) != 0 {
		t.Fatalf("PluginEnvironmentInputs populated before ApplyLinkedPlugins: %v", envBefore)
	}
	beforeApply := emitSourceFileText(inputSource, shimprinter.NewEmitContext())

	if err := program.ApplyLinkedPlugins(); err != nil {
		t.Fatalf("ApplyLinkedPlugins failed: %v", err)
	}

	// Verify tracked NODE_ENV read was recorded on the Program.
	envInputs := program.PluginEnvironmentInputs()
	if got, ok := envInputs["NODE_ENV"]; !ok || got == nil || *got != "production" {
		t.Fatalf("PluginEnvironmentInputs[NODE_ENV] = %v (present=%v), want \"production\"", got, ok)
	}

	// Parse tree must remain byte-for-byte identical and contain zero synthesized nodes.
	afterApply := emitSourceFileText(inputSource, shimprinter.NewEmitContext())
	if afterApply != beforeApply {
		t.Fatalf("ApplyProgram mutated the parse tree:\nbefore:\n%s\nafter:\n%s", beforeApply, afterApply)
	}
	assertNoNegativePositions(t, inputSource.AsNode())

	transforms, err := program.LinkedEmitTransforms()
	if err != nil {
		t.Fatalf("LinkedEmitTransforms failed: %v", err)
	}
	if len(transforms) != 1 {
		t.Fatalf("LinkedEmitTransforms len = %d, want 1", len(transforms))
	}

	ec1 := shimprinter.NewEmitContext()
	out1 := transforms[0](ec1, inputSource)
	text1 := emitSourceFileText(out1, ec1)

	for _, want := range []string{
		"@smoothbricks/lmao/vocabulary/register/v1",
		"metadata:",
		"const $$t =",
		"const $$l =",
		"const $$r =",
		"await __ctx.span0(",
		"await ctx.span0(",
	} {
		if !strings.Contains(text1, want) {
			t.Errorf("EmitTransform output missing %q:\n%s", want, text1)
		}
	}
	for _, forbidden := range []string{"elided-trace", ".trace(", "_traceTemplate"} {
		if strings.Contains(text1, forbidden) {
			t.Errorf("EmitTransform production output retained elided trace %q:\n%s", forbidden, text1)
		}
	}

	// Parse tree must still be untouched after EmitTransform.
	afterEmit := emitSourceFileText(inputSource, shimprinter.NewEmitContext())
	if afterEmit != beforeApply {
		t.Fatalf("EmitTransform mutated the shared parse tree:\nbefore:\n%s\nafter:\n%s", beforeApply, afterEmit)
	}

	// Re-running the emit transform on the same source file must produce
	// identical output with no leaked per-emit state.
	ec2 := shimprinter.NewEmitContext()
	out2 := transforms[0](ec2, inputSource)
	text2 := emitSourceFileText(out2, ec2)
	if text2 != text1 {
		t.Fatalf("second EmitTransform run diverged:\nfirst:\n%s\nsecond:\n%s", text1, text2)
	}
}

// TestCheckProgramAnalyzesWithoutMutatingOrCaching verifies CheckingProgramPlugin
// support: CheckProgram validates and analyzes without mutating the parse tree or
// pinning compilation state in the package emit cache slot.
func TestCheckProgramAnalyzesWithoutMutatingOrCaching(t *testing.T) {
	t.Setenv("NODE_ENV", "production")
	root, configPath, program, inputSource := loadEmitTestProgram(t, `
export const okOp = defineOp('check-ok', (ctx: SpanContext) => {
  ctx.log.trace('elided');
  ctx.log.info('kept');
  return ctx.ok(1);
});
`, corpusDeclarations, corpusImportLine)

	before := emitSourceFileText(inputSource, shimprinter.NewEmitContext())
	ctx := driver.PluginContext{
		Program:  program,
		Cwd:      root,
		Tsconfig: configPath,
		Entry:    driver.PluginEntry{},
	}
	if err := (plugin{}).CheckProgram(program, ctx); err != nil {
		t.Fatalf("CheckProgram failed on valid input: %v", err)
	}
	after := emitSourceFileText(inputSource, shimprinter.NewEmitContext())
	if after != before {
		t.Fatalf("CheckProgram mutated the parse tree:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	opts := compilerOptions{cwd: root, tsconfig: configPath, trace: traceEntriesElided}
	if cached := takeProgramCompilation(program, opts); cached != nil {
		t.Fatalf("CheckProgram pinned compilation state in the emit cache slot")
	}
}

// TestDuplicateDefineModuleFailsInCollectPhase ensures the one-defineModule-per-file
// invariant is reported as an LMAO diagnostic during ApplyProgram and CheckProgram
// rather than panicking during emit.
func TestDuplicateDefineModuleFailsInCollectPhase(t *testing.T) {
	root, configPath, program, _ := loadEmitTestProgram(t, `
export const first = defineModule({ name: 'first' });
export const second = defineModule({ name: 'second' });
`, corpusDeclarations, corpusImportLine)

	ctx := driver.PluginContext{
		Program:  program,
		Cwd:      root,
		Tsconfig: configPath,
		Entry:    driver.PluginEntry{},
	}
	for name, run := range map[string]func(*driver.Program, driver.PluginContext) error{
		"ApplyProgram": (plugin{}).ApplyProgram,
		"CheckProgram": (plugin{}).CheckProgram,
	} {
		err := run(program, ctx)
		codes := diagnosticCodes(err)
		if len(codes) != 1 || codes[0] != "LMAO_MULTIPLE_DEFINE_MODULE" {
			t.Errorf("%s duplicate defineModule codes = %q (err=%v), want [LMAO_MULTIPLE_DEFINE_MODULE]", name, codes, err)
		}
	}
}

// TestBuildLaneEmitWithPluginTransformersESMAndCommonJS exercises ttsc's full
// build-lane EmitWithPluginTransformers pipeline (including builtin TS + module
// transforms and CommonJS NameResolver) for both esnext and commonjs outputs,
// with an analyzed Op that emits an AOT SpanBuffer class expression.
func TestBuildLaneEmitWithPluginTransformersESMAndCommonJS(t *testing.T) {
	t.Setenv("NODE_ENV", "production")
	t.Setenv(driver.LinkedPluginsEnv, `[{"transform":"@smoothbricks/lmao-ttsc/ttsc-plugin"}]`)

	body := `
declare const fetchOp: Op;
export const mod = defineModule({ name: 'build-lane' });
export const analyzedOp = defineOp('analyzed', async (ctx: SpanContext) => {
  ctx.tag.alpha('hello').beta(42);
  ctx.log.trace('elided');
  ctx.log.info('static entry').jobId('j-1');
  return ctx.ok(true).beta(7);
});
export const destructuredOp = op(async ({ span, log }) => {
  log.info('destructured');
  await span('sub', fetchOp);
});
`
	for _, moduleKind := range []string{"esnext", "commonjs"} {
		t.Run(moduleKind, func(t *testing.T) {
			tsconfig := fmt.Sprintf(
				`{"compilerOptions":{"target":"esnext","module":%q,"moduleResolution":"node","outDir":"dist"},"files":["input.ts"]}`,
				moduleKind,
			)
			root, _, program, _ := loadEmitTestProgramWithConfig(t, body, corpusDeclarations, corpusImportLine, tsconfig)
			diags, err := program.EmitLinkedTransforms(nil)
			if err != nil {
				t.Fatalf("EmitLinkedTransforms(%s) error: %v", moduleKind, err)
			}
			if len(diags) != 0 {
				t.Fatalf("EmitLinkedTransforms(%s) diagnostics: %+v", moduleKind, diags)
			}
			emittedBytes, err := os.ReadFile(filepath.Join(root, "dist", "input.js"))
			if err != nil {
				t.Fatalf("reading emitted %s output failed: %v", moduleKind, err)
			}
			emitted := string(emittedBytes)
			for _, want := range []string{
				"@smoothbricks/lmao/vocabulary/register/v1",
				"@smoothbricks/lmao/span-buffer/aot/v1",
				"materializeCompiledSpanBufferClass",
				"$$LmaoSpanBuffer_",
				"const $$t =",
				"const $$l =",
				"const $$r =",
				"await __ctx.span0(",
			} {
				if !strings.Contains(emitted, want) {
					t.Errorf("%s build-lane output missing %q:\n%s", moduleKind, want, emitted)
				}
			}
			if moduleKind == "commonjs" && !strings.Contains(emitted, "require(") {
				t.Errorf("commonjs build-lane output did not emit CommonJS require():\n%s", emitted)
			}
			if strings.Contains(emitted, "elided") {
				t.Errorf("%s build-lane output retained elided trace:\n%s", moduleKind, emitted)
			}
		})
	}
}

// TestConcurrentProgramsEmitSafelyUnderRace verifies that distinct Programs can
// collect and emit concurrently with zero shared node-arena races or panics.
func TestConcurrentProgramsEmitSafelyUnderRace(t *testing.T) {
	body := `
declare const fetchOp: Op;
export const analyzedOp = defineOp('concurrent-op', async (ctx: SpanContext) => {
  ctx.tag.alpha('v').beta(1);
  ctx.log.info('concurrent log').jobId('j');
  await ctx.span('child', fetchOp);
  return ctx.ok(1).beta(2);
});
`
	const workers = 4
	results := make([]string, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range workers {
		root, configPath, program, inputSource := loadEmitTestProgram(t, body, corpusDeclarations, corpusImportLine)
		wg.Add(1)
		go func(idx int, r, cfg string, prog *driver.Program, sf *shimast.SourceFile) {
			defer wg.Done()
			<-start
			transform, err := lmaoPluginTransform(prog, compilerOptions{
				cwd:      r,
				tsconfig: cfg,
				trace:    traceEntriesElided,
			})
			if err != nil {
				errs[idx] = err
				return
			}
			ec := shimprinter.NewEmitContext()
			out := transform(ec, sf)
			results[idx] = emitSourceFileText(out, ec)
		}(i, root, configPath, program, inputSource)
	}
	close(start)
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d failed: %v", i, errs[i])
		}
		if results[i] != results[0] {
			t.Fatalf("worker %d output diverged from worker 0", i)
		}
		for _, want := range []string{"materializeCompiledSpanBufferClass", "const $$t =", "const $$l =", "const $$r =", "await ctx.span0("} {
			if !strings.Contains(results[i], want) {
				t.Fatalf("worker %d output missing %q:\n%s", i, want, results[i])
			}
		}
	}
}

// TestChainedLogEntriesLowerEveryEntryInExpressionAndStatementForm proves that
// chained log entries (`ctx.log.info('a').warn('b')`) lower EVERY entry in the
// chain — in both expression and statement forms — and respect per-entry explicit
// `.line(...)` placement so no raw entry method survives on a static-only plan.
func TestChainedLogEntriesLowerEveryEntryInExpressionAndStatementForm(t *testing.T) {
	chainedDeclarations := strings.Replace(
		templateFixtureDeclarations,
		"export type FluentLogEntry<T extends Record<string, unknown> = UserAttributeFields> = { line(value: number): FluentLogEntry<T> } & { [K in keyof T]: (value: T[K]) => FluentLogEntry<T> };",
		`export type FluentLogEntry<T extends Record<string, unknown> = UserAttributeFields> = {
  line(value: number): FluentLogEntry<T>;
  info(message: string, fields?: Record<string, unknown>): FluentLogEntry<T>;
  debug(message: string, fields?: Record<string, unknown>): FluentLogEntry<T>;
  warn(message: string, fields?: Record<string, unknown>): FluentLogEntry<T>;
  error(message: string, fields?: Record<string, unknown>): FluentLogEntry<T>;
  trace(message: string, fields?: Record<string, unknown>): FluentLogEntry<T>;
} & { [K in keyof T]: (value: T[K]) => FluentLogEntry<T> };`,
		1,
	)

	root, configPath, program, inputSource := loadEmitTestProgram(
		t,
		`
export const chainedOp = defineOp('chained-entries', (ctx: SpanContext) => {
  const expr = ctx.log.info('expr first').warn('expr second');
  ctx.log.info('stmt first').jobId('j1').warn('stmt second').attempt(2);
  ctx.log.info('explicit first').line(99).warn('auto second');
  ctx.log.info('auto first').warn('explicit second').line(77);
  return ctx.ok(expr);
});
`,
		chainedDeclarations,
		"import { defineOp, SpanContext } from '@smoothbricks/lmao';\n",
	)

	transform, err := lmaoPluginTransform(program, compilerOptions{
		cwd:      root,
		tsconfig: configPath,
		trace:    traceEntriesKept,
	})
	if err != nil {
		t.Fatalf("lmaoPluginTransform failed: %v", err)
	}
	ec := shimprinter.NewEmitContext()
	output := emitSourceFileText(transform(ec, inputSource), ec)

	for _, pattern := range []string{
		`ctx\.log\._infoTemplate\([^)]+\)\.line\(\d+\)\._warnTemplate\([^)]+\)\.line\(\d+\)`,
		`ctx\.log\._infoTemplate\([^)]+\)\.line\(\d+\)\.jobId\('j1'\)\._warnTemplate\([^)]+\)\.line\(\d+\)\.attempt\(2\)`,
		`ctx\.log\._infoTemplate\([^)]+\)\.line\(99\)\._warnTemplate\([^)]+\)\.line\(\d+\)`,
		`ctx\.log\._infoTemplate\([^)]+\)\.line\(\d+\)\._warnTemplate\([^)]+\)\.line\(77\)`,
	} {
		if !regexp.MustCompile(pattern).MatchString(output) {
			t.Errorf("chained log output did not match %s:\n%s", pattern, output)
		}
	}
	for _, raw := range []string{".info(", ".warn("} {
		if strings.Contains(output, raw) {
			t.Errorf("raw log entry %q survived on static-only chained Op:\n%s", raw, output)
		}
	}
	// Explicit .line(99) and .line(77) entries must not gain a duplicate .line().
	if regexp.MustCompile(`\.line\(\d+\)\.line\(99\)|\.line\(\d+\)\.line\(77\)`).MatchString(output) {
		t.Errorf("explicit .line() received a duplicate .line() call:\n%s", output)
	}
}

// TestOptionalChainedLogInOpNeverProducesStaticOnlyPlan proves that optional-chained
// log calls (`ctx?.log.info('...')`) decline static template proof so analyzeOpFunction
// classifies them as dynamic rows and never emits a "static-only" SpanBuffer plan
// alongside surviving raw log calls.
func TestOptionalChainedLogInOpNeverProducesStaticOnlyPlan(t *testing.T) {
	output := transformTemplateFixture(t, `
export const optOnlyOp = defineOp('opt-log-only', (ctx: SpanContext) => {
  ctx?.log.info('optional static');
  const e = ctx?.log.warn('optional expr');
  return ctx.ok(e);
});
export const optMixedOp = defineOp('opt-log-mixed', (ctx: SpanContext) => {
  ctx.log.info('definite static');
  ctx?.log.warn('optional static');
  return ctx.ok(true);
});
export const staticOnlyOp = defineOp('definite-static-only', (ctx: SpanContext) => {
  ctx.log.info('only definite static');
  return ctx.ok(true);
});
`)

	// Optional-only and mixed Ops must not produce "static-only" plans.
	if strings.Count(output, `"static-only"`) != 1 {
		t.Fatalf("expected exactly 1 \"static-only\" plan (for definite-static-only), got %d:\n%s", strings.Count(output, `"static-only"`), output)
	}
	if !strings.Contains(output, `"dynamic-only"`) {
		t.Errorf("opt-log-only Op did not classify optional log calls as \"dynamic-only\":\n%s", output)
	}
	if !strings.Contains(output, `"mixed"`) {
		t.Errorf("opt-log-mixed Op did not classify mixed optional+static log calls as \"mixed\":\n%s", output)
	}
	// The one static-only Op must have zero surviving raw log calls.
	staticSectionIdx := strings.Index(output, "defineOp('definite-static-only'")
	if staticSectionIdx < 0 {
		t.Fatalf("missing definite-static-only section:\n%s", output)
	}
	staticSection := output[staticSectionIdx:]
	for _, raw := range []string{".info(", ".warn(", ".error(", ".debug(", ".trace("} {
		if strings.Contains(staticSection, raw) {
			t.Errorf("static-only Op retained raw log call %q:\n%s", raw, staticSection)
		}
	}
}

// TestEmitTransformComposesPriorHostTransformInsideInlinedStatements proves that
// when a sibling emit transform (such as typia) replaces calls inside tag, log,
// result-inline, chain-line, or destructured-context residual binding patterns
// without attaching SetOriginal links to synthesized replacements, LMAO preserves
// every host-transformed expression.
func TestEmitTransformComposesPriorHostTransformInsideInlinedStatements(t *testing.T) {
	body := `
declare const fetchOp: Op;
declare function marker(id: number): number;
export const opWithHostCalls = defineOp('host-compose', (ctx: SpanContext) => {
  ctx.tag.beta(marker(1));
  ctx.log.info('inlined log').beta(marker(2));
  const chained = ctx.ok(marker(5)).message('chained');
  void chained;
  return ctx.ok(marker(3)).beta(marker(4));
});
export const destructuredWithDefaults = op(async ({
  span,
  log = marker(9) as unknown as SpanContext['log'],
  deps: { inner = marker(8) } = { inner: 0 },
}) => {
  log.info('defaulted');
  await span('sub', fetchOp, marker(7), inner);
});
`
	root, configPath, program, inputSource := loadEmitTestProgram(t, body, corpusDeclarations, corpusImportLine)

	transform, err := lmaoPluginTransform(program, compilerOptions{
		cwd:      root,
		tsconfig: configPath,
		trace:    traceEntriesElided,
	})
	if err != nil {
		t.Fatalf("lmaoPluginTransform failed: %v", err)
	}

	ec := shimprinter.NewEmitContext()
	f := ec.Factory.AsNodeFactory()
	// Simulate a sibling transform (e.g. typia) rewriting `marker(N)` into a
	// fresh `__hostReplaced(N)` call without calling SetOriginal on the new node.
	var hostVisitor *shimast.NodeVisitor
	hostVisitor = ec.NewNodeVisitor(func(node *shimast.Node) *shimast.Node {
		if node.Kind == shimast.KindCallExpression {
			call := node.AsCallExpression()
			if call.Expression.Kind == shimast.KindIdentifier && shimast.NodeText(call.Expression) == "marker" {
				visitedArgs := hostVisitor.VisitNodes(call.Arguments)
				return f.NewCallExpression(f.NewIdentifier("__hostReplaced"), nil, nil, visitedArgs, shimast.NodeFlagsNone)
			}
		}
		return hostVisitor.VisitEachChild(node)
	})
	hostTransformed := hostVisitor.VisitSourceFile(inputSource)

	out := transform(ec, hostTransformed)
	text := emitSourceFileText(out, ec)

	for _, want := range []string{
		"const $$t =",
		"const $$l =",
		"const $$r =",
		"__hostReplaced(1)",
		"__hostReplaced(2)",
		"__hostReplaced(3)",
		"__hostReplaced(4)",
		"__hostReplaced(5)",
		"__hostReplaced(7)",
		"__hostReplaced(8)",
		"__hostReplaced(9)",
		"await __ctx.span2(",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("composed output missing %q:\n%s", want, text)
		}
	}
	if !regexp.MustCompile(`ctx\.ok\(__hostReplaced\(5\)\)\.line\(\d+\)\.message\(`).MatchString(text) {
		t.Errorf("chained ctx.ok call did not preserve host-transformed argument with .line(N):\n%s", text)
	}
	// Only the ambient `declare function marker` line should mention `marker(`.
	if strings.Count(text, "marker(") != 1 {
		t.Errorf("untransformed marker() call survived composition:\n%s", text)
	}
}

// TestEmitTransformComposesNestedTraceElisionAndDestructuredSpanInsideTagOperands
// proves that operands resolved inside inlined statements are themselves visited
// by the LMAO visitor, so nested trace elision and destructured span lowering
// compose inside inlined tag blocks.
func TestEmitTransformComposesNestedTraceElisionAndDestructuredSpanInsideTagOperands(t *testing.T) {
	body := `
declare const fetchOp: Op;
export const composed = defineOp('nested-in-tag', async (ctx: SpanContext) => {
  ctx.tag.beta([1].filter(() => {
    ctx.log.trace('nested trace inside tag operand');
    return true;
  }).length);
  await ctx.span('inner', async ({ span }) => {
    ctx.tag.beta((await span('child', fetchOp)) ? 1 : 0);
  });
  return ctx.ok(true);
});
`
	root, configPath, program, inputSource := loadEmitTestProgram(t, body, corpusDeclarations, corpusImportLine)

	transform, err := lmaoPluginTransform(program, compilerOptions{
		cwd:      root,
		tsconfig: configPath,
		trace:    traceEntriesElided,
	})
	if err != nil {
		t.Fatalf("lmaoPluginTransform failed: %v", err)
	}
	ec := shimprinter.NewEmitContext()
	out := transform(ec, inputSource)
	text := emitSourceFileText(out, ec)

	if !strings.Contains(text, "const $$t =") {
		t.Fatalf("tag statements were not inlined:\n%s", text)
	}
	if strings.Contains(text, "nested trace inside tag operand") || strings.Contains(text, ".trace(") {
		t.Fatalf("nested trace statement inside tag-inlined operand was not elided:\n%s", text)
	}
	if !strings.Contains(text, "__ctx.span0(") || strings.Contains(text, "await span(") {
		t.Fatalf("destructured span inside tag-inlined operand was not re-rooted and lowered:\n%s", text)
	}
}

// TestChainLineInjectionIgnoresNonLmaoReceivers verifies that .ok(), .err(), and
// .log.<level>() only receive .line(N) when the Checker proved their receiver is
// an LMAO context or SpanLogger.
func TestChainLineInjectionIgnoresNonLmaoReceivers(t *testing.T) {
	output := transformTemplateFixture(t, `
declare const assert: {
  ok(value: unknown): unknown;
  err(value: unknown): unknown;
};
declare const foreign: {
  log: {
    info(message: string): unknown;
    debug(message: string): unknown;
    warn(message: string): unknown;
    error(message: string): unknown;
    trace(message: string): unknown;
  };
};
export const foreignCalls = [
  assert.ok(1),
  assert.err('bad'),
  foreign.log.info('a'),
  foreign.log.debug('b'),
  foreign.log.warn('c'),
  foreign.log.error('d'),
  foreign.log.trace('e'),
];
export const realOp = defineOp('proven-receivers', (ctx: SpanContext) => {
  const logEntry = ctx.log.info('real log');
  const okRes = ctx.ok(1);
  const errRes = ctx.err('fail');
  return [logEntry, okRes, errRes];
});
`)

	for _, forbidden := range []string{
		"assert.ok(1).line(",
		"assert.err('bad').line(",
		"foreign.log.info('a').line(",
		"foreign.log.debug('b').line(",
		"foreign.log.warn('c').line(",
		"foreign.log.error('d').line(",
		"foreign.log.trace('e').line(",
	} {
		if strings.Contains(output, forbidden) {
			t.Errorf("non-LMAO call received .line(N): %q\n%s", forbidden, output)
		}
	}
	for _, pattern := range []string{
		`ctx\.log\._infoTemplate\([^)]+\)\.line\(\d+\)`,
		`ctx\.ok\(1\)\.line\(\d+\)`,
		`ctx\.err\('fail'\)\.line\(\d+\)`,
	} {
		if !regexp.MustCompile(pattern).MatchString(output) {
			t.Errorf("proven LMAO receiver did not receive .line(N) matching %s:\n%s", pattern, output)
		}
	}
}

// TestOptionalChainingDeclinesInliningAndLineInjection ensures optional chains
// (`?.`) are declined by tag/log/result inliners, span lowering, destructured
// span rewriting, and entry line injection — using a generic context type so
// removing any guard causes the test to fail — alongside a positive `!.` control
// proving the same statements DO rewrite when not optional-chained.
func TestOptionalChainingDeclinesInliningAndLineInjection(t *testing.T) {
	genericDeclarations := strings.Replace(
		corpusDeclarations,
		"export class SpanLogger {",
		"export class SpanLogger<T extends Record<string, unknown> = UserAttributeFields> {",
		1,
	)
	genericDeclarations = strings.Replace(
		genericDeclarations,
		"export class SpanContext {",
		"export class SpanContext<T extends Record<string, unknown> = UserAttributeFields> {\n  blocked(config?: unknown): FluentResult<T>;",
		1,
	)

	root, configPath, program, inputSource := loadEmitTestProgram(
		t,
		`
declare const fetchOp: Op;
declare const maybeCtx: SpanContext<UserAttributeFields> | undefined;
declare const maybeLog: SpanLogger<UserAttributeFields> | undefined;
declare const realCtx: SpanContext<UserAttributeFields>;

export async function runOptional(): Promise<unknown> {
  maybeCtx?.tag.alpha('a');
  maybeCtx?.tag.with({ alpha: 'a', beta: 1 });
  maybeCtx?.log.info('optional-log');
  maybeLog?.warn('optional-logger');
  maybeCtx?.ok(1).beta(2);
  maybeCtx?.err('e').message('m');
  maybeCtx?.blocked().beta(3);
  await maybeCtx?.span('opt-span', fetchOp);
  realCtx.ok?.(1).beta(4);
  const r1 = maybeCtx?.ok(1);
  const r2 = maybeCtx?.err('e');
  const r3 = maybeCtx?.blocked();
  const r4 = realCtx.ok?.(1);
  const l1 = maybeCtx?.log.info('optional-expr');
  return [r1, r2, r3, r4, l1];
}

export const destructuredOptionalSpan = op(async ({ span, log }) => {
  log.info('before optional span');
  await span?.('sub', fetchOp);
});

export function runControl(): unknown {
  maybeCtx!.tag.alpha('ctrl');
  maybeCtx!.log.info('ctrl-log');
  const c1 = maybeCtx!.ok(1);
  const c2 = maybeCtx!.blocked();
  return maybeCtx!.ok([c1, c2]).beta(9);
}
`,
		genericDeclarations,
		"import { op, Op, SpanContext, SpanFn, SpanLogger, UserAttributeFields } from '@smoothbricks/lmao';\n",
	)

	transform, err := lmaoPluginTransform(program, compilerOptions{
		cwd:      root,
		tsconfig: configPath,
		trace:    traceEntriesKept,
	})
	if err != nil {
		t.Fatalf("lmaoPluginTransform failed: %v", err)
	}
	ec := shimprinter.NewEmitContext()
	output := emitSourceFileText(transform(ec, inputSource), ec)

	optStart := strings.Index(output, "export async function runOptional")
	destrStart := strings.Index(output, "export const destructuredOptionalSpan")
	ctrlStart := strings.Index(output, "export function runControl")
	if optStart < 0 || destrStart < 0 || ctrlStart < 0 {
		t.Fatalf("missing expected function sections in output:\n%s", output)
	}
	optSection := output[optStart:destrStart]
	destrSection := output[destrStart:ctrlStart]
	ctrlSection := output[ctrlStart:]

	for _, forbidden := range []string{"const $$t =", "const $$l =", "const $$r =", ".line(", ".span0("} {
		if strings.Contains(optSection, forbidden) {
			t.Errorf("optional chain section was rewritten with %q:\n%s", forbidden, optSection)
		}
	}
	for _, preserved := range []string{
		"maybeCtx?.tag.alpha('a')",
		"maybeCtx?.tag.with({ alpha: 'a', beta: 1 })",
		"maybeCtx?.log.info('optional-log')",
		"maybeLog?.warn('optional-logger')",
		"maybeCtx?.ok(1).beta(2)",
		"maybeCtx?.err('e').message('m')",
		"maybeCtx?.blocked().beta(3)",
		"await maybeCtx?.span('opt-span', fetchOp)",
		"realCtx.ok?.(1).beta(4)",
		"const r4 = realCtx.ok?.(1)",
	} {
		if !strings.Contains(optSection, preserved) {
			t.Errorf("optional chain %q was not preserved verbatim:\n%s", preserved, optSection)
		}
	}

	// Destructured function using `span?.(...)` must decline the whole rewrite so
	// `span` stays bound in the parameter list instead of emitting an unbound call.
	if !strings.Contains(destrSection, "({ span, log })") || strings.Contains(destrSection, "__ctx") {
		t.Errorf("destructured optional span did not decline parameter rewrite:\n%s", destrSection)
	}
	if !strings.Contains(destrSection, "await span?.('sub', fetchOp)") {
		t.Errorf("destructured optional span call was not preserved:\n%s", destrSection)
	}

	// Positive control: the same generic context with `!.` MUST rewrite via all
	// inliners and entry line injection.
	for _, want := range []string{"const $$t =", "const $$r =", "._infoTemplate(", ".ok(1).line(", ".blocked().line("} {
		if !strings.Contains(ctrlSection, want) {
			t.Errorf("positive control missing %q (generic context was not proved):\n%s", want, ctrlSection)
		}
	}
}

// TestTagWithDeclinesShorthandSpreadAndComputedMembers verifies that
// ctx.tag.with({...}) declines inlining whenever the object literal contains
// shorthand, spread, or computed properties (matching resultinline.go) so runtime
// .with(...) writes every member and runtimeHintTag stays enabled.
func TestTagWithDeclinesShorthandSpreadAndComputedMembers(t *testing.T) {
	output := transformTemplateFixture(t, `
export const shorthandOp = defineOp('tag-shorthand', (ctx: SpanContext) => {
  const alpha = 'short';
  ctx.tag.with({ alpha, beta: 2 });
  return ctx.ok(true);
});
export const spreadOp = defineOp('tag-spread', (ctx: SpanContext) => {
  const rest = { alpha: 'spread' };
  ctx.tag.with({ ...rest, beta: 3 });
  return ctx.ok(true);
});
export const computedOp = defineOp('tag-computed', (ctx: SpanContext) => {
  const key = 'alpha' as const;
  ctx.tag.with({ [key]: 'comp', beta: 4 });
  return ctx.ok(true);
});
export const plainOp = defineOp('tag-plain', (ctx: SpanContext) => {
  ctx.tag.with({ alpha: 'plain', beta: 9 });
  return ctx.ok(true);
});
`)

	for _, preserved := range []string{
		"ctx.tag.with({ alpha, beta: 2 })",
		"ctx.tag.with({ ...rest, beta: 3 })",
		"ctx.tag.with({ [key]: 'comp', beta: 4 })",
	} {
		if !strings.Contains(output, preserved) {
			t.Errorf("non-plain ctx.tag.with() was inlined instead of preserved: missing %q\n%s", preserved, output)
		}
	}
	if strings.Contains(output, "ctx.tag.with({ alpha: 'plain', beta: 9 })") {
		t.Errorf("control plain ctx.tag.with() was not inlined:\n%s", output)
	}

	hints := emittedRuntimeHints(t, output)
	if len(hints) != 4 {
		t.Fatalf("expected 4 runtime hints, got %v\n%s", hints, output)
	}
	// First 3 Ops declined tag inlining and therefore require runtime ctx.tag.
	for i := range 3 {
		if hints[i]&runtimeHintTag == 0 {
			t.Errorf("op[%d] declined tag.with() inlining but omitted runtimeHintTag (hint=%#x)\n%s", i, hints[i], output)
		}
	}
	// Fourth Op fully inlined tag.with() and therefore elides runtimeHintTag.
	if hints[3]&runtimeHintTag != 0 {
		t.Errorf("plain op fully inlined tag.with() but kept runtimeHintTag (hint=%#x)\n%s", hints[3], output)
	}
}
