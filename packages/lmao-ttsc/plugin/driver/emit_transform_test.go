package lmao

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	shimast "github.com/microsoft/typescript-go/shim/ast"
	shimprinter "github.com/microsoft/typescript-go/shim/printer"
	"github.com/samchon/ttsc/packages/ttsc/driver"
)

func loadEmitTestProgram(t *testing.T, body string, declarations string, importLine string) (string, string, *driver.Program, *shimast.SourceFile) {
	t.Helper()
	root := t.TempDir()
	inputPath := filepath.Join(root, "input.ts")
	declarationDir := filepath.Join(root, "node_modules", "@smoothbricks", "lmao")
	if err := os.MkdirAll(declarationDir, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		inputPath:                                     importLine + body,
		filepath.Join(root, "tsconfig.json"):          `{"compilerOptions":{"target":"esnext","module":"esnext","moduleResolution":"node"},"files":["input.ts"]}`,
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
	for _, sourceFile := range program.SourceFiles() {
		if sourceFile != nil && filepath.Clean(string(sourceFile.FileName())) == filepath.Clean(inputPath) {
			return root, configPath, program, sourceFile
		}
	}
	t.Fatal("emit test input source was not loaded")
	return "", "", nil, nil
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
	tsgoTestMu.Lock()
	defer tsgoTestMu.Unlock()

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
		"__ctx.span0(",
		"ctx.span0(",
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

	// Re-running the emit transform on the same source file must not trip per-run
	// state (such as seenDefineModule) and must produce identical output.
	ec2 := shimprinter.NewEmitContext()
	out2 := transforms[0](ec2, inputSource)
	text2 := emitSourceFileText(out2, ec2)
	if text2 != text1 {
		t.Fatalf("second EmitTransform run diverged:\nfirst:\n%s\nsecond:\n%s", text1, text2)
	}
}

// TestEmitTransformComposesPriorHostTransformInsideInlinedStatements proves that
// when a sibling emit transform (such as typia) replaces calls inside tag, log,
// result-inline, or chain-line operands without attaching SetOriginal links to
// synthesized replacements, LMAO preserves the host-transformed expressions.
func TestEmitTransformComposesPriorHostTransformInsideInlinedStatements(t *testing.T) {
	tsgoTestMu.Lock()
	defer tsgoTestMu.Unlock()

	body := `
declare function marker(id: number): number;
export const opWithHostCalls = defineOp('host-compose', (ctx: SpanContext) => {
  ctx.tag.beta(marker(1));
  ctx.log.info('inlined log').beta(marker(2));
  const chained = ctx.ok(marker(5)).message('chained');
  void chained;
  return ctx.ok(marker(3)).beta(marker(4));
});
`
	root, configPath, program, inputSource := loadEmitTestProgram(
		t,
		body,
		templateFixtureDeclarations,
		"import { defineOp, SpanContext } from '@smoothbricks/lmao';\n",
	)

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
	tsgoTestMu.Lock()
	defer tsgoTestMu.Unlock()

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
// (`?.`) are declined by tag/log/result inliners and chain line injection so
// nullish short-circuiting is never dropped.
func TestOptionalChainingDeclinesInliningAndLineInjection(t *testing.T) {
	output := transformTemplateFixture(t, `
declare const maybeCtx: SpanContext | undefined;
declare const maybeLog: SpanLogger | undefined;
export function runOptional(): unknown {
  maybeCtx?.tag.alpha('a');
  maybeCtx?.tag.with({ alpha: 'a', beta: 1 });
  maybeCtx?.log.info('optional-log');
  maybeLog?.warn('optional-logger');
  maybeCtx?.ok(1).beta(2);
  maybeCtx?.err('e').message('m');
  maybeCtx?.blocked().beta(3);
  const r1 = maybeCtx?.ok(1);
  const r2 = maybeCtx?.err('e');
  const l1 = maybeCtx?.log.info('optional-expr');
  return [r1, r2, l1];
}
`)

	for _, forbidden := range []string{"const $$t =", "const $$l =", "const $$r =", ".line("} {
		if strings.Contains(output, forbidden) {
			t.Errorf("optional chain was unexpectedly rewritten with %q:\n%s", forbidden, output)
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
	} {
		if !strings.Contains(output, preserved) {
			t.Errorf("optional chain %q was not preserved verbatim:\n%s", preserved, output)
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
