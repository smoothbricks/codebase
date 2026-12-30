// test_trace_lint.go — read-only checker-exact LMAO test-trace discipline pass.
//
// Enforces three type-resolved rules on test files (*.test.ts, *.spec.ts,
// __tests__/*; excluding *.bench.ts and NoOpTracer's own unit test):
//
//	LMAO_TEST_NOOP_TRACER
//	  Rejects `new NoOpTracer(...)`, `createNoOpTracer(...)`, and `NOOP_TRACER`
//	  in tests (use `TestTracer` and assert domain facts + `span-err`).
//
//	LMAO_TEST_THROW_OVER_SPAN_ERR
//	  Rejects `expect(() => fn(ctx, ...)).toThrow(...)` and
//	  `expect(fn(ctx, ...)).rejects.toThrow(...)` when the TypeScript Checker
//	  resolves `fn`'s first parameter (or first argument) to an LMAO context
//	  (`SpanContext` / `TaskContext` / `ModuleContext` / `RequestContext`).
//
//	LMAO_TEST_UNOBSERVED_TRACER
//	  Rejects a `TestTracer` local binding inside a `test(...)` / `it(...)`
//	  callback whose captured trace buffers/facts (`rootBuffers`,
//	  `extractFacts`, `querySpan`, `spans`, etc.) are never read or passed to
//	  an observer before the test exits.
//
// Any rule may be explicitly discharged for a genuine benchmark comparison or
// programmer-bug panic contract via an adjacent `// invariant:` or
// `// invariant[LMAO_TEST_*]:` comment on the same line or up to 3 lines above.
package lmao

import (
	"path/filepath"
	"strings"

	shimast "github.com/microsoft/typescript-go/shim/ast"
	shimchecker "github.com/microsoft/typescript-go/shim/checker"
	shimscanner "github.com/microsoft/typescript-go/shim/scanner"
)

func isTestTraceLintFile(fileName string) bool {
	slash := strings.ToLower(filepath.ToSlash(fileName))
	if strings.HasSuffix(slash, ".bench.ts") ||
		strings.HasSuffix(slash, ".bench.tsx") ||
		strings.HasSuffix(slash, ".bench.mts") ||
		strings.Contains(slash, "/benches/") {
		return false
	}
	base := strings.ToLower(filepath.Base(slash))
	if base == "nooptracer.test.ts" || base == "noop-tracer.test.ts" || base == "noop_tracer.test.ts" {
		return false
	}
	if strings.HasSuffix(slash, ".test.ts") ||
		strings.HasSuffix(slash, ".test.tsx") ||
		strings.HasSuffix(slash, ".test.mts") ||
		strings.HasSuffix(slash, ".spec.ts") ||
		strings.HasSuffix(slash, ".spec.tsx") ||
		strings.HasSuffix(slash, ".spec.mts") ||
		strings.Contains(slash, "/__tests__/") {
		return true
	}
	return false
}

func (t *fileTransformer) hasAdjacentTestTraceInvariant(node *shimast.Node, ruleCode string) bool {
	if t.file == nil || node == nil {
		return false
	}
	text := t.file.Text()
	pos := shimscanner.SkipTrivia(text, node.Pos())
	targetLine := shimscanner.GetECMALineOfPosition(t.file, pos)
	lineStarts := shimscanner.GetECMALineStarts(t.file)
	if len(lineStarts) == 0 {
		return false
	}
	startLine := targetLine - 3
	if startLine < 0 {
		startLine = 0
	}
	if targetLine >= len(lineStarts) {
		targetLine = len(lineStarts) - 1
	}
	targeted := "invariant[" + strings.ToLower(ruleCode) + "]"
	for ln := startLine; ln <= targetLine; ln++ {
		lineStart := int(lineStarts[ln])
		lineEnd := len(text)
		if ln+1 < len(lineStarts) {
			lineEnd = int(lineStarts[ln+1])
		}
		if lineStart < 0 || lineStart > lineEnd || lineEnd > len(text) {
			continue
		}
		lower := strings.ToLower(text[lineStart:lineEnd])
		idx := strings.Index(lower, "//")
		if idx < 0 {
			continue
		}
		comment := strings.TrimSpace(lower[idx+2:])
		if strings.HasPrefix(comment, "invariant:") || strings.HasPrefix(comment, targeted) {
			return true
		}
	}
	return false
}

var (
	noOpTracerTypeNames = []string{"NoOpTracer"}
	testTracerTypeNames = []string{"TestTracer"}
)

func classifySignaturesReturnAgainstNames(
	chk *shimchecker.Checker,
	fnType *shimchecker.Type,
	kind shimchecker.SignatureKind,
	names []string,
) symbolTriState {
	if fnType == nil {
		return symbolDynamic
	}
	flags := fnType.Flags()
	if (flags & (shimchecker.TypeFlagsAny | shimchecker.TypeFlagsUnknown | shimchecker.TypeFlagsTypeParameter)) != 0 {
		return symbolDynamic
	}
	sigs := shimchecker.Checker_getSignaturesOfType(chk, fnType, kind)
	if len(sigs) == 0 {
		return symbolFalse
	}
	allTrue := true
	anyMatchOrDynamic := false
	for _, sig := range sigs {
		retType := shimchecker.Checker_getReturnTypeOfSignature(chk, sig)
		st := classifyTypeAgainstNames(chk, retType, names)
		switch st {
		case symbolTrue:
			anyMatchOrDynamic = true
		case symbolDynamic:
			anyMatchOrDynamic = true
			allTrue = false
		default:
			allTrue = false
		}
	}
	if allTrue {
		return symbolTrue
	}
	if anyMatchOrDynamic {
		return symbolDynamic
	}
	return symbolFalse
}

func (t *fileTransformer) newExprIsNamedCached(node *shimast.Node, ne *shimast.NewExpression, name string, names []string) bool {
	if t.typeCache != nil && (ne.Expression.Kind == shimast.KindIdentifier || ne.Expression.Kind == shimast.KindPropertyAccessExpression) {
		if sym := t.checker.GetSymbolAtLocation(ne.Expression); sym != nil {
			cache := t.typeCache.ctorIsTestTracer
			if name == "NoOpTracer" {
				cache = t.typeCache.ctorIsNoOpTracer
			}
			st := cache[sym]
			if st == symbolUnknown {
				ctorType := shimchecker.Checker_getTypeOfSymbol(t.checker, sym)
				st = classifySignaturesReturnAgainstNames(t.checker, ctorType, shimchecker.SignatureKindConstruct, names)
				cache[sym] = st
			}
			if st == symbolFalse {
				return false
			}
			if st == symbolTrue {
				return true
			}
		}
	}
	return isNamedType(t.checker, node, name)
}

func (t *fileTransformer) callExprReturnsTestTracer(node *shimast.Node, ce *shimast.CallExpression) bool {
	if t.typeCache != nil && (ce.Expression.Kind == shimast.KindIdentifier || ce.Expression.Kind == shimast.KindPropertyAccessExpression) {
		if sym := t.checker.GetSymbolAtLocation(ce.Expression); sym != nil {
			st := t.typeCache.calleeReturnsTestTracer[sym]
			if st == symbolUnknown {
				calleeType := shimchecker.Checker_getTypeOfSymbol(t.checker, sym)
				st = classifySignaturesReturnAgainstNames(t.checker, calleeType, shimchecker.SignatureKindCall, testTracerTypeNames)
				t.typeCache.calleeReturnsTestTracer[sym] = st
			}
			if st == symbolFalse {
				return false
			}
			if st == symbolTrue {
				return true
			}
		}
	}
	return isNamedType(t.checker, node, "TestTracer")
}

func (t *fileTransformer) collectTestTraceDiagnostics() {
	if t.file == nil || t.checker == nil || t.vocabulary == nil {
		return
	}
	if !isTestTraceLintFile(string(t.file.FileName())) {
		return
	}
	text := t.file.Text()
	hasNew := strings.Contains(text, "new ")
	hasCreateNoOp := strings.Contains(text, "createNoOpTracer")
	hasNoOpConst := strings.Contains(text, "NOOP_TRACER")
	hasToThrow := strings.Contains(text, "toThrow")
	hasTestBlock := strings.Contains(text, "test") || strings.Contains(text, "it")
	if !hasNew && !hasCreateNoOp && !hasNoOpConst && !hasToThrow && !hasTestBlock {
		return
	}
	var visit func(*shimast.Node)
	visit = func(node *shimast.Node) {
		if node == nil {
			return
		}
		switch node.Kind {
		case shimast.KindNewExpression:
			if hasNew {
				t.checkNoOpTracerNewExpr(node)
			}
		case shimast.KindCallExpression:
			call := node.AsCallExpression()
			if hasCreateNoOp {
				t.checkNoOpTracerCallExpr(node, call)
			}
			if hasToThrow {
				t.checkThrowOverSpanErr(node, call)
			}
			if hasTestBlock {
				t.checkUnobservedTestTracerBlock(call)
			}
		case shimast.KindIdentifier:
			if hasNoOpConst {
				t.checkNoOpTracerConstIdent(node)
			}
		}
		node.ForEachChild(func(child *shimast.Node) bool {
			visit(child)
			return false
		})
	}
	visit(t.file.AsNode())
}

func (t *fileTransformer) checkNoOpTracerNewExpr(node *shimast.Node) {
	ne := node.AsNewExpression()
	if ne == nil || ne.Expression == nil {
		return
	}
	name := leafIdentText(ne.Expression)
	if name != "NoOpTracer" && !t.newExprIsNamedCached(node, ne, "NoOpTracer", noOpTracerTypeNames) {
		return
	}
	if t.hasAdjacentTestTraceInvariant(node, "LMAO_TEST_NOOP_TRACER") {
		return
	}
	t.vocabulary.addDiagnostic(
		"LMAO_TEST_NOOP_TRACER",
		string(t.file.FileName()),
		node.Pos(),
		"do not instantiate `NoOpTracer` in tests; wire an observable `TestTracer` and assert domain facts + structured `span-err` outcomes via `extractFacts` / `querySpan`",
	)
}

func (t *fileTransformer) checkNoOpTracerCallExpr(node *shimast.Node, call *shimast.CallExpression) {
	if call == nil || call.Expression == nil {
		return
	}
	name := leafIdentText(call.Expression)
	if name != "createNoOpTracer" {
		return
	}
	if t.hasAdjacentTestTraceInvariant(node, "LMAO_TEST_NOOP_TRACER") {
		return
	}
	t.vocabulary.addDiagnostic(
		"LMAO_TEST_NOOP_TRACER",
		string(t.file.FileName()),
		node.Pos(),
		"do not call `createNoOpTracer` in tests; wire an observable `TestTracer` and assert domain facts + structured `span-err` outcomes via `extractFacts` / `querySpan`",
	)
}

func (t *fileTransformer) checkNoOpTracerConstIdent(node *shimast.Node) {
	if shimast.NodeText(node) != "NOOP_TRACER" {
		return
	}
	parent := node.Parent
	if parent != nil {
		switch parent.Kind {
		case shimast.KindImportSpecifier,
			shimast.KindExportSpecifier,
			shimast.KindTypeReference,
			shimast.KindInterfaceDeclaration,
			shimast.KindTypeAliasDeclaration,
			shimast.KindClassDeclaration:
			return
		case shimast.KindVariableDeclaration:
			if parent.AsVariableDeclaration().Name() == node {
				return
			}
		case shimast.KindPropertyAccessExpression:
			if parent.AsPropertyAccessExpression().Name() == node {
				// handled when checking property access below or allow member access
			}
		}
	}
	if t.hasAdjacentTestTraceInvariant(node, "LMAO_TEST_NOOP_TRACER") {
		return
	}
	t.vocabulary.addDiagnostic(
		"LMAO_TEST_NOOP_TRACER",
		string(t.file.FileName()),
		node.Pos(),
		"do not use `NOOP_TRACER` in tests; wire an observable `TestTracer` and assert domain facts + structured `span-err` outcomes via `extractFacts` / `querySpan`",
	)
}

func leafIdentText(expr *shimast.Node) string {
	for expr != nil && expr.Kind == shimast.KindParenthesizedExpression {
		expr = expr.AsParenthesizedExpression().Expression
	}
	if expr == nil {
		return ""
	}
	if expr.Kind == shimast.KindIdentifier {
		return shimast.NodeText(expr)
	}
	if expr.Kind == shimast.KindPropertyAccessExpression {
		return shimast.NodeText(expr.AsPropertyAccessExpression().Name())
	}
	return ""
}

// checkThrowOverSpanErr flags `expect(() => fn(ctx, ...)).toThrow(...)` and
// `expect(fn(ctx, ...)).rejects.toThrow(...)` when `fn` takes an LMAO context.
func (t *fileTransformer) checkThrowOverSpanErr(node *shimast.Node, call *shimast.CallExpression) {
	if call == nil || call.Expression == nil || call.Expression.Kind != shimast.KindPropertyAccessExpression {
		return
	}
	pa := call.Expression.AsPropertyAccessExpression()
	methodName := shimast.NodeText(pa.Name())
	if methodName != "toThrow" && methodName != "toThrowError" {
		return
	}
	expectArg, negated := unwrapExpectChainArg(pa.Expression)
	if expectArg == nil || negated {
		return
	}
	if !t.exprCallsSpanContextFunction(expectArg) {
		return
	}
	if t.hasAdjacentTestTraceInvariant(node, "LMAO_TEST_THROW_OVER_SPAN_ERR") {
		return
	}
	t.vocabulary.addDiagnostic(
		"LMAO_TEST_THROW_OVER_SPAN_ERR",
		string(t.file.FileName()),
		node.Pos(),
		"do not assert `.toThrow(...)` on a `SpanContext`-bearing call; return explicit `ctx.err(CODE, details)` and assert structured `span-err` facts via `TestTracer` + `extractFacts` / `querySpan`",
	)
}

// unwrapExpectChainArg walks back from the receiver of `.toThrow()` (crossing
// `.rejects`, `.resolves`, or `.not`) to find the first argument of `expect(...)`.
func unwrapExpectChainArg(recv *shimast.Node) (arg *shimast.Node, negated bool) {
	cur := recv
	for cur != nil {
		switch cur.Kind {
		case shimast.KindParenthesizedExpression:
			cur = cur.AsParenthesizedExpression().Expression
		case shimast.KindPropertyAccessExpression:
			pa := cur.AsPropertyAccessExpression()
			prop := shimast.NodeText(pa.Name())
			if prop == "not" {
				negated = !negated
				cur = pa.Expression
				continue
			}
			if prop == "rejects" || prop == "resolves" {
				cur = pa.Expression
				continue
			}
			return nil, false
		case shimast.KindCallExpression:
			c := cur.AsCallExpression()
			if leafIdentText(c.Expression) == "expect" && c.Arguments != nil && len(c.Arguments.Nodes) > 0 {
				return c.Arguments.Nodes[0], negated
			}
			return nil, false
		default:
			return nil, false
		}
	}
	return nil, false
}

func (t *fileTransformer) exprCallsSpanContextFunction(root *shimast.Node) bool {
	found := false
	var visit func(*shimast.Node)
	visit = func(node *shimast.Node) {
		if node == nil || found {
			return
		}
		if node.Kind == shimast.KindCallExpression {
			if t.callTargetsSpanContext(node.AsCallExpression()) {
				found = true
				return
			}
		}
		node.ForEachChild(func(child *shimast.Node) bool {
			visit(child)
			return found
		})
	}
	visit(root)
	return found
}

func (t *fileTransformer) callTargetsSpanContext(call *shimast.CallExpression) bool {
	if call == nil || t.checker == nil {
		return false
	}
	// 1. Direct checker type of the first argument expression.
	if call.Arguments != nil && len(call.Arguments.Nodes) > 0 {
		argType := t.checker.GetTypeAtLocation(call.Arguments.Nodes[0])
		if argType != nil && isLmaoContextType(t.checker, argType) {
			return true
		}
	}
	// 2. Checker-resolved callee call signatures: first parameter is a SpanContext.
	if call.Expression != nil {
		calleeType := t.checker.GetTypeAtLocation(call.Expression)
		if calleeType != nil {
			for _, sig := range shimchecker.Checker_getSignaturesOfType(t.checker, calleeType, shimchecker.SignatureKindCall) {
				params := shimchecker.Signature_parameters(sig)
				if len(params) == 0 {
					continue
				}
				paramType := shimchecker.Checker_getTypeOfSymbol(t.checker, params[0])
				if paramType != nil && isLmaoContextType(t.checker, paramType) {
					return true
				}
			}
		}
	}
	return false
}

// checkUnobservedTestTracerBlock checks `test(..., () => { ... })` and
// `it(..., () => { ... })` blocks for `TestTracer` locals whose captured spans
// or buffers are never observed before the test exits.
func (t *fileTransformer) checkUnobservedTestTracerBlock(call *shimast.CallExpression) {
	if call == nil || call.Arguments == nil || len(call.Arguments.Nodes) < 2 {
		return
	}
	calleeName := leafIdentText(call.Expression)
	if calleeName != "test" && calleeName != "it" {
		return
	}
	// Find the callback function body (typically arg[1], or arg[0] for wrappers).
	var body *shimast.Node
	for _, arg := range call.Arguments.Nodes {
		switch arg.Kind {
		case shimast.KindArrowFunction:
			body = arg.AsArrowFunction().Body
		case shimast.KindFunctionExpression:
			body = arg.AsFunctionExpression().Body
		}
		if body != nil {
			break
		}
	}
	if body == nil {
		return
	}

	type tracerBinding struct {
		name     string
		declNode *shimast.Node
		nameNode *shimast.Node
		observed bool
	}
	var bindings []*tracerBinding
	byName := map[string]*tracerBinding{}

	// Pass 1: collect local TestTracer declarations in this test block.
	var collectDecls func(*shimast.Node)
	collectDecls = func(node *shimast.Node) {
		if node == nil {
			return
		}
		if node.Kind == shimast.KindVariableDeclaration {
			vd := node.AsVariableDeclaration()
			if vd.Initializer != nil && t.isTestTracerInit(vd.Initializer) {
				if vd.Name() != nil && vd.Name().Kind == shimast.KindIdentifier {
					name := shimast.NodeText(vd.Name())
					if name != "" && name != "_" {
						b := &tracerBinding{name: name, declNode: node, nameNode: vd.Name()}
						bindings = append(bindings, b)
						byName[name] = b
					}
				}
			}
		}
		node.ForEachChild(func(child *shimast.Node) bool {
			collectDecls(child)
			return false
		})
	}
	collectDecls(body)
	if len(bindings) == 0 {
		return
	}

	// Pass 2: check whether each TestTracer binding is observed (any property
	// read other than pure trace/span execution, or passed into an observer/helper).
	var scanUses func(*shimast.Node)
	scanUses = func(node *shimast.Node) {
		if node == nil {
			return
		}
		if node.Kind == shimast.KindIdentifier {
			name := shimast.NodeText(node)
			b := byName[name]
			if b != nil && node != b.nameNode && !b.observed {
				if isObservingTracerUse(node) {
					b.observed = true
				}
			}
		}
		node.ForEachChild(func(child *shimast.Node) bool {
			scanUses(child)
			return false
		})
	}
	scanUses(body)

	for _, b := range bindings {
		if b.observed {
			continue
		}
		if t.hasAdjacentTestTraceInvariant(b.declNode, "LMAO_TEST_UNOBSERVED_TRACER") {
			continue
		}
		t.vocabulary.addDiagnostic(
			"LMAO_TEST_UNOBSERVED_TRACER",
			string(t.file.FileName()),
			b.declNode.Pos(),
			"TestTracer binding `"+b.name+"` is never observed in this test; inspect its captured spans via `rootBuffers`, `extractFacts`, or `querySpan` and assert domain facts / `span-err` outcomes",
		)
	}
}

func (t *fileTransformer) isTestTracerInit(init *shimast.Node) bool {
	for init != nil && init.Kind == shimast.KindParenthesizedExpression {
		init = init.AsParenthesizedExpression().Expression
	}
	if init == nil {
		return false
	}
	if init.Kind == shimast.KindNewExpression {
		ne := init.AsNewExpression()
		if ne.Expression != nil && (leafIdentText(ne.Expression) == "TestTracer" || t.newExprIsNamedCached(init, ne, "TestTracer", testTracerTypeNames)) {
			return true
		}
	}
	if init.Kind == shimast.KindCallExpression {
		ce := init.AsCallExpression()
		if ce.Expression != nil && (leafIdentText(ce.Expression) == "createTestTracer" || t.callExprReturnsTestTracer(init, ce)) {
			return true
		}
	}
	return false
}

// isObservingTracerUse reports whether an identifier reference to a TestTracer
// binding reads its captured trace state or passes it to a helper/assertion
// (as opposed to only calling execution methods like `.trace(...)` / `.run(...)`).
func isObservingTracerUse(ident *shimast.Node) bool {
	parent := ident.Parent
	if parent == nil {
		return false
	}
	switch parent.Kind {
	case shimast.KindPropertyAccessExpression:
		pa := parent.AsPropertyAccessExpression()
		if pa.Expression != ident {
			return false
		}
		prop := shimast.NodeText(pa.Name())
		switch prop {
		case "trace", "run", "span", "startSpan", "withSpan", "close", "dispose", "reset", "clear":
			return false
		default:
			// Reading rootBuffers, spans, extractFacts, querySpan, flush, facts,
			// buffers, entries, etc. counts as observing the tracer.
			return true
		}
	case shimast.KindElementAccessExpression:
		return parent.AsElementAccessExpression().Expression == ident
	case shimast.KindCallExpression:
		// Passed as an argument to `extractFacts(tracer)`, `querySpan(tracer)`,
		// `expect(tracer)`, or a helper function.
		c := parent.AsCallExpression()
		if c.Arguments != nil {
			for _, arg := range c.Arguments.Nodes {
				if arg == ident {
					return true
				}
			}
		}
		return false
	case shimast.KindReturnStatement,
		shimast.KindShorthandPropertyAssignment,
		shimast.KindPropertyAssignment,
		shimast.KindArrayLiteralExpression,
		shimast.KindSpreadElement,
		shimast.KindBinaryExpression:
		return true
	default:
		return false
	}
}
