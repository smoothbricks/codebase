// Package antislop implements the native TypeScript-Go checker plugin for
// @smoothbricks/ttsc-lint-anti-slop.
//
// The plugin is strictly read-only: it implements driver.ProgramPlugin and
// driver.CheckingProgramPlugin without mutating any Program AST node. It walks
// non-declaration, non-node_modules SourceFiles using the live TypeScript-Go
// Checker to enforce:
//
//   - Core typed-ast-linter rules (9001..9010): NO-EXPLICIT-ANY,
//     NO-UNSAFE-TYPE-ASSERTION, CONSISTENT-TYPE-ASSERTIONS,
//     NO-NON-NULL-ASSERTION, NO-DEBUGGER, NO-VAR, NO-EVAL, NO-EMPTY-CATCH,
//     NO-RESTRICTED-GLOBALS, NO-TIMER-TEST-WAITS.
//   - Stratum I semantic rules (101..107): NO-ANY-OR-UNKNOWN-BAG,
//     NO-TYPIA-ON-OPEN-BAG, TYPE-LAUNDERING-FLOW, NO-KNOWN-VALUE-WIDENING,
//     NO-HANDROLLED-TYPEGUARD, HTS-UNBRANDED-BOUNDARY, NO-MANUAL-TAG-DISPATCH.
//   - Stratum VII convention-over-config rules (701..703):
//     SLOP-ENV-READ-OUTSIDE-CONFIG-BOUNDARY, SLOP-UNDECLARED-OR-ESCAPE-ENV-VAR,
//     SLOP-ENV-SPRAWL-PREFER-CONFIG-FILE.
//
// By design this plugin avoids duplicating formatting (tidy), bun:test focused
// or conditional test lints, single-file syntactic bun/no-cast-to-brand, or
// top-level module-scope bun/no-env-at-module-scope.
package antislop

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	shimast "github.com/microsoft/typescript-go/shim/ast"
	shimchecker "github.com/microsoft/typescript-go/shim/checker"
	shimscanner "github.com/microsoft/typescript-go/shim/scanner"
	"github.com/samchon/ttsc/packages/ttsc/driver"
)

// PluginName is the manifest name ttsc addresses this plugin by.
const PluginName = "@smoothbricks/ttsc-lint-anti-slop"

// PluginVersion is the semantic version of this plugin.
const PluginVersion = "0.1.0"

// Stable diagnostic rule codes and canonical IDs.
const (
	CodeNoExplicitAny         int32 = 9001
	CodeNoUnsafeTypeAssertion int32 = 9002
	CodeConsistentTypeAsserts int32 = 9003
	CodeNoNonNullAssertion    int32 = 9004
	CodeNoDebugger            int32 = 9005
	CodeNoVar                 int32 = 9006
	CodeNoEval                int32 = 9007
	CodeNoEmptyCatch          int32 = 9008
	CodeNoRestrictedGlobals   int32 = 9009
	CodeNoTimerTestWaits      int32 = 9010

	CodeNoAnyOrUnknownBag     int32 = 101
	CodeNoTypiaOnOpenBag      int32 = 102
	CodeTypeLaunderingFlow    int32 = 103
	CodeNoKnownValueWidening  int32 = 104
	CodeNoHandrolledTypeguard int32 = 105
	CodeHtsUnbrandedBoundary  int32 = 106
	CodeNoManualTagDispatch   int32 = 107

	CodeSlopEnvOutsideBoundary int32 = 701
	CodeSlopUndeclaredEnvVar   int32 = 702
	CodeSlopEnvSprawl          int32 = 703
)

const (
	RuleNoExplicitAny         = "NO-EXPLICIT-ANY"
	RuleNoUnsafeTypeAssertion = "NO-UNSAFE-TYPE-ASSERTION"
	RuleConsistentTypeAsserts = "CONSISTENT-TYPE-ASSERTIONS"
	RuleNoNonNullAssertion    = "NO-NON-NULL-ASSERTION"
	RuleNoDebugger            = "NO-DEBUGGER"
	RuleNoVar                 = "NO-VAR"
	RuleNoEval                = "NO-EVAL"
	RuleNoEmptyCatch          = "NO-EMPTY-CATCH"
	RuleNoRestrictedGlobals   = "NO-RESTRICTED-GLOBALS"
	RuleNoTimerTestWaits      = "NO-TIMER-TEST-WAITS"

	RuleNoAnyOrUnknownBag     = "NO-ANY-OR-UNKNOWN-BAG"
	RuleNoTypiaOnOpenBag      = "NO-TYPIA-ON-OPEN-BAG"
	RuleTypeLaunderingFlow    = "TYPE-LAUNDERING-FLOW"
	RuleNoKnownValueWidening  = "NO-KNOWN-VALUE-WIDENING"
	RuleNoHandrolledTypeguard = "NO-HANDROLLED-TYPEGUARD"
	RuleHtsUnbrandedBoundary  = "HTS-UNBRANDED-BOUNDARY"
	RuleNoManualTagDispatch   = "NO-MANUAL-TAG-DISPATCH"

	RuleSlopEnvOutsideBoundary = "SLOP-ENV-READ-OUTSIDE-CONFIG-BOUNDARY"
	RuleSlopUndeclaredEnvVar   = "SLOP-UNDECLARED-OR-ESCAPE-ENV-VAR"
	RuleSlopEnvSprawl          = "SLOP-ENV-SPRAWL-PREFER-CONFIG-FILE"
)

func init() {
	driver.RegisterPlugin(plugin{})
}

type plugin struct{}

var (
	_ driver.ProgramPlugin         = plugin{}
	_ driver.CheckingProgramPlugin = plugin{}
)

// Finding is one structured anti-slop violation located in a SourceFile.
type Finding struct {
	File    string
	Line    int
	Column  int
	Pos     int
	End     int
	Code    int32
	Rule    string
	Message string
	sf      *shimast.SourceFile
}

// String renders the finding in deterministic compiler-diagnostic format.
func (f Finding) String() string {
	return fmt.Sprintf("%s:%d:%d: [AS%04d] %s: %s", f.File, f.Line, f.Column, f.Code, f.Rule, f.Message)
}

// ToDriverDiagnostic converts a Finding into a rich ttsc driver.Diagnostic.
func (f Finding) ToDriverDiagnostic() driver.Diagnostic {
	return driver.NewLintDiagnostic(f.sf, f.Pos, f.End, f.Code, driver.SeverityError, fmt.Sprintf("%s: %s", f.Rule, f.Message))
}

// ApplyProgram runs the read-only anti-slop analysis and returns an error on any violation.
func (plugin) ApplyProgram(prog *driver.Program, ctx driver.PluginContext) error {
	if err := validateEntryConfig(ctx.Entry.Config); err != nil {
		return err
	}
	return Check(prog, ctx.Cwd)
}

// CheckProgram reports ApplyProgram's exact analysis outcome without mutating the Program.
func (plugin) CheckProgram(prog *driver.Program, ctx driver.PluginContext) error {
	if err := validateEntryConfig(ctx.Entry.Config); err != nil {
		return err
	}
	return Check(prog, ctx.Cwd)
}

// validateEntryConfig rejects unknown tsconfig plugin options deterministically.
func validateEntryConfig(config map[string]any) error {
	unsupported := ""
	for option := range config {
		if option == "transform" || option == "enabled" {
			continue
		}
		if unsupported == "" || option < unsupported {
			unsupported = option
		}
	}
	if unsupported != "" {
		return fmt.Errorf("AS0001 %s unsupported configuration option %q", PluginName, unsupported)
	}
	return nil
}

// Check analyzes prog and returns nil if clean or a formatted multi-line error listing all findings.
func Check(prog *driver.Program, cwd string) error {
	findings := AnalyzeProgram(prog, cwd)
	if len(findings) == 0 {
		return nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s reported %d anti-slop violation(s):\n", PluginName, len(findings))
	for _, f := range findings {
		b.WriteString(f.String())
		b.WriteByte('\n')
	}
	return fmt.Errorf("%s", strings.TrimRight(b.String(), "\n"))
}

// Diagnostics analyzes prog and returns rich driver.Diagnostic values.
func Diagnostics(prog *driver.Program, cwd string) []driver.Diagnostic {
	findings := AnalyzeProgram(prog, cwd)
	out := make([]driver.Diagnostic, len(findings))
	for i, f := range findings {
		out[i] = f.ToDriverDiagnostic()
	}
	return out
}

// AnalyzeProgram walks every non-declaration, non-node_modules SourceFile in prog
// using the real TypeScript-Go Checker and returns deterministically sorted Findings.
func AnalyzeProgram(prog *driver.Program, cwd string) []Finding {
	if prog == nil || prog.TSProgram == nil || prog.Checker == nil {
		return nil
	}
	// Collect non-declaration, non-ignored files in deterministic order.
	var files []*shimast.SourceFile
	for _, sf := range prog.TSProgram.SourceFiles() {
		if sf == nil || sf.IsDeclarationFile {
			continue
		}
		fileName := filepath.ToSlash(string(sf.FileName()))
		if isIgnoredFilePath(fileName) {
			continue
		}
		files = append(files, sf)
	}
	sort.Slice(files, func(i, j int) bool {
		return string(files[i].FileName()) < string(files[j].FileName())
	})

	a := &programAnalyzer{
		checker:       prog.Checker,
		cwd:           cwd,
		pkgEnvTracker: map[string]*packageEnvSprawl{},
		seenKeys:      map[string]struct{}{},
	}
	for _, sf := range files {
		a.analyzeFile(sf)
	}
	a.finalizeEnvSprawl()

	sort.Slice(a.findings, func(i, j int) bool {
		fi, fj := a.findings[i], a.findings[j]
		if fi.File != fj.File {
			return fi.File < fj.File
		}
		if fi.Line != fj.Line {
			return fi.Line < fj.Line
		}
		if fi.Column != fj.Column {
			return fi.Column < fj.Column
		}
		if fi.Code != fj.Code {
			return fi.Code < fj.Code
		}
		return fi.Message < fj.Message
	})
	return a.findings
}

type envReadRecord struct {
	key  string
	sf   *shimast.SourceFile
	node *shimast.Node
	rel  string
}

type packageEnvSprawl struct {
	seen  map[string]struct{}
	order []envReadRecord
}

type programAnalyzer struct {
	checker       *shimchecker.Checker
	cwd           string
	findings      []Finding
	seenKeys      map[string]struct{}
	pkgEnvTracker map[string]*packageEnvSprawl
}

func (a *programAnalyzer) relPath(sf *shimast.SourceFile) string {
	fileName := filepath.ToSlash(string(sf.FileName()))
	if a.cwd != "" {
		if rel, err := filepath.Rel(a.cwd, string(sf.FileName())); err == nil {
			relSlash := filepath.ToSlash(rel)
			if !strings.HasPrefix(relSlash, "..") {
				return relSlash
			}
		}
	}
	return fileName
}

func (a *programAnalyzer) report(sf *shimast.SourceFile, node *shimast.Node, code int32, rule, message string) {
	if sf == nil || node == nil {
		return
	}
	// Rule 702 (tool-binary / escape env var overrides) is NEVER suppressible.
	if code != CodeSlopUndeclaredEnvVar && hasInvariantComment(sf, node) {
		return
	}
	pos := nodeTokenStart(sf, node)
	end := node.End()
	if end < pos {
		end = pos
	}
	line0, col0 := shimscanner.GetECMALineAndByteOffsetOfPosition(sf, pos)
	line := line0 + 1
	col := col0 + 1
	rel := a.relPath(sf)
	dedupKey := fmt.Sprintf("%s:%d:%d:%d", rel, line, col, code)
	if _, exists := a.seenKeys[dedupKey]; exists {
		return
	}
	a.seenKeys[dedupKey] = struct{}{}
	a.findings = append(a.findings, Finding{
		File:    rel,
		Line:    line,
		Column:  col,
		Pos:     pos,
		End:     end,
		Code:    code,
		Rule:    rule,
		Message: message,
		sf:      sf,
	})
}

func nodeTokenStart(sf *shimast.SourceFile, node *shimast.Node) int {
	text := sf.Text()
	pos := node.Pos()
	if pos < 0 {
		pos = 0
	}
	if pos > len(text) {
		pos = len(text)
	}
	return shimscanner.SkipTrivia(text, pos)
}

func nodeText(sf *shimast.SourceFile, node *shimast.Node) string {
	if sf == nil || node == nil {
		return ""
	}
	text := sf.Text()
	start := nodeTokenStart(sf, node)
	end := node.End()
	if end < start {
		end = start
	}
	if end > len(text) {
		end = len(text)
	}
	return text[start:end]
}

// ============================================================================
// Comment & JSDoc Helpers (// invariant: <why> and @establish mints)
// ============================================================================

// hasInvariantComment walks up the ancestor chain checking same-line trailing
// comments and immediately preceding comment lines for `invariant: <non-empty reason>`.
func hasInvariantComment(sf *shimast.SourceFile, node *shimast.Node) bool {
	text := sf.Text()
	lines := strings.Split(text, "\n")
	cur := node
	for depth := 0; cur != nil && depth < 7; depth++ {
		if cur.Kind == shimast.KindSourceFile {
			break
		}
		startPos := nodeTokenStart(sf, cur)
		lineIdx := shimscanner.GetECMALineOfPosition(sf, startPos)
		if lineIdx >= 0 && lineIdx < len(lines) {
			if lineHasInvariantReason(lines[lineIdx]) {
				return true
			}
			// Walk upward through contiguous comment/blank-free lines immediately preceding cur.
			for prev := lineIdx - 1; prev >= 0; prev-- {
				trimmed := strings.TrimSpace(lines[prev])
				if trimmed == "" {
					break
				}
				if strings.HasPrefix(trimmed, "//") || strings.HasPrefix(trimmed, "/*") || strings.HasPrefix(trimmed, "*") || strings.HasSuffix(trimmed, "*/") {
					if lineHasInvariantReason(trimmed) {
						return true
					}
					continue
				}
				break
			}
		}
		// Stop walking up once we cross a full statement or declaration boundary.
		if isStatementOrDeclBoundary(cur.Kind) && depth > 0 {
			break
		}
		cur = cur.Parent
	}
	return false
}

func lineHasInvariantReason(line string) bool {
	// Must appear inside a comment (`//` or `/*` or `*`).
	commentPart := ""
	if idx := strings.Index(line, "//"); idx >= 0 {
		commentPart = line[idx+2:]
	} else if idx := strings.Index(line, "/*"); idx >= 0 {
		commentPart = line[idx+2:]
		if end := strings.Index(commentPart, "*/"); end >= 0 {
			commentPart = commentPart[:end]
		}
	} else if strings.HasPrefix(strings.TrimSpace(line), "*") {
		commentPart = strings.TrimPrefix(strings.TrimSpace(line), "*")
		if end := strings.Index(commentPart, "*/"); end >= 0 {
			commentPart = commentPart[:end]
		}
	} else {
		return false
	}
	lower := strings.ToLower(commentPart)
	idx := strings.Index(lower, "invariant:")
	if idx < 0 {
		return false
	}
	reason := strings.TrimSpace(commentPart[idx+len("invariant:"):])
	return len(reason) >= 2
}

func isStatementOrDeclBoundary(k shimast.Kind) bool {
	switch k {
	case shimast.KindVariableStatement,
		shimast.KindExpressionStatement,
		shimast.KindReturnStatement,
		shimast.KindIfStatement,
		shimast.KindFunctionDeclaration,
		shimast.KindMethodDeclaration,
		shimast.KindPropertyDeclaration,
		shimast.KindPropertySignature,
		shimast.KindTypeAliasDeclaration,
		shimast.KindInterfaceDeclaration,
		shimast.KindClassDeclaration,
		shimast.KindCatchClause:
		return true
	}
	return false
}

// isInEstablishMint reports whether node lives inside (or on) a declaration
// carrying an `@establish` JSDoc tag, or inside a dedicated Aspect/Validation mint package.
func isInEstablishMint(sf *shimast.SourceFile, relFile string, node *shimast.Node) bool {
	if isAspectOrValidationModule(relFile) {
		return true
	}
	text := sf.Text()
	lines := strings.Split(text, "\n")
	for cur := node; cur != nil && cur.Kind != shimast.KindSourceFile; cur = cur.Parent {
		switch cur.Kind {
		case shimast.KindFunctionDeclaration,
			shimast.KindMethodDeclaration,
			shimast.KindVariableStatement,
			shimast.KindVariableDeclaration,
			shimast.KindClassDeclaration,
			shimast.KindInterfaceDeclaration,
			shimast.KindTypeAliasDeclaration,
			shimast.KindArrowFunction,
			shimast.KindFunctionExpression:
			if hasEstablishTagAbove(sf, lines, cur) {
				return true
			}
		}
	}
	return false
}

func hasEstablishTagAbove(sf *shimast.SourceFile, lines []string, node *shimast.Node) bool {
	// Check raw trivia slice [node.Pos() : tokenStart] first — TypeScript-Go attaches JSDoc directly in leading trivia.
	text := sf.Text()
	rawPos := node.Pos()
	tokStart := nodeTokenStart(sf, node)
	if rawPos >= 0 && tokStart > rawPos && tokStart <= len(text) {
		if containsEstablishTag(text[rawPos:tokStart]) {
			return true
		}
	}
	// Also scan contiguous comment block directly above the node's token line.
	lineIdx := shimscanner.GetECMALineOfPosition(sf, tokStart)
	for prev := lineIdx - 1; prev >= 0 && prev >= lineIdx-20; prev-- {
		trimmed := strings.TrimSpace(lines[prev])
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "/**") || strings.HasPrefix(trimmed, "/*") || strings.HasPrefix(trimmed, "*") || strings.HasPrefix(trimmed, "//") || strings.HasSuffix(trimmed, "*/") {
			if containsEstablishTag(trimmed) {
				return true
			}
			continue
		}
		break
	}
	return false
}

func containsEstablishTag(s string) bool {
	idx := strings.Index(s, "@establish")
	if idx < 0 {
		return false
	}
	after := idx + len("@establish")
	if after >= len(s) {
		return true
	}
	ch := s[after]
	return !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-')
}

// ============================================================================
// Path & File Classification Helpers
// ============================================================================

func isIgnoredFilePath(slashPath string) bool {
	if strings.Contains(slashPath, "/node_modules/") || strings.HasPrefix(slashPath, "node_modules/") {
		return true
	}
	if strings.Contains(slashPath, "/dist/") || strings.Contains(slashPath, "/dist-") {
		return true
	}
	if strings.HasSuffix(slashPath, ".disabled.ts") {
		return true
	}
	if strings.Contains(slashPath, "packages/3-compiler/bend-emit/vendor/") {
		return true
	}
	return false
}

func isTypeScriptFile(relFile string) bool {
	return strings.HasSuffix(relFile, ".ts") ||
		strings.HasSuffix(relFile, ".tsx") ||
		strings.HasSuffix(relFile, ".mts") ||
		strings.HasSuffix(relFile, ".cts")
}

func isTestFile(relFile string) bool {
	return strings.HasSuffix(relFile, ".test.ts") ||
		strings.HasSuffix(relFile, ".test.tsx") ||
		strings.HasSuffix(relFile, ".spec.ts") ||
		strings.HasSuffix(relFile, ".spec.tsx") ||
		strings.Contains(relFile, "/__tests__/") ||
		strings.HasPrefix(relFile, "__tests__/")
}

func isAspectOrValidationModule(relFile string) bool {
	return strings.HasPrefix(relFile, "packages/1-base/aspects/") ||
		strings.HasPrefix(relFile, "packages/1-base/validation/") ||
		strings.Contains(relFile, "/packages/1-base/aspects/") ||
		strings.Contains(relFile, "/packages/1-base/validation/")
}

func isPureCoreLayerPath(slashPath string) bool {
	for _, seg := range []string{"1-base", "2-storage", "3-compiler", "5-engine"} {
		if strings.Contains(slashPath, "/"+seg+"/") || strings.HasPrefix(slashPath, seg+"/") || strings.HasPrefix(slashPath, "packages/"+seg+"/") {
			return true
		}
	}
	return false
}

func isAllowedEnvConfigBoundaryBase(filePath string) bool {
	base := filepath.Base(filePath)
	switch base {
	case "config.ts", "config.mts", "config.cts", "config.js",
		"cli.ts", "cli.mts", "cli.cts", "cli.js",
		"env.ts", "env.mts", "env.cts", "env.js",
		"main.ts", "main.mts", "main.cts", "main.js":
		return true
	}
	return false
}

func isStdlibOrExternalDecl(decl *shimast.Node) bool {
	if decl == nil {
		return false
	}
	sf := shimast.GetSourceFileOfNode(decl)
	if sf == nil {
		return false
	}
	p := filepath.ToSlash(string(sf.FileName()))
	return strings.Contains(p, "/typescript/lib/") ||
		strings.Contains(p, "/@types/") ||
		strings.Contains(p, "/node_modules/") ||
		strings.HasPrefix(p, "bundled:///") ||
		strings.HasSuffix(p, "/lib.es5.d.ts") ||
		strings.Contains(p, "/lib.es") ||
		strings.Contains(p, "/lib.dom")
}

func nearestPackageDir(filePath string, fallback string) string {
	dir := filepath.Dir(filePath)
	for {
		if _, err := os.Stat(filepath.Join(dir, "package.json")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	if fallback != "" {
		return fallback
	}
	return filepath.Dir(filePath)
}

// ============================================================================
// Symbol Provenance Tracker for Stratum I Rule 103 (TYPE-LAUNDERING-FLOW)
// ============================================================================

type launderKind uint8

const (
	launderNone launderKind = iota
	launderWidenedFromConcrete
	launderJsonParse
	launderOpenBagRead
)

func (k launderKind) label() string {
	switch k {
	case launderWidenedFromConcrete:
		return "widened-flow"
	case launderJsonParse:
		return "json-parse-flow"
	case launderOpenBagRead:
		return "open-bag-flow"
	default:
		return "laundered-flow"
	}
}

type launderEdge struct {
	target *shimast.Symbol
	source *shimast.Symbol
}

// buildLaunderProvenance computes symbol-linked SSA provenance across multi-statement
// widen-then-assert, JSON.parse, and open-bag read chains inside a SourceFile.
func buildLaunderProvenance(chk *shimchecker.Checker, sf *shimast.SourceFile) map[*shimast.Symbol]launderKind {
	origins := map[*shimast.Symbol]launderKind{}
	var edges []launderEdge

	recordFromExpr := func(lhsSym *shimast.Symbol, lhsDeclaredType *shimchecker.Type, rhs *shimast.Node) {
		if lhsSym == nil || rhs == nil {
			return
		}
		rhsUnwrapped := unwrapParens(rhs)

		// 1. Direct JSON.parse(...) initializer or assignment
		if isJsonParseCall(rhsUnwrapped) {
			origins[lhsSym] = launderJsonParse
			return
		}
		// 2. Explicit `concrete as unknown`
		if rhsUnwrapped.Kind == shimast.KindAsExpression {
			asExpr := rhsUnwrapped.AsAsExpression()
			targetT := chk.GetTypeFromTypeNode(asExpr.Type)
			srcT := chk.GetTypeAtLocation(asExpr.Expression)
			if targetT != nil && (targetT.Flags()&shimchecker.TypeFlagsUnknown) != 0 && isConcreteNonTopType(srcT) {
				origins[lhsSym] = launderWidenedFromConcrete
				return
			}
		}
		// 3. Direct read from a checker-resolved open bag (`bag[k]`, `bag.prop`, `map.get(k)`)
		if isOpenBagReadExpr(chk, rhsUnwrapped) {
			origins[lhsSym] = launderOpenBagRead
			return
		}
		// 4. Widening concrete expression into `unknown` / `any` variable annotation
		if lhsDeclaredType != nil && (lhsDeclaredType.Flags()&shimchecker.TypeFlagsAnyOrUnknown) != 0 {
			rhsType := chk.GetTypeAtLocation(rhsUnwrapped)
			if isConcreteNonTopType(rhsType) {
				origins[lhsSym] = launderWidenedFromConcrete
				return
			}
		}
		// 5. Propagation edge (`const v = u`, `w = v`)
		if rhsUnwrapped.Kind == shimast.KindIdentifier {
			if rhsSym := chk.GetSymbolAtLocation(rhsUnwrapped); rhsSym != nil {
				edges = append(edges, launderEdge{target: lhsSym, source: rhsSym})
			}
		}
	}

	var walk func(n *shimast.Node)
	walk = func(n *shimast.Node) {
		if n == nil {
			return
		}
		switch n.Kind {
		case shimast.KindVariableDeclaration:
			vd := n.AsVariableDeclaration()
			if vd.Initializer != nil {
				name := vd.Name()
				if name != nil && name.Kind == shimast.KindIdentifier {
					sym := chk.GetSymbolAtLocation(name)
					var declType *shimchecker.Type
					if vd.Type != nil {
						declType = chk.GetTypeFromTypeNode(vd.Type)
					}
					recordFromExpr(sym, declType, vd.Initializer)
				} else if name != nil && name.Kind == shimast.KindObjectBindingPattern {
					// Destructuring from an open bag or JSON.parse: `const { a } = bag;`
					initUnwrapped := unwrapParens(vd.Initializer)
					var srcKind launderKind
					if isJsonParseCall(initUnwrapped) {
						srcKind = launderJsonParse
					} else if initT := chk.GetTypeAtLocation(initUnwrapped); initT != nil && isDirectOpenBagType(chk, initT) {
						srcKind = launderOpenBagRead
					}
					if srcKind != launderNone {
						bp := name.AsBindingPattern()
						if bp.Elements != nil {
							for _, elem := range bp.Elements.Nodes {
								be := elem.AsBindingElement()
								if be != nil && be.Name() != nil && be.Name().Kind == shimast.KindIdentifier {
									if elemSym := chk.GetSymbolAtLocation(be.Name()); elemSym != nil {
										origins[elemSym] = srcKind
									}
								}
							}
						}
					}
				}
			}
		case shimast.KindBinaryExpression:
			be := n.AsBinaryExpression()
			if be.OperatorToken != nil && be.OperatorToken.Kind == shimast.KindEqualsToken {
				lhs := unwrapParens(be.Left)
				if lhs.Kind == shimast.KindIdentifier {
					lhsSym := chk.GetSymbolAtLocation(lhs)
					var lhsType *shimchecker.Type
					if lhsSym != nil {
						lhsType = chk.GetTypeOfSymbolAtLocation(lhsSym, lhs)
					}
					recordFromExpr(lhsSym, lhsType, be.Right)
				}
			}
		}
		n.ForEachChild(func(child *shimast.Node) bool {
			walk(child)
			return false
		})
	}
	walk(sf.AsNode())

	// Fixed-point propagation along copy edges (`const u: unknown = concrete; const v = u; const w = v;`).
	for pass := 0; pass < 8; pass++ {
		changed := false
		for _, e := range edges {
			if _, already := origins[e.target]; already {
				continue
			}
			if srcKind, ok := origins[e.source]; ok {
				origins[e.target] = srcKind
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	return origins
}

func isConcreteNonTopType(t *shimchecker.Type) bool {
	if t == nil {
		return false
	}
	flags := t.Flags()
	if (flags & (shimchecker.TypeFlagsAny | shimchecker.TypeFlagsUnknown | shimchecker.TypeFlagsNever | shimchecker.TypeFlagsVoid | shimchecker.TypeFlagsNull | shimchecker.TypeFlagsUndefined | shimchecker.TypeFlagsTypeParameter)) != 0 {
		return false
	}
	return true
}

func isJsonParseCall(expr *shimast.Node) bool {
	if expr == nil || expr.Kind != shimast.KindCallExpression {
		return false
	}
	ce := expr.AsCallExpression()
	if ce.Expression == nil || ce.Expression.Kind != shimast.KindPropertyAccessExpression {
		return false
	}
	pa := ce.Expression.AsPropertyAccessExpression()
	return pa.Expression != nil &&
		pa.Expression.Kind == shimast.KindIdentifier &&
		pa.Expression.AsIdentifier().Text == "JSON" &&
		pa.Name() != nil &&
		pa.Name().Text() == "parse"
}

func isOpenBagReadExpr(chk *shimchecker.Checker, expr *shimast.Node) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case shimast.KindElementAccessExpression:
		ea := expr.AsElementAccessExpression()
		objT := chk.GetTypeAtLocation(ea.Expression)
		return objT != nil && isDirectOpenBagType(chk, objT)
	case shimast.KindPropertyAccessExpression:
		pa := expr.AsPropertyAccessExpression()
		objT := chk.GetTypeAtLocation(pa.Expression)
		return objT != nil && isDirectOpenBagType(chk, objT)
	case shimast.KindCallExpression:
		ce := expr.AsCallExpression()
		if ce.Expression != nil && ce.Expression.Kind == shimast.KindPropertyAccessExpression {
			pa := ce.Expression.AsPropertyAccessExpression()
			if pa.Name() != nil && pa.Name().Text() == "get" {
				recvT := chk.GetTypeAtLocation(pa.Expression)
				return recvT != nil && isOpenMapType(chk, recvT)
			}
		}
	}
	return false
}

// ============================================================================
// Checker-Backed Semantic Type Analysis (Rules 101, 102, 104, 106, 9002)
// ============================================================================

func isDirectOpenBagType(chk *shimchecker.Checker, t *shimchecker.Type) bool {
	if t == nil {
		return false
	}
	for _, info := range chk.GetIndexInfosOfType(t) {
		if info == nil || info.KeyType() == nil || info.ValueType() == nil {
			continue
		}
		if (info.KeyType().Flags()&shimchecker.TypeFlagsString) != 0 &&
			(info.ValueType().Flags()&shimchecker.TypeFlagsAnyOrUnknown) != 0 {
			return true
		}
	}
	return isOpenMapType(chk, t)
}

func isOpenMapType(chk *shimchecker.Checker, t *shimchecker.Type) bool {
	if t == nil {
		return false
	}
	sym := t.Symbol()
	if sym == nil {
		sym = shimchecker.Type_getTypeNameSymbol(t)
	}
	if sym == nil {
		return false
	}
	name := shimast.SymbolNameOf(sym)
	if name != "Map" && name != "ReadonlyMap" {
		return false
	}
	args := chk.GetTypeArguments(t)
	if len(args) < 2 || args[1] == nil {
		return false
	}
	return (args[1].Flags() & shimchecker.TypeFlagsAnyOrUnknown) != 0
}

// describeOpenBagType recursively chases cross-file type aliases, generic wrappers,
// unions, intersections, arrays/tuples, index signatures, Maps, and object properties.
// When allowBareUnknown is false (Rule 102 Typia), bare `unknown` is rejected too;
// when allowBareUnknown is true (Rule 101 general types), bare `unknown` is permitted
// at boundary parameters while `any`, `Record<string, any|unknown>`, `{ [k: string]: any|unknown }`,
// and `Map<string, any|unknown>` are rejected everywhere.
func describeOpenBagType(chk *shimchecker.Checker, t *shimchecker.Type, allowBareUnknown bool, seen map[*shimchecker.Type]bool, depth int) string {
	if t == nil || depth > 8 || seen[t] {
		return ""
	}
	seen[t] = true

	flags := t.Flags()
	if (flags & shimchecker.TypeFlagsAny) != 0 {
		return "any"
	}
	if !allowBareUnknown && (flags&shimchecker.TypeFlagsUnknown) != 0 {
		return "unknown"
	}

	// Unions & intersections (e.g., `Good | Record<string, unknown>`, `A & { [k: string]: any }`)
	if t.IsUnion() || t.IsIntersection() {
		for _, member := range t.Types() {
			if hit := describeOpenBagType(chk, member, allowBareUnknown, seen, depth+1); hit != "" {
				return hit
			}
		}
		return ""
	}

	// String index signatures (`Record<string, any|unknown>`, `{ [k: string]: any|unknown }`, Readonly/Partial wrappers)
	for _, info := range chk.GetIndexInfosOfType(t) {
		if info == nil || info.KeyType() == nil || info.ValueType() == nil {
			continue
		}
		if (info.KeyType().Flags() & shimchecker.TypeFlagsString) != 0 {
			vf := info.ValueType().Flags()
			if (vf & shimchecker.TypeFlagsAny) != 0 {
				return "open string index signature with any"
			}
			if (vf & shimchecker.TypeFlagsUnknown) != 0 {
				return "open string index signature with unknown"
			}
			if hit := describeOpenBagType(chk, info.ValueType(), allowBareUnknown, seen, depth+1); hit != "" {
				return "open string index signature containing " + hit
			}
		}
	}

	// Arrays and tuples
	if chk.IsArrayType(t) || shimchecker.IsTupleType(t) {
		for _, arg := range chk.GetTypeArguments(t) {
			if hit := describeOpenBagType(chk, arg, allowBareUnknown, seen, depth+1); hit != "" {
				return hit
			}
		}
		return ""
	}

	// Function/callable types: do not recurse into call signatures here (parameters/returns are checked at their own declarations).
	if len(chk.GetSignaturesOfType(t, shimchecker.SignatureKindCall)) > 0 {
		return ""
	}

	sym := t.Symbol()
	if sym == nil {
		sym = shimchecker.Type_getTypeNameSymbol(t)
	}
	symName := ""
	if sym != nil {
		symName = shimast.SymbolNameOf(sym)
	}

	// Skip opaque built-in objects
	switch symName {
	case "Date", "RegExp", "Uint8Array", "Int8Array", "Uint16Array", "Uint32Array", "Float32Array", "Float64Array",
		"ArrayBuffer", "SharedArrayBuffer", "DataView", "Function", "Error", "URL":
		return ""
	case "Promise", "PromiseLike", "Set", "ReadonlySet":
		for _, arg := range chk.GetTypeArguments(t) {
			if hit := describeOpenBagType(chk, arg, allowBareUnknown, seen, depth+1); hit != "" {
				return symName + "<" + hit + ">"
			}
		}
		return ""
	case "Map", "ReadonlyMap":
		args := chk.GetTypeArguments(t)
		if len(args) >= 2 {
			val := args[1]
			if val != nil {
				if (val.Flags() & shimchecker.TypeFlagsAny) != 0 {
					return symName + "<..., any>"
				}
				if (val.Flags() & shimchecker.TypeFlagsUnknown) != 0 {
					return symName + "<..., unknown>"
				}
				if hit := describeOpenBagType(chk, val, allowBareUnknown, seen, depth+1); hit != "" {
					return symName + "<..., " + hit + ">"
				}
			}
		}
		return ""
	}

	// Check object properties (skipping stdlib/node_modules declarations).
	if (flags & shimchecker.TypeFlagsObject) != 0 {
		for _, prop := range chk.GetPropertiesOfType(t) {
			if prop == nil {
				continue
			}
			var decl *shimast.Node
			if prop.ValueDeclaration != nil {
				decl = prop.ValueDeclaration
			} else if len(prop.Declarations) > 0 {
				decl = prop.Declarations[0]
			}
			if decl == nil || isStdlibOrExternalDecl(decl) {
				continue
			}
			propType := chk.GetTypeOfSymbolAtLocation(prop, decl)
			if hit := describeOpenBagType(chk, propType, allowBareUnknown, seen, depth+1); hit != "" {
				return fmt.Sprintf("property %q contains %s", shimast.SymbolNameOf(prop), hit)
			}
		}
	}

	return ""
}

// hasNominalBrand checks if a type is nominally branded (e.g. `string & { readonly __brand: 'Port' }`
// or `number & { readonly [BrandSym]: 'DurationMs' }`).
func hasNominalBrand(chk *shimchecker.Checker, t *shimchecker.Type) bool {
	if t == nil {
		return false
	}
	if t.IsIntersection() {
		for _, member := range t.Types() {
			if member == nil {
				continue
			}
			if (member.Flags() & shimchecker.TypeFlagsObject) != 0 {
				for _, prop := range chk.GetPropertiesOfType(member) {
					if prop == nil {
						continue
					}
					name := shimast.SymbolNameOf(prop)
					if strings.Contains(strings.ToLower(name), "brand") ||
						strings.HasPrefix(name, "__@") ||
						strings.HasPrefix(name, "__") ||
						strings.HasPrefix(name, "_tag") {
						return true
					}
				}
			}
		}
	}
	return false
}

// unbrandedBoundaryPrimitive returns the bare primitive description ("string", "number", or "Uint8Array")
// if t is an unbranded primitive (after stripping undefined/null optionality), or "" if properly branded/structured.
func unbrandedBoundaryPrimitive(chk *shimchecker.Checker, t *shimchecker.Type) string {
	if t == nil {
		return ""
	}
	if hasNominalBrand(chk, t) {
		return ""
	}
	if t.IsUnion() {
		var nonNullish []*shimchecker.Type
		for _, m := range t.Types() {
			if m == nil {
				continue
			}
			if (m.Flags() & (shimchecker.TypeFlagsUndefined | shimchecker.TypeFlagsNull | shimchecker.TypeFlagsVoid)) != 0 {
				continue
			}
			nonNullish = append(nonNullish, m)
		}
		if len(nonNullish) == 1 {
			return unbrandedBoundaryPrimitive(chk, nonNullish[0])
		}
		return ""
	}
	flags := t.Flags()
	// Bare `string` (not literal, not branded intersection)
	if flags == shimchecker.TypeFlagsString {
		return "string"
	}
	// Bare `number` (not literal, not branded intersection)
	if flags == shimchecker.TypeFlagsNumber {
		return "number"
	}
	// Bare `Uint8Array` (not branded intersection)
	if (flags&shimchecker.TypeFlagsObject) != 0 && !t.IsIntersection() {
		sym := t.Symbol()
		if sym == nil {
			sym = shimchecker.Type_getTypeNameSymbol(t)
		}
		if sym != nil && shimast.SymbolNameOf(sym) == "Uint8Array" {
			return "Uint8Array"
		}
	}
	return ""
}

type boundaryHint struct {
	expectedPrimitives map[string]bool
	aspectSuggestion   string
}

var exactBoundaryHints = map[string]boundaryHint{
	"port":       {expectedPrimitives: map[string]bool{"number": true}, aspectSuggestion: "NetworkPort"},
	"durationMs": {expectedPrimitives: map[string]bool{"number": true}, aspectSuggestion: "DurationMs"},
	"byteCount":  {expectedPrimitives: map[string]bool{"number": true}, aspectSuggestion: "ByteCount"},
	"jwtToken":   {expectedPrimitives: map[string]bool{"string": true}, aspectSuggestion: "JwtToken"},
	"blake3Hex":  {expectedPrimitives: map[string]bool{"string": true}, aspectSuggestion: "Blake3Hex"},
	"sha256Hex":  {expectedPrimitives: map[string]bool{"string": true}, aspectSuggestion: "Sha256Hex"},
}

func matchUnbrandedBoundaryHint(name string) (boundaryHint, bool) {
	if h, ok := exactBoundaryHints[name]; ok {
		return h, true
	}
	if len(name) > len("Path") && strings.HasSuffix(name, "Path") {
		return boundaryHint{
			expectedPrimitives: map[string]bool{"string": true},
			aspectSuggestion:   "BrandedPath",
		}, true
	}
	if name == "digest" || (len(name) > len("Digest") && strings.HasSuffix(name, "Digest")) {
		return boundaryHint{
			expectedPrimitives: map[string]bool{"string": true, "Uint8Array": true},
			aspectSuggestion:   "BrandedDigest",
		}, true
	}
	if name == "url" || (len(name) > len("Url") && (strings.HasSuffix(name, "Url") || strings.HasSuffix(name, "URL"))) {
		return boundaryHint{
			expectedPrimitives: map[string]bool{"string": true},
			aspectSuggestion:   "BrandedUrl",
		}, true
	}
	return boundaryHint{}, false
}

// ============================================================================
// Per-File AST + Checker Walker
// ============================================================================

var restrictedGlobals = map[string]string{
	"isNaN":      "Use Number.isNaN instead.",
	"isFinite":   "Use Number.isFinite instead.",
	"parseInt":   "Use Number.parseInt instead.",
	"parseFloat": "Use Number.parseFloat instead.",
}

var bannedManualNarrowingNames = map[string]bool{
	"isRecord":      true,
	"isPlainRecord": true,
	"asRecord":      true,
	"asObj":         true,
	"asStr":         true,
	"reqStr":        true,
	"optStr":        true,
}

var envGlobalIdentifiers = map[string]bool{
	"process":    true,
	"window":     true,
	"globalThis": true,
	"global":     true,
	"Bun":        true,
	"Deno":       true,
	"document":   true,
	"navigator":  true,
	"self":       true,
}

func (a *programAnalyzer) analyzeFile(sf *shimast.SourceFile) {
	relFile := a.relPath(sf)
	isTs := isTypeScriptFile(relFile)
	isTest := isTestFile(relFile)
	pkgDir := nearestPackageDir(string(sf.FileName()), a.cwd)

	// Precompute SSA symbol provenance for Stratum I Rule 103 (TYPE-LAUNDERING-FLOW).
	var launderOrigins map[*shimast.Symbol]launderKind
	if isTs {
		launderOrigins = buildLaunderProvenance(a.checker, sf)
	}

	var visit func(node *shimast.Node, fnDepth int)
	visit = func(node *shimast.Node, fnDepth int) {
		if node == nil {
			return
		}

		// Track function/method body depth for Stratum VII Rule 701 (do not duplicate top-level bun/no-env-at-module-scope).
		childFnDepth := fnDepth
		if isFunctionLikeBodyOwner(node.Kind) {
			childFnDepth = fnDepth + 1
		}

		// --- Core JS/TS hygiene rules (9005..9009) ---
		switch node.Kind {
		case shimast.KindDebuggerStatement:
			a.report(sf, node, CodeNoDebugger, RuleNoDebugger, "remove debugger statement.")

		case shimast.KindVariableDeclarationList:
			if (node.Flags&(shimast.NodeFlagsLet|shimast.NodeFlagsConst|shimast.NodeFlagsUsing|shimast.NodeFlagsAwaitUsing)) == 0 &&
				!isAmbientDeclaration(node) {
				a.report(sf, node, CodeNoVar, RuleNoVar, "use const or let instead of var.")
			}

		case shimast.KindCatchClause:
			cc := node.AsCatchClause()
			if cc.Block != nil {
				blk := cc.Block.AsBlock()
				if blk != nil && (blk.Statements == nil || len(blk.Statements.Nodes) == 0) {
					txt := nodeText(sf, cc.Block)
					if !strings.Contains(txt, "//") && !strings.Contains(txt, "/*") {
						a.report(sf, cc.Block, CodeNoEmptyCatch, RuleNoEmptyCatch, "empty catch block swallows errors silently.")
					}
				}
			}

		case shimast.KindCallExpression:
			ce := node.AsCallExpression()
			a.checkCallExpression(sf, relFile, isTs, isTest, ce)

		case shimast.KindNewExpression:
			if isTs {
				ne := node.AsNewExpression()
				a.checkKnownValueWideningOnCall(sf, relFile, node, ne.Expression, ne.Arguments)
			}
		}

		// --- Stratum VII Env Reads (701..703) ---
		a.checkEnvReadNode(sf, relFile, isTest, pkgDir, node, fnDepth)

		// --- TypeScript Semantic Rules ---
		if isTs {
			a.checkTypeScriptNode(sf, relFile, node, launderOrigins)
		}

		// --- Stratum I Rule 107: NO-MANUAL-TAG-DISPATCH ---
		if node.Kind == shimast.KindIfStatement {
			a.checkManualTagDispatch(sf, node)
		}

		// --- Stratum I Rule 105: `typeof x === 'object' && x !== null` ---
		if isTs && node.Kind == shimast.KindBinaryExpression && !isInEstablishMint(sf, relFile, node) {
			a.checkObjectNotNullProbe(sf, node)
		}

		node.ForEachChild(func(child *shimast.Node) bool {
			visit(child, childFnDepth)
			return false
		})
	}

	visit(sf.AsNode(), 0)
}

func isFunctionLikeBodyOwner(k shimast.Kind) bool {
	switch k {
	case shimast.KindFunctionDeclaration,
		shimast.KindFunctionExpression,
		shimast.KindArrowFunction,
		shimast.KindMethodDeclaration,
		shimast.KindConstructor,
		shimast.KindGetAccessor,
		shimast.KindSetAccessor,
		shimast.KindClassStaticBlockDeclaration:
		return true
	}
	return false
}

func isAmbientDeclaration(node *shimast.Node) bool {
	for cur := node; cur != nil; cur = cur.Parent {
		if (cur.Flags & shimast.NodeFlagsAmbient) != 0 {
			return true
		}
		if (cur.ModifierFlags() & shimast.ModifierFlagsAmbient) != 0 {
			return true
		}
	}
	return false
}

func isExportedDeclaration(node *shimast.Node) bool {
	if node == nil {
		return false
	}
	if (node.ModifierFlags() & shimast.ModifierFlagsExport) != 0 {
		return true
	}
	if node.Parent != nil && node.Parent.Kind == shimast.KindVariableDeclarationList &&
		node.Parent.Parent != nil && node.Parent.Parent.Kind == shimast.KindVariableStatement {
		return (node.Parent.Parent.ModifierFlags() & shimast.ModifierFlagsExport) != 0
	}
	return false
}

func unwrapParens(node *shimast.Node) *shimast.Node {
	cur := node
	for cur != nil && cur.Kind == shimast.KindParenthesizedExpression {
		cur = cur.AsParenthesizedExpression().Expression
	}
	return cur
}

func isConstAssertion(asExpr *shimast.AsExpression) bool {
	if asExpr == nil || asExpr.Type == nil {
		return false
	}
	if asExpr.Type.Kind == shimast.KindTypeReference {
		tr := asExpr.Type.AsTypeReferenceNode()
		return tr.TypeName != nil && tr.TypeName.Kind == shimast.KindIdentifier && tr.TypeName.AsIdentifier().Text == "const"
	}
	return false
}

// ============================================================================
// Call Expression Checks (NO-EVAL, NO-RESTRICTED-GLOBALS, NO-TIMER-TEST-WAITS,
// NO-TYPIA-ON-OPEN-BAG, NO-HANDROLLED-TYPEGUARD, NO-KNOWN-VALUE-WIDENING)
// ============================================================================

func (a *programAnalyzer) checkCallExpression(sf *shimast.SourceFile, relFile string, isTs, isTest bool, ce *shimast.CallExpression) {
	if ce == nil || ce.Expression == nil {
		return
	}
	callee := unwrapParens(ce.Expression)

	// NO-EVAL & NO-RESTRICTED-GLOBALS & banned manual narrowing helper calls
	if callee.Kind == shimast.KindIdentifier {
		name := callee.AsIdentifier().Text
		if name == "eval" {
			a.report(sf, callee, CodeNoEval, RuleNoEval, "eval() is forbidden.")
		} else if hint, ok := restrictedGlobals[name]; ok {
			sym := a.checker.GetSymbolAtLocation(callee)
			isGlobal := sym == nil || len(sym.Declarations) == 0 || isStdlibOrExternalDecl(sym.Declarations[0])
			if isGlobal {
				a.report(sf, callee, CodeNoRestrictedGlobals, RuleNoRestrictedGlobals, hint)
			}
		} else if isTs && bannedManualNarrowingNames[name] && !isInEstablishMint(sf, relFile, ce.AsNode()) {
			a.report(sf, callee, CodeNoHandrolledTypeguard, RuleNoHandrolledTypeguard,
				fmt.Sprintf("calling manual narrowing helper %q is banned; validate once at the boundary with Typia.", name))
		}
	} else if callee.Kind == shimast.KindPropertyAccessExpression {
		pa := callee.AsPropertyAccessExpression()
		if pa.Expression != nil && pa.Expression.Kind == shimast.KindIdentifier && pa.Name() != nil {
			recv := pa.Expression.AsIdentifier().Text
			prop := pa.Name().Text()
			if (recv == "globalThis" || recv == "window") && prop == "eval" {
				a.report(sf, callee, CodeNoEval, RuleNoEval, "eval() is forbidden.")
			}
		}
	}

	// NO-TIMER-TEST-WAITS (9010) in *.test.ts
	if isTest {
		calleeText := nodeText(sf, callee)
		if calleeText == "setTimeout" || calleeText == "setInterval" || calleeText == "Bun.sleep" {
			a.report(sf, callee, CodeNoTimerTestWaits, RuleNoTimerTestWaits,
				fmt.Sprintf("%q is banned in tests; advance on readiness/completion signals or an injected clock.", calleeText))
		} else if callee.Kind == shimast.KindPropertyAccessExpression {
			pa := callee.AsPropertyAccessExpression()
			if pa.Name() != nil && (pa.Name().Text() == "toBeLessThan" || pa.Name().Text() == "toBeLessThanOrEqual") &&
				pa.Expression != nil && pa.Expression.Kind == shimast.KindCallExpression {
				inner := pa.Expression.AsCallExpression()
				if inner.Expression != nil && inner.Expression.Kind == shimast.KindIdentifier &&
					inner.Expression.AsIdentifier().Text == "expect" &&
					inner.Arguments != nil && len(inner.Arguments.Nodes) > 0 {
					subj := nodeText(sf, inner.Arguments.Nodes[0])
					if looksLikeWallClockExpr(subj) {
						a.report(sf, ce.AsNode(), CodeNoTimerTestWaits, RuleNoTimerTestWaits,
							"bare wall-clock performance assertions are banned inside parallel tests; use deterministic op counts or Class 3 benchmarks.")
					}
				}
			}
		}
	}

	// NO-TYPIA-ON-OPEN-BAG (102)
	if isTs {
		if typiaLabel, ok := matchTypiaOrJsonStsCall(ce); ok {
			if ce.TypeArguments != nil && len(ce.TypeArguments.Nodes) > 0 {
				targetArg := ce.TypeArguments.Nodes[0]
				resolved := a.checker.GetTypeFromTypeNode(targetArg)
				if reason := describeOpenBagType(a.checker, resolved, false, map[*shimchecker.Type]bool{}, 0); reason != "" {
					a.report(sf, ce.AsNode(), CodeNoTypiaOnOpenBag, RuleNoTypiaOnOpenBag,
						fmt.Sprintf("%s<%s> validates an open/untyped schema (%s); declare a closed concrete interface.", typiaLabel, nodeText(sf, targetArg), reason))
				}
			}
		}

		// NO-KNOWN-VALUE-WIDENING (104)
		a.checkKnownValueWideningOnCall(sf, relFile, ce.AsNode(), ce.Expression, ce.Arguments)
	}
}

func looksLikeWallClockExpr(s string) bool {
	for _, tok := range []string{"elapsed", "durationMs", "wallClock", "latencyMs", "performance.now()", "Date.now()"} {
		if strings.Contains(s, tok) {
			return true
		}
	}
	return false
}

var typiaMethods = map[string]bool{
	"is": true, "createIs": true,
	"assert": true, "createAssert": true,
	"validate": true, "createValidate": true,
	"equals": true, "createEquals": true,
	"assertEquals": true, "createAssertEquals": true,
	"validateEquals": true, "createValidateEquals": true,
	"parse": true, "createParse": true,
	"isParse": true, "createIsParse": true,
	"assertParse": true, "createAssertParse": true,
	"validateParse": true, "createValidateParse": true,
	"stringify": true, "createStringify": true,
	"assertStringify": true, "createAssertStringify": true,
	"isStringify": true, "createIsStringify": true,
	"validateStringify": true, "createValidateStringify": true,
}

func matchTypiaOrJsonStsCall(ce *shimast.CallExpression) (string, bool) {
	expr := unwrapParens(ce.Expression)
	if expr == nil {
		return "", false
	}
	if expr.Kind == shimast.KindIdentifier && expr.AsIdentifier().Text == "jsonStsCreateIsParse" {
		return "jsonStsCreateIsParse", true
	}
	if expr.Kind != shimast.KindPropertyAccessExpression {
		return "", false
	}
	pa := expr.AsPropertyAccessExpression()
	if pa.Name() == nil {
		return "", false
	}
	method := pa.Name().Text()
	if method == "jsonStsCreateIsParse" {
		return "jsonStsCreateIsParse", true
	}
	if !typiaMethods[method] {
		return "", false
	}
	if pa.Expression != nil && pa.Expression.Kind == shimast.KindIdentifier && pa.Expression.AsIdentifier().Text == "typia" {
		return "typia." + method, true
	}
	if pa.Expression != nil && pa.Expression.Kind == shimast.KindPropertyAccessExpression {
		sub := pa.Expression.AsPropertyAccessExpression()
		if sub.Expression != nil && sub.Expression.Kind == shimast.KindIdentifier &&
			sub.Expression.AsIdentifier().Text == "typia" && sub.Name() != nil {
			ns := sub.Name().Text()
			if ns == "json" || ns == "http" || ns == "misc" || ns == "protobuf" {
				return "typia." + ns + "." + method, true
			}
		}
	}
	return "", false
}

func (a *programAnalyzer) checkKnownValueWideningOnCall(sf *shimast.SourceFile, relFile string, callNode, calleeExpr *shimast.Node, args *shimast.NodeList) {
	if args == nil || len(args.Nodes) == 0 {
		return
	}
	// 1. Explicit `concrete as unknown` in a call argument is always caught (even on boundary helpers).
	for _, arg := range args.Nodes {
		unwrapped := unwrapParens(arg)
		if unwrapped.Kind == shimast.KindAsExpression {
			asExpr := unwrapped.AsAsExpression()
			targetT := a.checker.GetTypeFromTypeNode(asExpr.Type)
			srcT := a.checker.GetTypeAtLocation(asExpr.Expression)
			if targetT != nil && (targetT.Flags()&shimchecker.TypeFlagsUnknown) != 0 && isConcreteNonTopType(srcT) {
				a.report(sf, unwrapped, CodeNoKnownValueWidening, RuleNoKnownValueWidening,
					fmt.Sprintf("widening concrete value (%s) via `as unknown` in call argument destroys static type information.", a.checker.TypeToString(srcT)))
			}
		}
	}

	// Skip stdlib/test/typia/console/establish callees for parameter-type widening checks.
	if isWideningExemptCallee(calleeExpr) {
		return
	}
	sig := a.checker.GetResolvedSignature(callNode)
	if sig == nil {
		return
	}
	if sigDecl := sig.Declaration(); sigDecl != nil {
		if isStdlibOrExternalDecl(sigDecl) {
			return
		}
		if declSF := shimast.GetSourceFileOfNode(sigDecl); declSF != nil {
			if isInEstablishMint(declSF, a.relPath(declSF), sigDecl) {
				return
			}
		}
	}

	params := shimchecker.Signature_parameters(sig)
	if len(params) == 0 {
		return
	}
	hasRest := shimchecker.Signature_hasRestParameter(sig)

	for i, arg := range args.Nodes {
		unwrapped := unwrapParens(arg)
		// Already reported explicit `as unknown` above.
		if unwrapped.Kind == shimast.KindAsExpression {
			asExpr := unwrapped.AsAsExpression()
			if targetT := a.checker.GetTypeFromTypeNode(asExpr.Type); targetT != nil && (targetT.Flags()&shimchecker.TypeFlagsUnknown) != 0 {
				continue
			}
		}
		argType := a.checker.GetTypeAtLocation(unwrapped)
		if !isConcreteNonTopType(argType) {
			continue
		}
		var paramType *shimchecker.Type
		if i < len(params) {
			if hasRest && i == len(params)-1 {
				paramType = shimchecker.Checker_getRestTypeOfSignature(a.checker, sig)
			} else {
				paramType = shimchecker.Checker_getTypeOfSymbol(a.checker, params[i])
			}
		} else if hasRest {
			paramType = shimchecker.Checker_getRestTypeOfSignature(a.checker, sig)
		}
		if paramType == nil {
			continue
		}
		if (paramType.Flags()&shimchecker.TypeFlagsUnknown) != 0 || isDirectOpenBagType(a.checker, paramType) {
			a.report(sf, arg, CodeNoKnownValueWidening, RuleNoKnownValueWidening,
				fmt.Sprintf("concrete value (%s) widened into %s parameter; thread a concrete or generic type instead.", a.checker.TypeToString(argType), a.checker.TypeToString(paramType)))
		}
	}
}

func isWideningExemptCallee(callee *shimast.Node) bool {
	u := unwrapParens(callee)
	if u == nil {
		return true
	}
	if u.Kind == shimast.KindIdentifier {
		name := u.AsIdentifier().Text
		switch name {
		case "expect", "jsonStsCreateIsParse", "assert", "String", "Boolean", "Number":
			return true
		}
	}
	if u.Kind == shimast.KindPropertyAccessExpression {
		pa := u.AsPropertyAccessExpression()
		if pa.Expression != nil && pa.Expression.Kind == shimast.KindIdentifier {
			recv := pa.Expression.AsIdentifier().Text
			if recv == "typia" || recv == "console" || recv == "JSON" || recv == "Object" || recv == "Reflect" || recv == "Promise" || recv == "Array" {
				return true
			}
		}
		if pa.Expression != nil && pa.Expression.Kind == shimast.KindPropertyAccessExpression {
			sub := pa.Expression.AsPropertyAccessExpression()
			if sub.Expression != nil && sub.Expression.Kind == shimast.KindIdentifier && sub.Expression.AsIdentifier().Text == "typia" {
				return true
			}
		}
	}
	return false
}

// ============================================================================
// TypeScript Node Checks (Core Type Safety + Stratum I 101, 103, 105, 106)
// ============================================================================

func (a *programAnalyzer) checkTypeScriptNode(sf *shimast.SourceFile, relFile string, node *shimast.Node, launderOrigins map[*shimast.Symbol]launderKind) {
	switch node.Kind {
	case shimast.KindAnyKeyword:
		if !isAmbientDeclaration(node) {
			a.report(sf, node, CodeNoExplicitAny, RuleNoExplicitAny, "explicit `any` is forbidden; declare a concrete schema or generic.")
		}

	case shimast.KindNonNullExpression:
		a.report(sf, node, CodeNoNonNullAssertion, RuleNoNonNullAssertion, "non-null assertion `!` is forbidden; narrow explicitly.")

	case shimast.KindTypeAssertionExpression:
		a.report(sf, node, CodeConsistentTypeAsserts, RuleConsistentTypeAsserts, "angle-bracket `<T>expr` type assertions are forbidden.")

	case shimast.KindAsExpression:
		a.checkAsExpression(sf, relFile, node.AsAsExpression(), launderOrigins)

	case shimast.KindTypePredicate:
		if !isInEstablishMint(sf, relFile, node) {
			a.report(sf, node, CodeNoHandrolledTypeguard, RuleNoHandrolledTypeguard,
				"hand-written type predicate (`x is T` / `asserts x is T`) is banned outside @establish mints; use `typia.createIs<T>()` / `typia.validate<T>()`.")
		}

	case shimast.KindFunctionDeclaration:
		fd := node.AsFunctionDeclaration()
		if fd.Name() != nil && fd.Name().Kind == shimast.KindIdentifier {
			fnName := fd.Name().AsIdentifier().Text
			if bannedManualNarrowingNames[fnName] && !isInEstablishMint(sf, relFile, node) {
				a.report(sf, fd.Name(), CodeNoHandrolledTypeguard, RuleNoHandrolledTypeguard,
					fmt.Sprintf("manual narrowing helper %q is banned; validate once at the boundary with Typia.", fnName))
			}
		}
		if fd.Type != nil {
			a.checkOpenBagTypeNode(sf, fd.Type)
		}
		if isExportedDeclaration(node) && !isInEstablishMint(sf, relFile, node) {
			for _, p := range node.Parameters() {
				a.checkUnbrandedBoundaryParam(sf, p)
			}
		}

	case shimast.KindArrowFunction, shimast.KindFunctionExpression, shimast.KindMethodDeclaration:
		if retType := node.Type(); retType != nil {
			a.checkOpenBagTypeNode(sf, retType)
		}

	case shimast.KindParameter:
		pd := node.AsParameterDeclaration()
		if pd.Type != nil {
			a.checkOpenBagTypeNode(sf, pd.Type)
		}

	case shimast.KindVariableDeclaration:
		vd := node.AsVariableDeclaration()
		if vd.Name() != nil && vd.Name().Kind == shimast.KindIdentifier {
			varName := vd.Name().AsIdentifier().Text
			if bannedManualNarrowingNames[varName] && vd.Initializer != nil &&
				(vd.Initializer.Kind == shimast.KindArrowFunction || vd.Initializer.Kind == shimast.KindFunctionExpression) &&
				!isInEstablishMint(sf, relFile, node) {
				a.report(sf, vd.Name(), CodeNoHandrolledTypeguard, RuleNoHandrolledTypeguard,
					fmt.Sprintf("manual narrowing helper %q is banned; validate once at the boundary with Typia.", varName))
			}
		}
		if vd.Type != nil {
			a.checkOpenBagTypeNode(sf, vd.Type)
		} else if vd.Initializer != nil && vd.Name() != nil && vd.Name().Kind == shimast.KindIdentifier {
			// Also chase inferred open bags from cross-file calls/aliases (without duplicating arrow/function definitions).
			if vd.Initializer.Kind != shimast.KindArrowFunction && vd.Initializer.Kind != shimast.KindFunctionExpression {
				inferred := a.checker.GetTypeAtLocation(vd.Name())
				if inferred != nil && isDirectOpenBagType(a.checker, inferred) {
					a.report(sf, vd.Name(), CodeNoAnyOrUnknownBag, RuleNoAnyOrUnknownBag,
						fmt.Sprintf("binding %q infers open bag type (%s); declare a closed concrete interface or schema.", vd.Name().AsIdentifier().Text, a.checker.TypeToString(inferred)))
				}
			}
		}
		// Exported `export const fn = (port: number) => ...` boundary check.
		if isExportedDeclaration(node) && vd.Initializer != nil &&
			(vd.Initializer.Kind == shimast.KindArrowFunction || vd.Initializer.Kind == shimast.KindFunctionExpression) &&
			!isInEstablishMint(sf, relFile, node) {
			for _, p := range vd.Initializer.Parameters() {
				a.checkUnbrandedBoundaryParam(sf, p)
			}
		}

	case shimast.KindTypeAliasDeclaration:
		ta := node.AsTypeAliasDeclaration()
		if ta.Type != nil {
			a.checkOpenBagTypeNode(sf, ta.Type)
		}
		// Exported object type alias fields for HTS-UNBRANDED-BOUNDARY
		if isExportedDeclaration(node) && ta.Type != nil && ta.Type.Kind == shimast.KindTypeLiteral && !isInEstablishMint(sf, relFile, node) {
			tl := ta.Type.AsTypeLiteralNode()
			if tl.Members != nil {
				for _, m := range tl.Members.Nodes {
					if m.Kind == shimast.KindPropertySignature {
						a.checkUnbrandedBoundaryProperty(sf, m, m.AsPropertySignatureDeclaration().Name(), m.AsPropertySignatureDeclaration().Type)
					}
				}
			}
		}

	case shimast.KindInterfaceDeclaration:
		id := node.AsInterfaceDeclaration()
		exported := isExportedDeclaration(node) && !isInEstablishMint(sf, relFile, node)
		if id.Members != nil {
			for _, m := range id.Members.Nodes {
				switch m.Kind {
				case shimast.KindPropertySignature:
					ps := m.AsPropertySignatureDeclaration()
					if ps.Type != nil {
						a.checkOpenBagTypeNode(sf, ps.Type)
					}
					if exported {
						a.checkUnbrandedBoundaryProperty(sf, m, ps.Name(), ps.Type)
					}
				case shimast.KindIndexSignature:
					a.checkIndexSignatureOpenBag(sf, m)
				}
			}
		}

	case shimast.KindClassDeclaration:
		exported := isExportedDeclaration(node) && !isInEstablishMint(sf, relFile, node)
		cd := node.AsClassDeclaration()
		if cd.Members != nil {
			for _, m := range cd.Members.Nodes {
				if m.Kind == shimast.KindPropertyDeclaration {
					pd := m.AsPropertyDeclaration()
					if pd.Type != nil {
						a.checkOpenBagTypeNode(sf, pd.Type)
					}
					if exported && (m.ModifierFlags()&(shimast.ModifierFlagsPrivate|shimast.ModifierFlagsProtected)) == 0 {
						a.checkUnbrandedBoundaryProperty(sf, m, pd.Name(), pd.Type)
					}
				}
			}
		}

	case shimast.KindPropertyDeclaration:
		// Non-class or fallback property declarations already handled under ClassDeclaration,
		// but handle ClassExpression properties too.
		if node.Parent != nil && node.Parent.Kind == shimast.KindClassExpression {
			pd := node.AsPropertyDeclaration()
			if pd.Type != nil {
				a.checkOpenBagTypeNode(sf, pd.Type)
			}
		}

	case shimast.KindIndexSignature:
		// Standalone index signature in a TypeLiteral not already checked via enclosing TypeNode
		if node.Parent != nil && node.Parent.Kind != shimast.KindInterfaceDeclaration {
			a.checkIndexSignatureOpenBag(sf, node)
		}
	}
}

func (a *programAnalyzer) checkOpenBagTypeNode(sf *shimast.SourceFile, typeNode *shimast.Node) {
	if typeNode == nil || isAmbientDeclaration(typeNode) {
		return
	}
	resolved := a.checker.GetTypeFromTypeNode(typeNode)
	if resolved == nil {
		return
	}
	if reason := describeOpenBagType(a.checker, resolved, true, map[*shimchecker.Type]bool{}, 0); reason != "" {
		a.report(sf, typeNode, CodeNoAnyOrUnknownBag, RuleNoAnyOrUnknownBag,
			fmt.Sprintf("open bag or any type %q (%s) is banned; declare a closed concrete interface or schema.", nodeText(sf, typeNode), reason))
	}
}

func (a *programAnalyzer) checkIndexSignatureOpenBag(sf *shimast.SourceFile, idxNode *shimast.Node) {
	if idxNode == nil || isAmbientDeclaration(idxNode) {
		return
	}
	params := idxNode.Parameters()
	retType := idxNode.Type()
	if len(params) == 0 || retType == nil {
		return
	}
	keyType := a.checker.GetTypeAtLocation(params[0])
	valType := a.checker.GetTypeFromTypeNode(retType)
	if keyType == nil || valType == nil {
		return
	}
	if (keyType.Flags()&shimchecker.TypeFlagsString) != 0 && (valType.Flags()&shimchecker.TypeFlagsAnyOrUnknown) != 0 {
		valName := "unknown"
		if (valType.Flags() & shimchecker.TypeFlagsAny) != 0 {
			valName = "any"
		}
		a.report(sf, idxNode, CodeNoAnyOrUnknownBag, RuleNoAnyOrUnknownBag,
			fmt.Sprintf("open index signature `[k: string]: %s` is banned; declare a closed concrete interface or schema.", valName))
	}
}

func (a *programAnalyzer) checkUnbrandedBoundaryParam(sf *shimast.SourceFile, paramNode *shimast.Node) {
	if paramNode == nil {
		return
	}
	pd := paramNode.AsParameterDeclaration()
	if pd == nil || pd.Name() == nil || pd.Name().Kind != shimast.KindIdentifier {
		return
	}
	name := pd.Name().AsIdentifier().Text
	hint, ok := matchUnbrandedBoundaryHint(name)
	if !ok {
		return
	}
	var resolved *shimchecker.Type
	if pd.Type != nil {
		resolved = a.checker.GetTypeFromTypeNode(pd.Type)
	} else {
		resolved = a.checker.GetTypeAtLocation(paramNode)
	}
	prim := unbrandedBoundaryPrimitive(a.checker, resolved)
	if prim != "" && hint.expectedPrimitives[prim] {
		a.report(sf, paramNode, CodeHtsUnbrandedBoundary, RuleHtsUnbrandedBoundary,
			fmt.Sprintf("exported parameter `%s: %s` uses a bare primitive; accept branded `%s` instead.", name, prim, hint.aspectSuggestion))
	}
}

func (a *programAnalyzer) checkUnbrandedBoundaryProperty(sf *shimast.SourceFile, propNode, nameNode, typeNode *shimast.Node) {
	if propNode == nil || nameNode == nil || nameNode.Kind != shimast.KindIdentifier {
		return
	}
	name := nameNode.AsIdentifier().Text
	hint, ok := matchUnbrandedBoundaryHint(name)
	if !ok {
		return
	}
	var resolved *shimchecker.Type
	if typeNode != nil {
		resolved = a.checker.GetTypeFromTypeNode(typeNode)
	} else {
		resolved = a.checker.GetTypeAtLocation(propNode)
	}
	prim := unbrandedBoundaryPrimitive(a.checker, resolved)
	if prim != "" && hint.expectedPrimitives[prim] {
		a.report(sf, propNode, CodeHtsUnbrandedBoundary, RuleHtsUnbrandedBoundary,
			fmt.Sprintf("exported field `%s: %s` uses a bare primitive; use branded `%s` instead.", name, prim, hint.aspectSuggestion))
	}
}

// ============================================================================
// AsExpression Checks (CONSISTENT-TYPE-ASSERTIONS, TYPE-LAUNDERING-FLOW 103,
// NO-UNSAFE-TYPE-ASSERTION 9002)
// ============================================================================

func (a *programAnalyzer) checkAsExpression(sf *shimast.SourceFile, relFile string, asExpr *shimast.AsExpression, launderOrigins map[*shimast.Symbol]launderKind) {
	if asExpr == nil || isConstAssertion(asExpr) {
		return
	}
	node := asExpr.AsNode()
	exprUnwrapped := unwrapParens(asExpr.Expression)
	targetType := a.checker.GetTypeFromTypeNode(asExpr.Type)
	sourceType := a.checker.GetTypeAtLocation(exprUnwrapped)

	// CONSISTENT-TYPE-ASSERTIONS: `{ ... } as T` is forbidden (use `satisfies` or annotate binding).
	if exprUnwrapped.Kind == shimast.KindObjectLiteralExpression {
		a.report(sf, node, CodeConsistentTypeAsserts, RuleConsistentTypeAsserts,
			"object literal type assertions (`{ ... } as T`) are forbidden; annotate the binding or use `satisfies`.")
		return
	}

	// Skip inner `x as unknown` when part of `(x as unknown) as T` — the outer assertion reports TYPE-LAUNDERING-FLOW.
	if targetType != nil && (targetType.Flags()&shimchecker.TypeFlagsUnknown) != 0 {
		if node.Parent != nil && (node.Parent.Kind == shimast.KindAsExpression ||
			(node.Parent.Kind == shimast.KindParenthesizedExpression && node.Parent.Parent != nil && node.Parent.Parent.Kind == shimast.KindAsExpression)) {
			return
		}
		// Standalone `as unknown` outside call args is a widening (call-arg `as unknown` is caught by 104).
		return
	}

	// --- Stratum I Rule 103: TYPE-LAUNDERING-FLOW ---
	// 1. Double assertion: `x as unknown as T` or `x as any as T`
	if exprUnwrapped.Kind == shimast.KindAsExpression {
		innerAs := exprUnwrapped.AsAsExpression()
		innerTarget := a.checker.GetTypeFromTypeNode(innerAs.Type)
		if innerTarget != nil && (innerTarget.Flags()&shimchecker.TypeFlagsAnyOrUnknown) != 0 {
			a.report(sf, node, CodeTypeLaunderingFlow, RuleTypeLaunderingFlow,
				fmt.Sprintf("double assertion `as %s as %s` launders types; validate at the boundary with Typia.", a.checker.TypeToString(innerTarget), nodeText(sf, asExpr.Type)))
			return
		}
	}

	// 2. Direct `JSON.parse(...) as T`
	if isJsonParseCall(exprUnwrapped) {
		a.report(sf, node, CodeTypeLaunderingFlow, RuleTypeLaunderingFlow,
			fmt.Sprintf("`JSON.parse(...) as %s` asserts unvalidated JSON; parse with Typia instead.", nodeText(sf, asExpr.Type)))
		return
	}

	// 3. Direct open-bag read assertion (`bag['k'] as T`, `map.get('k') as T`)
	if isOpenBagReadExpr(a.checker, exprUnwrapped) {
		a.report(sf, node, CodeTypeLaunderingFlow, RuleTypeLaunderingFlow,
			fmt.Sprintf("asserting value from open bag as `%s` (open-bag-flow); declare a closed schema.", nodeText(sf, asExpr.Type)))
		return
	}

	// 4. Multi-statement symbol-linked SSA launder flow (`const u: unknown = concrete; const v = u; return v as Target`)
	if exprUnwrapped.Kind == shimast.KindIdentifier {
		if sym := a.checker.GetSymbolAtLocation(exprUnwrapped); sym != nil {
			if kind, ok := launderOrigins[sym]; ok {
				a.report(sf, node, CodeTypeLaunderingFlow, RuleTypeLaunderingFlow,
					fmt.Sprintf("symbol %q carries %s provenance into `as %s`; thread precise types or validate with Typia.",
						exprUnwrapped.AsIdentifier().Text, kind.label(), nodeText(sf, asExpr.Type)))
				return
			}
		}
	}

	// --- Core Rule 9002: NO-UNSAFE-TYPE-ASSERTION ---
	// Allow legitimate branded mint assertions inside `@establish` mints.
	if targetType != nil && hasNominalBrand(a.checker, targetType) && isInEstablishMint(sf, relFile, node) {
		return
	}
	if !isSafeTypeAssertion(a.checker, sourceType, targetType) {
		a.report(sf, node, CodeNoUnsafeTypeAssertion, RuleNoUnsafeTypeAssertion,
			fmt.Sprintf("unsafe type assertion `as %s`; thread precise types or validate with Typia.", nodeText(sf, asExpr.Type)))
	}
}

func isSafeTypeAssertion(chk *shimchecker.Checker, sourceType, targetType *shimchecker.Type) bool {
	if sourceType == nil || targetType == nil {
		return true
	}
	if (targetType.Flags() & shimchecker.TypeFlagsAny) != 0 {
		return false
	}
	if (sourceType.Flags() & shimchecker.TypeFlagsAnyOrUnknown) != 0 {
		return false
	}
	return chk.IsTypeAssignableTo(sourceType, targetType)
}

// ============================================================================
// Stratum I Rule 105: `typeof x === 'object' && x !== null` Probe Detection
// ============================================================================

func (a *programAnalyzer) checkObjectNotNullProbe(sf *shimast.SourceFile, node *shimast.Node) {
	be := node.AsBinaryExpression()
	if be == nil || be.OperatorToken == nil || be.OperatorToken.Kind != shimast.KindAmpersandAmpersandToken {
		return
	}
	// Only inspect the outermost `&&` chain so nested `&&` expressions never duplicate findings.
	if node.Parent != nil && node.Parent.Kind == shimast.KindBinaryExpression {
		pbe := node.Parent.AsBinaryExpression()
		if pbe.OperatorToken != nil && pbe.OperatorToken.Kind == shimast.KindAmpersandAmpersandToken {
			return
		}
	}

	var operands []*shimast.Node
	flattenAndOperands(node, &operands)

	typeofSites := map[string]*shimast.Node{}
	notNullSites := map[string]*shimast.Node{}
	var order []string

	for _, op := range operands {
		if subj := extractTypeofObjectSubject(op); subj != "" {
			if _, exists := typeofSites[subj]; !exists {
				typeofSites[subj] = op
				order = append(order, subj)
			}
		}
		if subj := extractNotNullSubject(op); subj != "" {
			if _, exists := notNullSites[subj]; !exists {
				notNullSites[subj] = op
			}
		}
	}

	for _, subj := range order {
		if envGlobalIdentifiers[subj] {
			continue
		}
		notNullNode, ok := notNullSites[subj]
		if !ok {
			continue
		}
		typeofNode := typeofSites[subj]
		anchor := typeofNode
		if notNullNode.Pos() < anchor.Pos() {
			anchor = notNullNode
		}
		a.report(sf, anchor, CodeNoHandrolledTypeguard, RuleNoHandrolledTypeguard,
			fmt.Sprintf("manual `typeof %s === 'object' && %s !== null` probing is banned outside @establish mints; validate once with Typia.", subj, subj))
	}
}

func flattenAndOperands(expr *shimast.Node, out *[]*shimast.Node) {
	inner := unwrapParens(expr)
	if inner == nil {
		return
	}
	if inner.Kind == shimast.KindBinaryExpression {
		be := inner.AsBinaryExpression()
		if be.OperatorToken != nil && be.OperatorToken.Kind == shimast.KindAmpersandAmpersandToken {
			flattenAndOperands(be.Left, out)
			flattenAndOperands(be.Right, out)
			return
		}
	}
	*out = append(*out, inner)
}

func extractTypeofObjectSubject(expr *shimast.Node) string {
	inner := unwrapParens(expr)
	if inner == nil || inner.Kind != shimast.KindBinaryExpression {
		return ""
	}
	be := inner.AsBinaryExpression()
	if be.OperatorToken == nil || (be.OperatorToken.Kind != shimast.KindEqualsEqualsEqualsToken && be.OperatorToken.Kind != shimast.KindEqualsEqualsToken) {
		return ""
	}
	match := func(lhs, rhs *shimast.Node) string {
		l, r := unwrapParens(lhs), unwrapParens(rhs)
		if l == nil || r == nil || l.Kind != shimast.KindTypeOfExpression || r.Kind != shimast.KindStringLiteral {
			return ""
		}
		if r.Text() != "object" {
			return ""
		}
		subj := unwrapParens(l.AsTypeOfExpression().Expression)
		if subj != nil && subj.Kind == shimast.KindIdentifier {
			return subj.AsIdentifier().Text
		}
		return ""
	}
	if s := match(be.Left, be.Right); s != "" {
		return s
	}
	return match(be.Right, be.Left)
}

func extractNotNullSubject(expr *shimast.Node) string {
	inner := unwrapParens(expr)
	if inner == nil || inner.Kind != shimast.KindBinaryExpression {
		return ""
	}
	be := inner.AsBinaryExpression()
	if be.OperatorToken == nil || (be.OperatorToken.Kind != shimast.KindExclamationEqualsEqualsToken && be.OperatorToken.Kind != shimast.KindExclamationEqualsToken) {
		return ""
	}
	match := func(lhs, rhs *shimast.Node) string {
		l, r := unwrapParens(lhs), unwrapParens(rhs)
		if l == nil || r == nil || r.Kind != shimast.KindNullKeyword {
			return ""
		}
		if l.Kind == shimast.KindIdentifier {
			return l.AsIdentifier().Text
		}
		return ""
	}
	if s := match(be.Left, be.Right); s != "" {
		return s
	}
	return match(be.Right, be.Left)
}

// ============================================================================
// Stratum I Rule 107: NO-MANUAL-TAG-DISPATCH (>= 3 chained if/else if on ._tag/.kind)
// ============================================================================

func (a *programAnalyzer) checkManualTagDispatch(sf *shimast.SourceFile, node *shimast.Node) {
	// Only check outermost `if` (skip `else if` children).
	if node.Parent != nil && node.Parent.Kind == shimast.KindIfStatement {
		if node.Parent.AsIfStatement().ElseStatement == node {
			return
		}
	}
	firstKey := extractTagDispatchKey(sf, node.AsIfStatement().Expression)
	if firstKey == "" {
		return
	}
	count := 1
	cur := node.AsIfStatement().ElseStatement
	for cur != nil && cur.Kind == shimast.KindIfStatement {
		ifStmt := cur.AsIfStatement()
		if extractTagDispatchKey(sf, ifStmt.Expression) == firstKey {
			count++
		} else {
			break
		}
		cur = ifStmt.ElseStatement
	}
	if count >= 3 {
		a.report(sf, node, CodeNoManualTagDispatch, RuleNoManualTagDispatch,
			fmt.Sprintf("manual `if / else if` chain (%d branches) on `%s`; use an exhaustive `switch (%s)` instead.", count, firstKey, firstKey))
	}
}

func extractTagDispatchKey(sf *shimast.SourceFile, expr *shimast.Node) string {
	inner := unwrapParens(expr)
	if inner == nil || inner.Kind != shimast.KindBinaryExpression {
		return ""
	}
	be := inner.AsBinaryExpression()
	if be.OperatorToken == nil || (be.OperatorToken.Kind != shimast.KindEqualsEqualsEqualsToken && be.OperatorToken.Kind != shimast.KindEqualsEqualsToken) {
		return ""
	}
	checkSide := func(side *shimast.Node) string {
		u := unwrapParens(side)
		if u == nil || u.Kind != shimast.KindPropertyAccessExpression {
			return ""
		}
		pa := u.AsPropertyAccessExpression()
		if pa.Name() == nil {
			return ""
		}
		prop := pa.Name().Text()
		if prop != "_tag" && prop != "kind" {
			return ""
		}
		return nodeText(sf, u)
	}
	if k := checkSide(be.Left); k != "" {
		return k
	}
	return checkSide(be.Right)
}

// ============================================================================
// Stratum VII: Convention-over-Config Env Boundary Rules (701..703)
// ============================================================================

func isEnvObjectExpr(node *shimast.Node) bool {
	u := unwrapParens(node)
	if u == nil || u.Kind != shimast.KindPropertyAccessExpression {
		return false
	}
	pa := u.AsPropertyAccessExpression()
	if pa.Expression == nil || pa.Expression.Kind != shimast.KindIdentifier || pa.Name() == nil {
		return false
	}
	recv := pa.Expression.AsIdentifier().Text
	return (recv == "process" || recv == "Bun") && pa.Name().Text() == "env"
}

func (a *programAnalyzer) checkEnvReadNode(sf *shimast.SourceFile, relFile string, isTest bool, pkgDir string, node *shimast.Node, fnDepth int) {
	switch node.Kind {
	case shimast.KindPropertyAccessExpression:
		pa := node.AsPropertyAccessExpression()
		if !isEnvObjectExpr(pa.Expression) || pa.Name() == nil {
			return
		}
		key := pa.Name().Text()
		if key == "hasOwnProperty" || key == "toString" || key == "valueOf" {
			return
		}
		a.recordEnvRead(sf, relFile, isTest, pkgDir, node, key, fnDepth)

	case shimast.KindElementAccessExpression:
		ea := node.AsElementAccessExpression()
		if !isEnvObjectExpr(ea.Expression) {
			return
		}
		key := ""
		if ea.ArgumentExpression != nil {
			arg := unwrapParens(ea.ArgumentExpression)
			if arg.Kind == shimast.KindStringLiteral || arg.Kind == shimast.KindNoSubstitutionTemplateLiteral {
				key = arg.Text()
			}
		}
		a.recordEnvRead(sf, relFile, isTest, pkgDir, node, key, fnDepth)

	case shimast.KindVariableDeclaration:
		vd := node.AsVariableDeclaration()
		if vd.Initializer == nil || !isEnvObjectExpr(vd.Initializer) {
			return
		}
		if vd.Name() == nil || vd.Name().Kind != shimast.KindObjectBindingPattern {
			return
		}
		bp := vd.Name().AsBindingPattern()
		if bp.Elements == nil {
			return
		}
		for _, elem := range bp.Elements.Nodes {
			be := elem.AsBindingElement()
			if be == nil {
				continue
			}
			key := ""
			if be.PropertyName != nil {
				if be.PropertyName.Kind == shimast.KindIdentifier {
					key = be.PropertyName.AsIdentifier().Text
				} else if be.PropertyName.Kind == shimast.KindStringLiteral {
					key = be.PropertyName.Text()
				}
			} else if be.Name() != nil && be.Name().Kind == shimast.KindIdentifier {
				key = be.Name().AsIdentifier().Text
			}
			if key != "" {
				a.recordEnvRead(sf, relFile, isTest, pkgDir, elem, key, fnDepth)
			}
		}
	}
}

func (a *programAnalyzer) recordEnvRead(sf *shimast.SourceFile, relFile string, isTest bool, pkgDir string, node *shimast.Node, key string, fnDepth int) {
	// Rule 702: SLOP-UNDECLARED-OR-ESCAPE-ENV-VAR — ALWAYS enforced (never suppressible, any scope, any file).
	if key != "" && isEscapeOrBinaryOverrideEnvVar(key) {
		a.report(sf, node, CodeSlopUndeclaredEnvVar, RuleSlopUndeclaredEnvVar,
			fmt.Sprintf("escape-hatch or binary-override environment variable %q is banned; resolve tools and behavior by convention or typed config.", key))
	}

	if isTest {
		return
	}

	// Rule 701: SLOP-ENV-READ-OUTSIDE-CONFIG-BOUNDARY.
	// Scoped to function/method-body env reads so we do not duplicate top-level
	// module-scope `bun/no-env-at-module-scope`. Enforced everywhere outside
	// config.ts/cli.ts/env.ts/main.ts AND unconditionally inside pure/core layers
	// (1-base, 2-storage, 3-compiler, 5-engine).
	if fnDepth > 0 {
		slashFull := filepath.ToSlash(string(sf.FileName()))
		inPureCore := isPureCoreLayerPath(relFile) || isPureCoreLayerPath(slashFull)
		allowedBoundary := isAllowedEnvConfigBoundaryBase(relFile)
		if inPureCore {
			a.report(sf, node, CodeSlopEnvOutsideBoundary, RuleSlopEnvOutsideBoundary,
				fmt.Sprintf("environment read (%s) inside pure/core layer %q is forbidden; pass typed options from the entry boundary.", envKeyLabel(key), relFile))
		} else if !allowedBoundary {
			a.report(sf, node, CodeSlopEnvOutsideBoundary, RuleSlopEnvOutsideBoundary,
				fmt.Sprintf("environment read (%s) inside %q is outside the config boundary (config.ts, cli.ts, env.ts, main.ts); inject typed config instead.", envKeyLabel(key), relFile))
		}
	}

	// Rule 703: Track distinct non-secret env vars per package for sprawl detection.
	if key != "" && !isSecretOrAmbientEnvVar(key) && !hasInvariantComment(sf, node) {
		tracker := a.pkgEnvTracker[pkgDir]
		if tracker == nil {
			tracker = &packageEnvSprawl{seen: map[string]struct{}{}}
			a.pkgEnvTracker[pkgDir] = tracker
		}
		if _, exists := tracker.seen[key]; !exists {
			tracker.seen[key] = struct{}{}
			tracker.order = append(tracker.order, envReadRecord{
				key:  key,
				sf:   sf,
				node: node,
				rel:  relFile,
			})
		}
	}
}

func (a *programAnalyzer) finalizeEnvSprawl() {
	pkgDirs := make([]string, 0, len(a.pkgEnvTracker))
	for dir := range a.pkgEnvTracker {
		pkgDirs = append(pkgDirs, dir)
	}
	sort.Strings(pkgDirs)

	for _, dir := range pkgDirs {
		tracker := a.pkgEnvTracker[dir]
		if len(tracker.order) < 4 {
			continue
		}
		names := make([]string, len(tracker.order))
		for i, rec := range tracker.order {
			names[i] = rec.key
		}
		sort.Strings(names)
		// Report deterministically on the 4th+ distinct non-secret env var site.
		for _, rec := range tracker.order[3:] {
			a.report(rec.sf, rec.node, CodeSlopEnvSprawl, RuleSlopEnvSprawl,
				fmt.Sprintf("package reads %d distinct non-secret environment variables (%s); consolidate configuration into a typed config file.",
					len(tracker.order), strings.Join(names, ", ")))
		}
	}
}

func envKeyLabel(key string) string {
	if key == "" {
		return "dynamic key"
	}
	return key
}

func isEscapeOrBinaryOverrideEnvVar(key string) bool {
	if key == "SMOO_OXLINT" || strings.HasPrefix(key, "SMOO_OXLINT_") {
		return true
	}
	for _, suffix := range []string{"_BIN", "_BIN_PATH", "_EXECUTABLE", "_OVERRIDE"} {
		if strings.HasSuffix(key, suffix) {
			return true
		}
	}
	for _, prefix := range []string{"ENABLE_", "DISABLE_", "USE_LEGACY_", "FALLBACK_", "SKIP_"} {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

var ambientStandardEnvVars = map[string]bool{
	"NODE_ENV":              true,
	"CI":                    true,
	"HOME":                  true,
	"PATH":                  true,
	"PWD":                   true,
	"TERM":                  true,
	"TZ":                    true,
	"NO_COLOR":              true,
	"FORCE_COLOR":           true,
	"DEBUG":                 true,
	"DATABASE_URL":          true,
	"REDIS_URL":             true,
	"SENTRY_DSN":            true,
	"NPM_TOKEN":             true,
	"GITHUB_TOKEN":          true,
	"AWS_ACCESS_KEY_ID":     true,
	"AWS_SECRET_ACCESS_KEY": true,
}

func isSecretOrAmbientEnvVar(key string) bool {
	if ambientStandardEnvVars[key] {
		return true
	}
	upper := strings.ToUpper(key)
	for _, tok := range []string{"_SECRET", "_TOKEN", "_API_KEY", "_PRIVATE_KEY", "_PASSWORD", "_PASSWD", "_CREDENTIAL", "_AUTH_KEY", "_SIGNING_KEY"} {
		if strings.Contains(upper, tok) {
			return true
		}
	}
	if strings.HasSuffix(upper, "_KEY") {
		return true
	}
	return false
}
