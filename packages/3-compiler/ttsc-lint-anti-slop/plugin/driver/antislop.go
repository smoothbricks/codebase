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
//   - Stratum VIII Tier-A Pro-Aspect rules (801..805):
//     PRO-ASPECT-PARSE-DONT-VALIDATE, PRO-ASPECT-NO-BRAND-STRIPPING,
//     PRO-ASPECT-SORTED-ALGORITHMIC-BYPASS, PRO-ASPECT-ASCII-UTF8-BYPASS,
//     PRO-ASPECT-NUMERIC-POW2-NONZERO.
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
	"strconv"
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

	CodeProAspectParseDontValidate  int32 = 801
	CodeProAspectNoBrandStripping   int32 = 802
	CodeProAspectSortedAlgoBypass   int32 = 803
	CodeProAspectAsciiUtf8Bypass    int32 = 804
	CodeProAspectNumericPow2NonZero int32 = 805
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

	RuleProAspectParseDontValidate  = "PRO-ASPECT-PARSE-DONT-VALIDATE"
	RuleProAspectNoBrandStripping   = "PRO-ASPECT-NO-BRAND-STRIPPING"
	RuleProAspectSortedAlgoBypass   = "PRO-ASPECT-SORTED-ALGORITHMIC-BYPASS"
	RuleProAspectAsciiUtf8Bypass    = "PRO-ASPECT-ASCII-UTF8-BYPASS"
	RuleProAspectNumericPow2NonZero = "PRO-ASPECT-NUMERIC-POW2-NONZERO"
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

var wellKnownSymbolProps = map[string]bool{
	"__@iterator":           true,
	"__@asyncIterator":      true,
	"__@toStringTag":        true,
	"__@toPrimitive":        true,
	"__@hasInstance":        true,
	"__@isConcatSpreadable": true,
	"__@species":            true,
	"__@unscopables":        true,
	"__@match":              true,
	"__@matchAll":           true,
	"__@replace":            true,
	"__@search":             true,
	"__@split":              true,
	"__@dispose":            true,
	"__@asyncDispose":       true,
}

func isBrandPropertyName(name string) bool {
	if name == "" || wellKnownSymbolProps[name] || name == "__proto__" {
		return false
	}
	lower := strings.ToLower(name)
	return strings.Contains(lower, "brand") ||
		strings.Contains(lower, "aspect") ||
		strings.HasPrefix(name, "__@") ||
		strings.HasPrefix(name, "__") ||
		name == "_tag"
}

func isAspectBrandProp(prop *shimast.Symbol) bool {
	if prop == nil {
		return false
	}
	name := shimast.SymbolNameOf(prop)
	if !isBrandPropertyName(name) {
		return false
	}
	// Exclude stdlib-declared internal properties.
	if prop.ValueDeclaration != nil && isStdlibOrExternalDecl(prop.ValueDeclaration) {
		return false
	}
	if len(prop.Declarations) > 0 && isStdlibOrExternalDecl(prop.Declarations[0]) {
		return false
	}
	return true
}

// isBrandedType reports whether t carries a nominal brand or `[ASPECT_BRAND]` marker
// (e.g. `Aspect<T, Tags>`, `string & { readonly __brand: 'Port' }`,
// `number & { readonly [BrandSym]: 'DurationMs' }`, or an interface extending `AspectMarker`).
func isBrandedType(chk *shimchecker.Checker, t *shimchecker.Type) bool {
	return isBrandedTypeRec(chk, t, 0)
}

func isBrandedTypeRec(chk *shimchecker.Checker, t *shimchecker.Type, depth int) bool {
	if t == nil || depth > 6 {
		return false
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
		if len(nonNullish) == 0 {
			return false
		}
		for _, m := range nonNullish {
			if !isBrandedTypeRec(chk, m, depth+1) {
				return false
			}
		}
		return true
	}
	if t.IsIntersection() {
		for _, member := range t.Types() {
			if member == nil {
				continue
			}
			if (member.Flags() & shimchecker.TypeFlagsObject) != 0 {
				for _, prop := range chk.GetPropertiesOfType(member) {
					if isAspectBrandProp(prop) {
						return true
					}
				}
			}
		}
		return false
	}
	if (t.Flags() & shimchecker.TypeFlagsObject) != 0 {
		for _, prop := range chk.GetPropertiesOfType(t) {
			if prop == nil {
				continue
			}
			name := shimast.SymbolNameOf(prop)
			lower := strings.ToLower(name)
			if (strings.Contains(lower, "aspect_brand") || strings.Contains(lower, "__brand") || strings.HasPrefix(name, "__@ASPECT_BRAND")) &&
				isAspectBrandProp(prop) {
				return true
			}
		}
	}
	return false
}

// hasNominalBrand checks if a type is nominally branded (alias for isBrandedType).
func hasNominalBrand(chk *shimchecker.Checker, t *shimchecker.Type) bool {
	return isBrandedType(chk, t)
}

// collectAspectTags extracts all static aspect tag names carried by a Checker type t
// from `[ASPECT_BRAND]: { readonly [K in Tags]: true }` markers and nominal brand
// string-literal properties (e.g. `__brand: 'JwtToken'`).
// For unions, returns the intersection of tags guaranteed across every non-nullish branch.
func collectAspectTags(chk *shimchecker.Checker, t *shimchecker.Type) map[string]bool {
	out := map[string]bool{}
	collectAspectTagsRec(chk, t, out, 0)
	return out
}

func collectAspectTagsRec(chk *shimchecker.Checker, t *shimchecker.Type, out map[string]bool, depth int) {
	if t == nil || depth > 8 {
		return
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
		if len(nonNullish) == 0 {
			return
		}
		first := map[string]bool{}
		collectAspectTagsRec(chk, nonNullish[0], first, depth+1)
		for _, m := range nonNullish[1:] {
			branch := map[string]bool{}
			collectAspectTagsRec(chk, m, branch, depth+1)
			for tag := range first {
				if !branch[tag] {
					delete(first, tag)
				}
			}
		}
		for tag := range first {
			out[tag] = true
		}
		return
	}
	if t.IsIntersection() {
		for _, member := range t.Types() {
			collectAspectTagsRec(chk, member, out, depth+1)
		}
		return
	}
	if (t.Flags() & shimchecker.TypeFlagsObject) == 0 {
		return
	}
	for _, prop := range chk.GetPropertiesOfType(t) {
		if !isAspectBrandProp(prop) {
			continue
		}
		pt := shimchecker.Checker_getTypeOfSymbol(chk, prop)
		extractTagsFromBrandValueType(chk, pt, out, 0)
	}
}

func extractTagsFromBrandValueType(chk *shimchecker.Checker, pt *shimchecker.Type, out map[string]bool, depth int) {
	if pt == nil || depth > 6 {
		return
	}
	flags := pt.Flags()
	if (flags & (shimchecker.TypeFlagsUndefined | shimchecker.TypeFlagsNull | shimchecker.TypeFlagsVoid)) != 0 {
		return
	}
	if (flags & shimchecker.TypeFlagsStringLiteral) != 0 {
		if s := unquoteTypeString(chk.TypeToString(pt)); s != "" {
			out[s] = true
		}
		return
	}
	if pt.IsUnion() {
		for _, m := range pt.Types() {
			extractTagsFromBrandValueType(chk, m, out, depth+1)
		}
		return
	}
	if pt.IsIntersection() {
		for _, m := range pt.Types() {
			extractTagsFromBrandValueType(chk, m, out, depth+1)
		}
		return
	}
	if (flags & shimchecker.TypeFlagsObject) != 0 {
		for _, tagProp := range chk.GetPropertiesOfType(pt) {
			if tagProp == nil {
				continue
			}
			tagName := shimast.SymbolNameOf(tagProp)
			if tagName != "" && !strings.HasPrefix(tagName, "__@") {
				out[tagName] = true
			}
		}
	}
}

func unquoteTypeString(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		return s[1 : len(s)-1]
	}
	return ""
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

	// Precompute SSA symbol provenance for Stratum I Rule 103 (TYPE-LAUNDERING-FLOW),
	// file-level regex constants for Rule 801, and .sort()/.toSorted() results for Rule 803.
	var launderOrigins map[*shimast.Symbol]launderKind
	var regexConstants map[*shimast.Symbol]string
	var sortedAfterPos map[*shimast.Symbol]int
	if isTs {
		launderOrigins = buildLaunderProvenance(a.checker, sf)
		regexConstants = collectFileRegexConstants(a.checker, sf)
		sortedAfterPos = buildSortedResultTracker(a.checker, sf)
	}
	sfLines := strings.Split(sf.Text(), "\n")

	var visit func(node *shimast.Node, fnDepth, loopDepth int, inHotFn bool)
	visit = func(node *shimast.Node, fnDepth, loopDepth int, inHotFn bool) {
		if node == nil {
			return
		}

		// Track function/method body depth for Stratum VII Rule 701 (do not duplicate top-level bun/no-env-at-module-scope),
		// loop depth and @steady/@checkfree hot-function context for Stratum VIII Rule 805.
		childFnDepth := fnDepth
		childLoopDepth := loopDepth
		childInHotFn := inHotFn
		if isFunctionLikeBodyOwner(node.Kind) {
			childFnDepth = fnDepth + 1
			childLoopDepth = 0
			childInHotFn = isHotAnnotatedFunction(sf, sfLines, node)
		} else if isLoopStatementKind(node.Kind) {
			childLoopDepth = loopDepth + 1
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
			a.checkCallExpression(sf, relFile, isTs, isTest, ce, sortedAfterPos, loopDepth > 0 || inHotFn)

		case shimast.KindNewExpression:
			if isTs {
				ne := node.AsNewExpression()
				a.checkKnownValueWideningOnCall(sf, relFile, node, ne.Expression, ne.Arguments)
				a.checkProAspectNoBrandStripping(sf, relFile, node, ne.Expression, ne.Arguments)
			}
		}

		// --- Stratum VII Env Reads (701..703) ---
		a.checkEnvReadNode(sf, relFile, isTest, pkgDir, node, fnDepth)

		// --- TypeScript Semantic Rules ---
		if isTs {
			a.checkTypeScriptNode(sf, relFile, node, launderOrigins)

			// --- Stratum VIII Rule 801: PRO-ASPECT-PARSE-DONT-VALIDATE ---
			if isProAspectValidatorCandidate(node) && !isInEstablishMint(sf, relFile, node) {
				a.checkProAspectParseDontValidate(sf, node, regexConstants)
			}

			// --- Stratum VIII Rule 804 (.toLowerCase() equality) & Rule 805 (hot % / (a/b)|0) ---
			if node.Kind == shimast.KindBinaryExpression {
				a.checkProAspectAsciiUtf8BypassEquality(sf, node)
				if (loopDepth > 0 || inHotFn) && !isInEstablishMint(sf, relFile, node) {
					a.checkProAspectNumericPow2NonZeroBinary(sf, node)
				}
			}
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
			visit(child, childFnDepth, childLoopDepth, childInHotFn)
			return false
		})
	}

	visit(sf.AsNode(), 0, 0, false)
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

func (a *programAnalyzer) checkCallExpression(sf *shimast.SourceFile, relFile string, isTs, isTest bool, ce *shimast.CallExpression, sortedAfterPos map[*shimast.Symbol]int, inHotContext bool) {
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

		// Stratum VIII Tier-A Pro-Aspect call checks (802, 803, 804, 805)
		a.checkProAspectNoBrandStripping(sf, relFile, ce.AsNode(), ce.Expression, ce.Arguments)
		a.checkProAspectSortedAlgoBypass(sf, ce, sortedAfterPos)
		a.checkProAspectAsciiUtf8BypassCall(sf, ce)
		if inHotContext && !isInEstablishMint(sf, relFile, ce.AsNode()) {
			a.checkProAspectNumericPow2NonZeroCall(sf, ce)
		}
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
	typeofSubjects := map[string]*shimast.Node{}
	notNullSites := map[string]*shimast.Node{}
	var order []string

	for _, op := range operands {
		if subj, subjNode := extractTypeofObjectSubject(op); subj != "" {
			if _, exists := typeofSites[subj]; !exists {
				typeofSites[subj] = op
				typeofSubjects[subj] = subjNode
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
		// Consult the real TypeScript-Go Checker: allow standard closed-union narrowing
		// (e.g. `string | { k: number } | null`) and only reject probing `unknown`/`any`/`object`/open-bag values.
		if subjNode := typeofSubjects[subj]; subjNode != nil {
			if subjType := a.checker.GetTypeAtLocation(subjNode); subjType != nil && !isTopOrUntypedObjectProbeTarget(a.checker, subjType) {
				continue
			}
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

func isTopOrUntypedObjectProbeTarget(chk *shimchecker.Checker, t *shimchecker.Type) bool {
	if t == nil {
		return true
	}
	flags := t.Flags()
	if (flags & (shimchecker.TypeFlagsAny | shimchecker.TypeFlagsUnknown | shimchecker.TypeFlagsNonPrimitive)) != 0 {
		return true
	}
	if t.IsUnion() {
		for _, m := range t.Types() {
			if m == nil {
				continue
			}
			mf := m.Flags()
			if (mf & (shimchecker.TypeFlagsAny | shimchecker.TypeFlagsUnknown | shimchecker.TypeFlagsNonPrimitive)) != 0 {
				return true
			}
			if isDirectOpenBagType(chk, m) {
				return true
			}
		}
		return false
	}
	return isDirectOpenBagType(chk, t)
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

func extractTypeofObjectSubject(expr *shimast.Node) (string, *shimast.Node) {
	inner := unwrapParens(expr)
	if inner == nil || inner.Kind != shimast.KindBinaryExpression {
		return "", nil
	}
	be := inner.AsBinaryExpression()
	if be.OperatorToken == nil || (be.OperatorToken.Kind != shimast.KindEqualsEqualsEqualsToken && be.OperatorToken.Kind != shimast.KindEqualsEqualsToken) {
		return "", nil
	}
	match := func(lhs, rhs *shimast.Node) (string, *shimast.Node) {
		l, r := unwrapParens(lhs), unwrapParens(rhs)
		if l == nil || r == nil || l.Kind != shimast.KindTypeOfExpression || r.Kind != shimast.KindStringLiteral {
			return "", nil
		}
		if r.Text() != "object" {
			return "", nil
		}
		subj := unwrapParens(l.AsTypeOfExpression().Expression)
		if subj != nil && subj.Kind == shimast.KindIdentifier {
			return subj.AsIdentifier().Text, subj
		}
		return "", nil
	}
	if s, n := match(be.Left, be.Right); s != "" {
		return s, n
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

// ============================================================================
// Stratum VIII: Tier-A @smoothbricks/aspects Pro-Aspect Rules (801..805)
// ============================================================================

func isLoopStatementKind(k shimast.Kind) bool {
	switch k {
	case shimast.KindForStatement,
		shimast.KindForInStatement,
		shimast.KindForOfStatement,
		shimast.KindWhileStatement,
		shimast.KindDoStatement:
		return true
	}
	return false
}

func containsJSDocTag(s, tag string) bool {
	idx := 0
	for {
		pos := strings.Index(s[idx:], tag)
		if pos < 0 {
			return false
		}
		abs := idx + pos
		after := abs + len(tag)
		validBefore := abs == 0 || !isIdentChar(s[abs-1])
		validAfter := after >= len(s) || !isIdentChar(s[after])
		if validBefore && validAfter {
			return true
		}
		idx = abs + len(tag)
	}
}

func isIdentChar(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-'
}

func hasJSDocTagAbove(sf *shimast.SourceFile, lines []string, node *shimast.Node, tags ...string) bool {
	if node == nil {
		return false
	}
	text := sf.Text()
	rawPos := node.Pos()
	tokStart := nodeTokenStart(sf, node)
	if rawPos >= 0 && tokStart > rawPos && tokStart <= len(text) {
		trivia := strings.ToLower(text[rawPos:tokStart])
		for _, tag := range tags {
			if containsJSDocTag(trivia, tag) {
				return true
			}
		}
	}
	lineIdx := shimscanner.GetECMALineOfPosition(sf, tokStart)
	for prev := lineIdx - 1; prev >= 0 && prev >= lineIdx-20; prev-- {
		trimmed := strings.TrimSpace(lines[prev])
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "/**") || strings.HasPrefix(trimmed, "/*") || strings.HasPrefix(trimmed, "*") || strings.HasPrefix(trimmed, "//") || strings.HasSuffix(trimmed, "*/") {
			lower := strings.ToLower(trimmed)
			for _, tag := range tags {
				if containsJSDocTag(lower, tag) {
					return true
				}
			}
			continue
		}
		break
	}
	return false
}

// isHotAnnotatedFunction reports whether a function-like node carries `@steady` or `@checkfree`
// JSDoc annotations (or returns a `Steady<...>` / `CheckFree<...>` claim wrapper).
func isHotAnnotatedFunction(sf *shimast.SourceFile, lines []string, node *shimast.Node) bool {
	if node == nil {
		return false
	}
	if hasJSDocTagAbove(sf, lines, node, "@steady", "@checkfree", "@check-free") {
		return true
	}
	// Check enclosing variable declaration/statement for `/** @steady */ const fn = (...) => ...`.
	if node.Parent != nil && node.Parent.Kind == shimast.KindVariableDeclaration {
		if hasJSDocTagAbove(sf, lines, node.Parent, "@steady", "@checkfree", "@check-free") {
			return true
		}
		if node.Parent.Parent != nil && node.Parent.Parent.Kind == shimast.KindVariableDeclarationList &&
			node.Parent.Parent.Parent != nil && node.Parent.Parent.Parent.Kind == shimast.KindVariableStatement {
			if hasJSDocTagAbove(sf, lines, node.Parent.Parent.Parent, "@steady", "@checkfree", "@check-free") {
				return true
			}
		}
	}
	// Check `Steady<...>` / `CheckFree<...>` return type wrapper syntax.
	if retTypeNode := node.Type(); retTypeNode != nil && retTypeNode.Kind == shimast.KindTypeReference {
		tr := retTypeNode.AsTypeReferenceNode()
		if tr.TypeName != nil && tr.TypeName.Kind == shimast.KindIdentifier {
			name := tr.TypeName.AsIdentifier().Text
			if name == "Steady" || name == "CheckFree" {
				return true
			}
		}
	}
	return false
}

func parseIntLiteralString(raw string) (int64, bool) {
	cleaned := strings.ReplaceAll(strings.TrimSpace(raw), "_", "")
	if cleaned == "" {
		return 0, false
	}
	if v, err := strconv.ParseInt(cleaned, 0, 64); err == nil {
		return v, true
	}
	return 0, false
}

func parseNumericLiteralExpr(expr *shimast.Node) (int64, bool) {
	u := unwrapParens(expr)
	if u == nil {
		return 0, false
	}
	if u.Kind == shimast.KindNumericLiteral {
		return parseIntLiteralString(u.Text())
	}
	if u.Kind == shimast.KindPrefixUnaryExpression {
		pe := u.AsPrefixUnaryExpression()
		if pe.Operator == shimast.KindMinusToken && pe.Operand != nil {
			if v, ok := parseNumericLiteralExpr(pe.Operand); ok {
				return -v, true
			}
		}
		if pe.Operator == shimast.KindPlusToken && pe.Operand != nil {
			return parseNumericLiteralExpr(pe.Operand)
		}
	}
	return 0, false
}

func parseNumberLiteralType(chk *shimchecker.Checker, t *shimchecker.Type) (int64, bool) {
	if t == nil || (t.Flags()&shimchecker.TypeFlagsNumberLiteral) == 0 {
		return 0, false
	}
	return parseIntLiteralString(chk.TypeToString(t))
}

func isPowerOfTwoInt(v int64) bool {
	return v > 0 && (v&(v-1)) == 0
}

// collectFileRegexConstants records `const RE = /.../` and `const RE = new RegExp("...")`
// bindings in sf so Rule 801 recognizes hex64/ASCII regex validators referencing module constants.
func collectFileRegexConstants(chk *shimchecker.Checker, sf *shimast.SourceFile) map[*shimast.Symbol]string {
	out := map[*shimast.Symbol]string{}
	var walk func(n *shimast.Node)
	walk = func(n *shimast.Node) {
		if n == nil {
			return
		}
		if n.Kind == shimast.KindVariableDeclaration {
			vd := n.AsVariableDeclaration()
			if vd.Name() != nil && vd.Name().Kind == shimast.KindIdentifier && vd.Initializer != nil {
				if pattern, ok := extractRegexPattern(sf, vd.Initializer, nil); ok {
					if sym := chk.GetSymbolAtLocation(vd.Name()); sym != nil {
						out[sym] = pattern
					}
				}
			}
		}
		n.ForEachChild(func(child *shimast.Node) bool {
			walk(child)
			return false
		})
	}
	walk(sf.AsNode())
	return out
}

func extractRegexPattern(sf *shimast.SourceFile, expr *shimast.Node, constants map[*shimast.Symbol]string) (string, bool) {
	u := unwrapParens(expr)
	if u == nil {
		return "", false
	}
	if u.Kind == shimast.KindRegularExpressionLiteral {
		return nodeText(sf, u), true
	}
	if u.Kind == shimast.KindNewExpression || u.Kind == shimast.KindCallExpression {
		var callee *shimast.Node
		var args *shimast.NodeList
		if u.Kind == shimast.KindNewExpression {
			ne := u.AsNewExpression()
			callee = unwrapParens(ne.Expression)
			args = ne.Arguments
		} else {
			ce := u.AsCallExpression()
			callee = unwrapParens(ce.Expression)
			args = ce.Arguments
		}
		if callee != nil && callee.Kind == shimast.KindIdentifier && callee.AsIdentifier().Text == "RegExp" &&
			args != nil && len(args.Nodes) >= 1 {
			first := unwrapParens(args.Nodes[0])
			if first != nil && (first.Kind == shimast.KindStringLiteral || first.Kind == shimast.KindNoSubstitutionTemplateLiteral) {
				return first.Text(), true
			}
		}
	}
	return "", false
}

// buildSortedResultTracker records symbols initialized from `.sort()` / `.toSorted()` or
// mutated in-place by `.sort()` along with the earliest source offset after sorting.
func buildSortedResultTracker(chk *shimchecker.Checker, sf *shimast.SourceFile) map[*shimast.Symbol]int {
	sortedAfter := map[*shimast.Symbol]int{}
	record := func(sym *shimast.Symbol, pos int) {
		if sym == nil {
			return
		}
		if prev, exists := sortedAfter[sym]; !exists || pos < prev {
			sortedAfter[sym] = pos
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
			if vd.Name() != nil && vd.Name().Kind == shimast.KindIdentifier && vd.Initializer != nil {
				initU := unwrapParens(vd.Initializer)
				if isSortMethodCall(initU) {
					record(chk.GetSymbolAtLocation(vd.Name()), vd.End())
				} else if initU.Kind == shimast.KindIdentifier {
					if srcSym := chk.GetSymbolAtLocation(initU); srcSym != nil {
						if prevPos, ok := sortedAfter[srcSym]; ok && vd.Pos() >= prevPos {
							record(chk.GetSymbolAtLocation(vd.Name()), vd.End())
						}
					}
				}
			}
		case shimast.KindBinaryExpression:
			be := n.AsBinaryExpression()
			if be.OperatorToken != nil && be.OperatorToken.Kind == shimast.KindEqualsToken {
				lhs := unwrapParens(be.Left)
				rhs := unwrapParens(be.Right)
				if lhs.Kind == shimast.KindIdentifier && isSortMethodCall(rhs) {
					record(chk.GetSymbolAtLocation(lhs), n.End())
				}
			}
		case shimast.KindCallExpression:
			ce := n.AsCallExpression()
			if isInPlaceSortCall(ce) {
				pa := unwrapParens(ce.Expression).AsPropertyAccessExpression()
				recv := unwrapParens(pa.Expression)
				if recv != nil && recv.Kind == shimast.KindIdentifier {
					record(chk.GetSymbolAtLocation(recv), n.End())
				}
			}
		}
		n.ForEachChild(func(child *shimast.Node) bool {
			walk(child)
			return false
		})
	}
	walk(sf.AsNode())
	return sortedAfter
}

func isSortMethodCall(expr *shimast.Node) bool {
	u := unwrapParens(expr)
	if u == nil || u.Kind != shimast.KindCallExpression {
		return false
	}
	ce := u.AsCallExpression()
	callee := unwrapParens(ce.Expression)
	if callee == nil || callee.Kind != shimast.KindPropertyAccessExpression {
		return false
	}
	pa := callee.AsPropertyAccessExpression()
	if pa.Name() == nil {
		return false
	}
	name := pa.Name().Text()
	return name == "sort" || name == "toSorted"
}

func isInPlaceSortCall(ce *shimast.CallExpression) bool {
	if ce == nil {
		return false
	}
	callee := unwrapParens(ce.Expression)
	if callee == nil || callee.Kind != shimast.KindPropertyAccessExpression {
		return false
	}
	pa := callee.AsPropertyAccessExpression()
	return pa.Name() != nil && pa.Name().Text() == "sort"
}

// ----------------------------------------------------------------------------
// Rule 801: PRO-ASPECT-PARSE-DONT-VALIDATE
// ----------------------------------------------------------------------------

func isProAspectValidatorCandidate(node *shimast.Node) bool {
	if node == nil {
		return false
	}
	switch node.Kind {
	case shimast.KindFunctionDeclaration:
		return node.AsFunctionDeclaration().Body != nil
	case shimast.KindMethodDeclaration:
		return node.AsMethodDeclaration().Body != nil
	case shimast.KindArrowFunction, shimast.KindFunctionExpression:
		if node.Body() == nil {
			return false
		}
		// Skip inline callback predicates passed directly to calls (e.g. `arr.filter(s => s.length > 0)`).
		parent := node.Parent
		for parent != nil && parent.Kind == shimast.KindParenthesizedExpression {
			parent = parent.Parent
		}
		if parent != nil && (parent.Kind == shimast.KindCallExpression || parent.Kind == shimast.KindNewExpression) {
			return false
		}
		return true
	}
	return false
}

func isBareBooleanType(t *shimchecker.Type) bool {
	if t == nil {
		return false
	}
	flags := t.Flags()
	if (flags & shimchecker.TypeFlagsBooleanLike) != 0 {
		return true
	}
	if t.IsUnion() {
		types := t.Types()
		if len(types) == 0 {
			return false
		}
		for _, m := range types {
			if m == nil || (m.Flags()&shimchecker.TypeFlagsBooleanLike) == 0 {
				return false
			}
		}
		return true
	}
	return false
}

func isBareUnbrandedPrimitiveOrNullable(chk *shimchecker.Checker, t *shimchecker.Type) bool {
	if t == nil {
		return false
	}
	if isBrandedType(chk, t) {
		return false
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
			return isBareUnbrandedPrimitiveOrNullable(chk, nonNullish[0])
		}
		return false
	}
	flags := t.Flags()
	if flags == shimchecker.TypeFlagsString || flags == shimchecker.TypeFlagsNumber || flags == shimchecker.TypeFlagsBigInt {
		return true
	}
	if (flags&shimchecker.TypeFlagsObject) != 0 && !t.IsIntersection() {
		if chk.IsArrayType(t) {
			return true
		}
		sym := t.Symbol()
		if sym == nil {
			sym = shimchecker.Type_getTypeNameSymbol(t)
		}
		if sym != nil {
			switch shimast.SymbolNameOf(sym) {
			case "Uint8Array", "Uint16Array", "Uint32Array", "Int8Array", "Int16Array", "Int32Array",
				"Float32Array", "Float64Array", "ReadonlyArray", "Array":
				return true
			}
		}
	}
	return false
}

func returnTypeCarriesBrand(chk *shimchecker.Checker, t *shimchecker.Type) bool {
	return returnTypeCarriesBrandRec(chk, t, map[*shimchecker.Type]bool{}, 0)
}

func returnTypeCarriesBrandRec(chk *shimchecker.Checker, t *shimchecker.Type, seen map[*shimchecker.Type]bool, depth int) bool {
	if t == nil || depth > 5 || seen[t] {
		return false
	}
	seen[t] = true
	if isBrandedType(chk, t) {
		return true
	}
	if t.IsUnion() {
		for _, m := range t.Types() {
			if m == nil {
				continue
			}
			if (m.Flags() & (shimchecker.TypeFlagsUndefined | shimchecker.TypeFlagsNull | shimchecker.TypeFlagsVoid)) != 0 {
				continue
			}
			if returnTypeCarriesBrandRec(chk, m, seen, depth+1) {
				return true
			}
		}
		return false
	}
	if (t.Flags() & shimchecker.TypeFlagsObject) != 0 {
		sym := t.Symbol()
		if sym == nil {
			sym = shimchecker.Type_getTypeNameSymbol(t)
		}
		if sym != nil {
			name := shimast.SymbolNameOf(sym)
			if name == "Promise" || name == "PromiseLike" {
				for _, arg := range chk.GetTypeArguments(t) {
					if returnTypeCarriesBrandRec(chk, arg, seen, depth+1) {
						return true
					}
				}
				return false
			}
		}
		for _, prop := range chk.GetPropertiesOfType(t) {
			if prop == nil {
				continue
			}
			pName := shimast.SymbolNameOf(prop)
			if pName == "value" || pName == "data" || pName == "ok" || pName == "result" {
				pt := shimchecker.Checker_getTypeOfSymbol(chk, prop)
				if returnTypeCarriesBrandRec(chk, pt, seen, depth+1) {
					return true
				}
			}
		}
	}
	return false
}

type domainInvariantHit struct {
	kind       string
	suggestion string
	subject    string
	isNonEmpty bool
}

func (a *programAnalyzer) checkProAspectParseDontValidate(sf *shimast.SourceFile, fnNode *shimast.Node, regexConstants map[*shimast.Symbol]string) {
	if isAmbientDeclaration(fnNode) {
		return
	}
	// If return type is already a branded type predicate (`x is Branded`), clean.
	if retTypeNode := fnNode.Type(); retTypeNode != nil && retTypeNode.Kind == shimast.KindTypePredicate {
		tp := retTypeNode.AsTypePredicateNode()
		if tp != nil && tp.Type != nil {
			predType := a.checker.GetTypeFromTypeNode(tp.Type)
			if isBrandedType(a.checker, predType) {
				return
			}
		}
	}

	var retType *shimchecker.Type
	if retTypeNode := fnNode.Type(); retTypeNode != nil {
		retType = a.checker.GetTypeFromTypeNode(retTypeNode)
	} else {
		fnType := a.checker.GetTypeAtLocation(fnNode)
		if fnType != nil {
			if sigs := a.checker.GetSignaturesOfType(fnType, shimchecker.SignatureKindCall); len(sigs) > 0 {
				retType = shimchecker.Checker_getReturnTypeOfSignature(a.checker, sigs[0])
			}
		}
	}
	if retType == nil || returnTypeCarriesBrand(a.checker, retType) {
		return
	}
	returnsBool := isBareBooleanType(retType)
	returnsBarePrim := !returnsBool && isBareUnbrandedPrimitiveOrNullable(a.checker, retType)
	if !returnsBool && !returnsBarePrim {
		return
	}

	body := fnNode.Body()
	if body == nil {
		return
	}

	// Collect parameter symbols and locals for subject resolution.
	paramAndLocalSyms := map[*shimast.Symbol]bool{}
	for _, p := range fnNode.Parameters() {
		pd := p.AsParameterDeclaration()
		if pd != nil && pd.Name() != nil && pd.Name().Kind == shimast.KindIdentifier {
			if sym := a.checker.GetSymbolAtLocation(pd.Name()); sym != nil {
				paramAndLocalSyms[sym] = true
			}
		}
	}

	var strongHit *domainInvariantHit
	var nonEmptyHit *domainInvariantHit
	hasThrowOrNullReturn := false
	returnsSubjectIdent := false
	hasBoolReturn := false
	hasNonEmptyDirectReturn := false

	// Check if an identifier/expression is an unbranded parameter or local.
	isUnbrandedSubject := func(expr *shimast.Node) (string, bool) {
		u := unwrapParens(expr)
		if u == nil {
			return "", false
		}
		t := a.checker.GetTypeAtLocation(u)
		if t != nil && isBrandedType(a.checker, t) {
			return "", false
		}
		if u.Kind == shimast.KindIdentifier {
			sym := a.checker.GetSymbolAtLocation(u)
			if sym != nil && paramAndLocalSyms[sym] {
				return u.AsIdentifier().Text, true
			}
		}
		return nodeText(sf, u), t != nil && !isBrandedType(a.checker, t)
	}

	var scanBody func(n *shimast.Node)
	scanBody = func(n *shimast.Node) {
		if n == nil {
			return
		}
		// Do not cross into nested function bodies.
		if n != fnNode && isFunctionLikeBodyOwner(n.Kind) {
			return
		}
		switch n.Kind {
		case shimast.KindVariableDeclaration:
			vd := n.AsVariableDeclaration()
			if vd.Name() != nil && vd.Name().Kind == shimast.KindIdentifier {
				if sym := a.checker.GetSymbolAtLocation(vd.Name()); sym != nil {
					paramAndLocalSyms[sym] = true
				}
			}

		case shimast.KindThrowStatement:
			hasThrowOrNullReturn = true

		case shimast.KindReturnStatement:
			rs := n.AsReturnStatement()
			if rs != nil && rs.Expression != nil {
				re := unwrapParens(rs.Expression)
				switch re.Kind {
				case shimast.KindNullKeyword, shimast.KindUndefinedKeyword:
					hasThrowOrNullReturn = true
				case shimast.KindTrueKeyword, shimast.KindFalseKeyword:
					hasBoolReturn = true
				case shimast.KindIdentifier:
					if re.AsIdentifier().Text == "undefined" {
						hasThrowOrNullReturn = true
					} else if sym := a.checker.GetSymbolAtLocation(re); sym != nil && paramAndLocalSyms[sym] {
						returnsSubjectIdent = true
					}
				default:
					if _, ok := matchNonEmptyExpr(sf, re, isUnbrandedSubject); ok {
						hasNonEmptyDirectReturn = true
					}
				}
			}

		case shimast.KindBinaryExpression:
			if strongHit == nil {
				if hit := matchStrongBinaryInvariant(a.checker, sf, n, isUnbrandedSubject); hit != nil {
					strongHit = hit
				}
			}
			if nonEmptyHit == nil {
				if subj, ok := matchNonEmptyExpr(sf, n, isUnbrandedSubject); ok {
					nonEmptyHit = &domainInvariantHit{
						kind:       "non-empty check",
						suggestion: "NonEmpty",
						subject:    subj,
						isNonEmpty: true,
					}
				}
			}

		case shimast.KindCallExpression:
			if strongHit == nil {
				if hit := matchRegexValidatorCall(a.checker, sf, n.AsCallExpression(), regexConstants, isUnbrandedSubject); hit != nil {
					strongHit = hit
				}
			}
		}

		n.ForEachChild(func(child *shimast.Node) bool {
			scanBody(child)
			return false
		})
	}

	// Arrow function with concise expression body (`(s: string) => s.length > 0`).
	if body.Kind != shimast.KindBlock {
		if _, ok := matchNonEmptyExpr(sf, body, isUnbrandedSubject); ok {
			hasNonEmptyDirectReturn = true
		}
		scanBody(body)
	} else {
		scanBody(body)
	}

	var hit *domainInvariantHit
	if strongHit != nil {
		if returnsBool || hasThrowOrNullReturn || returnsSubjectIdent {
			hit = strongHit
		}
	} else if nonEmptyHit != nil {
		if returnsBool && (hasNonEmptyDirectReturn || hasBoolReturn) {
			hit = nonEmptyHit
		} else if returnsBarePrim && hasThrowOrNullReturn && returnsSubjectIdent {
			hit = nonEmptyHit
		}
	}

	if hit == nil {
		return
	}

	anchor := fnNode
	switch fnNode.Kind {
	case shimast.KindFunctionDeclaration:
		if name := fnNode.AsFunctionDeclaration().Name(); name != nil {
			anchor = name
		}
	case shimast.KindMethodDeclaration:
		if name := fnNode.AsMethodDeclaration().Name(); name != nil {
			anchor = name
		}
	}
	retKind := a.checker.TypeToString(retType)
	a.report(sf, anchor, CodeProAspectParseDontValidate, RuleProAspectParseDontValidate,
		fmt.Sprintf("function validates domain invariant (%s) yet returns unbranded %q; parse and mint a branded `%s` / `[ASPECT_BRAND]` type or `@establish` type predicate instead.",
			hit.kind, retKind, hit.suggestion))
}

func matchStrongBinaryInvariant(chk *shimchecker.Checker, sf *shimast.SourceFile, node *shimast.Node, isUnbrandedSubject func(*shimast.Node) (string, bool)) *domainInvariantHit {
	be := node.AsBinaryExpression()
	if be == nil || be.OperatorToken == nil {
		return nil
	}
	op := be.OperatorToken.Kind
	left := unwrapParens(be.Left)
	right := unwrapParens(be.Right)
	if left == nil || right == nil {
		return nil
	}

	// 1. pow2: `(n & (n - 1)) === 0` or `(n & (n - 1)) !== 0`
	if op == shimast.KindEqualsEqualsEqualsToken || op == shimast.KindExclamationEqualsEqualsToken ||
		op == shimast.KindEqualsEqualsToken || op == shimast.KindExclamationEqualsToken {
		if subj, ok := matchPow2ZeroComparison(sf, left, right, isUnbrandedSubject); ok {
			return &domainInvariantHit{kind: "pow2 `(n & (n - 1)) === 0`", suggestion: "Pow2Length", subject: subj}
		}
		if subj, ok := matchPow2ZeroComparison(sf, right, left, isUnbrandedSubject); ok {
			return &domainInvariantHit{kind: "pow2 `(n & (n - 1)) === 0`", suggestion: "Pow2Length", subject: subj}
		}
	}

	// 2. length === 32 / byteLength === 32 (or !== 32)
	if op == shimast.KindEqualsEqualsEqualsToken || op == shimast.KindExclamationEqualsEqualsToken ||
		op == shimast.KindEqualsEqualsToken || op == shimast.KindExclamationEqualsToken {
		if subj, ok := matchDigestLength32(left, right, isUnbrandedSubject); ok {
			return &domainInvariantHit{kind: "length === 32", suggestion: "ExactByteLength<32> / Digest32Bytes", subject: subj}
		}
		if subj, ok := matchDigestLength32(right, left, isUnbrandedSubject); ok {
			return &domainInvariantHit{kind: "length === 32", suggestion: "ExactByteLength<32> / Digest32Bytes", subject: subj}
		}
	}

	// 3. port 1..65535 (comparison against 65535 / 0xffff)
	if op == shimast.KindLessThanEqualsToken || op == shimast.KindGreaterThanToken ||
		op == shimast.KindLessThanToken || op == shimast.KindGreaterThanEqualsToken {
		if subj, ok := matchPortBound65535(left, right, isUnbrandedSubject); ok {
			return &domainInvariantHit{kind: "port 1..65535", suggestion: "NetworkPort", subject: subj}
		}
		if subj, ok := matchPortBound65535(right, left, isUnbrandedSubject); ok {
			return &domainInvariantHit{kind: "port 1..65535", suggestion: "NetworkPort", subject: subj}
		}
	}

	// 4. ASCII byte/charCode check: `charCodeAt(i) >= 0x80` / `> 0x7f` / `< 0x80` / `<= 127` or `(b & 0x80) !== 0`
	if subj, ok := matchAsciiComparison(chk, sf, op, left, right, isUnbrandedSubject); ok {
		return &domainInvariantHit{kind: "ASCII range check", suggestion: "Ascii", subject: subj}
	}
	if subj, ok := matchAsciiComparison(chk, sf, op, right, left, isUnbrandedSubject); ok {
		return &domainInvariantHit{kind: "ASCII range check", suggestion: "Ascii", subject: subj}
	}

	return nil
}

func matchPow2ZeroComparison(sf *shimast.SourceFile, bitSide, zeroSide *shimast.Node, isUnbrandedSubject func(*shimast.Node) (string, bool)) (string, bool) {
	zv, ok := parseNumericLiteralExpr(zeroSide)
	if !ok || zv != 0 {
		return "", false
	}
	if bitSide.Kind != shimast.KindBinaryExpression {
		return "", false
	}
	andExpr := bitSide.AsBinaryExpression()
	if andExpr.OperatorToken == nil || andExpr.OperatorToken.Kind != shimast.KindAmpersandToken {
		return "", false
	}
	checkPair := func(a, b *shimast.Node) (string, bool) {
		au := unwrapParens(a)
		bu := unwrapParens(b)
		if au == nil || bu == nil || bu.Kind != shimast.KindBinaryExpression {
			return "", false
		}
		sub := bu.AsBinaryExpression()
		if sub.OperatorToken == nil || sub.OperatorToken.Kind != shimast.KindMinusToken {
			return "", false
		}
		one, ok := parseNumericLiteralExpr(sub.Right)
		if !ok || one != 1 {
			return "", false
		}
		if nodeText(sf, au) != nodeText(sf, unwrapParens(sub.Left)) {
			return "", false
		}
		// Subject may be `n` or `buf.length`.
		target := au
		if au.Kind == shimast.KindPropertyAccessExpression {
			pa := au.AsPropertyAccessExpression()
			if pa.Name() != nil && (pa.Name().Text() == "length" || pa.Name().Text() == "byteLength") {
				target = pa.Expression
			}
		}
		return isUnbrandedSubject(target)
	}
	if subj, ok := checkPair(andExpr.Left, andExpr.Right); ok {
		return subj, true
	}
	return checkPair(andExpr.Right, andExpr.Left)
}

func matchDigestLength32(propSide, numSide *shimast.Node, isUnbrandedSubject func(*shimast.Node) (string, bool)) (string, bool) {
	v, ok := parseNumericLiteralExpr(numSide)
	if !ok || v != 32 {
		return "", false
	}
	if propSide.Kind != shimast.KindPropertyAccessExpression {
		return "", false
	}
	pa := propSide.AsPropertyAccessExpression()
	if pa.Name() == nil {
		return "", false
	}
	prop := pa.Name().Text()
	if prop != "length" && prop != "byteLength" {
		return "", false
	}
	return isUnbrandedSubject(pa.Expression)
}

func matchPortBound65535(subjSide, numSide *shimast.Node, isUnbrandedSubject func(*shimast.Node) (string, bool)) (string, bool) {
	v, ok := parseNumericLiteralExpr(numSide)
	if !ok || v != 65535 {
		return "", false
	}
	return isUnbrandedSubject(subjSide)
}

func matchAsciiComparison(chk *shimchecker.Checker, sf *shimast.SourceFile, op shimast.Kind, lhs, rhs *shimast.Node, isUnbrandedSubject func(*shimast.Node) (string, bool)) (string, bool) {
	// Form 1: `(x & 0x80) !== 0` / `(x & 0x80) === 0`
	if op == shimast.KindEqualsEqualsEqualsToken || op == shimast.KindExclamationEqualsEqualsToken ||
		op == shimast.KindEqualsEqualsToken || op == shimast.KindExclamationEqualsToken {
		if zv, ok := parseNumericLiteralExpr(rhs); ok && zv == 0 && lhs.Kind == shimast.KindBinaryExpression {
			andExpr := lhs.AsBinaryExpression()
			if andExpr.OperatorToken != nil && andExpr.OperatorToken.Kind == shimast.KindAmpersandToken {
				if m, ok := parseNumericLiteralExpr(andExpr.Right); ok && m == 0x80 {
					return extractAsciiSubject(andExpr.Left, isUnbrandedSubject)
				}
				if m, ok := parseNumericLiteralExpr(andExpr.Left); ok && m == 0x80 {
					return extractAsciiSubject(andExpr.Right, isUnbrandedSubject)
				}
			}
		}
		return "", false
	}
	// Form 2: `s.charCodeAt(i) >= 0x80` / `> 0x7f` / `< 0x80` / `<= 127` or `bytes[i] >= 0x80`
	if op != shimast.KindGreaterThanEqualsToken && op != shimast.KindGreaterThanToken &&
		op != shimast.KindLessThanToken && op != shimast.KindLessThanEqualsToken {
		return "", false
	}
	v, ok := parseNumericLiteralExpr(rhs)
	if !ok || (v != 0x80 && v != 0x7f) {
		return "", false
	}
	return extractAsciiSubject(lhs, isUnbrandedSubject)
}

func extractAsciiSubject(expr *shimast.Node, isUnbrandedSubject func(*shimast.Node) (string, bool)) (string, bool) {
	u := unwrapParens(expr)
	if u == nil {
		return "", false
	}
	// `s.charCodeAt(i)` or `s.codePointAt(i)`
	if u.Kind == shimast.KindCallExpression {
		ce := u.AsCallExpression()
		callee := unwrapParens(ce.Expression)
		if callee != nil && callee.Kind == shimast.KindPropertyAccessExpression {
			pa := callee.AsPropertyAccessExpression()
			if pa.Name() != nil && (pa.Name().Text() == "charCodeAt" || pa.Name().Text() == "codePointAt") {
				return isUnbrandedSubject(pa.Expression)
			}
		}
	}
	// `bytes[i]`
	if u.Kind == shimast.KindElementAccessExpression {
		return isUnbrandedSubject(u.AsElementAccessExpression().Expression)
	}
	// Local byte variable `b` (e.g. `const b = bytes[i]; if ((b & 0x80) !== 0)`)
	if u.Kind == shimast.KindIdentifier {
		return isUnbrandedSubject(u)
	}
	return "", false
}

func matchRegexValidatorCall(chk *shimchecker.Checker, sf *shimast.SourceFile, ce *shimast.CallExpression, regexConstants map[*shimast.Symbol]string, isUnbrandedSubject func(*shimast.Node) (string, bool)) *domainInvariantHit {
	if ce == nil || ce.Expression == nil {
		return nil
	}
	callee := unwrapParens(ce.Expression)
	if callee == nil || callee.Kind != shimast.KindPropertyAccessExpression {
		return nil
	}
	pa := callee.AsPropertyAccessExpression()
	if pa.Name() == nil {
		return nil
	}
	method := pa.Name().Text()
	var regexExpr, subjExpr *shimast.Node
	if method == "test" && ce.Arguments != nil && len(ce.Arguments.Nodes) >= 1 {
		regexExpr = pa.Expression
		subjExpr = ce.Arguments.Nodes[0]
	} else if method == "match" && ce.Arguments != nil && len(ce.Arguments.Nodes) >= 1 {
		subjExpr = pa.Expression
		regexExpr = ce.Arguments.Nodes[0]
	} else {
		return nil
	}
	pattern, ok := resolveRegexPattern(chk, sf, regexExpr, regexConstants)
	if !ok {
		return nil
	}
	subj, ok := isUnbrandedSubject(subjExpr)
	if !ok {
		return nil
	}
	if looksLikeHex64Regex(pattern) {
		return &domainInvariantHit{kind: "hex64 regex", suggestion: "HexDigest64 / Blake3Hex / Sha256Hex", subject: subj}
	}
	if looksLikeAsciiRegex(pattern) {
		return &domainInvariantHit{kind: "ASCII regex", suggestion: "Ascii", subject: subj}
	}
	return nil
}

func resolveRegexPattern(chk *shimchecker.Checker, sf *shimast.SourceFile, expr *shimast.Node, regexConstants map[*shimast.Symbol]string) (string, bool) {
	if pat, ok := extractRegexPattern(sf, expr, regexConstants); ok {
		return pat, true
	}
	u := unwrapParens(expr)
	if u != nil && u.Kind == shimast.KindIdentifier && regexConstants != nil {
		if sym := chk.GetSymbolAtLocation(u); sym != nil {
			if pat, ok := regexConstants[sym]; ok {
				return pat, true
			}
		}
	}
	return "", false
}

func looksLikeHex64Regex(pattern string) bool {
	lower := strings.ToLower(pattern)
	hasHexClass := strings.Contains(lower, "[0-9a-f") || strings.Contains(lower, "[a-f0-9")
	return hasHexClass && strings.Contains(lower, "{64}")
}

func looksLikeAsciiRegex(pattern string) bool {
	lower := strings.ToLower(pattern)
	return strings.Contains(lower, `\x00-\x7f`) ||
		strings.Contains(lower, `\u0000-\u007f`) ||
		strings.Contains(lower, `\x80-\xff`) ||
		strings.Contains(lower, `\u0080-\uffff`)
}

func matchNonEmptyExpr(sf *shimast.SourceFile, expr *shimast.Node, isUnbrandedSubject func(*shimast.Node) (string, bool)) (string, bool) {
	u := unwrapParens(expr)
	if u == nil || u.Kind != shimast.KindBinaryExpression {
		return "", false
	}
	be := u.AsBinaryExpression()
	if be.OperatorToken == nil {
		return "", false
	}
	op := be.OperatorToken.Kind
	if op != shimast.KindGreaterThanToken && op != shimast.KindGreaterThanEqualsToken &&
		op != shimast.KindLessThanToken && op != shimast.KindLessThanEqualsToken &&
		op != shimast.KindEqualsEqualsEqualsToken && op != shimast.KindExclamationEqualsEqualsToken &&
		op != shimast.KindEqualsEqualsToken && op != shimast.KindExclamationEqualsToken {
		return "", false
	}
	checkPair := func(propSide, numSide *shimast.Node) (string, bool) {
		v, ok := parseNumericLiteralExpr(numSide)
		if !ok || (v != 0 && v != 1) {
			return "", false
		}
		if v == 1 && op != shimast.KindGreaterThanEqualsToken && op != shimast.KindLessThanToken {
			return "", false
		}
		pu := unwrapParens(propSide)
		if pu == nil || pu.Kind != shimast.KindPropertyAccessExpression {
			return "", false
		}
		pa := pu.AsPropertyAccessExpression()
		if pa.Name() == nil {
			return "", false
		}
		prop := pa.Name().Text()
		if prop != "length" && prop != "byteLength" {
			return "", false
		}
		target := unwrapParens(pa.Expression)
		// Handle `s.trim().length > 0`
		if target != nil && target.Kind == shimast.KindCallExpression {
			tce := target.AsCallExpression()
			tcallee := unwrapParens(tce.Expression)
			if tcallee != nil && tcallee.Kind == shimast.KindPropertyAccessExpression {
				tpa := tcallee.AsPropertyAccessExpression()
				if tpa.Name() != nil && tpa.Name().Text() == "trim" {
					target = tpa.Expression
				}
			}
		}
		return isUnbrandedSubject(target)
	}
	if subj, ok := checkPair(be.Left, be.Right); ok {
		return subj, true
	}
	return checkPair(be.Right, be.Left)
}

// ----------------------------------------------------------------------------
// Rule 802: PRO-ASPECT-NO-BRAND-STRIPPING
// ----------------------------------------------------------------------------

var rawIOSinkReceivers = map[string]bool{
	"console":     true,
	"process":     true,
	"stdout":      true,
	"stderr":      true,
	"fs":          true,
	"socket":      true,
	"stream":      true,
	"writer":      true,
	"sink":        true,
	"logger":      true,
	"transport":   true,
	"conn":        true,
	"Buffer":      true,
	"TextEncoder": true,
	"TextDecoder": true,
	"JSON":        true,
	"Bun":         true,
}

var rawIOSinkNames = map[string]bool{
	"write":         true,
	"writeSync":     true,
	"writeFile":     true,
	"writeFileSync": true,
	"writeBytes":    true,
	"writeString":   true,
	"writeAll":      true,
	"writeRaw":      true,
	"appendFile":    true,
	"send":          true,
	"sendBytes":     true,
	"sendRaw":       true,
	"log":           true,
	"info":          true,
	"warn":          true,
	"error":         true,
	"debug":         true,
	"trace":         true,
	"print":         true,
	"println":       true,
	"flush":         true,
	"emitRaw":       true,
	"encodeRaw":     true,
	"serializeRaw":  true,
	"rawWrite":      true,
	"sinkWrite":     true,
	"fsWrite":       true,
	"expect":        true,
	"assert":        true,
}

func isRawIOSinkCallee(callee *shimast.Node) bool {
	u := unwrapParens(callee)
	if u == nil {
		return true
	}
	if u.Kind == shimast.KindIdentifier {
		return rawIOSinkNames[u.AsIdentifier().Text]
	}
	if u.Kind == shimast.KindPropertyAccessExpression {
		pa := u.AsPropertyAccessExpression()
		if pa.Name() != nil && rawIOSinkNames[pa.Name().Text()] {
			return true
		}
		if pa.Expression != nil && pa.Expression.Kind == shimast.KindIdentifier {
			if rawIOSinkReceivers[pa.Expression.AsIdentifier().Text] {
				return true
			}
		}
		if pa.Expression != nil && pa.Expression.Kind == shimast.KindPropertyAccessExpression {
			sub := pa.Expression.AsPropertyAccessExpression()
			if sub.Name() != nil && rawIOSinkReceivers[sub.Name().Text()] {
				return true
			}
		}
	}
	return false
}

func isBareStrippableParamType(chk *shimchecker.Checker, t *shimchecker.Type) string {
	if t == nil {
		return ""
	}
	if isBrandedType(chk, t) {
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
			return isBareStrippableParamType(chk, nonNullish[0])
		}
		return ""
	}
	flags := t.Flags()
	if (flags & shimchecker.TypeFlagsTypeParameter) != 0 {
		return ""
	}
	if flags == shimchecker.TypeFlagsString {
		return "string"
	}
	if flags == shimchecker.TypeFlagsNumber {
		return "number"
	}
	if (flags&shimchecker.TypeFlagsObject) != 0 && !t.IsIntersection() {
		sym := t.Symbol()
		if sym == nil {
			sym = shimchecker.Type_getTypeNameSymbol(t)
		}
		if sym != nil {
			switch shimast.SymbolNameOf(sym) {
			case "Uint8Array":
				return "Uint8Array"
			case "ReadonlyArray":
				return "readonly T[]"
			case "Array":
				return "T[]"
			}
		}
		if chk.IsArrayType(t) {
			return "readonly T[]"
		}
	}
	return ""
}

func (a *programAnalyzer) checkProAspectNoBrandStripping(sf *shimast.SourceFile, relFile string, callNode, calleeExpr *shimast.Node, args *shimast.NodeList) {
	if args == nil || len(args.Nodes) == 0 {
		return
	}
	if isRawIOSinkCallee(calleeExpr) || isWideningExemptCallee(calleeExpr) {
		return
	}
	sig := a.checker.GetResolvedSignature(callNode)
	if sig == nil {
		return
	}
	sigDecl := sig.Declaration()
	if sigDecl == nil || isStdlibOrExternalDecl(sigDecl) {
		return
	}
	declSF := shimast.GetSourceFileOfNode(sigDecl)
	if declSF == nil || declSF.IsDeclarationFile {
		return
	}
	if isInEstablishMint(declSF, a.relPath(declSF), sigDecl) {
		return
	}

	params := shimchecker.Signature_parameters(sig)
	if len(params) == 0 {
		return
	}
	hasRest := shimchecker.Signature_hasRestParameter(sig)

	for i, arg := range args.Nodes {
		unwrapped := unwrapParens(arg)
		if unwrapped == nil || unwrapped.Kind == shimast.KindSpreadElement {
			continue
		}
		argType := a.checker.GetTypeAtLocation(unwrapped)
		if !isBrandedType(a.checker, argType) {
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
		if bare := isBareStrippableParamType(a.checker, paramType); bare != "" {
			a.report(sf, arg, CodeProAspectNoBrandStripping, RuleProAspectNoBrandStripping,
				fmt.Sprintf("passing branded argument (%s) into unbranded `%s` parameter strips its [ASPECT_BRAND]; preserve the aspect brand in the callee signature or thread a generic type.",
					a.checker.TypeToString(argType), bare))
		}
	}
}

// ----------------------------------------------------------------------------
// Rule 803: PRO-ASPECT-SORTED-ALGORITHMIC-BYPASS
// ----------------------------------------------------------------------------

func hasSortedAspect(tags map[string]bool) string {
	// Deterministic ordering over tags.
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if k == "StrictlySorted" || strings.HasPrefix(k, "StrictlySorted(") {
			return k
		}
	}
	for _, k := range keys {
		if k == "Sorted" || k == "SortedAsc" || k == "SortedDesc" || strings.HasPrefix(k, "Sorted(") {
			return k
		}
	}
	return ""
}

func isSortResultExpr(chk *shimchecker.Checker, expr *shimast.Node, usePos int, sortedAfterPos map[*shimast.Symbol]int) bool {
	u := unwrapParens(expr)
	if u == nil {
		return false
	}
	if isSortMethodCall(u) {
		return true
	}
	if u.Kind == shimast.KindIdentifier && sortedAfterPos != nil {
		if sym := chk.GetSymbolAtLocation(u); sym != nil {
			if afterPos, ok := sortedAfterPos[sym]; ok && usePos >= afterPos {
				return true
			}
		}
	}
	return false
}

func (a *programAnalyzer) checkProAspectSortedAlgoBypass(sf *shimast.SourceFile, ce *shimast.CallExpression, sortedAfterPos map[*shimast.Symbol]int) {
	if ce == nil || ce.Expression == nil {
		return
	}
	callee := unwrapParens(ce.Expression)
	if callee == nil || callee.Kind != shimast.KindPropertyAccessExpression {
		return
	}
	pa := callee.AsPropertyAccessExpression()
	if pa.Name() == nil || pa.Expression == nil {
		return
	}
	method := pa.Name().Text()
	callNode := ce.AsNode()

	// 1. Linear `.find` / `.findIndex` / `.includes` / `.indexOf`
	switch method {
	case "find", "findIndex", "includes", "indexOf":
		recv := unwrapParens(pa.Expression)
		recvType := a.checker.GetTypeAtLocation(recv)
		if tag := hasSortedAspect(collectAspectTags(a.checker, recvType)); tag != "" {
			a.report(sf, callNode, CodeProAspectSortedAlgoBypass, RuleProAspectSortedAlgoBypass,
				fmt.Sprintf("linear `.%s()` on %s receiver discards O(log n) sorted invariant; use binary search instead.", method, tag))
			return
		}
		if isSortResultExpr(a.checker, recv, callNode.Pos(), sortedAfterPos) {
			a.report(sf, callNode, CodeProAspectSortedAlgoBypass, RuleProAspectSortedAlgoBypass,
				fmt.Sprintf("linear `.%s()` on `.sort()`/`.toSorted()` result without `Sorted` branding; brand as `Sorted` and use binary search instead.", method))
			return
		}
		return
	}

	// 2. `Math.min(...xs)` / `Math.max(...xs)`
	if (method == "min" || method == "max") && pa.Expression.Kind == shimast.KindIdentifier && pa.Expression.AsIdentifier().Text == "Math" {
		if ce.Arguments == nil {
			return
		}
		for _, arg := range ce.Arguments.Nodes {
			if arg == nil || arg.Kind != shimast.KindSpreadElement {
				continue
			}
			spreadExpr := unwrapParens(arg.AsSpreadElement().Expression)
			spreadType := a.checker.GetTypeAtLocation(spreadExpr)
			if tag := hasSortedAspect(collectAspectTags(a.checker, spreadType)); tag != "" {
				a.report(sf, callNode, CodeProAspectSortedAlgoBypass, RuleProAspectSortedAlgoBypass,
					fmt.Sprintf("O(n) `Math.%s(...%s)` on %s sequence; read the boundary element in O(1) instead.", method, nodeText(sf, spreadExpr), tag))
				return
			}
			if isSortResultExpr(a.checker, spreadExpr, callNode.Pos(), sortedAfterPos) {
				a.report(sf, callNode, CodeProAspectSortedAlgoBypass, RuleProAspectSortedAlgoBypass,
					fmt.Sprintf("O(n) `Math.%s(...%s)` on `.sort()`/`.toSorted()` result; brand as `Sorted` and read the boundary element in O(1).", method, nodeText(sf, spreadExpr)))
				return
			}
		}
		return
	}

	// 3. `Math.min.apply(null, xs)` / `Math.max.apply(null, xs)`
	if method == "apply" && pa.Expression.Kind == shimast.KindPropertyAccessExpression && ce.Arguments != nil && len(ce.Arguments.Nodes) >= 2 {
		sub := pa.Expression.AsPropertyAccessExpression()
		if sub.Expression != nil && sub.Expression.Kind == shimast.KindIdentifier && sub.Expression.AsIdentifier().Text == "Math" &&
			sub.Name() != nil && (sub.Name().Text() == "min" || sub.Name().Text() == "max") {
			arrArg := unwrapParens(ce.Arguments.Nodes[1])
			arrType := a.checker.GetTypeAtLocation(arrArg)
			if tag := hasSortedAspect(collectAspectTags(a.checker, arrType)); tag != "" {
				a.report(sf, callNode, CodeProAspectSortedAlgoBypass, RuleProAspectSortedAlgoBypass,
					fmt.Sprintf("O(n) `Math.%s.apply(..., %s)` on %s sequence; read the boundary element in O(1) instead.", sub.Name().Text(), nodeText(sf, arrArg), tag))
				return
			}
			if isSortResultExpr(a.checker, arrArg, callNode.Pos(), sortedAfterPos) {
				a.report(sf, callNode, CodeProAspectSortedAlgoBypass, RuleProAspectSortedAlgoBypass,
					fmt.Sprintf("O(n) `Math.%s.apply(..., %s)` on `.sort()`/`.toSorted()` result; brand as `Sorted` and read the boundary element in O(1).", sub.Name().Text(), nodeText(sf, arrArg)))
				return
			}
		}
	}
}

// ----------------------------------------------------------------------------
// Rule 804: PRO-ASPECT-ASCII-UTF8-BYPASS
// ----------------------------------------------------------------------------

func matchAsciiUtf8Aspect(tags map[string]bool) string {
	for _, k := range []string{"HexLower", "JwtToken", "CompactJws", "SemVer", "ValidSemVer", "Ascii"} {
		if tags[k] {
			return k
		}
	}
	return ""
}

func matchLowercaseAspect(tags map[string]bool) string {
	for _, k := range []string{"NoAsciiUpper", "HexLower", "JwtToken", "CompactJws", "SemVer", "ValidSemVer", "Ascii"} {
		if tags[k] {
			return k
		}
	}
	return ""
}

func isTextEncoderExpr(chk *shimchecker.Checker, expr *shimast.Node) bool {
	u := unwrapParens(expr)
	if u == nil {
		return false
	}
	if u.Kind == shimast.KindNewExpression {
		ne := u.AsNewExpression()
		callee := unwrapParens(ne.Expression)
		if callee != nil && callee.Kind == shimast.KindIdentifier && callee.AsIdentifier().Text == "TextEncoder" {
			return true
		}
	}
	if t := chk.GetTypeAtLocation(u); t != nil {
		sym := t.Symbol()
		if sym == nil {
			sym = shimchecker.Type_getTypeNameSymbol(t)
		}
		if sym != nil && shimast.SymbolNameOf(sym) == "TextEncoder" {
			return true
		}
	}
	return false
}

func (a *programAnalyzer) checkProAspectAsciiUtf8BypassCall(sf *shimast.SourceFile, ce *shimast.CallExpression) {
	if ce == nil || ce.Expression == nil || ce.Arguments == nil || len(ce.Arguments.Nodes) == 0 {
		return
	}
	callee := unwrapParens(ce.Expression)
	if callee == nil || callee.Kind != shimast.KindPropertyAccessExpression {
		return
	}
	pa := callee.AsPropertyAccessExpression()
	if pa.Name() == nil || pa.Expression == nil {
		return
	}
	method := pa.Name().Text()
	arg0 := unwrapParens(ce.Arguments.Nodes[0])
	if arg0 == nil {
		return
	}

	// 1. `TextEncoder.encode(x)`
	if method == "encode" && isTextEncoderExpr(a.checker, pa.Expression) {
		argType := a.checker.GetTypeAtLocation(arg0)
		if tag := matchAsciiUtf8Aspect(collectAspectTags(a.checker, argType)); tag != "" {
			a.report(sf, ce.AsNode(), CodeProAspectAsciiUtf8Bypass, RuleProAspectAsciiUtf8Bypass,
				fmt.Sprintf("`TextEncoder.encode()` on %s-branded string bypasses 7-bit ASCII invariant; copy char codes directly without UTF-8 encoding.", tag))
		}
		return
	}

	// 2. `Buffer.byteLength(x[, encoding])`
	if method == "byteLength" && pa.Expression.Kind == shimast.KindIdentifier && pa.Expression.AsIdentifier().Text == "Buffer" {
		if len(ce.Arguments.Nodes) >= 2 {
			encArg := unwrapParens(ce.Arguments.Nodes[1])
			if encArg != nil && (encArg.Kind == shimast.KindStringLiteral || encArg.Kind == shimast.KindNoSubstitutionTemplateLiteral) {
				enc := strings.ToLower(encArg.Text())
				if enc != "utf8" && enc != "utf-8" && enc != "ascii" && enc != "latin1" {
					return
				}
			}
		}
		argType := a.checker.GetTypeAtLocation(arg0)
		if tag := matchAsciiUtf8Aspect(collectAspectTags(a.checker, argType)); tag != "" {
			a.report(sf, ce.AsNode(), CodeProAspectAsciiUtf8Bypass, RuleProAspectAsciiUtf8Bypass,
				fmt.Sprintf("`Buffer.byteLength()` on %s-branded string is redundant; ASCII strings satisfy `byteLength === length`.", tag))
		}
		return
	}
}

func (a *programAnalyzer) checkProAspectAsciiUtf8BypassEquality(sf *shimast.SourceFile, node *shimast.Node) {
	be := node.AsBinaryExpression()
	if be == nil || be.OperatorToken == nil {
		return
	}
	op := be.OperatorToken.Kind
	if op != shimast.KindEqualsEqualsEqualsToken && op != shimast.KindExclamationEqualsEqualsToken &&
		op != shimast.KindEqualsEqualsToken && op != shimast.KindExclamationEqualsToken {
		return
	}
	checkSide := func(side *shimast.Node) {
		u := unwrapParens(side)
		if u == nil || u.Kind != shimast.KindCallExpression {
			return
		}
		ce := u.AsCallExpression()
		if ce.Arguments != nil && len(ce.Arguments.Nodes) != 0 {
			return
		}
		callee := unwrapParens(ce.Expression)
		if callee == nil || callee.Kind != shimast.KindPropertyAccessExpression {
			return
		}
		pa := callee.AsPropertyAccessExpression()
		if pa.Name() == nil || pa.Name().Text() != "toLowerCase" || pa.Expression == nil {
			return
		}
		recvType := a.checker.GetTypeAtLocation(pa.Expression)
		if tag := matchLowercaseAspect(collectAspectTags(a.checker, recvType)); tag != "" {
			a.report(sf, u, CodeProAspectAsciiUtf8Bypass, RuleProAspectAsciiUtf8Bypass,
				fmt.Sprintf("`.toLowerCase()` in equality on %s-branded string bypasses static case/ASCII invariant; compare directly or use zero-alloc ASCII comparison.", tag))
		}
	}
	checkSide(be.Left)
	checkSide(be.Right)
}

// ----------------------------------------------------------------------------
// Rule 805: PRO-ASPECT-NUMERIC-POW2-NONZERO
// ----------------------------------------------------------------------------

func isProvenPow2Expr(chk *shimchecker.Checker, expr *shimast.Node) bool {
	u := unwrapParens(expr)
	if u == nil {
		return false
	}
	if v, ok := parseNumericLiteralExpr(u); ok {
		return isPowerOfTwoInt(v)
	}
	t := chk.GetTypeAtLocation(u)
	if v, ok := parseNumberLiteralType(chk, t); ok && isPowerOfTwoInt(v) {
		return true
	}
	if tags := collectAspectTags(chk, t); tags["Pow2Length"] {
		return true
	}
	// `buf.length` / `buf.byteLength` where `buf` carries `Pow2Length`
	if u.Kind == shimast.KindPropertyAccessExpression {
		pa := u.AsPropertyAccessExpression()
		if pa.Name() != nil && (pa.Name().Text() == "length" || pa.Name().Text() == "byteLength") {
			recvT := chk.GetTypeAtLocation(pa.Expression)
			if tags := collectAspectTags(chk, recvT); tags["Pow2Length"] {
				return true
			}
		}
	}
	return false
}

func isProvenNonZeroTags(tags map[string]bool) bool {
	if tags["NonZero"] || tags["Pow2Length"] {
		return true
	}
	for tag := range tags {
		if strings.HasPrefix(tag, "BoundedInt(") && strings.HasSuffix(tag, ")") {
			inner := tag[len("BoundedInt(") : len(tag)-1]
			parts := strings.Split(inner, ",")
			if len(parts) == 2 {
				lo, ok1 := parseIntLiteralString(parts[0])
				hi, ok2 := parseIntLiteralString(parts[1])
				if ok1 && ok2 && (lo > 0 || hi < 0) {
					return true
				}
			}
		}
	}
	return false
}

func isProvenNonEmptyTags(tags map[string]bool) bool {
	if tags["NonEmpty"] || tags["Pow2Length"] {
		return true
	}
	for tag := range tags {
		for _, prefix := range []string{"MinByteLength(", "ExactByteLength("} {
			if strings.HasPrefix(tag, prefix) && strings.HasSuffix(tag, ")") {
				inner := tag[len(prefix) : len(tag)-1]
				if v, ok := parseIntLiteralString(inner); ok && v >= 1 {
					return true
				}
			}
		}
	}
	return false
}

func isProvenNonZeroExpr(chk *shimchecker.Checker, expr *shimast.Node) bool {
	u := unwrapParens(expr)
	if u == nil {
		return false
	}
	if v, ok := parseNumericLiteralExpr(u); ok {
		return v != 0
	}
	t := chk.GetTypeAtLocation(u)
	if v, ok := parseNumberLiteralType(chk, t); ok && v != 0 {
		return true
	}
	if isProvenNonZeroTags(collectAspectTags(chk, t)) {
		return true
	}
	// `buf.length` / `buf.byteLength` where `buf` carries `NonEmpty` / `Pow2Length` / `MinByteLength(>=1)`
	if u.Kind == shimast.KindPropertyAccessExpression {
		pa := u.AsPropertyAccessExpression()
		if pa.Name() != nil && (pa.Name().Text() == "length" || pa.Name().Text() == "byteLength") {
			recvT := chk.GetTypeAtLocation(pa.Expression)
			if isProvenNonEmptyTags(collectAspectTags(chk, recvT)) {
				return true
			}
		}
	}
	return false
}

func (a *programAnalyzer) checkProAspectNumericPow2NonZeroBinary(sf *shimast.SourceFile, node *shimast.Node) {
	be := node.AsBinaryExpression()
	if be == nil || be.OperatorToken == nil {
		return
	}
	op := be.OperatorToken.Kind

	// 1. `% cap` or `%= cap`
	if op == shimast.KindPercentToken || op == shimast.KindPercentEqualsToken {
		capExpr := unwrapParens(be.Right)
		if capExpr == nil {
			return
		}
		// Raw numeric literals cannot carry a Pow2Length brand (e.g. `n % 10`, `i % 16`).
		if _, isLit := parseNumericLiteralExpr(capExpr); isLit {
			return
		}
		if !isProvenPow2Expr(a.checker, capExpr) {
			a.report(sf, node, CodeProAspectNumericPow2NonZero, RuleProAspectNumericPow2NonZero,
				fmt.Sprintf("modulo `%% %s` inside loop/@steady/@checkfree path lacks `Pow2Length` aspect; brand capacity with `Pow2Length` to enable bitmask strength reduction.", nodeText(sf, capExpr)))
		}
		return
	}

	// 2. `(a / b) | 0` or `0 | (a / b)`
	if op == shimast.KindBarToken {
		var divExpr *shimast.Node
		if v, ok := parseNumericLiteralExpr(be.Right); ok && v == 0 {
			divExpr = unwrapParens(be.Left)
		} else if v, ok := parseNumericLiteralExpr(be.Left); ok && v == 0 {
			divExpr = unwrapParens(be.Right)
		}
		if divExpr != nil && divExpr.Kind == shimast.KindBinaryExpression {
			dbe := divExpr.AsBinaryExpression()
			if dbe.OperatorToken != nil && dbe.OperatorToken.Kind == shimast.KindSlashToken {
				divisor := unwrapParens(dbe.Right)
				if !isProvenNonZeroExpr(a.checker, divisor) {
					a.report(sf, node, CodeProAspectNumericPow2NonZero, RuleProAspectNumericPow2NonZero,
						fmt.Sprintf("integer division `(%s) | 0` by unbranded divisor `%s` inside loop/@steady/@checkfree path lacks `NonZero` aspect; brand divisor with `NonZero`.", nodeText(sf, divExpr), nodeText(sf, divisor)))
				}
			}
		}
	}
}

func (a *programAnalyzer) checkProAspectNumericPow2NonZeroCall(sf *shimast.SourceFile, ce *shimast.CallExpression) {
	if ce == nil || ce.Expression == nil || ce.Arguments == nil || len(ce.Arguments.Nodes) != 1 {
		return
	}
	callee := unwrapParens(ce.Expression)
	if callee == nil || callee.Kind != shimast.KindPropertyAccessExpression {
		return
	}
	pa := callee.AsPropertyAccessExpression()
	if pa.Expression == nil || pa.Expression.Kind != shimast.KindIdentifier || pa.Expression.AsIdentifier().Text != "Math" ||
		pa.Name() == nil || pa.Name().Text() != "trunc" {
		return
	}
	arg := unwrapParens(ce.Arguments.Nodes[0])
	if arg == nil || arg.Kind != shimast.KindBinaryExpression {
		return
	}
	dbe := arg.AsBinaryExpression()
	if dbe.OperatorToken == nil || dbe.OperatorToken.Kind != shimast.KindSlashToken {
		return
	}
	divisor := unwrapParens(dbe.Right)
	if !isProvenNonZeroExpr(a.checker, divisor) {
		a.report(sf, ce.AsNode(), CodeProAspectNumericPow2NonZero, RuleProAspectNumericPow2NonZero,
			fmt.Sprintf("`Math.trunc(%s)` by unbranded divisor `%s` inside loop/@steady/@checkfree path lacks `NonZero` aspect; brand divisor with `NonZero`.", nodeText(sf, arg), nodeText(sf, divisor)))
	}
}
