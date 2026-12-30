// Package lmao is the ttsc transform plugin for LMAO — the Go implementation of
// spec 01o (smoo/lmao!n/transformer).
//
// The package is a library, not a command: init() registers the transform with
// driver.RegisterPlugin so ttsc can link it into a compiler host alongside
// sibling transform plugins. Two independent executable transform hosts cannot
// share one emit pass, so an executable of its own would make single-pass
// composition impossible. `../host` is the standalone sidecar that drives the
// same registration through ttsc's utility host.
//
// Implemented transformations:
//
//	§1/§2  span() line injection + monomorphic spanN rewrite, for a checker-proved
//	       Op reference or an inline closure on a proven context receiver
//	§3     destructured-context rewriting: a first parameter destructuring `span`
//	       becomes __ctx, with the remaining properties rebound in the body
//	§4     tag-chain inlining with schema specialization (enum indices,
//	       eager/lazy null-bitmap elision)
//	§5     defineModule() metadata injection (git_sha, package_name, package_file)
//	§6     .line(N) injection on log/ok/err chains, literal messages encoded as
//	       vocabulary IDs
//	§6.3   trace-level statements compiled away in production (NODE_ENV other
//	       than "test"), kept in test compiles
//	§7     task('name', fn) line injection
//
// Column-name contract (spec 01e): emitted hot-path writes always use
// library-local (unprefixed) column names; prefix/mapColumns remapping is
// cold-path-only via RemappedBufferView and must never appear in emitted
// hot-path writes.
package lmao

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	shimast "github.com/microsoft/typescript-go/shim/ast"
	shimchecker "github.com/microsoft/typescript-go/shim/checker"
	shimprinter "github.com/microsoft/typescript-go/shim/printer"
	shimscanner "github.com/microsoft/typescript-go/shim/scanner"
	"github.com/samchon/ttsc/packages/ttsc/driver"
)

// PluginName is the manifest name ttsc addresses this plugin by; it is also the
// prefix of every diagnostic the transform reports.
const PluginName = "@smoothbricks/lmao-ttsc"

// PluginVersion is reported by the standalone sidecar's `version` command.
const PluginVersion = "0.1.6"

func init() {
	driver.RegisterPlugin(plugin{})
}

// ApplyProgram runs the LMAO read-only analysis pass for host binaries that link
// this package directly alongside sibling transform plugins.
func ApplyProgram(prog *driver.Program, ctx driver.PluginContext) error {
	return (plugin{}).ApplyProgram(prog, ctx)
}

// CheckProgram runs the LMAO read-only check pass without retaining emit state.
func CheckProgram(prog *driver.Program, ctx driver.PluginContext) error {
	return (plugin{}).CheckProgram(prog, ctx)
}

// EmitTransform returns the per-file LMAO EmitTransform for host binaries that
// link this package directly alongside sibling transform plugins.
func EmitTransform(ctx driver.PluginContext) (driver.PluginTransform, error) {
	return (plugin{}).EmitTransform(ctx)
}

// plugin implements driver.ProgramPlugin, driver.CheckingProgramPlugin, and
// driver.EmitTransformPlugin for @smoothbricks/lmao-ttsc.
//
// ApplyProgram and CheckProgram are strictly read-only: both validate
// configuration, perform the tracked ctx.Env("NODE_ENV") read, and run
// whole-program LMAO analysis so any LMAO_* diagnostic fails closed without
// mutating Program parse trees. ApplyProgram caches the finalized compilation
// for the upcoming EmitTransform; CheckProgram discards it so resident check
// hosts never retain closed Programs. Keeping Program parse trees untouched
// prevents sibling emit transforms (such as typia) and pre-emit type checks
// from feeding pos -1 synthesized nodes into the Checker. AST rewriting runs
// per emitted file in EmitTransform via a non-mutating EmitContext NodeVisitor
// backed by the per-emit NodeFactory.
type plugin struct{}

var (
	_ driver.ProgramPlugin         = plugin{}
	_ driver.CheckingProgramPlugin = plugin{}
	_ driver.EmitTransformPlugin   = plugin{}
)

type compiledProgramEntry struct {
	opts compilerOptions
	comp *programCompilation
}

var (
	compiledProgramMu sync.Mutex
	compiledPrograms  = map[*driver.Program]compiledProgramEntry{}
)

func storeProgramCompilation(prog *driver.Program, options compilerOptions, comp *programCompilation) {
	compiledProgramMu.Lock()
	defer compiledProgramMu.Unlock()
	if len(compiledPrograms) >= 256 {
		clear(compiledPrograms)
	}
	compiledPrograms[prog] = compiledProgramEntry{opts: options, comp: comp}
}

func takeProgramCompilation(prog *driver.Program, options compilerOptions) *programCompilation {
	compiledProgramMu.Lock()
	defer compiledProgramMu.Unlock()
	entry, ok := compiledPrograms[prog]
	if ok && entry.opts == options && entry.comp != nil {
		delete(compiledPrograms, prog)
		return entry.comp
	}
	return nil
}

// ApplyProgram validates plugin options, performs the tracked NODE_ENV read,
// runs whole-program LMAO analysis, and caches the result for EmitTransform.
func (plugin) ApplyProgram(prog *driver.Program, ctx driver.PluginContext) error {
	if err := validateEntryConfig(ctx.Entry.Config); err != nil {
		return err
	}
	// A tracked read: ttsc records NODE_ENV and its value as an input of this
	// compile, so its caches prove reuse against it (spec 01o section 6.3).
	nodeEnv, _ := ctx.Env("NODE_ENV")
	options := compilerOptions{cwd: ctx.Cwd, tsconfig: ctx.Tsconfig, trace: traceEntriesFor(nodeEnv)}
	comp, err := collectProgramCompilation(prog, options)
	if err != nil {
		return err
	}
	storeProgramCompilation(prog, options, comp)
	return nil
}

// CheckProgram reports ApplyProgram's exact validation and analysis outcome
// without mutating the Program or pinning compilation state for emit.
func (plugin) CheckProgram(prog *driver.Program, ctx driver.PluginContext) error {
	if err := validateEntryConfig(ctx.Entry.Config); err != nil {
		return err
	}
	nodeEnv, _ := ctx.Env("NODE_ENV")
	_, err := collectProgramCompilation(prog, compilerOptions{cwd: ctx.Cwd, tsconfig: ctx.Tsconfig, trace: traceEntriesFor(nodeEnv)})
	return err
}

// EmitTransform runs LMAO rewriting per emitted file after host transforms
// (such as typia) have finished querying the Checker on the untouched parse tree.
func (plugin) EmitTransform(ctx driver.PluginContext) (driver.PluginTransform, error) {
	if ctx.Program == nil {
		return nil, nil
	}
	if err := validateEntryConfig(ctx.Entry.Config); err != nil {
		return nil, err
	}
	nodeEnv, _ := ctx.Env("NODE_ENV")
	return lmaoPluginTransform(ctx.Program, compilerOptions{cwd: ctx.Cwd, tsconfig: ctx.Tsconfig, trace: traceEntriesFor(nodeEnv)})
}

// validateEntryConfig rejects any tsconfig plugin-entry key the transform does
// not own. "transform" and "enabled" are the transport keys ttsc puts on every
// entry. The lowest-sorting offender is named so the diagnostic is stable
// across Go's randomized map iteration.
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
		return fmt.Errorf("LMAO1010 %s unsupported configuration option %q", PluginName, unsupported)
	}
	return nil
}

type compilerOptions struct {
	cwd, tsconfig string
	trace         traceEntries
}

type collectedFile struct {
	transformer         *fileTransformer
	hintRewrites        []hintRewrite
	tagInlines          []tagInline
	logInlines          []logInline
	resultInlines       []resultInline
	registrationEntries []vocabularyCatalogEntry
}
type programCompilation struct {
	files map[*shimast.SourceFile]*collectedFile
}

type symbolTriState uint8

const (
	symbolUnknown symbolTriState = iota
	symbolFalse
	symbolTrue
	symbolDynamic
)

type programTypeCache struct {
	lmaoContextTypes        map[*shimchecker.Type]bool
	spanLoggerTypes         map[*shimchecker.Type]bool
	recvIsLmaoContext       map[*shimast.Symbol]symbolTriState
	recvIsSpanLogger        map[*shimast.Symbol]symbolTriState
	ctorIsNoOpTracer        map[*shimast.Symbol]symbolTriState
	ctorIsTestTracer        map[*shimast.Symbol]symbolTriState
	calleeReturnsTestTracer map[*shimast.Symbol]symbolTriState
}

func newProgramTypeCache() *programTypeCache {
	return &programTypeCache{
		lmaoContextTypes:        make(map[*shimchecker.Type]bool, 64),
		spanLoggerTypes:         make(map[*shimchecker.Type]bool, 64),
		recvIsLmaoContext:       make(map[*shimast.Symbol]symbolTriState, 128),
		recvIsSpanLogger:        make(map[*shimast.Symbol]symbolTriState, 128),
		ctorIsNoOpTracer:        make(map[*shimast.Symbol]symbolTriState, 64),
		ctorIsTestTracer:        make(map[*shimast.Symbol]symbolTriState, 64),
		calleeReturnsTestTracer: make(map[*shimast.Symbol]symbolTriState, 256),
	}
}

func fileMayContainLmaoOptimizations(text string) bool {
	return strings.Contains(text, "defineModule") ||
		strings.Contains(text, ".ok(") ||
		strings.Contains(text, ".err(") ||
		strings.Contains(text, ".blocked(") ||
		strings.Contains(text, ".span(") ||
		strings.Contains(text, ".info(") ||
		strings.Contains(text, ".debug(") ||
		strings.Contains(text, ".warn(") ||
		strings.Contains(text, ".error(") ||
		strings.Contains(text, ".trace(") ||
		strings.Contains(text, ".fatal(")
}

func collectProgramCompilation(prog *driver.Program, options compilerOptions) (*programCompilation, error) {
	collector := newProgramVocabularyCollector()
	typeCache := newProgramTypeCache()
	compilation := &programCompilation{files: map[*shimast.SourceFile]*collectedFile{}}
	type pendingFile struct {
		transformer *fileTransformer
		traces      []traceStatement
	}
	var pending []pendingFile
	for _, sf := range prog.SourceFiles() {
		if sf == nil || sf.IsDeclarationFile {
			continue
		}
		t := &fileTransformer{file: sf, cwd: options.cwd, checker: prog.Checker, typeCache: typeCache, processed: map[*shimast.CallExpression]bool{}, opSpans: map[*shimast.CallExpression]bool{}, fnSpans: map[*shimast.CallExpression]bool{}, blockedReceivers: map[*shimast.Node]bool{}, resultReceivers: map[*shimast.Node]bool{}, logReceivers: map[*shimast.Node]bool{}, elidedStatements: map[*shimast.Node]bool{}, physicalLogCalls: map[*shimast.CallExpression]callMessagePhysicalLayout{}, currentLogLocalIDs: map[*shimast.CallExpression]uint16{}, vocabulary: collector}
		pending = append(pending, pendingFile{transformer: t, traces: t.collectTraceStatements(sf.AsNode())})
	}
	// Trace elision (spec 01o §6.3) runs after its detection on the untouched
	// tree and records elided statements before every other collect pass, so an
	// elided entry registers no vocabulary, counts toward no capacity and takes
	// no inline, as if the source never held it — while keeping the parse tree
	// untouched until EmitTransform builds the replacement nodes.
	switch options.trace {
	case traceEntriesElided:
		for _, file := range pending {
			for _, trace := range file.traces {
				// The level/template policy holds in every mode: a production
				// compile rejects what the test compile rejects.
				file.transformer.logTemplateOf(trace.call)
				file.transformer.elidedStatements[trace.statement] = true
			}
		}
	case traceEntriesKept:
	default:
		panic(fmt.Sprintf("compile has no trace mode (%d)", options.trace))
	}
	for _, file := range pending {
		t := file.transformer
		if fileMayContainLmaoOptimizations(t.file.Text()) {
			t.collectOptimizations(t.file.AsNode(), false)
		}
		t.destructures = t.collectDestructuredRewrites(t.file.AsNode())
		t.collectTestTraceDiagnostics()
		compilation.files[t.file] = &collectedFile{transformer: t}
	}
	if err := collector.diagnosticError(); err != nil {
		return nil, err
	}
	catalog, err := buildVocabularyCatalog(collector)
	if err != nil {
		return nil, err
	}
	staticLogs, staticSpans := resolveVocabularyIDs(catalog, collector)
	for sf, collected := range compilation.files {
		t := collected.transformer
		t.staticLogIDs = staticLogs
		t.staticSpanNameIDs = staticSpans
		t.vocabularySize = len(catalog.Entries)
		collected.hintRewrites = t.collectOptimizations(sf.AsNode(), true)
		collected.registrationEntries = catalogEntriesForFile(catalog, collector.fileKeys[string(sf.FileName())])
		t.vocabularyOrdinals = vocabularyOrdinals(collected.registrationEntries)
		if len(t.logReceivers) > 0 || len(t.resultReceivers) > 0 || len(t.blockedReceivers) > 0 ||
			strings.Contains(sf.Text(), ".tag") || strings.Contains(sf.Text(), ".fatal(") {
			collected.tagInlines, collected.logInlines, collected.resultInlines = t.collectTagInlines(sf.AsNode())
		}
	}
	return compilation, nil
}

func lmaoPluginTransform(prog *driver.Program, options compilerOptions) (driver.PluginTransform, error) {
	compilation := takeProgramCompilation(prog, options)
	if compilation == nil {
		var err error
		compilation, err = collectProgramCompilation(prog, options)
		if err != nil {
			return nil, err
		}
	}
	return func(ec *shimprinter.EmitContext, sf *shimast.SourceFile) *shimast.SourceFile {
		if sf == nil || sf.IsDeclarationFile {
			return sf
		}
		origSf := sf
		if ec != nil {
			if orig := ec.MostOriginal(sf.AsNode()); orig != nil && orig.Kind == shimast.KindSourceFile {
				origSf = orig.AsSourceFile()
			}
		}
		collected := compilation.files[origSf]
		if collected == nil {
			panic("source file missing from finalized LMAO compilation")
		}
		t := collected.transformer
		var f *shimast.NodeFactory
		if ec != nil {
			f = ec.Factory.AsNodeFactory()
		} else {
			f = shimprinter.NewEmitContext().Factory.AsNodeFactory()
		}
		binding, registration := vocabularyRegistrationStatements(f, origSf, collected.registrationEntries)
		state := &emitRunState{
			processed:               make(map[*shimast.CallExpression]bool, len(t.processed)),
			vocabularyBinding:       binding,
			activeDestructuredCalls: map[*shimast.Node]bool{},
		}
		for k, v := range t.processed {
			state.processed[k] = v
		}
		hintTails := t.buildHintRewrites(f, state, collected.hintRewrites)
		if state.spanBufferAotUsed {
			registration = append(spanBufferAotRuntimeStatements(f), registration...)
		}
		out := t.transformSourceFile(ec, f, state, sf, hintTails, collected)
		out = prependVocabularyRegistration(f, out, registration)
		return out
	}, nil
}

// ---------------------------------------------------------------------------
// Node synthesis helpers (always bound to the per-emit NodeFactory)
// ---------------------------------------------------------------------------

func ident(f *shimast.NodeFactory, text string) *shimast.Node {
	return f.NewIdentifier(text)
}

func str(f *shimast.NodeFactory, text string) *shimast.Node {
	return f.NewStringLiteral(text, shimast.TokenFlagsNone)
}

func num(f *shimast.NodeFactory, n int) *shimast.Node {
	return f.NewNumericLiteral(strconv.Itoa(n), shimast.TokenFlagsNone)
}

func propAccess(f *shimast.NodeFactory, expr *shimast.Node, name string) *shimast.Node {
	return f.NewPropertyAccessExpression(expr, nil, ident(f, name), shimast.NodeFlagsNone)
}

func callExpr(f *shimast.NodeFactory, expr *shimast.Node, args []*shimast.Node) *shimast.Node {
	return f.NewCallExpression(expr, nil, nil, f.NewNodeList(args), shimast.NodeFlagsNone)
}

// ---------------------------------------------------------------------------
// Transformations
// ---------------------------------------------------------------------------

var logMethods = map[string]bool{"info": true, "debug": true, "warn": true, "error": true, "trace": true}
var resultMethods = map[string]bool{"ok": true, "err": true}

// blockedMethods is the ctx.blocked() porcelain over err. Line injection on
// ok/err/blocked admits only receivers the collect phase proved to be LMAO
// contexts (resultReceivers / blockedReceivers).
var blockedMethods = map[string]bool{"blocked": true}

// resultRoots are the context calls whose result takes row-1 fluent writes; the result
// inline and the op analysis prove their receiver themselves.
var resultRoots = map[string]bool{"ok": true, "err": true, "blocked": true}

type fileTransformer struct {
	file *shimast.SourceFile
	cwd  string
	// processed marks call nodes collected for statement-level inlining so
	// chain-line rewriting skips them.
	processed map[*shimast.CallExpression]bool
	// opSpans is populated with Checker-proved, stable-expression Op calls in
	// the untouched-tree collect phase. The emit walk never queries types.
	opSpans map[*shimast.CallExpression]bool
	// fnSpans is the same proof for an inline arrow/function-expression op
	// position: the receiver is a proven LMAO context, so the closure inherits
	// that receiver's callsite plan. A closure body is KNOWN at the call site,
	// which is why it needs no Op provenance proof of its own.
	fnSpans map[*shimast.CallExpression]bool
	// blockedReceivers, resultReceivers, and logReceivers hold the receivers
	// the collect phase proved to be LMAO contexts (for .blocked/.ok/.err) or
	// LMAO SpanLoggers (for .info/.debug/.warn/.error/.trace); the emit walk
	// injects .line(N) only on those proven receivers without querying the checker.
	blockedReceivers map[*shimast.Node]bool
	resultReceivers  map[*shimast.Node]bool
	logReceivers     map[*shimast.Node]bool
	elidedStatements map[*shimast.Node]bool
	// destructures holds the §3 function literals whose destructured context
	// parameter was proven safe to re-root onto `__ctx`.
	destructures       []destructuredRewrite
	staticLogIDs       map[*shimast.CallExpression]globalVocabularyID
	staticSpanNameIDs  map[*shimast.CallExpression]globalVocabularyID
	physicalLogCalls   map[*shimast.CallExpression]callMessagePhysicalLayout
	currentLogLocalIDs map[*shimast.CallExpression]uint16
	directTagStates    map[*shimast.Node]bool
	vocabulary         *programVocabularyCollector
	vocabularyOrdinals map[globalVocabularyID]int
	vocabularySize     int
	checker            *shimchecker.Checker
	typeCache          *programTypeCache
	spanLoggerTypes    map[*shimchecker.Type]bool
	logFieldMatches    map[logFieldMatchKey]bool
}

func originalNodeOf(ec *shimprinter.EmitContext, node *shimast.Node) *shimast.Node {
	if ec == nil || node == nil {
		return node
	}
	if orig := ec.MostOriginal(node); orig != nil {
		return orig
	}
	return node
}

func buildOperandResolver(
	ec *shimprinter.EmitContext,
	hostStmt *shimast.Node,
	visitor *shimast.NodeVisitor,
) func(*shimast.Node) *shimast.Node {
	hostByOrig := map[*shimast.Node]*shimast.Node{}
	var indexHost func(*shimast.Node)
	indexHost = func(n *shimast.Node) {
		if n == nil {
			return
		}
		if orig := originalNodeOf(ec, n); orig != nil {
			if _, exists := hostByOrig[orig]; !exists {
				hostByOrig[orig] = n
			}
		}
		n.ForEachChild(func(child *shimast.Node) bool {
			indexHost(child)
			return false
		})
	}
	indexHost(hostStmt)

	var lookupHost func(*shimast.Node) *shimast.Node
	lookupHost = func(orig *shimast.Node) *shimast.Node {
		if orig == nil {
			return nil
		}
		if h := hostByOrig[orig]; h != nil {
			return h
		}
		parent := orig.Parent
		if parent == nil {
			return orig
		}
		hostParent := lookupHost(parent)
		if hostParent == nil || hostParent == parent {
			return orig
		}
		switch parent.Kind {
		case shimast.KindCallExpression:
			if hostParent.Kind == shimast.KindCallExpression {
				op := parent.AsCallExpression()
				hp := hostParent.AsCallExpression()
				if op.Arguments != nil && hp.Arguments != nil {
					for i, arg := range op.Arguments.Nodes {
						if arg == orig && i < len(hp.Arguments.Nodes) {
							return hp.Arguments.Nodes[i]
						}
					}
				}
				if op.Expression == orig {
					return hp.Expression
				}
			}
		case shimast.KindPropertyAssignment:
			if hostParent.Kind == shimast.KindPropertyAssignment && parent.AsPropertyAssignment().Initializer == orig {
				return hostParent.AsPropertyAssignment().Initializer
			}
		case shimast.KindPropertyAccessExpression:
			if hostParent.Kind == shimast.KindPropertyAccessExpression && parent.AsPropertyAccessExpression().Expression == orig {
				return hostParent.AsPropertyAccessExpression().Expression
			}
		case shimast.KindExpressionStatement:
			if hostParent.Kind == shimast.KindExpressionStatement && parent.AsExpressionStatement().Expression == orig {
				return hostParent.AsExpressionStatement().Expression
			}
		case shimast.KindReturnStatement:
			if hostParent.Kind == shimast.KindReturnStatement && parent.AsReturnStatement().Expression == orig {
				return hostParent.AsReturnStatement().Expression
			}
		}
		return orig
	}

	return func(orig *shimast.Node) *shimast.Node {
		if orig == nil {
			return nil
		}
		return visitor.VisitNode(lookupHost(orig))
	}
}

type emitRunState struct {
	processed               map[*shimast.CallExpression]bool
	vocabularyBinding       *shimast.Node
	spanBufferAotUsed       bool
	activeDestructuredCalls map[*shimast.Node]bool
}

func (t *fileTransformer) transformSourceFile(
	ec *shimprinter.EmitContext,
	f *shimast.NodeFactory,
	state *emitRunState,
	sf *shimast.SourceFile,
	hintTails map[*shimast.Node][]*shimast.Node,
	collected *collectedFile,
) *shimast.SourceFile {
	tagInlineByStmt := make(map[*shimast.Node]tagInline, len(collected.tagInlines))
	for _, in := range collected.tagInlines {
		tagInlineByStmt[in.list.Nodes[in.index]] = in
	}
	logInlineByStmt := make(map[*shimast.Node]logInline, len(collected.logInlines))
	for _, in := range collected.logInlines {
		if in.physicalLayout == callMessagePhysicalCurrent && in.localMessageID == 0 {
			delete(state.processed, in.call)
			continue
		}
		logInlineByStmt[in.list.Nodes[in.index]] = in
	}
	resultInlineByStmt := make(map[*shimast.Node]resultInline, len(collected.resultInlines))
	for _, in := range collected.resultInlines {
		resultInlineByStmt[in.list.Nodes[in.index]] = in
	}

	destructuredFns := make(map[*shimast.Node]destructuredRewrite, len(t.destructures))
	for _, rw := range t.destructures {
		destructuredFns[rw.fn] = rw
	}
	elided := t.elidedStatements
	isElided := func(stmt *shimast.Node) bool {
		return stmt != nil && elided[originalNodeOf(ec, stmt)]
	}

	var visitor *shimast.NodeVisitor
	tryInlineStmt := func(stmt *shimast.Node) *shimast.Node {
		orig := originalNodeOf(ec, stmt)
		if in, ok := tagInlineByStmt[orig]; ok {
			return t.buildTagInlineBlock(f, in, buildOperandResolver(ec, stmt, visitor))
		}
		if in, ok := logInlineByStmt[orig]; ok {
			return t.buildLogInlineBlock(f, state, in, buildOperandResolver(ec, stmt, visitor))
		}
		if in, ok := resultInlineByStmt[orig]; ok {
			return t.buildResultInlineBlock(f, in, buildOperandResolver(ec, stmt, visitor))
		}
		return nil
	}

	visitStmtList := func(list *shimast.NodeList) *shimast.NodeList {
		if list == nil || len(list.Nodes) == 0 {
			return list
		}
		changed := false
		kept := make([]*shimast.Node, 0, len(list.Nodes))
		for _, stmt := range list.Nodes {
			orig := originalNodeOf(ec, stmt)
			if elided[orig] {
				changed = true
				continue
			}
			if repl := tryInlineStmt(stmt); repl != nil {
				changed = true
				kept = append(kept, repl)
				continue
			}
			next := visitor.VisitNode(stmt)
			if next != stmt {
				changed = true
			}
			if next != nil {
				kept = append(kept, next)
			}
		}
		if !changed {
			return list
		}
		return f.NewNodeList(kept)
	}
	visitSingleStmt := func(stmt *shimast.Node) *shimast.Node {
		if stmt == nil {
			return nil
		}
		if isElided(stmt) {
			return f.NewEmptyStatement()
		}
		if repl := tryInlineStmt(stmt); repl != nil {
			return repl
		}
		return visitor.VisitNode(stmt)
	}

	visit := func(node *shimast.Node) *shimast.Node {
		if node == nil {
			return nil
		}
		orig := originalNodeOf(ec, node)
		if repl := tryInlineStmt(node); repl != nil {
			return repl
		}
		switch node.Kind {
		case shimast.KindSourceFile:
			s := node.AsSourceFile()
			stmts := visitStmtList(s.Statements)
			if stmts == s.Statements {
				return node
			}
			return f.UpdateSourceFile(s, stmts, s.EndOfFileToken)
		case shimast.KindBlock:
			b := node.AsBlock()
			stmts := visitStmtList(b.Statements)
			if stmts == b.Statements {
				return node
			}
			return f.UpdateBlock(b, stmts, b.MultiLine)
		case shimast.KindCaseClause:
			c := node.AsCaseClause()
			expr := visitor.VisitNode(c.Expression)
			stmts := visitStmtList(c.Statements)
			if expr == c.Expression && stmts == c.Statements {
				return node
			}
			return f.UpdateCaseClause(c, expr, stmts)
		case shimast.KindDefaultClause:
			d := node.AsDefaultClause()
			stmts := visitStmtList(d.Statements)
			if stmts == d.Statements {
				return node
			}
			return f.UpdateDefaultClause(d, stmts)
		case shimast.KindModuleBlock:
			m := node.AsModuleBlock()
			stmts := visitStmtList(m.Statements)
			if stmts == m.Statements {
				return node
			}
			return f.UpdateModuleBlock(m, stmts)
		case shimast.KindIfStatement:
			s := node.AsIfStatement()
			expr := visitor.VisitNode(s.Expression)
			thenStmt := visitSingleStmt(s.ThenStatement)
			elseStmt := visitSingleStmt(s.ElseStatement)
			if expr == s.Expression && thenStmt == s.ThenStatement && elseStmt == s.ElseStatement {
				return node
			}
			return f.UpdateIfStatement(s, expr, thenStmt, elseStmt)
		case shimast.KindDoStatement:
			s := node.AsDoStatement()
			body := visitSingleStmt(s.Statement)
			expr := visitor.VisitNode(s.Expression)
			if body == s.Statement && expr == s.Expression {
				return node
			}
			return f.UpdateDoStatement(s, body, expr)
		case shimast.KindWhileStatement:
			s := node.AsWhileStatement()
			expr := visitor.VisitNode(s.Expression)
			body := visitSingleStmt(s.Statement)
			if expr == s.Expression && body == s.Statement {
				return node
			}
			return f.UpdateWhileStatement(s, expr, body)
		case shimast.KindForStatement:
			s := node.AsForStatement()
			init := visitor.VisitNode(s.Initializer)
			cond := visitor.VisitNode(s.Condition)
			inc := visitor.VisitNode(s.Incrementor)
			body := visitSingleStmt(s.Statement)
			if init == s.Initializer && cond == s.Condition && inc == s.Incrementor && body == s.Statement {
				return node
			}
			return f.UpdateForStatement(s, init, cond, inc, body)
		case shimast.KindForInStatement, shimast.KindForOfStatement:
			s := node.AsForInOrOfStatement()
			awaitMod := visitor.VisitNode(s.AwaitModifier)
			init := visitor.VisitNode(s.Initializer)
			expr := visitor.VisitNode(s.Expression)
			body := visitSingleStmt(s.Statement)
			if awaitMod == s.AwaitModifier && init == s.Initializer && expr == s.Expression && body == s.Statement {
				return node
			}
			return f.UpdateForInOrOfStatement(s, awaitMod, init, expr, body)
		case shimast.KindLabeledStatement:
			s := node.AsLabeledStatement()
			body := visitSingleStmt(s.Statement)
			if body == s.Statement {
				return node
			}
			return f.UpdateLabeledStatement(s, s.Label, body)
		case shimast.KindWithStatement:
			s := node.AsWithStatement()
			expr := visitor.VisitNode(s.Expression)
			body := visitSingleStmt(s.Statement)
			if expr == s.Expression && body == s.Statement {
				return node
			}
			return f.UpdateWithStatement(s, expr, body)
		case shimast.KindArrowFunction, shimast.KindFunctionExpression:
			rw, ok := destructuredFns[orig]
			spanIdx := -1
			if ok {
				spanIdx, ok = findDestructuredSpanIndex(ec, node, rw)
			}
			if ok {
				for _, call := range rw.calls {
					state.activeDestructuredCalls[call.AsNode()] = true
				}
			}
			visited := visitor.VisitEachChild(node)
			if !ok {
				return visited
			}
			return rebuildDestructuredFunction(f, visited, spanIdx)
		case shimast.KindCallExpression:
			visited := visitor.VisitEachChild(node)
			if orig.Kind != shimast.KindCallExpression {
				return visited
			}
			vCall := visited.AsCallExpression()
			origCall := orig.AsCallExpression()
			if tail := hintTails[orig]; len(tail) > 0 {
				args := append(append([]*shimast.Node{}, vCall.Arguments.Nodes...), tail...)
				visited = f.UpdateCallExpression(vCall, vCall.Expression, vCall.QuestionDotToken, vCall.TypeArguments, f.NewNodeList(args), vCall.Flags)
				vCall = visited.AsCallExpression()
			}
			if updated := t.rewriteCallExpression(f, state, origCall, vCall, state.activeDestructuredCalls[orig]); updated != nil {
				return updated
			}
			return visited
		}
		return visitor.VisitEachChild(node)
	}

	if ec != nil {
		visitor = ec.NewNodeVisitor(visit)
	} else {
		visitor = shimast.NewNodeVisitor(visit, f, shimast.NodeVisitorHooks{})
	}
	return visitor.VisitSourceFile(sf)
}

func findDestructuredSpanIndex(ec *shimprinter.EmitContext, fn *shimast.Node, rw destructuredRewrite) (int, bool) {
	var params *shimast.ParameterList
	switch fn.Kind {
	case shimast.KindArrowFunction:
		params = fn.AsArrowFunction().Parameters
	case shimast.KindFunctionExpression:
		params = fn.AsFunctionExpression().Parameters
	default:
		return -1, false
	}
	if params == nil || len(params.Nodes) == 0 {
		return -1, false
	}
	first := params.Nodes[0]
	if first == nil || first.Kind != shimast.KindParameter {
		return -1, false
	}
	pat := first.AsParameterDeclaration().Name()
	if pat == nil || pat.Kind != shimast.KindObjectBindingPattern {
		return -1, false
	}
	elems := pat.AsBindingPattern().Elements
	if elems == nil {
		return -1, false
	}
	for i, el := range elems.Nodes {
		if originalNodeOf(ec, el) == rw.spanEl {
			return i, true
		}
	}
	return -1, false
}

func rebuildDestructuredFunction(f *shimast.NodeFactory, visited *shimast.Node, spanIdx int) *shimast.Node {
	var params *shimast.ParameterList
	switch visited.Kind {
	case shimast.KindArrowFunction:
		params = visited.AsArrowFunction().Parameters
	case shimast.KindFunctionExpression:
		params = visited.AsFunctionExpression().Parameters
	default:
		return visited
	}
	if params == nil || len(params.Nodes) == 0 {
		return visited
	}
	first := params.Nodes[0]
	if first == nil || first.Kind != shimast.KindParameter {
		return visited
	}
	vPattern := first.AsParameterDeclaration().Name()
	if vPattern == nil || vPattern.Kind != shimast.KindObjectBindingPattern {
		return visited
	}
	vElems := vPattern.AsBindingPattern().Elements
	if vElems == nil || spanIdx < 0 || spanIdx >= len(vElems.Nodes) {
		return visited
	}
	contextParameter := f.NewParameterDeclaration(nil, nil, ident(f, generatedContextName), nil, nil, nil)
	var residual []*shimast.Node
	for i, element := range vElems.Nodes {
		if i != spanIdx {
			residual = append(residual, element)
		}
	}
	var declaration *shimast.Node
	if len(residual) > 0 {
		pat := f.UpdateBindingPattern(vPattern.AsBindingPattern(), f.NewNodeList(residual))
		declaration = f.NewVariableStatement(nil, f.NewVariableDeclarationList(
			f.NewNodeList([]*shimast.Node{
				f.NewVariableDeclaration(pat, nil, nil, ident(f, generatedContextName)),
			}),
			shimast.NodeFlagsConst,
		))
	}
	prependToBody := func(body *shimast.Node) *shimast.Node {
		if declaration == nil {
			return body
		}
		if body.Kind == shimast.KindBlock {
			b := body.AsBlock()
			return f.UpdateBlock(b, f.NewNodeList(append([]*shimast.Node{declaration}, b.Statements.Nodes...)), b.MultiLine)
		}
		return f.NewBlock(f.NewNodeList([]*shimast.Node{declaration, f.NewReturnStatement(body)}), true)
	}
	switch visited.Kind {
	case shimast.KindArrowFunction:
		a := visited.AsArrowFunction()
		newParams := append([]*shimast.Node{}, a.Parameters.Nodes...)
		newParams[0] = contextParameter
		return f.UpdateArrowFunction(a, a.Modifiers(), a.TypeParameters, f.NewNodeList(newParams), a.Type, a.FullSignature, a.EqualsGreaterThanToken, prependToBody(a.Body))
	case shimast.KindFunctionExpression:
		fn := visited.AsFunctionExpression()
		newParams := append([]*shimast.Node{}, fn.Parameters.Nodes...)
		newParams[0] = contextParameter
		return f.UpdateFunctionExpression(fn, fn.Modifiers(), fn.AsteriskToken, fn.Name(), fn.TypeParameters, f.NewNodeList(newParams), fn.Type, fn.FullSignature, prependToBody(fn.Body))
	}
	return visited
}

func (t *fileTransformer) rewriteCallExpression(f *shimast.NodeFactory, state *emitRunState, origCall, vCall *shimast.CallExpression, rerootedSpan bool) *shimast.Node {
	if updated := t.buildDefineModuleMetadata(f, origCall, vCall); updated != nil {
		return updated
	}
	if rerootedSpan {
		if !state.processed[origCall] && !containsOptionalChain(origCall.AsNode()) {
			if updated := t.buildSpanRewrite(f, state, origCall, vCall, true); updated != nil {
				return updated
			}
		}
		// Unconditionally re-root calls belonging to a rewritten destructured
		// parameter so a declined lowering never leaves an unbound `span(...)`.
		return f.UpdateCallExpression(
			vCall,
			propAccess(f, ident(f, generatedContextName), "span"),
			vCall.QuestionDotToken,
			vCall.TypeArguments,
			vCall.Arguments,
			vCall.Flags,
		)
	}
	if state.processed[origCall] || containsOptionalChain(origCall.AsNode()) {
		return nil
	}
	if updated := t.buildSpanRewrite(f, state, origCall, vCall, false); updated != nil {
		return updated
	}
	if updated := t.buildTaskLine(f, origCall, vCall); updated != nil {
		return updated
	}
	if updated := t.buildEntryLine(f, state, origCall, vCall, logMethods, t.isProvenLogReceiver, true); updated != nil {
		return updated
	}
	if updated := t.buildEntryLine(f, state, origCall, vCall, resultMethods, t.isResultReceiver, false); updated != nil {
		return updated
	}
	if updated := t.buildEntryLine(f, state, origCall, vCall, blockedMethods, t.isBlockedReceiver, false); updated != nil {
		return updated
	}
	return nil
}

func (t *fileTransformer) buildDefineModuleMetadata(f *shimast.NodeFactory, origCall, vCall *shimast.CallExpression) *shimast.Node {
	_, name := calleeNames(origCall)
	if name != "defineModule" || len(vCall.Arguments.Nodes) == 0 {
		return nil
	}
	arg := vCall.Arguments.Nodes[0]
	if arg.Kind != shimast.KindObjectLiteralExpression {
		return nil
	}
	obj := arg.AsObjectLiteralExpression()
	for _, prop := range obj.Properties.Nodes {
		if prop.Kind == shimast.KindPropertyAssignment && prop.Name() != nil && shimast.NodeText(prop.Name()) == "metadata" {
			return nil
		}
	}
	gitSha := gitLastCommit(string(t.file.FileName()), t.cwd)
	pkgName, pkgFile := nearestPackage(string(t.file.FileName()))
	metaProps := []*shimast.Node{
		f.NewPropertyAssignment(nil, ident(f, "git_sha"), nil, nil, str(f, gitSha)),
		f.NewPropertyAssignment(nil, ident(f, "package_name"), nil, nil, str(f, pkgName)),
		f.NewPropertyAssignment(nil, ident(f, "package_file"), nil, nil, str(f, pkgFile)),
	}
	metaObj := f.NewObjectLiteralExpression(f.NewNodeList(metaProps), true)
	metadata := f.NewPropertyAssignment(nil, ident(f, "metadata"), nil, nil, metaObj)
	newObj := f.UpdateObjectLiteralExpression(obj, f.NewNodeList(append([]*shimast.Node{metadata}, obj.Properties.Nodes...)), obj.MultiLine)
	newArgs := append([]*shimast.Node{}, vCall.Arguments.Nodes...)
	newArgs[0] = newObj
	return f.UpdateCallExpression(vCall, vCall.Expression, vCall.QuestionDotToken, vCall.TypeArguments, f.NewNodeList(newArgs), vCall.Flags)
}

func (t *fileTransformer) buildSpanRewrite(f *shimast.NodeFactory, state *emitRunState, origCall, vCall *shimast.CallExpression, rerooted bool) *shimast.Node {
	recv, name := calleeNames(origCall)
	if rerooted {
		recv, name = ident(f, generatedContextName), "span"
	}
	if name != "span" || recv == nil || len(origCall.Arguments.Nodes) < 2 || len(vCall.Arguments.Nodes) < 2 || len(vCall.Arguments.Nodes) > 10 {
		return nil
	}
	origArgs := origCall.Arguments.Nodes
	vArgs := vCall.Arguments.Nodes
	nameArg, opOrFn := vArgs[0], vArgs[1]
	rest := vArgs[2:]
	if !rerooted && recv.Kind != shimast.KindIdentifier && recv.Kind != shimast.KindThisKeyword {
		return nil
	}
	origOpOrFn := origArgs[1]
	isPlainFunction := origOpOrFn.Kind == shimast.KindArrowFunction || origOpOrFn.Kind == shimast.KindFunctionExpression
	if isPlainFunction {
		if !t.fnSpans[origCall] {
			return nil
		}
	} else if !t.opSpans[origCall] {
		return nil
	}
	line := t.lineOf(origCall.AsNode())
	methodName := fmt.Sprintf("span%d", len(rest))
	nameOperand := nameArg
	if staticID := t.staticSpanNameIDs[origCall]; staticID != 0 {
		nameOperand = t.staticVocabularyOperand(f, state, staticID)
	}
	plan := propAccess(f, opOrFn, "callsitePlan")
	fnOperand := propAccess(f, opOrFn, "fn")
	if isPlainFunction {
		plan = propAccess(f, recv, "_physicalLayoutPlan")
		fnOperand = opOrFn
	}
	childCtx := callExpr(f, propAccess(f, plan, "newCtx0"), []*shimast.Node{recv})
	newArgs := []*shimast.Node{num(f, line), nameOperand, childCtx, plan, fnOperand}
	newArgs = append(newArgs, rest...)
	return f.UpdateCallExpression(vCall, propAccess(f, recv, methodName), vCall.QuestionDotToken, vCall.TypeArguments, f.NewNodeList(newArgs), vCall.Flags)
}

func (t *fileTransformer) buildTaskLine(f *shimast.NodeFactory, origCall, vCall *shimast.CallExpression) *shimast.Node {
	_, name := calleeNames(origCall)
	if name != "task" || len(origCall.Arguments.Nodes) != 2 || len(vCall.Arguments.Nodes) != 2 {
		return nil
	}
	if origCall.Arguments.Nodes[0].Kind != shimast.KindStringLiteral {
		return nil
	}
	newArgs := append(append([]*shimast.Node{}, vCall.Arguments.Nodes...), num(f, t.lineOf(origCall.AsNode())))
	return f.UpdateCallExpression(vCall, vCall.Expression, vCall.QuestionDotToken, vCall.TypeArguments, f.NewNodeList(newArgs), vCall.Flags)
}

// buildEntryLine rewrites a matched log, result, or blocked entry call at its
// own node during the post-order walk: substituting `_<level>Template(vocab)`
// when a static template ID is registered and appending `.line(N)` unless the
// entry's own fluent suffix already carries `.line(...)`. Trailing fluent links
// (including subsequent chained log entries such as `ctx.log.info('a').warn('b')`)
// naturally wrap the returned expression on ascent.
func (t *fileTransformer) buildEntryLine(
	f *shimast.NodeFactory,
	state *emitRunState,
	origCall, vCall *shimast.CallExpression,
	methods map[string]bool,
	receiverOK func(*shimast.Node) bool,
	checkTemplates bool,
) *shimast.Node {
	if state.processed[origCall] || containsOptionalChain(origCall.AsNode()) {
		return nil
	}
	origExpr := origCall.Expression
	if origExpr == nil || origExpr.Kind != shimast.KindPropertyAccessExpression {
		return nil
	}
	origPA := origExpr.AsPropertyAccessExpression()
	name := shimast.NodeText(origPA.Name())
	templateID := globalVocabularyID(0)
	if checkTemplates {
		templateID = t.staticLogIDs[origCall]
	}
	if templateID == 0 && !(methods[name] && (receiverOK == nil || receiverOK(origPA.Expression))) {
		return nil
	}
	var stopMethods map[string]bool
	if checkTemplates {
		stopMethods = logMethods
	}
	hasLine := entryHasTrailingLine(origCall, stopMethods)
	if hasLine && templateID == 0 {
		return nil
	}
	line := t.lineOf(origCall.AsNode())
	inner := vCall.AsNode()
	if templateID != 0 {
		if vCall.Expression == nil || vCall.Expression.Kind != shimast.KindPropertyAccessExpression {
			return nil
		}
		vPA := vCall.Expression.AsPropertyAccessExpression()
		innerExpr := propAccess(f, vPA.Expression, "_"+shimast.NodeText(vPA.Name())+"Template")
		innerArgs := f.NewNodeList([]*shimast.Node{t.staticVocabularyOperand(f, state, templateID)})
		inner = f.UpdateCallExpression(vCall, innerExpr, vCall.QuestionDotToken, vCall.TypeArguments, innerArgs, vCall.Flags)
		if !hasLine {
			inner = callExpr(f, propAccess(f, inner, "line"), []*shimast.Node{num(f, line)})
			hasLine = true
		}
		if vCall.Arguments != nil && len(vCall.Arguments.Nodes) >= 2 {
			inner = appendTemplateFieldsArg(f, inner, vCall.Arguments.Nodes[1])
		}
	}
	if hasLine {
		return inner
	}
	return callExpr(f, propAccess(f, inner, "line"), []*shimast.Node{num(f, line)})
}

// appendTemplateFieldsArg preserves the 2nd structured-fields argument when
// lowering `log.<level>(template, fields)` to `log._<level>Template(id).line(n)`.
// Closed object literals emit direct fluent setters in source order; any other
// expression (identifier, spread, computed key) delegates to `.with(fields)`.
func appendTemplateFieldsArg(f *shimast.NodeFactory, inner, fieldsArg *shimast.Node) *shimast.Node {
	if fieldsArg == nil {
		return inner
	}
	if fieldsArg.Kind == shimast.KindObjectLiteralExpression {
		obj := fieldsArg.AsObjectLiteralExpression()
		props := obj.Properties.Nodes
		type setter struct {
			name string
			expr *shimast.Node
		}
		setters := make([]setter, 0, len(props))
		allDirect := true
		for _, prop := range props {
			if prop == nil {
				allDirect = false
				break
			}
			switch prop.Kind {
			case shimast.KindPropertyAssignment:
				pa := prop.AsPropertyAssignment()
				nameNode := pa.Name()
				if nameNode == nil || pa.Initializer == nil {
					allDirect = false
					break
				}
				switch nameNode.Kind {
				case shimast.KindIdentifier, shimast.KindStringLiteral, shimast.KindNoSubstitutionTemplateLiteral:
					setters = append(setters, setter{name: shimast.NodeText(nameNode), expr: pa.Initializer})
				default:
					allDirect = false
				}
			case shimast.KindShorthandPropertyAssignment:
				sp := prop.AsShorthandPropertyAssignment()
				nameNode := sp.Name()
				if nameNode == nil {
					allDirect = false
					break
				}
				name := shimast.NodeText(nameNode)
				setters = append(setters, setter{name: name, expr: f.NewIdentifier(name)})
			default:
				allDirect = false
			}
			if !allDirect {
				break
			}
		}
		if allDirect {
			for _, st := range setters {
				inner = callExpr(f, propAccess(f, inner, st.name), []*shimast.Node{st.expr})
			}
			return inner
		}
	}
	return callExpr(f, propAccess(f, inner, "with"), []*shimast.Node{fieldsArg})
}

// entryHasTrailingLine reports whether origCall already has a `.line(...)` call
// in its own fluent suffix before any subsequent chained entry method in
// stopMethods or an optional-chaining boundary.
func entryHasTrailingLine(origCall *shimast.CallExpression, stopMethods map[string]bool) bool {
	cur := origCall.AsNode()
	for cur != nil {
		parent := cur.Parent
		if parent == nil || parent.Kind != shimast.KindPropertyAccessExpression {
			return false
		}
		pa := parent.AsPropertyAccessExpression()
		if pa.Expression != cur || pa.QuestionDotToken != nil {
			return false
		}
		gp := parent.Parent
		if gp == nil || gp.Kind != shimast.KindCallExpression {
			return false
		}
		gpCall := gp.AsCallExpression()
		if gpCall.Expression != parent || gpCall.QuestionDotToken != nil {
			return false
		}
		linkName := shimast.NodeText(pa.Name())
		if linkName == "line" {
			return true
		}
		if stopMethods != nil && stopMethods[linkName] {
			return false
		}
		cur = gp
	}
	return false
}

func (t *fileTransformer) staticVocabularyOperand(f *shimast.NodeFactory, state *emitRunState, id globalVocabularyID) *shimast.Node {
	if id == 0 || state == nil || state.vocabularyBinding == nil {
		panic("static vocabulary operand requested before registration")
	}
	ordinal, exists := t.vocabularyOrdinals[id]
	if !exists {
		panic("static vocabulary id missing from source-file fragment")
	}
	return f.NewElementAccessExpression(state.vocabularyBinding, nil, num(f, ordinal), shimast.NodeFlagsNone)
}

// lineOf returns the 1-based line of a node's trivia-skipped start position
// (parity with the TS transformer's getStart()-based getLineNumber).
func (t *fileTransformer) lineOf(node *shimast.Node) int {
	pos := shimscanner.SkipTrivia(t.file.Text(), node.Pos())
	return shimscanner.GetECMALineOfPosition(t.file, pos) + 1
}

// containsOptionalChain reports whether node or any receiver along its member/call
// chain uses optional chaining (`?.`). Inlining or chaining `.line(N)` onto an
// optional chain would drop the nullish short-circuit and throw when the receiver
// is undefined/null (e.g. `stage?.tag.attempt(n)`).
func containsOptionalChain(node *shimast.Node) bool {
	for cur := node; cur != nil; {
		if cur.Flags&shimast.NodeFlagsOptionalChain != 0 {
			return true
		}
		switch cur.Kind {
		case shimast.KindCallExpression:
			c := cur.AsCallExpression()
			if c.QuestionDotToken != nil {
				return true
			}
			cur = c.Expression
		case shimast.KindPropertyAccessExpression:
			pa := cur.AsPropertyAccessExpression()
			if pa.QuestionDotToken != nil {
				return true
			}
			cur = pa.Expression
		case shimast.KindElementAccessExpression:
			ea := cur.AsElementAccessExpression()
			if ea.QuestionDotToken != nil {
				return true
			}
			cur = ea.Expression
		case shimast.KindParenthesizedExpression:
			cur = cur.AsParenthesizedExpression().Expression
		default:
			return false
		}
	}
	return false
}

// calleeNames returns the receiver and method name for `recv.name(...)`,
// or (nil, text) for a bare `name(...)`.
func calleeNames(call *shimast.CallExpression) (recv *shimast.Node, name string) {
	expr := call.Expression
	if expr.Kind == shimast.KindPropertyAccessExpression {
		pa := expr.AsPropertyAccessExpression()
		return pa.Expression, shimast.NodeText(pa.Name())
	}
	if expr.Kind == shimast.KindIdentifier {
		return nil, shimast.NodeText(expr)
	}
	return nil, ""
}

func (t *fileTransformer) isBlockedReceiver(recv *shimast.Node) bool {
	return t.blockedReceivers[recv]
}

func (t *fileTransformer) isResultReceiver(recv *shimast.Node) bool {
	return t.resultReceivers[recv]
}

func (t *fileTransformer) isProvenLogReceiver(recv *shimast.Node) bool {
	return t.logReceivers[recv]
}

// --- §5 defineModule metadata helpers ----------------------------------------

func gitLastCommit(filePath, cwd string) string {
	rel, err := filepath.Rel(cwd, filePath)
	if err != nil {
		return "unknown"
	}
	out, err := exec.Command("git", "-C", cwd, "rev-list", "-1", "HEAD", "--", filepath.ToSlash(rel)).Output()
	if err != nil {
		return "unknown"
	}
	sha := strings.TrimSpace(string(out))
	if sha == "" {
		return "unknown"
	}
	return sha
}

func nearestPackage(filePath string) (name, relFile string) {
	dir := filepath.Dir(filePath)
	root := filepath.VolumeName(dir) + string(filepath.Separator)
	for dir != root {
		data, err := os.ReadFile(filepath.Join(dir, "package.json"))
		if err == nil {
			var pkg struct {
				Name string `json:"name"`
			}
			if json.Unmarshal(data, &pkg) == nil && pkg.Name != "" {
				rel, err := filepath.Rel(dir, filePath)
				if err != nil {
					rel = filepath.Base(filePath)
				}
				return pkg.Name, filepath.ToSlash(rel)
			}
		}
		dir = filepath.Dir(dir)
	}
	return "unknown", filepath.Base(filePath)
}
