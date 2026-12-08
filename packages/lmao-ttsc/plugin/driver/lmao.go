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

// plugin implements driver.ProgramPlugin and driver.EmitTransformPlugin for
// @smoothbricks/lmao-ttsc.
//
// ApplyProgram is strictly read-only: it validates configuration, performs the
// tracked ctx.Env("NODE_ENV") read, runs whole-program LMAO analysis so any
// LMAO_* diagnostic fails closed, and caches the finalized compilation for
// EmitTransform. Keeping Program parse trees untouched prevents sibling emit
// transforms (such as typia) and pre-emit type checks from feeding pos -1
// synthesized nodes into the Checker. AST rewriting runs per emitted file in
// EmitTransform via a non-mutating EmitContext NodeVisitor after host
// transforms have completed.
type plugin struct{}

var (
	compiledProgramMu   sync.Mutex
	compiledProgramKey  *driver.Program
	compiledProgramOpts compilerOptions
	compiledProgramVal  *programCompilation
)

func storeProgramCompilation(prog *driver.Program, options compilerOptions, comp *programCompilation) {
	compiledProgramMu.Lock()
	defer compiledProgramMu.Unlock()
	compiledProgramKey = prog
	compiledProgramOpts = options
	compiledProgramVal = comp
}

func takeProgramCompilation(prog *driver.Program, options compilerOptions) *programCompilation {
	compiledProgramMu.Lock()
	defer compiledProgramMu.Unlock()
	if compiledProgramKey == prog && compiledProgramOpts == options && compiledProgramVal != nil {
		comp := compiledProgramVal
		compiledProgramKey = nil
		compiledProgramVal = nil
		return comp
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

func collectProgramCompilation(prog *driver.Program, options compilerOptions) (*programCompilation, error) {
	collector := newProgramVocabularyCollector()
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
		t := &fileTransformer{file: sf, cwd: options.cwd, checker: prog.Checker, processed: map[*shimast.CallExpression]bool{}, opSpans: map[*shimast.CallExpression]bool{}, fnSpans: map[*shimast.CallExpression]bool{}, blockedReceivers: map[*shimast.Node]bool{}, resultReceivers: map[*shimast.Node]bool{}, logReceivers: map[*shimast.Node]bool{}, elidedStatements: map[*shimast.Node]bool{}, physicalLogCalls: map[*shimast.CallExpression]callMessagePhysicalLayout{}, currentLogLocalIDs: map[*shimast.CallExpression]uint16{}, vocabulary: collector}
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
		t.collectOptimizations(t.file.AsNode(), false)
		t.destructures = t.collectDestructuredRewrites(t.file.AsNode())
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
		collected.transformer.staticLogIDs = staticLogs
		collected.transformer.staticSpanNameIDs = staticSpans
		collected.transformer.vocabularySize = len(catalog.Entries)
		collected.hintRewrites = collected.transformer.collectOptimizations(sf.AsNode(), true)
		collected.registrationEntries = catalogEntriesForFile(catalog, collector.fileKeys[string(sf.FileName())])
		collected.transformer.vocabularyOrdinals = vocabularyOrdinals(collected.registrationEntries)
		collected.tagInlines, collected.logInlines, collected.resultInlines = collected.transformer.collectTagInlines(sf.AsNode())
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
		f := factory
		if ec != nil {
			f = ec.Factory.AsNodeFactory()
		}
		binding, registration := vocabularyRegistrationStatements(origSf, collected.registrationEntries)
		t.vocabularyBinding = binding
		t.spanBufferAotUsed = false
		hintTails := t.buildHintRewrites(collected.hintRewrites)
		if t.spanBufferAotUsed {
			registration = append(spanBufferAotRuntimeStatements(), registration...)
		}
		out := t.transformSourceFile(ec, f, sf, hintTails, collected)
		out = prependVocabularyRegistration(f, out, registration)
		return out
	}, nil
}

// ---------------------------------------------------------------------------
// Node synthesis helpers (shared factory; synthesized nodes carry pos -1)
// ---------------------------------------------------------------------------

var factory = shimast.NewNodeFactory(shimast.NodeFactoryHooks{})

// Factory-built nodes keep their default undefined (-1) text range: that is
// what makes the printer emit .Text instead of a source span. The tsgo
// CHECKER, however, panics on pos -1 (checkGrammarNumericLiteral →
// GetTextOfNodeFromSourceText slices source text) — so the invariant here is
// ORDERING, not positions: every Checker query happens in a detection pass
// over the untouched parse tree, and synthesized nodes are only spliced in
// afterwards, where nothing type-checks them again.

func ident(text string) *shimast.Node {
	return factory.NewIdentifier(text)
}

func str(text string) *shimast.Node {
	return factory.NewStringLiteral(text, shimast.TokenFlagsNone)
}

func num(n int) *shimast.Node {
	return factory.NewNumericLiteral(strconv.Itoa(n), shimast.TokenFlagsNone)
}

func propAccess(expr *shimast.Node, name string) *shimast.Node {
	return factory.NewPropertyAccessExpression(expr, nil, ident(name), shimast.NodeFlagsNone)
}

func callExpr(expr *shimast.Node, args []*shimast.Node) *shimast.Node {
	return factory.NewCallExpression(expr, nil, nil, factory.NewNodeList(args), shimast.NodeFlagsNone)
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
	vocabularyBinding  *shimast.Node
	spanBufferAotUsed  bool
	checker            *shimchecker.Checker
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
	processed        map[*shimast.CallExpression]bool
	seenDefineModule bool
}

func (t *fileTransformer) transformSourceFile(
	ec *shimprinter.EmitContext,
	f *shimast.NodeFactory,
	sf *shimast.SourceFile,
	hintTails map[*shimast.Node][]*shimast.Node,
	collected *collectedFile,
) *shimast.SourceFile {
	state := &emitRunState{
		processed: make(map[*shimast.CallExpression]bool, len(t.processed)),
	}
	for k, v := range t.processed {
		state.processed[k] = v
	}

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
	destructuredCalls := make(map[*shimast.Node]bool)
	for _, rw := range t.destructures {
		destructuredFns[rw.fn] = rw
		for _, call := range rw.calls {
			destructuredCalls[call.AsNode()] = true
		}
	}
	elided := t.elidedStatements
	isElided := func(stmt *shimast.Node) bool {
		return stmt != nil && elided[originalNodeOf(ec, stmt)]
	}

	var visitor *shimast.NodeVisitor
	tryInlineStmt := func(stmt *shimast.Node) *shimast.Node {
		orig := originalNodeOf(ec, stmt)
		if in, ok := tagInlineByStmt[orig]; ok {
			return t.buildTagInlineBlock(in, buildOperandResolver(ec, stmt, visitor))
		}
		if in, ok := logInlineByStmt[orig]; ok {
			return t.buildLogInlineBlock(in, buildOperandResolver(ec, stmt, visitor))
		}
		if in, ok := resultInlineByStmt[orig]; ok {
			return t.buildResultInlineBlock(in, buildOperandResolver(ec, stmt, visitor))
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
		case shimast.KindCaseClause, shimast.KindDefaultClause:
			c := node.AsCaseOrDefaultClause()
			expr := visitor.VisitNode(c.Expression)
			stmts := visitStmtList(c.Statements)
			if expr == c.Expression && stmts == c.Statements {
				return node
			}
			return f.UpdateCaseOrDefaultClause(c, expr, stmts)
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
			visited := visitor.VisitEachChild(node)
			rw, ok := destructuredFns[orig]
			if !ok {
				return visited
			}
			return rebuildDestructuredFunction(f, visited, rw)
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
			if updated := t.rewriteCallExpression(f, state, origCall, vCall, destructuredCalls[orig]); updated != nil {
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

func rebuildDestructuredFunction(f *shimast.NodeFactory, visited *shimast.Node, rw destructuredRewrite) *shimast.Node {
	contextParameter := f.NewParameterDeclaration(nil, nil, ident(generatedContextName), nil, nil, nil)
	var residual []*shimast.Node
	for _, element := range rw.pattern.AsBindingPattern().Elements.Nodes {
		if element != rw.spanEl {
			residual = append(residual, element)
		}
	}
	var declaration *shimast.Node
	if len(residual) > 0 {
		pat := f.UpdateBindingPattern(rw.pattern.AsBindingPattern(), f.NewNodeList(residual))
		declaration = f.NewVariableStatement(nil, f.NewVariableDeclarationList(
			f.NewNodeList([]*shimast.Node{
				f.NewVariableDeclaration(pat, nil, nil, ident(generatedContextName)),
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
		params := append([]*shimast.Node{}, a.Parameters.Nodes...)
		params[0] = contextParameter
		return f.UpdateArrowFunction(a, a.Modifiers(), a.TypeParameters, f.NewNodeList(params), a.Type, a.FullSignature, a.EqualsGreaterThanToken, prependToBody(a.Body))
	case shimast.KindFunctionExpression:
		fn := visited.AsFunctionExpression()
		params := append([]*shimast.Node{}, fn.Parameters.Nodes...)
		params[0] = contextParameter
		return f.UpdateFunctionExpression(fn, fn.Modifiers(), fn.AsteriskToken, fn.Name(), fn.TypeParameters, f.NewNodeList(params), fn.Type, fn.FullSignature, prependToBody(fn.Body))
	}
	return visited
}

func (t *fileTransformer) rewriteCallExpression(f *shimast.NodeFactory, state *emitRunState, origCall, vCall *shimast.CallExpression, rerootedSpan bool) *shimast.Node {
	if updated := t.buildDefineModuleMetadata(f, state, origCall, vCall); updated != nil {
		return updated
	}
	if state.processed[origCall] || containsOptionalChain(origCall.AsNode()) {
		return nil
	}
	if updated := t.buildSpanRewrite(f, origCall, vCall, rerootedSpan); updated != nil {
		return updated
	}
	if updated := t.buildTaskLine(f, origCall, vCall); updated != nil {
		return updated
	}
	if updated := t.buildChainLine(f, state, origCall, vCall, logMethods, t.isProvenLogReceiver, true); updated != nil {
		return updated
	}
	if updated := t.buildChainLine(f, state, origCall, vCall, resultMethods, t.isResultReceiver, false); updated != nil {
		return updated
	}
	if updated := t.buildChainLine(f, state, origCall, vCall, blockedMethods, t.isBlockedReceiver, false); updated != nil {
		return updated
	}
	return nil
}

func (t *fileTransformer) buildDefineModuleMetadata(f *shimast.NodeFactory, state *emitRunState, origCall, vCall *shimast.CallExpression) *shimast.Node {
	_, name := calleeNames(origCall)
	if name != "defineModule" || len(vCall.Arguments.Nodes) == 0 {
		return nil
	}
	arg := vCall.Arguments.Nodes[0]
	if arg.Kind != shimast.KindObjectLiteralExpression {
		return nil
	}
	obj := arg.AsObjectLiteralExpression()
	if state.seenDefineModule {
		// Panic, not os.Exit: this package is linked into a compiler host it
		// shares with sibling transform plugins, and an exit would kill that
		// host — and every sibling's emit — without a word on any channel the
		// host can report through.
		panic(fmt.Sprintf("%s: invariant violation: %s contains multiple defineModule() declarations",
			PluginName, string(t.file.FileName())))
	}
	state.seenDefineModule = true
	for _, prop := range obj.Properties.Nodes {
		if prop.Kind == shimast.KindPropertyAssignment && prop.Name() != nil && shimast.NodeText(prop.Name()) == "metadata" {
			return nil
		}
	}
	gitSha := gitLastCommit(string(t.file.FileName()), t.cwd)
	pkgName, pkgFile := nearestPackage(string(t.file.FileName()))
	metaProps := []*shimast.Node{
		f.NewPropertyAssignment(nil, ident("git_sha"), nil, nil, str(gitSha)),
		f.NewPropertyAssignment(nil, ident("package_name"), nil, nil, str(pkgName)),
		f.NewPropertyAssignment(nil, ident("package_file"), nil, nil, str(pkgFile)),
	}
	metaObj := f.NewObjectLiteralExpression(f.NewNodeList(metaProps), true)
	metadata := f.NewPropertyAssignment(nil, ident("metadata"), nil, nil, metaObj)
	newObj := f.UpdateObjectLiteralExpression(obj, f.NewNodeList(append([]*shimast.Node{metadata}, obj.Properties.Nodes...)), obj.MultiLine)
	newArgs := append([]*shimast.Node{}, vCall.Arguments.Nodes...)
	newArgs[0] = newObj
	return f.UpdateCallExpression(vCall, vCall.Expression, vCall.QuestionDotToken, vCall.TypeArguments, f.NewNodeList(newArgs), vCall.Flags)
}

func (t *fileTransformer) buildSpanRewrite(f *shimast.NodeFactory, origCall, vCall *shimast.CallExpression, rerooted bool) *shimast.Node {
	recv, name := calleeNames(origCall)
	if rerooted {
		recv, name = ident(generatedContextName), "span"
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
		nameOperand = t.staticVocabularyOperand(staticID)
	}
	plan := propAccess(opOrFn, "callsitePlan")
	fnOperand := propAccess(opOrFn, "fn")
	if isPlainFunction {
		plan = propAccess(recv, "_physicalLayoutPlan")
		fnOperand = opOrFn
	}
	childCtx := callExpr(propAccess(plan, "newCtx0"), []*shimast.Node{recv})
	newArgs := []*shimast.Node{num(line), nameOperand, childCtx, plan, fnOperand}
	newArgs = append(newArgs, rest...)
	return f.UpdateCallExpression(vCall, propAccess(recv, methodName), vCall.QuestionDotToken, vCall.TypeArguments, f.NewNodeList(newArgs), vCall.Flags)
}

func (t *fileTransformer) buildTaskLine(f *shimast.NodeFactory, origCall, vCall *shimast.CallExpression) *shimast.Node {
	_, name := calleeNames(origCall)
	if name != "task" || len(origCall.Arguments.Nodes) != 2 || len(vCall.Arguments.Nodes) != 2 {
		return nil
	}
	if origCall.Arguments.Nodes[0].Kind != shimast.KindStringLiteral {
		return nil
	}
	newArgs := append(append([]*shimast.Node{}, vCall.Arguments.Nodes...), num(t.lineOf(origCall.AsNode())))
	return f.UpdateCallExpression(vCall, vCall.Expression, vCall.QuestionDotToken, vCall.TypeArguments, f.NewNodeList(newArgs), vCall.Flags)
}

func (t *fileTransformer) buildChainLine(f *shimast.NodeFactory, state *emitRunState, origCall, vCall *shimast.CallExpression, methods map[string]bool, receiverOK func(*shimast.Node) bool, checkTemplates bool) *shimast.Node {
	if state.processed[origCall] || containsOptionalChain(origCall.AsNode()) {
		return nil
	}
	if parent := origCall.AsNode().Parent; parent != nil && parent.Kind == shimast.KindPropertyAccessExpression {
		if gp := parent.Parent; gp != nil && gp.Kind == shimast.KindCallExpression &&
			gp.AsCallExpression().Expression == parent {
			return nil
		}
	}
	target, trailing := findChainTarget(origCall, methods, receiverOK)
	templateID := globalVocabularyID(0)
	if checkTemplates {
		if templateTarget, templateTrailing, id := findTemplateLogInChain(origCall, t.staticLogIDs); templateTarget != nil {
			target, trailing, templateID = templateTarget, templateTrailing, id
		}
	}
	if target == nil {
		return nil
	}
	hasLine := chainHasLine(origCall)
	if hasLine && templateID == 0 {
		return nil
	}
	line := t.lineOf(target.AsNode())
	// Mirror the chain depth onto vCall so already-visited nested expressions
	// (such as typia calls or nested spans inside arguments) are preserved.
	// Fail closed rather than substituting pre-transform AST nodes if a prior
	// transform reshaped the call chain.
	vTarget := vCall
	vTrailing := make([]chainLink, len(trailing))
	for i := len(trailing) - 1; i >= 0; i-- {
		if vTarget.Expression == nil || vTarget.Expression.Kind != shimast.KindPropertyAccessExpression {
			return nil
		}
		pa := vTarget.Expression.AsPropertyAccessExpression()
		vTrailing[i] = chainLink{name: shimast.NodeText(pa.Name()), args: vTarget.Arguments.Nodes}
		if pa.Expression == nil || pa.Expression.Kind != shimast.KindCallExpression {
			return nil
		}
		vTarget = pa.Expression.AsCallExpression()
	}
	innerExpression := vTarget.Expression
	innerArguments := vTarget.Arguments
	if templateID != 0 {
		if vTarget.Expression == nil || vTarget.Expression.Kind != shimast.KindPropertyAccessExpression {
			return nil
		}
		pa := vTarget.Expression.AsPropertyAccessExpression()
		innerExpression = propAccess(pa.Expression, "_"+shimast.NodeText(pa.Name())+"Template")
		innerArguments = f.NewNodeList([]*shimast.Node{t.staticVocabularyOperand(templateID)})
	}
	inner := f.NewCallExpression(innerExpression, nil, vTarget.TypeArguments, innerArguments, shimast.NodeFlagsNone)
	state.processed[inner.AsCallExpression()] = true
	state.processed[origCall] = true
	var rebuilt *shimast.Node
	if hasLine {
		rebuilt = inner
	} else {
		rebuilt = callExpr(propAccess(inner, "line"), []*shimast.Node{num(line)})
	}
	for _, link := range vTrailing {
		rebuilt = callExpr(propAccess(rebuilt, link.name), f.NewNodeList(link.args).Nodes)
	}
	rc := rebuilt.AsCallExpression()
	return f.UpdateCallExpression(vCall, rc.Expression, vCall.QuestionDotToken, vCall.TypeArguments, rc.Arguments, vCall.Flags)
}

func (t *fileTransformer) staticVocabularyOperand(id globalVocabularyID) *shimast.Node {
	if id == 0 || t.vocabularyBinding == nil {
		panic("static vocabulary operand requested before registration")
	}
	ordinal, exists := t.vocabularyOrdinals[id]
	if !exists {
		panic("static vocabulary id missing from source-file fragment")
	}
	return factory.NewElementAccessExpression(t.vocabularyBinding, nil, num(ordinal), shimast.NodeFlagsNone)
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

// findTemplateLogInChain locates a previously analyzed literal call while
// preserving the same receiver-to-outer fluent link order as findChainTarget.
func findTemplateLogInChain(call *shimast.CallExpression, ids map[*shimast.CallExpression]globalVocabularyID) (*shimast.CallExpression, []chainLink, globalVocabularyID) {
	var trailing []chainLink
	current := call
	for {
		if id := ids[current]; id != 0 {
			return current, trailing, id
		}
		expr := current.Expression
		if expr.Kind != shimast.KindPropertyAccessExpression {
			return nil, nil, 0
		}
		pa := expr.AsPropertyAccessExpression()
		trailing = append([]chainLink{{name: shimast.NodeText(pa.Name()), args: current.Arguments.Nodes}}, trailing...)
		if pa.Expression.Kind != shimast.KindCallExpression {
			return nil, nil, 0
		}
		current = pa.Expression.AsCallExpression()
	}
}

type chainLink struct {
	name string
	args []*shimast.Node
}

// findChainTarget walks receiver-wards from `call` looking for the first
// method whose name is in `methods` (and whose receiver passes receiverOK),
// collecting the trailing links crossed on the way.
func findChainTarget(call *shimast.CallExpression, methods map[string]bool, receiverOK func(*shimast.Node) bool) (*shimast.CallExpression, []chainLink) {
	var trailing []chainLink
	current := call
	for {
		expr := current.Expression
		if expr.Kind != shimast.KindPropertyAccessExpression {
			return nil, nil
		}
		pa := expr.AsPropertyAccessExpression()
		name := shimast.NodeText(pa.Name())
		if methods[name] && (receiverOK == nil || receiverOK(pa.Expression)) {
			return current, trailing
		}
		trailing = append([]chainLink{{name: name, args: current.Arguments.Nodes}}, trailing...)
		if pa.Expression.Kind != shimast.KindCallExpression {
			return nil, nil
		}
		current = pa.Expression.AsCallExpression()
	}
}

func chainHasLine(call *shimast.CallExpression) bool {
	current := call
	for {
		expr := current.Expression
		if expr.Kind != shimast.KindPropertyAccessExpression {
			return false
		}
		pa := expr.AsPropertyAccessExpression()
		if shimast.NodeText(pa.Name()) == "line" {
			return true
		}
		if pa.Expression.Kind != shimast.KindCallExpression {
			return false
		}
		current = pa.Expression.AsCallExpression()
	}
}
