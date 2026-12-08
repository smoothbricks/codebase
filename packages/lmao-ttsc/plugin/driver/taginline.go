// taginline.go — spec 01o §4 tag-chain inlining (smoo/lmao!n/transformer-tag-chain-inline)
//
// Checker-backed tag-chain inliner: rewrites statement-level
// `ctx.tag.a(x).b(y).with({...})` chains into a Block of direct columnar
// buffer writes (null-bitmap |= 1, values[0] = v), with enum indices folded
// to constants for literal arguments and switch-IIFEs for dynamic ones.
//
// Conservative by construction — the chain is transformed ONLY when the tsgo
// Checker proves the receiver of `.tag` is a TagWriter/GeneratedTagWriter;
// anything unprovable is left untouched (the runtime fluent path is always
// correct, just slower). Column names are the library-local (unprefixed)
// names per spec 01e — remapping is cold-path-only via RemappedBufferView.
//
// Output-shape parity with the TS inliner is the invariant (spec 01o: "the
// running invariant is the transformed output the tests assert"): all plain
// tag calls emit first in execution order, then .with() calls unrolled, each
// via the same boolean/enum/direct write shapes.
package lmao

import (
	"sort"
	"strings"

	shimast "github.com/microsoft/typescript-go/shim/ast"
	shimchecker "github.com/microsoft/typescript-go/shim/checker"
)

var tagWriterTypeNames = []string{"TagWriter", "GeneratedTagWriter"}

type schemaFieldKind int

const (
	fieldDirect schemaFieldKind = iota // category/text/number: direct value write
	fieldBool
	fieldEnum
)

type schemaStorageKind uint8

const (
	storageArray schemaStorageKind = iota
	storageBoolean
	storageNumber
	storageBigUint64
	storageEnum
)

type schemaField struct {
	kind       schemaFieldKind
	storage    schemaStorageKind
	enumValues []string // sorted, for fieldEnum
	eager      bool
}

type tagWrite struct {
	field string
	arg   *shimast.Node
	node  *shimast.CallExpression
}

// --- chain detection ---------------------------------------------------------

// findTagChain walks receiver-wards from the outermost call. Returns the ctx
// expression and the writes in execution order (plain tag calls first, then
// unrolled with() properties — matching the TS inliner), or ok=false.
func (t *fileTransformer) findTagChain(call *shimast.CallExpression) (ctxExpr *shimast.Node, writes []tagWrite, schema map[string]schemaField, ok bool) {
	if t.checker == nil || containsOptionalChain(call.AsNode()) {
		return nil, nil, nil, false
	}
	var tagCalls []tagWrite
	var withProps [][]tagWrite
	current := call
	for {
		expr := current.Expression
		if expr.Kind != shimast.KindPropertyAccessExpression {
			return nil, nil, nil, false
		}
		pa := expr.AsPropertyAccessExpression()
		name := shimast.NodeText(pa.Name())

		if name == "with" {
			if len(current.Arguments.Nodes) != 1 || current.Arguments.Nodes[0].Kind != shimast.KindObjectLiteralExpression {
				return nil, nil, nil, false // non-literal with(): can't unroll
			}
			var props []tagWrite
			for _, prop := range current.Arguments.Nodes[0].AsObjectLiteralExpression().Properties.Nodes {
				if prop.Kind != shimast.KindPropertyAssignment {
					return nil, nil, nil, false // spreads/shorthand/computed: decline inline so runtime writes every member
				}
				p := prop.AsPropertyAssignment()
				nameNode := p.Name()
				if nameNode.Kind != shimast.KindIdentifier && nameNode.Kind != shimast.KindStringLiteral {
					return nil, nil, nil, false
				}
				props = append(props, tagWrite{field: shimast.NodeText(nameNode), arg: p.Initializer})
			}
			withProps = append([][]tagWrite{props}, withProps...)
		} else {
			if len(current.Arguments.Nodes) != 1 {
				return nil, nil, nil, false
			}
			tagCalls = append([]tagWrite{{field: name, arg: current.Arguments.Nodes[0], node: current}}, tagCalls...)
		}

		next := pa.Expression
		if next.Kind == shimast.KindCallExpression {
			current = next.AsCallExpression()
			continue
		}
		// Chain root: must be `<ctx>.tag` and the Checker must prove TagWriter.
		if next.Kind != shimast.KindPropertyAccessExpression {
			return nil, nil, nil, false
		}
		rootPA := next.AsPropertyAccessExpression()
		if shimast.NodeText(rootPA.Name()) != "tag" {
			return nil, nil, nil, false
		}
		tagType := t.checker.GetTypeAtLocation(next)
		if tagType == nil || !isTagWriterType(t.checker, tagType) {
			return nil, nil, nil, false
		}
		schema = extractSchema(t.checker, tagType)
		writes = tagCalls
		for _, props := range withProps {
			writes = append(writes, props...)
		}
		for _, write := range writes {
			currentField := schema[write.field]
			if values := finiteStringLiteralUnion(t.checker, t.checker.GetContextualType(write.arg, 0)); len(values) > 0 {
				schema[write.field] = schemaField{kind: fieldEnum, enumValues: values, eager: currentField.eager}
				continue
			}
			if write.node != nil {
				if resolvedField, resolved := schemaFieldFromSetterCall(t.checker, write.node); resolved {
					resolvedField.eager = currentField.eager
					schema[write.field] = resolvedField
				}
			}
		}
		if len(writes) == 0 {
			return nil, nil, nil, false
		}
		return rootPA.Expression, writes, schema, true
	}
}

func isTagWriterType(chk *shimchecker.Checker, t *shimchecker.Type) bool {
	name := chk.TypeToString(t)
	for _, w := range tagWriterTypeNames {
		if name == w || strings.HasPrefix(name, w+"<") {
			return true
		}
	}
	if sym := shimchecker.Type_getTypeNameSymbol(t); sym != nil {
		for _, w := range tagWriterTypeNames {
			if shimast.SymbolNameOf(sym) == w {
				return true
			}
		}
	}
	return false
}

// extractSchema mirrors extractSchemaFromTagType: per property, the first
// call-signature parameter's type decides the field kind; `_eager: true` on
// the property type marks eager columns.
type namedSchemaField struct {
	name  string
	field schemaField
}

func schemaFieldFromProperty(chk *shimchecker.Checker, sym *shimast.Symbol) (schemaField, bool) {
	propType := shimchecker.Checker_getTypeOfSymbol(chk, sym)
	sigs := shimchecker.Checker_getSignaturesOfType(chk, propType, shimchecker.SignatureKindCall)
	if len(sigs) == 0 {
		return schemaField{}, false
	}
	params := shimchecker.Signature_parameters(sigs[0])
	if len(params) == 0 {
		return schemaField{}, false
	}
	paramType := shimchecker.Checker_getTypeOfSymbol(chk, params[0])
	eager := false
	if et := shimchecker.Checker_getTypeOfPropertyOfType(chk, propType, "_eager"); et != nil {
		eager = chk.TypeToString(et) == "true"
	}
	if paramType.IsUnion() {
		var values []string
		allLiterals := true
		for _, member := range paramType.Types() {
			if member.IsStringLiteral() {
				if value, isString := member.AsLiteralType().Value().(string); isString {
					values = append(values, value)
					continue
				}
			}
			allLiterals = false
			break
		}
		if allLiterals && len(values) > 0 {
			sort.Strings(values)
			return schemaField{kind: fieldEnum, storage: storageEnum, enumValues: values, eager: eager}, true
		}
	}
	switch chk.TypeToString(paramType) {
	case "string":
		return schemaField{kind: fieldDirect, storage: storageArray, eager: eager}, true
	case "number":
		return schemaField{kind: fieldDirect, storage: storageNumber, eager: eager}, true
	case "boolean":
		return schemaField{kind: fieldBool, storage: storageBoolean, eager: eager}, true
	case "bigint":
		return schemaField{kind: fieldDirect, storage: storageBigUint64, eager: eager}, true
	default:
		return schemaField{}, false
	}
}

func extractOrderedSchema(chk *shimchecker.Checker, tagType *shimchecker.Type) ([]namedSchemaField, bool) {
	fields := []namedSchemaField{}
	for _, sym := range shimchecker.Checker_getPropertiesOfType(chk, tagType) {
		name := shimast.SymbolNameOf(sym)
		if name == "with" || strings.HasPrefix(name, "_") {
			continue
		}
		field, ok := schemaFieldFromProperty(chk, sym)
		if !ok {
			return nil, false
		}
		fields = append(fields, namedSchemaField{name: name, field: field})
	}
	return fields, true
}

func extractSchema(chk *shimchecker.Checker, tagType *shimchecker.Type) map[string]schemaField {
	schema := map[string]schemaField{}
	fields, _ := extractOrderedSchema(chk, tagType)
	for _, field := range fields {
		schema[field.name] = field.field
	}
	return schema
}

// --- code generation ----------------------------------------------------------

func isCompileTimeLiteral(n *shimast.Node) bool {
	switch n.Kind {
	case shimast.KindStringLiteral, shimast.KindNumericLiteral, shimast.KindTrueKeyword, shimast.KindFalseKeyword:
		return true
	}
	return false
}

type inlineEmitter struct {
	f              *shimast.NodeFactory
	bufferExpr     *shimast.Node // ctx._buffer
	enumLookupExpr *shimast.Node // ctx._physicalLayoutPlan.enumLookup.byField
	varCounter     int
	stmts          []*shimast.Node
}

func (e *inlineEmitter) freshVar() *shimast.Node {
	name := "$$v" + itoa(e.varCounter)
	e.varCounter++
	return ident(e.f, name)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [8]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// columnAccess builds `<buffer>.<field>_<suffix>[0]`.
func (e *inlineEmitter) columnAccess(field, suffix string) *shimast.Node {
	return e.f.NewElementAccessExpression(
		propAccess(e.f, e.bufferExpr, field+"_"+suffix), nil, num(e.f, 0), shimast.NodeFlagsNone)
}

func binaryStmt(f *shimast.NodeFactory, left *shimast.Node, op shimast.Kind, right *shimast.Node) *shimast.Node {
	return f.NewExpressionStatement(
		f.NewBinaryExpression(nil, left, nil, f.NewToken(op), right))
}

func (e *inlineEmitter) emitNullsSet(field string) {
	e.stmts = append(e.stmts, binaryStmt(e.f, e.columnAccess(field, "nulls"), shimast.KindBarEqualsToken, num(e.f, 1)))
}

func (e *inlineEmitter) emitField(w tagWrite, schema map[string]schemaField) {
	info, known := schema[w.field]
	literal := isCompileTimeLiteral(w.arg)
	if known && info.kind == fieldBool {
		e.emitBool(w, info.eager, literal)
		return
	}
	if known && info.kind == fieldEnum {
		e.emitEnum(w, info)
		return
	}
	eager := known && info.eager
	e.emitDirect(w, eager, literal)
}

func (e *inlineEmitter) emitBool(w tagWrite, eager, literal bool) {
	values := func() *shimast.Node { return e.columnAccess(w.field, "values") }
	setTrue := func() *shimast.Node { return binaryStmt(e.f, values(), shimast.KindBarEqualsToken, num(e.f, 1)) }
	setFalse := func() *shimast.Node {
		return binaryStmt(e.f, values(), shimast.KindAmpersandEqualsToken,
			e.f.NewPrefixUnaryExpression(shimast.KindTildeToken, num(e.f, 1)))
	}
	if literal {
		if !eager {
			e.emitNullsSet(w.field)
		}
		if w.arg.Kind == shimast.KindTrueKeyword {
			e.stmts = append(e.stmts, setTrue())
		} else {
			e.stmts = append(e.stmts, setFalse())
		}
		return
	}
	v := e.freshVar()
	e.stmts = append(e.stmts, constDecl(e.f, v, w.arg))
	var ifBody []*shimast.Node
	if !eager {
		ifBody = append(ifBody, binaryStmt(e.f, e.columnAccess(w.field, "nulls"), shimast.KindBarEqualsToken, num(e.f, 1)))
	}
	ifBody = append(ifBody, e.f.NewIfStatement(ident(e.f, identText(v)),
		e.f.NewBlock(e.f.NewNodeList([]*shimast.Node{setTrue()}), false),
		e.f.NewBlock(e.f.NewNodeList([]*shimast.Node{setFalse()}), false)))
	e.stmts = append(e.stmts, notNullGuard(e.f, v, ifBody))
}

func (e *inlineEmitter) emitEnum(w tagWrite, info schemaField) {
	if !info.eager {
		e.emitNullsSet(w.field)
	}
	e.stmts = append(e.stmts, binaryStmt(
		e.f,
		e.columnAccess(w.field, "values"),
		shimast.KindEqualsToken,
		enumEncodeCall(e.f, e.enumLookupExpr, w.field, w.arg),
	))
}

func (e *inlineEmitter) emitDirect(w tagWrite, eager, literal bool) {
	if literal {
		if !eager {
			e.emitNullsSet(w.field)
		}
		e.stmts = append(e.stmts, binaryStmt(e.f, e.columnAccess(w.field, "values"), shimast.KindEqualsToken, w.arg))
		return
	}
	v := e.freshVar()
	e.stmts = append(e.stmts, constDecl(e.f, v, w.arg))
	var ifBody []*shimast.Node
	if !eager {
		ifBody = append(ifBody, binaryStmt(e.f, e.columnAccess(w.field, "nulls"), shimast.KindBarEqualsToken, num(e.f, 1)))
	}
	ifBody = append(ifBody, binaryStmt(e.f, e.columnAccess(w.field, "values"), shimast.KindEqualsToken, ident(e.f, identText(v))))
	e.stmts = append(e.stmts, notNullGuard(e.f, v, ifBody))
}

func identText(n *shimast.Node) string { return shimast.NodeText(n) }

func constDecl(f *shimast.NodeFactory, name *shimast.Node, init *shimast.Node) *shimast.Node {
	decl := f.NewVariableDeclaration(name, nil, nil, init)
	return f.NewVariableStatement(nil,
		f.NewVariableDeclarationList(f.NewNodeList([]*shimast.Node{decl}), shimast.NodeFlagsConst))
}

// notNullGuard builds `if (<v> != null) { <body> }`.
func notNullGuard(f *shimast.NodeFactory, v *shimast.Node, body []*shimast.Node) *shimast.Node {
	cond := f.NewBinaryExpression(nil, ident(f, identText(v)), nil,
		f.NewToken(shimast.KindExclamationEqualsToken),
		f.NewKeywordExpression(shimast.KindNullKeyword))
	return f.NewIfStatement(cond, f.NewBlock(f.NewNodeList(body), true), nil)
}

// enumEncodeCall reuses the schema-order encoder already bound to the callsite plan.
func enumEncodeCall(f *shimast.NodeFactory, enumLookupExpr *shimast.Node, field string, arg *shimast.Node) *shimast.Node {
	descriptor := f.NewElementAccessExpression(enumLookupExpr, nil, str(f, field), shimast.NodeFlagsNone)
	return callExpr(f, propAccess(f, descriptor, "encode"), []*shimast.Node{arg})
}

// --- two-phase statement-level entry ----------------------------------------------
//
// Collect resolves chains with the Checker over the untouched parse tree during
// ApplyProgram/CheckProgram; EmitTransform builds the replacement blocks via a
// per-emit NodeFactory without mutating the parse tree.

type tagInline struct {
	list        *shimast.NodeList
	index       int
	ctxExpr     *shimast.Node
	writes      []tagWrite
	schema      map[string]schemaField
	directState bool
}

// forEachStatementCall visits the exact statement-list call sites considered by
// the inliners. Keeping the traversal shared lets compile-time capability proofs
// guarantee that a candidate will also be collected for replacement.
func forEachStatementCall(root *shimast.Node, skip map[*shimast.Node]bool, visitCall func(list *shimast.NodeList, index int, call *shimast.CallExpression, isReturn bool)) {
	var visit func(node *shimast.Node)
	scanList := func(list *shimast.NodeList) {
		if list == nil {
			return
		}
		for i, stmt := range list.Nodes {
			if skip[stmt] {
				continue
			}
			var inner *shimast.Node
			isReturn := false
			switch stmt.Kind {
			case shimast.KindExpressionStatement:
				inner = stmt.AsExpressionStatement().Expression
			case shimast.KindReturnStatement:
				inner = stmt.AsReturnStatement().Expression
				isReturn = true
			default:
				continue
			}
			if inner == nil || inner.Kind != shimast.KindCallExpression {
				continue
			}
			visitCall(list, i, inner.AsCallExpression(), isReturn)
		}
	}
	visit = func(node *shimast.Node) {
		if node == nil {
			return
		}
		if node.Kind == shimast.KindSourceFile {
			scanList(node.AsSourceFile().Statements)
		} else if node.CanHaveStatements() {
			scanList(node.StatementList())
		}
		node.ForEachChild(func(child *shimast.Node) bool {
			visit(child)
			return false
		})
	}
	visit(root)
}

// collectTagInlines finds every provable tag-chain and log-chain
// ExpressionStatement. Checker queries happen here and only here; the tree
// is not modified.
func (t *fileTransformer) collectTagInlines(root *shimast.Node) ([]tagInline, []logInline, []resultInline) {
	var found []tagInline
	var foundLogs []logInline
	var foundResults []resultInline
	forEachStatementCall(root, t.elidedStatements, func(list *shimast.NodeList, i int, call *shimast.CallExpression, isReturn bool) {
		if !isReturn {
			if ctxExpr, writes, schema, ok := t.findTagChain(call); ok {
				t.processed[call] = true
				found = append(found, tagInline{list: list, index: i, ctxExpr: ctxExpr, writes: writes, schema: schema, directState: t.directTagStates[ctxExpr]})
				return
			}
			if in, ok := t.findLogInline(call); ok {
				t.processed[call] = true
				in.list, in.index = list, i
				foundLogs = append(foundLogs, *in)
				return
			}
		}
		if in, ok := t.findResultInline(call); ok {
			t.processed[call] = true
			if in.okCall != nil && in.okCall.Kind == shimast.KindCallExpression {
				t.processed[in.okCall.AsCallExpression()] = true
			}
			in.list, in.index, in.isReturn = list, i, isReturn
			foundResults = append(foundResults, *in)
		}
	})
	return found, foundLogs, foundResults
}

// buildTagInlineBlock builds the replacement block for one collected tag-chain
// statement using resolve to obtain each host-transformed, LMAO-visited operand.
func (t *fileTransformer) buildTagInlineBlock(f *shimast.NodeFactory, in tagInline, resolve func(*shimast.Node) *shimast.Node) *shimast.Node {
	state := ident(f, "$$t")
	ctxExpr := resolve(in.ctxExpr)
	stateInitializer := propAccess(f, propAccess(f, ctxExpr, "tag"), "_state")
	if in.directState {
		stateInitializer = ctxExpr
	}
	e := &inlineEmitter{
		f:          f,
		bufferExpr: propAccess(f, state, "_spanBuffer"),
		enumLookupExpr: propAccess(
			f,
			propAccess(f, propAccess(f, state, "_physicalLayoutPlan"), "enumLookup"),
			"byField",
		),
		stmts: []*shimast.Node{
			constDecl(f, state, stateInitializer),
		},
	}
	for _, w := range in.writes {
		e.emitField(tagWrite{field: w.field, arg: resolve(w.arg), node: w.node}, in.schema)
	}
	return f.NewBlock(f.NewNodeList(e.stmts), true)
}
