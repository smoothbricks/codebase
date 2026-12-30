package lmao

import (
	"sort"
	"strings"

	shimast "github.com/microsoft/typescript-go/shim/ast"
	shimchecker "github.com/microsoft/typescript-go/shim/checker"
)

const (
	runtimeHintTag                        uint32 = 1 << 16
	runtimeHintLog                        uint32 = 1 << 17
	runtimeHintFF                         uint32 = 1 << 18
	runtimeHintSpan                       uint32 = 1 << 19
	runtimeHintResult                     uint32 = 1 << 20
	runtimeHintScope                      uint32 = 1 << 21
	runtimeHintDeps                       uint32 = 1 << 22
	runtimeHintAnalyzed                   uint32 = 1 << 23
	runtimeHintMessageStatic              uint32 = 1 << 24
	runtimeHintMessageDynamic             uint32 = 1 << 25
	runtimeHintMessageMixed               uint32 = runtimeHintMessageStatic | runtimeHintMessageDynamic
	runtimeHintMessagePhysicalPacked      uint32 = 1 << 26
	runtimeHintMessagePhysicalSpecialized uint32 = 1 << 27
	runtimeHintMessagePhysicalMask        uint32 = runtimeHintMessagePhysicalPacked | runtimeHintMessagePhysicalSpecialized
	maxPackedDenseIndex                   uint32 = 0x00fffffe
)

type callMessagePhysicalLayout uint8

const (
	callMessagePhysicalCurrent callMessagePhysicalLayout = iota
	callMessagePhysicalSpecialized
	callMessagePhysicalPacked
)

var contextCapability = map[string]uint32{
	"tag": runtimeHintTag, "log": runtimeHintLog, "ff": runtimeHintFF,
	"span": runtimeHintSpan, "spanSync": runtimeHintSpan, "spanName": 0,
	"ok": runtimeHintResult, "err": runtimeHintResult, "blocked": runtimeHintResult,
	"scope": runtimeHintScope, "setScope": runtimeHintScope, "deps": runtimeHintDeps,
}

type opCompileAnalysis struct {
	runtimeHint            uint32
	eagerColumns           []string
	localMessageDictionary []globalVocabularyID
	spanBufferFields       []namedSchemaField
}
type hintRewrite struct {
	call    *shimast.CallExpression
	hints   map[string]opCompileAnalysis
	single  opCompileAnalysis
	isGroup bool
}

func functionParts(node *shimast.Node) (params *shimast.ParameterList, body *shimast.Node, async bool, ok bool) {
	switch node.Kind {
	case shimast.KindArrowFunction:
		fn := node.AsArrowFunction()
		return fn.Parameters, fn.Body, node.ModifierFlags()&shimast.ModifierFlagsAsync != 0, true
	case shimast.KindFunctionExpression:
		fn := node.AsFunctionExpression()
		return fn.Parameters, fn.Body, node.ModifierFlags()&shimast.ModifierFlagsAsync != 0, true
	case shimast.KindMethodDeclaration:
		fn := node.AsMethodDeclaration()
		return fn.Parameters, fn.Body, node.ModifierFlags()&shimast.ModifierFlagsAsync != 0, true
	default:
		return nil, nil, false, false
	}
}

func isNestedFunction(node *shimast.Node) bool {
	switch node.Kind {
	case shimast.KindArrowFunction, shimast.KindFunctionExpression, shimast.KindFunctionDeclaration,
		shimast.KindMethodDeclaration, shimast.KindGetAccessor, shimast.KindSetAccessor, shimast.KindConstructor:
		return true
	default:
		return false
	}
}

func isLoop(node *shimast.Node) bool {
	switch node.Kind {
	case shimast.KindForStatement, shimast.KindForInStatement, shimast.KindForOfStatement,
		shimast.KindWhileStatement, shimast.KindDoStatement:
		return true
	default:
		return false
	}
}

func selectMessagePhysicalLayout(capacity, staticRows, dynamicRows uint32, vocabularySize int) uint32 {
	if vocabularySize < 0 || vocabularySize > int(maxPackedDenseIndex)+1 {
		return 0
	}
	switch capacity {
	case 8, 64, 1024:
	default:
		return 0
	}
	usableRows := capacity - 2
	if usableRows == 0 || staticRows > usableRows || dynamicRows > usableRows || staticRows != usableRows-dynamicRows {
		return 0
	}
	total := usableRows

	// Quantize the compile-time whole-program counts to the nearest measured
	// 25% cell. The +total/2 term gives integer round-to-nearest without a
	// runtime ratio or interpolation in the emitted program.
	bucket := (staticRows*4 + total/2) / total
	if capacity == 64 && bucket == 2 {
		return runtimeHintMessagePhysicalSpecialized
	}
	return 0
}

func callMessagePhysicalLayoutFromHint(physicalHint uint32) callMessagePhysicalLayout {
	switch physicalHint & runtimeHintMessagePhysicalMask {
	case runtimeHintMessagePhysicalPacked:
		return callMessagePhysicalPacked
	case runtimeHintMessagePhysicalSpecialized:
		return callMessagePhysicalSpecialized
	default:
		// Zero is current; both bits set is invalid and conservatively current.
		return callMessagePhysicalCurrent
	}
}

// analyzeOpFunction is intentionally closed-world. A hint is emitted only when
// every use of the context parameter is a direct access to a known capability.

// bumpOpCapacity accounts for one more statically counted row (log / ff).
// Capacity packs into runtimeHint's low 16 bits; past 0xffff analysis goes adaptive.
func bumpOpCapacity(capacity uint32, known bool) (uint32, bool) {
	if known && capacity < 0xffff {
		return capacity + 1, true
	}
	return capacity, false
}

func analyzeOpFunction(
	fn *shimast.Node,
	staticLogIDs map[*shimast.CallExpression]globalVocabularyID,
	vocabularySize int,
	physicalLogCalls map[*shimast.CallExpression]callMessagePhysicalLayout,
	currentLogLocalIDs map[*shimast.CallExpression]uint16,
	elidedStatements map[*shimast.Node]bool,
) (uint32, []globalVocabularyID) {
	params, body, _, ok := functionParts(fn)
	if !ok || params == nil || len(params.Nodes) == 0 || body == nil {
		return 0, nil
	}
	first := params.Nodes[0]
	if first.Kind != shimast.KindParameter || first.Name() == nil || first.Name().Kind != shimast.KindIdentifier {
		return 0, nil
	}
	ctxName := shimast.NodeText(first.Name())
	if ctxName == "" {
		return 0, nil
	}

	valid := true
	capacityKnown := true
	capacity := uint32(2) // rows 0 (tags) and 1 (terminal result)
	caps := uint32(0)
	staticMessageRows := uint32(0)
	dynamicMessageRows := uint32(0)
	staticCalls := make([]*shimast.CallExpression, 0)
	var visit func(*shimast.Node, bool)
	visit = func(node *shimast.Node, root bool) {
		if node == nil || !valid || elidedStatements[node] {
			return
		}
		if !root && isNestedFunction(node) {
			valid = false
			return
		}
		if isLoop(node) {
			capacityKnown = false
		}
		if node.Kind == shimast.KindIdentifier && shimast.NodeText(node) == ctxName {
			parent := node.Parent
			if parent == nil || parent.Kind != shimast.KindPropertyAccessExpression {
				valid = false
				return
			}
			pa := parent.AsPropertyAccessExpression()
			if pa.Expression != node || pa.Name() == nil {
				valid = false
				return
			}
			name := shimast.NodeText(pa.Name())
			capability, recognized := contextCapability[name]
			if !recognized || !isClosedWorldCapabilityUse(parent, name) {
				valid = false
				return
			}
			caps |= capability
			if name == "ff" {
				dynamicMessageRows++
				capacity, capacityKnown = bumpOpCapacity(capacity, capacityKnown)
			}
		}
		if node.Kind == shimast.KindCallExpression {
			call := node.AsCallExpression()
			if call.Expression.Kind == shimast.KindPropertyAccessExpression {
				method := call.Expression.AsPropertyAccessExpression()
				if logMethods[shimast.NodeText(method.Name())] && method.Expression.Kind == shimast.KindPropertyAccessExpression {
					logAccess := method.Expression.AsPropertyAccessExpression()
					if shimast.NodeText(logAccess.Name()) == "log" && logAccess.Expression.Kind == shimast.KindIdentifier && shimast.NodeText(logAccess.Expression) == ctxName {
						if staticLogIDs[call] != 0 {
							staticMessageRows++
							staticCalls = append(staticCalls, call)
						} else {
							dynamicMessageRows++
						}
						capacity, capacityKnown = bumpOpCapacity(capacity, capacityKnown)
					}
				}
			}
		}
		node.ForEachChild(func(child *shimast.Node) bool {
			visit(child, false)
			return !valid
		})
	}
	visit(body, true)
	if !valid {
		return 0, nil
	}
	if !capacityKnown {
		capacity = 0
	}
	messageHint := runtimeHintMessageStatic
	if dynamicMessageRows != 0 {
		messageHint = runtimeHintMessageDynamic
		if staticMessageRows != 0 {
			messageHint = runtimeHintMessageMixed
		}
	}
	physicalHint := uint32(0)
	if capacityKnown {
		physicalHint = selectMessagePhysicalLayout(capacity, staticMessageRows, dynamicMessageRows, vocabularySize)
	}
	physicalLayout := callMessagePhysicalLayoutFromHint(physicalHint)
	var localMessageDictionary []globalVocabularyID
	var localIDsByGlobalID map[globalVocabularyID]uint16
	for _, call := range staticCalls {
		physicalLogCalls[call] = physicalLayout
		if physicalLayout != callMessagePhysicalCurrent {
			continue
		}
		if localIDsByGlobalID == nil {
			localMessageDictionary = make([]globalVocabularyID, 0, len(staticCalls))
			localIDsByGlobalID = make(map[globalVocabularyID]uint16, len(staticCalls))
		}
		globalID := staticLogIDs[call]
		localID := localIDsByGlobalID[globalID]
		if localID == 0 {
			localMessageDictionary = append(localMessageDictionary, globalID)
			localID = uint16(len(localMessageDictionary))
			localIDsByGlobalID[globalID] = localID
		}
		currentLogLocalIDs[call] = localID
	}
	return runtimeHintAnalyzed | messageHint | physicalHint | caps | capacity, localMessageDictionary
}

type eagerColumnSet map[string]struct{}

type eagerColumnFlow struct {
	fields         eagerColumnSet
	terminalFields eagerColumnSet
	fallsThrough   bool
	hasTerminal    bool
}

type eagerColumnAnalyzer struct {
	transformer *fileTransformer
	ctxName     string
	valid       bool
}

func cloneEagerColumns(columns eagerColumnSet) eagerColumnSet {
	cloned := make(eagerColumnSet, len(columns))
	for name := range columns {
		cloned[name] = struct{}{}
	}
	return cloned
}

func addEagerColumns(dst, src eagerColumnSet) {
	for name := range src {
		dst[name] = struct{}{}
	}
}

func intersectEagerColumns(left, right eagerColumnSet) eagerColumnSet {
	if len(left) > len(right) {
		left, right = right, left
	}
	intersection := make(eagerColumnSet, len(left))
	for name := range left {
		if _, present := right[name]; present {
			intersection[name] = struct{}{}
		}
	}
	return intersection
}

func mergeEagerTerminals(dst *eagerColumnFlow, src eagerColumnFlow) {
	if !src.hasTerminal {
		return
	}
	if !dst.hasTerminal {
		dst.terminalFields = cloneEagerColumns(src.terminalFields)
		dst.hasTerminal = true
		return
	}
	dst.terminalFields = intersectEagerColumns(dst.terminalFields, src.terminalFields)
}

func (a *eagerColumnAnalyzer) validateSyntax(node *shimast.Node, root bool) {
	if node == nil || !a.valid || a.transformer.elidedStatements[node] {
		return
	}
	if !root && isNestedFunction(node) {
		a.valid = false
		return
	}
	switch node.Kind {
	case shimast.KindForStatement, shimast.KindForInStatement, shimast.KindForOfStatement,
		shimast.KindWhileStatement, shimast.KindDoStatement, shimast.KindSwitchStatement,
		shimast.KindTryStatement, shimast.KindLabeledStatement, shimast.KindWithStatement:
		a.valid = false
		return
	}
	node.ForEachChild(func(child *shimast.Node) bool {
		a.validateSyntax(child, false)
		return !a.valid
	})
}

func isNamedContextAccess(node *shimast.Node, ctxName, name string) bool {
	if node == nil || node.Kind != shimast.KindPropertyAccessExpression {
		return false
	}
	access := node.AsPropertyAccessExpression()
	return shimast.NodeText(access.Name()) == name && access.Expression.Kind == shimast.KindIdentifier && shimast.NodeText(access.Expression) == ctxName
}

func contextWriterRoot(call *shimast.CallExpression, ctxName string) string {
	current := call
	for {
		if current.Expression.Kind != shimast.KindPropertyAccessExpression {
			return ""
		}
		access := current.Expression.AsPropertyAccessExpression()
		next := access.Expression
		if next.Kind == shimast.KindCallExpression {
			current = next.AsCallExpression()
			continue
		}
		if next.Kind == shimast.KindIdentifier && shimast.NodeText(next) == ctxName {
			switch shimast.NodeText(access.Name()) {
			case "ok", "err", "blocked":
				return "result"
			}
			return ""
		}
		if isNamedContextAccess(next, ctxName, "tag") {
			return "tag"
		}
		if isNamedContextAccess(next, ctxName, "log") {
			return "log"
		}
		return ""
	}
}

func (a *eagerColumnAnalyzer) provenCallWrites(call *shimast.CallExpression) (eagerColumnSet, bool) {
	root := contextWriterRoot(call, a.ctxName)
	if root == "" {
		return nil, false
	}
	var writes []tagWrite
	var schema map[string]schemaField
	proved := false
	switch root {
	case "tag":
		ctxExpr, recovered, recoveredSchema, ok := a.transformer.findTagChain(call)
		if ok && ctxExpr.Kind == shimast.KindIdentifier && shimast.NodeText(ctxExpr) == a.ctxName {
			writes, schema, proved = recovered, recoveredSchema, true
		}
	case "log":
		if recovered, ok := a.transformer.findLogInline(call); ok && isNamedContextAccess(recovered.logExpr, a.ctxName, "log") {
			writes, schema, proved = recovered.writes, recovered.schema, true
		}
	case "result":
		if recovered, ok := a.transformer.findResultInline(call); ok && recovered.okCall != nil && recovered.okCall.Kind == shimast.KindCallExpression {
			rootCall := recovered.okCall.AsCallExpression()
			if rootCall.Expression.Kind == shimast.KindPropertyAccessExpression {
				rootAccess := rootCall.Expression.AsPropertyAccessExpression()
				if rootAccess.Expression.Kind == shimast.KindIdentifier && shimast.NodeText(rootAccess.Expression) == a.ctxName {
					writes, schema, proved = recovered.writes, recovered.schema, true
				}
			}
		}
		if !proved && call.Expression.Kind == shimast.KindPropertyAccessExpression {
			access := call.Expression.AsPropertyAccessExpression()
			if access.Expression.Kind == shimast.KindIdentifier && shimast.NodeText(access.Expression) == a.ctxName && resultRoots[shimast.NodeText(access.Name())] {
				return eagerColumnSet{}, true
			}
		}
	}
	if !proved {
		a.valid = false
		return nil, true
	}
	columns := make(eagerColumnSet, len(writes))
	for _, write := range writes {
		if root == "result" && (write.field == "line" || write.field == "message") {
			continue
		}
		if _, known := schema[write.field]; !known {
			a.valid = false
			return nil, true
		}
		columns[write.field] = struct{}{}
	}
	return columns, true
}

func (a *eagerColumnAnalyzer) expressionWrites(node *shimast.Node) eagerColumnSet {
	columns := eagerColumnSet{}
	if node == nil || !a.valid {
		return columns
	}
	switch node.Kind {
	case shimast.KindParenthesizedExpression:
		return a.expressionWrites(node.AsParenthesizedExpression().Expression)
	case shimast.KindConditionalExpression:
		expression := node.AsConditionalExpression()
		base := a.expressionWrites(expression.Condition)
		whenTrue := cloneEagerColumns(base)
		addEagerColumns(whenTrue, a.expressionWrites(expression.WhenTrue))
		whenFalse := cloneEagerColumns(base)
		addEagerColumns(whenFalse, a.expressionWrites(expression.WhenFalse))
		return intersectEagerColumns(whenTrue, whenFalse)
	case shimast.KindBinaryExpression:
		expression := node.AsBinaryExpression()
		left := a.expressionWrites(expression.Left)
		operator := expression.OperatorToken.Kind
		if operator == shimast.KindAmpersandAmpersandToken || operator == shimast.KindBarBarToken || operator == shimast.KindQuestionQuestionToken {
			a.expressionWrites(expression.Right)
			return left
		}
		addEagerColumns(left, a.expressionWrites(expression.Right))
		return left
	case shimast.KindCallExpression:
		call := node.AsCallExpression()
		if recovered, handled := a.provenCallWrites(call); handled {
			addEagerColumns(columns, recovered)
			for _, argument := range call.Arguments.Nodes {
				addEagerColumns(columns, a.expressionWrites(argument))
			}
			return columns
		}
	}
	node.ForEachChild(func(child *shimast.Node) bool {
		addEagerColumns(columns, a.expressionWrites(child))
		return !a.valid
	})
	return columns
}

func (a *eagerColumnAnalyzer) statements(nodes []*shimast.Node, incoming eagerColumnSet) eagerColumnFlow {
	flow := eagerColumnFlow{fields: cloneEagerColumns(incoming), fallsThrough: true}
	for _, statement := range nodes {
		if !flow.fallsThrough || !a.valid {
			break
		}
		next := a.statement(statement, flow.fields)
		mergeEagerTerminals(&flow, next)
		flow.fields = next.fields
		flow.fallsThrough = next.fallsThrough
	}
	return flow
}

func (a *eagerColumnAnalyzer) statement(node *shimast.Node, incoming eagerColumnSet) eagerColumnFlow {
	flow := eagerColumnFlow{fields: cloneEagerColumns(incoming), fallsThrough: true}
	if node == nil || !a.valid || a.transformer.elidedStatements[node] {
		return flow
	}
	switch node.Kind {
	case shimast.KindBlock:
		return a.statements(node.AsBlock().Statements.Nodes, incoming)
	case shimast.KindExpressionStatement:
		addEagerColumns(flow.fields, a.expressionWrites(node.AsExpressionStatement().Expression))
	case shimast.KindReturnStatement:
		addEagerColumns(flow.fields, a.expressionWrites(node.AsReturnStatement().Expression))
		flow.terminalFields, flow.hasTerminal, flow.fallsThrough = cloneEagerColumns(flow.fields), true, false
	case shimast.KindThrowStatement:
		addEagerColumns(flow.fields, a.expressionWrites(node.AsThrowStatement().Expression))
		flow.terminalFields, flow.hasTerminal, flow.fallsThrough = cloneEagerColumns(flow.fields), true, false
	case shimast.KindIfStatement:
		statement := node.AsIfStatement()
		base := cloneEagerColumns(incoming)
		addEagerColumns(base, a.expressionWrites(statement.Expression))
		whenTrue := a.statement(statement.ThenStatement, base)
		whenFalse := eagerColumnFlow{fields: cloneEagerColumns(base), fallsThrough: true}
		if statement.ElseStatement != nil {
			whenFalse = a.statement(statement.ElseStatement, base)
		}
		flow = eagerColumnFlow{}
		mergeEagerTerminals(&flow, whenTrue)
		mergeEagerTerminals(&flow, whenFalse)
		switch {
		case whenTrue.fallsThrough && whenFalse.fallsThrough:
			flow.fields = intersectEagerColumns(whenTrue.fields, whenFalse.fields)
			flow.fallsThrough = true
		case whenTrue.fallsThrough:
			flow.fields, flow.fallsThrough = cloneEagerColumns(whenTrue.fields), true
		case whenFalse.fallsThrough:
			flow.fields, flow.fallsThrough = cloneEagerColumns(whenFalse.fields), true
		}
	default:
		addEagerColumns(flow.fields, a.expressionWrites(node))
	}
	return flow
}

func (t *fileTransformer) analyzeEagerColumns(fn *shimast.Node) []string {
	params, body, _, ok := functionParts(fn)
	if !ok || params == nil || len(params.Nodes) == 0 || body == nil {
		return nil
	}
	parameter := params.Nodes[0]
	if parameter.Kind != shimast.KindParameter || parameter.Name() == nil || parameter.Name().Kind != shimast.KindIdentifier {
		return nil
	}
	analyzer := eagerColumnAnalyzer{transformer: t, ctxName: shimast.NodeText(parameter.Name()), valid: true}
	analyzer.validateSyntax(body, true)
	if !analyzer.valid {
		return nil
	}
	var outcomes eagerColumnSet
	if body.Kind == shimast.KindBlock {
		flow := analyzer.statements(body.AsBlock().Statements.Nodes, eagerColumnSet{})
		if !analyzer.valid {
			return nil
		}
		if flow.hasTerminal {
			outcomes = cloneEagerColumns(flow.terminalFields)
		}
		if flow.fallsThrough {
			if outcomes == nil {
				outcomes = cloneEagerColumns(flow.fields)
			} else {
				outcomes = intersectEagerColumns(outcomes, flow.fields)
			}
		}
	} else {
		outcomes = analyzer.expressionWrites(body)
	}
	if !analyzer.valid || len(outcomes) == 0 {
		return nil
	}
	columns := make([]string, 0, len(outcomes))
	for name := range outcomes {
		columns = append(columns, name)
	}
	sort.Strings(columns)
	return columns
}

func literalLogMessage(node *shimast.Node) (string, bool) {
	if node == nil {
		return "", false
	}
	switch node.Kind {
	case shimast.KindStringLiteral, shimast.KindNoSubstitutionTemplateLiteral:
		return shimast.NodeText(node), true
	default:
		return "", false
	}
}

// tagCapabilityFullyInlined proves that every direct access to the operation's
// context tag writer is the root of a checker-approved statement chain visited
// by collectTagInlines. Any mismatch retains the runtime capability.
func (t *fileTransformer) tagCapabilityFullyInlined(fn *shimast.Node) bool {
	if t.checker == nil {
		return false
	}
	params, body, _, ok := functionParts(fn)
	if !ok || params == nil || len(params.Nodes) == 0 || body == nil {
		return false
	}
	first := params.Nodes[0]
	if first.Kind != shimast.KindParameter || first.Name() == nil || first.Name().Kind != shimast.KindIdentifier {
		return false
	}
	ctxName := shimast.NodeText(first.Name())
	if ctxName == "" {
		return false
	}

	inlineableRoots := map[*shimast.Node]struct{}{}
	forEachStatementCall(body, t.elidedStatements, func(_ *shimast.NodeList, _ int, call *shimast.CallExpression, isReturn bool) {
		if isReturn {
			return
		}
		ctxExpr, _, _, found := t.findTagChain(call)
		if found && ctxExpr.Kind == shimast.KindIdentifier && shimast.NodeText(ctxExpr) == ctxName {
			inlineableRoots[ctxExpr] = struct{}{}
		}
	})

	valid := true
	foundTag := false
	var visit func(node *shimast.Node)
	visit = func(node *shimast.Node) {
		if node == nil || !valid || t.elidedStatements[node] {
			return
		}
		if node.Kind == shimast.KindIdentifier && shimast.NodeText(node) == ctxName {
			access := node.Parent
			if access != nil && access.Kind == shimast.KindPropertyAccessExpression {
				property := access.AsPropertyAccessExpression()
				if property.Expression == node && shimast.NodeText(property.Name()) == "tag" {
					foundTag = true
					if _, inlineable := inlineableRoots[node]; !inlineable {
						valid = false
						return
					}
				}
			}
		}
		node.ForEachChild(func(child *shimast.Node) bool {
			visit(child)
			return !valid
		})
	}
	visit(body)
	if !valid || !foundTag {
		return false
	}
	if t.directTagStates == nil {
		t.directTagStates = map[*shimast.Node]bool{}
	}
	for root := range inlineableRoots {
		t.directTagStates[root] = true
	}
	return true
}

var systemSpanBufferFields = []namedSchemaField{
	{name: "message", field: schemaField{kind: fieldDirect, storage: storageArray, eager: true}},
	{name: "line", field: schemaField{kind: fieldDirect, storage: storageNumber}},
	{name: "error_code", field: schemaField{kind: fieldDirect, storage: storageArray}},
	{name: "retry_attempt", field: schemaField{kind: fieldDirect, storage: storageNumber}},
	{name: "retry_delay_ms", field: schemaField{kind: fieldDirect, storage: storageNumber}},
	{name: "exception_stack", field: schemaField{kind: fieldDirect, storage: storageArray}},
	{name: "ff_value", field: schemaField{kind: fieldDirect, storage: storageArray}},
	{name: "uint64_value", field: schemaField{kind: fieldDirect, storage: storageBigUint64}},
}

func (t *fileTransformer) spanBufferFields(fn *shimast.Node) []namedSchemaField {
	if t.checker == nil {
		return nil
	}
	params, _, _, ok := functionParts(fn)
	if !ok || params == nil || len(params.Nodes) == 0 {
		return nil
	}
	contextType := t.checker.GetTypeAtLocation(params.Nodes[0])
	if contextType == nil {
		return nil
	}
	tagType := shimchecker.Checker_getTypeOfPropertyOfType(t.checker, contextType, "tag")
	if tagType == nil {
		return nil
	}
	userFields, complete := extractOrderedSchema(t.checker, tagType)
	if !complete {
		return nil
	}
	fields := make([]namedSchemaField, 0, len(systemSpanBufferFields)+len(userFields))
	fields = append(fields, systemSpanBufferFields...)
	for _, userField := range userFields {
		isSystem := false
		for _, systemField := range systemSpanBufferFields {
			if userField.name == systemField.name {
				isSystem = true
				break
			}
		}
		if !isSystem {
			fields = append(fields, userField)
		}
	}
	return fields
}

// analyzeOpCompileMetadata derives runtime execution hints and conservative
// definitely-written user columns. Static log vocabulary remains whole-program
// metadata collected independently of Op nesting.
func (t *fileTransformer) analyzeOpCompileMetadata(fn *shimast.Node) opCompileAnalysis {
	if t.physicalLogCalls == nil {
		t.physicalLogCalls = map[*shimast.CallExpression]callMessagePhysicalLayout{}
	}
	if t.currentLogLocalIDs == nil {
		t.currentLogLocalIDs = map[*shimast.CallExpression]uint16{}
	}
	runtimeHint, localMessageDictionary := analyzeOpFunction(
		fn, t.staticLogIDs, t.vocabularySize, t.physicalLogCalls, t.currentLogLocalIDs, t.elidedStatements,
	)
	analysis := opCompileAnalysis{runtimeHint: runtimeHint, localMessageDictionary: localMessageDictionary}
	if runtimeHint&runtimeHintAnalyzed != 0 {
		analysis.eagerColumns = t.analyzeEagerColumns(fn)
		analysis.spanBufferFields = t.spanBufferFields(fn)
		if runtimeHint&runtimeHintTag != 0 && t.tagCapabilityFullyInlined(fn) {
			analysis.runtimeHint &^= runtimeHintTag
		}
	}
	return analysis
}

func isClosedWorldCapabilityUse(access *shimast.Node, name string) bool {
	parent := access.Parent
	switch name {
	case "log", "tag":
		if parent == nil || parent.Kind != shimast.KindPropertyAccessExpression || parent.AsPropertyAccessExpression().Expression != access {
			return false
		}
		if name == "log" && !logMethods[shimast.NodeText(parent.AsPropertyAccessExpression().Name())] {
			return false
		}
		grandparent := parent.Parent
		return grandparent != nil && grandparent.Kind == shimast.KindCallExpression && grandparent.AsCallExpression().Expression == parent
	case "ff":
		if parent != nil && parent.Kind == shimast.KindCallExpression && parent.AsCallExpression().Expression == access {
			return true
		}
		if parent == nil || parent.Kind != shimast.KindPropertyAccessExpression || parent.AsPropertyAccessExpression().Expression != access {
			return false
		}
		grandparent := parent.Parent
		return grandparent != nil && grandparent.Kind == shimast.KindCallExpression && grandparent.AsCallExpression().Expression == parent
	case "span", "spanSync", "ok", "err", "blocked", "setScope":
		return parent != nil && parent.Kind == shimast.KindCallExpression && parent.AsCallExpression().Expression == access
	case "deps", "scope":
		return parent != nil && parent.Kind == shimast.KindPropertyAccessExpression && parent.AsPropertyAccessExpression().Expression == access
	case "spanName":
		// A read of the readonly row-0 name getter; it needs no capability bit.
		return true
	default:
		return false
	}
}

func literalPropertyName(node *shimast.Node) (string, bool) {
	if node == nil {
		return "", false
	}
	switch node.Kind {
	case shimast.KindIdentifier, shimast.KindStringLiteral, shimast.KindNumericLiteral:
		return shimast.NodeText(node), true
	default:
		return "", false
	}
}

func collectDefineOpsHints(t *fileTransformer, object *shimast.ObjectLiteralExpression) map[string]opCompileAnalysis {
	hints := map[string]opCompileAnalysis{}
	for _, prop := range object.Properties.Nodes {
		if prop.Name() == nil {
			continue
		}
		key, named := literalPropertyName(prop.Name())
		if !named {
			continue
		}
		switch prop.Kind {
		case shimast.KindPropertyAssignment:
			initializer := prop.AsPropertyAssignment().Initializer
			if _, _, _, ok := functionParts(initializer); ok {
				hints[key] = t.analyzeOpCompileMetadata(initializer)
			}
		case shimast.KindMethodDeclaration:
			hints[key] = t.analyzeOpCompileMetadata(prop)
		}
	}
	return hints
}

func isLmaoDeclarationNode(declaration *shimast.Node) bool {
	if declaration == nil {
		return false
	}
	if source := shimast.GetSourceFileOfNode(declaration); source != nil {
		fileName := strings.ReplaceAll(string(source.FileName()), "\\", "/")
		if strings.HasPrefix(fileName, "packages/2-storage/lmao/") || strings.Contains(fileName, "/packages/2-storage/lmao/") || strings.HasPrefix(fileName, "packages/lmao/") || strings.Contains(fileName, "/packages/lmao/") || strings.Contains(fileName, "/node_modules/@smoothbricks/lmao/") {
			return true
		}
	}
	for current := declaration; current != nil; current = current.Parent {
		if current.Kind == shimast.KindModuleDeclaration && current.Name() != nil && shimast.NodeText(current.Name()) == "@smoothbricks/lmao" {
			return true
		}
	}
	return false
}

func isNamedType(chk *shimchecker.Checker, node *shimast.Node, name string) bool {
	typ := chk.GetTypeAtLocation(node)
	if typ == nil {
		return false
	}
	return isTypeNamedSingle(typ, name)
}

func isTypeNamedSingle(t *shimchecker.Type, name string) bool {
	if t == nil {
		return false
	}
	if sym := shimchecker.Type_getTypeNameSymbol(t); sym != nil && shimast.SymbolNameOf(sym) == name {
		return true
	}
	if sym := t.Symbol(); sym != nil && shimast.SymbolNameOf(sym) == name {
		return true
	}
	if t.IsIntersection() {
		for _, member := range t.Types() {
			if isTypeNamedSingle(member, name) {
				return true
			}
		}
	}
	return false
}

// classifyTypeAgainstNames reports whether t (or a control-flow narrowing of t)
// can match any name in names: symbolTrue if t itself matches (non-union),
// symbolDynamic if t is any/unknown/type-parameter or a union containing a
// matching/dynamic constituent, and symbolFalse if no narrowing of t can match.
func classifyTypeAgainstNames(chk *shimchecker.Checker, t *shimchecker.Type, names []string) symbolTriState {
	if t == nil {
		return symbolDynamic
	}
	flags := t.Flags()
	if (flags & (shimchecker.TypeFlagsAny | shimchecker.TypeFlagsUnknown | shimchecker.TypeFlagsTypeParameter)) != 0 {
		return symbolDynamic
	}
	if t.IsUnion() {
		for _, member := range t.Types() {
			st := classifyTypeAgainstNames(chk, member, names)
			if st == symbolTrue || st == symbolDynamic {
				return symbolDynamic
			}
		}
		return symbolFalse
	}
	if isTypeNamedAmong(chk, t, names) {
		return symbolTrue
	}
	return symbolFalse
}

func (t *fileTransformer) isLmaoContextTypeCached(typ *shimchecker.Type) bool {
	if typ == nil {
		return false
	}
	if t.typeCache != nil {
		if hit, ok := t.typeCache.lmaoContextTypes[typ]; ok {
			return hit
		}
		v := isLmaoContextType(t.checker, typ)
		t.typeCache.lmaoContextTypes[typ] = v
		return v
	}
	return isLmaoContextType(t.checker, typ)
}

func (t *fileTransformer) isSpanLoggerTypeCached(typ *shimchecker.Type) bool {
	if typ == nil {
		return false
	}
	if t.typeCache != nil {
		if hit, ok := t.typeCache.spanLoggerTypes[typ]; ok {
			return hit
		}
		v := isSpanLoggerType(t.checker, typ)
		t.typeCache.spanLoggerTypes[typ] = v
		return v
	}
	if hit, ok := t.spanLoggerTypes[typ]; ok {
		return hit
	}
	v := isSpanLoggerType(t.checker, typ)
	if t.spanLoggerTypes == nil {
		t.spanLoggerTypes = make(map[*shimchecker.Type]bool, 4)
	}
	t.spanLoggerTypes[typ] = v
	return v
}

func (t *fileTransformer) exprIsLmaoContext(expr *shimast.Node) bool {
	if expr == nil || t.checker == nil {
		return false
	}
	if t.typeCache != nil && expr.Kind == shimast.KindIdentifier {
		if sym := t.checker.GetSymbolAtLocation(expr); sym != nil {
			st := t.typeCache.recvIsLmaoContext[sym]
			if st == symbolUnknown {
				symType := shimchecker.Checker_getTypeOfSymbol(t.checker, sym)
				st = classifyTypeAgainstNames(t.checker, symType, lmaoContextTypeNames)
				t.typeCache.recvIsLmaoContext[sym] = st
			}
			if st == symbolFalse {
				return false
			}
			if st == symbolTrue {
				return true
			}
		}
	}
	return t.isLmaoContextTypeCached(t.checker.GetTypeAtLocation(expr))
}

func (t *fileTransformer) exprIsSpanLogger(expr *shimast.Node) bool {
	if expr == nil || t.checker == nil {
		return false
	}
	if t.typeCache != nil {
		switch expr.Kind {
		case shimast.KindIdentifier:
			if sym := t.checker.GetSymbolAtLocation(expr); sym != nil {
				st := t.typeCache.recvIsSpanLogger[sym]
				if st == symbolUnknown {
					symType := shimchecker.Checker_getTypeOfSymbol(t.checker, sym)
					st = classifyTypeAgainstNames(t.checker, symType, spanLoggerTypeNames)
					t.typeCache.recvIsSpanLogger[sym] = st
				}
				if st == symbolFalse {
					return false
				}
				if st == symbolTrue {
					return true
				}
			}
		case shimast.KindPropertyAccessExpression:
			pa := expr.AsPropertyAccessExpression()
			if pa != nil && pa.Name() != nil {
				if shimast.NodeText(pa.Name()) == "log" && pa.Expression != nil && pa.Expression.Kind == shimast.KindIdentifier {
					if sym := t.checker.GetSymbolAtLocation(pa.Expression); sym != nil {
						st := t.typeCache.recvIsLmaoContext[sym]
						if st == symbolUnknown {
							symType := shimchecker.Checker_getTypeOfSymbol(t.checker, sym)
							st = classifyTypeAgainstNames(t.checker, symType, lmaoContextTypeNames)
							t.typeCache.recvIsLmaoContext[sym] = st
						}
						if st == symbolTrue {
							return true
						}
					}
				}
				if propSym := t.checker.GetSymbolAtLocation(pa.Name()); propSym != nil {
					st := t.typeCache.recvIsSpanLogger[propSym]
					if st == symbolUnknown {
						symType := shimchecker.Checker_getTypeOfSymbol(t.checker, propSym)
						st = classifyTypeAgainstNames(t.checker, symType, spanLoggerTypeNames)
						t.typeCache.recvIsSpanLogger[propSym] = st
					}
					if st == symbolFalse {
						return false
					}
					if st == symbolTrue {
						return true
					}
				}
			}
		}
	}
	return t.isSpanLoggerTypeCached(t.checker.GetTypeAtLocation(expr))
}

func isNamedLmaoType(chk *shimchecker.Checker, node *shimast.Node, name string) bool {
	typ := chk.GetTypeAtLocation(node)
	if typ == nil {
		return false
	}
	sym := shimchecker.Type_getTypeNameSymbol(typ)
	if sym == nil || shimast.SymbolNameOf(sym) != name {
		return false
	}
	for _, declaration := range shimast.SymbolDeclarationsOf(sym) {
		if isLmaoDeclarationNode(declaration) {
			return true
		}
	}
	return false
}
func hasLmaoCallProvenance(chk *shimchecker.Checker, call *shimast.CallExpression) bool {
	signature := chk.GetResolvedSignature(call.AsNode())
	return signature != nil && isLmaoDeclarationNode(signature.Declaration())
}

func (t *fileTransformer) collectOptimizations(root *shimast.Node, emitHints bool) []hintRewrite {
	if t.checker == nil {
		return nil
	}
	if emitHints && t.file != nil && !strings.Contains(t.file.Text(), "defineOp") {
		return nil
	}
	var hints []hintRewrite
	seenDefineModule := false
	var visit func(*shimast.Node)
	visit = func(node *shimast.Node) {
		if node == nil || t.elidedStatements[node] {
			return
		}
		if node.Kind == shimast.KindCallExpression {
			call := node.AsCallExpression()
			isLogReceiver := false
			if !emitHints {
				isLogReceiver = t.collectLogVocabulary(call)
			}
			recv, name := calleeNames(call)
			switch name {
			case "defineModule":
				if emitHints {
					break
				}
				if len(call.Arguments.Nodes) > 0 && call.Arguments.Nodes[0].Kind == shimast.KindObjectLiteralExpression {
					if seenDefineModule && t.vocabulary != nil {
						t.vocabulary.addDiagnostic(
							"LMAO_MULTIPLE_DEFINE_MODULE",
							string(t.file.FileName()),
							call.AsNode().Pos(),
							"file contains multiple defineModule() declarations",
						)
					}
					seenDefineModule = true
				}
			case "defineOp":
				if emitHints && len(call.Arguments.Nodes) >= 2 && len(call.Arguments.Nodes) < 4 && hasLmaoCallProvenance(t.checker, call) && isNamedType(t.checker, call.AsNode(), "Op") {
					hints = append(hints, hintRewrite{
						call:   call,
						single: t.analyzeOpCompileMetadata(call.Arguments.Nodes[1]),
					})
				}
			case "defineOps":
				if emitHints && len(call.Arguments.Nodes) == 1 && call.Arguments.Nodes[0].Kind == shimast.KindObjectLiteralExpression && hasLmaoCallProvenance(t.checker, call) && isNamedType(t.checker, call.AsNode(), "OpGroup") {
					group := collectDefineOpsHints(t, call.Arguments.Nodes[0].AsObjectLiteralExpression())
					if len(group) > 0 {
						hints = append(hints, hintRewrite{
							call:    call,
							hints:   group,
							isGroup: true,
						})
					}
				}
			case "blocked":
				// Prove the receiver here, while the tree is untouched: the emit
				// walk's line injection cannot query the checker.
				if emitHints {
					break
				}
				if recv != nil && t.exprIsLmaoContext(recv) {
					t.blockedReceivers[recv] = true
				}
			case "ok", "err":
				if emitHints {
					break
				}
				if recv != nil && t.exprIsLmaoContext(recv) {
					t.resultReceivers[recv] = true
				}
			case "info", "debug", "warn", "error", "trace":
				if emitHints {
					break
				}
				if recv != nil {
					if isLogReceiver || (t.vocabulary == nil && t.exprIsSpanLogger(recv)) {
						t.logReceivers[recv] = true
					}
				}
			case "span":
				if emitHints {
					break
				}
				if recv != nil && len(call.Arguments.Nodes) >= 2 && len(call.Arguments.Nodes) <= 10 &&
					(recv.Kind == shimast.KindIdentifier || recv.Kind == shimast.KindThisKeyword) {
					opOrFn := call.Arguments.Nodes[1]
					plainFunction := opOrFn.Kind == shimast.KindArrowFunction || opOrFn.Kind == shimast.KindFunctionExpression
					provenContext := t.exprIsLmaoContext(recv)
					if provenContext {
						provenOp := opOrFn.Kind == shimast.KindIdentifier && isNamedLmaoType(t.checker, opOrFn, "Op")
						if provenOp {
							t.opSpans[call] = true
						}
						if plainFunction {
							t.fnSpans[call] = true
						}
						if (plainFunction || provenOp) && t.vocabulary != nil {
							if text, literal := literalVocabularyValue(call.Arguments.Nodes[0]); literal {
								t.vocabulary.add(vocabularySpanName, text, call, string(t.file.FileName()))
							}
						}
					}
				}
			}
		}
		node.ForEachChild(func(child *shimast.Node) bool {
			visit(child)
			return false
		})
	}
	visit(root)
	return hints
}

func isOpType(chk *shimchecker.Checker, typ *shimchecker.Type) bool {
	name := chk.TypeToString(typ)
	if strings.HasPrefix(name, "Op<") {
		return true
	}
	sym := shimchecker.Type_getTypeNameSymbol(typ)
	return sym != nil && shimast.SymbolNameOf(sym) == "Op"
}

func (t *fileTransformer) spanContextApproved(node *shimast.Node) bool {
	parent := node.Parent
	if parent == nil {
		return false
	}
	if parent.Kind == shimast.KindAwaitExpression && parent.AsAwaitExpression().Expression == node {
		return true
	}
	if parent.Kind == shimast.KindReturnStatement && parent.AsReturnStatement().Expression == node {
		for current := parent.Parent; current != nil; current = current.Parent {
			if isNestedFunction(current) {
				return current.ModifierFlags()&shimast.ModifierFlagsAsync != 0
			}
		}
		return false
	}
	if parent.Kind == shimast.KindArrowFunction {
		fn := parent.AsArrowFunction()
		return fn.Body == node && parent.ModifierFlags()&shimast.ModifierFlagsAsync != 0
	}
	return false
}

func baseCompileMetadataProperties(f *shimast.NodeFactory, analysis opCompileAnalysis) []*shimast.Node {
	properties := []*shimast.Node{
		f.NewPropertyAssignment(nil, ident(f, "runtimeHint"), nil, nil, num(f, int(analysis.runtimeHint))),
	}
	if len(analysis.eagerColumns) > 0 {
		elements := make([]*shimast.Node, len(analysis.eagerColumns))
		for index, name := range analysis.eagerColumns {
			elements[index] = str(f, name)
		}
		properties = append(properties, f.NewPropertyAssignment(nil, ident(f, "eagerColumns"), nil, nil,
			f.NewArrayLiteralExpression(f.NewNodeList(elements), false)))
	}
	return properties
}

func (t *fileTransformer) compileMetadataNode(f *shimast.NodeFactory, state *emitRunState, analysis opCompileAnalysis) *shimast.Node {
	properties := baseCompileMetadataProperties(f, analysis)
	if artifact := newSpanBufferAotArtifact(analysis); artifact != nil {
		properties = append(properties, f.NewPropertyAssignment(
			nil,
			ident(f, "materializeSpanBufferClass"),
			nil,
			nil,
			artifact.materializerFunction(f),
		))
		if state != nil {
			state.spanBufferAotUsed = true
		}
	}
	if len(analysis.localMessageDictionary) > 0 {
		elements := make([]*shimast.Node, len(analysis.localMessageDictionary))
		for index, globalID := range analysis.localMessageDictionary {
			elements[index] = t.staticVocabularyOperand(f, state, globalID)
		}
		frozenDictionary := callExpr(f, propAccess(f, ident(f, "Object"), "freeze"), []*shimast.Node{
			f.NewArrayLiteralExpression(f.NewNodeList(elements), false),
		})
		properties = append(properties, f.NewPropertyAssignment(
			nil, ident(f, "localMessageDictionary"), nil, nil, frozenDictionary,
		))
	}
	return f.NewObjectLiteralExpression(f.NewNodeList(properties), true)
}

func (t *fileTransformer) buildHintRewrites(f *shimast.NodeFactory, state *emitRunState, rewrites []hintRewrite) map[*shimast.Node][]*shimast.Node {
	if len(rewrites) == 0 {
		return nil
	}
	tails := make(map[*shimast.Node][]*shimast.Node, len(rewrites))
	for _, rewrite := range rewrites {
		var tail []*shimast.Node
		if rewrite.isGroup {
			names := make([]string, 0, len(rewrite.hints))
			for name := range rewrite.hints {
				names = append(names, name)
			}
			sort.Strings(names)
			props := make([]*shimast.Node, 0, len(names))
			for _, name := range names {
				props = append(props, f.NewPropertyAssignment(
					nil,
					str(f, name),
					nil,
					nil,
					t.compileMetadataNode(f, state, rewrite.hints[name]),
				))
			}
			tail = append(tail, f.NewObjectLiteralExpression(f.NewNodeList(props), true))
		} else {
			for n := len(rewrite.call.Arguments.Nodes); n < 3; n++ {
				tail = append(tail, ident(f, "undefined"))
			}
			tail = append(tail, t.compileMetadataNode(f, state, rewrite.single))
		}
		tails[rewrite.call.AsNode()] = tail
	}
	return tails
}
