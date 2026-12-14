package lmao

import (
	"strconv"

	shimast "github.com/microsoft/typescript-go/shim/ast"
)

const vocabularyRegistrationSpecifier = "@smoothbricks/lmao/vocabulary/register/v1"

func catalogEntriesForFile(catalog vocabularyCatalog, keys map[vocabularyKey]struct{}) []vocabularyCatalogEntry {
	if len(keys) == 0 {
		return nil
	}
	entries := make([]vocabularyCatalogEntry, 0, len(keys))
	for _, entry := range catalog.Entries {
		key, err := keyFromCatalogEntry(entry)
		if err != nil {
			panic(err)
		}
		if _, exists := keys[key]; exists {
			entries = append(entries, entry)
		}
	}
	if len(entries) != len(keys) {
		panic("canonical vocabulary catalog omitted a source-file record")
	}
	return entries
}

func vocabularyOrdinals(entries []vocabularyCatalogEntry) map[globalVocabularyID]int {
	ordinals := make(map[globalVocabularyID]int, len(entries))
	for ordinal, entry := range entries {
		ordinals[globalVocabularyID(entry.ID)] = ordinal
	}
	return ordinals
}

func numericArray(f *shimast.NodeFactory, values []uint32) *shimast.Node {
	elements := make([]*shimast.Node, len(values))
	for index, value := range values {
		elements[index] = num(f, int(value))
	}
	return f.NewArrayLiteralExpression(f.NewNodeList(elements), false)
}

func byteArray(f *shimast.NodeFactory, values []byte) *shimast.Node {
	elements := make([]*shimast.Node, len(values))
	for index, value := range values {
		elements[index] = num(f, int(value))
	}
	return f.NewArrayLiteralExpression(f.NewNodeList(elements), false)
}

func offsetArray(f *shimast.NodeFactory, values []int32) *shimast.Node {
	elements := make([]*shimast.Node, len(values))
	for index, value := range values {
		elements[index] = num(f, int(value))
	}
	return f.NewArrayLiteralExpression(f.NewNodeList(elements), false)
}

func typedArray(f *shimast.NodeFactory, constructor string, values *shimast.Node) *shimast.Node {
	return f.NewNewExpression(ident(f, constructor), nil, f.NewNodeList([]*shimast.Node{values}))
}

func vocabularyFragmentNode(f *shimast.NodeFactory, entries []vocabularyCatalogEntry) *shimast.Node {
	fragment, err := fragmentFromEntries(entries)
	if err != nil {
		panic(err)
	}
	properties := []*shimast.Node{
		f.NewPropertyAssignment(nil, ident(f, "schemaVersion"), nil, nil, num(f, vocabularySchemaVersion)),
		f.NewPropertyAssignment(nil, ident(f, "idAlgorithm"), nil, nil, str(f, vocabularyIDAlgorithm)),
		f.NewPropertyAssignment(nil, ident(f, "contentHash"), nil, nil, str(f, vocabularyContentHash(entries))),
		f.NewPropertyAssignment(nil, ident(f, "ids"), nil, nil, typedArray(f, "Uint32Array", numericArray(f, fragment.IDs))),
		f.NewPropertyAssignment(nil, ident(f, "kindTags"), nil, nil, typedArray(f, "Uint8Array", byteArray(f, fragment.KindTags))),
		f.NewPropertyAssignment(nil, ident(f, "utf8"), nil, nil, typedArray(f, "Uint8Array", byteArray(f, fragment.UTF8))),
		f.NewPropertyAssignment(nil, ident(f, "offsets"), nil, nil, typedArray(f, "Int32Array", offsetArray(f, fragment.Offsets))),
	}
	return f.NewObjectLiteralExpression(f.NewNodeList(properties), true)
}

// generatedBindingName picks the first `<base>_<n>` identifier not present in
// sf's parsed identifier table or already allocated in taken. Using a plain
// deterministic identifier keeps emitted output stable across hosts and
// prevents shadowing any user binding in sf.
func generatedBindingName(sf *shimast.SourceFile, base string, taken map[string]bool) string {
	for index := 1; ; index++ {
		candidate := base + "_" + strconv.Itoa(index)
		if taken[candidate] {
			continue
		}
		if sourceFileHasIdentifier(sf, candidate) {
			continue
		}
		taken[candidate] = true
		return candidate
	}
}

func vocabularyRegistrationStatements(f *shimast.NodeFactory, sf *shimast.SourceFile, entries []vocabularyCatalogEntry) (*shimast.Node, []*shimast.Node) {
	if len(entries) == 0 {
		return nil, nil
	}
	taken := map[string]bool{}
	binding := ident(f, generatedBindingName(sf, "$$lmaoVocabulary", taken))
	register := ident(f, generatedBindingName(sf, "$$registerLmaoVocabulary", taken))
	symbol := callExpr(f, propAccess(f, ident(f, "Symbol"), "for"), []*shimast.Node{str(f, vocabularyRegistrationSpecifier)})
	callback := f.NewElementAccessExpression(ident(f, "globalThis"), nil, symbol, shimast.NodeFlagsNone)
	importDeclaration := f.NewImportDeclaration(nil, nil, str(f, vocabularyRegistrationSpecifier), nil)
	registerDeclaration := constDecl(f, register, callback)
	typeofRegister := f.NewTypeOfExpression(register)
	unavailable := f.NewBinaryExpression(nil, typeofRegister, nil, f.NewToken(shimast.KindExclamationEqualsEqualsToken), str(f, "function"))
	throwUnavailable := f.NewThrowStatement(f.NewNewExpression(ident(f, "Error"), nil,
		f.NewNodeList([]*shimast.Node{str(f, "LMAO_VOCABULARY_ABI_UNAVAILABLE")})))
	guard := f.NewIfStatement(unavailable, f.NewBlock(f.NewNodeList([]*shimast.Node{throwUnavailable}), false), nil)
	registration := constDecl(f, binding, callExpr(f, register, []*shimast.Node{vocabularyFragmentNode(f, entries)}))
	return binding, []*shimast.Node{importDeclaration, registerDeclaration, guard, registration}
}

func prependVocabularyRegistration(f *shimast.NodeFactory, sf *shimast.SourceFile, statements []*shimast.Node) *shimast.SourceFile {
	if len(statements) == 0 {
		return sf
	}
	// Preserve directive prologues. ESM imports are evaluated before the module
	// body regardless of their textual position, so the installer still runs
	// before the registration call.
	index := 0
	for index < len(sf.Statements.Nodes) {
		statement := sf.Statements.Nodes[index]
		if statement.Kind == shimast.KindImportDeclaration || statement.Kind == shimast.KindImportEqualsDeclaration {
			index++
			continue
		}
		if statement.Kind == shimast.KindExpressionStatement {
			expression := statement.AsExpressionStatement().Expression
			if expression.Kind == shimast.KindStringLiteral {
				index++
				continue
			}
		}
		break
	}
	combined := make([]*shimast.Node, 0, len(sf.Statements.Nodes)+len(statements))
	combined = append(combined, sf.Statements.Nodes[:index]...)
	combined = append(combined, statements...)
	combined = append(combined, sf.Statements.Nodes[index:]...)
	return f.UpdateSourceFile(sf, f.NewNodeList(combined), sf.EndOfFileToken).AsSourceFile()
}
