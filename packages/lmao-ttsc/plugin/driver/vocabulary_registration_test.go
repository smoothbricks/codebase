package lmao

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	shimast "github.com/microsoft/typescript-go/shim/ast"
	shimprinter "github.com/microsoft/typescript-go/shim/printer"
	"github.com/samchon/ttsc/packages/ttsc/driver"
)

func loadRegistrationTestSource(t *testing.T, source string) *shimast.SourceFile {
	t.Helper()
	root := t.TempDir()
	inputPath := filepath.Join(root, "input.ts")
	if err := os.WriteFile(inputPath, []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(root, "tsconfig.json")
	if err := os.WriteFile(configPath, []byte(`{"compilerOptions":{"target":"esnext","module":"esnext"},"files":["input.ts"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	program, _, err := driver.LoadProgram(root, configPath, driver.LoadProgramOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = program.Close() })
	for _, sourceFile := range program.SourceFiles() {
		if sourceFile != nil && filepath.Clean(string(sourceFile.FileName())) == filepath.Clean(inputPath) {
			return sourceFile
		}
	}
	t.Fatal("registration test input source was not loaded")
	return nil
}

func emitRegistrationTestSource(sourceFile *shimast.SourceFile, emitContext *shimprinter.EmitContext) string {
	printer := shimprinter.NewPrinter(shimprinter.PrinterOptions{}, shimprinter.PrintHandlers{}, emitContext)
	return shimprinter.EmitSourceFile(printer, sourceFile)
}

func decimalBytes(values []byte) string {
	parts := make([]string, len(values))
	for index, value := range values {
		parts[index] = strconv.Itoa(int(value))
	}
	return strings.Join(parts, ", ")
}

func TestVocabularyRegistrationEmitsExactSection6FragmentAndOrdinalOperands(t *testing.T) {
	entries := []vocabularyCatalogEntry{
		{ID: 0x010203, Kind: vocabularyLogTemplate, Text: "A\x00💩", Fields: []vocabularyField{{Name: "user💩", Column: "user_id"}, {Name: "e\u0301", Column: "é"}}},
		{ID: 0x0a0b0c, Kind: vocabularySpanName, Text: "é", Fields: []vocabularyField{}},
	}
	wantUTF8 := []byte{
		0x06, 0x00, 0x00, 0x00, 'A', 0x00, 0xf0, 0x9f, 0x92, 0xa9,
		0x02, 0x00,
		0x08, 0x00, 'u', 's', 'e', 'r', 0xf0, 0x9f, 0x92, 0xa9,
		0x07, 0x00, 'u', 's', 'e', 'r', '_', 'i', 'd',
		0x03, 0x00, 'e', 0xcc, 0x81,
		0x02, 0x00, 0xc3, 0xa9,
		0x02, 0x00, 0x00, 0x00, 0xc3, 0xa9, 0x00, 0x00,
	}
	fragment, err := fragmentFromEntries(entries)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fragment.IDs, []uint32{0x010203, 0x0a0b0c}) ||
		!bytes.Equal(fragment.KindTags, []byte{1, 2}) ||
		!bytes.Equal(fragment.UTF8, wantUTF8) ||
		!reflect.DeepEqual(fragment.Offsets, []int32{0, 40, 48}) {
		t.Fatalf("fragment = %#v, want exact §6 ids, kind tags, record bytes, and offsets", fragment)
	}

	emitContext := shimprinter.NewEmitContext()
	f := emitContext.Factory.AsNodeFactory()
	sourceFile := loadRegistrationTestSource(t, "export const untouched = 1;\n")
	binding, registration := vocabularyRegistrationStatements(f, sourceFile, entries)
	if binding == nil || len(registration) != 4 {
		t.Fatalf("registration returned binding %v and %d statements, want a binding and import/callback/guard/call", binding, len(registration))
	}
	ordinals := vocabularyOrdinals(entries)
	transformer := fileTransformer{vocabularyOrdinals: ordinals}
	state := &emitRunState{vocabularyBinding: binding}
	original := append([]*shimast.Node(nil), sourceFile.Statements.Nodes...)
	original = append(original,
		constDecl(f, ident(f, "logLocalID"), transformer.staticVocabularyOperand(f, state, globalVocabularyID(entries[0].ID))),
		constDecl(f, ident(f, "spanLocalID"), transformer.staticVocabularyOperand(f, state, globalVocabularyID(entries[1].ID))),
	)
	sourceFile = f.UpdateSourceFile(sourceFile, f.NewNodeList(original), sourceFile.EndOfFileToken).AsSourceFile()
	sourceFile = prependVocabularyRegistration(f, sourceFile, registration)
	output := emitRegistrationTestSource(sourceFile, emitContext)

	wantHash := independentContentHash(entries)
	contracts := []string{
		`import "@smoothbricks/lmao/vocabulary/register/v1";`,
		`Symbol.for("@smoothbricks/lmao/vocabulary/register/v1")`,
		`schemaVersion: 1`,
		`idAlgorithm: "sha256-24-v1"`,
		`contentHash: "` + wantHash + `"`,
		`ids: new Uint32Array([66051, 658188])`,
		`kindTags: new Uint8Array([1, 2])`,
		`utf8: new Uint8Array([` + decimalBytes(wantUTF8) + `])`,
		`offsets: new Int32Array([0, 40, 48])`,
		`throw new Error("LMAO_VOCABULARY_ABI_UNAVAILABLE")`,
	}
	for _, contract := range contracts {
		if !strings.Contains(output, contract) {
			t.Errorf("emitted registration missing exact contract %q:\n%s", contract, output)
		}
	}
	for _, obsolete := range []string{"values:", "denseIndices:"} {
		if strings.Contains(output, obsolete) {
			t.Errorf("emitted §6 fragment contains obsolete field %q:\n%s", obsolete, output)
		}
	}

	registrationPattern := regexp.MustCompile(`const (\$\$lmaoVocabulary\w*) = (\$\$registerLmaoVocabulary\w*)\(\{`)
	matches := registrationPattern.FindAllStringSubmatch(output, -1)
	if len(matches) != 1 {
		t.Fatalf("registration calls = %d, want exactly one:\n%s", len(matches), output)
	}
	bindingName, callbackName := matches[0][1], matches[0][2]
	guard := fmt.Sprintf(`if (typeof %s !== "function")`, callbackName)
	if !strings.Contains(output, guard) {
		t.Errorf("callback guard = missing %q:\n%s", guard, output)
	}
	if !strings.Contains(output, "const logLocalID = "+bindingName+"[0];") ||
		!strings.Contains(output, "const spanLocalID = "+bindingName+"[1];") {
		t.Errorf("callsites do not use the returned binding's exact local ordinals:\n%s", output)
	}
}

func TestVocabularyRegistrationEmptyFragmentEmitsNothing(t *testing.T) {
	emitContext := shimprinter.NewEmitContext()
	f := emitContext.Factory.AsNodeFactory()
	sourceFile := loadRegistrationTestSource(t, `"use strict"; export const value = 1;`)
	binding, statements := vocabularyRegistrationStatements(f, sourceFile, nil)
	if binding != nil || statements != nil {
		t.Fatalf("empty fragment returned binding %v and statements %#v, want neither", binding, statements)
	}
	before := emitRegistrationTestSource(sourceFile, emitContext)
	sourceFile = prependVocabularyRegistration(f, sourceFile, statements)
	after := emitRegistrationTestSource(sourceFile, emitContext)
	if after != before {
		t.Fatalf("empty registration changed module emission:\nbefore:\n%s\nafter:\n%s", before, after)
	}
}

func TestPrependVocabularyRegistrationPreservesDirectivesAndImportPosition(t *testing.T) {
	entry := vocabularyCatalogEntry{ID: 7, Kind: vocabularySpanName, Text: "work", Fields: []vocabularyField{}}
	emitContext := shimprinter.NewEmitContext()
	f := emitContext.Factory.AsNodeFactory()
	sourceFile := loadRegistrationTestSource(t, `"use client";
import { dependency } from "./dependency";
const body = dependency;
`)
	_, registration := vocabularyRegistrationStatements(f, sourceFile, []vocabularyCatalogEntry{entry})
	sourceFile = prependVocabularyRegistration(f, sourceFile, registration)
	output := emitRegistrationTestSource(sourceFile, emitContext)

	ordered := []string{
		`"use client";`,
		`import { dependency } from "./dependency";`,
		`import "@smoothbricks/lmao/vocabulary/register/v1";`,
		`Symbol.for("@smoothbricks/lmao/vocabulary/register/v1")`,
		`const body = dependency;`,
	}
	prior := -1
	for _, text := range ordered {
		index := strings.Index(output, text)
		if index < 0 || index <= prior {
			t.Fatalf("directive/import/registration/body order does not preserve %q after prior contract:\n%s", text, output)
		}
		prior = index
	}
}

func TestVocabularyRegistrationBindingAvoidsPreferredSourceName(t *testing.T) {
	entry := vocabularyCatalogEntry{ID: 9, Kind: vocabularyLogTemplate, Text: "collision", Fields: []vocabularyField{}}
	emitContext := shimprinter.NewEmitContext()
	f := emitContext.Factory.AsNodeFactory()
	sourceFile := loadRegistrationTestSource(t, "const $$lmaoVocabulary = 7;\n")
	binding, registration := vocabularyRegistrationStatements(f, sourceFile, []vocabularyCatalogEntry{entry})
	statements := append([]*shimast.Node(nil), sourceFile.Statements.Nodes...)
	statements = append(statements, constDecl(f, ident(f, "localID"), (&fileTransformer{
		vocabularyOrdinals: map[globalVocabularyID]int{9: 0},
	}).staticVocabularyOperand(f, &emitRunState{vocabularyBinding: binding}, 9)))
	sourceFile = f.UpdateSourceFile(sourceFile, f.NewNodeList(statements), sourceFile.EndOfFileToken).AsSourceFile()
	sourceFile = prependVocabularyRegistration(f, sourceFile, registration)
	output := emitRegistrationTestSource(sourceFile, emitContext)

	match := regexp.MustCompile(`const (\$\$lmaoVocabulary\w*) = \$\$registerLmaoVocabulary\w*\(\{`).FindStringSubmatch(output)
	if len(match) != 2 {
		t.Fatalf("generated vocabulary binding not found:\n%s", output)
	}
	if match[1] == "$$lmaoVocabulary" {
		t.Fatalf("generated binding collided with the source declaration:\n%s", output)
	}
	if !strings.Contains(output, "const $$lmaoVocabulary = 7;") || !strings.Contains(output, "const localID = "+match[1]+"[0];") {
		t.Fatalf("source binding or generated-binding callsite was not preserved:\n%s", output)
	}
}
