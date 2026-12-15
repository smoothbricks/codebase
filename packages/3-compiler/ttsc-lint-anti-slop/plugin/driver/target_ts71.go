//go:build ttsc_typescript_7_1

package antislop

import shimast "github.com/microsoft/typescript-go/shim/ast"

func symbolValueDeclaration(sym *shimast.Symbol) *shimast.Node {
	if sym == nil {
		return nil
	}
	return sym.ValueDeclaration()
}

func symbolDeclarations(sym *shimast.Symbol) []*shimast.Node {
	if sym == nil {
		return nil
	}
	return sym.Declarations()
}

func symbolFlags(sym *shimast.Symbol) shimast.SymbolFlags {
	if sym == nil {
		return 0
	}
	return sym.Flags()
}
