// Barrel re-exporting TypeScript expression, statement, loop, and 48-bit Nat / U32 helper emitters.

export { activeTsRules, setActiveTsRules, type TsInlineRules, tsExpr, tsTy } from './ts-expr-stmt/expr.js';
export { tsStmt } from './ts-expr-stmt/stmt.js';
export { tsNatHelpers, tsU32Helpers } from './ts-helpers.js';
