import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { dirname, isAbsolute, join, relative, resolve } from 'node:path';
import ts from 'typescript';
import { collectAstComments, lintUnboundedWaits } from './unbounded-wait.js';

export type TypedLintRuleId =
  | 'NO-UNSAFE-TYPE-ASSERTION'
  | 'CONSISTENT-TYPE-ASSERTIONS'
  | 'NO-EXPLICIT-ANY'
  | 'NO-NON-NULL-ASSERTION'
  | 'NO-ANY-OR-UNKNOWN-BAG'
  | 'NO-HANDROLLED-TYPEGUARD'
  | 'NO-TYPIA-ON-OPEN-BAG'
  | 'NO-TIMER-TEST-WAITS'
  | 'HTS-UNBRANDED-BOUNDARY'
  | 'NO-DEBUGGER'
  | 'NO-VAR'
  | 'NO-EVAL'
  | 'NO-EMPTY-CATCH'
  | 'NO-RESTRICTED-GLOBALS'
  | 'NO-FLOATING-PROMISE'
  | 'QUAD-LINEAR-IN-LOOP'
  | 'WAIT-FETCH'
  | 'WAIT-CONNECT'
  | 'WAIT-EXIT'
  | 'WAIT-EVENT'
  | 'WAIT-PROMISE'
  | 'WAIT-SYNC-CHILD'
  | 'WAIT-WHY';

export interface TypedLintFinding {
  readonly file: string;
  readonly line: number;
  readonly column: number;
  readonly rule: TypedLintRuleId;
  readonly message: string;
}

export interface TypedLintOptions {
  /**
   * Anti-slop enforcement mode:
   * - `'all'`: enforce all 4 anti-slop rules + `NO-TIMER-TEST-WAITS` on every linted file.
   * - `'changed'`: enforce core rules on all files, and enforce the new anti-slop rules on files
   *   changed/added relative to `baseRef` (plus `packages/4-devtools/cli/src/lint/**`).
   * - `'off'`: core rules + `NO-TYPIA-ON-OPEN-BAG` only.
   */
  readonly antiSlop?: 'all' | 'changed' | 'off';
  /** Base ref for `antiSlop: 'changed'` (defaults to `merge-base HEAD main` when available). */
  readonly baseRef?: string;
  /** Whether to run `no-unbounded-wait` checks on non-test production source files (defaults to true). */
  readonly checkUnboundedWaits?: boolean;
  /** Whether to enforce `HTS-UNBRANDED-BOUNDARY` on exported functions (defaults to `antiSlop !== 'off'`). */
  readonly checkUnbrandedBoundaries?: boolean;
}

const IGNORED_PATH_PATTERNS = [
  /(?:^|\/)dist(?:-[^/]+)?\//,
  /(?:^|\/)node_modules\//,
  /\.disabled\.ts$/,
  /packages\/3-compiler\/bend-emit\/vendor\//,
  /tooling\/npm-prune-versions\.ts$/,
];

const UNBOUNDED_WAIT_IGNORED_PATTERNS = [
  /packages\/2-storage\/lmao\/src\/lib\/errors\/Deadline\.ts$/,
  /\.test\.tsx?$/,
  /(?:^|\/)__tests__\//,
  /(?:^|\/)testing\//,
  /packages\/4-devtools\/nx-plugin\/src\/testing\.ts$/,
  /packages\/4-devtools\/nx-plugin\/src\/executors\/bounded-exec\/ram-temp-fixtures\.ts$/,
  /tooling\//,
];

const TEST_FILE_PATTERN = /(?:\.test\.tsx?$|(?:^|\/)__tests__\/)/;

const BANNED_MANUAL_NARROWING_NAMES = new Set([
  'isRecord',
  'isPlainRecord',
  'asRecord',
  'asObj',
  'asStr',
  'reqStr',
  'optStr',
]);

const RESTRICTED_GLOBALS: Readonly<Record<string, string>> = {
  isNaN: 'Use Number.isNaN instead.',
  isFinite: 'Use Number.isFinite instead.',
  parseInt: 'Use Number.parseInt instead.',
  parseFloat: 'Use Number.parseFloat instead.',
};

const BRANDED_PARAM_HINTS: Readonly<
  Record<string, { readonly primitive: 'string' | 'number'; readonly aspect: string }>
> = {
  port: { primitive: 'number', aspect: 'NetworkPort' },
  durationMs: { primitive: 'number', aspect: 'DurationMs' },
  byteCount: { primitive: 'number', aspect: 'ByteCount' },
  jwtToken: { primitive: 'string', aspect: 'JwtToken' },
  blake3Hex: { primitive: 'string', aspect: 'Blake3Hex' },
  sha256Hex: { primitive: 'string', aspect: 'Sha256Hex' },
  sourceFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  targetFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  destFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  absFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  relFile: { primitive: 'string', aspect: 'NormalizedRelPathString' },
  walFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  packFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  lockFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  pidFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  sockFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  socketFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  outFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  inFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  tmpFile: { primitive: 'string', aspect: 'PosixAbsPath' },
  tempFile: { primitive: 'string', aspect: 'PosixAbsPath' },
};

const INFERRED_TYPIA_WRAPPER_NAMES: ReadonlySet<string> = new Set([
  'jsonStsCreateIsParse',
  'jsonStsCreateAssertParse',
  'jsonStsCreateValidateParse',
  'jsonStsIsParse',
  'jsonStsAssertParse',
  'jsonStsValidateParse',
  'jsonStsTypiaIsParse',
  'jsonStsTypiaAssertParse',
  'jsonStsTypiaValidateParse',
]);

const LINEAR_COLLECTION_TYPE_NAMES: ReadonlySet<string> = new Set([
  'Array',
  'ReadonlyArray',
  'Uint8Array',
  'Uint8ClampedArray',
  'Uint16Array',
  'Uint32Array',
  'Int8Array',
  'Int16Array',
  'Int32Array',
  'Float32Array',
  'Float64Array',
  'BigInt64Array',
  'BigUint64Array',
]);

const LEGACY_RULE_ALIASES: Readonly<Record<string, readonly TypedLintRuleId[]>> = {
  '@typescript-eslint/no-unsafe-type-assertion': ['NO-UNSAFE-TYPE-ASSERTION'],
  '@typescript-eslint/consistent-type-assertions': ['CONSISTENT-TYPE-ASSERTIONS'],
  '@typescript-eslint/no-explicit-any': ['NO-EXPLICIT-ANY', 'NO-ANY-OR-UNKNOWN-BAG'],
  '@typescript-eslint/no-non-null-assertion': ['NO-NON-NULL-ASSERTION'],
  'no-debugger': ['NO-DEBUGGER'],
  'no-var': ['NO-VAR'],
  'no-eval': ['NO-EVAL'],
  'no-empty': ['NO-EMPTY-CATCH'],
  'no-restricted-globals': ['NO-RESTRICTED-GLOBALS'],
  'NO-FLOATING-PROMISES': ['NO-FLOATING-PROMISE'],
};

interface SuppressionIndex {
  readonly fileDisabled: ReadonlySet<TypedLintRuleId>;
  readonly lineDisabled: ReadonlyMap<number, ReadonlySet<TypedLintRuleId>>;
}

const KNOWN_RULE_IDS: ReadonlyMap<string, TypedLintRuleId> = new Map<string, TypedLintRuleId>([
  ['NO-UNSAFE-TYPE-ASSERTION', 'NO-UNSAFE-TYPE-ASSERTION'],
  ['CONSISTENT-TYPE-ASSERTIONS', 'CONSISTENT-TYPE-ASSERTIONS'],
  ['NO-EXPLICIT-ANY', 'NO-EXPLICIT-ANY'],
  ['NO-NON-NULL-ASSERTION', 'NO-NON-NULL-ASSERTION'],
  ['NO-ANY-OR-UNKNOWN-BAG', 'NO-ANY-OR-UNKNOWN-BAG'],
  ['NO-HANDROLLED-TYPEGUARD', 'NO-HANDROLLED-TYPEGUARD'],
  ['NO-TYPIA-ON-OPEN-BAG', 'NO-TYPIA-ON-OPEN-BAG'],
  ['NO-TIMER-TEST-WAITS', 'NO-TIMER-TEST-WAITS'],
  ['HTS-UNBRANDED-BOUNDARY', 'HTS-UNBRANDED-BOUNDARY'],
  ['NO-DEBUGGER', 'NO-DEBUGGER'],
  ['NO-VAR', 'NO-VAR'],
  ['NO-EVAL', 'NO-EVAL'],
  ['NO-EMPTY-CATCH', 'NO-EMPTY-CATCH'],
  ['NO-RESTRICTED-GLOBALS', 'NO-RESTRICTED-GLOBALS'],
  ['NO-FLOATING-PROMISE', 'NO-FLOATING-PROMISE'],
  ['QUAD-LINEAR-IN-LOOP', 'QUAD-LINEAR-IN-LOOP'],
  ['WAIT-FETCH', 'WAIT-FETCH'],
  ['WAIT-CONNECT', 'WAIT-CONNECT'],
  ['WAIT-EXIT', 'WAIT-EXIT'],
  ['WAIT-EVENT', 'WAIT-EVENT'],
  ['WAIT-PROMISE', 'WAIT-PROMISE'],
  ['WAIT-SYNC-CHILD', 'WAIT-SYNC-CHILD'],
  ['WAIT-WHY', 'WAIT-WHY'],
]);

function expandRuleAliases(token: string): TypedLintRuleId[] {
  const mapped = LEGACY_RULE_ALIASES[token];
  if (mapped !== undefined) return [...mapped];
  const direct = KNOWN_RULE_IDS.get(token);
  return direct === undefined ? [] : [direct];
}

function collectSuppressions(file: ts.SourceFile): SuppressionIndex {
  const fileDisabled = new Set<TypedLintRuleId>();
  const lineDisabled = new Map<number, Set<TypedLintRuleId>>();
  for (const comment of collectAstComments(file)) {
    const raw = comment.text;
    const body = raw.startsWith('//') ? raw.slice(2).trim() : raw.slice(2, -2).trim();
    const match =
      /^(?:eslint-disable(?<scope>-next-line|-line)?|smoo-lint-ignore(?<smooScope>-next-line|-line|-file)?)\s+(?<rest>[\s\S]+)$/.exec(
        body,
      );
    if (match === null) continue;
    const scope = match.groups?.scope ?? match.groups?.smooScope ?? '';
    const rest = match.groups?.rest ?? '';
    const sep = rest.search(/\s-{2,}\s/);
    const rulesPart = sep < 0 ? rest : rest.slice(0, sep);
    const rules = rulesPart
      .split(',')
      .map((part) => part.trim())
      .flatMap(expandRuleAliases);
    if (rules.length === 0) continue;
    const pos = file.getLineAndCharacterOfPosition(comment.pos);
    const line = pos.line + 1;
    if (scope === '-next-line' || (raw.includes('smoo-lint-ignore') && scope === '')) {
      let set = lineDisabled.get(line + 1);
      if (set === undefined) {
        set = new Set();
        lineDisabled.set(line + 1, set);
      }
      for (const rule of rules) set.add(rule);
    } else if (scope === '-line') {
      let set = lineDisabled.get(line);
      if (set === undefined) {
        set = new Set();
        lineDisabled.set(line, set);
      }
      for (const rule of rules) set.add(rule);
    } else if (scope === '' || scope === '-file') {
      for (const rule of rules) fileDisabled.add(rule);
    }
  }
  return { fileDisabled, lineDisabled };
}

function isSuppressed(suppressions: SuppressionIndex, line: number, rule: TypedLintRuleId): boolean {
  if (suppressions.fileDisabled.has(rule)) return true;
  return suppressions.lineDisabled.get(line)?.has(rule) === true;
}

function isConstAssertion(node: ts.AsExpression): boolean {
  return (
    ts.isTypeReferenceNode(node.type) && ts.isIdentifier(node.type.typeName) && node.type.typeName.text === 'const'
  );
}

function isInferredTypiaWrapperCalleeName(name: string): boolean {
  if (INFERRED_TYPIA_WRAPPER_NAMES.has(name)) return true;
  return (
    name.endsWith('TypiaIsParse') ||
    name.endsWith('TypiaAssertParse') ||
    name.endsWith('TypiaValidateParse') ||
    name.endsWith('CreateIsParse') ||
    name.endsWith('CreateAssertParse') ||
    name.endsWith('CreateValidateParse')
  );
}

function isTypiaCall(node: ts.CallExpression): { readonly label: string } | null {
  const expr = unwrapParens(node.expression);
  if (ts.isIdentifier(expr)) {
    return isInferredTypiaWrapperCalleeName(expr.text) ? { label: expr.text } : null;
  }
  if (!ts.isPropertyAccessExpression(expr)) return null;
  const method = expr.name.text;
  if (isInferredTypiaWrapperCalleeName(method)) {
    return { label: method };
  }
  const isDirectTypia = ts.isIdentifier(expr.expression) && expr.expression.text === 'typia';
  const subNamespace =
    ts.isPropertyAccessExpression(expr.expression) &&
    ts.isIdentifier(expr.expression.expression) &&
    expr.expression.expression.text === 'typia'
      ? expr.expression.name.text
      : '';
  const isTypiaSub =
    subNamespace === 'json' || subNamespace === 'http' || subNamespace === 'misc' || subNamespace === 'protobuf';
  if (!isDirectTypia && !isTypiaSub) return null;
  if (
    /^(?:is|createIs|assert|createAssert|assertGuard|createAssertGuard|validate|createValidate|equals|createEquals|assertEquals|createAssertEquals|validateEquals|createValidateEquals|parse|createParse|isParse|createIsParse|assertParse|createAssertParse|validateParse|createValidateParse|stringify|createStringify|assertStringify|createAssertStringify|isStringify|createIsStringify|validateStringify|createValidateStringify)$/.test(
      method,
    )
  ) {
    return { label: isDirectTypia ? `typia.${method}` : `typia.${subNamespace}.${method}` };
  }
  return null;
}

/** Check whether a TypeScript AST type node or resolved `ts.Type` contains `any`, `unknown`, or open index bags. */
function describeOpenType(checker: ts.TypeChecker, type: ts.Type, seen = new Set<ts.Type>(), depth = 0): string | null {
  if (depth > 8 || seen.has(type)) return null;
  seen.add(type);
  if ((type.flags & ts.TypeFlags.Any) !== 0) return 'any';
  if ((type.flags & ts.TypeFlags.Unknown) !== 0) return 'unknown';
  if (type.isUnionOrIntersection()) {
    for (const member of type.types) {
      const hit = describeOpenType(checker, member, seen, depth + 1);
      if (hit !== null) return hit;
    }
    return null;
  }
  const stringIndex = checker.getIndexInfoOfType(type, ts.IndexKind.String);
  if (stringIndex !== undefined) {
    const valFlags = stringIndex.type.flags;
    if ((valFlags & ts.TypeFlags.Any) !== 0) return 'open string index signature with any';
    if ((valFlags & ts.TypeFlags.Unknown) !== 0) return 'open string index signature with unknown';
  }
  if (checker.isArrayType(type) || checker.isTupleType(type)) {
    // smoo-lint-ignore NO-UNSAFE-TYPE-ASSERTION -- TypeScript compiler API isArrayType/isTupleType guarantees TypeReference
    const typeArgs = checker.getTypeArguments(type as ts.TypeReference);
    for (const arg of typeArgs) {
      const hit = describeOpenType(checker, arg, seen, depth + 1);
      if (hit !== null) return hit;
    }
    return null;
  }
  const sym = type.getSymbol();
  const symName = sym?.name ?? '';
  // Skip call signatures / function types and standard library built-ins.
  if (type.getCallSignatures().length > 0) {
    return null;
  }
  if (
    symName === 'Date' ||
    symName === 'RegExp' ||
    symName === 'Uint8Array' ||
    symName === 'ArrayBuffer' ||
    symName === 'Function' ||
    symName === 'Promise'
  ) {
    return null;
  }
  if (symName === 'Record' || symName === 'Map') {
    // smoo-lint-ignore NO-UNSAFE-TYPE-ASSERTION -- TypeScript compiler API Record/Map generic instantiation is a TypeReference
    const typeArgs = checker.getTypeArguments(type as ts.TypeReference);
    if (typeArgs.length >= 2) {
      const val = typeArgs[1];
      if (val !== undefined && ((val.flags & ts.TypeFlags.Any) !== 0 || (val.flags & ts.TypeFlags.Unknown) !== 0)) {
        return `${symName}<..., ${(val.flags & ts.TypeFlags.Any) !== 0 ? 'any' : 'unknown'}>`;
      }
    }
  }
  for (const prop of type.getProperties()) {
    const decl = prop.valueDeclaration ?? prop.declarations?.[0];
    if (decl === undefined) continue;
    const declFile = decl.getSourceFile().fileName;
    if (
      /[\\/]typescript[\\/]lib[\\/]/.test(declFile) ||
      /[\\/]@types[\\/]node[\\/]/.test(declFile) ||
      /[\\/]node_modules[\\/]/.test(declFile)
    ) {
      continue;
    }
    const propType = checker.getTypeOfSymbolAtLocation(prop, decl);
    const hit = describeOpenType(checker, propType, seen, depth + 1);
    if (hit !== null) return `property "${prop.name}" contains ${hit}`;
  }
  return null;
}

function unwrapParens(expr: ts.Expression): ts.Expression {
  let current = expr;
  while (ts.isParenthesizedExpression(current)) {
    current = current.expression;
  }
  return current;
}

function flattenAndOperands(expr: ts.Expression, out: ts.Expression[]): void {
  const inner = unwrapParens(expr);
  if (ts.isBinaryExpression(inner) && inner.operatorToken.kind === ts.SyntaxKind.AmpersandAmpersandToken) {
    flattenAndOperands(inner.left, out);
    flattenAndOperands(inner.right, out);
    return;
  }
  out.push(inner);
}

function extractTypeofObjectSubject(expr: ts.Expression): string | null {
  const inner = unwrapParens(expr);
  if (!ts.isBinaryExpression(inner)) return null;
  if (
    inner.operatorToken.kind !== ts.SyntaxKind.EqualsEqualsEqualsToken &&
    inner.operatorToken.kind !== ts.SyntaxKind.EqualsEqualsToken
  ) {
    return null;
  }
  const matchSide = (lhs: ts.Expression, rhs: ts.Expression): string | null => {
    const l = unwrapParens(lhs);
    const r = unwrapParens(rhs);
    if (!ts.isTypeOfExpression(l) || !ts.isStringLiteral(r) || r.text !== 'object') return null;
    const subject = unwrapParens(l.expression);
    return ts.isIdentifier(subject) ? subject.text : null;
  };
  return matchSide(inner.left, inner.right) ?? matchSide(inner.right, inner.left);
}

function extractNotNullSubject(expr: ts.Expression): string | null {
  const inner = unwrapParens(expr);
  if (!ts.isBinaryExpression(inner)) return null;
  if (
    inner.operatorToken.kind !== ts.SyntaxKind.ExclamationEqualsEqualsToken &&
    inner.operatorToken.kind !== ts.SyntaxKind.ExclamationEqualsToken
  ) {
    return null;
  }
  const matchSide = (lhs: ts.Expression, rhs: ts.Expression): string | null => {
    const l = unwrapParens(lhs);
    const r = unwrapParens(rhs);
    if (r.kind !== ts.SyntaxKind.NullKeyword) return null;
    return ts.isIdentifier(l) ? l.text : null;
  };
  return matchSide(inner.left, inner.right) ?? matchSide(inner.right, inner.left);
}

/**
 * Find `typeof x === 'object' && x !== null` probes in a top-level `&&` chain, returning at most
 * one anchor node per subject identifier so chained `&&` expressions never emit duplicate findings.
 */
function findObjectNotNullProbeAnchors(node: ts.BinaryExpression): ts.Node[] {
  if (node.operatorToken.kind !== ts.SyntaxKind.AmpersandAmpersandToken) return [];
  // Only inspect the outermost `&&` chain; nested left/right `&&` nodes are flattened here.
  if (
    node.parent !== undefined &&
    ts.isBinaryExpression(node.parent) &&
    node.parent.operatorToken.kind === ts.SyntaxKind.AmpersandAmpersandToken
  ) {
    return [];
  }
  const operands: ts.Expression[] = [];
  flattenAndOperands(node, operands);
  const typeofSites = new Map<string, ts.Expression>();
  const notNullSites = new Map<string, ts.Expression>();
  for (const operand of operands) {
    const typeofSubject = extractTypeofObjectSubject(operand);
    if (typeofSubject !== null && !typeofSites.has(typeofSubject)) {
      typeofSites.set(typeofSubject, operand);
    }
    const notNullSubject = extractNotNullSubject(operand);
    if (notNullSubject !== null && !notNullSites.has(notNullSubject)) {
      notNullSites.set(notNullSubject, operand);
    }
  }
  const anchors: ts.Node[] = [];
  for (const [subject, typeofNode] of typeofSites) {
    const notNullNode = notNullSites.get(subject);
    if (notNullNode !== undefined) {
      anchors.push(typeofNode.pos <= notNullNode.pos ? typeofNode : notNullNode);
    }
  }
  return anchors;
}

function isAspectOrValidationModule(relFile: string): boolean {
  return relFile.startsWith('packages/1-base/aspects/') || relFile.startsWith('packages/1-base/validation/');
}

function isPromiseLikeType(checker: ts.TypeChecker, type: ts.Type, memo = new Map<ts.Type, boolean>()): boolean {
  const cached = memo.get(type);
  if (cached !== undefined) return cached;
  memo.set(type, false);
  let res = false;
  if (type.isUnion()) {
    res = everyNonNullishArm(type.types, (member) => isPromiseLikeType(checker, member, memo));
  } else {
    const sym = type.getSymbol();
    if (sym?.name === 'Promise' || sym?.name === 'PromiseLike') {
      res = true;
    } else {
      const thenProp = checker.getPropertyOfType(type, 'then');
      res = thenProp !== undefined && thenProp.getName() === 'then' && (type.flags & ts.TypeFlags.Any) === 0;
    }
  }
  memo.set(type, res);
  return res;
}

function isHandledPromiseExpression(expr: ts.Expression): boolean {
  const inner = unwrapParens(expr);
  if (ts.isVoidExpression(inner) || ts.isAwaitExpression(inner)) return true;
  if (ts.isCallExpression(inner) && ts.isPropertyAccessExpression(inner.expression)) {
    const method = inner.expression.name.text;
    if (method === 'catch' || method === 'finally' || method === 'then') return true;
  }
  return false;
}

function isHandledPromiseStatement(stmt: ts.ExpressionStatement): boolean {
  if (ts.isBinaryExpression(stmt.expression)) return true;
  return isHandledPromiseExpression(stmt.expression);
}

function resolveTypiaOpenBagReason(
  checker: ts.TypeChecker,
  file: ts.SourceFile,
  node: ts.CallExpression,
): { readonly typeArgSuffix: string; readonly reason: string } | null {
  if (node.typeArguments && node.typeArguments.length > 0) {
    const targetArg = node.typeArguments[0];
    if (targetArg === undefined) return null;
    const astReason = isTypiaTypeNodeOpen(targetArg);
    const resolvedReason = astReason ?? describeOpenType(checker, checker.getTypeAtLocation(targetArg));
    return resolvedReason === null ? null : { typeArgSuffix: `<${targetArg.getText(file)}>`, reason: resolvedReason };
  }
  const sig = checker.getResolvedSignature(node);
  if (sig !== undefined) {
    const retT = checker.getReturnTypeOfSignature(sig);
    const retHit = describeNonNullishOpenReturnType(checker, retT);
    if (retHit !== null) return { typeArgSuffix: '', reason: retHit };
    for (const subSig of retT.getCallSignatures()) {
      const subRet = checker.getReturnTypeOfSignature(subSig);
      const subHit = describeNonNullishOpenReturnType(checker, subRet);
      if (subHit !== null) return { typeArgSuffix: '', reason: subHit };
    }
  }
  const firstArg = node.arguments.length === 1 ? node.arguments[0] : undefined;
  if (firstArg !== undefined) {
    const argT = checker.getTypeAtLocation(firstArg);
    if ((argT.flags & (ts.TypeFlags.Any | ts.TypeFlags.Unknown)) === 0) {
      const argHit = describeNonNullishOpenReturnType(checker, argT);
      if (argHit !== null) return { typeArgSuffix: '', reason: argHit };
    }
  }
  return null;
}

function everyNonNullishArm(types: readonly ts.Type[], pred: (arm: ts.Type) => boolean): boolean {
  let sawArm = false;
  for (const arm of types) {
    if ((arm.flags & (ts.TypeFlags.Null | ts.TypeFlags.Undefined | ts.TypeFlags.Void)) !== 0) continue;
    sawArm = true;
    if (!pred(arm)) return false;
  }
  return sawArm;
}

function describeNonNullishOpenReturnType(checker: ts.TypeChecker, type: ts.Type): string | null {
  if ((type.flags & ts.TypeFlags.BooleanLike) !== 0) return null;
  if (type.isUnion()) {
    for (const arm of type.types) {
      if ((arm.flags & (ts.TypeFlags.Null | ts.TypeFlags.Undefined | ts.TypeFlags.Void)) !== 0) continue;
      const hit = describeOpenType(checker, arm);
      if (hit !== null) return hit;
    }
    return null;
  }
  return describeOpenType(checker, type);
}

function isBrandPropSymbolName(name: string): boolean {
  if (name === '__proto__') return false;
  const lower = name.toLowerCase();
  return (
    lower.includes('brand') ||
    lower.includes('aspect') ||
    name.startsWith('__@') ||
    name.startsWith('__') ||
    name === '_tag'
  );
}

function isValidBrandTagValue(
  checker: ts.TypeChecker,
  type: ts.Type,
  keyIsUniqueSymbol: boolean,
  seen: Set<ts.Type>,
  depth: number,
): boolean {
  if (depth > 5 || seen.has(type)) return false;
  seen.add(type);
  const flags = type.flags;
  if (
    (flags &
      (ts.TypeFlags.Any |
        ts.TypeFlags.Unknown |
        ts.TypeFlags.String |
        ts.TypeFlags.Number |
        ts.TypeFlags.Boolean |
        ts.TypeFlags.Void |
        ts.TypeFlags.Undefined |
        ts.TypeFlags.Null |
        ts.TypeFlags.Never |
        ts.TypeFlags.ESSymbol |
        ts.TypeFlags.NonPrimitive)) !==
    0
  ) {
    return false;
  }
  if ((flags & (ts.TypeFlags.StringLiteral | ts.TypeFlags.NumberLiteral | ts.TypeFlags.UniqueESSymbol)) !== 0) {
    return true;
  }
  if (keyIsUniqueSymbol && !type.isUnion() && (flags & ts.TypeFlags.BooleanLiteral) !== 0) {
    return true;
  }
  if (type.isUnion()) {
    let sawArm = false;
    for (const arm of type.types) {
      sawArm = true;
      if (!isValidBrandTagValue(checker, arm, keyIsUniqueSymbol, seen, depth + 1)) return false;
    }
    return sawArm;
  }
  if ((flags & ts.TypeFlags.Object) !== 0) {
    if (checker.getIndexInfoOfType(type, ts.IndexKind.String) !== undefined) return false;
    let sawProp = false;
    for (const tp of type.getProperties()) {
      sawProp = true;
      if ((tp.flags & ts.SymbolFlags.Optional) !== 0) return false;
      const decl = tp.valueDeclaration ?? tp.declarations?.[0];
      if (decl === undefined) return false;
      const tpt = checker.getTypeOfSymbolAtLocation(tp, decl);
      const tf = tpt.flags;
      if (
        !tpt.isUnion() &&
        (tf &
          (ts.TypeFlags.BooleanLiteral |
            ts.TypeFlags.StringLiteral |
            ts.TypeFlags.NumberLiteral |
            ts.TypeFlags.UniqueESSymbol)) !==
          0
      ) {
        continue;
      }
      if (!isValidBrandTagValue(checker, tpt, true, seen, depth + 1)) return false;
    }
    return sawProp;
  }
  return false;
}

function isValidTypiaTagValueType(checker: ts.TypeChecker, propType: ts.Type, decl: ts.Node): boolean {
  const checkArm = (arm: ts.Type): boolean => {
    if ((arm.flags & ts.TypeFlags.Object) === 0) return false;
    const kindSym = checker.getPropertyOfType(arm, 'kind');
    if (kindSym === undefined) return false;
    const kindType = checker.getTypeOfSymbolAtLocation(kindSym, decl);
    return (kindType.flags & ts.TypeFlags.StringLiteral) !== 0;
  };
  if (propType.isUnion()) {
    return everyNonNullishArm(propType.types, checkArm);
  }
  return checkArm(propType);
}

function classifyBrandProperty(checker: ts.TypeChecker, prop: ts.Symbol): 'valid' | 'hollow' | 'ignore' {
  const name = prop.getName();
  const decl = prop.valueDeclaration ?? prop.declarations?.[0];
  if (decl === undefined) return 'ignore';
  if (name === 'typia.tag') {
    const propType = checker.getTypeOfSymbolAtLocation(prop, decl);
    return isValidTypiaTagValueType(checker, propType, decl) ? 'valid' : 'hollow';
  }
  if (!isBrandPropSymbolName(name)) return 'ignore';
  const declFile = decl.getSourceFile().fileName;
  if (/[\\/]typescript[\\/]lib[\\/]/.test(declFile)) return 'ignore';
  if ((prop.flags & ts.SymbolFlags.Optional) !== 0) return 'hollow';
  const keyIsUniqueSymbol =
    name.startsWith('__@') ||
    (ts.isPropertySignature(decl) &&
      ts.isComputedPropertyName(decl.name) &&
      (checker.getTypeAtLocation(decl.name.expression).flags & ts.TypeFlags.UniqueESSymbol) !== 0);
  const propType = checker.getTypeOfSymbolAtLocation(prop, decl);
  return isValidBrandTagValue(checker, propType, keyIsUniqueSymbol, new Set<ts.Type>(), 0) ? 'valid' : 'hollow';
}

function inspectIntersectionBrandProps(checker: ts.TypeChecker, members: readonly ts.Type[]): boolean {
  let foundValid = false;
  for (const member of members) {
    if ((member.flags & ts.TypeFlags.Object) === 0) continue;
    if (
      !inspectSingleObjectBrandProps(checker, member, (state) => {
        if (state === 'valid') foundValid = true;
      })
    ) {
      return false;
    }
  }
  return foundValid;
}

function inspectSingleObjectBrandProps(
  checker: ts.TypeChecker,
  objType: ts.Type,
  onValid: (state: 'valid') => void,
): boolean {
  for (const prop of objType.getProperties()) {
    const cls = classifyBrandProperty(checker, prop);
    if (cls === 'hollow') return false;
    if (cls === 'valid') onValid('valid');
  }
  return true;
}

function isBrandedBoundaryType(checker: ts.TypeChecker, type: ts.Type, memo: Map<ts.Type, boolean>): boolean {
  const cached = memo.get(type);
  if (cached !== undefined) return cached;
  memo.set(type, false);
  let result = false;
  if (type.isUnion()) {
    result = everyNonNullishArm(type.types, (m) => isBrandedBoundaryType(checker, m, memo));
  } else if (type.isIntersection()) {
    result = inspectIntersectionBrandProps(checker, type.types);
  } else if ((type.flags & ts.TypeFlags.Object) !== 0) {
    let found = false;
    const ok = inspectSingleObjectBrandProps(checker, type, () => {
      found = true;
    });
    result = ok && found;
  }
  memo.set(type, result);
  return result;
}

function isHollowIntersectionObject(checker: ts.TypeChecker, member: ts.Type): boolean {
  let sawProp = false;
  for (const prop of member.getProperties()) {
    sawProp = true;
    if (classifyBrandProperty(checker, prop) !== 'hollow') {
      return false;
    }
  }
  if (!sawProp) {
    return checker.getIndexInfoOfType(member, ts.IndexKind.String) === undefined;
  }
  return true;
}

function extractUnbrandedBoundaryPrimitive(
  checker: ts.TypeChecker,
  type: ts.Type,
  brandedMemo: Map<ts.Type, boolean>,
  seen: Set<ts.Type>,
): 'string' | 'number' | null {
  if (seen.has(type)) return null;
  seen.add(type);
  if (isBrandedBoundaryType(checker, type, brandedMemo)) return null;
  if (type.isUnion()) {
    const nonNullish = type.types.filter(
      (m) => (m.flags & (ts.TypeFlags.Null | ts.TypeFlags.Undefined | ts.TypeFlags.Void)) === 0,
    );
    if (nonNullish.length === 1 && nonNullish[0] !== undefined) {
      return extractUnbrandedBoundaryPrimitive(checker, nonNullish[0], brandedMemo, seen);
    }
    if (nonNullish.length > 1) {
      let bare: 'string' | 'number' | null = null;
      let hasBrand = false;
      for (const m of nonNullish) {
        if (isBrandedBoundaryType(checker, m, brandedMemo)) {
          hasBrand = true;
        } else if (bare === null) {
          bare = extractUnbrandedBoundaryPrimitive(checker, m, brandedMemo, seen);
        }
      }
      return hasBrand ? bare : null;
    }
    return null;
  }
  if (type.isIntersection()) {
    let prim: 'string' | 'number' | null = null;
    for (const m of type.types) {
      const hit = extractUnbrandedBoundaryPrimitive(checker, m, brandedMemo, seen);
      if (hit !== null) {
        if (prim === null) prim = hit;
        continue;
      }
      if ((m.flags & ts.TypeFlags.Object) !== 0 && isHollowIntersectionObject(checker, m)) {
        continue;
      }
      return null;
    }
    return prim;
  }
  if (type.flags === ts.TypeFlags.String) return 'string';
  if (type.flags === ts.TypeFlags.Number) return 'number';
  return null;
}

function isArrayOrLinearCollectionType(checker: ts.TypeChecker, type: ts.Type, memo: Map<ts.Type, boolean>): boolean {
  const cached = memo.get(type);
  if (cached !== undefined) return cached;
  memo.set(type, false);
  const flags = type.flags;
  if (
    (flags &
      (ts.TypeFlags.Any |
        ts.TypeFlags.Unknown |
        ts.TypeFlags.Never |
        ts.TypeFlags.Void |
        ts.TypeFlags.Null |
        ts.TypeFlags.Undefined |
        ts.TypeFlags.StringLike)) !==
    0
  ) {
    return false;
  }
  let res = false;
  if (checker.isArrayType(type) || checker.isTupleType(type)) {
    res = true;
  } else {
    const symName = type.getSymbol()?.name ?? type.aliasSymbol?.name ?? '';
    if (LINEAR_COLLECTION_TYPE_NAMES.has(symName)) {
      res = true;
    } else if (type.isIntersection()) {
      res = type.types.some((m) => isArrayOrLinearCollectionType(checker, m, memo));
    } else if (type.isUnion()) {
      res = everyNonNullishArm(type.types, (m) => isArrayOrLinearCollectionType(checker, m, memo));
    }
  }
  memo.set(type, res);
  return res;
}

function isStringLikeReceiverType(type: ts.Type, memo: Map<ts.Type, boolean>): boolean {
  const cached = memo.get(type);
  if (cached !== undefined) return cached;
  memo.set(type, false);
  let res = false;
  if ((type.flags & ts.TypeFlags.StringLike) !== 0) {
    res = true;
  } else if (type.isIntersection()) {
    res = type.types.some((m) => isStringLikeReceiverType(m, memo));
  } else if (type.isUnion()) {
    res = everyNonNullishArm(type.types, (m) => isStringLikeReceiverType(m, memo));
  }
  memo.set(type, res);
  return res;
}

function isStringSplitCall(checker: ts.TypeChecker, expr: ts.Expression): boolean {
  const inner = unwrapParens(expr);
  if (!ts.isCallExpression(inner)) return false;
  const callee = unwrapParens(inner.expression);
  if (!ts.isPropertyAccessExpression(callee) || callee.name.text !== 'split') return false;
  return (checker.getTypeAtLocation(callee.expression).flags & ts.TypeFlags.StringLike) !== 0;
}

function isArrayJoinCall(checker: ts.TypeChecker, expr: ts.Expression, linearMemo: Map<ts.Type, boolean>): boolean {
  const inner = unwrapParens(expr);
  if (!ts.isCallExpression(inner)) return false;
  const callee = unwrapParens(inner.expression);
  if (!ts.isPropertyAccessExpression(callee) || callee.name.text !== 'join') return false;
  if (isStringSplitCall(checker, callee.expression)) return false;
  return isArrayOrLinearCollectionType(checker, checker.getTypeAtLocation(callee.expression), linearMemo);
}

function enclosingRepeatingLoopWithinSameFn(node: ts.Node): ts.Node | null {
  let prev: ts.Node = node;
  let cur: ts.Node | undefined = node.parent;
  while (cur !== undefined && !ts.isSourceFile(cur)) {
    if (ts.isFunctionLike(cur) || ts.isClassStaticBlockDeclaration(cur)) {
      return null;
    }
    if (ts.isForStatement(cur)) {
      if (cur.initializer !== prev) return cur;
    } else if (ts.isForOfStatement(cur) || ts.isForInStatement(cur)) {
      if (cur.expression !== prev) return cur;
    } else if (ts.isWhileStatement(cur) || ts.isDoStatement(cur)) {
      return cur;
    }
    prev = cur;
    cur = cur.parent;
  }
  return null;
}

function exprDependsOnLoopLocal(checker: ts.TypeChecker, file: ts.SourceFile, expr: ts.Node, loop: ts.Node): boolean {
  const loopPos = loop.pos;
  const loopEnd = loop.end;
  const stack: ts.Node[] = [expr];
  while (stack.length > 0) {
    const cur = stack.pop();
    if (cur === undefined) continue;
    if (cur !== expr && (ts.isFunctionLike(cur) || ts.isClassStaticBlockDeclaration(cur))) continue;
    if (ts.isIdentifier(cur)) {
      const isPropName = ts.isPropertyAccessExpression(cur.parent) && cur.parent.name === cur;
      if (!isPropName) {
        let sym = checker.getSymbolAtLocation(cur);
        if (sym !== undefined && (sym.flags & ts.SymbolFlags.Alias) !== 0) {
          sym = checker.getAliasedSymbol(sym);
        }
        const decl = sym?.valueDeclaration ?? sym?.declarations?.[0];
        if (decl !== undefined && decl.getSourceFile() === file && decl.pos >= loopPos && decl.end <= loopEnd) {
          return true;
        }
      }
    }
    cur.forEachChild((child) => {
      stack.push(child);
    });
  }
  return false;
}

function isExportedVariableDecl(node: ts.VariableDeclaration): boolean {
  const list = node.parent;
  if (!ts.isVariableDeclarationList(list)) return false;
  const stmt = list.parent;
  return ts.isVariableStatement(stmt) && isExportedFunction(stmt);
}

const QUAD_AUTO_DISCHARGE_MAX_BOUND = 64;

const ARRAY_LINEAR_SCAN_METHODS: ReadonlySet<string> = new Set([
  'includes',
  'indexOf',
  'lastIndexOf',
  'find',
  'findIndex',
  'some',
  'every',
]);

function isInEstablishJSDoc(file: ts.SourceFile, node: ts.Node): boolean {
  const fullText = file.getFullText();
  let cur: ts.Node | undefined = node;
  while (cur !== undefined && !ts.isSourceFile(cur)) {
    if (
      ts.isFunctionDeclaration(cur) ||
      ts.isMethodDeclaration(cur) ||
      ts.isVariableStatement(cur) ||
      ts.isArrowFunction(cur) ||
      ts.isFunctionExpression(cur)
    ) {
      const trivia = fullText.slice(cur.getFullStart(), cur.getStart(file));
      if (/@establish\b/.test(trivia)) return true;
    }
    cur = cur.parent;
  }
  return false;
}

function typeHasSortedBrandTag(type: ts.Type, seen: Set<ts.Type>): boolean {
  if (seen.has(type)) return false;
  seen.add(type);
  if (type.isUnion()) {
    return everyNonNullishArm(type.types, (arm) => typeHasSortedBrandTag(arm, seen));
  }
  if (type.isIntersection()) {
    return type.types.some((arm) => typeHasSortedBrandTag(arm, seen));
  }
  if ((type.flags & ts.TypeFlags.Object) !== 0) {
    for (const prop of type.getProperties()) {
      const name = prop.getName();
      if (name === 'Sorted' || name === 'StrictlySorted') return true;
      if (isBrandPropSymbolName(name)) {
        const decl = prop.valueDeclaration ?? prop.declarations?.[0];
        if (decl !== undefined && (name.includes('Sorted') || decl.getText().includes('Sorted'))) {
          return true;
        }
      }
    }
  }
  return false;
}

function fixedArrayLiteralLength(expr: ts.Expression): number | null {
  let cur = unwrapParens(expr);
  for (;;) {
    if (ts.isAsExpression(cur)) {
      cur = unwrapParens(cur.expression);
      continue;
    }
    if (ts.isCallExpression(cur)) {
      const callee = unwrapParens(cur.expression);
      if (
        ts.isPropertyAccessExpression(callee) &&
        (callee.name.text === 'map' || callee.name.text === 'filter' || callee.name.text === 'slice')
      ) {
        cur = unwrapParens(callee.expression);
        continue;
      }
    }
    break;
  }
  if (!ts.isArrayLiteralExpression(cur)) return null;
  for (const el of cur.elements) {
    if (ts.isSpreadElement(el)) return null;
  }
  return cur.elements.length;
}

function isSmallConstLinearReceiver(
  checker: ts.TypeChecker,
  recvExpr: ts.Expression,
  recvType: ts.Type,
  constArrayBounds: ReadonlyMap<ts.Symbol, number>,
): boolean {
  const litLen = fixedArrayLiteralLength(recvExpr);
  if (litLen !== null && litLen <= QUAD_AUTO_DISCHARGE_MAX_BOUND) return true;
  if (checker.isTupleType(recvType)) {
    const lenSym = checker.getPropertyOfType(recvType, 'length');
    const decl = lenSym?.valueDeclaration ?? lenSym?.declarations?.[0];
    if (lenSym !== undefined && decl !== undefined) {
      const lt = checker.getTypeOfSymbolAtLocation(lenSym, decl);
      if (lt.isNumberLiteral() && lt.value >= 0 && lt.value <= QUAD_AUTO_DISCHARGE_MAX_BOUND) {
        return true;
      }
    }
  }
  if (ts.isIdentifier(recvExpr)) {
    let sym = checker.getSymbolAtLocation(recvExpr);
    const bound = sym === undefined ? undefined : constArrayBounds.get(sym);
    if (bound !== undefined && bound <= QUAD_AUTO_DISCHARGE_MAX_BOUND) return true;
    if (sym !== undefined && (sym.flags & ts.SymbolFlags.Alias) !== 0) {
      sym = checker.getAliasedSymbol(sym);
    }
    const decl = sym?.valueDeclaration ?? sym?.declarations?.[0];
    if (
      decl !== undefined &&
      ts.isVariableDeclaration(decl) &&
      decl.initializer !== undefined &&
      ts.isVariableDeclarationList(decl.parent) &&
      (decl.parent.flags & ts.NodeFlags.Const) !== 0
    ) {
      const declLen = fixedArrayLiteralLength(decl.initializer);
      if (declLen !== null && declLen <= QUAD_AUTO_DISCHARGE_MAX_BOUND) return true;
    }
  }
  return false;
}

function precomputeSourceFileSymbolFacts(
  checker: ts.TypeChecker,
  file: ts.SourceFile,
  linearMemo: Map<ts.Type, boolean>,
): {
  readonly nonDeclReads: ReadonlyMap<ts.Symbol, number>;
  readonly exportedSyms: ReadonlySet<ts.Symbol>;
  readonly joinTaintedSyms: ReadonlySet<ts.Symbol>;
  readonly constArrayBounds: ReadonlyMap<ts.Symbol, number>;
  readonly sortedSyms: ReadonlySet<ts.Symbol>;
} {
  const nonDeclReads = new Map<ts.Symbol, number>();
  const exportedSyms = new Set<ts.Symbol>();
  const joinTaintedSyms = new Set<ts.Symbol>();
  const constArrayBounds = new Map<ts.Symbol, number>();
  const mutatedSyms = new Set<ts.Symbol>();
  const sortedSyms = new Set<ts.Symbol>();
  const modSym = checker.getSymbolAtLocation(file);
  if (modSym !== undefined) {
    for (const exp of checker.getExportsOfModule(modSym)) {
      exportedSyms.add(exp);
      if ((exp.flags & ts.SymbolFlags.Alias) !== 0) {
        exportedSyms.add(checker.getAliasedSymbol(exp));
      }
    }
  }
  const walk = (n: ts.Node): void => {
    if (ts.isVariableDeclaration(n) && ts.isIdentifier(n.name) && n.initializer !== undefined) {
      let init = unwrapParens(n.initializer);
      if (ts.isAsExpression(init)) init = unwrapParens(init.expression);
      const sym = checker.getSymbolAtLocation(n.name);
      if (sym !== undefined) {
        if (isArrayJoinCall(checker, init, linearMemo)) {
          joinTaintedSyms.add(sym);
        }
        const isConstList = ts.isVariableDeclarationList(n.parent) && (n.parent.flags & ts.NodeFlags.Const) !== 0;
        if (isConstList) {
          const litLen = fixedArrayLiteralLength(init);
          if (litLen !== null) constArrayBounds.set(sym, litLen);
          if (
            ts.isCallExpression(init) &&
            ts.isPropertyAccessExpression(init.expression) &&
            (init.expression.name.text === 'sort' || init.expression.name.text === 'toSorted')
          ) {
            sortedSyms.add(sym);
          }
        }
      }
    } else if (
      ts.isCallExpression(n) &&
      ts.isPropertyAccessExpression(n.expression) &&
      /^(?:push|pop|shift|unshift|splice)$/.test(n.expression.name.text) &&
      ts.isIdentifier(n.expression.expression)
    ) {
      const sym = checker.getSymbolAtLocation(n.expression.expression);
      if (sym !== undefined) mutatedSyms.add(sym);
    } else if (ts.isIdentifier(n)) {
      const isDeclName = ts.isVariableDeclaration(n.parent) && n.parent.name === n;
      if (!isDeclName) {
        const sym =
          ts.isShorthandPropertyAssignment(n.parent) && n.parent.name === n
            ? checker.getShorthandAssignmentValueSymbol(n.parent)
            : checker.getSymbolAtLocation(n);
        if (sym !== undefined) {
          nonDeclReads.set(sym, (nonDeclReads.get(sym) ?? 0) + 1);
        }
      }
    }
    ts.forEachChild(n, walk);
  };
  walk(file);
  for (const m of mutatedSyms) {
    constArrayBounds.delete(m);
  }
  return { nonDeclReads, exportedSyms, joinTaintedSyms, constArrayBounds, sortedSyms };
}

function isSafeTypeAssertion(checker: ts.TypeChecker, node: ts.AsExpression): boolean {
  if (isConstAssertion(node)) return true;
  const sourceType = checker.getTypeAtLocation(node.expression);
  const targetType = checker.getTypeAtLocation(node.type);
  // Explicit `as any` is never safe.
  if ((targetType.flags & ts.TypeFlags.Any) !== 0) return false;
  // Widening to `unknown` is safe unless chained as `x as unknown as T` (caught by outer assertion).
  if ((targetType.flags & ts.TypeFlags.Unknown) !== 0) {
    return !ts.isAsExpression(node.parent);
  }
  // Source `any` or `unknown` narrowed via `as T` is always unsafe.
  if ((sourceType.flags & (ts.TypeFlags.Any | ts.TypeFlags.Unknown)) !== 0) {
    return false;
  }
  // Identical or directly assignable (upcast / literal widening / identical type).
  return checker.isTypeAssignableTo(sourceType, targetType);
}

function isObjectLiteralExpression(expr: ts.Expression): boolean {
  if (ts.isParenthesizedExpression(expr)) return isObjectLiteralExpression(expr.expression);
  return ts.isObjectLiteralExpression(expr);
}

function isTypiaTypeNodeOpen(node: ts.TypeNode): string | null {
  if (node.kind === ts.SyntaxKind.AnyKeyword) return 'any';
  if (node.kind === ts.SyntaxKind.UnknownKeyword) return 'unknown';
  if (ts.isTypeReferenceNode(node) && ts.isIdentifier(node.typeName)) {
    const name = node.typeName.text;
    if ((name === 'Record' || name === 'Map') && node.typeArguments && node.typeArguments.length >= 2) {
      const valueArg = node.typeArguments[1];
      if (
        valueArg !== undefined &&
        (valueArg.kind === ts.SyntaxKind.AnyKeyword || valueArg.kind === ts.SyntaxKind.UnknownKeyword)
      ) {
        return `${name}<..., ${valueArg.kind === ts.SyntaxKind.AnyKeyword ? 'any' : 'unknown'}>`;
      }
    }
    if (name === 'Readonly' && node.typeArguments?.[0] !== undefined) {
      return isTypiaTypeNodeOpen(node.typeArguments[0]);
    }
  }
  if (ts.isTypeLiteralNode(node)) {
    for (const member of node.members) {
      if (ts.isIndexSignatureDeclaration(member) && member.type !== undefined) {
        if (member.type.kind === ts.SyntaxKind.AnyKeyword || member.type.kind === ts.SyntaxKind.UnknownKeyword) {
          return 'open index signature';
        }
      }
    }
  }
  return null;
}

function isOpenBagTypeNode(node: ts.TypeNode): string | null {
  if (ts.isTypeReferenceNode(node) && ts.isIdentifier(node.typeName)) {
    const name = node.typeName.text;
    if ((name === 'Record' || name === 'Map') && node.typeArguments && node.typeArguments.length >= 2) {
      const keyArg = node.typeArguments[0];
      const valArg = node.typeArguments[1];
      if (
        keyArg?.kind === ts.SyntaxKind.StringKeyword &&
        (valArg?.kind === ts.SyntaxKind.AnyKeyword || valArg?.kind === ts.SyntaxKind.UnknownKeyword)
      ) {
        return `${name}<string, ${valArg.kind === ts.SyntaxKind.AnyKeyword ? 'any' : 'unknown'}>`;
      }
    }
    if (name === 'Readonly' && node.typeArguments?.[0] !== undefined) {
      const inner = isOpenBagTypeNode(node.typeArguments[0]);
      if (inner !== null) return `Readonly<${inner}>`;
    }
  }
  if (ts.isTypeLiteralNode(node)) {
    for (const member of node.members) {
      if (ts.isIndexSignatureDeclaration(member) && member.type !== undefined) {
        const param = member.parameters[0];
        if (
          param?.type?.kind === ts.SyntaxKind.StringKeyword &&
          (member.type.kind === ts.SyntaxKind.AnyKeyword || member.type.kind === ts.SyntaxKind.UnknownKeyword)
        ) {
          return `{ [k: string]: ${member.type.kind === ts.SyntaxKind.AnyKeyword ? 'any' : 'unknown'} }`;
        }
      }
    }
  }
  return null;
}

function hasDeclareModifier(node: ts.Node): boolean {
  if (!ts.canHaveModifiers(node)) return false;
  const mods = ts.getModifiers(node);
  if (mods === undefined) return false;
  for (const mod of mods) {
    if (mod.kind === ts.SyntaxKind.DeclareKeyword) return true;
  }
  return false;
}

function isAmbientDeclaration(node: ts.Node): boolean {
  let current: ts.Node | undefined = node;
  while (current !== undefined) {
    if (ts.isSourceFile(current) && current.isDeclarationFile) return true;
    if ((current.flags & ts.NodeFlags.GlobalAugmentation) !== 0) return true;
    if (hasDeclareModifier(current)) return true;
    current = current.parent;
  }
  return false;
}

function isExportedFunction(node: ts.FunctionDeclaration | ts.VariableStatement): boolean {
  const modifiers = ts.canHaveModifiers(node) ? ts.getModifiers(node) : undefined;
  return modifiers?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword) === true;
}

function lintSourceFile(
  checker: ts.TypeChecker,
  file: ts.SourceFile,
  relFile: string,
  antiSlopLines: 'all' | ReadonlySet<number> | null,
  checkUnboundedWaits: boolean,
  checkUnbrandedBoundaries: boolean,
): TypedLintFinding[] {
  const findings: TypedLintFinding[] = [];
  const suppressions = collectSuppressions(file);
  const isTs = /\.tsx?$|\.[mc]ts$/.test(relFile);
  const isTestFile = TEST_FILE_PATTERN.test(relFile);
  const inAspectMint = isAspectOrValidationModule(relFile);

  const lineHasAntiSlop = (node: ts.Node): boolean => {
    if (antiSlopLines === 'all') return true;
    if (antiSlopLines === null) return false;
    const pos = file.getLineAndCharacterOfPosition(node.getStart(file));
    return antiSlopLines.has(pos.line + 1);
  };

  const seenFindings = new Set<string>();
  const report = (node: ts.Node, rule: TypedLintRuleId, message: string): void => {
    const pos = file.getLineAndCharacterOfPosition(node.getStart(file));
    const line = pos.line + 1;
    const column = pos.character + 1;
    if (isSuppressed(suppressions, line, rule)) return;
    const key = `${line}:${column}:${rule}`;
    if (seenFindings.has(key)) return;
    seenFindings.add(key);
    findings.push({ file: relFile, line, column, rule, message });
  };

  if (isTs && checkUnboundedWaits && !UNBOUNDED_WAIT_IGNORED_PATTERNS.some((pattern) => pattern.test(relFile))) {
    for (const waitDiag of lintUnboundedWaits(checker, file)) {
      findings.push({
        file: relFile,
        line: waitDiag.line,
        column: waitDiag.column,
        rule: waitDiag.code,
        message: waitDiag.message,
      });
    }
  }

  const brandedMemo = new Map<ts.Type, boolean>();
  const linearMemo = new Map<ts.Type, boolean>();
  const stringMemo = new Map<ts.Type, boolean>();
  const promiseMemo = new Map<ts.Type, boolean>();
  const symbolFacts =
    isTs && !isTestFile
      ? precomputeSourceFileSymbolFacts(checker, file, linearMemo)
      : {
          nonDeclReads: new Map<ts.Symbol, number>(),
          exportedSyms: new Set<ts.Symbol>(),
          joinTaintedSyms: new Set<ts.Symbol>(),
          constArrayBounds: new Map<ts.Symbol, number>(),
          sortedSyms: new Set<ts.Symbol>(),
        };

  const checkBoundaryParamList = (params: readonly ts.ParameterDeclaration[]): void => {
    for (const param of params) {
      if (!ts.isIdentifier(param.name) || param.type === undefined) continue;
      const hint = BRANDED_PARAM_HINTS[param.name.text];
      if (hint === undefined) continue;
      const resolved = checker.getTypeFromTypeNode(param.type);
      const actualPrim = extractUnbrandedBoundaryPrimitive(checker, resolved, brandedMemo, new Set<ts.Type>());
      if (actualPrim === hint.primitive) {
        report(
          param,
          'HTS-UNBRANDED-BOUNDARY',
          `HTS-UNBRANDED-BOUNDARY: exported parameter \`${param.name.text}: ${hint.primitive}\` uses an unbranded or hollow-branded primitive; accept \`${hint.aspect}\` from @smoothbricks/aspects.`,
        );
      }
    }
  };

  const visit = (node: ts.Node): void => {
    // 1. Core JS/TS hygiene
    if (node.kind === ts.SyntaxKind.DebuggerStatement) {
      report(node, 'NO-DEBUGGER', 'NO-DEBUGGER: remove debugger statement.');
    } else if (
      ts.isVariableDeclarationList(node) &&
      (node.flags & (ts.NodeFlags.Let | ts.NodeFlags.Const | ts.NodeFlags.Using | ts.NodeFlags.AwaitUsing)) === 0 &&
      !isAmbientDeclaration(node)
    ) {
      report(node, 'NO-VAR', 'NO-VAR: use const or let instead of var.');
    } else if (ts.isCatchClause(node) && node.block.statements.length === 0) {
      const blockText = node.block.getText(file);
      const hasComment = /\/\/|\/\*/.test(blockText);
      if (!hasComment) {
        report(node.block, 'NO-EMPTY-CATCH', 'NO-EMPTY-CATCH: empty catch block swallows errors silently.');
      }
    } else if (ts.isCallExpression(node) && ts.isIdentifier(node.expression)) {
      const calleeName = node.expression.text;
      if (calleeName === 'eval') {
        report(node.expression, 'NO-EVAL', 'NO-EVAL: eval() is forbidden.');
      } else if (Object.hasOwn(RESTRICTED_GLOBALS, calleeName)) {
        const sym = checker.getSymbolAtLocation(node.expression);
        const declFile = sym?.declarations?.[0]?.getSourceFile().fileName ?? '';
        if (declFile === '' || /[\\/]typescript[\\/]lib[\\/]/.test(declFile)) {
          report(
            node.expression,
            'NO-RESTRICTED-GLOBALS',
            `NO-RESTRICTED-GLOBALS: ${RESTRICTED_GLOBALS[calleeName] ?? ''}`,
          );
        }
      }
    }

    // 2. TypeScript type-safety rules
    if (isTs) {
      if (node.kind === ts.SyntaxKind.AnyKeyword) {
        report(
          node,
          'NO-EXPLICIT-ANY',
          'NO-EXPLICIT-ANY: explicit `any` is forbidden; declare a concrete schema or generic.',
        );
      } else if (ts.isNonNullExpression(node)) {
        report(
          node,
          'NO-NON-NULL-ASSERTION',
          'NO-NON-NULL-ASSERTION: non-null assertion `!` is forbidden; narrow explicitly.',
        );
      } else if (ts.isTypeAssertionExpression(node)) {
        report(
          node,
          'CONSISTENT-TYPE-ASSERTIONS',
          'CONSISTENT-TYPE-ASSERTIONS: angle-bracket `<T>expr` type assertions are forbidden.',
        );
      } else if (ts.isAsExpression(node)) {
        if (!isConstAssertion(node) && isObjectLiteralExpression(node.expression)) {
          report(
            node,
            'CONSISTENT-TYPE-ASSERTIONS',
            'CONSISTENT-TYPE-ASSERTIONS: object literal type assertions (`{ ... } as T`) are forbidden; annotate the binding or use `satisfies`.',
          );
        } else if (!isSafeTypeAssertion(checker, node)) {
          report(
            node,
            'NO-UNSAFE-TYPE-ASSERTION',
            `NO-UNSAFE-TYPE-ASSERTION: unsafe type assertion \`as ${node.type.getText(file)}\`; thread precise types or validate with \`typia.json.createIsParse<ClosedType>()\`.`,
          );
        }
      }

      // NO-TYPIA-ON-OPEN-BAG (always enforced hermetically across every file, including omitted TypeArguments)
      if (ts.isCallExpression(node)) {
        const typiaHit = isTypiaCall(node);
        if (typiaHit !== null) {
          const openHit = resolveTypiaOpenBagReason(checker, file, node);
          if (openHit !== null) {
            report(
              node,
              'NO-TYPIA-ON-OPEN-BAG',
              `NO-TYPIA-ON-OPEN-BAG: ${typiaHit.label}${openHit.typeArgSuffix} validates an open/untyped schema (${openHit.reason}); declare a closed concrete interface and validate with \`typia.json.createIsParse<ClosedType>()\`.`,
            );
          }
        }

        // QUAD-LINEAR-IN-LOOP on loop-invariant linear collection scans and join-tainted string scans inside loops
        if (!isTestFile && lineHasAntiSlop(node) && ts.isPropertyAccessExpression(node.expression)) {
          const method = node.expression.name.text;
          const isCursorIndexOf = method === 'indexOf' && node.arguments.length >= 2;
          if (ARRAY_LINEAR_SCAN_METHODS.has(method) && !isCursorIndexOf) {
            const loop = enclosingRepeatingLoopWithinSameFn(node);
            if (loop !== null) {
              const recvExpr = unwrapParens(node.expression.expression);
              if (!exprDependsOnLoopLocal(checker, file, recvExpr, loop)) {
                const recvType = checker.getTypeAtLocation(recvExpr);
                if (
                  (method === 'includes' || method === 'indexOf' || method === 'lastIndexOf') &&
                  isStringLikeReceiverType(recvType, stringMemo)
                ) {
                  const isJoined =
                    isArrayJoinCall(checker, recvExpr, linearMemo) ||
                    (ts.isIdentifier(recvExpr) &&
                      (() => {
                        const sym = checker.getSymbolAtLocation(recvExpr);
                        return sym !== undefined && symbolFacts.joinTaintedSyms.has(sym);
                      })());
                  if (isJoined) {
                    report(
                      node,
                      'QUAD-LINEAR-IN-LOOP',
                      `QUAD-LINEAR-IN-LOOP: linear collection scan \`.${method}(...)\` on \`.join(...)\` result inside loop; pre-index the underlying elements before the loop into an O(1) lookup structure (radix/prefix index, composite-key table, or packed Uint32Array bitset for integer ordinals) instead of scanning a joined string.`,
                    );
                  }
                } else if (isArrayOrLinearCollectionType(checker, recvType, linearMemo)) {
                  const isSortedBypass =
                    (method === 'includes' || method === 'indexOf' || method === 'find' || method === 'findIndex') &&
                    (typeHasSortedBrandTag(recvType, new Set<ts.Type>()) ||
                      (ts.isCallExpression(recvExpr) &&
                        ts.isPropertyAccessExpression(recvExpr.expression) &&
                        (recvExpr.expression.name.text === 'sort' || recvExpr.expression.name.text === 'toSorted')) ||
                      (ts.isIdentifier(recvExpr) &&
                        (() => {
                          const sym = checker.getSymbolAtLocation(recvExpr);
                          return sym !== undefined && symbolFacts.sortedSyms.has(sym);
                        })()));
                  if (
                    !isSortedBypass &&
                    !isSmallConstLinearReceiver(checker, recvExpr, recvType, symbolFacts.constArrayBounds)
                  ) {
                    report(
                      node,
                      'QUAD-LINEAR-IN-LOOP',
                      `QUAD-LINEAR-IN-LOOP: linear collection scan \`.${method}(...)\` inside loop; pre-index before the loop into an O(1) lookup structure (radix/prefix index for byte/UTF-8 keys, packed Uint32Array bitset for integer ordinals, or precomputed key index) or use O(log N) binary search on a \`Sorted<T>\` array.`,
                    );
                  }
                }
              }
            }
          }
        }
      }

      // NO-FLOATING-PROMISE (expression statements + unread local PromiseLike VariableDeclarations)
      if (ts.isExpressionStatement(node) && !isHandledPromiseStatement(node)) {
        if (ts.isCallExpression(node.expression)) {
          const exprType = checker.getTypeAtLocation(node.expression);
          if (isPromiseLikeType(checker, exprType, promiseMemo)) {
            report(
              node.expression,
              'NO-FLOATING-PROMISE',
              'NO-FLOATING-PROMISE: floating Promise must be awaited, returned, or have explicit rejection handling attached.',
            );
          }
        }
      } else if (
        !isTestFile &&
        ts.isVariableDeclaration(node) &&
        ts.isIdentifier(node.name) &&
        node.initializer !== undefined &&
        !isAmbientDeclaration(node) &&
        !isExportedVariableDecl(node)
      ) {
        const init = unwrapParens(node.initializer);
        if (!isHandledPromiseExpression(init)) {
          const sym = checker.getSymbolAtLocation(node.name);
          if (
            sym !== undefined &&
            !symbolFacts.exportedSyms.has(sym) &&
            (symbolFacts.nonDeclReads.get(sym) ?? 0) === 0 &&
            isPromiseLikeType(checker, checker.getTypeAtLocation(init), promiseMemo)
          ) {
            report(
              init,
              'NO-FLOATING-PROMISE',
              'NO-FLOATING-PROMISE: Promise assigned to an unread local binding is still a floating Promise; await, return, or attach explicit rejection handling.',
            );
          }
        }
      }

      // HTS-UNBRANDED-BOUNDARY (enforced hermetically across exported boundaries outside Aspect mints)
      if (checkUnbrandedBoundaries && !inAspectMint) {
        if (ts.isFunctionDeclaration(node) && isExportedFunction(node)) {
          checkBoundaryParamList(node.parameters);
        } else if (ts.isVariableStatement(node) && isExportedFunction(node)) {
          for (const decl of node.declarationList.declarations) {
            if (
              decl.initializer !== undefined &&
              (ts.isArrowFunction(decl.initializer) || ts.isFunctionExpression(decl.initializer))
            ) {
              checkBoundaryParamList(decl.initializer.parameters);
            }
          }
        }
      }

      // NO-TIMER-TEST-WAITS in *.test.ts (always enforced hermetically across every test file)
      if (isTestFile && ts.isCallExpression(node)) {
        const exprText = node.expression.getText(file);
        if (exprText === 'setTimeout' || exprText === 'setInterval' || exprText === 'Bun.sleep') {
          report(
            node.expression,
            'NO-TIMER-TEST-WAITS',
            `NO-TIMER-TEST-WAITS: \`${exprText}\` is banned in tests; advance on readiness/completion signals or an injected clock.`,
          );
        } else if (
          ts.isPropertyAccessExpression(node.expression) &&
          (node.expression.name.text === 'toBeLessThan' || node.expression.name.text === 'toBeLessThanOrEqual') &&
          ts.isCallExpression(node.expression.expression) &&
          ts.isIdentifier(node.expression.expression.expression) &&
          node.expression.expression.expression.text === 'expect'
        ) {
          const subjectText = node.expression.expression.arguments[0]?.getText(file) ?? '';
          if (/\b(?:elapsed|durationMs|wallClock|latencyMs)\b|performance\.now\(\)|Date\.now\(\)/.test(subjectText)) {
            report(
              node,
              'NO-TIMER-TEST-WAITS',
              'NO-TIMER-TEST-WAITS: bare wall-clock performance assertions are banned inside parallel tests; use deterministic op counts or Class 3 A-B-B-A benchmarks.',
            );
          }
        }
      }

      // 3. Diff-ratcheted anti-slop rules (NO-ANY-OR-UNKNOWN-BAG, NO-HANDROLLED-TYPEGUARD)
      if (lineHasAntiSlop(node)) {
        // Rule 1: NO-ANY-OR-UNKNOWN-BAG
        if (ts.isTypeNode(node)) {
          const bagDesc = isOpenBagTypeNode(node);
          if (bagDesc !== null) {
            report(
              node,
              'NO-ANY-OR-UNKNOWN-BAG',
              `NO-ANY-OR-UNKNOWN-BAG: open bag type \`${bagDesc}\` is banned; declare a closed concrete interface or schema.`,
            );
          }
        } else if (
          ts.isIndexSignatureDeclaration(node) &&
          !ts.isTypeLiteralNode(node.parent) &&
          node.type !== undefined
        ) {
          const param = node.parameters[0];
          if (
            param?.type?.kind === ts.SyntaxKind.StringKeyword &&
            (node.type.kind === ts.SyntaxKind.AnyKeyword || node.type.kind === ts.SyntaxKind.UnknownKeyword)
          ) {
            const valKind = node.type.kind === ts.SyntaxKind.AnyKeyword ? 'any' : 'unknown';
            report(
              node,
              'NO-ANY-OR-UNKNOWN-BAG',
              `NO-ANY-OR-UNKNOWN-BAG: open index signature \`[k: string]: ${valKind}\` is banned; declare a closed concrete interface or schema.`,
            );
          }
        }

        // Rule 2: NO-HANDROLLED-TYPEGUARD
        if (!inAspectMint) {
          if (ts.isTypePredicateNode(node) && !isInEstablishJSDoc(file, node)) {
            report(
              node,
              'NO-HANDROLLED-TYPEGUARD',
              'NO-HANDROLLED-TYPEGUARD: hand-written type predicate (`x is T` / `asserts x is T`) is banned outside proven Aspect/schema mints; use `typia.json.createIsParse<ClosedType>()` or `typia.createIs<ClosedType>()`.',
            );
          } else if (
            ts.isFunctionDeclaration(node) &&
            node.name !== undefined &&
            BANNED_MANUAL_NARROWING_NAMES.has(node.name.text)
          ) {
            report(
              node.name,
              'NO-HANDROLLED-TYPEGUARD',
              `NO-HANDROLLED-TYPEGUARD: manual narrowing helper \`${node.name.text}\` is banned; validate once at the boundary with \`typia.json.createIsParse<ClosedType>()\` or \`typia.createIs<ClosedType>()\`.`,
            );
          } else if (
            ts.isCallExpression(node) &&
            ts.isIdentifier(node.expression) &&
            BANNED_MANUAL_NARROWING_NAMES.has(node.expression.text)
          ) {
            report(
              node.expression,
              'NO-HANDROLLED-TYPEGUARD',
              `NO-HANDROLLED-TYPEGUARD: calling manual narrowing helper \`${node.expression.text}\` is banned; validate with \`typia.json.createIsParse<ClosedType>()\` or \`typia.createIs<ClosedType>()\`.`,
            );
          } else if (ts.isBinaryExpression(node)) {
            for (const anchor of findObjectNotNullProbeAnchors(node)) {
              if (lineHasAntiSlop(anchor)) {
                report(
                  anchor,
                  'NO-HANDROLLED-TYPEGUARD',
                  'NO-HANDROLLED-TYPEGUARD: manual `typeof x === "object" && x !== null` probing is banned; validate once with `typia.json.createIsParse<ClosedType>()` or `typia.createIs<ClosedType>()`.',
                );
              }
            }
          }
        }
      }
    }

    ts.forEachChild(node, visit);
  };

  visit(file);
  return findings;
}

function resolveNearestTsconfig(root: string, filePath: string): string | null {
  const isTest = TEST_FILE_PATTERN.test(filePath);
  let dir = dirname(filePath);
  for (;;) {
    const candidates = isTest
      ? ['tsconfig.test.json', 'tsconfig.json', 'tsconfig.lib.json']
      : ['tsconfig.lib.json', 'tsconfig.json', 'tsconfig.test.json'];
    for (const name of candidates) {
      const candidate = join(dir, name);
      if (existsSync(candidate)) {
        return candidate;
      }
    }
    if (dir === root || dir === dirname(dir)) return null;
    dir = dirname(dir);
  }
}

/** Resolve the git base ref for `--anti-slop changed`, falling back to `HEAD~1` when on `main`. */
function readLocalGitRef(root: string, args: readonly string[]): string {
  // smoo-lint-ignore WAIT-SYNC-CHILD -- WHY unbounded: local git ref lookup reads local refs only
  const res = spawnSync('git', args, { cwd: root, encoding: 'utf8', timeout: 10_000 });
  return res.status === 0 ? res.stdout.trim() : '';
}

/** Resolve the git base ref for `--anti-slop changed`, falling back to `HEAD~1` when on `main`. */
export function resolveChangedBaseRef(root: string, baseRef?: string): string {
  const explicit = (baseRef ?? '').trim();
  if (explicit.length > 0) {
    return explicit;
  }
  const headSha = readLocalGitRef(root, ['rev-parse', '--verify', 'HEAD']);
  const mbSha = readLocalGitRef(root, ['merge-base', 'HEAD', 'main']);
  const parentSha = readLocalGitRef(root, ['rev-parse', '--verify', 'HEAD~1']);
  if (mbSha.length > 0 && mbSha !== headSha) {
    return mbSha;
  }
  if (parentSha.length > 0) {
    return parentSha;
  }
  return headSha.length > 0 ? headSha : 'HEAD';
}

/** Map each workspace-relative path to `'all'` (new/untracked file) or the set of 1-based added/changed lines. */
function changedLinesSinceBase(root: string, baseRef?: string): Map<string, 'all' | Set<number>> {
  const resolvedBase = resolveChangedBaseRef(root, baseRef);
  const changed = new Map<string, 'all' | Set<number>>();

  // New files added since base + untracked files get full-file anti-slop enforcement.
  const addedArgs = resolvedBase.length > 0 ? ['diff', '--name-only', '--diff-filter=A', resolvedBase] : null;
  if (addedArgs !== null) {
    const added = spawnSync('git', addedArgs, { cwd: root, encoding: 'utf8', timeout: 10_000 });
    if (added.status === 0) {
      for (const line of added.stdout.split('\n')) {
        const trimmed = line.trim();
        if (trimmed.length > 0) changed.set(trimmed.replaceAll('\\', '/'), 'all');
      }
    }
  }
  const untracked = spawnSync('git', ['ls-files', '--others', '--exclude-standard'], {
    cwd: root,
    encoding: 'utf8',
    timeout: 10_000,
  });
  if (untracked.status === 0) {
    for (const line of untracked.stdout.split('\n')) {
      const trimmed = line.trim();
      if (trimmed.length > 0) changed.set(trimmed.replaceAll('\\', '/'), 'all');
    }
  }

  // Modified pre-existing files get line-level hunk enforcement so untouched legacy lines are never blamed.
  if (resolvedBase.length > 0) {
    const diff = spawnSync('git', ['diff', '-U0', '--no-color', resolvedBase], {
      cwd: root,
      encoding: 'utf8',
      timeout: 15_000,
    });
    if (diff.status === 0) {
      let currentFile: string | null = null;
      for (const line of diff.stdout.split('\n')) {
        if (line.startsWith('+++ b/')) {
          currentFile = line.slice('+++ b/'.length).trim().replaceAll('\\', '/');
          continue;
        }
        if (currentFile === null || changed.get(currentFile) === 'all') continue;
        const hunk = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@/.exec(line);
        if (hunk === null) continue;
        const start = Number.parseInt(hunk[1] ?? '0', 10);
        const count = hunk[2] === undefined ? 1 : Number.parseInt(hunk[2], 10);
        if (count <= 0) continue;
        let lineSet = changed.get(currentFile);
        if (lineSet === undefined || lineSet === 'all') {
          lineSet = new Set<number>();
          changed.set(currentFile, lineSet);
        }
        for (let ln = start; ln < start + count; ln++) {
          lineSet.add(ln);
        }
      }
    }
  }
  return changed;
}

function defaultCompilerOptions(root: string): ts.CompilerOptions {
  return {
    strict: true,
    noEmit: true,
    allowJs: true,
    target: ts.ScriptTarget.ESNext,
    module: ts.ModuleKind.Preserve,
    moduleResolution: ts.ModuleResolutionKind.Bundler,
    skipLibCheck: true,
    typeRoots: [join(root, 'node_modules/@types')],
  };
}

function createProgramForGroup(root: string, configPath: string | null, files: readonly string[]): ts.Program {
  let compilerOptions = defaultCompilerOptions(root);
  const rootNames = new Set(files);
  if (configPath !== null) {
    const read = ts.readConfigFile(configPath, (path) => ts.sys.readFile(path));
    if (read.error === undefined && read.config !== undefined) {
      const parsed = ts.parseJsonConfigFileContent(read.config, ts.sys, dirname(configPath));
      compilerOptions = {
        ...parsed.options,
        noEmit: true,
        skipLibCheck: true,
        allowJs: true,
      };
      for (const fileName of parsed.fileNames) {
        rootNames.add(fileName);
      }
    }
  }
  return ts.createProgram([...rootNames], compilerOptions);
}

/**
 * Run the native TypeScript Compiler API typed-AST linter over `files` (workspace-relative or absolute paths).
 */
export function lintFilesWithTypedAst(
  root: string,
  files: readonly string[],
  options: TypedLintOptions = {},
): TypedLintFinding[] {
  const antiSlopMode = options.antiSlop ?? 'changed';
  const checkUnboundedWaits = options.checkUnboundedWaits ?? true;
  const checkUnbrandedBoundaries = options.checkUnbrandedBoundaries ?? antiSlopMode !== 'off';
  const changedMap = antiSlopMode === 'changed' ? changedLinesSinceBase(root, options.baseRef) : null;

  const effectiveInputs: readonly string[] =
    files.length === 0 && changedMap !== null
      ? [...changedMap.keys()].filter((rel) => /\.(?:[mc]?[jt]sx?)$/.test(rel))
      : files;

  const grouped = new Map<string, string[]>();
  for (const input of effectiveInputs) {
    const abs = isAbsolute(input) ? input : resolve(root, input);
    const rel = relative(root, abs).replaceAll('\\', '/');
    if (IGNORED_PATH_PATTERNS.some((pattern) => pattern.test(rel))) continue;
    if (!existsSync(abs)) continue;
    const config = resolveNearestTsconfig(root, abs) ?? '';
    let list = grouped.get(config);
    if (list === undefined) {
      list = [];
      grouped.set(config, list);
    }
    list.push(abs);
  }

  const findings: TypedLintFinding[] = [];
  for (const [configKey, groupFiles] of grouped) {
    const program = createProgramForGroup(root, configKey === '' ? null : configKey, groupFiles);
    const checker = program.getTypeChecker();
    for (const abs of groupFiles) {
      const sourceFile = program.getSourceFile(abs);
      if (sourceFile === undefined) continue;
      const rel = relative(root, abs).replaceAll('\\', '/');
      const antiSlopLines: 'all' | ReadonlySet<number> | null =
        antiSlopMode === 'all' || rel.startsWith('packages/4-devtools/cli/src/lint/')
          ? 'all'
          : (changedMap?.get(rel) ?? null);
      findings.push(
        ...lintSourceFile(checker, sourceFile, rel, antiSlopLines, checkUnboundedWaits, checkUnbrandedBoundaries),
      );
    }
  }
  return findings.sort((a, b) => a.file.localeCompare(b.file) || a.line - b.line || a.column - b.column);
}

/** Format typed-AST lint findings in concise stylish lines (`file:line:col [RULE] message`). */
export function formatTypedLintFindings(findings: readonly TypedLintFinding[]): string {
  return findings
    .map((finding) => `${finding.file}:${finding.line}:${finding.column} [${finding.rule}] ${finding.message}`)
    .join('\n');
}

/** CLI entry for `smoo lint`. Exits non-zero when any lint rule fires. */
export function runTypedAstLintCli(
  root: string,
  files: readonly string[],
  options: TypedLintOptions & { readonly json?: boolean } = {},
): void {
  const findings = lintFilesWithTypedAst(root, files, options);
  if (options.json === true) {
    console.log(JSON.stringify(findings, null, 2));
  } else if (findings.length > 0) {
    console.error(formatTypedLintFindings(findings));
  }
  if (findings.length > 0) {
    process.exitCode = 1;
  }
}
