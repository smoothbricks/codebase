// `deadline/no-unbounded-wait` and `deadline/unbounded-wait-why`: no TypeScript wait on another process without a
// bound (specs/cowshed/05_gateway.md, "Deadlines", "Enforcement"; specs/lmao/01r_transient_errors_and_retry.md,
// "TypeScript deadlines").
//
// Pure TypeScript Compiler API implementation with zero ESLint dependency.
import ts from 'typescript';

const RULE = 'deadline/no-unbounded-wait';
const ESCAPE = `\`// smoo-lint-ignore WAIT-* -- WHY unbounded: <what ends the wait>\``;
const PRIMITIVE =
  'Wait inside `deadline(op, peer, bound, (wait) => …)` (a request, answering TIMEOUT past its class bound) or `idle(op, holder, idleMs, (wait) => …)` (a long wait whose holder shows progress, answering SILENT) from @smoothbricks/lmao/errors/Deadline, ending your side of the wait on `wait.signal`';

export type WaitFinding = 'fetch' | 'connect' | 'exited' | 'event' | 'promise' | 'syncChild';

export interface WaitLintDiagnostic {
  readonly code:
    'WAIT-FETCH' | 'WAIT-CONNECT' | 'WAIT-EXIT' | 'WAIT-EVENT' | 'WAIT-PROMISE' | 'WAIT-SYNC-CHILD' | 'WAIT-WHY';
  readonly line: number;
  readonly column: number;
  readonly message: string;
}

const CODE_BY_KIND: Readonly<Record<WaitFinding, WaitLintDiagnostic['code']>> = {
  fetch: 'WAIT-FETCH',
  connect: 'WAIT-CONNECT',
  exited: 'WAIT-EXIT',
  event: 'WAIT-EVENT',
  promise: 'WAIT-PROMISE',
  syncChild: 'WAIT-SYNC-CHILD',
};

function formatWaitMessage(kind: WaitFinding, data: Readonly<Record<string, string>>): string {
  switch (kind) {
    case 'fetch':
      return `WAIT-FETCH: fetch without a \`signal\` waits as long as the server takes, and a server that never answers holds this process forever. Pass a bounded wait's signal: \`deadline(op, peer, bound, (wait) => fetch(url, { signal: wait.signal }))\` from @smoothbricks/lmao/errors/Deadline; or keep it with ${ESCAPE}.`;
    case 'connect':
      return `WAIT-CONNECT: \`${data.name ?? ''}\` connects to another process with no bound on the connect or its answer. ${PRIMITIVE}; or keep it with ${ESCAPE}.`;
    case 'exited':
      return `WAIT-EXIT: a child's \`exited\` settles only when the child exits, and a child stuck in the kernel never does. ${PRIMITIVE}; or keep it with ${ESCAPE}.`;
    case 'event':
      return `WAIT-EVENT: \`once(…, '${data.event ?? '…'}')\` on a child, socket or stream settles only when that peer acts. ${PRIMITIVE}, passing \`{ signal: wait.signal }\`; or keep it with ${ESCAPE}.`;
    case 'promise':
      return `WAIT-PROMISE: this promise settles only from a child's, socket's or stream's callback, so a peer that never calls back holds it forever. ${PRIMITIVE}; or keep it with ${ESCAPE}.`;
    case 'syncChild':
      return `WAIT-SYNC-CHILD: \`${data.name ?? ''}\` without \`timeout\` waits for the child's end with no bound${data.blocks ?? ''}. Pass \`timeout\`, the bound of the child's latency class; or keep it with ${ESCAPE}.`;
  }
}

/** One wait without a bound, at its 0-based TS span. */
export interface Finding {
  readonly kind: WaitFinding;
  readonly start: number;
  readonly end: number;
  readonly data: Readonly<Record<string, string>>;
}

type Origin = 'node' | 'bun' | 'lib' | 'deadline';

/** Where `symbol` is declared: @types/node, bun-types, a TypeScript lib, or lmao's Deadline module. */
function originOf(symbol: ts.Symbol): { readonly origin: Origin; readonly module: string } | null {
  for (const declaration of symbol.declarations ?? []) {
    const file = declaration.getSourceFile().fileName;
    const node = /[\\/]@types[\\/]node[\\/](?:.*[\\/])?([^\\/]+)\.d\.ts$/.exec(file);
    if (node !== null) return { origin: 'node', module: node[1] ?? '' };
    if (/[\\/]bun-types[\\/]/.test(file)) return { origin: 'bun', module: '' };
    if (/[\\/]lmao[\\/](?:src|dist[\\/]ts)[\\/]lib[\\/]errors[\\/]Deadline\.(?:d\.)?ts$/.test(file)) {
      return { origin: 'deadline', module: '' };
    }
    if (/[\\/]typescript[\\/]lib[\\/]lib\.[^\\/]+\.d\.ts$/.test(file) || /[\\/]undici-types[\\/]/.test(file)) {
      return { origin: 'lib', module: '' };
    }
  }
  return null;
}

function resolved(checker: ts.TypeChecker, symbol: ts.Symbol | undefined): ts.Symbol | undefined {
  return symbol !== undefined && (symbol.flags & ts.SymbolFlags.Alias) !== 0
    ? checker.getAliasedSymbol(symbol)
    : symbol;
}

/** The symbol a call's callee names, aliases followed. */
function calleeSymbol(checker: ts.TypeChecker, call: ts.CallExpression): ts.Symbol | undefined {
  const callee = ts.isPropertyAccessExpression(call.expression) ? call.expression.name : call.expression;
  return resolved(checker, checker.getSymbolAtLocation(callee));
}

/** A handle on another process's end of a wait: a child, a socket, a server, a stream, a Bun child. */
const PEER_HANDLES: Readonly<Record<string, true>> = {
  ChildProcess: true,
  Socket: true,
  Server: true,
  Readable: true,
  Writable: true,
  Duplex: true,
  Subprocess: true,
};

/** Whether `type`, one of its union members, or one of their bases is a peer handle declared in @types/node or bun-types. */
function isPeerHandle(checker: ts.TypeChecker, type: ts.Type, seen = new Set<ts.Symbol>()): boolean {
  if (type.isUnion()) return type.types.some((member) => isPeerHandle(checker, member, seen));
  const symbol = type.getSymbol();
  if (symbol === undefined || seen.has(symbol)) return false;
  seen.add(symbol);
  const origin = originOf(symbol)?.origin;
  if (PEER_HANDLES[symbol.name] === true && (origin === 'node' || origin === 'bun')) return true;
  for (const declaration of symbol.declarations ?? []) {
    if (!ts.isInterfaceDeclaration(declaration) && !ts.isClassDeclaration(declaration)) continue;
    for (const clause of declaration.heritageClauses ?? []) {
      for (const base of clause.types) {
        if (isPeerHandle(checker, checker.getTypeAtLocation(base), seen)) return true;
      }
    }
  }
  return false;
}

/** Whether `property` names `key` (`key: …`, `key`, `'key': …`, or a method). */
function names(property: ts.ObjectLiteralElementLike, key: string): boolean {
  const name = property.name;
  return name !== undefined && (ts.isIdentifier(name) || ts.isStringLiteral(name)) && name.text === key;
}

/** Whether an argument certainly carries `key`: a literal that names it, or a value whose type requires it. */
function carries(checker: ts.TypeChecker, argument: ts.Expression, key: string): boolean {
  if (ts.isObjectLiteralExpression(argument)) {
    return argument.properties.some(
      (property) =>
        names(property, key) || (ts.isSpreadAssignment(property) && carries(checker, property.expression, key)),
    );
  }
  const type = checker.getTypeAtLocation(argument);
  const members = type.isUnion() ? type.types : [type];
  return members.every((member) => {
    const property = checker.getPropertyOfType(member, key);
    return property !== undefined && (property.flags & ts.SymbolFlags.Optional) === 0;
  });
}

/** The child_process calls that wait for the child's end; `true` marks the synchronous ones. */
const CHILD_CALLS: Readonly<Record<string, boolean>> = {
  spawnSync: true,
  execSync: true,
  execFileSync: true,
  execFile: false,
  exec: false,
};
const CONNECTS: Readonly<Record<string, true>> = { connect: true, createConnection: true };

/** Whether `node` is a function, the shape a callback or a promise executor takes. */
function isFunctionNode(node: ts.Node): boolean {
  return ts.isArrowFunction(node) || ts.isFunctionExpression(node);
}

/** Whether `call` is a method call on a peer handle (`child.on(…)`, `socket.write(…)`, `server.close(…)`). */
function isPeerCall(checker: ts.TypeChecker, call: ts.Node): boolean {
  return (
    ts.isCallExpression(call) &&
    ts.isPropertyAccessExpression(call.expression) &&
    isPeerHandle(checker, checker.getTypeAtLocation(call.expression.expression))
  );
}

/** The name a function is declared under (`function onClose`, `const onClose = () => …`), if any. */
function declaredName(node: ts.Node): ts.Identifier | undefined {
  if (ts.isFunctionDeclaration(node)) return node.name;
  return isFunctionNode(node) && ts.isVariableDeclaration(node.parent) && ts.isIdentifier(node.parent.name)
    ? node.parent.name
    : undefined;
}

/**
 * Whether `callback` (a function, or a settler handed over as is) runs only as a peer handle's callback: it is an
 * argument of a peer call, or it is a named function whose every reference in `scope` is one.
 */
function runsOnlyFromPeers(checker: ts.TypeChecker, scope: ts.Node, callback: ts.Node): boolean {
  if (
    ts.isCallExpression(callback.parent) &&
    isPeerCall(checker, callback.parent) &&
    callback.parent.arguments.some((argument) => argument === callback)
  ) {
    return true;
  }
  const name = declaredName(callback);
  const symbol = name === undefined ? undefined : checker.getSymbolAtLocation(name);
  if (name === undefined || symbol === undefined) return false;
  let references = 0;
  let fromPeers = 0;
  const visit = (node: ts.Node): void => {
    if (ts.isIdentifier(node) && node !== name && checker.getSymbolAtLocation(node) === symbol) {
      references += 1;
      if (
        ts.isCallExpression(node.parent) &&
        isPeerCall(checker, node.parent) &&
        node.parent.arguments.some((argument) => argument === node)
      ) {
        fromPeers += 1;
      }
    }
    ts.forEachChild(node, visit);
  };
  ts.forEachChild(scope, visit);
  return references > 0 && references === fromPeers;
}

function settlesOnlyFromPeers(checker: ts.TypeChecker, scope: ts.Node, settlers: ReadonlySet<ts.Symbol>): boolean {
  let settles = 0;
  let fromPeers = 0;
  const visit = (node: ts.Node): void => {
    if (ts.isIdentifier(node) && !ts.isBindingElement(node.parent) && !ts.isParameter(node.parent)) {
      const symbol = ts.isShorthandPropertyAssignment(node.parent)
        ? checker.getShorthandAssignmentValueSymbol(node.parent)
        : checker.getSymbolAtLocation(node);
      if (symbol !== undefined && settlers.has(symbol)) {
        settles += 1;
        let callback: ts.Node | undefined =
          ts.isCallExpression(node.parent) && node.parent.expression !== node ? node : undefined;
        for (let up: ts.Node = node.parent; callback === undefined && up !== scope; up = up.parent) {
          if (isFunctionNode(up) || ts.isFunctionDeclaration(up)) callback = up;
        }
        if (callback !== undefined && runsOnlyFromPeers(checker, scope, callback)) fromPeers += 1;
      }
    }
    ts.forEachChild(node, visit);
  };
  ts.forEachChild(scope, visit);
  return settles > 0 && settles === fromPeers;
}

function withResolversSettlers(checker: ts.TypeChecker, declaration: ts.VariableDeclaration): Set<ts.Symbol> {
  const settlers = new Set<ts.Symbol>();
  if (!ts.isObjectBindingPattern(declaration.name)) return settlers;
  for (const element of declaration.name.elements) {
    const key = element.propertyName ?? element.name;
    if (!ts.isIdentifier(key) || (key.text !== 'resolve' && key.text !== 'reject') || !ts.isIdentifier(element.name)) {
      continue;
    }
    const symbol = checker.getSymbolAtLocation(element.name);
    if (symbol !== undefined) settlers.add(symbol);
  }
  return settlers;
}

function isGlobalPromise(checker: ts.TypeChecker, expression: ts.Expression): boolean {
  if (!ts.isIdentifier(expression) || expression.text !== 'Promise') return false;
  const symbol = checker.getSymbolAtLocation(expression);
  return symbol !== undefined && originOf(symbol)?.origin === 'lib';
}

/** Every wait in `file` without a bound. */
export function walkWaits(checker: ts.TypeChecker, file: ts.SourceFile): Finding[] {
  const found: Finding[] = [];
  const report = (kind: WaitFinding, node: ts.Node, data: Record<string, string> = {}) => {
    found.push({ kind, start: node.getStart(file), end: node.getEnd(), data });
  };
  const visit = (node: ts.Node, bounded: boolean): void => {
    let boundsItsCallbacks = false;
    if (ts.isCallExpression(node)) {
      const symbol = calleeSymbol(checker, node);
      const where = symbol === undefined ? null : originOf(symbol);
      const name = symbol?.name ?? '';
      const declaration = symbol?.declarations?.[0];
      const isStatic =
        declaration !== undefined && (ts.getCombinedModifierFlags(declaration) & ts.ModifierFlags.Static) !== 0;
      const isMethod =
        declaration !== undefined && (ts.isMethodSignature(declaration) || ts.isMethodDeclaration(declaration));
      if (where?.origin === 'deadline' && (name === 'deadline' || name === 'idle')) {
        boundsItsCallbacks = true;
      } else if (name === 'fetch' && (where?.origin === 'lib' || where?.origin === 'node' || where?.origin === 'bun')) {
        const init = node.arguments[1];
        if (init === undefined || !carries(checker, init, 'signal')) report('fetch', node.expression);
      } else if (
        !bounded &&
        CONNECTS[name] === true &&
        ((where?.origin === 'node' && (where.module === 'net' || where.module === 'tls')) || where?.origin === 'bun')
      ) {
        report('connect', node.expression, { name: node.expression.getText(file) });
      } else if (
        (where?.origin === 'node' && where.module === 'child_process' && Object.hasOwn(CHILD_CALLS, name)) ||
        (where?.origin === 'bun' && name === 'spawnSync')
      ) {
        const synchronous = CHILD_CALLS[name] !== false;
        if ((synchronous || !bounded) && !node.arguments.some((argument) => carries(checker, argument, 'timeout'))) {
          report('syncChild', node.expression, {
            name: node.expression.getText(file),
            blocks: synchronous ? ', and blocks this whole process, its timers included, until then' : '',
          });
        }
      } else if (
        !bounded &&
        name === 'once' &&
        where?.origin === 'node' &&
        where.module === 'events' &&
        (!isMethod || isStatic)
      ) {
        const [emitter, event, options] = node.arguments;
        if (
          emitter !== undefined &&
          isPeerHandle(checker, checker.getTypeAtLocation(emitter)) &&
          (options === undefined || !carries(checker, options, 'signal'))
        ) {
          report('event', node.expression, {
            event: event !== undefined && ts.isStringLiteral(event) ? event.text : '…',
          });
        }
      }
    } else if (!bounded && ts.isPropertyAccessExpression(node) && node.name.text === 'exited') {
      const symbol = resolved(checker, checker.getSymbolAtLocation(node.name));
      if (symbol !== undefined && originOf(symbol)?.origin === 'bun') report('exited', node);
    } else if (!bounded && ts.isNewExpression(node) && isGlobalPromise(checker, node.expression)) {
      const executor = node.arguments?.[0];
      if (executor !== undefined && (ts.isArrowFunction(executor) || ts.isFunctionExpression(executor))) {
        const settlers = new Set<ts.Symbol>();
        for (const parameter of executor.parameters.slice(0, 2)) {
          const symbol = ts.isIdentifier(parameter.name) ? checker.getSymbolAtLocation(parameter.name) : undefined;
          if (symbol !== undefined) settlers.add(symbol);
        }
        if (settlesOnlyFromPeers(checker, executor.body, settlers)) report('promise', node);
      }
    } else if (
      !bounded &&
      ts.isVariableDeclaration(node) &&
      node.initializer !== undefined &&
      ts.isCallExpression(node.initializer) &&
      ts.isPropertyAccessExpression(node.initializer.expression) &&
      node.initializer.expression.name.text === 'withResolvers' &&
      isGlobalPromise(checker, node.initializer.expression.expression)
    ) {
      let scope: ts.Node = node;
      while (!ts.isSourceFile(scope) && !ts.isBlock(scope)) scope = scope.parent;
      if (settlesOnlyFromPeers(checker, scope, withResolversSettlers(checker, node)))
        report('promise', node.initializer);
    }
    ts.forEachChild(node, (child) => visit(child, bounded || (boundsItsCallbacks && isFunctionNode(child))));
  };
  visit(file, false);
  return found;
}

const WAIT_DIRECTIVE =
  /^\s*(?:eslint-disable(?<scope>-next-line|-line)?|smoo-lint-ignore(?<smooScope>-next-line|-line)?)(?=\s|$)(?<rest>[\s\S]*)$/;

interface ParsedWaitDirective {
  readonly line: number;
  readonly column: number;
  readonly isNextLine: boolean;
  readonly suppressedLine: number | null;
  readonly violation?: string;
}

/** Collect every comment range in `file` via TypeScript's AST (immune to regex/template desync). */
export function collectAstComments(
  file: ts.SourceFile,
): Array<{ readonly pos: number; readonly end: number; readonly text: string }> {
  const seen = new Set<number>();
  const comments: Array<{ readonly pos: number; readonly end: number; readonly text: string }> = [];
  const addRanges = (ranges: readonly ts.CommentRange[] | undefined): void => {
    if (ranges === undefined) return;
    for (const range of ranges) {
      if (seen.has(range.pos)) continue;
      seen.add(range.pos);
      comments.push({ pos: range.pos, end: range.end, text: file.text.slice(range.pos, range.end) });
    }
  };
  const visit = (node: ts.Node): void => {
    addRanges(ts.getLeadingCommentRanges(file.text, node.pos));
    addRanges(ts.getTrailingCommentRanges(file.text, node.end));
    ts.forEachChild(node, visit);
  };
  visit(file);
  addRanges(ts.getLeadingCommentRanges(file.text, file.endOfFileToken.pos));
  return comments.sort((a, b) => a.pos - b.pos);
}

function scanWaitDirectives(file: ts.SourceFile): ParsedWaitDirective[] {
  const directives: ParsedWaitDirective[] = [];
  for (const comment of collectAstComments(file)) {
    const raw = comment.text;
    const body = raw.startsWith('//') ? raw.slice(2) : raw.slice(2, -2);
    const match = WAIT_DIRECTIVE.exec(body);
    if (match === null) continue;
    const pos = file.getLineAndCharacterOfPosition(comment.pos);
    const line = pos.line + 1;
    const column = pos.character + 1;
    const scope = match.groups?.scope ?? match.groups?.smooScope ?? '';
    const isSmoo = raw.includes('smoo-lint-ignore');
    const rest = match.groups?.rest ?? '';
    const separator = rest.search(/\s-{2,}\s/);
    const rules = (separator < 0 ? rest : rest.slice(0, separator))
      .split(',')
      .map((rule) => rule.trim())
      .filter((rule) => rule !== '');
    const description =
      separator < 0
        ? ''
        : rest
            .slice(separator)
            .replace(/^\s-{2,}\s/, '')
            .trim();

    const targetsWait = rules.some((r) => r === RULE || r === 'WAIT-*' || r.startsWith('WAIT-'));
    if (rules.length === 0) {
      directives.push({
        line,
        column,
        isNextLine: false,
        suppressedLine: null,
        violation: `WAIT-WHY: a directive that names no rule disables ${RULE} with every other rule; name the rules it disables, and for a kept wait write ${ESCAPE}.`,
      });
    } else if (targetsWait) {
      const isNextLine = scope === '-next-line' || (isSmoo && scope === '');
      if (!isNextLine) {
        directives.push({
          line,
          column,
          isNextLine: false,
          suppressedLine: null,
          violation: `WAIT-WHY: ${RULE} is disabled for one statement only, on the line above it: ${ESCAPE}.`,
        });
      } else if (!/^WHY unbounded: \S/.test(description)) {
        directives.push({
          line,
          column,
          isNextLine: true,
          suppressedLine: line + 1,
          violation: `WAIT-WHY: a kept wait states what ends it: ${ESCAPE}. A peer that can stall the wait forever is no reason; bound the wait instead.`,
        });
      } else {
        directives.push({
          line,
          column,
          isNextLine: true,
          suppressedLine: line + 1,
        });
      }
    }
  }
  return directives;
}

/** Run `no-unbounded-wait` + `unbounded-wait-why` on one TypeScript source file. */
export function lintUnboundedWaits(checker: ts.TypeChecker, file: ts.SourceFile): WaitLintDiagnostic[] {
  const diagnostics: WaitLintDiagnostic[] = [];
  const directives = scanWaitDirectives(file);
  const suppressedLines = new Set<number>();
  for (const directive of directives) {
    if (directive.violation !== undefined) {
      diagnostics.push({
        code: 'WAIT-WHY',
        line: directive.line,
        column: directive.column,
        message: directive.violation,
      });
    }
    if (directive.suppressedLine !== null) {
      suppressedLines.add(directive.suppressedLine);
    }
  }
  for (const finding of walkWaits(checker, file)) {
    const pos = file.getLineAndCharacterOfPosition(finding.start);
    const line = pos.line + 1;
    if (suppressedLines.has(line)) continue;
    diagnostics.push({
      code: CODE_BY_KIND[finding.kind],
      line,
      column: pos.character + 1,
      message: formatWaitMessage(finding.kind, finding.data),
    });
  }
  return diagnostics;
}
