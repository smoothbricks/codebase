import typia from 'typia';
import type { NxPolicyIssue } from './workspace-config-policy.js';

export const NO_SERIAL_HEAVY_TARGET_CHAIN = 'NO_SERIAL_HEAVY_TARGET_CHAIN';

const CHECKED_EXECUTORS = new Set(['nx:run-commands', '@smoothbricks/nx-plugin:bounded-exec']);
const CARGO_HEAVY_SUBCOMMANDS = new Set(['build', 'test', 'nextest', 'clippy', 'check', 'rustc', 'zigbuild']);
const GO_HEAVY_SUBCOMMANDS = new Set(['build', 'test', 'vet', 'generate']);
const STSC_NON_HEAVY_SUBCOMMANDS = new Set(['version', 'help', '--version', '-v', '--help', '-h']);
const SHELL_INTERPRETERS = new Set(['sh', 'bash', 'dash', 'zsh']);

interface RunCommandEntry {
  command: string;
}

interface RunCommandsOptions {
  command?: string;
  commands?: Array<string | RunCommandEntry>;
  parallel?: boolean;
}

interface RunCommandsTarget {
  executor?: string;
  options?: RunCommandsOptions;
  configurations?: Record<string, RunCommandsOptions>;
}

const isRunCommandsTarget = typia.createIs<RunCommandsTarget>();

type TokenKind = 'word' | 'op';

interface ShellToken {
  kind: TokenKind;
  value: string;
}

type InvocationCategory = 'compiler' | 'script' | 'test';

interface HeavyInvocation {
  label: string;
  category: InvocationCategory;
  outputs: string[];
  inputs: string[];
  tsConfigRole?: string | null;
}

interface ChainViolation {
  kind: 'compile-and-run' | 'multi-bun' | 'multi-heavy';
  invocations: HeavyInvocation[];
}

interface BlockAnalysis {
  heavy: HeavyInvocation[];
  loopViolations: string[];
  branchViolations: ChainViolation[];
}

function stripQuotes(token: string): string {
  let out = '';
  let quote: "'" | '"' | null = null;
  for (let i = 0; i < token.length; i++) {
    const ch = token.charAt(i);
    if (quote === "'") {
      if (ch === "'") {
        quote = null;
      } else {
        out += ch;
      }
      continue;
    }
    if (quote === '"') {
      if (ch === '\\' && i + 1 < token.length) {
        out += token.charAt(i + 1);
        i++;
      } else if (ch === '"') {
        quote = null;
      } else {
        out += ch;
      }
      continue;
    }
    if (ch === "'" || ch === '"') {
      quote = ch;
    } else if (ch === '\\' && i + 1 < token.length) {
      out += token.charAt(i + 1);
      i++;
    } else {
      out += ch;
    }
  }
  return out;
}

function tokenizeShell(command: string): ShellToken[] {
  const tokens: ShellToken[] = [];
  let i = 0;
  const len = command.length;

  while (i < len) {
    const ch = command.charAt(i);
    if (ch === ' ' || ch === '\t' || ch === '\r') {
      i++;
      continue;
    }
    if (ch === '\n') {
      tokens.push({ kind: 'op', value: ';' });
      i++;
      continue;
    }
    if (ch === '#') {
      while (i < len && command.charAt(i) !== '\n') {
        i++;
      }
      continue;
    }
    const two = command.slice(i, i + 2);
    if (two === '&&' || two === '||' || two === ';;') {
      tokens.push({ kind: 'op', value: two });
      i += 2;
      continue;
    }
    if (ch === ';' || ch === '|' || ch === '&' || ch === '(' || ch === ')') {
      tokens.push({ kind: 'op', value: ch });
      i++;
      continue;
    }

    let word = '';
    let quote: "'" | '"' | null = null;
    let substDepth = 0;
    while (i < len) {
      const c = command.charAt(i);
      if (quote === "'") {
        word += c;
        if (c === "'") {
          quote = null;
        }
        i++;
        continue;
      }
      if (quote === '"') {
        word += c;
        if (c === '\\' && i + 1 < len) {
          word += command.charAt(i + 1);
          i += 2;
          continue;
        }
        if (c === '"') {
          quote = null;
        }
        i++;
        continue;
      }
      if (substDepth > 0) {
        word += c;
        if (c === '(') {
          substDepth++;
        } else if (c === ')') {
          substDepth--;
        } else if (c === "'" || c === '"') {
          quote = c;
        } else if (c === '\\' && i + 1 < len) {
          word += command.charAt(i + 1);
          i += 2;
          continue;
        }
        i++;
        continue;
      }
      if (
        c === ' ' ||
        c === '\t' ||
        c === '\r' ||
        c === '\n' ||
        c === ';' ||
        c === '|' ||
        c === '&' ||
        c === '(' ||
        c === ')'
      ) {
        break;
      }
      if (c === '$' && command.charAt(i + 1) === '(') {
        word += '$(';
        substDepth = 1;
        i += 2;
        continue;
      }
      if (c === "'" || c === '"') {
        quote = c;
        word += c;
        i++;
        continue;
      }
      if (c === '\\' && i + 1 < len) {
        word += c + command.charAt(i + 1);
        i += 2;
        continue;
      }
      word += c;
      i++;
    }
    if (word.length > 0) {
      tokens.push({ kind: 'word', value: word });
    }
  }
  return tokens;
}

function basename(pathLike: string): string {
  const normalized = pathLike.replaceAll('\\', '/');
  const idx = normalized.lastIndexOf('/');
  return idx === -1 ? normalized : normalized.slice(idx + 1);
}

function normalizePathToken(raw: string): string {
  return stripQuotes(raw).replace(/^\.\//, '');
}

function isEnvAssignment(token: string): boolean {
  return /^[A-Za-z_][A-Za-z0-9_]*=/.test(token);
}

function recordVariableAssignments(words: readonly string[], varAliases: Map<string, string>): void {
  for (const raw of words) {
    const clean = stripQuotes(raw);
    const eq = clean.indexOf('=');
    if (eq <= 0) {
      return;
    }
    const name = clean.slice(0, eq);
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
      return;
    }
  }
  for (const raw of words) {
    const clean = stripQuotes(raw);
    const eq = clean.indexOf('=');
    const name = clean.slice(0, eq);
    const value = clean.slice(eq + 1);
    if (value.length > 0 && !value.includes('$(')) {
      varAliases.set(name, value);
    }
  }
}

function resolveCommandWord(raw: string, varAliases: ReadonlyMap<string, string>): string {
  const clean = stripQuotes(raw);
  const match = /^\$\{?([A-Za-z_][A-Za-z0-9_]*)\}?$/.exec(clean);
  if (match !== null) {
    const varName = match[1];
    if (varName !== undefined) {
      const resolved = varAliases.get(varName);
      if (resolved !== undefined) {
        return resolved;
      }
    }
  }
  return clean;
}

function unwrapSubshellCommand(words: readonly string[]): string | null {
  const first = words[0];
  if (words.length < 3 || first === undefined) {
    return null;
  }
  const cmd = basename(stripQuotes(first));
  if (!SHELL_INTERPRETERS.has(cmd)) {
    return null;
  }
  for (let i = 1; i < words.length - 1; i++) {
    const rawFlag = words[i];
    const nextArg = words[i + 1];
    if (rawFlag === undefined || nextArg === undefined) {
      continue;
    }
    const flag = stripQuotes(rawFlag);
    if (flag === '-c' || /^-[a-zA-Z]*c[a-zA-Z]*$/.test(flag)) {
      return stripQuotes(nextArg);
    }
  }
  return null;
}

function extractTsConfigRole(words: readonly string[], startIndex: number): string | null {
  for (let i = startIndex; i < words.length; i++) {
    const raw = words[i];
    if (raw === undefined) continue;
    const clean = stripQuotes(raw);
    let configPath: string | null = null;
    if (clean === '-p' || clean === '--project') {
      const next = words[i + 1];
      if (next !== undefined) {
        configPath = stripQuotes(next);
        i++;
      }
    } else if (clean.startsWith('--project=')) {
      configPath = clean.slice('--project='.length);
    } else if (clean.startsWith('-p=')) {
      configPath = clean.slice('-p='.length);
    }
    if (configPath !== null) {
      const file = basename(configPath);
      const match = /^tsconfig\.([A-Za-z0-9._-]+)\.json$/.exec(file);
      if (match?.[1] !== undefined) {
        return match[1];
      }
    }
  }
  return null;
}

function extractOutputsAndInputs(
  words: readonly string[],
  startIndex: number,
): { outputs: string[]; inputs: string[] } {
  const outputs: string[] = [];
  const inputs: string[] = [];
  for (let i = startIndex; i < words.length; i++) {
    const raw = words[i];
    if (raw === undefined) {
      continue;
    }
    const clean = stripQuotes(raw);
    if (clean === '>' || clean === '1>') {
      const next = words[i + 1];
      if (next !== undefined) {
        outputs.push(normalizePathToken(next));
        i++;
      }
      continue;
    }
    if (clean.startsWith('>') && clean.length > 1 && !clean.startsWith('>>')) {
      outputs.push(normalizePathToken(clean.slice(1)));
      continue;
    }
    if (clean === '--out' || clean === '-o' || clean === '--sts-module' || clean === '--out-dir') {
      const next = words[i + 1];
      if (next !== undefined) {
        outputs.push(normalizePathToken(next));
        i++;
      }
      continue;
    }
    if (clean.startsWith('--out=')) {
      outputs.push(normalizePathToken(clean.slice('--out='.length)));
      continue;
    }
    if (clean.startsWith('--out-dir=')) {
      outputs.push(normalizePathToken(clean.slice('--out-dir='.length)));
      continue;
    }
    if (clean.startsWith('--sts-module=')) {
      outputs.push(normalizePathToken(clean.slice('--sts-module='.length)));
      continue;
    }
    if (clean.startsWith('-o') && clean.length > 2) {
      outputs.push(normalizePathToken(clean.slice(2)));
      continue;
    }
    if (!clean.startsWith('-')) {
      inputs.push(normalizePathToken(raw));
    } else if (clean.includes('=')) {
      const eq = clean.indexOf('=');
      const val = clean.slice(eq + 1);
      if (val.length > 0) {
        inputs.push(normalizePathToken(val));
      }
    }
  }
  return { outputs, inputs };
}

function classifySimpleCommand(
  words: readonly string[],
  varAliases: ReadonlyMap<string, string>,
): HeavyInvocation | null {
  let idx = 0;
  while (idx < words.length) {
    const current = words[idx];
    if (current === undefined) {
      break;
    }
    const clean = stripQuotes(current);
    if (isEnvAssignment(clean)) {
      idx++;
      continue;
    }
    if (clean === 'exec' || clean === 'time' || clean === 'nohup' || clean === 'command' || clean === 'builtin') {
      idx++;
      continue;
    }
    if (clean === 'nice') {
      idx++;
      const nextWord = words[idx];
      if (nextWord !== undefined && stripQuotes(nextWord) === '-n') {
        idx += 2;
      }
      continue;
    }
    if (clean === 'env') {
      idx++;
      while (idx < words.length) {
        const envWord = words[idx];
        if (envWord === undefined) {
          break;
        }
        const arg = stripQuotes(envWord);
        if (arg === '-u' || arg === '--unset') {
          idx += 2;
          continue;
        }
        if (arg.startsWith('-') || isEnvAssignment(arg)) {
          idx++;
          continue;
        }
        break;
      }
      continue;
    }
    break;
  }

  const headWord = words[idx];
  if (headWord === undefined) {
    return null;
  }

  let cmd = basename(resolveCommandWord(headWord, varAliases));
  let argStart = idx + 1;

  if (cmd === 'bun' || cmd === 'node' || cmd === 'npx' || cmd === 'bunx') {
    let probe = argStart;
    let hasEvalFlag = false;
    while (probe < words.length) {
      const probeWord = words[probe];
      if (probeWord === undefined) {
        break;
      }
      const arg = stripQuotes(probeWord);
      if (arg === '-e' || arg === '--eval' || arg === '-p' || arg === '--print') {
        hasEvalFlag = true;
        probe += 2;
        continue;
      }
      if (arg.startsWith('--eval=') || arg.startsWith('--print=')) {
        hasEvalFlag = true;
        probe++;
        continue;
      }
      if (
        arg === '--preload' ||
        arg === '-r' ||
        arg === '--cwd' ||
        arg === '--config' ||
        arg === '--env-file' ||
        arg === '--conditions' ||
        arg === '-C'
      ) {
        probe += 2;
        continue;
      }
      if (arg.startsWith('-')) {
        probe++;
        continue;
      }
      break;
    }
    const subWord = words[probe];
    if (subWord !== undefined) {
      const subRaw = stripQuotes(subWord);
      if (cmd === 'bun' && subRaw === 'test') {
        const { outputs, inputs } = extractOutputsAndInputs(words, probe + 1);
        return { label: 'bun test', category: 'test', outputs, inputs };
      }
      const subBase = basename(subRaw);
      if (
        subBase === 'bend-emit' ||
        subBase === 'tsc' ||
        subBase === 'ttsc' ||
        subBase === 'stsc' ||
        subBase === 'scriptc' ||
        subBase === 'rustc'
      ) {
        cmd = subBase;
        argStart = probe + 1;
      } else {
        const { outputs, inputs } = extractOutputsAndInputs(words, probe);
        return { label: cmd, category: 'script', outputs, inputs };
      }
    } else if (hasEvalFlag) {
      const { outputs, inputs } = extractOutputsAndInputs(words, argStart);
      return { label: cmd, category: 'script', outputs, inputs };
    } else {
      return null;
    }
  }

  if (cmd === 'scriptc') {
    const subWord = words[argStart];
    const sub = subWord !== undefined ? stripQuotes(subWord) : null;
    if (sub === 'build') {
      const { outputs, inputs } = extractOutputsAndInputs(words, argStart + 1);
      return { label: `${cmd} build`, category: 'compiler', outputs, inputs };
    }
    return null;
  }

  if (cmd === 'stsc') {
    const subWord = words[argStart];
    const sub = subWord !== undefined ? stripQuotes(subWord) : null;
    if (sub !== null && STSC_NON_HEAVY_SUBCOMMANDS.has(sub)) {
      return null;
    }
    const { outputs, inputs } = extractOutputsAndInputs(
      words,
      sub !== null && !sub.startsWith('-') ? argStart + 1 : argStart,
    );
    const label = sub !== null && !sub.startsWith('-') ? `stsc ${sub}` : 'stsc';
    return { label, category: 'compiler', outputs, inputs };
  }

  if (cmd === 'cargo') {
    let probe = argStart;
    while (probe < words.length) {
      const w = words[probe];
      if (w === undefined || !stripQuotes(w).startsWith('+')) {
        break;
      }
      probe++;
    }
    const subWord = words[probe];
    const sub = subWord !== undefined ? stripQuotes(subWord) : null;
    if (sub !== null && CARGO_HEAVY_SUBCOMMANDS.has(sub)) {
      const { outputs, inputs } = extractOutputsAndInputs(words, probe + 1);
      return { label: `cargo ${sub}`, category: 'compiler', outputs, inputs };
    }
    return null;
  }

  if (cmd === 'rustc') {
    const { outputs, inputs } = extractOutputsAndInputs(words, argStart);
    return { label: 'rustc', category: 'compiler', outputs, inputs };
  }

  if (cmd === 'tsc' || cmd === 'ttsc') {
    const { outputs, inputs } = extractOutputsAndInputs(words, argStart);
    return {
      label: cmd,
      category: 'compiler',
      outputs,
      inputs,
      tsConfigRole: extractTsConfigRole(words, argStart),
    };
  }

  if (cmd === 'bend-emit') {
    const { outputs, inputs } = extractOutputsAndInputs(words, argStart);
    return { label: cmd, category: 'compiler', outputs, inputs };
  }

  if (cmd === 'zig') {
    const subWord = words[argStart];
    const sub = subWord !== undefined ? stripQuotes(subWord) : null;
    if (sub === 'cc' || sub === 'c++' || sub === 'build') {
      const { outputs, inputs } = extractOutputsAndInputs(words, argStart + 1);
      return { label: `zig ${sub}`, category: 'compiler', outputs, inputs };
    }
    return null;
  }

  if (cmd === 'clang' || cmd === 'clang++' || cmd.endsWith('-clang') || cmd.endsWith('-clang++')) {
    const { outputs, inputs } = extractOutputsAndInputs(words, argStart);
    return { label: cmd, category: 'compiler', outputs, inputs };
  }

  if (cmd === 'go') {
    const subWord = words[argStart];
    const sub = subWord !== undefined ? stripQuotes(subWord) : null;
    if (sub !== null && GO_HEAVY_SUBCOMMANDS.has(sub)) {
      const { outputs, inputs } = extractOutputsAndInputs(words, argStart + 1);
      return { label: `go ${sub}`, category: 'compiler', outputs, inputs };
    }
    return null;
  }

  if (SHELL_INTERPRETERS.has(cmd)) {
    let probe = argStart;
    while (probe < words.length) {
      const w = words[probe];
      if (w === undefined) break;
      const arg = stripQuotes(w);
      if (arg === '--') {
        probe++;
        break;
      }
      if (arg.startsWith('-')) {
        probe++;
        continue;
      }
      break;
    }
    if (words[probe] !== undefined) {
      const { outputs, inputs } = extractOutputsAndInputs(words, probe);
      return { label: cmd, category: 'script', outputs, inputs };
    }
    return null;
  }

  return null;
}

function findIndependentHeavyRoots(invocations: readonly HeavyInvocation[]): HeavyInvocation[] {
  const producedOutputs = new Set<string>();
  const independentRoots: HeavyInvocation[] = [];

  for (const inv of invocations) {
    const consumesPriorOutput = inv.inputs.some((input) => producedOutputs.has(input));
    if (!consumesPriorOutput) {
      independentRoots.push(inv);
    }
    for (const out of inv.outputs) {
      producedOutputs.add(out);
    }
  }
  return independentRoots;
}

function detectSequenceViolation(invocations: readonly HeavyInvocation[]): ChainViolation | null {
  if (invocations.length < 2) {
    return null;
  }

  const compilers = invocations.filter((inv) => inv.category === 'compiler');
  const scriptsAndTests = invocations.filter((inv) => inv.category === 'script' || inv.category === 'test');
  if (compilers.length >= 1 && scriptsAndTests.length >= 1) {
    return {
      kind: 'compile-and-run',
      invocations: [...invocations],
    };
  }

  const bunInvocations = invocations.filter((inv) => inv.label === 'bun' || inv.label === 'bun test');
  if (bunInvocations.length >= 2) {
    return {
      kind: 'multi-bun',
      invocations: bunInvocations,
    };
  }

  const heavyOnly = invocations.filter((inv) => inv.category === 'compiler' || inv.category === 'test');
  const independentRoots = findIndependentHeavyRoots(heavyOnly);
  if (independentRoots.length >= 2) {
    return {
      kind: 'multi-heavy',
      invocations: independentRoots,
    };
  }

  return null;
}

function formatChainViolationMessage(violation: ChainViolation, targetLabel: string): string {
  const labels = violation.invocations.map((inv) => inv.label).join(', ');
  if (violation.kind === 'compile-and-run') {
    const tsCompilerWithRole = violation.invocations.find(
      (inv) => inv.category === 'compiler' && typeof inv.tsConfigRole === 'string' && inv.tsConfigRole.length > 0,
    );
    const leafHint =
      tsCompilerWithRole?.tsConfigRole !== undefined && tsCompilerWithRole.tsConfigRole !== null
        ? `Split the emit step into its own cached leaf target (e.g. "tsc-${tsCompilerWithRole.tsConfigRole}", inferred from tsconfig.${tsCompilerWithRole.tsConfigRole}.json) and declare dependsOn: ["tsc-${tsCompilerWithRole.tsConfigRole}"] on ${targetLabel} (or aggregate via dependsOn + nx:noop).`
        : `Split the compiler step into its own cached leaf target and declare dependsOn on that leaf from ${targetLabel} (or aggregate via dependsOn + nx:noop).`;
    return (
      `[${NO_SERIAL_HEAVY_TARGET_CHAIN}] ${targetLabel} chains compiler and script/test invocations serially (${labels}). ` +
      leafHint
    );
  }
  if (violation.kind === 'multi-bun') {
    return (
      `[${NO_SERIAL_HEAVY_TARGET_CHAIN}] ${targetLabel} chains ${violation.invocations.length} serial Bun invocations (${labels}). ` +
      'Split them into separate parallel Nx leaf targets aggregated via dependsOn + nx:noop (or a single runner script).'
    );
  }
  return (
    `[${NO_SERIAL_HEAVY_TARGET_CHAIN}] ${targetLabel} chains ${violation.invocations.length} independent heavy invocations serially (${labels}). ` +
    'Split them into parallel Nx leaf targets aggregated via dependsOn + nx:noop (or a bounded parallel worker script).'
  );
}

const STOP_KEYWORDS = new Set(['then', 'elif', 'else', 'fi', 'do', 'done', 'esac', '}']);

function parseBlock(
  tokens: readonly ShellToken[],
  startIndex: number,
  stopKeywords: ReadonlySet<string>,
  varAliases: Map<string, string>,
): {
  analysis: BlockAnalysis;
  nextIndex: number;
} {
  const analysis: BlockAnalysis = {
    heavy: [],
    loopViolations: [],
    branchViolations: [],
  };
  let i = startIndex;
  let currentWords: string[] = [];

  const flushSimpleCommand = () => {
    if (currentWords.length === 0) {
      return;
    }
    const words = currentWords;
    currentWords = [];

    recordVariableAssignments(words, varAliases);

    const inner = unwrapSubshellCommand(words);
    if (inner !== null) {
      const innerAnalysis = analyzeShellCommand(inner, new Map(varAliases));
      analysis.loopViolations.push(...innerAnalysis.loopViolations);
      analysis.branchViolations.push(...innerAnalysis.branchViolations);
      const innerViolation = detectSequenceViolation(innerAnalysis.heavy);
      if (innerViolation !== null) {
        analysis.branchViolations.push(innerViolation);
      } else {
        analysis.heavy.push(...innerAnalysis.heavy);
      }
      return;
    }

    const heavy = classifySimpleCommand(words, varAliases);
    if (heavy) {
      analysis.heavy.push(heavy);
    }
  };

  while (i < tokens.length) {
    const tok = tokens[i];
    if (tok === undefined) {
      break;
    }
    if (tok.kind === 'op') {
      flushSimpleCommand();
      if (tok.value === ')') {
        i++;
        break;
      }
      if (tok.value === '(') {
        const sub = parseBlock(tokens, i + 1, new Set(), new Map(varAliases));
        analysis.loopViolations.push(...sub.analysis.loopViolations);
        analysis.branchViolations.push(...sub.analysis.branchViolations);
        analysis.heavy.push(...sub.analysis.heavy);
        i = sub.nextIndex;
        continue;
      }
      if (tok.value === ';;' && stopKeywords.has(';;')) {
        break;
      }
      i++;
      continue;
    }

    if (currentWords.length === 0) {
      const kw = tok.value;
      if (stopKeywords.has(kw)) {
        break;
      }
      if (kw === 'if') {
        const res = parseIfBlock(tokens, i + 1, varAliases);
        analysis.loopViolations.push(...res.analysis.loopViolations);
        analysis.branchViolations.push(...res.analysis.branchViolations);
        analysis.heavy.push(...res.analysis.heavy);
        i = res.nextIndex;
        continue;
      }
      if (kw === 'for' || kw === 'while' || kw === 'until') {
        const res = parseLoopBlock(tokens, i + 1, varAliases);
        analysis.loopViolations.push(...res.analysis.loopViolations);
        analysis.branchViolations.push(...res.analysis.branchViolations);
        i = res.nextIndex;
        continue;
      }
      if (kw === '{') {
        const res = parseBlock(tokens, i + 1, new Set(['}']), varAliases);
        analysis.loopViolations.push(...res.analysis.loopViolations);
        analysis.branchViolations.push(...res.analysis.branchViolations);
        analysis.heavy.push(...res.analysis.heavy);
        i = res.nextIndex < tokens.length && tokens[res.nextIndex]?.value === '}' ? res.nextIndex + 1 : res.nextIndex;
        continue;
      }
    }

    currentWords.push(tok.value);
    i++;
  }

  flushSimpleCommand();
  return { analysis, nextIndex: i };
}

function parseIfBlock(
  tokens: readonly ShellToken[],
  startIndex: number,
  varAliases: Map<string, string>,
): {
  analysis: BlockAnalysis;
  nextIndex: number;
} {
  const result: BlockAnalysis = { heavy: [], loopViolations: [], branchViolations: [] };
  let i = startIndex;
  const branchHeavies: HeavyInvocation[][] = [];

  while (i < tokens.length) {
    const cond = parseBlock(tokens, i, new Set(['then', 'fi']), varAliases);
    result.loopViolations.push(...cond.analysis.loopViolations);
    result.branchViolations.push(...cond.analysis.branchViolations);
    i = cond.nextIndex;
    if (i >= tokens.length || tokens[i]?.value !== 'then') {
      break;
    }
    i++;

    const body = parseBlock(tokens, i, new Set(['elif', 'else', 'fi']), new Map(varAliases));
    result.loopViolations.push(...body.analysis.loopViolations);
    result.branchViolations.push(...body.analysis.branchViolations);
    const bodyViolation = detectSequenceViolation(body.analysis.heavy);
    if (bodyViolation !== null) {
      result.branchViolations.push(bodyViolation);
    } else if (body.analysis.heavy.length > 0) {
      branchHeavies.push(body.analysis.heavy);
    }
    i = body.nextIndex;

    const nextKw = tokens[i]?.value;
    if (nextKw === 'elif') {
      i++;
      continue;
    }
    if (nextKw === 'else') {
      i++;
      const elseBody = parseBlock(tokens, i, new Set(['fi']), new Map(varAliases));
      result.loopViolations.push(...elseBody.analysis.loopViolations);
      result.branchViolations.push(...elseBody.analysis.branchViolations);
      const elseViolation = detectSequenceViolation(elseBody.analysis.heavy);
      if (elseViolation !== null) {
        result.branchViolations.push(elseViolation);
      } else if (elseBody.analysis.heavy.length > 0) {
        branchHeavies.push(elseBody.analysis.heavy);
      }
      i = elseBody.nextIndex;
    }
    if (i < tokens.length && tokens[i]?.value === 'fi') {
      i++;
    }
    break;
  }

  const representativeBranch = branchHeavies[0];
  if (representativeBranch !== undefined) {
    result.heavy.push(...representativeBranch);
  }
  return { analysis: result, nextIndex: i };
}

function parseLoopBlock(
  tokens: readonly ShellToken[],
  startIndex: number,
  varAliases: Map<string, string>,
): {
  analysis: BlockAnalysis;
  nextIndex: number;
} {
  const result: BlockAnalysis = { heavy: [], loopViolations: [], branchViolations: [] };
  let i = startIndex;

  while (i < tokens.length && !(tokens[i]?.kind === 'word' && tokens[i]?.value === 'do')) {
    i++;
  }
  if (i >= tokens.length) {
    return { analysis: result, nextIndex: i };
  }
  i++;

  const body = parseBlock(tokens, i, new Set(['done']), new Map(varAliases));
  result.loopViolations.push(...body.analysis.loopViolations);
  result.branchViolations.push(...body.analysis.branchViolations);
  for (const inv of body.analysis.heavy) {
    if (inv.category === 'compiler' || inv.category === 'test' || inv.label === 'bun') {
      result.loopViolations.push(inv.label);
    }
  }

  i = body.nextIndex;
  if (i < tokens.length && tokens[i]?.value === 'done') {
    i++;
  }
  return { analysis: result, nextIndex: i };
}

function analyzeShellCommand(command: string, varAliases: Map<string, string> = new Map()): BlockAnalysis {
  const tokens = tokenizeShell(command);
  return parseBlock(tokens, 0, STOP_KEYWORDS, varAliases).analysis;
}

function extractCommandStringsFromArray(rawCommands: readonly (string | RunCommandEntry)[] | undefined): string[] {
  if (rawCommands === undefined) {
    return [];
  }
  const commands: string[] = [];
  for (const entry of rawCommands) {
    if (typeof entry === 'string' && entry.trim().length > 0) {
      commands.push(entry);
    } else if (typeof entry !== 'string' && entry.command.trim().length > 0) {
      commands.push(entry.command);
    }
  }
  return commands;
}

function validateCommandSource(command: string, packagePath: string, targetLabel: string): NxPolicyIssue[] {
  const analysis = analyzeShellCommand(command);
  const issues: NxPolicyIssue[] = [];

  if (analysis.loopViolations.length > 0) {
    const uniqueLabels = [...new Set(analysis.loopViolations)];
    issues.push({
      path: packagePath,
      message:
        `[${NO_SERIAL_HEAVY_TARGET_CHAIN}] ${targetLabel} runs heavy invocation (${uniqueLabels.join(', ')}) inside a serial shell loop. ` +
        'Split loop iterations into parallel Nx leaf targets aggregated via dependsOn + nx:noop (or a bounded parallel worker script).',
    });
  }

  for (const branchViolation of analysis.branchViolations) {
    issues.push({
      path: packagePath,
      message: formatChainViolationMessage(branchViolation, targetLabel),
    });
  }

  const topViolation = detectSequenceViolation(analysis.heavy);
  if (topViolation !== null) {
    issues.push({
      path: packagePath,
      message: formatChainViolationMessage(topViolation, targetLabel),
    });
  }

  return issues;
}

function validateOptionsBlock(options: RunCommandsOptions, packagePath: string, targetLabel: string): NxPolicyIssue[] {
  const issues: NxPolicyIssue[] = [];
  if (typeof options.command === 'string' && options.command.length > 0) {
    issues.push(...validateCommandSource(options.command, packagePath, targetLabel));
  }

  const commands = extractCommandStringsFromArray(options.commands);
  if (commands.length > 0) {
    if (options.parallel === false) {
      issues.push(...validateCommandSource(commands.join(' && '), packagePath, targetLabel));
    } else {
      for (const entry of commands) {
        issues.push(...validateCommandSource(entry, packagePath, targetLabel));
      }
    }
  }
  return issues;
}

export function validateSerialHeavyTargetChain(
  rawTarget: unknown,
  packagePath: string,
  targetName: string,
): NxPolicyIssue[] {
  if (!isRunCommandsTarget(rawTarget)) {
    return [];
  }
  if (rawTarget.executor === undefined || !CHECKED_EXECUTORS.has(rawTarget.executor)) {
    return [];
  }

  const issues: NxPolicyIssue[] = [];
  if (rawTarget.options !== undefined) {
    issues.push(...validateOptionsBlock(rawTarget.options, packagePath, `nx.targets.${targetName}`));
  }

  if (rawTarget.configurations !== undefined) {
    for (const [configName, configOptions] of Object.entries(rawTarget.configurations)) {
      issues.push(
        ...validateOptionsBlock(configOptions, packagePath, `nx.targets.${targetName}.configurations.${configName}`),
      );
    }
  }

  return issues;
}
