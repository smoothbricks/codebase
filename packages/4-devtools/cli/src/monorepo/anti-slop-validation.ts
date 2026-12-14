import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join, relative, resolve, sep } from 'node:path';
import {
  bareNpmPackageName,
  extractOxlintJsonJsPlugins,
  hasBunfigLintSection,
  nonOffOxlintCategories,
} from '@smoothbricks/nx-plugin/managed-files/oxlint-config';
import { ESLINT_CONFIG_FILES, OXLINT_CONFIG_FILES } from '@smoothbricks/nx-plugin/workspace-manifest';
import { type AST as TomlAst, parseTOML } from 'toml-eslint-parser';
import ts from 'typescript';
import typia from 'typia';
import { listWorkspaceManifestPaths, readPackageJsonObject } from '../lib/workspace.js';

interface PackageJsonHyperfWaiver {
  readonly hyperf: false;
}

const hasHyperfWaiver = typia.createIs<PackageJsonHyperfWaiver>();

const TEST_FILE_GLOB_PATTERN = /(?:\.(?:test|spec)\.|__tests__)/i;

function bareRuleName(ruleName: string): string {
  const slash = ruleName.lastIndexOf('/');
  return slash === -1 ? ruleName : ruleName.slice(slash + 1);
}

function isBannedTestEscapeRule(ruleName: string): boolean {
  const bare = bareRuleName(ruleName);
  return bare === 'no-explicit-any' || bare.startsWith('no-unsafe-');
}

function matchesTestFilePattern(pattern: string): boolean {
  return TEST_FILE_GLOB_PATTERN.test(pattern);
}

/**
 * Enforces anti-slop tooling invariants across a monorepo:
 * 1. Plugin-to-config integrity: every `.oxlintrc.json` / `oxlint.config.ts` referencing an npm package in
 *    `jsPlugins` must have that package declared in root or owning-package `devDependencies` (fail-closed).
 * 2. Zero-overlap guard: when `eslint.config.*` or `bunfig.toml` `[lint]` is active alongside `.oxlintrc.json`,
 *    all 7 built-in Oxlint categories must be `"off"`.
 * 3. No test-file `any` escape hatch: refuses `eslint.config.*` or `bunfig.toml` `[lint]` overrides that
 *    disable `no-explicit-any` or `no-unsafe-*` for `*.test.*` / `*.spec.*` / `__tests__`.
 * 4. No `"hyperf": false` waiver in any workspace `package.json`.
 */
export function validateAntiSlopTooling(root: string): number {
  const normalizedRoot = resolve(root);
  const manifestPaths = listWorkspaceManifestPaths(normalizedRoot);
  const directories = collectWorkspaceDirectories(normalizedRoot, manifestPaths);
  const devDepsByDir = new Map<string, ReadonlySet<string>>();
  let failures = 0;

  // (d) No "hyperf": false waiver in any workspace package.json.
  for (const manifestPath of manifestPaths) {
    const relPath = relative(normalizedRoot, manifestPath) || 'package.json';
    const pkg = readPackageJsonObject(manifestPath);
    if (pkg !== null) {
      devDepsByDir.set(resolve(dirname(manifestPath)), new Set(Object.keys(pkg.devDependencies ?? {})));
    }
    try {
      const parsed: unknown = Bun.JSONC.parse(readFileSync(manifestPath, 'utf8'));
      if (hasHyperfWaiver(parsed)) {
        console.error(`${relPath} sets "hyperf": false; hyperf waivers are forbidden in workspace manifests`);
        failures++;
      }
    } catch {
      // Invalid package.json is reported by root/package manifest validation.
    }
  }

  // Track which directories run ESLint or bunfig.toml [lint].
  const activeEslintOrBunLintDirs = new Set<string>();
  for (const dir of directories) {
    if (ESLINT_CONFIG_FILES.some((name) => existsSync(join(dir, name)))) {
      activeEslintOrBunLintDirs.add(dir);
    }
    const bunfigPath = join(dir, 'bunfig.toml');
    if (existsSync(bunfigPath)) {
      const bunfigContent = readFileSync(bunfigPath, 'utf8');
      if (hasBunfigLintSection(bunfigContent)) {
        activeEslintOrBunLintDirs.add(dir);
      }
      // (c) No test-file `any` escape hatch in bunfig.toml [lint].
      failures += validateBunfigTestEscapeHatches(normalizedRoot, bunfigPath, bunfigContent);
    }
    // (c) No test-file `any` escape hatch in eslint.config.*.
    for (const eslintName of ESLINT_CONFIG_FILES) {
      const eslintPath = join(dir, eslintName);
      if (existsSync(eslintPath)) {
        failures += validateEslintTestEscapeHatches(normalizedRoot, eslintPath, readFileSync(eslintPath, 'utf8'));
      }
    }
  }

  // (a) Plugin-to-config integrity & (b) Zero-overlap guard for every Oxlint config.
  for (const dir of directories) {
    for (const configName of OXLINT_CONFIG_FILES) {
      const configPath = join(dir, configName);
      if (!existsSync(configPath)) {
        continue;
      }
      const relPath = relative(normalizedRoot, configPath);
      const content = readFileSync(configPath, 'utf8');
      if (configName.endsWith('.json')) {
        let parsed: unknown;
        try {
          parsed = Bun.JSONC.parse(content);
        } catch (error) {
          const detail = error instanceof Error ? error.message : String(error);
          console.error(`${relPath} is not valid JSONC: ${detail}`);
          failures++;
          continue;
        }
        const { barePackages } = extractOxlintJsonJsPlugins(parsed);
        failures += validateDeclaredOxlintPlugins(relPath, normalizedRoot, dir, barePackages, devDepsByDir);
        if (hasAncestorInSet(normalizedRoot, dir, activeEslintOrBunLintDirs)) {
          const nonOff = nonOffOxlintCategories(parsed);
          if (nonOff.length > 0) {
            console.error(
              `${relPath} runs alongside eslint.config.* or bunfig.toml [lint] and must set all built-in Oxlint categories to "off"; non-off categories: ${nonOff.join(', ')}`,
            );
            failures++;
          }
        }
      } else {
        const barePackages = extractOxlintTsJsPluginPackages(configPath, content);
        failures += validateDeclaredOxlintPlugins(relPath, normalizedRoot, dir, barePackages, devDepsByDir);
      }
    }
  }

  return failures;
}

const IGNORED_WALK_DIRECTORIES = new Set([
  '.cache',
  '.cowshed',
  '.devenv',
  '.direnv',
  '.git',
  '.nx',
  'dist',
  'dist-test',
  'node_modules',
  'target',
  'test-fixtures',
  'vendor',
]);

function isWithinRoot(root: string, candidate: string): boolean {
  return candidate === root || candidate.startsWith(`${root}${sep}`);
}

function collectWorkspaceDirectories(root: string, manifestPaths: readonly string[]): string[] {
  const dirs = new Set<string>([root]);
  for (const manifestPath of manifestPaths) {
    let current = resolve(dirname(manifestPath));
    while (isWithinRoot(root, current)) {
      dirs.add(current);
      if (current === root) {
        break;
      }
      const parent = dirname(current);
      if (parent === current) {
        break;
      }
      current = parent;
    }
  }
  const walk = (directory: string): void => {
    let entries;
    try {
      entries = readdirSync(directory, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      if (entry.isDirectory()) {
        if (entry.name.startsWith('.') || IGNORED_WALK_DIRECTORIES.has(entry.name)) {
          continue;
        }
        const child = join(directory, entry.name);
        dirs.add(child);
        walk(child);
      }
    }
  };
  walk(root);
  return [...dirs].sort();
}

function hasAncestorInSet(root: string, dir: string, set: ReadonlySet<string>): boolean {
  let current = resolve(dir);
  while (isWithinRoot(root, current)) {
    if (set.has(current)) {
      return true;
    }
    if (current === root) {
      break;
    }
    const parent = dirname(current);
    if (parent === current) {
      break;
    }
    current = parent;
  }
  return false;
}

function validateDeclaredOxlintPlugins(
  relPath: string,
  root: string,
  configDir: string,
  barePackages: readonly string[],
  devDepsByDir: ReadonlyMap<string, ReadonlySet<string>>,
): number {
  let failures = 0;
  for (const pkgName of barePackages) {
    if (!isDeclaredInAncestorDevDependencies(root, configDir, pkgName, devDepsByDir)) {
      console.error(
        `${relPath} references Oxlint jsPlugin '${pkgName}', which is not declared in root or package devDependencies (fail-closed: install it before enabling the plugin)`,
      );
      failures++;
    }
  }
  return failures;
}

function isDeclaredInAncestorDevDependencies(
  root: string,
  configDir: string,
  pkgName: string,
  devDepsByDir: ReadonlyMap<string, ReadonlySet<string>>,
): boolean {
  let current = resolve(configDir);
  while (isWithinRoot(root, current)) {
    const devDeps = devDepsByDir.get(current);
    if (devDeps?.has(pkgName)) {
      return true;
    }
    if (current === root) {
      break;
    }
    const parent = dirname(current);
    if (parent === current) {
      break;
    }
    current = parent;
  }
  return false;
}

function unwrapExpression(expr: ts.Expression): ts.Expression {
  let current = expr;
  while (
    ts.isParenthesizedExpression(current) ||
    ts.isAsExpression(current) ||
    ts.isSatisfiesExpression(current) ||
    ts.isTypeAssertionExpression(current)
  ) {
    current = current.expression;
  }
  return current;
}

function propertyNameText(name: ts.PropertyName): string | null {
  if (ts.isIdentifier(name) || ts.isStringLiteral(name) || ts.isNoSubstitutionTemplateLiteral(name)) {
    return name.text;
  }
  if (ts.isNumericLiteral(name)) {
    return name.text;
  }
  return null;
}

/**
 * Extracts bare npm package names referenced in `jsPlugins: [...]` of an `oxlint.config.ts` file.
 * Supports string literals, `{ name?, specifier: '...' }` objects, and imported identifiers.
 */
function extractOxlintTsJsPluginPackages(filePath: string, content: string): string[] {
  const sourceFile = ts.createSourceFile(filePath, content, ts.ScriptTarget.Latest, true);
  const importedSpecifiers = new Map<string, string>();
  for (const statement of sourceFile.statements) {
    if (!ts.isImportDeclaration(statement) || !ts.isStringLiteral(statement.moduleSpecifier)) {
      continue;
    }
    const specifier = statement.moduleSpecifier.text;
    const clause = statement.importClause;
    if (!clause || clause.isTypeOnly) {
      continue;
    }
    if (clause.name) {
      importedSpecifiers.set(clause.name.text, specifier);
    }
    if (clause.namedBindings) {
      if (ts.isNamespaceImport(clause.namedBindings)) {
        importedSpecifiers.set(clause.namedBindings.name.text, specifier);
      } else {
        for (const element of clause.namedBindings.elements) {
          if (!element.isTypeOnly) {
            importedSpecifiers.set(element.name.text, specifier);
          }
        }
      }
    }
  }

  const packages = new Set<string>();
  const recordSpecifier = (specifier: string): void => {
    const pkg = bareNpmPackageName(specifier);
    if (pkg !== null) {
      packages.add(pkg);
    }
  };

  const visit = (node: ts.Node): void => {
    if (ts.isPropertyAssignment(node) && propertyNameText(node.name) === 'jsPlugins') {
      const init = unwrapExpression(node.initializer);
      if (ts.isArrayLiteralExpression(init)) {
        for (const rawElement of init.elements) {
          const element = unwrapExpression(rawElement);
          if (ts.isStringLiteralLike(element)) {
            recordSpecifier(element.text);
          } else if (ts.isIdentifier(element)) {
            const imported = importedSpecifiers.get(element.text);
            if (imported !== undefined) {
              recordSpecifier(imported);
            }
          } else if (ts.isObjectLiteralExpression(element)) {
            for (const prop of element.properties) {
              if (ts.isPropertyAssignment(prop) && propertyNameText(prop.name) === 'specifier') {
                const value = unwrapExpression(prop.initializer);
                if (ts.isStringLiteralLike(value)) {
                  recordSpecifier(value.text);
                }
              }
            }
          }
        }
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(sourceFile);
  return [...packages].sort();
}

function extractTsStringList(expr: ts.Expression, constStrings: ReadonlyMap<string, readonly string[]>): string[] {
  const unwrapped = unwrapExpression(expr);
  if (ts.isStringLiteralLike(unwrapped)) {
    return [unwrapped.text];
  }
  if (ts.isIdentifier(unwrapped)) {
    return [...(constStrings.get(unwrapped.text) ?? [])];
  }
  if (ts.isArrayLiteralExpression(unwrapped)) {
    const result: string[] = [];
    for (const element of unwrapped.elements) {
      if (ts.isSpreadElement(element)) {
        result.push(...extractTsStringList(element.expression, constStrings));
      } else {
        result.push(...extractTsStringList(element, constStrings));
      }
    }
    return result;
  }
  return [];
}

function isTsRuleDisabled(expr: ts.Expression): boolean {
  const unwrapped = unwrapExpression(expr);
  if (ts.isStringLiteralLike(unwrapped)) {
    return unwrapped.text === 'off';
  }
  if (ts.isNumericLiteral(unwrapped)) {
    return Number(unwrapped.text) === 0;
  }
  if (ts.isArrayLiteralExpression(unwrapped) && unwrapped.elements.length > 0) {
    const first = unwrapped.elements[0];
    if (first !== undefined && !ts.isSpreadElement(first)) {
      return isTsRuleDisabled(first);
    }
  }
  return false;
}

function validateEslintTestEscapeHatches(root: string, filePath: string, content: string): number {
  const relPath = relative(root, filePath);
  const sourceFile = ts.createSourceFile(filePath, content, ts.ScriptTarget.Latest, true);
  const constStrings = new Map<string, string[]>();
  for (const statement of sourceFile.statements) {
    if (!ts.isVariableStatement(statement)) {
      continue;
    }
    for (const decl of statement.declarationList.declarations) {
      if (ts.isIdentifier(decl.name) && decl.initializer !== undefined) {
        const list = extractTsStringList(decl.initializer, constStrings);
        if (list.length > 0) {
          constStrings.set(decl.name.text, list);
        }
      }
    }
  }

  let failures = 0;
  const visit = (node: ts.Node): void => {
    if (ts.isObjectLiteralExpression(node)) {
      let filesExpr: ts.Expression | undefined;
      let rulesExpr: ts.Expression | undefined;
      for (const prop of node.properties) {
        if (!ts.isPropertyAssignment(prop)) {
          continue;
        }
        const name = propertyNameText(prop.name);
        if (name === 'files') {
          filesExpr = prop.initializer;
        } else if (name === 'rules') {
          rulesExpr = prop.initializer;
        }
      }
      if (filesExpr !== undefined && rulesExpr !== undefined) {
        const matchedTestFiles = extractTsStringList(filesExpr, constStrings).filter(matchesTestFilePattern);
        const unwrappedRules = unwrapExpression(rulesExpr);
        if (matchedTestFiles.length > 0 && ts.isObjectLiteralExpression(unwrappedRules)) {
          for (const ruleProp of unwrappedRules.properties) {
            if (!ts.isPropertyAssignment(ruleProp)) {
              continue;
            }
            const ruleName = propertyNameText(ruleProp.name);
            if (ruleName !== null && isBannedTestEscapeRule(ruleName) && isTsRuleDisabled(ruleProp.initializer)) {
              console.error(
                `${relPath} disables '${ruleName}' for test files (${matchedTestFiles.join(', ')}); test-file \`any\` / \`no-unsafe-*\` escape hatches are forbidden`,
              );
              failures++;
            }
          }
        }
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(sourceFile);
  return failures;
}

function tomlKeySegments(key: TomlAst.TOMLKey): string[] {
  return key.keys.map((part) => (part.type === 'TOMLBare' ? part.name : part.value));
}

function tomlStringList(value: TomlAst.TOMLContentNode): string[] {
  if (value.type === 'TOMLValue' && value.kind === 'string') {
    return [value.value];
  }
  if (value.type === 'TOMLArray') {
    const items: string[] = [];
    for (const element of value.elements) {
      if (element.type === 'TOMLValue' && element.kind === 'string') {
        items.push(element.value);
      }
    }
    return items;
  }
  return [];
}

function isTomlRuleDisabled(value: TomlAst.TOMLContentNode): boolean {
  if (value.type === 'TOMLValue') {
    if (value.kind === 'string') {
      return value.value === 'off';
    }
    if (value.kind === 'integer' || value.kind === 'float') {
      return value.value === 0;
    }
    return false;
  }
  if (value.type === 'TOMLArray' && value.elements.length > 0) {
    const first = value.elements[0];
    return first !== undefined ? isTomlRuleDisabled(first) : false;
  }
  return false;
}

interface TomlOverrideBlock {
  readonly files: string[];
  readonly disabledRules: string[];
}

function inspectTomlInlineOverride(table: TomlAst.TOMLInlineTable): TomlOverrideBlock {
  const files: string[] = [];
  const disabledRules: string[] = [];
  for (const kv of table.body) {
    const segments = tomlKeySegments(kv.key);
    if (segments.length === 1 && segments[0] === 'files') {
      files.push(...tomlStringList(kv.value));
    } else if (segments.length === 1 && segments[0] === 'rules' && kv.value.type === 'TOMLInlineTable') {
      for (const ruleKv of kv.value.body) {
        const ruleName = tomlKeySegments(ruleKv.key).join('.');
        if (isBannedTestEscapeRule(ruleName) && isTomlRuleDisabled(ruleKv.value)) {
          disabledRules.push(ruleName);
        }
      }
    } else if (segments.length >= 2 && segments[0] === 'rules') {
      const ruleName = segments.slice(1).join('.');
      if (isBannedTestEscapeRule(ruleName) && isTomlRuleDisabled(kv.value)) {
        disabledRules.push(ruleName);
      }
    }
  }
  return { files, disabledRules };
}

function validateBunfigTestEscapeHatches(root: string, filePath: string, content: string): number {
  let ast: TomlAst.TOMLProgram;
  try {
    ast = parseTOML(content);
  } catch {
    return 0;
  }
  const topLevel = ast.body[0];
  if (topLevel === undefined) {
    return 0;
  }

  const blocks: TomlOverrideBlock[] = [];
  let activeArrayOverride: TomlOverrideBlock | null = null;
  const keyedOverrides = new Map<string, TomlOverrideBlock>();

  const ensureKeyedBlock = (key: string): TomlOverrideBlock => {
    let block = keyedOverrides.get(key);
    if (block === undefined) {
      block = { files: matchesTestFilePattern(key) ? [key] : [], disabledRules: [] };
      keyedOverrides.set(key, block);
      blocks.push(block);
    }
    return block;
  };

  for (const node of topLevel.body) {
    if (node.type === 'TOMLTable') {
      const segments = tomlKeySegments(node.key);
      if (segments[0] !== 'lint') {
        activeArrayOverride = null;
        continue;
      }
      if (segments.length === 1) {
        activeArrayOverride = null;
        for (const kv of node.body) {
          const kvSegs = tomlKeySegments(kv.key);
          if (kvSegs.length === 1 && kvSegs[0] === 'overrides' && kv.value.type === 'TOMLArray') {
            for (const element of kv.value.elements) {
              if (element.type === 'TOMLInlineTable') {
                blocks.push(inspectTomlInlineOverride(element));
              }
            }
          }
        }
        continue;
      }
      if (segments[1] !== 'overrides') {
        activeArrayOverride = null;
        continue;
      }
      if (node.kind === 'array' && segments.length === 2) {
        const block: TomlOverrideBlock = { files: [], disabledRules: [] };
        activeArrayOverride = block;
        blocks.push(block);
        for (const kv of node.body) {
          const kvSegs = tomlKeySegments(kv.key);
          if (kvSegs.length === 1 && kvSegs[0] === 'files') {
            block.files.push(...tomlStringList(kv.value));
          } else if (kvSegs.length === 1 && kvSegs[0] === 'rules' && kv.value.type === 'TOMLInlineTable') {
            for (const ruleKv of kv.value.body) {
              const ruleName = tomlKeySegments(ruleKv.key).join('.');
              if (isBannedTestEscapeRule(ruleName) && isTomlRuleDisabled(ruleKv.value)) {
                block.disabledRules.push(ruleName);
              }
            }
          } else if (kvSegs.length >= 2 && kvSegs[0] === 'rules') {
            const ruleName = kvSegs.slice(1).join('.');
            if (isBannedTestEscapeRule(ruleName) && isTomlRuleDisabled(kv.value)) {
              block.disabledRules.push(ruleName);
            }
          }
        }
        continue;
      }
      if (segments.length === 3 && segments[2] === 'rules' && activeArrayOverride !== null) {
        for (const kv of node.body) {
          const ruleName = tomlKeySegments(kv.key).join('.');
          if (isBannedTestEscapeRule(ruleName) && isTomlRuleDisabled(kv.value)) {
            activeArrayOverride.disabledRules.push(ruleName);
          }
        }
        continue;
      }
      if (segments.length >= 3 && segments[2] !== undefined) {
        activeArrayOverride = null;
        const block = ensureKeyedBlock(segments[2]);
        if (segments.length === 4 && segments[3] === 'rules') {
          for (const kv of node.body) {
            const ruleName = tomlKeySegments(kv.key).join('.');
            if (isBannedTestEscapeRule(ruleName) && isTomlRuleDisabled(kv.value)) {
              block.disabledRules.push(ruleName);
            }
          }
        } else if (segments.length === 3) {
          for (const kv of node.body) {
            const kvSegs = tomlKeySegments(kv.key);
            if (kvSegs.length === 1 && kvSegs[0] === 'files') {
              block.files.push(...tomlStringList(kv.value));
            } else if (kvSegs.length === 1 && kvSegs[0] === 'rules' && kv.value.type === 'TOMLInlineTable') {
              for (const ruleKv of kv.value.body) {
                const ruleName = tomlKeySegments(ruleKv.key).join('.');
                if (isBannedTestEscapeRule(ruleName) && isTomlRuleDisabled(ruleKv.value)) {
                  block.disabledRules.push(ruleName);
                }
              }
            } else if (kvSegs.length >= 2 && kvSegs[0] === 'rules') {
              const ruleName = kvSegs.slice(1).join('.');
              if (isBannedTestEscapeRule(ruleName) && isTomlRuleDisabled(kv.value)) {
                block.disabledRules.push(ruleName);
              }
            }
          }
        }
      }
    }
  }

  const relPath = relative(root, filePath);
  let failures = 0;
  for (const block of blocks) {
    const matchedTestFiles = block.files.filter(matchesTestFilePattern);
    if (matchedTestFiles.length === 0) {
      continue;
    }
    for (const ruleName of block.disabledRules) {
      console.error(
        `${relPath} disables '${ruleName}' for test files (${matchedTestFiles.join(', ')}) in [lint]; test-file \`any\` / \`no-unsafe-*\` escape hatches are forbidden`,
      );
      failures++;
    }
  }
  return failures;
}
