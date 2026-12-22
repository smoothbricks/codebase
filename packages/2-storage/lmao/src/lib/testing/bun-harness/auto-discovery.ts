import { existsSync } from 'node:fs';
import { join } from 'node:path';
import type { SchemaFields } from '../../schema/types.js';

export type AutoSetupTarget =
  | {
      readonly packageRoot: string;
    }
  | {
      readonly workspaceRoot: string;
      readonly packageRoots: readonly string[];
    };

export interface DiscoveredSuiteConfig {
  readonly dbDir: string;
  readonly extraTestColumns: SchemaFields | undefined;
  readonly candidateOpContext: unknown;
}

/**
 * @establish Verifies a candidate test-suite-tracer export is a plain object record of schema fields.
 */
function isSchemaFieldsRecord(value: unknown): value is SchemaFields {
  const obj = Object(value);
  return obj === value && !Array.isArray(value);
}

export async function discoverAutoSetupTarget(target: AutoSetupTarget): Promise<DiscoveredSuiteConfig> {
  if ('packageRoot' in target) {
    const tracerPath = join(target.packageRoot, 'src', 'test-suite-tracer.ts');
    if (!existsSync(tracerPath)) {
      return {
        dbDir: target.packageRoot,
        extraTestColumns: undefined,
        candidateOpContext: undefined,
      };
    }
    const mod: unknown = await import(tracerPath);
    const modObj = Object(mod);
    const rawCols: unknown = Reflect.get(modObj, 'extraTestColumns');
    const cols = isSchemaFieldsRecord(rawCols) && Object.keys(rawCols).length > 0 ? rawCols : undefined;
    return {
      dbDir: target.packageRoot,
      extraTestColumns: cols,
      candidateOpContext: Reflect.get(modObj, 'opContext'),
    };
  }

  const mergedSchema: SchemaFields = {};
  let hasCols = false;
  let candidateOpContext: unknown;

  for (const packageRoot of target.packageRoots) {
    const tracerPath = join(packageRoot, 'src', 'test-suite-tracer.ts');
    if (!existsSync(tracerPath)) continue;
    const mod: unknown = await import(tracerPath);
    const modObj = Object(mod);
    const rawCols: unknown = Reflect.get(modObj, 'extraTestColumns');
    if (isSchemaFieldsRecord(rawCols)) {
      for (const k of Object.keys(rawCols)) {
        const field = rawCols[k];
        if (field !== undefined) {
          mergedSchema[k] = field;
          hasCols = true;
        }
      }
    }
    if (candidateOpContext === undefined) {
      const candidate: unknown = Reflect.get(modObj, 'opContext');
      const obj = Object(candidate);
      if (obj === candidate && Object(Reflect.get(obj, 'logBinding')) === Reflect.get(obj, 'logBinding')) {
        candidateOpContext = candidate;
      }
    }
  }

  return {
    dbDir: target.workspaceRoot,
    extraTestColumns: hasCols ? mergedSchema : undefined,
    candidateOpContext,
  };
}
