import type { Acyclic } from '@smoothbricks/aspects';
// bend-emit public API: validates checked Bend2 books, runs super-optimization phases, and emits targets.
import * as Bend from '../vendor/bend2/bend.js';
import { type CompileBitcodeOptions, compileCToBitcode } from './c-emit.js';
import { emitBook } from './emit/emit-book.js';
import { type BendErrorFormatter, runVerifyNegativeCounterexample } from './emit/falsify.js';
import { BEND_REVISION, compilerState, Refused, resetCompilerState } from './phases/ir.js';
import type { StsNatRepr } from './phases/sts-analysis.js';
import {
  generateSkeletons,
  type SkeletonDef,
  type SkeletonLeafCounts,
  type SkeletonOptions,
  type SkeletonResult,
} from './skeleton.js';

export type { CompileBitcodeOptions, SkeletonDef, SkeletonLeafCounts, SkeletonOptions, SkeletonResult, StsNatRepr };
export { BEND_REVISION, compileCToBitcode, Refused };

export type EmitTargetKind = Target['kind'];

type Target =
  | { readonly kind: 'all'; readonly stem: string }
  | {
      readonly kind: 'rust-module' | 'ts-module' | 'sts-module' | 'go-module';
      readonly natRepr?: 'u32' | 'u64' | 'f64';
      readonly scriptcTypesImport?: string;
      readonly scriptcMemoryContracts?: boolean;
      readonly aspectsImport?: string;
      readonly modelName: string;
      readonly flags: readonly string[];
    }
  | {
      readonly kind: 'c-module';
      readonly modelName: string;
      readonly flags: readonly string[];
      readonly prefix?: string;
      readonly targetTriple?: string;
      readonly thinLto?: boolean;
      readonly arena?: boolean;
      readonly optLevel?: '0' | '1' | '2' | '3' | 's' | 'z';
    };

export type ClaimMode = 'claimed' | 'proven-kernel' | 'code-only';

export interface TargetManifestBinding extends Acyclic {
  readonly kind: Target['kind'];
  readonly prefix?: string;
  readonly targetTriple?: string;
  readonly thinLto?: boolean;
  readonly arena?: boolean;
  readonly optLevel?: string;
  readonly cap: number;
  readonly listLength: number;
  readonly adtDepth: number;
  readonly properties: number;
  readonly propertyLength: number;
}

export interface RootManifestEntry {
  readonly name: string;
  readonly closureDigest: string;
  readonly coveredByLaws: readonly string[];
}

export interface ArtifactManifestEntry extends Acyclic {
  readonly kind:
    | 'c-source'
    | 'c-header'
    | 'bitcode'
    | 'rust-module'
    | 'ts-module'
    | 'sts-module'
    | 'go-module'
    | 'rust'
    | 'goose'
    | 'go'
    | 'typescript'
    | 'runner';
  readonly file?: string;
  readonly digest: string;
}

export interface LawManifestEntry {
  readonly name: string;
  readonly proven: boolean;
  readonly digest: string;
  readonly closureDigest: string;
  readonly params: readonly { readonly name: string; readonly type: string }[];
  readonly hypsCount: number;
  readonly corpusCount: number;
  readonly propsCount: number;
  readonly reachedFns: readonly string[];
  readonly coveredRoots: readonly string[];
}

export interface MachineSpec extends Acyclic {
  readonly name: string;
  readonly init: string;
  readonly step: string;
  readonly input: string;
  readonly handled?: string;
}

export interface MachineManifestEntry extends Acyclic {
  readonly name: string;
  readonly init: string;
  readonly step: string;
  readonly stateType: string;
  readonly inputType: string;
  readonly handled: string | null;
  readonly inputCount: number;
}

export interface NegativeCounterexampleResult extends Acyclic {
  readonly file: string;
  readonly digest: string;
  readonly rejectedDef: string;
  readonly diagnostic: string;
}

export interface NegativeCheckEntry extends Acyclic {
  readonly kind: 'falsified-law' | 'counterexample-book';
  readonly name: string;
  readonly rejectedDef: string;
  readonly digest: string;
  readonly passed: true;
}

export interface EmitManifest {
  readonly modelName: string;
  readonly bendRevision: string;
  readonly hashAlgorithm: 'blake3';
  readonly claimMode: ClaimMode;
  readonly closureDigest: string;
  readonly target: TargetManifestBinding;
  readonly roots: readonly RootManifestEntry[];
  readonly laws: readonly LawManifestEntry[];
  readonly negativeChecks: readonly NegativeCheckEntry[];
  readonly machines: readonly MachineManifestEntry[];
  readonly artifacts: readonly ArtifactManifestEntry[];
}

export interface EmitOptions {
  readonly target: Target;
  readonly modelName?: string;
  readonly functions?: readonly string[];
  readonly laws?: readonly string[];
  readonly claimMode?: ClaimMode;
  readonly counterexamples?: readonly NegativeCounterexampleResult[];
  readonly machines?: readonly MachineSpec[];
  readonly cap?: number;
  readonly listLength?: number;
  readonly adtDepth?: number;
  readonly properties?: number;
  readonly propertyLength?: number;
  readonly noCorpus?: readonly string[];
}

export type Emission = {
  readonly functions: number;
  readonly laws: number;
  readonly manifest: EmitManifest;
} & (
  | { readonly kind: 'module'; readonly source: string }
  | {
      readonly kind: 'c-module';
      readonly source: string;
      readonly header: string;
      readonly prefix: string;
      readonly exportedFunctions: readonly string[];
    }
  | {
      readonly kind: 'all';
      readonly rust: string;
      readonly goose: string;
      readonly go: string;
      readonly typescript: string;
      readonly runner: string;
      readonly cases: number;
      readonly properties: number;
    }
);

export interface CheckedBendBook {
  /** Emit from the checked book without writing files or reading process arguments. */
  emit(options: EmitOptions): Emission;
  /** Generate proof skeletons for unfilled or single-hole laws and proof lemmas in dependency order. */
  skeleton(options?: SkeletonOptions): SkeletonResult;
}

function isBendErr(err: unknown): err is Bend.Err {
  return (
    typeof err === 'object' &&
    err !== null &&
    Reflect.get(err, '$') === 'Err' &&
    Reflect.get(err, 'bok') !== undefined &&
    Reflect.get(err, 'exp') !== undefined &&
    Reflect.get(err, 'ctx') !== undefined
  );
}

const BEND_ERR_FMT: BendErrorFormatter = {
  showIfBendErr(err: unknown): string | null {
    return isBendErr(err) ? Bend.err_show(err) : null;
  },
  toError(err: unknown): Error {
    if (isBendErr(err)) return new Error(Bend.err_show(err));
    return err instanceof Error ? err : new Error(String(err));
  },
};

/**
 * Verify that a negative counterexample Bend book parses, validates its imports and root claim signatures,
 * and fails Bend2 proof checking cleanly on at least one well-typed root proof attempt.
 */
export async function verifyNegativeCounterexample(file: string): Promise<NegativeCounterexampleResult> {
  return runVerifyNegativeCounterexample(file, BEND_ERR_FMT);
}

/** Load a model and its imports, and accept it only after the bundled checker validates the book. */
export async function checkBendFile(file: string): Promise<CheckedBendBook> {
  const book = Bend.book_nil();
  try {
    await Bend.book_load(book, file, '', new Map());
    Bend.book_valid(book, 0);
  } catch (err) {
    throw BEND_ERR_FMT.toError(err);
  }
  return {
    emit(options) {
      // The original emitter's synchronous scratch belongs to this call, never to asynchronous file loading.
      compilerState.book = book;
      compilerState.listLen = options.listLength ?? 3;
      compilerState.adtDepth = options.adtDepth ?? 2;
      try {
        return emitBook(options, BEND_ERR_FMT);
      } finally {
        resetCompilerState();
      }
    },
    skeleton(options) {
      try {
        return generateSkeletons(book, options);
      } catch (err) {
        throw BEND_ERR_FMT.toError(err);
      }
    },
  };
}
