// Pure, reentrant, freestanding C11 and linkable LLVM bitcode backend barrel.
import type { CAdtTy, CCtorInfo, CFn, CNatBinOp, CNatUnOp, CTy, CU32Op } from './backends/c/types-and-layout.js';

export interface CProgramInput {
  readonly prefix: string;
  readonly modelName: string;
  readonly emittedBy: string;
  readonly arena?: boolean;
  readonly closureDigest?: string;
  readonly provenLaws?: readonly string[];
  readonly fns: readonly CFn[];
  readonly exportedNames: ReadonlySet<string>;
  readonly adts: readonly CAdtTy[];
  readonly adtCtors: (adt: CAdtTy) => readonly CCtorInfo[];
  readonly recursiveAdts: ReadonlySet<string>;
  readonly lists: readonly CTy[];
  readonly natOps: ReadonlySet<CNatBinOp | CNatUnOp>;
  readonly u32Ops: ReadonlySet<CU32Op>;
  readonly id: (k: string) => string;
  readonly tyName: (t: CTy) => string;
  readonly showRawTy: (t: CTy) => string;
  readonly refuse: (what: string) => never;
}

export interface CEmission {
  readonly source: string;
  readonly header: string;
  readonly prefix: string;
  readonly exportedFunctions: readonly string[];
}

export interface CompileBitcodeOptions {
  readonly source: string;
  readonly outPath: string;
  readonly clang?: string;
  readonly target?: string;
  readonly optLevel?: '0' | '1' | '2' | '3' | 's' | 'z';
  readonly thinLto?: boolean;
  readonly timeoutMs?: number;
}

export { compileCToBitcode } from './backends/c/bitcode.js';
export { emitC11 } from './backends/c/emit-c11.js';
export {
  type CAdtTy,
  type CArm,
  type CCtorField,
  type CCtorInfo,
  type CExpr,
  type CFn,
  type CNatBinOp,
  type CNatUnOp,
  type CParam,
  type CRel,
  type CStmt,
  type CTy,
  type CU32BinOp,
  type CU32Op,
  type CU32ShiftOp,
  type CU32ToNatOp,
  type CU32UnOp,
  resolveCPrefix,
} from './backends/c/types-and-layout.js';
