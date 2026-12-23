// Module driver and header/runtime assembly for --sts-module and --proven-kernel --ts-module.
import type { NatBinOp, NatUnOp, Program, Ty, U32Op } from '../../phases/ir.js';
import type { StsNatRepr, StsUsedHelpers } from '../../phases/sts-analysis.js';
import { emitStsFunctions } from './module/emit-fns.js';
import { assembleStsHeaderAndTypes } from './module/emit-types.js';
import { prepareStsModule } from './module/reachability.js';

export function emitSts(
  p: Pick<Program, 'fns' | 'adts' | 'lists' | 'natOps' | 'u32Ops'>,
  meta: {
    readonly targetLabel: 'sts-module' | 'ts-module';
    readonly modelName: string;
    readonly emittedBy: string;
    readonly closureDigest: string;
    readonly provenLaws: readonly string[];
    readonly negativeChecks: readonly string[];
    readonly exportedNames: ReadonlySet<string>;
    readonly natRepr?: StsNatRepr;
    readonly scriptcTypesImport?: string;
    readonly scriptcMemoryContracts?: boolean;
    readonly aspectsImport?: string;
  },
): string {
  const natRepr = meta.natRepr ?? 'f64';
  const prep = prepareStsModule(p, meta.exportedNames, natRepr);
  const usedHelpers: StsUsedHelpers = {
    natOps: new Set<NatBinOp | NatUnOp>(),
    u32Ops: new Set<U32Op>(),
    div: false,
    divNz: false,
    mod: false,
    modNz: false,
    appendEls: new Map<string, Ty>(),
    usesMaxSafeNat: false,
    zeroCtorSingletons: new Map(),
    constListSingletons: new Map(),
  };
  const fnOut = emitStsFunctions(prep, meta, usedHelpers);
  return assembleStsHeaderAndTypes(p, meta, natRepr, prep.nullaryAdts, usedHelpers, prep.emittedFns, fnOut);
}
