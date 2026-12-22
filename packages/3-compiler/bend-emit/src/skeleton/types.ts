import type * as Bend from '../../vendor/bend2/bend.js';

export type H = Bend.HTerm;
export type L = Bend.LTerm;

export interface SkeletonOptions {
  /** Named laws or proof lemmas to generate skeletons for. When omitted, selects every eligible proof def. */
  readonly laws?: readonly string[];
}

export interface SkeletonLeafCounts {
  readonly total: number;
  readonly refl: number;
  readonly recursive: number;
  readonly absurd: number;
  readonly assumption: number;
  readonly holes: number;
}

export interface SkeletonDef {
  readonly name: string;
  readonly kind: 'law' | 'lemma';
  readonly source: string;
  readonly leaves: SkeletonLeafCounts;
}

export interface SkeletonResult {
  readonly defs: readonly SkeletonDef[];
  readonly skipped: readonly string[];
  readonly source: string;
}

export type LeafKind = 'refl' | 'recursive' | 'absurd' | 'assumption' | 'hole';

export type SkelNode =
  | { readonly k: 'leaf'; readonly kind: LeafKind; readonly code: string }
  | {
      readonly k: 'match';
      readonly scrutName: string;
      readonly adtName: string;
      readonly arms: readonly SkelArm[];
    };

export interface SkelArm {
  readonly ctorName: string;
  readonly fieldNames: readonly string[];
  readonly body: SkelNode;
}

export interface OpenVar {
  readonly name: string;
  readonly depth: number;
  readonly quant: Bend.Quant;
  readonly ty: H;
  readonly recDepth: number;
}

export interface CtxEntry {
  readonly name: string;
  readonly depth: number;
  readonly quant: Bend.Quant;
  readonly ty: H;
}

export interface OrigParam {
  readonly name: string;
  readonly depth: number;
  readonly quant: Bend.Quant;
}

export interface BuildEnv {
  readonly book: Bend.Book;
  readonly defName: string;
  readonly def: Bend.Def;
  readonly origParams: readonly OrigParam[];
  readonly lhsQs: readonly Bend.Quant[];
  readonly templateGoal: H;
  readonly recAdtCache: Map<string, boolean>;
  nodeBudget: number;
}
