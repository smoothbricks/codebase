// Multi-field Record-TRMC, Option-TRMC, and general/compound Right-Fold barrel.
export {
  type DetectedOptionConsWrapper,
  detectOptionConsWrappers,
  matchOptionTrmcStep,
  matchRightFoldStep,
  tryDetectOptionTrmc,
  tryDetectRightFold,
  tryOutlineCompoundRightFold,
} from './extended-trmc/option-and-right-fold.js';
export {
  type DetectedRecordStepWrapper,
  detectRecordStepWrappers,
  type MatchedRecordTrmcStep,
  matchRecordTrmcStmt,
  tryDetectRecordTrmc,
} from './extended-trmc/record-trmc.js';
