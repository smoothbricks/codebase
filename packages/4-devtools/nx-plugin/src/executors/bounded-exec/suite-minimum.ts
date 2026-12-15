import { readLastWalls as readLastWallsFromFile } from '@smoothbricks/exec-schedule/suite-minimum';
import { TEST_RESULTS_FILE } from './test-results.js';

/**
 * The minimum a whole-suite test leaf names on its reservation (specs/cowshed/05_gateway.md, "A minimum for a whole
 * suite"): delegates all LPT makespan and minimum-thread calculations to `@smoothbricks/exec-schedule/suite-minimum`.
 */
export {
  fewestThreadsWithin,
  suiteMinimum,
  suiteWall,
  wholeSuiteMinimum,
} from '@smoothbricks/exec-schedule/suite-minimum';

export function readLastWalls(directory: string): Promise<Map<string, number>> {
  return readLastWallsFromFile(directory, TEST_RESULTS_FILE);
}
