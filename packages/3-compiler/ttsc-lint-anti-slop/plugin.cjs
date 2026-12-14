// ttsc plugin descriptor for @smoothbricks/ttsc-lint-anti-slop.
//
// The Go checker plugin lives in ./plugin/driver as a non-`main` library
// package and registers via driver.RegisterPlugin implementing both
// driver.ProgramPlugin and driver.CheckingProgramPlugin (strictly read-only;
// zero AST mutation).
//
// ttsc links non-`main` driver plugins into the shared native compiler host
// (alongside sibling plugins such as typia and @smoothbricks/lmao-ttsc) only
// when `stage` is `'transform'`; `stage: 'check'` is reserved by ttsc for
// standalone executable `package main` sidecars. Because this plugin implements
// CheckingProgramPlugin without mutating the Program, resident `ttsc --noEmit`
// / `check-serve` hosts reuse the Program across watch cycles and invoke
// CheckProgram directly with zero extra process spawn.
const path = require('node:path');

module.exports = function createAntiSlopTtscPlugin(context) {
  return {
    name: '@smoothbricks/ttsc-lint-anti-slop',
    source: path.resolve(context.dirname, 'plugin', 'driver'),
    stage: 'transform',
  };
};
