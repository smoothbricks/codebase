import { appendFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { Command, CommanderError, InvalidArgumentError, Option } from 'commander';
import { variants } from './generate/index.js';
import { cliPackageVersion } from './lib/cli-package.js';
import { CliDiagnosticError, decode, findRepoRoot, printCommandOutput } from './lib/run.js';
import { RELEASE_BUMPS } from './release/core.js';
import { type DeploymentStage, parseDeploymentStage, parsePullRequestNumber } from './wrangler/stage.js';

export async function runCli(argv = process.argv.slice(2)): Promise<void> {
  // Every Nx smoo loads in-process or starts answers from the installed Nx: a daemon otherwise installs `nx@latest` to
  // answer Nx Console's status, and a client without the variable recomputes the daemon's graph.
  process.env.NX_USE_LOCAL = 'true';
  // `smoo nx-<tool>` hands argv to the tool before Commander parses anything (lib/nx-tools.ts).
  const [command, ...args] = argv;
  if (command?.startsWith('nx-')) {
    const { runNxTool } = await import('./lib/nx-tools.js');
    process.exitCode = runNxTool(command, args);
    return;
  }
  const program = buildProgram();
  try {
    await program.parseAsync(argv, { from: 'user' });
  } catch (error) {
    if (error instanceof CommanderError) {
      if (error.code !== 'commander.helpDisplayed') {
        process.exitCode = error.exitCode;
      }
      return;
    }
    reportFatal(error);
    process.exitCode = 1;
  }
}

// A failure's diagnostics must never die here. This printed only `error.message`,
// so a Bun ShellError -- whose message is the useless literal "Failed with exit
// code 1" and whose captured stdout/stderr hang off the error as properties --
// reduced a real CI failure to one unactionable line. Print everything the error
// carries: captured output, the cause chain, and the stack that names the call
// site that ran the command.
export function reportFatal(error: unknown): void {
  if (!(error instanceof Error)) {
    console.error(error);
    return;
  }
  if (error instanceof CliDiagnosticError) {
    console.error(error.message);
    return;
  }
  console.error(error.stack ?? error.message);
  printCapturedStreams(error);
  let cause: unknown = error.cause;
  while (cause !== undefined) {
    if (!(cause instanceof Error)) {
      console.error('Caused by:', cause);
      return;
    }
    console.error(`Caused by: ${cause.stack ?? cause.message}`);
    printCapturedStreams(cause);
    cause = cause.cause;
  }
}

function printCapturedStreams(error: Error): void {
  printCommandOutput(capturedStream(error, 'stdout'), capturedStream(error, 'stderr'));
}

function capturedStream(error: Error, key: 'stdout' | 'stderr'): string {
  if (!(key in error)) {
    return '';
  }
  const value: unknown = Reflect.get(error, key);
  if (typeof value === 'string') {
    return value;
  }
  return value instanceof Uint8Array ? decode(value) : '';
}

// Building the program loads only what option parsing needs; every action imports its own modules, so a git hook's
// `smoo` call pays for its one command and never for the other commands' dependency graphs.
function buildProgram(): Command {
  const program = new Command();
  program
    .name('smoo')
    .description('SmoothBricks monorepo tooling')
    .version(cliPackageVersion, '-v, --version', 'print smoo version')
    .exitOverride()
    // `smoo secrets run <group> <command...>` hands the rest of argv to a
    // child verbatim, flags included. Commander only stops parsing after the
    // first operand when positional options are enabled here, on the parent
    // of the command that declares `passThroughOptions`.
    .enablePositionalOptions()
    .showHelpAfterError()
    .addHelpText('after', '\n  nx-<tool> [args...]  run a SmoothBricks Nx tool: its smoo-nx-<tool> bin');

  program
    .command('lint [files...]')
    .description('Run the native TypeScript Compiler API typed-AST linter over source and test files')
    .option('--anti-slop <mode>', 'anti-slop enforcement scope: all, changed, or off', 'changed')
    .option('--base <ref>', 'git base ref for --anti-slop=changed')
    .option('--no-unbounded-wait', 'disable unbounded-wait checks')
    .option('--strict-boundaries', 'enable HTS-UNBRANDED-BOUNDARY exported parameter checks')
    .option('--json', 'emit JSON findings array')
    .action(
      async (
        files: string[],
        options: {
          antiSlop?: string;
          base?: string;
          unboundedWait?: boolean;
          strictBoundaries?: boolean;
          json?: boolean;
        },
      ) => {
        const { runTypedAstLintCli } = await import('./lint/typed-ast-linter.js');
        const mode =
          options.antiSlop === 'all' || options.antiSlop === 'off' || options.antiSlop === 'changed'
            ? options.antiSlop
            : 'changed';
        const resolvedFiles = files.map((file) => resolve(process.cwd(), file));
        runTypedAstLintCli(await findRepoRoot(), resolvedFiles, {
          antiSlop: mode,
          baseRef: options.base,
          checkUnboundedWaits: options.unboundedWait !== false,
          checkUnbrandedBoundaries: options.strictBoundaries === true || mode !== 'off',
          json: options.json === true,
        });
      },
    );

  const monorepo = program.command('monorepo').description('Manage SmoothBricks-style monorepos');
  monorepo
    .command('init')
    .option('--runtime-only', 'only sync root Bun/Node runtime metadata')
    .option('--sync-runtime', 'sync root Bun/Node runtime metadata outside devenv')
    .action(async (options: { runtimeOnly?: boolean; syncRuntime?: boolean }) => {
      const { initMonorepo } = await import('./monorepo/index.js');
      await initMonorepo(await findRepoRoot(), options);
    });
  monorepo
    .command('validate')
    .option('--fix', 'apply safe monorepo policy fixes before validation')
    .option('--fail-fast', 'stop after the first failing validation pack')
    .option(
      '--only-if-new-workspace-package',
      'skip validation unless a new workspace package manifest is staged; then build and pack-validate only the new packages',
    )
    .option('--verbose', 'print validation progress and successful checks')
    .option(
      '--projects <names>',
      'comma-separated Nx project names to build and pack-validate (a release selection); default: every project',
    )
    .option(
      '--repairs-pending',
      'the run repairs pending releases before it publishes (Publish), so a pin at a tagged version the registry lacks is accepted',
    )
    .action(
      async ({
        onlyIfNewWorkspacePackage,
        projects,
        ...options
      }: {
        fix?: boolean;
        failFast?: boolean;
        onlyIfNewWorkspacePackage?: boolean;
        verbose?: boolean;
        projects?: string;
        repairsPending?: boolean;
      }) => {
        const root = await findRepoRoot();
        let selected = projects
          ?.split(',')
          .map((name) => name.trim())
          .filter((name) => name.length > 0);
        // The pre-commit hook asks on every commit; only a staged new package pays for the validator's Nx graph, and
        // only for that package's projects: Nx builds what they depend on, and nothing that cannot reach them.
        if (onlyIfNewWorkspacePackage) {
          const { newWorkspacePackageProjects } = await import('./monorepo/new-workspace-package.js');
          const added = await newWorkspacePackageProjects(root);
          if (added.length === 0) return;
          selected ??= added;
        }
        const { validateMonorepo } = await import('./monorepo/index.js');
        await validateMonorepo(root, { ...options, projects: selected });
      },
    );
  monorepo.command('update').action(async () => {
    const { updateManagedFiles } = await import('./monorepo/index.js');
    await updateManagedFiles(await findRepoRoot());
  });
  monorepo
    .command('check')
    .option(
      '--warn',
      'report managed-file drift as warnings (GitHub annotations) instead of failing; package policies still fail',
    )
    .action(async (options: { warn?: boolean }) => {
      const { checkManagedFiles } = await import('./monorepo/index.js');
      await checkManagedFiles(await findRepoRoot(), { warn: options.warn });
    });
  monorepo.command('diff').action(async () => {
    const { diffManagedFiles } = await import('./monorepo/index.js');
    await diffManagedFiles(await findRepoRoot());
  });
  monorepo
    .command('link-git-sources')
    .description(
      'Reconcile smoo.developerLinks and smoo.gitSources, materializing pinned 40-hex Git-source slices when needed',
    )
    .option('--frozen-git-sources', 'bind pinned smoo.gitSources slices even when a local sibling checkout exists')
    .action(async (options: { frozenGitSources?: boolean }) => {
      const { linkGitSources } = await import('./monorepo/index.js');
      await linkGitSources(await findRepoRoot(), { frozenGitSources: options.frozenGitSources });
    });
  monorepo
    .command('pin-git-sources')
    .description(
      'Stamp smoo.gitSources.<alias>.rev from clean, remote-reachable sibling checkouts (refuses UNPUSHED_LINK_REV)',
    )
    .action(async () => {
      const { pinGitSources } = await import('./monorepo/index.js');
      await pinGitSources(await findRepoRoot());
    });
  monorepo
    .command('validate-commit-msg <commitMsgFile>')
    .option('--fix', 'format the commit message before validation')
    .action(async (commitMsgFile: string, options: { fix?: boolean }) => {
      const { validateCommitMessageFile } = await import('./monorepo/index.js');
      validateCommitMessageFile(commitMsgFile, options, await findRepoRoot());
    });
  monorepo
    .command('check-public-denylist [revisions...]')
    .description(
      'check public text using local denylist patterns; --staged and --commit-message also guard sibling projects and HOME',
    )
    .option(
      '--remote <name>',
      'judge only the commit messages <name> does not already hold (its remote-tracking branches); default: all history behind the revisions',
    )
    .addOption(
      new Option('--staged', 'judge only added lines in the index git supplied').conflicts(['remote', 'commitMessage']),
    )
    .addOption(
      new Option('--commit-message <path>', 'judge the commit message after conventional formatting').conflicts([
        'remote',
        'staged',
      ]),
    )
    .action(async (revisions: string[], options: { remote?: string; staged?: boolean; commitMessage?: string }) => {
      const { checkPublicCommitDenylist, checkPublicDenylist } = await import('./monorepo/public-denylist.js');
      const root = await findRepoRoot();
      if (options.staged || options.commitMessage !== undefined) {
        if (revisions.length > 0) {
          throw new InvalidArgumentError('revisions cannot be combined with --staged or --commit-message');
        }
        await checkPublicCommitDenylist(
          root,
          options.commitMessage === undefined ? { kind: 'staged' } : { kind: 'message', path: options.commitMessage },
        );
        return;
      }
      await checkPublicDenylist(root, revisions.length > 0 ? revisions : ['HEAD'], options.remote);
    });
  monorepo
    .command('check-binary-leak <paths...>')
    .description(
      'Scan native ELF/Mach-O binaries (.rodata/symbol sections) for VIS-BINARY-LEAK host paths or private names',
    )
    .action(async (paths: string[]) => {
      const { checkBinaryLeaks } = await import('./monorepo/binary-leak-scan.js');
      checkBinaryLeaks(await findRepoRoot(), paths);
    });
  monorepo
    .command('record-sibling-projects')
    .description(
      'record the Git repositories beside the project in its git config, for commit hooks whose view cannot list them; run on the host',
    )
    .action(async () => {
      const { recordSiblingProjectsCommand } = await import('./monorepo/public-denylist.js');
      await recordSiblingProjectsCommand(await findRepoRoot());
    });
  monorepo
    .command('sync-bun-lockfile-versions')
    .option('--stage', 'stage bun.lock when versions were resynced; quiet when clean')
    .action(async (options: { stage?: boolean }) => {
      const { syncBunLockfileVersions } = await import('./monorepo/index.js');
      syncBunLockfileVersions(await findRepoRoot(), options.stage ? { log: false, stage: true } : {});
    });
  monorepo
    .command('list-release-packages')
    .option('--fail-empty', 'fail when no owned release packages are found')
    .option('--github-output <path>', 'append projects=<nx-projects> to a GitHub Actions output file')
    .action(async (options: { failEmpty?: boolean; githubOutput?: string }) => {
      const { listReleaseProjectNamesForNx } = await import('./monorepo/index.js');
      const packages = listReleaseProjectNamesForNx(await findRepoRoot(), options);
      if (!options.githubOutput) {
        console.log(packages);
      }
    });
  monorepo.command('validate-public-tags').action(async () => {
    const { validatePublicPackageTags } = await import('./monorepo/index.js');
    validatePublicPackageTags(await findRepoRoot());
  });
  monorepo
    .command('setup-test-tracing')
    .description('Configure LMAO Bun test tracing for workspace packages')
    .option('--all', 'configure every workspace package')
    .option('--projects <projects>', 'comma-separated Nx project names, package names, or package roots')
    .option('--op-context-export <exportName>', 'named op context export imported by test-suite-tracer', 'opContext')
    .option(
      '--tracer-module <module>',
      'module specifier that exports defineTestTracer',
      '@smoothbricks/lmao/testing/bun',
    )
    .option('--dry-run', 'print generator invocations without writing files')
    .action(
      async (options: {
        all?: boolean;
        projects?: string;
        opContextExport?: string;
        tracerModule?: string;
        dryRun?: boolean;
      }) => {
        const { setupTestTracing } = await import('./monorepo/index.js');
        await setupTestTracing(await findRepoRoot(), options);
      },
    );

  monorepo
    .command('merge-driver <kind> <base> <ours> <theirs> [pathname]')
    .description('Structural 3-way git merge driver for Cargo.toml, JSON manifests, and barrel index.ts files')
    .action(async (kind: string, base: string, ours: string, theirs: string) => {
      const { isMergeDriverKind, MERGE_DRIVER_KINDS, runMergeDriver } = await import('./monorepo/merge-driver.js');
      if (!isMergeDriverKind(kind)) {
        throw new InvalidArgumentError(
          `Unsupported merge driver kind "${kind}"; expected one of: ${MERGE_DRIVER_KINDS.join(', ')}`,
        );
      }
      process.exitCode = runMergeDriver(kind, base, ours, theirs);
    });
  // `smoo g` / `smoo generate` — subcommands are driven by the variant
  // registry in src/generate/index.ts. To add a new variant, add an entry
  // there; the CLI wiring below picks it up automatically.
  const g = program.command('g').alias('generate').description('Scaffold workspace packages and components');
  for (const [variantName, variant] of Object.entries(variants)) {
    const sub = g.command(`${variantName} <name>`).description(variant.description);
    for (const opt of variant.options ?? []) {
      sub.option(opt.flag, opt.description);
    }
    sub.option('--dry-run', 'preview changes without writing');
    sub.action(async (name: string, options: { dryRun?: boolean; public?: boolean; wasm?: boolean }) => {
      const { assertGenerateFlags, generate } = await import('./generate/index.js');
      await generate(
        await findRepoRoot(),
        variantName,
        name,
        assertGenerateFlags({
          dryRun: options.dryRun === true,
          public: options.public === true,
          wasm: options.wasm === true,
        }),
      );
    });
  }

  const release = program.command('release').description('Version, publish, and create GitHub Releases');
  release.command('npm-status').action(async () => {
    const { printReleaseState } = await import('./release/index.js');
    await printReleaseState(await findRepoRoot());
  });
  release
    .command('repair-pending')
    .description('Repair incomplete older release commits before releasing the current HEAD')
    .option('--dry-run [dryRun]', 'run without pushing, publishing, or writing GitHub Releases', dryRunOption)
    .option('--ref <ref>', 'fixed release graph ref to inspect')
    .option('--platform-outputs <paths>', 'comma-separated cross-platform repair output roots grouped by release SHA')
    .option('--repair-outputs <path>', 'prebuilt Linux repair outputs directory produced by linux-release-candidate')
    .option(
      '--incoming-release-state <path>',
      'directory holding release-head and release-state.bundle for the release arriving in this run',
    )
    .action(
      async (options: {
        dryRun?: boolean;
        incomingReleaseState?: string;
        platformOutputs?: string;
        repairOutputs?: string;
        ref?: string;
      }) => {
        // The source self-hosting shim has no Typia transform; release commands import transformed output validators.
        const { releaseRepairPending } = await import('./release/index.js');
        await releaseRepairPending(await findRepoRoot(), { ...options, dryRun: options.dryRun === true });
      },
    );
  release
    .command('build-platform-outputs')
    .description('Build selected current and pending-release platform outputs')
    .addOption(bumpOption().makeOptionMandatory())
    .option(
      '--projects <projects>',
      'comma-separated Nx projects to release, or all for every owned release package; blank releases package-local changes',
    )
    .requiredOption('--targets <targets>', 'comma-separated Nx platform target names or globs')
    .requiredOption('--output <path>', 'output directory for current and repair artifacts')
    .option('--repair-outputs <path>', 'output directory for prebuilt Linux repair outputs alongside platform repairs')
    .option('--repair-linux-targets <targets>', 'comma-separated supplemental Linux target globs for repairs')
    .option('--ref <ref>', 'fixed release graph ref to inspect')
    .option('--github-output <path>', 'append selected current platform projects to a GitHub Actions output file')
    .action(
      async (options: {
        bump: string;
        projects?: string;
        githubOutput?: string;
        output: string;
        repairOutputs?: string;
        repairLinuxTargets?: string;
        ref?: string;
        targets: string;
      }) => {
        // The source self-hosting shim has no Typia transform; release commands import transformed output validators.
        const { releaseCollectPlatformOutputs } = await import('./release/index.js');
        await releaseCollectPlatformOutputs(await findRepoRoot(), options);
      },
    );
  release
    .command('build-repair-outputs')
    .description('Build prebuilt Linux outputs for pending npm-missing historical releases')
    .requiredOption('--output <path>', 'output directory for prebuilt repair artifacts')
    .option('--linux-targets <targets>', 'comma-separated supplemental Linux target globs for repairs')
    .option('--ref <ref>', 'fixed release graph ref to inspect')
    .action(async (options: { output: string; linuxTargets?: string; ref?: string }) => {
      const { releaseCollectRepairOutputs } = await import('./release/index.js');
      await releaseCollectRepairOutputs(await findRepoRoot(), options);
    });
  release
    .command('version')
    .description('Bump release package versions and create the release commit; writes no tags')
    .addOption(bumpOption().default('auto'))
    .option(
      '--projects <projects>',
      'comma-separated Nx projects to release, or all for every owned release package; blank releases package-local changes',
    )
    .option('--dry-run [dryRun]', 'preview the bump without writing versions or a release commit', dryRunOption)
    .option('--github-output <path>', 'append mode=<mode> and projects=<nx-projects> to a GitHub Actions output file')
    .action(async (options: { bump: string; projects?: string; dryRun?: boolean; githubOutput?: string }) => {
      const { releaseVersion } = await import('./release/index.js');
      await releaseVersion(await findRepoRoot(), {
        bump: options.bump,
        projects: options.projects,
        dryRun: options.dryRun === true,
        githubOutput: options.githubOutput,
      });
    });
  release
    .command('tag')
    .description('Create the release tags for the release commit at HEAD')
    .option('--dry-run [dryRun]', 'report the tags without creating them', dryRunOption)
    .action(async (options: { dryRun?: boolean }) => {
      const { releaseCreateTags } = await import('./release/index.js');
      await releaseCreateTags(await findRepoRoot(), { dryRun: options.dryRun === true });
    });
  release
    .command('publish')
    .addOption(bumpOption().default('auto'))
    .option('--dry-run [dryRun]', 'run without pushing, publishing, or writing GitHub Releases', dryRunOption)
    .option(
      '--prebuilt <directories...>',
      'publish only outputs matching the collected artifact manifests in these directories',
    )
    .action(async (options: { bump: string; dryRun?: boolean; prebuilt?: string[] }) => {
      const { releasePublish } = await import('./release/index.js');
      await releasePublish(await findRepoRoot(), {
        ...options,
        dryRun: options.dryRun === true,
        prebuilt: options.prebuilt,
      });
    });
  release
    .command('pack')
    .description('Pack publishable artifacts and write a manifest without publishing or touching Git')
    .requiredOption('--projects <projects>', 'comma-separated Nx project names')
    .requiredOption('--output <path>', 'empty output directory for tarballs and the manifest')
    .action(async (options: { projects: string; output: string }) => {
      const { releasePack } = await import('./release/index.js');
      await releasePack(await findRepoRoot(), options);
    });
  release
    .command('dispatch')
    .description(
      'Start publish.yml on the release branch (serialized by workflow_dispatch concurrency, never holding cowshed land-turn)',
    )
    .addOption(bumpOption().default('auto'))
    .option(
      '--projects <projects>',
      'comma-separated Nx projects to release, or all for every owned release package; blank releases package-local changes',
    )
    .option(
      '--dry-run [dryRun]',
      'dispatch a release run that writes no versions, tags, publishes or GitHub Releases',
      dryRunOption,
    )
    .option('--remote <remote>', 'git remote whose branch the run releases')
    .option('--branch <branch>', 'branch the run is dispatched on')
    .option('--no-wait', 'print the created run URL and exit immediately without waiting for completion')
    .action(
      async (options: {
        bump: string;
        projects?: string;
        dryRun?: boolean;
        remote?: string;
        branch?: string;
        wait?: boolean;
      }) => {
        const { releaseDispatch } = await import('./release/index.js');
        await releaseDispatch(await findRepoRoot(), { ...options, dryRun: options.dryRun === true });
      },
    );
  release
    .command('retag-unpublished')
    .description('Move unpublished owned release tags to a later commit without bumping versions')
    .argument('<tag...>', 'owned release tags to move, for example @scope/pkg@1.2.3')
    .option('--to <ref>', 'commit or ref to move tags to', 'HEAD')
    .option('--push', 'push moved tags with force-with-lease')
    .option('--dispatch', 'push moved tags and start publish.yml with bump=auto')
    .option('--remote <remote>', 'git remote used for pushed tags')
    .option('--branch <branch>', 'branch used for publish workflow dispatch')
    .option('--dry-run [dryRun]', 'validate and print the retag operation without mutating refs', dryRunOption)
    .action(
      async (
        tags: string[],
        options: {
          to?: string;
          push?: boolean;
          dispatch?: boolean;
          remote?: string;
          branch?: string;
          dryRun?: boolean;
        },
      ) => {
        const { releaseRetagUnpublished } = await import('./release/index.js');
        await releaseRetagUnpublished(await findRepoRoot(), {
          tags,
          to: options.to,
          push: options.push === true,
          dispatch: options.dispatch === true,
          remote: options.remote,
          branch: options.branch,
          dryRun: options.dryRun === true,
        });
      },
    );
  release
    .command('bootstrap-npm-packages')
    .alias('bootstrap')
    .description('Publish minimal npm placeholder packages so trusted publishing can be configured')
    .option('--dry-run [dryRun]', 'show placeholder publishes without logging in or publishing', dryRunOption)
    .option('--skip-login', 'skip npm browser login before publishing placeholders')
    .option('--otp <otp>', 'npm one-time password for placeholder publish operations')
    .option('--package <name...>', 'only bootstrap the selected owned release package names')
    .action(async (options: { dryRun?: boolean; skipLogin?: boolean; otp?: string; package?: string[] }) => {
      const { releaseBootstrapNpmPackages } = await import('./release/index.js');
      await releaseBootstrapNpmPackages(await findRepoRoot(), {
        dryRun: options.dryRun === true,
        skipLogin: options.skipLogin === true,
        otp: options.otp,
        packages: options.package ?? [],
      });
    });
  release
    .command('trust-publisher')
    .description('Configure npm trusted publishing for owned release packages')
    .option('--dry-run [dryRun]', 'show npm trust changes without saving them', dryRunOption)
    .option('--bootstrap', 'publish missing npm placeholder packages before configuring trust')
    .option('--bootstrap-otp <otp>', 'npm one-time password for placeholder publishes during --bootstrap')
    .option('--skip-login', 'skip npm browser login before publishing placeholders during --bootstrap')
    .option('--package <name...>', 'only configure the selected owned release package names')
    .action(
      async (options: {
        dryRun?: boolean;
        bootstrap?: boolean;
        bootstrapOtp?: string;
        skipLogin?: boolean;
        package?: string[];
      }) => {
        const { releaseTrustPublisher } = await import('./release/index.js');
        await releaseTrustPublisher(await findRepoRoot(), {
          dryRun: options.dryRun === true,
          bootstrap: options.bootstrap === true,
          bootstrapOtp: options.bootstrapOtp,
          skipLogin: options.skipLogin === true,
          packages: options.package ?? [],
        });
      },
    );

  const devenv = program.command('devenv').description('Manage the repository devenv shell');
  devenv
    .command('update')
    .description('Update the devenv inputs, then record the release verdict of the devenv rev devenv.lock locks')
    .action(async () => {
      const { updateDevenv } = await import('./devenv/index.js');
      await updateDevenv(await findRepoRoot());
    });
  devenv.command('reload').action(async () => {
    const { reloadDevenv } = await import('./devenv/index.js');
    await reloadDevenv(await findRepoRoot());
  });
  devenv
    .command('record-release')
    .description('Record whether the devenv rev devenv.lock locks is a release (asks its remote once per rev)')
    .action(async () => {
      const { recordDevenvReleaseVerdict } = await import('./devenv/index.js');
      await recordDevenvReleaseVerdict(await findRepoRoot());
    });

  const nixpkgsOverlay = program.command('nixpkgs-overlay').description('Manage the repository nixpkgs overlay');
  nixpkgsOverlay.command('update').action(async () => {
    const { updateNixpkgsOverlay } = await import('./devenv/index.js');
    await updateNixpkgsOverlay(await findRepoRoot());
  });

  const nx = program.command('nx').description('Nx workspace helpers');
  nx.command('list-targets')
    .description('List project:target entries for every Nx project')
    .action(async () => {
      const { listTargets } = await import('./nx/index.js');
      await listTargets(await findRepoRoot());
    });
  nx.command('list-projects')
    .description('List Nx projects matching filters')
    .requiredOption('--with-target <target>', 'only include projects defining this target')
    .action(async (options: { withTarget?: string }) => {
      const { listProjects } = await import('./nx/index.js');
      await listProjects(await findRepoRoot(), options);
    });
  nx.command('refresh-test-timings <project>')
    .description("Rewrite a project's Bun --timings manifest from one unsharded run of its sharded suite")
    .action(async (project: string) => {
      const { refreshTestTimings } = await import('./nx/index.js');
      await refreshTestTimings(await findRepoRoot(), project);
    });

  const githubCi = program.command('github-ci').description('GitHub Actions helpers');
  githubCi
    .command('dispatch-workflow')
    .requiredOption('--workflow <workflow>')
    .requiredOption('--ref <ref>')
    .action(async (options: { workflow: string; ref: string }) => {
      const { dispatchCiWorkflow } = await import('./github-ci/api.js');
      await dispatchCiWorkflow(options.workflow, options.ref);
    });
  githubCi
    .command('ensure-pull-request')
    .requiredOption('--head <branch>')
    .requiredOption('--base <branch>')
    .requiredOption('--title <title>')
    .requiredOption('--body <body>')
    .action(async (options: { head: string; base: string; title: string; body: string }) => {
      const { ensureCiPullRequest } = await import('./github-ci/api.js');
      await ensureCiPullRequest(options);
    });
  githubCi
    .command('nx-smart')
    .requiredOption('--target <target>')
    .option('--name <name>')
    .option('--step <step>')
    .addOption(new Option('--mode <mode>', 'how Nx selects projects').choices(NX_MODES).default('auto'))
    .option('--configuration <configuration>')
    .option('--stage <stage>')
    .option('--stream-output', 'stream Nx task output without prefixes')
    .action(
      async (options: {
        target: string;
        name?: string;
        step?: string;
        mode: (typeof NX_MODES)[number];
        configuration?: string;
        stage?: string;
        streamOutput?: boolean;
      }) => {
        const { githubCiNxSmart } = await import('./github-ci/index.js');
        await githubCiNxSmart(await findRepoRoot(), options);
      },
    );
  githubCi
    .command('nx-run-many')
    .requiredOption('--targets <targets>')
    .option('--projects <projects>')
    .option('--projects-with-targets <targets>', 'select projects owning any comma-separated target or target glob')
    .option('--configuration <configuration>')
    .option('--collect-outputs <directory>')
    .action(
      async (options: {
        targets: string;
        projects?: string;
        projectsWithTargets?: string;
        configuration?: string;
        collectOutputs?: string;
      }) => {
        const { githubCiNxRunMany } = await import('./github-ci/index.js');
        await githubCiNxRunMany(await findRepoRoot(), options);
      },
    );
  githubCi
    .command('nx-run-arrived')
    .description("run the selected targets only, on their dependencies' outputs that arrived as artifacts")
    .requiredOption('--targets <targets>')
    .option('--projects <projects>')
    .action(async (options: { targets: string; projects?: string }) => {
      const { githubCiNxRunArrived } = await import('./github-ci/index.js');
      await githubCiNxRunArrived(await findRepoRoot(), options);
    });
  githubCi
    .command('apply-outputs <directories...>')
    .requiredOption('--source-sha <sha>', 'expected source commit SHA')
    .action(async (directories: string[], options: { sourceSha: string }) => {
      // GitHub CI commands stay lazy so source self-hosting can initialize Typia only at manifest boundaries.
      const { githubCiApplyOutputs } = await import('./github-ci/index.js');
      await githubCiApplyOutputs(await findRepoRoot(), directories, options.sourceSha);
    });
  githubCi
    .command('nx-deploy')
    .option('--stage <stage>', 'explicit staging, production, or prN override', usageArgument(parseDeploymentStage))
    .addOption(new Option('--mode <mode>', 'how Nx selects projects').choices(NX_MODES).default('run-many'))
    .option('--name <name>')
    .option('--step <step>')
    .option('--verify', 'run build, lint, and test before deploy')
    .option('--select-tag <tag>', 'deploy only projects carrying this nx tag')
    .action(
      async (options: {
        stage?: DeploymentStage;
        mode: (typeof NX_MODES)[number];
        name?: string;
        step?: string;
        verify?: boolean;
        selectTag?: string;
      }) => {
        const { githubCiNxDeploy } = await import('./github-ci/index.js');
        await githubCiNxDeploy(await findRepoRoot(), options);
      },
    );
  githubCi
    .command('macos-verify-needed')
    .description('Determine whether downstream macOS verification is needed for the current CI diff')
    .option('--cross-tests <targets>', 'comma-separated Darwin cross-test archive targets')
    .option('--go-tests <targets>', 'comma-separated Darwin Go cross-test build targets')
    .option('--github-output <path>', 'path to GitHub Actions GITHUB_OUTPUT file')
    .action(async (options: { crossTests?: string; goTests?: string; githubOutput?: string }) => {
      const { githubCiMacosVerifyNeeded } = await import('./github-ci/index.js');
      await githubCiMacosVerifyNeeded(await findRepoRoot(), options);
    });
  githubCi
    .command('collect-macos-verify')
    .requiredOption('--out-dir <directory>', 'directory to collect macOS verification outputs into')
    .option('--cross-tests <targets>', 'comma-separated Darwin cross-test archive targets')
    .option('--go-tests <targets>', 'comma-separated Darwin Go cross-test build targets')
    .action(async (options: { outDir: string; crossTests?: string; goTests?: string }) => {
      const { githubCiCollectMacosVerify } = await import('./github-ci/index.js');
      await githubCiCollectMacosVerify(await findRepoRoot(), options);
    });
  githubCi
    .command('restore-release-state')
    .requiredOption('--dir <directory>', 'directory containing release-head and release-state.bundle')
    .requiredOption('--expected-sha <sha>', 'validated candidate release commit SHA')
    .action(async (options: { dir: string; expectedSha: string }) => {
      const { githubCiRestoreReleaseState } = await import('./github-ci/index.js');
      await githubCiRestoreReleaseState(await findRepoRoot(), options.dir, options.expectedSha);
    });
  githubCi
    .command('push-managed-files')
    .description('Commit and push regenerated managed files and ensure the review PR exists')
    .action(async () => {
      const { githubCiPushManagedFiles } = await import('./github-ci/index.js');
      await githubCiPushManagedFiles(await findRepoRoot());
    });

  const pr = program.command('pr').description('Work with GitHub pull requests');
  pr.command('resolve [pr]')
    .description('Resolve conflict markers in a PR (agent-first, two-phase)')
    .option('--remote <name>', 'git remote hosting the PR branch (auto-inferred when omitted)')
    .option('--abort', 'discard an in-progress resolution and return to the original branch')
    .action(async (prArg: string | undefined, options: { remote?: string; abort?: boolean }) => {
      const { resolvePrConflicts } = await import('./pr/index.js');
      const exitCode = await resolvePrConflicts(await findRepoRoot(), prArg, options);
      if (exitCode !== 0) {
        process.exitCode = exitCode;
      }
    });

  const playwright = program.command('playwright').description('Manage Playwright browsers').enablePositionalOptions();
  const playwrightEnsure = playwright.command('ensure').description('Ensure a Playwright browser is available');
  playwrightEnsure
    .command('chromium')
    .description('Ensure Chromium is available for browser tests')
    .action(async () => {
      const { ensureChromium } = await import('./playwright/index.js');
      await ensureChromium();
    });
  playwright
    .command('run <command> [args...]')
    .description('Run a command with Chromium prepared and its browser path in the child environment')
    .passThroughOptions()
    .action(async (command: string, args: string[]) => {
      const { runWithChromium } = await import('./playwright/index.js');
      await runWithChromium(command, args);
    });

  const secrets = program
    .command('secrets')
    .description('Reconcile declared secrets: what Workers need, what workflows pass, what the repository holds')
    .enablePositionalOptions();
  secrets
    .command('run [group] [command...]')
    .description(
      'Run one command with one group of declared secrets in its environment. Shell entry resolves the ' +
        '`shell` group only, so a registry credential or the Nx cache token is resolved here, by the command ' +
        'that needs it, instead of by every direnv reload. The group is required and positional: with none, ' +
        'this lists the groups this repository declares and the secrets in each',
    )
    // Everything after the group reaches the child verbatim, flags included:
    // `smoo secrets run registry bun add -d @acme/x` must run `bun add -d
    // @acme/x`, not lose `-d` to this command's own parser.
    .passThroughOptions()
    .action(async (group: string | undefined, command: string[]) => {
      const { secretsRun } = await import('./secrets/run.js');
      process.exitCode = await secretsRun(await findRepoRoot(), group, command);
    });
  secrets
    .command('status')
    .description(
      'Show every declared secret with the scopes holding it. Exits 0 when every secret a managed workflow ' +
        'passes has a value in a scope the job reads, and 1 when one does not or when the repository, its ' +
        'secrets or a stage declaration could not be read',
    )
    .option(
      '-R, --repo <owner/name|remote>',
      "repository or remote name; defaults to the current branch's upstream remote",
    )
    .option(
      '--env <environment>',
      "also read this GitHub Environment; its value takes precedence over the repository's for a job bound to it",
    )
    .option(
      '--json',
      'write one JSON document to stdout instead of the table, for another tool to read; the exit code is ' +
        'unchanged, so a status that refuses still refuses',
    )
    .action(async (options: { repo?: string; env?: string; json?: boolean }) => {
      const { secretsStatus } = await import('./secrets/commands.js');
      process.exitCode = await secretsStatus(await findRepoRoot(), options);
    });
  secrets
    .command('set [name]')
    .description('Set secrets from pasted values; with no name, prompts for every secret the target scope still lacks')
    .option(
      '-R, --repo <owner/name|remote>',
      "repository or remote name; defaults to the current branch's upstream remote",
    )
    .option(
      '--env <environment>',
      "write into this GitHub Environment; its value takes precedence over the repository's for a job bound to it",
    )
    .action(async (name: string | undefined, options: { repo?: string; env?: string }) => {
      const { secretsSet } = await import('./secrets/commands.js');
      process.exitCode = await secretsSet(await findRepoRoot(), name, options);
    });
  secrets
    .command('sync')
    .description('Push every secret smoo.secrets can fetch locally to the repository')
    .option(
      '-R, --repo <owner/name|remote>',
      "repository or remote name; defaults to the current branch's upstream remote",
    )
    .option(
      '--env <environment>',
      "write into this GitHub Environment; its value takes precedence over the repository's for a job bound to it",
    )
    .action(async (options: { repo?: string; env?: string }) => {
      const { secretsSync } = await import('./secrets/commands.js');
      process.exitCode = await secretsSync(await findRepoRoot(), options);
    });

  const wrangler = program.command('wrangler').description('Cloudflare wrangler project helpers');
  wrangler
    .command('scaffold <project>')
    .description('Write a starter scripts/prepare-env.ts (manifest-driven) and wire its nx target')
    .option('--force', 'overwrite an existing scripts/prepare-env.ts')
    .action(async (project: string, options: { force?: boolean }) => {
      const { scaffold } = await import('./wrangler/scaffold.js');
      scaffold(await findRepoRoot(), project, { force: options.force });
    });
  wrangler
    .command('deploy-stage')
    .requiredOption('--stage <stage>', 'staging, production, or prN', usageArgument(parseDeploymentStage))
    .option('--config <path>', "deploy a build-generated flat wrangler.json instead of the project's own config")
    .option('--version-endpoint <url>', 'URL served by this worker whose trimmed body is the running version tag')
    .action(async (options: { stage: DeploymentStage; config?: string; versionEndpoint?: string }) => {
      const { deployStage } = await import('./wrangler/deploy-stage.js');
      await deployStage(process.cwd(), {
        stage: options.stage,
        repositoryRoot: await findRepoRoot(),
        ...(options.config ? { config: resolve(options.config) } : {}),
        ...(options.versionEndpoint ? { versionEndpoint: options.versionEndpoint } : {}),
      });
    });
  wrangler
    .command('deployed-version')
    .description('Print the version tag serving all traffic for this project\u2019s worker on a stage')
    .requiredOption('--stage <stage>', 'staging, production, or prN', usageArgument(parseDeploymentStage))
    .option('--config <path>', 'resolve the worker name from a build-generated flat wrangler.json')
    .option('--refresh', 'ask Cloudflare even when a fresh cached answer exists')
    .action(async (options: { stage: DeploymentStage; config?: string; refresh?: boolean }) => {
      const { deployedVersion } = await import('./wrangler/deployed-version.js');
      const report = await deployedVersion(process.cwd(), {
        stage: options.stage,
        ...(options.config ? { config: resolve(options.config) } : {}),
        ...(options.refresh ? { refresh: true } : {}),
      });
      // The tag alone on stdout: this is read by humans and by `$(...)`, and a version deployed
      // outside Nx genuinely has no tag, which `untagged` says without pretending to be one.
      console.log(report.versionTag ?? 'untagged');
    });
  wrangler
    .command('cleanup-pr')
    .description('Delete what the deploys of this repository\u2019s prN stage recorded, then those records')
    .requiredOption('--pr <number>', 'pull-request number', usageArgument(parsePullRequestNumber))
    .option('--dry-run', 'list what cleanup would delete and delete nothing')
    .option('--json', 'write the result as JSON instead of a sentence')
    .action(async (options: { pr: number; dryRun?: boolean; json?: boolean }) => {
      const { cleanupPullRequest, describeCleanup, describeInventory, inventoryPullRequest } =
        await import('./wrangler/deploy-stage.js');
      const root = await findRepoRoot();
      const { pr } = options;
      const json = options.json === true;
      if (options.dryRun === true) {
        const inventory = await inventoryPullRequest(root, pr);
        console.log(json ? JSON.stringify(inventory, null, 2) : describeInventory(inventory));
        return;
      }
      const result = await cleanupPullRequest(root, pr);
      console.log(json ? JSON.stringify(result, null, 2) : describeCleanup(result));
    });
  wrangler
    .command('sweep-pr-stages')
    .description(
      'Clean up every recorded prN stage whose pull request is closed, and fail when the account nears its Durable Object namespace limit',
    )
    .option(
      '--pr <number>',
      'sweep only this pull request, still only if closed',
      usageArgument(parsePullRequestNumber),
    )
    .option('--json', 'write the result as JSON instead of a report')
    .action(async (options: { pr?: number; json?: boolean }) => {
      const { describeSweep, sweepNeedsAttention, sweepRepositoryStages } = await import('./wrangler/stage-sweep.js');
      const result = await sweepRepositoryStages(
        await findRepoRoot(),
        options.pr === undefined ? {} : { only: options.pr },
      );
      const report = describeSweep(result);
      console.log(options.json === true ? JSON.stringify(result, null, 2) : report);
      if (process.env.GITHUB_STEP_SUMMARY) await appendFile(process.env.GITHUB_STEP_SUMMARY, report);
      if (sweepNeedsAttention(result)) {
        const reasons = [
          ...result.failed.map(({ pr }) => `pr${pr} could not be cleaned up`),
          ...(result.namespaces.over
            ? [`${result.namespaces.count} of ${result.namespaces.limit} Durable Object namespaces are in use`]
            : []),
        ];
        console.error(`::error title=PR stage sweep::${reasons.join('; ')}`);
        process.exitCode = 1;
      }
    });

  return program;
}

const NX_MODES = ['auto', 'affected', 'run-many'] as const;

function bumpOption(): Option {
  return new Option(
    '--bump <bump>',
    'how far to bump each released package: auto derives it from commits, and publishes a package with no release tag at the stable version its manifest declares',
  ).choices(RELEASE_BUMPS);
}

/**
 * Commander's parser for a value only a domain parser can judge. A value it refuses becomes a usage
 * error, which commander prints as one line before the command runs (`error: option '--pr <number>'
 * argument '0' is invalid.` and the parser's reason) and exits 1, where a throw from inside the
 * command would print a stack that names smoo's own call sites instead of what was wrong.
 */
function usageArgument<T>(parse: (value: string) => T): (value: string) => T {
  return (value) => {
    try {
      return parse(value);
    } catch (error) {
      if (error instanceof Error) throw new InvalidArgumentError(error.message);
      throw error;
    }
  };
}

/**
 * `--dry-run` alone, or `--dry-run true|false` from a workflow input. Anything else is refused: read
 * as "not a dry run", a typo would publish.
 */
function dryRunOption(value: string): boolean {
  if (value === 'true') return true;
  if (value === 'false') return false;
  throw new InvalidArgumentError('Expected true or false, or the flag alone.');
}
