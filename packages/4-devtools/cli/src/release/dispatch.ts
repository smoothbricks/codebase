import type { ReleaseBump } from './core.js';

/** The publish workflow's dispatch inputs, as `publish.yml` declares them under `on.workflow_dispatch.inputs`. */
export interface PublishWorkflowInputs {
  readonly bump: ReleaseBump;
  /** Comma-separated Nx projects, `all`, or blank for the package-local changed set. */
  readonly projects: string;
  readonly dryRun: boolean;
}

/** The run a dispatch created, as the forge names it. */
export interface PublishRun {
  readonly id: string;
  readonly url: string;
}

export interface ReleaseDispatchShell {
  /** The commit `HEAD` names in this checkout. */
  head(): Promise<string>;
  /** The release branch's head on its remote, fetched into this checkout; null when the remote has no such branch. */
  fetchRemoteHead(branch: string): Promise<string | null>;
  isAncestor(ancestor: string, descendant: string): Promise<boolean>;
  /** Start `workflow` on `branch` and answer the run the forge created for it. */
  dispatchPublishWorkflow(workflow: string, branch: string, inputs: PublishWorkflowInputs): Promise<PublishRun>;
  /** Wait for `run` to complete and answer its conclusion: `success` for a run that passed. */
  awaitPublishRun(run: PublishRun): Promise<string>;
  log(message: string): void;
}

export interface ReleaseDispatchOptions {
  readonly workflow: string;
  readonly remote: string;
  readonly branch: string;
  readonly inputs: PublishWorkflowInputs;
  /** When false, print the dispatched run URL and return immediately without waiting. Defaults to true. */
  readonly wait?: boolean;
}

/**
 * Start the publish workflow on the remote release branch without holding any local `cowshed land-turn`
 * (specs/cowshed/05_gateway.md "A publish never holds the land turn"). Concurrent dispatches are serialized
 * by the workflow's GitHub Actions `concurrency` group (`release-${{ github.ref }}`), and concurrent local
 * `cowshed land` pushes during the build are reconciled by the publish job's bounded push-race retry loop.
 */
export async function dispatchRelease(shell: ReleaseDispatchShell, options: ReleaseDispatchOptions): Promise<void> {
  const { workflow, remote, branch } = options;
  const remoteHead = await shell.fetchRemoteHead(branch);
  if (remoteHead === null) {
    throw new Error(`Cannot dispatch ${workflow}: ${remote} has no branch ${branch}.`);
  }
  const run = await shell.dispatchPublishWorkflow(workflow, branch, options.inputs);
  if (options.wait === false) {
    shell.log(`Dispatched ${workflow} on ${branch} at ${remoteHead.slice(0, 12)}: ${run.url}.`);
    return;
  }
  shell.log(
    `Dispatched ${workflow} on ${branch} at ${remoteHead.slice(0, 12)}: ${run.url}. Waiting for completion (local lands remain unblocked).`,
  );
  const conclusion = await shell.awaitPublishRun(run);
  if (conclusion !== 'success') {
    throw new Error(`${workflow} run ${run.url} concluded ${conclusion}.`);
  }
  shell.log(`${workflow} run ${run.url} succeeded.`);
}

/** The run `gh workflow run` names in its output, which prints the created run's URL; null when it names none. */
export function publishRunFromDispatchOutput(output: string): PublishRun | null {
  const match = /(https?:\/\/\S+\/actions\/runs\/(\d+))/.exec(output);
  const url = match?.[1];
  const id = match?.[2];
  return url && id ? { id, url } : null;
}
