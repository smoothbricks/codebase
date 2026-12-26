import typia from 'typia';
import { describeRemoteHttpTimeout, remoteRequest } from '../lib/remote-http.js';
import type { ReleasePackageInfo } from './core.js';
import { transportFailureDetail } from './durable-state.js';

/** The longest one package is waited for. The slowest seen took 13 minutes from publish to download. */
const DOWNLOAD_WAIT_LIMIT_MS = 20 * 60_000;
const DOWNLOAD_POLL_MS = 10_000;
const DOWNLOAD_REPORT_MS = 60_000;

type PublishedVersion = Pick<ReleasePackageInfo, 'name' | 'version'>;

/** Whether an install can fetch a published version now; `detail` says what is missing. */
export type DownloadState = { kind: 'available' } | { kind: 'unavailable'; detail: string };

/** What waiting for a download asks of the outside world, clock included. */
export interface DownloadWaitShell<Package extends PublishedVersion = ReleasePackageInfo> {
  downloadState(pkg: Package): Promise<DownloadState>;
  /** Monotonic milliseconds. */
  now(): number;
  sleep(ms: number): Promise<void>;
  log(message: string): void;
}

/** Return once `needed` can be downloaded; past the limit, throw before `dependent` is published. */
export async function awaitDownload<Package extends PublishedVersion>(
  shell: DownloadWaitShell<Package>,
  needed: Package,
  dependent: Package,
): Promise<void> {
  const neededVersion = `${needed.name}@${needed.version}`;
  const dependentVersion = `${dependent.name}@${dependent.version}`;
  const limitMinutes = DOWNLOAD_WAIT_LIMIT_MS / 60_000;
  const started = shell.now();
  let nextReport = 0;
  for (;;) {
    const state = await shell.downloadState(needed);
    const waited = shell.now() - started;
    const seconds = Math.round(waited / 1000);
    if (state.kind === 'available') {
      if (nextReport > 0) {
        shell.log(`${dependentVersion}: ${neededVersion} can be downloaded after ${seconds}s.`);
      }
      return;
    }
    if (waited >= DOWNLOAD_WAIT_LIMIT_MS) {
      throw new Error(
        `${neededVersion} still cannot be downloaded from npm after ${limitMinutes} minutes (${state.detail}). ` +
          `Stopped before publishing ${dependentVersion}: neither it nor any package after it was published. ` +
          `Starting the Publish workflow again is safe: it skips what is already published and waits for ${neededVersion} again.`,
      );
    }
    if (waited >= nextReport) {
      shell.log(
        `${dependentVersion}: waiting for ${neededVersion} to be downloadable (${seconds}s of at most ${limitMinutes}m): ${state.detail}`,
      );
      nextReport += DOWNLOAD_REPORT_MS;
    }
    await shell.sleep(DOWNLOAD_POLL_MS);
  }
}

interface DownloadPackument {
  versions: Record<string, { dist: { tarball: string } }>;
}

const parseDownloadPackument = typia.json.createIsParse<DownloadPackument>();

/**
 * Ask the public registry what an install asks: the abbreviated packument, then the file it names. Both are needed,
 * because npm lists a version minutes before it serves the file. No answer counts as unavailable: the wait's limit
 * bounds it, and one lost request must not end a release.
 */
export async function npmDownloadState(
  pkg: PublishedVersion,
  registry = 'https://registry.npmjs.org/',
): Promise<DownloadState> {
  const op = `check the npm download of ${pkg.name}@${pkg.version}`;
  try {
    const listed = await remoteRequest(op, `${registry}${pkg.name.replace('/', '%2f')}`, {
      headers: { accept: 'application/vnd.npm.install-v1+json' },
    });
    if (!listed.ok) {
      return unavailable(describeRemoteHttpTimeout(listed.error));
    }
    if (!listed.value.ok) {
      return unavailable(`npm answers ${listed.value.status} for the package`);
    }
    const tarball = parseDownloadPackument(listed.value.body)?.versions[pkg.version]?.dist.tarball;
    if (tarball === undefined) {
      return unavailable('npm does not list the version');
    }
    const file = await remoteRequest(op, tarball, { method: 'HEAD' });
    if (!file.ok) {
      return unavailable(describeRemoteHttpTimeout(file.error));
    }
    return file.value.ok
      ? { kind: 'available' }
      : unavailable(`npm lists the version, but answers ${file.value.status} for its file`);
  } catch (error) {
    const failure = transportFailureDetail(error);
    if (failure === null) {
      throw error;
    }
    return unavailable(failure);
  }
}

function unavailable(detail: string): DownloadState {
  return { kind: 'unavailable', detail };
}
