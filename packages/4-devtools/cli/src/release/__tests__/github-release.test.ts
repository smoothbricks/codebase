import { describe, expect, it } from 'bun:test';
import { readFile } from 'node:fs/promises';
import type { ReleasePackageInfo } from '../core.js';
import {
  createOrUpdateGithubRelease,
  DEPENDENCY_ONLY_RELEASE_NOTES,
  githubReleaseLookupStatus,
  type GithubReleaseWriteShell,
  nxProjectChangelogArgs,
  projectChangelogContents,
} from '../github-release.js';

const stable: ReleasePackageInfo = { name: '@scope/pkg', projectName: 'pkg', path: 'packages/pkg', version: '1.2.3' };
const prerelease: ReleasePackageInfo = {
  name: '@scope/pkg',
  projectName: 'pkg',
  path: 'packages/pkg',
  version: '2.0.0-beta.1',
};

describe('GitHub release helpers', () => {
  it('configures the Nx changelog API for render-only project changelogs', () => {
    expect(nxProjectChangelogArgs(stable, 'pkg@1.2.2', false)).toEqual({
      version: '1.2.3',
      projects: ['pkg'],
      gitCommit: false,
      gitTag: false,
      gitPush: false,
      stageChanges: false,
      createRelease: false,
      forceChangelogGeneration: true,
      deleteVersionPlans: false,
      dryRun: false,
      from: 'pkg@1.2.2',
    });
  });

  it('passes an explicit to ref when rendering changelog notes for a historical tag', () => {
    expect(nxProjectChangelogArgs(stable, 'pkg@1.2.2', false, 'pkg@1.2.3')).toEqual({
      version: '1.2.3',
      projects: ['pkg'],
      to: 'pkg@1.2.3',
      gitCommit: false,
      gitTag: false,
      gitPush: false,
      stageChanges: false,
      createRelease: false,
      forceChangelogGeneration: true,
      deleteVersionPlans: false,
      dryRun: false,
      from: 'pkg@1.2.2',
    });
  });

  it('marks the Nx changelog request as a first release when there is no previous tag', () => {
    expect(nxProjectChangelogArgs(stable, null, true)).toEqual({
      version: '1.2.3',
      projects: ['pkg'],
      gitCommit: false,
      gitTag: false,
      gitPush: false,
      stageChanges: false,
      createRelease: false,
      forceChangelogGeneration: true,
      deleteVersionPlans: false,
      dryRun: true,
      firstRelease: true,
    });
  });

  it('extracts the generated Nx project changelog body', () => {
    expect(
      projectChangelogContents(
        {
          projectChangelogs: {
            pkg: { contents: 'generated release notes' },
          },
        },
        'pkg',
      ),
    ).toBe('generated release notes');
  });

  it('renders a dependency-only body when Nx generates no project changelog', () => {
    // Nx bumps a project "because a dependency was bumped", and such a version
    // carries no commits of its own — so no changelog is the correct output
    // rather than a failure. Refusing here aborted a publish AFTER the new
    // versions had been written to every manifest, leaving the release half
    // done: one dependency-only package took down the whole run.
    expect(projectChangelogContents({ projectChangelogs: {} }, 'pkg')).toBe(DEPENDENCY_ONLY_RELEASE_NOTES);
  });

  it('distinguishes missing releases from unanswered GitHub lookups', () => {
    expect(githubReleaseLookupStatus('pkg@1.2.3', 0, '{"tagName":"pkg@1.2.3"}', '')).toEqual({ kind: 'exists' });
    expect(githubReleaseLookupStatus('pkg@1.2.3', 1, '', 'HTTP 404: release not found')).toEqual({ kind: 'absent' });
    // A 5xx or a dropped connection is not a verdict: the caller retries it
    // and, if it never resolves, refuses instead of recreating a release that
    // may well exist.
    expect(githubReleaseLookupStatus('pkg@1.2.3', 1, '', 'HTTP 503: Service Unavailable')).toMatchObject({
      kind: 'undetermined',
      detail: expect.stringContaining('HTTP 503'),
    });
    expect(
      githubReleaseLookupStatus('pkg@1.2.3', 1, '', 'Get "https://api.github.com/repos": read tcp: connection reset'),
    ).toMatchObject({ kind: 'undetermined' });
  });

  it('refuses a GitHub lookup the forge answered with a verdict it cannot read', () => {
    expect(() => githubReleaseLookupStatus('pkg@1.2.3', 1, '', 'HTTP 401: Bad credentials')).toThrow(
      'Unable to inspect GitHub Release pkg@1.2.3.\nHTTP 401: Bad credentials',
    );
  });

  it('creates a missing stable GitHub Release from the generated notes file', async () => {
    const shell = new RecordingGithubReleaseShell(false);

    await createOrUpdateGithubRelease(stable, 'stable notes', shell);

    expect(shell.existsQueries).toEqual(['pkg@1.2.3']);
    expect(shell.notes).toEqual(['stable notes']);
    expect(shell.logs).toEqual(['@scope/pkg@1.2.3: creating GitHub Release for pkg@1.2.3.']);
    const command = onlyCommand(shell.commands);
    expect(command.slice(0, 6)).toEqual(['release', 'create', 'pkg@1.2.3', '--title', 'pkg@1.2.3', '--notes-file']);
    expect(command).toContain('--verify-tag');
    expect(command).toContain('--latest=true');
    expect(command).not.toContain('--prerelease');
  });

  it('edits an existing prerelease and prevents it from becoming latest', async () => {
    const shell = new RecordingGithubReleaseShell(true);

    await createOrUpdateGithubRelease(prerelease, 'prerelease notes', shell);

    expect(shell.existsQueries).toEqual(['pkg@2.0.0-beta.1']);
    expect(shell.notes).toEqual(['prerelease notes']);
    expect(shell.logs).toEqual(['@scope/pkg@2.0.0-beta.1: updating GitHub Release for pkg@2.0.0-beta.1.']);
    const command = onlyCommand(shell.commands);
    expect(command.slice(0, 6)).toEqual([
      'release',
      'edit',
      'pkg@2.0.0-beta.1',
      '--title',
      'pkg@2.0.0-beta.1',
      '--notes-file',
    ]);
    expect(command).toContain('--verify-tag');
    expect(command).toContain('--latest=false');
    expect(command).toContain('--prerelease');
  });
});

class RecordingGithubReleaseShell implements GithubReleaseWriteShell {
  readonly existsQueries: string[] = [];
  readonly commands: string[][] = [];
  readonly notes: string[] = [];
  readonly logs: string[] = [];

  constructor(private readonly releaseExists: boolean) {}

  async githubReleaseExists(tag: string): Promise<boolean> {
    this.existsQueries.push(tag);
    return this.releaseExists;
  }

  async runGhRelease(args: string[]): Promise<void> {
    this.commands.push(args);
    const notesFileIndex = args.indexOf('--notes-file') + 1;
    const notesFile = args[notesFileIndex];
    if (!notesFile) {
      throw new Error(`Missing --notes-file in gh release command: ${args.join(' ')}`);
    }
    this.notes.push(await readFile(notesFile, 'utf8'));
  }

  log(message: string): void {
    this.logs.push(message);
  }
}

function onlyCommand(commands: string[][]): string[] {
  expect(commands).toHaveLength(1);
  const command = commands[0];
  if (!command) {
    throw new Error('Expected one gh command.');
  }
  return command;
}
