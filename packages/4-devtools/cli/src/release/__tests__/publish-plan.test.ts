import { describe, expect, it } from 'bun:test';
import type { ReleasePackageInfo } from '../core.js';
import { planPublishActions } from '../publish-plan.js';

const stable: ReleasePackageInfo = {
  name: '@scope/stable',
  projectName: 'stable',
  path: 'packages/stable',
  version: '1.0.0',
};
const prerelease: ReleasePackageInfo = {
  name: '@scope/prerelease',
  projectName: 'prerelease',
  path: 'packages/prerelease',
  version: '2.0.0-beta.1',
};

describe('publish plan', () => {
  it('returns empty actions when durable release state is complete', () => {
    expect(
      planPublishActions({
        releasePackages: [stable, prerelease],
        npmMissingPackages: [],
        githubMissingPackages: [],
        needs: new Map(),
      }),
    ).toEqual({ buildProjects: [], publishPackages: [], githubReleasePackages: [] });
  });

  it('builds and publishes exactly npm-missing packages', () => {
    const plan = planPublishActions({
      releasePackages: [stable, prerelease],
      npmMissingPackages: [stable],
      githubMissingPackages: [],
      needs: new Map(),
    });

    expect(plan.buildProjects).toEqual(['stable']);
    expect(plan.publishPackages).toEqual([{ pkg: stable, distTag: 'latest', awaits: [] }]);
    expect(plan.githubReleasePackages).toEqual([]);
  });

  it('does not build for GitHub-only repair actions', () => {
    const plan = planPublishActions({
      releasePackages: [stable, prerelease],
      npmMissingPackages: [],
      githubMissingPackages: [prerelease],
      needs: new Map(),
    });

    expect(plan.buildProjects).toEqual([]);
    expect(plan.publishPackages).toEqual([]);
    expect(plan.githubReleasePackages).toEqual([prerelease]);
  });

  it('uses latest for stable packages and next for prerelease packages', () => {
    const plan = planPublishActions({
      releasePackages: [stable, prerelease],
      npmMissingPackages: [stable, prerelease],
      githubMissingPackages: [],
      needs: new Map(),
    });

    expect(plan.buildProjects).toEqual(['stable', 'prerelease']);
    expect(plan.publishPackages).toEqual([
      { pkg: stable, distTag: 'latest', awaits: [] },
      { pkg: prerelease, distTag: 'next', awaits: [] },
    ]);
    expect(plan.githubReleasePackages).toEqual([]);
  });
});

describe('publish order', () => {
  const cli = releasePackage('cli');
  const content = releasePackage('content');
  const spa = releasePackage('spa');
  const ui = releasePackage('ui');
  const release = [cli, content, spa, ui];

  function order(needs: Record<string, string[]>, npmMissing = release) {
    return planPublishActions({
      releasePackages: release,
      npmMissingPackages: npmMissing,
      githubMissingPackages: release,
      needs: new Map(Object.entries(needs)),
    });
  }

  it.each([
    ['keeps the release order without needs', {}, ['cli', 'content', 'spa', 'ui']],
    [
      'publishes what a package needs before it, through every level',
      { cli: ['content', 'spa'], spa: ['ui'] },
      ['content', 'ui', 'spa', 'cli'],
    ],
    ['ignores needs outside the release', { cli: ['left-pad'] }, ['cli', 'content', 'spa', 'ui']],
    [
      'keeps the release order inside a circle, and publishes the circle before what needs it',
      { cli: ['spa'], spa: ['ui'], ui: ['spa'] },
      ['content', 'spa', 'ui', 'cli'],
    ],
    ['publishes a package that names itself', { cli: ['cli'] }, ['cli', 'content', 'spa', 'ui']],
  ] satisfies Array<[string, Record<string, string[]>, string[]]>)('%s', (_case, needs, expected) => {
    const plan = order(needs);

    expect(plan.publishPackages.map((action) => action.pkg.name)).toEqual(expected);
    expect(plan.githubReleasePackages).toEqual(release);
  });

  it('awaits every direct and indirect need, whether this run or an earlier one published it', () => {
    const plan = order({ cli: ['spa'], spa: ['ui', 'content'] }, [cli, spa, ui]);

    expect(plan.publishPackages.map(({ pkg, awaits }) => [pkg.name, awaits.map((need) => need.name)])).toEqual([
      ['ui', []],
      ['spa', ['content', 'ui']],
      ['cli', ['content', 'spa', 'ui']],
    ]);
  });

  it('never awaits a circle member that is published later', () => {
    const plan = order({ spa: ['ui'], ui: ['spa'] }, [spa, ui]);

    expect(plan.publishPackages.map(({ pkg, awaits }) => [pkg.name, awaits.map((need) => need.name)])).toEqual([
      ['spa', []],
      ['ui', ['spa']],
    ]);
  });
});

function releasePackage(name: string): ReleasePackageInfo {
  return { name, projectName: name, path: `packages/${name}`, version: '1.0.0' };
}
