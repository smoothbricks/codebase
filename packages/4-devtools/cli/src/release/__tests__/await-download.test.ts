import { describe, expect, it } from 'bun:test';
import { npmDownloadState } from '../await-download.js';

const pkg = { name: '@scope/ui', version: '1.2.3' };
const PACKUMENT = '/@scope%2fui';
const TARBALL = '/@scope/ui/-/ui-1.2.3.tgz';

/** A loopback registry answering what `respond` says, which records each request it got. */
async function withRegistry(
  respond: (path: string, origin: string) => Response,
  fn: (registry: string, requests: string[]) => Promise<void>,
): Promise<void> {
  const requests: string[] = [];
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    fetch(request) {
      const url = new URL(request.url);
      requests.push(`${request.method} ${url.pathname}`);
      return respond(url.pathname, url.origin);
    },
  });
  try {
    await fn(server.url.href, requests);
  } finally {
    await server.stop(true);
  }
}

function packument(origin: string, version: string): Response {
  return Response.json({
    name: pkg.name,
    'dist-tags': { latest: version },
    versions: { [version]: { name: pkg.name, version, dist: { tarball: `${origin}${TARBALL}` } } },
  });
}

describe('npm download state', () => {
  it('is available once npm lists the version and serves its file', async () => {
    await withRegistry(
      (path, origin) => (path === TARBALL ? new Response('tarball') : packument(origin, pkg.version)),
      async (registry, requests) => {
        expect(await npmDownloadState(pkg, registry)).toEqual({ kind: 'available' });
        expect(requests).toEqual([`GET ${PACKUMENT}`, `HEAD ${TARBALL}`]);
      },
    );
  });

  it('is unavailable while the version is listed and its file is not there', async () => {
    await withRegistry(
      (path, origin) => (path === TARBALL ? new Response(null, { status: 404 }) : packument(origin, pkg.version)),
      async (registry) => {
        expect(await npmDownloadState(pkg, registry)).toEqual({
          kind: 'unavailable',
          detail: 'npm lists the version, but answers 404 for its file',
        });
      },
    );
  });

  it('is unavailable while npm lists only an older version', async () => {
    await withRegistry(
      (_path, origin) => packument(origin, '1.2.2'),
      async (registry, requests) => {
        expect(await npmDownloadState(pkg, registry)).toEqual({
          kind: 'unavailable',
          detail: 'npm does not list the version',
        });
        expect(requests).toEqual([`GET ${PACKUMENT}`]);
      },
    );
  });

  it('is unavailable, not a failed release, while the registry answers an error or nothing', async () => {
    await withRegistry(
      () => new Response('down', { status: 503 }),
      async (registry) => {
        expect(await npmDownloadState(pkg, registry)).toEqual({
          kind: 'unavailable',
          detail: 'npm answers 503 for the package',
        });
      },
    );
    let stopped = '';
    await withRegistry(
      () => new Response(),
      async (registry) => {
        stopped = registry;
      },
    );
    expect(await npmDownloadState(pkg, stopped)).toMatchObject({ kind: 'unavailable' });
  });
});
