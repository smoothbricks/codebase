import { cp, mkdtemp, mkdir, writeFile, rm, realpath } from 'node:fs/promises';
import { tmpdir, homedir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { CAPABILITIES, PROTOCOL, PROVIDER_ID, decodeManifest } from './protocol.js';
import { capture, executable } from './system.js';
import { discover } from './discovery.js';
import { ProviderError } from './errors.js';

export async function install(options: { tgCtl?: string; agy?: string } = {}): Promise<string> {
  const found = await discover(options);
  if (!found.ready) throw new ProviderError('discovery_unavailable', found.reason);
  const node = await executable(process.execPath);
  const cli = await realpath(fileURLToPath(new URL('./cli.js', import.meta.url)));
  const descriptor = decodeManifest({
    protocol: PROTOCOL,
    provider_id: PROVIDER_ID,
    display_name: 'Antigravity',
    command: [node, cli, 'run', '--agy', found.agy, '--tg-ctl', found.tgCtl],
    capabilities: CAPABILITIES,
  });
  const state = join(homedir(), '.agents', 'tg-agy');
  await mkdir(state, { recursive: true, mode: 0o700 });
  const manifestPath = join(state, 'tg-extension.json');
  await writeFile(manifestPath, JSON.stringify(descriptor, null, 2) + '\n', { mode: 0o600 });
  const stage = await mkdtemp(join(tmpdir(), 'tg-agy-install-'));
  try {
    const plugin = join(stage, 'plugin');
    await cp(fileURLToPath(new URL('../plugin/', import.meta.url)), plugin, { recursive: true });
    await writeFile(
      join(plugin, 'provider.json'),
      JSON.stringify({ command: [node, cli], tgCtl: found.tgCtl, agy: found.agy }) + '\n',
      { mode: 0o600 }
    );
    await capture(found.agy, ['plugin', 'validate', '--strict', plugin], { timeoutMs: 15000 });
    await capture(found.agy, ['plugin', 'install', plugin], { timeoutMs: 30000 });
    await capture(found.tgCtl, ['extensions', 'install', manifestPath], { timeoutMs: 15000 });
  } finally {
    await rm(stage, { recursive: true, force: true });
  }
  return 'Installed the tg-cli descriptor and the Antigravity discovery plugin. Start a new agy conversation or run tg-agy run --connect.';
}
