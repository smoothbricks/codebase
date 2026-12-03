import { realpath } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { CAPABILITIES, PROTOCOL, PROVIDER_ID, decodeManifest } from './protocol.js';
import { executable } from './system.js';

/** The installer and live discovery must name the same executable and fixed argv. */
export async function providerDescriptor(location: { tgCtl: string; agy: string }) {
  const node = await executable(process.execPath);
  const cli = await realpath(fileURLToPath(new URL('./cli.js', import.meta.url)));
  const manifest = decodeManifest({
    protocol: PROTOCOL,
    provider_id: PROVIDER_ID,
    display_name: 'Antigravity',
    command: [node, cli, 'run', '--agy', location.agy, '--tg-ctl', location.tgCtl],
    capabilities: CAPABILITIES,
  });
  return { node, cli, manifest };
}
