import { Ajv2020 } from 'ajv/dist/2020.js';
import { PROTOCOL, CAPABILITIES } from './protocol.js';
import { capture, executable, parseJson, shellWord } from './system.js';

const checkCapabilities = new Ajv2020().compile<{
  protocol: string;
  capabilities: string[];
  policy_version: string;
}>({
  type: 'object',
  required: ['protocol', 'capabilities', 'policy_version'],
  properties: {
    protocol: { const: PROTOCOL },
    capabilities: { type: 'array', items: { type: 'string' } },
    policy_version: { type: 'string' },
  },
  additionalProperties: true,
});
export type Discovery =
  { ready: true; tgCtl: string; agy: string; policyVersion: string } | { ready: false; reason: string };
export async function discover(
  options: { tgCtl?: string; agy?: string; env?: NodeJS.ProcessEnv } = {}
): Promise<Discovery> {
  try {
    const env = options.env ?? process.env;
    const [tgCtl, agy] = await Promise.all([
      executable(options.tgCtl ?? 'tg-ctl', env),
      executable(options.agy ?? 'agy', env),
    ]);
    const result = parseJson(
      await capture(tgCtl, ['extensions', 'capabilities', '--json'], { env, timeoutMs: 4000 })
    );
    if (
      !checkCapabilities(result) ||
      !CAPABILITIES.every((capability) => result.capabilities.includes(capability))
    ) {
      return {
        ready: false,
        reason: 'tg-cli does not provide the required tg-extension/v1 capabilities. Update tg-cli.',
      };
    }
    return { ready: true, tgCtl, agy, policyVersion: result.policy_version };
  } catch {
    return { ready: false, reason: 'Install tg-cli and Antigravity CLI, then run tg-agy install.' };
  }
}
export function connectionOffer(command: readonly string[]): string {
  return [
    'Telegram integration is available through tg-agy.',
    'Offer the user a new Telegram-controlled Antigravity session with:',
    command.map(shellWord).join(' '),
    'Run that command only when the user chooses to connect.',
    'The current interactive conversation remains local; do not attach a second ACP writer to its history.',
  ].join('\n');
}
