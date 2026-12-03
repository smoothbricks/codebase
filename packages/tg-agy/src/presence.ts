import { createHash } from 'node:crypto';
import { basename } from 'node:path';
import { Ajv2020 } from 'ajv/dist/2020.js';
import { CoreBridge } from './bridge.js';
import { PROTOCOL, PROVIDER_ID, type PresenceAnnounce } from './protocol.js';
import { ProviderError } from './errors.js';

export type NativePresence = {
  hookEventName: 'SessionStart' | 'PreInvocation';
  cwd: string;
  conversationId: string;
};
const validate = new Ajv2020().compile<NativePresence>({
  type: 'object',
  properties: {
    hookEventName: { enum: ['SessionStart', 'PreInvocation'] },
    cwd: { type: 'string', minLength: 1, maxLength: 4096 },
    conversationId: { type: 'string', minLength: 1, maxLength: 200 },
  },
  required: ['hookEventName', 'cwd', 'conversationId'],
  additionalProperties: true,
});
export function readPresence(input: string): NativePresence | undefined {
  try {
    const value: unknown = JSON.parse(input);
    return validate(value) ? value : undefined;
  } catch {
    return undefined;
  }
}
export function presenceObservation(native: NativePresence, command: readonly string[]): PresenceAnnounce {
  // This is the native conversation identity, not a claim about process lifetime.
  const identity = createHash('sha256').update(native.conversationId).digest('hex');
  return {
    native_session_id: 'agy:' + identity,
    generation: 'conversation:' + identity,
    cwd: native.cwd,
    title: ('Antigravity · ' + basename(native.cwd)).slice(0, 200),
    ttl_seconds: 300,
    start_command: [...command, '--connect', '--cwd', native.cwd],
  };
}
export async function announcePresence(bridge: CoreBridge, observation: PresenceAnnounce): Promise<void> {
  try {
    const initialized = await bridge.initialize({
      protocol: PROTOCOL,
      provider_id: PROVIDER_ID,
      instance_id: 'presence:' + observation.native_session_id,
      capabilities: ['presence'],
    });
    if (
      initialized.protocol !== PROTOCOL ||
      initialized.provider_id !== PROVIDER_ID ||
      !initialized.capabilities.includes('presence')
    )
      throw new ProviderError('protocol_mismatch', 'tg-cli did not negotiate native presence');
    await bridge.announce(observation);
  } finally {
    await bridge.close();
  }
}
