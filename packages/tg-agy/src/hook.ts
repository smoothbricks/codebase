import { CoreBridge } from './bridge.js';
import { discover, connectionOffer } from './discovery.js';
import { feedbackHook } from './feedback.js';
import { providerDescriptor } from './provider.js';
import { announcePresence, presenceObservation, readPresence } from './presence.js';

export async function nativeHook(
  input: string,
  location: { tgCtl?: string; agy?: string } = {},
  env: NodeJS.ProcessEnv = process.env
): Promise<object> {
  if (env.TG_AGY_OWNED === '1') return feedbackHook(input, env);
  const request = readPresence(input);
  if (!request) return {};
  const found = await discover({ ...location, env });
  if (!found.ready) return {};
  const { manifest } = await providerDescriptor(found);
  const observation = presenceObservation(request, manifest.command);
  // Two bounded RPCs fit inside the native hook's 8-second outer deadline.
  await announcePresence(CoreBridge.spawn(found.tgCtl, env, 1500), observation);
  if (request.hookEventName !== 'SessionStart') return {};
  return { injectSteps: [{ systemMessage: { systemMessage: connectionOffer(observation.start_command) } }] };
}
