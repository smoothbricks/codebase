import { Ajv2020 } from 'ajv/dist/2020.js';
import { discover, connectionOffer } from './discovery.js';
import { parseJson } from './system.js';

type SessionStart = { hookEventName: 'SessionStart'; cwd: string; conversationId: string };
const validate = new Ajv2020().compile<SessionStart>({
  type: 'object',
  properties: {
    hookEventName: { const: 'SessionStart' },
    cwd: { type: 'string', maxLength: 4096 },
    conversationId: { type: 'string', maxLength: 200 },
  },
  required: ['hookEventName', 'cwd', 'conversationId'],
  additionalProperties: true,
});
export async function sessionStart(input: string, tgCtl?: string, agy?: string): Promise<object> {
  if (process.env.TG_AGY_OWNED === '1') return {};
  const request = parseJson(input);
  if (!validate(request) || !request.cwd) return {};
  const found = await discover({ tgCtl, agy });
  if (!found.ready) return {};
  return { injectSteps: [{ systemMessage: { systemMessage: connectionOffer(request.cwd) } }] };
}
