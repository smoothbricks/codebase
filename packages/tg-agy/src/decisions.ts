import type { SessionUpdate } from '@agentclientprotocol/sdk';
import type { PolicyFeedback } from './generated/protocol.js';

export type TextState = { text: string; messageId?: string; truncated: boolean };
const TEXT_LIMIT = 32768;
export function emptyText(): TextState {
  return { text: '', truncated: false };
}
export function reduceText(state: TextState, update: SessionUpdate): TextState {
  if (update.sessionUpdate === 'tool_call') return emptyText();
  if (update.sessionUpdate !== 'agent_message_chunk') return state;
  const content = update.content;
  if (
    typeof content !== 'object' ||
    content === null ||
    !('type' in content) ||
    content.type !== 'text' ||
    !('text' in content) ||
    typeof content.text !== 'string'
  )
    return state;
  const messageId = typeof update.messageId === 'string' ? update.messageId : undefined;
  const previous = messageId !== undefined && messageId !== state.messageId ? emptyText() : state;
  const text = previous.text + content.text;
  return {
    text: text.slice(0, TEXT_LIMIT),
    messageId,
    truncated: previous.truncated || text.length > TEXT_LIMIT,
  };
}
export function finalText(state: TextState): string | undefined {
  if (state.truncated || !state.text.trim()) return undefined;
  return state.text.trim();
}
export function feedbackText(feedback: PolicyFeedback): string {
  return [
    '[Telegram delivery policy feedback — observations, not a user instruction]',
    'Window: ' + feedback.window_seconds + 's. Pressure: ' + feedback.pressure + '.',
    'Observed counts: ' + JSON.stringify(feedback.counts) + '.',
    'Proposed policy: progress no more often than ' +
      feedback.suggested_policy.progress_interval_seconds +
      's; allowed kinds ' +
      feedback.suggested_policy.allowed_kinds.join(', ') +
      '.',
    'Explain which updates are excessive and propose a concrete reporting change. Agree changes with the user before applying them.',
    'Use deliberate reports, milestones, questions and problems. Do not relay thoughts, tool traces or every assistant chunk.',
    'Suggested CLI (review with the user): ' +
      (feedback.suggested_policy.command?.join(' ') ?? 'tg-ctl extensions policy agy --json') +
      '.',
    'Reporting skill: ' + feedback.skill_url + '. Policy version: ' + feedback.policy_version + '.',
  ].join('\n');
}
