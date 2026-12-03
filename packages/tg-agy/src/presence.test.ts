import { describe, expect, test } from 'bun:test';
import { readPresence, presenceObservation } from './presence.js';
import { nativeHook } from './hook.js';
import { connectionOffer } from './discovery.js';

describe('native conversation discovery', () => {
  test('maps native conversation identity and exact argv into a renewable read-only observation', () => {
    const native = {
      hookEventName: 'SessionStart' as const,
      conversationId: 'native/conversation with spaces',
      cwd: "/workspace/project 'quoted'",
    };
    const command = ['/usr/bin/node', '/installed/tg-agy/cli.js', 'run', '--agy', '/installed/agy'];
    const first = presenceObservation(native, command);
    const refresh = presenceObservation({ ...native, hookEventName: 'PreInvocation' }, command);
    expect(refresh).toEqual(first);
    expect(first.native_session_id).toMatch(/^agy:[a-f0-9]{64}$/);
    expect(first.start_command).toEqual([...command, '--connect', '--cwd', native.cwd]);
    expect(first.ttl_seconds).toBe(300);
    expect(first).not.toHaveProperty('session_key');
    expect(presenceObservation({ ...native, conversationId: 'other' }, command).generation).not.toBe(
      first.generation
    );
    expect(connectionOffer(first.start_command)).toContain('new Telegram-controlled');
    expect(connectionOffer(first.start_command)).toContain('only when the user chooses');
  });

  test('refreshes only documented start/invocation hooks and ignores malformed input', () => {
    const common = { cwd: '/workspace', conversationId: 'native' };
    for (const hookEventName of ['SessionStart', 'PreInvocation']) {
      expect(
        readPresence(JSON.stringify({ ...common, hookEventName, extraNativeField: true }))
      ).toBeDefined();
    }
    for (const hookEventName of ['PostInvocation', 'Stop', 'SessionEnd']) {
      expect(readPresence(JSON.stringify({ ...common, hookEventName }))).toBeUndefined();
    }
    expect(readPresence('{')).toBeUndefined();
    expect(
      readPresence(JSON.stringify({ ...common, hookEventName: 'SessionStart', conversationId: '' }))
    ).toBeUndefined();
  });

  test('an owned ACP subtree never announces itself as a separate native TUI', async () => {
    expect(
      await nativeHook(
        JSON.stringify({ hookEventName: 'SessionStart', cwd: '/workspace', conversationId: 'owned' }),
        {},
        { TG_AGY_OWNED: '1' }
      )
    ).toEqual({});
  });
});
