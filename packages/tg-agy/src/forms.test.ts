import { describe, expect, test } from 'bun:test';
import { compileForm } from './forms.js';

describe('ACP form mapping', () => {
  test('maps a flat form to one core draft and keeps primitive types', () => {
    const result = compileForm({
      properties: {
        project: { type: 'string', minLength: 2 },
        count: { type: 'integer', minimum: 1, maximum: 4 },
        enabled: { type: 'boolean' },
      },
      required: ['project', 'count', 'enabled'],
    });
    if (!result.ok) throw new Error(result.reason);
    expect(result.value.form?.review).toBe(true);
    expect(result.value.form?.fields.map((field) => field.type)).toEqual(['string', 'integer', 'boolean']);
    expect(result.value.decode({ f0: 'xy', f1: 1.5, f2: false }).ok).toBe(false);
    expect(result.value.decode({ f0: 'xy', f1: 3, f2: false })).toEqual({
      ok: true,
      value: { project: 'xy', count: 3, enabled: false },
    });
  });
  test('maps opaque native enum values and supports core multiselect buttons', () => {
    const result = compileForm({
      properties: {
        choice: {
          type: 'string',
          oneOf: [
            { const: 'alpha with spaces', title: 'Alpha' },
            { const: 'beta/2', title: 'Beta' },
          ],
        },
        targets: {
          type: 'array',
          minItems: 1,
          maxItems: 2,
          items: { type: 'string', enum: ['linux', 'darwin'] },
        },
      },
      required: ['choice', 'targets'],
    });
    if (!result.ok) throw new Error(result.reason);
    expect(result.value.form?.fields[1].type).toBe('multiselect');
    expect(result.value.form?.fields[0].options?.[0]).toEqual({ id: 'v0', label: 'Alpha' });
    expect(result.value.decode({ f0: 'v0', f1: ['v0', 'v1'] })).toEqual({
      ok: true,
      value: { choice: 'alpha with spaces', targets: ['linux', 'darwin'] },
    });
    expect(result.value.decode({ f0: 'invented', f1: ['v0'] }).ok).toBe(false);
    expect(result.value.decode({ f0: 'v0', f1: ['v0', 'v0'] }).ok).toBe(false);
  });
  test('rejects unsupported forms, validates native formats and uses bounded regex semantics', () => {
    expect(compileForm({ properties: { nested: { type: 'object' } } }).ok).toBe(false);
    expect(
      compileForm({
        properties: Object.fromEntries(Array.from({ length: 33 }, (_, n) => [String(n), { type: 'string' }])),
      }).ok
    ).toBe(false);
    const result = compileForm({
      properties: { mail: { type: 'string', format: 'email' }, text: { type: 'string', pattern: '^(a+)+$' } },
    });
    if (!result.ok) throw new Error(result.reason);
    expect(result.value.decode({ f0: 'wrong' }).ok).toBe(false);
    expect(result.value.decode({ f1: 'a'.repeat(4095) + '!' }).ok).toBe(false);
    expect(result.value.decode({})).toEqual({ ok: true, value: {} });
    expect(compileForm({ properties: { text: { type: 'string', pattern: '(a)\\1' } } }).ok).toBe(false);
  });
  test('does not accept unexpected fields or silently insert native defaults', () => {
    const result = compileForm({
      properties: { optional: { type: 'string', default: 'never-auto-accept' } },
    });
    if (!result.ok) throw new Error(result.reason);
    expect(result.value.decode({})).toEqual({ ok: true, value: {} });
    expect(result.value.decode({ extra: 'x' }).ok).toBe(false);
  });
});
