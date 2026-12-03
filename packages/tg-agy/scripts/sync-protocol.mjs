#!/usr/bin/env node
import { createHash } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { compile } from 'json-schema-to-typescript';

const root = new URL('../', import.meta.url);
const source = process.argv[2];
if (source) {
  const bytes = await readFile(source);
  const parsed = JSON.parse(bytes.toString());
  if (parsed.$defs?.Manifest?.properties?.protocol?.const !== 'tg-extension/v1') {
    throw new Error('The source is not the canonical tg-extension/v1 schema');
  }
  await writeFile(new URL('schemas/extension-protocol.json', root), bytes);
  await writeFile(
    new URL('schemas/extension-protocol.sha256', root),
    createHash('sha256').update(bytes).digest('hex') + '\n'
  );
}
const bytes = await readFile(new URL('schemas/extension-protocol.json', root));
const expected = (await readFile(new URL('schemas/extension-protocol.sha256', root), 'utf8')).trim();
if (createHash('sha256').update(bytes).digest('hex') !== expected)
  throw new Error('Schema pin does not match its bytes');
const schema = JSON.parse(bytes.toString());
const definitions = structuredClone(schema.$defs);
for (const [name, definition] of Object.entries(definitions)) {
  definition.title = /^[A-Z]/.test(name)
    ? name
    : 'Wire' +
      name
        .split('.')
        .map((part) => part[0].toUpperCase() + part.slice(1))
        .join('');
}
definitions.ExtensionMessage = { title: 'ExtensionMessage', oneOf: structuredClone(schema.oneOf) };
// Explicit references also generate definitions such as Manifest which are not JSON-RPC messages.
const properties = Object.fromEntries(
  Object.keys(definitions)
    .filter((name) => /^[A-Z]/.test(name))
    .map((name) => [name, { $ref: '#/$defs/' + name }])
);
const generated = await compile(
  {
    $id: schema.$id,
    title: 'ProtocolTypes',
    type: 'object',
    properties,
    additionalProperties: false,
    $defs: definitions,
  },
  'ProtocolTypes',
  {
    bannerComment:
      '/* Generated from the pinned tg-cli schema. Run scripts/sync-protocol.mjs; do not edit. */',
    unreachableDefinitions: true,
    ignoreMinAndMaxItems: true,
    unknownAny: true,
    additionalProperties: false,
  }
);
await mkdir(new URL('src/generated/', root), { recursive: true });
await writeFile(new URL('src/generated/protocol.ts', root), generated);
await writeFile(
  new URL('src/generated/schema.ts', root),
  '/* Generated from the pinned tg-cli schema. Do not edit. */\nexport const schema = ' +
    JSON.stringify(schema, null, 2) +
    ';\n'
);
console.log('Generated tg-extension/v1 bindings at ' + fileURLToPath(root));
