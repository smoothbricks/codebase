// Pure static-tier RFC-8259 Int32 JSON cursor primitives (`@checkfree`, zero dynamic tier).
import type { Acyclic, CheckFree, Int32 } from '@smoothbricks/aspects';

export interface JsonCursor extends Acyclic {
  readonly text: string;
  readonly len: number;
  at: number;
}

/** @checkfree */
export function skipSpace(c: JsonCursor): CheckFree<void> {
  let at: Int32 = c.at | 0;
  const len: Int32 = c.len | 0;
  const text = c.text;
  while (at < len) {
    const ch: Int32 = text.charCodeAt(at) | 0;
    if (ch !== 0x20 && ch !== 0x09 && ch !== 0x0a && ch !== 0x0d) break;
    at = (at + 1) | 0;
  }
  c.at = at;
}

/** @checkfree */
function hexDigit(ch: Int32): CheckFree<Int32> {
  if (ch >= 0x30 && ch <= 0x39) return (ch - 0x30) | 0;
  if (ch >= 0x61 && ch <= 0x66) return (ch - 0x61 + 10) | 0;
  if (ch >= 0x41 && ch <= 0x46) return (ch - 0x41 + 10) | 0;
  return -1;
}

/** @checkfree */
function readHex4(c: JsonCursor, at: Int32): CheckFree<Int32> {
  if (((at + 4) | 0) > c.len) throw new SyntaxError('invalid JSON unicode escape');
  const d0: Int32 = hexDigit(c.text.charCodeAt(at) | 0);
  const d1: Int32 = hexDigit(c.text.charCodeAt((at + 1) | 0) | 0);
  const d2: Int32 = hexDigit(c.text.charCodeAt((at + 2) | 0) | 0);
  const d3: Int32 = hexDigit(c.text.charCodeAt((at + 3) | 0) | 0);
  if ((d0 | d1 | d2 | d3) < 0) throw new SyntaxError('invalid JSON unicode escape');
  return (d0 << 12) | (d1 << 8) | (d2 << 4) | d3 | 0;
}

/** @checkfree */
export function readString(c: JsonCursor, invalidMsg: string): CheckFree<string> {
  skipSpace(c);
  const text = c.text;
  const len: Int32 = c.len | 0;
  const start: Int32 = c.at | 0;
  if (start >= len || (text.charCodeAt(start) | 0) !== 0x22) {
    throw new Error(invalidMsg);
  }
  let at: Int32 = (start + 1) | 0;
  let hasEsc = false;
  while (at < len) {
    const ch: Int32 = text.charCodeAt(at) | 0;
    if (ch === 0x22) {
      c.at = (at + 1) | 0;
      if (!hasEsc) return text.slice((start + 1) | 0, at);
      break;
    }
    if (ch < 0x20) throw new SyntaxError('control character in JSON string');
    if (ch === 0x5c) {
      hasEsc = true;
      at = (at + 2) | 0;
    } else {
      at = (at + 1) | 0;
    }
  }
  if (c.at <= start) throw new SyntaxError('unterminated JSON string');
  const endQuote: Int32 = ((c.at | 0) - 1) | 0;
  let out = '';
  let segStart: Int32 = (start + 1) | 0;
  let p: Int32 = segStart;
  while (p < endQuote) {
    if ((text.charCodeAt(p) | 0) === 0x5c) {
      if (p > segStart) out += text.slice(segStart, p);
      const esc: Int32 = text.charCodeAt((p + 1) | 0) | 0;
      if (esc === 0x22 || esc === 0x5c || esc === 0x2f) {
        out += String.fromCharCode(esc);
        p = (p + 2) | 0;
      } else if (esc === 0x62) {
        out += '\b';
        p = (p + 2) | 0;
      } else if (esc === 0x66) {
        out += '\f';
        p = (p + 2) | 0;
      } else if (esc === 0x6e) {
        out += '\n';
        p = (p + 2) | 0;
      } else if (esc === 0x72) {
        out += '\r';
        p = (p + 2) | 0;
      } else if (esc === 0x74) {
        out += '\t';
        p = (p + 2) | 0;
      } else if (esc === 0x75) {
        out += String.fromCharCode(readHex4(c, (p + 2) | 0));
        p = (p + 6) | 0;
      } else {
        throw new SyntaxError('invalid JSON escape');
      }
      segStart = p;
    } else {
      p = (p + 1) | 0;
    }
  }
  if (endQuote > segStart) out += text.slice(segStart, endQuote);
  return out;
}

/** @checkfree */
export function tryConsumeNull(c: JsonCursor): CheckFree<boolean> {
  skipSpace(c);
  if (((c.at + 4) | 0) <= c.len && c.text.startsWith('null', c.at)) {
    c.at = (c.at + 4) | 0;
    return true;
  }
  return false;
}

/** @checkfree */
export function readNullableString(c: JsonCursor, invalidMsg: string): CheckFree<string | null> {
  if (tryConsumeNull(c)) return null;
  return readString(c, invalidMsg);
}

/** @checkfree */
export function expectByte(c: JsonCursor, expected: Int32, invalidMsg?: string): CheckFree<void> {
  skipSpace(c);
  if (c.at >= c.len || (c.text.charCodeAt(c.at) | 0) !== expected) {
    if (invalidMsg !== undefined) throw new Error(invalidMsg);
    throw new SyntaxError('unexpected JSON token');
  }
  c.at = (c.at + 1) | 0;
}

/** @checkfree */
export function readSepByte(c: JsonCursor, closeByte: Int32): CheckFree<Int32> {
  skipSpace(c);
  if (c.at >= c.len) throw new SyntaxError('unexpected end of JSON');
  const ch: Int32 = c.text.charCodeAt(c.at) | 0;
  if (ch === 0x2c || ch === closeByte) {
    c.at = (c.at + 1) | 0;
    return ch;
  }
  throw new SyntaxError('expected comma or closing delimiter');
}

/** @checkfree */
export function skipJsonValue(c: JsonCursor): CheckFree<void> {
  skipSpace(c);
  if (c.at >= c.len) throw new SyntaxError('unexpected end of JSON');
  const ch: Int32 = c.text.charCodeAt(c.at) | 0;
  if (ch === 0x22) {
    readString(c, 'invalid JSON string');
    return;
  }
  if (ch === 0x7b) {
    c.at = (c.at + 1) | 0;
    skipSpace(c);
    if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) === 0x7d) {
      c.at = (c.at + 1) | 0;
      return;
    }
    for (;;) {
      readString(c, 'invalid JSON object key');
      expectByte(c, 0x3a);
      skipJsonValue(c);
      if (readSepByte(c, 0x7d) === 0x7d) return;
    }
  }
  if (ch === 0x5b) {
    c.at = (c.at + 1) | 0;
    skipSpace(c);
    if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) === 0x5d) {
      c.at = (c.at + 1) | 0;
      return;
    }
    for (;;) {
      skipJsonValue(c);
      if (readSepByte(c, 0x5d) === 0x5d) return;
    }
  }
  if (c.text.startsWith('true', c.at) || c.text.startsWith('null', c.at)) {
    c.at = (c.at + 4) | 0;
    return;
  }
  if (c.text.startsWith('false', c.at)) {
    c.at = (c.at + 5) | 0;
    return;
  }
  if (ch === 0x2d || (ch >= 0x30 && ch <= 0x39)) {
    let at: Int32 = (c.at + 1) | 0;
    while (at < c.len) {
      const b: Int32 = c.text.charCodeAt(at) | 0;
      if ((b >= 0x30 && b <= 0x39) || b === 0x2e || b === 0x65 || b === 0x45 || b === 0x2b || b === 0x2d) {
        at = (at + 1) | 0;
      } else {
        break;
      }
    }
    c.at = at;
    return;
  }
  throw new SyntaxError('unexpected token in JSON');
}
