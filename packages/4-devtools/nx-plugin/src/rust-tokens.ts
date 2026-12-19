/** Tokens shared by Rust input inference and statement comparison. */
export interface RustToken {
  readonly text: string;
  readonly literal: boolean;
  readonly local: boolean;
  readonly kind: 'ident' | 'literal' | 'punct' | 'lifetime';
  readonly offset: number;
}

const RUST_NUMBER =
  /(?:0[xob][0-9A-Fa-f_]+|[0-9][0-9_]*(?:\.[0-9][0-9_]*)?(?:[eE][+-]?[0-9_]+)?)(?:[iuf](?:8|16|32|64|128|size))?/uy;
const RUST_RAW_STRING = /b?r(#*)"/uy;
const RUST_CHAR = /b?'(?:\\(?:u\{[0-9A-Fa-f]+\}|x[0-9A-Fa-f]{2}|.)|[^\\'\n])'/uy;
const UNICODE_WS = /\s/u;

const WS_BIT = 1;
const IDENT_START_BIT = 2;
const IDENT_CONT_BIT = 4;
const DIGIT_BIT = 8;

const CHAR_CLASS = new Uint8Array(128);
for (const c of [9, 10, 11, 12, 13, 32]) CHAR_CLASS[c] = WS_BIT;
CHAR_CLASS[95] = IDENT_START_BIT | IDENT_CONT_BIT; // '_'
for (let c = 65; c <= 90; c += 1) CHAR_CLASS[c] = IDENT_START_BIT | IDENT_CONT_BIT; // A-Z
for (let c = 97; c <= 122; c += 1) CHAR_CLASS[c] = IDENT_START_BIT | IDENT_CONT_BIT; // a-z
for (let c = 48; c <= 57; c += 1) CHAR_CLASS[c] = IDENT_CONT_BIT | DIGIT_BIT; // 0-9

/** Longest multi-character Rust punctuation token starting at `index`, or 1 for single-char punctuation. */
function punctLength(text: string, index: number, code: number): number {
  const next = text.charCodeAt(index + 1);
  if (code === 46 && next === 46) return text.charCodeAt(index + 2) === 61 ? 3 : 2; // ..= or ..
  if (
    (code === 58 && next === 58) || // ::
    (code === 45 && next === 62) || // ->
    (code === 61 && (next === 62 || next === 61)) || // => or ==
    (code === 33 && next === 61) || // !=
    (code === 60 && next === 61) || // <=
    (code === 62 && next === 61) || // >=
    (code === 38 && next === 38) || // &&
    (code === 124 && next === 124) // ||
  ) {
    return 2;
  }
  return 1;
}

/** A Rust lexer that keeps exactly what statement comparison needs: idents, literals, lifetimes, punctuation. */
export function rustTokens(text: string): RustToken[] {
  const tokens: RustToken[] = [];
  const len = text.length;
  let index = 0;
  const at = (pattern: RegExp): string | undefined => {
    pattern.lastIndex = index;
    return pattern.exec(text)?.[0];
  };
  const push = (kind: RustToken['kind'], start: number): void => {
    tokens.push({ text: text.slice(start, index), literal: kind === 'literal', local: false, kind, offset: start });
  };

  while (index < len) {
    const code = text.charCodeAt(index);
    const rawCls = CHAR_CLASS[code];
    if (rawCls === undefined) {
      if (UNICODE_WS.test(text[index] ?? '')) {
        index += 1;
        continue;
      }
    } else if ((rawCls & WS_BIT) !== 0) {
      index += 1;
      continue;
    }
    const cls = rawCls ?? 0;

    const start = index;
    if (code === 47) {
      const next = text.charCodeAt(index + 1);
      if (next === 47) {
        const end = text.indexOf('\n', index + 2);
        index = end === -1 ? len : end;
        continue;
      }
      if (next === 42) {
        let depth = 0;
        do {
          if (text.charCodeAt(index) === 47 && text.charCodeAt(index + 1) === 42) {
            depth += 1;
            index += 2;
          } else if (text.charCodeAt(index) === 42 && text.charCodeAt(index + 1) === 47) {
            depth -= 1;
            index += 2;
          } else {
            index += 1;
          }
        } while (depth > 0 && index < len);
        continue;
      }
    }

    // Raw string: r"...", r#"..."#, br"...", br#"..."#
    if (code === 114 || (code === 98 && text.charCodeAt(index + 1) === 114)) {
      const raw = at(RUST_RAW_STRING);
      if (raw !== undefined) {
        const close = `"${raw.slice(raw.indexOf('r') + 1, -1)}`;
        const end = text.indexOf(close, index + raw.length);
        index = end === -1 ? len : end + close.length;
        push('literal', start);
        continue;
      }
    }

    // String or byte string literal: "..." or b"..."
    if (code === 34 || (code === 98 && text.charCodeAt(index + 1) === 34)) {
      index += code === 98 ? 2 : 1;
      while (index < len && text.charCodeAt(index) !== 34) {
        index += text.charCodeAt(index) === 92 ? 2 : 1;
      }
      index += 1;
      push('literal', start);
      continue;
    }

    // Char / byte-char literal or lifetime
    if (code === 39 || (code === 98 && text.charCodeAt(index + 1) === 39)) {
      const charLit = at(RUST_CHAR);
      if (charLit !== undefined) {
        index += charLit.length;
        push('literal', start);
        continue;
      }
      if (code === 39) {
        index += 1;
        if (index < len && ((CHAR_CLASS[text.charCodeAt(index)] ?? 0) & IDENT_START_BIT) !== 0) {
          index += 1;
          while (index < len && ((CHAR_CLASS[text.charCodeAt(index)] ?? 0) & IDENT_CONT_BIT) !== 0) index += 1;
        }
        push('lifetime', start);
        continue;
      }
    }

    // Identifier or boolean literal
    if ((cls & IDENT_START_BIT) !== 0) {
      index += 1;
      while (index < len && ((CHAR_CLASS[text.charCodeAt(index)] ?? 0) & IDENT_CONT_BIT) !== 0) index += 1;
      const ident = text.slice(start, index);
      const isBool = ident === 'true' || ident === 'false';
      tokens.push({
        text: ident,
        literal: isBool,
        local: false,
        kind: isBool ? 'literal' : 'ident',
        offset: start,
      });
      continue;
    }

    // Numeric literal or tuple index after '.'
    if ((cls & DIGIT_BIT) !== 0) {
      if (tokens.at(-1)?.text === '.') {
        // A tuple index (`pair.0.1`) names a field; lexed as a number it would read `0.1` as one float literal.
        while (index < len && ((CHAR_CLASS[text.charCodeAt(index)] ?? 0) & DIGIT_BIT) !== 0) index += 1;
        push('ident', start);
        continue;
      }
      const num = at(RUST_NUMBER);
      if (num !== undefined && num !== '') {
        index += num.length;
        push('literal', start);
        continue;
      }
    }

    // Punctuation
    index += punctLength(text, index, code);
    push('punct', start);
  }
  return tokens;
}
