// Static inline C11 arithmetic/bitwise runtime helpers and comment sanitization.
import type { CNatBinOp, CNatUnOp, CU32Op } from './types-and-layout.js';

export function cNatHelpers(ops: ReadonlySet<CNatBinOp | CNatUnOp>): string {
  const parts: string[] = [];
  if (ops.has('add')) {
    parts.push('static inline uint64_t bend_nat_add(uint64_t a, uint64_t b) {\n  return a + b;\n}');
  }
  if (ops.has('double')) {
    parts.push('static inline uint64_t bend_nat_double(uint64_t a) {\n  return a + a;\n}');
  }
  if (ops.has('tri')) {
    parts.push(
      'static inline uint64_t bend_nat_tri(uint64_t a) {\n  return a <= UINT64_C(1) ? UINT64_C(0) : ((a & UINT64_C(1)) == UINT64_C(0) ? (a >> 1) * (a - UINT64_C(1)) : a * ((a - UINT64_C(1)) >> 1));\n}',
    );
  }
  if (ops.has('sum_sq')) {
    parts.push(
      'static inline uint64_t bend_nat_sum_sq(uint64_t a) {\n  if (a <= UINT64_C(1)) return UINT64_C(0);\n  uint64_t p = (a & UINT64_C(1)) == UINT64_C(0) ? (a >> 1) * (a - UINT64_C(1)) : a * ((a - UINT64_C(1)) >> 1);\n  uint64_t q = (a << 1) - UINT64_C(1);\n  return (p % UINT64_C(3)) == UINT64_C(0) ? (p / UINT64_C(3)) * q : p * (q / UINT64_C(3));\n}',
    );
  }
  if (ops.has('tetra')) {
    parts.push(
      'static inline uint64_t bend_nat_tetra(uint64_t a) {\n  if (a <= UINT64_C(1)) return UINT64_C(0);\n  uint64_t p = (a & UINT64_C(1)) == UINT64_C(0) ? (a >> 1) * (a - UINT64_C(1)) : a * ((a - UINT64_C(1)) >> 1);\n  uint64_t q = a + UINT64_C(1);\n  return (p % UINT64_C(3)) == UINT64_C(0) ? (p / UINT64_C(3)) * q : p * (q / UINT64_C(3));\n}',
    );
  }
  if (ops.has('prefix_xor')) {
    parts.push(
      'static inline uint64_t bend_nat_prefix_xor(uint64_t a) {\n  switch (a & UINT64_C(3)) {\n    case UINT64_C(0): return UINT64_C(0);\n    case UINT64_C(1): return a - UINT64_C(1);\n    case UINT64_C(2): return UINT64_C(1);\n    default: return a;\n  }\n}',
    );
  }
  if (ops.has('sub')) {
    parts.push(
      'static inline uint64_t bend_nat_sub(uint64_t a, uint64_t b) {\n  return a > b ? a - b : UINT64_C(0);\n}',
    );
  }
  if (ops.has('mul')) {
    parts.push('static inline uint64_t bend_nat_mul(uint64_t a, uint64_t b) {\n  return a * b;\n}');
  }
  if (ops.has('div')) {
    parts.push(
      'static inline uint64_t bend_nat_div(uint64_t a, uint64_t b) {\n  return b == UINT64_C(0) ? UINT64_C(0) : (a / b);\n}',
    );
  }
  if (ops.has('mod')) {
    parts.push(
      'static inline uint64_t bend_nat_mod(uint64_t a, uint64_t b) {\n  return b == UINT64_C(0) ? a : (a % b);\n}',
    );
  }
  if (ops.has('min')) {
    parts.push('static inline uint64_t bend_nat_min(uint64_t a, uint64_t b) {\n  return a < b ? a : b;\n}');
  }
  if (ops.has('max')) {
    parts.push('static inline uint64_t bend_nat_max(uint64_t a, uint64_t b) {\n  return a < b ? b : a;\n}');
  }
  if (ops.has('bit_and')) {
    parts.push('static inline uint64_t bend_nat_bit_and(uint64_t a, uint64_t b) {\n  return a & b;\n}');
  }
  if (ops.has('bit_or')) {
    parts.push('static inline uint64_t bend_nat_bit_or(uint64_t a, uint64_t b) {\n  return a | b;\n}');
  }
  if (ops.has('bit_xor')) {
    parts.push('static inline uint64_t bend_nat_bit_xor(uint64_t a, uint64_t b) {\n  return a ^ b;\n}');
  }
  if (ops.has('shl')) {
    parts.push(
      'static inline uint64_t bend_nat_shl(uint64_t a, uint64_t b) {\n  if (a == UINT64_C(0) || b >= UINT64_C(64)) {\n    return UINT64_C(0);\n  }\n  return a << b;\n}',
    );
  }
  if (ops.has('shr')) {
    parts.push(
      'static inline uint64_t bend_nat_shr(uint64_t a, uint64_t b) {\n  return b >= UINT64_C(48) ? UINT64_C(0) : (a >> b);\n}',
    );
  }
  if (ops.has('pow')) {
    parts.push(
      'static inline uint64_t bend_nat_pow(uint64_t a, uint64_t b) {\n  if (b == UINT64_C(0) || a == UINT64_C(1)) return UINT64_C(1);\n  if (a == UINT64_C(0)) return UINT64_C(0);\n  uint64_t res = UINT64_C(1), base = a, exp = b;\n  while (exp > UINT64_C(0)) {\n    if ((exp & UINT64_C(1)) != UINT64_C(0)) res *= base;\n    exp >>= 1;\n    if (exp > UINT64_C(0)) base *= base;\n  }\n  return res;\n}',
    );
  }
  if (ops.has('geom')) {
    parts.push(
      'static inline uint64_t bend_nat_geom(uint64_t a, uint64_t b) {\n  if (b == UINT64_C(0)) return UINT64_C(0);\n  if (a == UINT64_C(0)) return UINT64_C(1);\n  if (a == UINT64_C(1)) return b;\n  uint64_t acc = UINT64_C(0), bsum = UINT64_C(1), bpow = a, exp = b;\n  for (;;) {\n    if ((exp & UINT64_C(1)) != UINT64_C(0)) acc = acc * bpow + bsum;\n    exp >>= 1;\n    if (exp == UINT64_C(0)) return acc;\n    bsum *= (UINT64_C(1) + bpow);\n    bpow *= bpow;\n  }\n}',
    );
  }
  if (ops.has('popcount')) {
    parts.push(`static inline uint64_t bend_nat_popcount(uint64_t a) {
#if defined(__has_builtin)
#if __has_builtin(__builtin_popcountll)
  return (uint64_t)__builtin_popcountll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x != UINT64_C(0)) {
    x &= x - UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x != UINT64_C(0)) {
    x &= x - UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('ctz_z0')) {
    parts.push(`static inline uint64_t bend_nat_ctz_z0(uint64_t a) {
  if (a == UINT64_C(0)) {
    return UINT64_C(0);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_ctzll)
  return (uint64_t)__builtin_ctzll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT64_C(1)) == UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT64_C(1)) == UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('ctz_z64')) {
    parts.push(`static inline uint64_t bend_nat_ctz_z64(uint64_t a) {
  if (a == UINT64_C(0)) {
    return UINT64_C(64);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_ctzll)
  return (uint64_t)__builtin_ctzll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT64_C(1)) == UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT64_C(1)) == UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('bit_len')) {
    parts.push(`static inline uint64_t bend_nat_bit_len(uint64_t a) {
  if (a == UINT64_C(0)) {
    return UINT64_C(0);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_clzll)
  return UINT64_C(64) - (uint64_t)__builtin_clzll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT64_C(0)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('log2')) {
    parts.push(`static inline uint64_t bend_nat_log2(uint64_t a) {
  if (a <= UINT64_C(1)) {
    return UINT64_C(0);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_clzll)
  return UINT64_C(63) - (uint64_t)__builtin_clzll((unsigned long long)a);
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT64_C(1)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint64_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT64_C(1)) {
    x >>= UINT64_C(1);
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  return parts.length > 0 ? `${parts.join('\n\n')}\n\n` : '';
}

export function cU32Helpers(ops: ReadonlySet<CU32Op>): string {
  const parts: string[] = [];
  if (ops.has('add')) {
    parts.push('static inline uint32_t bend_u32_add(uint32_t a, uint32_t b) {\n  return (uint32_t)(a + b);\n}');
  }
  if (ops.has('sub')) {
    parts.push('static inline uint32_t bend_u32_sub(uint32_t a, uint32_t b) {\n  return (uint32_t)(a - b);\n}');
  }
  if (ops.has('mul')) {
    parts.push('static inline uint32_t bend_u32_mul(uint32_t a, uint32_t b) {\n  return (uint32_t)(a * b);\n}');
  }
  if (ops.has('div')) {
    parts.push(
      'static inline uint32_t bend_u32_div(uint32_t a, uint32_t b) {\n  return b == UINT32_C(0) ? UINT32_C(0) : (uint32_t)(a / b);\n}',
    );
  }
  if (ops.has('mod')) {
    parts.push(
      'static inline uint32_t bend_u32_mod(uint32_t a, uint32_t b) {\n  return b == UINT32_C(0) ? a : (uint32_t)(a % b);\n}',
    );
  }
  if (ops.has('bit_and')) {
    parts.push('static inline uint32_t bend_u32_bit_and(uint32_t a, uint32_t b) {\n  return (uint32_t)(a & b);\n}');
  }
  if (ops.has('bit_or')) {
    parts.push('static inline uint32_t bend_u32_bit_or(uint32_t a, uint32_t b) {\n  return (uint32_t)(a | b);\n}');
  }
  if (ops.has('bit_xor')) {
    parts.push('static inline uint32_t bend_u32_bit_xor(uint32_t a, uint32_t b) {\n  return (uint32_t)(a ^ b);\n}');
  }
  if (ops.has('min')) {
    parts.push('static inline uint32_t bend_u32_min(uint32_t a, uint32_t b) {\n  return a < b ? a : b;\n}');
  }
  if (ops.has('max')) {
    parts.push('static inline uint32_t bend_u32_max(uint32_t a, uint32_t b) {\n  return a < b ? b : a;\n}');
  }
  if (ops.has('inc')) {
    parts.push('static inline uint32_t bend_u32_inc(uint32_t a) {\n  return (uint32_t)(a + UINT32_C(1));\n}');
  }
  if (ops.has('not')) {
    parts.push('static inline uint32_t bend_u32_not(uint32_t a) {\n  return (uint32_t)(~a);\n}');
  }
  if (ops.has('shl1')) {
    parts.push('static inline uint32_t bend_u32_shl1(uint32_t a) {\n  return (uint32_t)(a << 1u);\n}');
  }
  if (ops.has('shr1')) {
    parts.push('static inline uint32_t bend_u32_shr1(uint32_t a) {\n  return (uint32_t)(a >> 1u);\n}');
  }
  if (ops.has('shl')) {
    parts.push(
      'static inline uint32_t bend_u32_shl(uint32_t a, uint64_t n) {\n  return n >= UINT64_C(32) ? UINT32_C(0) : (uint32_t)(a << (unsigned)n);\n}',
    );
  }
  if (ops.has('shr')) {
    parts.push(
      'static inline uint32_t bend_u32_shr(uint32_t a, uint64_t n) {\n  return n >= UINT64_C(32) ? UINT32_C(0) : (uint32_t)(a >> (unsigned)n);\n}',
    );
  }
  if (ops.has('to_nat')) {
    parts.push('static inline uint64_t bend_u32_to_nat(uint32_t a) {\n  return (uint64_t)a;\n}');
  }
  if (ops.has('from_nat')) {
    parts.push('static inline uint32_t bend_u32_from_nat(uint64_t n) {\n  return (uint32_t)n;\n}');
  }
  if (ops.has('popcount')) {
    parts.push(`static inline uint64_t bend_u32_popcount(uint32_t a) {
#if defined(__has_builtin)
#if __has_builtin(__builtin_popcount)
  return (uint64_t)__builtin_popcount((unsigned int)a);
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while (x != UINT32_C(0)) {
    x &= (uint32_t)(x - UINT32_C(1));
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while (x != UINT32_C(0)) {
    x &= (uint32_t)(x - UINT32_C(1));
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('ctz')) {
    parts.push(`static inline uint64_t bend_u32_ctz(uint32_t a) {
  if (a == UINT32_C(0)) {
    return UINT64_C(32);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_ctz)
  return (uint64_t)__builtin_ctz((unsigned int)a);
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT32_C(1)) == UINT32_C(0)) {
    x >>= 1u;
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while ((x & UINT32_C(1)) == UINT32_C(0)) {
    x >>= 1u;
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  if (ops.has('log2')) {
    parts.push(`static inline uint64_t bend_u32_log2(uint32_t a) {
  if (a == UINT32_C(0)) {
    return UINT64_C(0);
  }
#if defined(__has_builtin)
#if __has_builtin(__builtin_clz)
  return (uint64_t)(31 - __builtin_clz((unsigned int)a));
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT32_C(1)) {
    x >>= 1u;
    c += UINT64_C(1);
  }
  return c;
#endif
#else
  uint32_t x = a;
  uint64_t c = UINT64_C(0);
  while (x > UINT32_C(1)) {
    x >>= 1u;
    c += UINT64_C(1);
  }
  return c;
#endif
}`);
  }
  return parts.length > 0 ? `${parts.join('\n\n')}\n\n` : '';
}

export function sanitizeCComment(text: string): string {
  return text.replace(/\*\//g, '* /').trimEnd();
}
