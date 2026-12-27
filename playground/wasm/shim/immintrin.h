// The four SSE2 instructions FlexQL's hash index uses, on WebAssembly SIMD.
#pragma once
#include <wasm_simd128.h>
typedef v128_t __m128i;
static inline __m128i _mm_loadu_si128(const __m128i* p) { return wasm_v128_load(p); }
static inline __m128i _mm_set1_epi8(char c) { return wasm_i8x16_splat(c); }
static inline __m128i _mm_cmpeq_epi8(__m128i a, __m128i b) { return wasm_i8x16_eq(a, b); }
static inline int _mm_movemask_epi8(__m128i a) { return (int)wasm_i8x16_bitmask(a); }
