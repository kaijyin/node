#include <stddef.h>
#include <stdint.h>
#if defined(__x86_64__)
#include <nmmintrin.h>
#include <string.h>
__attribute__((target("sse4.2"))) static uint32_t fast(const unsigned char *p, size_t n) {
    uint64_t c = 0xffffffffU;
    while (n >= 8) { uint64_t v; memcpy(&v, p, 8); c = _mm_crc32_u64(c, v); p += 8; n -= 8; }
    uint32_t tail = (uint32_t)c;
    while (n--) tail = _mm_crc32_u8(tail, *p++);
    return ~tail;
}
#endif
uint32_t archive_crc32c(const unsigned char *p, size_t n) {
#if defined(__x86_64__)
    if (__builtin_cpu_supports("sse4.2")) return fast(p, n);
#endif
    uint32_t c = 0xffffffffU;
    while (n--) { c ^= *p++; for (int k = 0; k < 8; ++k) c = (c >> 1) ^ ((c & 1) ? 0x82f63b78U : 0); }
    return ~c;
}
