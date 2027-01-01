/* Deterministic entropy for hash seeds: std's RandomState and getrandom on macOS.
 * Loaded with DYLD_INSERT_LIBRARIES into an unmodified fixture binary. Test use only. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/random.h>
#include <CommonCrypto/CommonRandom.h>

static uint64_t next(void) {
    static uint64_t state;
    static int ready;
    if (!ready) {
        const char *s = getenv("PROBE_SEED");
        state = s ? strtoull(s, NULL, 10) : 0;
        ready = 1;
    }
    uint64_t z = (state += 0x9e3779b97f4a7c15ull); /* splitmix64 */
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
    return z ^ (z >> 31);
}
static void fill(void *out, size_t n) {
    unsigned char *p = out;
    while (n) {
        uint64_t v = next();
        size_t k = n < 8 ? n : 8;
        memcpy(p, &v, k);
        p += k;
        n -= k;
    }
}
static CCRNGStatus cc_random(void *out, size_t n) { fill(out, n); return kCCSuccess; }
static int entropy(void *out, size_t n) { fill(out, n); return 0; }

#define INTERPOSE(new, old) \
    __attribute__((used, section("__DATA,__interpose"))) static struct { const void *n, *o; } \
    i_##old = { (const void *)new, (const void *)old }
INTERPOSE(cc_random, CCRandomGenerateBytes);
INTERPOSE(entropy, getentropy);
