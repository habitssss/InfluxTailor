// Freestanding WASM plugin: retain only the exact measurement weather.
typedef unsigned int u32;
typedef unsigned long long u64;
static char scratch[8 * 1024 * 1024];
__attribute__((export_name("alloc"))) u32 alloc(u32 n) {
    return n <= sizeof scratch ? (u32)scratch : 0xffffffff;
}
__attribute__((export_name("transform"))) u64 transform(u32 ptr, u32 n) {
    const char *s = (const char *)ptr;
    if (n < 8 || (s[7] != ',' && s[7] != ' ')) return 0;
    for (int i = 0; i < 7; ++i) if (s[i] != "weather"[i]) return 0;
    return ((u64)ptr << 32) | n;
}
