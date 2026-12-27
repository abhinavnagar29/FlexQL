// What the page can call. Results come back as text: a header row, then rows, with \x1f between
// columns and \n between rows. Errors start with \x15.
#include <stdlib.h>
#include <string>
#include "flexql.h"
#define EXPORT(name) extern "C" __attribute__((export_name(#name)))

static FlexQL* db = nullptr;
static std::string out;
static int rows = 0;
static const int MAX_ROWS = 200;

static int on_row(void*, int n, char** v, char** cols) {
    if (rows == 0) { for (int i = 0; i < n; i++) { if (i) out += '\x1f'; out += cols && cols[i] ? cols[i] : ""; } out += '\n'; }
    if (rows++ < MAX_ROWS) { for (int i = 0; i < n; i++) { if (i) out += '\x1f'; out += v[i] ? v[i] : "NULL"; } out += '\n'; }
    return 0;
}
EXPORT(fx_alloc) char* fx_alloc(int n) { return (char*)malloc((size_t)n); }
EXPORT(fx_free) void fx_free(char* p) { free(p); }
EXPORT(fx_open) int fx_open() { return flexql_open("127.0.0.1", 9000, &db); }
EXPORT(fx_close) int fx_close() { int r = flexql_close(db); db = nullptr; return r; }
EXPORT(fx_exec) const char* fx_exec(const char* sql) {
    out.clear(); rows = 0;
    char* err = nullptr;
    if (flexql_exec(db, sql, on_row, nullptr, &err) != FLEXQL_OK) { out = "\x15"; out += err ? err : "error"; }
    if (err) flexql_free(err);
    return out.c_str();
}
EXPORT(fx_rows) int fx_rows() { return rows; }
// One thread that lives as long as the page, so there is no thread exit to clean up after.
extern "C" int __cxa_thread_atexit(void (*)(void*), void*, void*) noexcept { return 0; }
