/* LD_PRELOAD fault injector (review-backup7). Based on review_backup/eio_shim.c
 * but with a configurable errno and injection mode.
 *
 * Env:
 *   RB7_FAIL_PREFIX   path prefix to match (required; empty disables)
 *   RB7_FAIL_ERRNO    errno number to return (default 5 = EIO)
 *   RB7_FAIL_MODE     write|rename|fsync|all (default write)
 *   RB7_FAIL_N        fail on the Nth matched call (default 1)
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static const char *prefix(void) { const char *p = getenv("RB7_FAIL_PREFIX"); return p ? p : ""; }
static int fail_errno(void) { const char *p = getenv("RB7_FAIL_ERRNO"); return p ? atoi(p) : EIO; }
static long fail_n(void) { const char *p = getenv("RB7_FAIL_N"); return p ? atol(p) : 1; }
static const char *fmode(void) { const char *p = getenv("RB7_FAIL_MODE"); return p ? p : "write"; }
static bool mode_on(const char *m) { const char *mm = fmode(); return strcmp(mm, "all") == 0 || strcmp(mm, m) == 0; }

static long calls = 0;
static bool fd_matched[4096];

static bool path_matches(const char *path) {
    const char *pfx = prefix();
    if (!path || !*pfx) return false;
    return strncmp(path, pfx, strlen(pfx)) == 0;
}
static bool should_fail(void) { return ++calls >= fail_n(); }

typedef int (*open_fn)(const char *, int, ...);
static int reg_fd(int fd, const char *path) {
    if (fd >= 0 && fd < 4096) fd_matched[fd] = path_matches(path);
    return fd;
}
int open(const char *path, int flags, ...) {
    static open_fn real = NULL;
    if (!real) real = (open_fn)dlsym(RTLD_NEXT, "open");
    mode_t m = 0;
    if (flags & O_CREAT) { va_list ap; va_start(ap, flags); m = va_arg(ap, mode_t); va_end(ap); }
    return reg_fd(real(path, flags, m), path);
}
int open64(const char *path, int flags, ...) {
    static open_fn real = NULL;
    if (!real) real = (open_fn)dlsym(RTLD_NEXT, "open64");
    mode_t m = 0;
    if (flags & O_CREAT) { va_list ap; va_start(ap, flags); m = va_arg(ap, mode_t); va_end(ap); }
    return reg_fd(real(path, flags, m), path);
}
typedef int (*openat_fn)(int, const char *, int, ...);
int openat(int dirfd, const char *path, int flags, ...) {
    static openat_fn real = NULL;
    if (!real) real = (openat_fn)dlsym(RTLD_NEXT, "openat");
    mode_t m = 0;
    if (flags & O_CREAT) { va_list ap; va_start(ap, flags); m = va_arg(ap, mode_t); va_end(ap); }
    char full[4096];
    const char *pp = path;
    if (path[0] != '/' && dirfd != AT_FDCWD) {
        char linkpath[64]; snprintf(linkpath, sizeof linkpath, "/proc/self/fd/%d", dirfd);
        ssize_t n = readlink(linkpath, full, sizeof full - 1);
        if (n > 0) { full[n] = 0; strncat(full, "/", sizeof full - strlen(full) - 1);
                     strncat(full, path, sizeof full - strlen(full) - 1); pp = full; }
    }
    return reg_fd(real(dirfd, path, flags, m), pp);
}
static bool fd_is_matched(int fd) { return fd >= 0 && fd < 4096 && fd_matched[fd]; }

typedef ssize_t (*write_fn)(int, const void *, size_t);
ssize_t write(int fd, const void *buf, size_t n) {
    static write_fn real = NULL;
    if (!real) real = (write_fn)dlsym(RTLD_NEXT, "write");
    if (fd_is_matched(fd) && mode_on("write") && should_fail()) { errno = fail_errno(); return -1; }
    return real(fd, buf, n);
}
typedef ssize_t (*pwrite_fn)(int, const void *, size_t, off_t);
ssize_t pwrite64(int fd, const void *buf, size_t n, off_t off) {
    static pwrite_fn real = NULL;
    if (!real) real = (pwrite_fn)dlsym(RTLD_NEXT, "pwrite64");
    if (fd_is_matched(fd) && mode_on("write") && should_fail()) { errno = fail_errno(); return -1; }
    return real(fd, buf, n, off);
}
typedef int (*fsync_fn)(int);
int fsync(int fd) {
    static fsync_fn real = NULL;
    if (!real) real = (fsync_fn)dlsym(RTLD_NEXT, "fsync");
    if (fd_is_matched(fd) && mode_on("fsync") && should_fail()) { errno = fail_errno(); return -1; }
    return real(fd);
}
int fdatasync(int fd) {
    static fsync_fn real = NULL;
    if (!real) real = (fsync_fn)dlsym(RTLD_NEXT, "fdatasync");
    if (fd_is_matched(fd) && mode_on("fsync") && should_fail()) { errno = fail_errno(); return -1; }
    return real(fd);
}
static bool rename_should_fail(const char *a, const char *b) {
    if (!mode_on("rename")) return false;
    if (!(path_matches(a) || path_matches(b))) return false;
    return should_fail();
}
typedef int (*rename_fn)(const char *, const char *);
int rename(const char *oldp, const char *newp) {
    static rename_fn real = NULL;
    if (!real) real = (rename_fn)dlsym(RTLD_NEXT, "rename");
    if (rename_should_fail(oldp, newp)) { errno = fail_errno(); return -1; }
    return real(oldp, newp);
}
