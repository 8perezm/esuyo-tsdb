/* Power-loss / disk-fault LD_PRELOAD shim for the durability review.
 *
 * Two jobs:
 *  1. RECORD mode (default): log every mutating op on files under $SHIM_ROOT
 *     (open/create, write, pwrite, seek, ftruncate, fallocate, rename,
 *     unlink, mkdir, rmdir, link, fsync, fdatasync) with wall-clock ns,
 *     fd->path mapping and write payloads (blob files next to the log).
 *     The log lives OUTSIDE the data dir; the page cache keeps it across a
 *     kill -9 of the server, which is exactly the "perfect flight recorder"
 *     the power-loss model in powerloss.py needs.
 *  2. FAULT mode: $SHIM_FAIL_FSYNC_AFTER=N makes fsync/fdatasync on regular
 *     files under $SHIM_ROOT return -1/EIO after the first N succeed;
 *     $SHIM_FAIL_WRITE_AFTER=N does the same for write/pwrite. The failed
 *     call is logged with a FAIL marker and the real syscall is not made.
 *
 * Build: cc -O2 -shared -fPIC -o shim.so shim.c -ldl
 * Run:   SHIM_ROOT=$DATA SHIM_LOG=$WORK/shim.tsv SHIM_BLOBS=$WORK/blobs \
 *          LD_PRELOAD=$PWD/shim.so ./esuyo-server ...
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <time.h>

typedef int (*open_fn)(const char *, int, ...);
typedef ssize_t (*rw_fn)(int, const void *, size_t);
typedef ssize_t (*prw_fn)(int, const void *, size_t, off_t);
typedef int (*one_fn)(int);
typedef int (*two_fn)(const char *, const char *);
typedef int (*trunc_fn)(const char *, off_t);
typedef int (*ftrunc_fn)(int, off_t);
typedef off_t (*seek_fn)(int, off_t, int);
typedef int (*mkn_fn)(const char *, int);

static open_fn real_open_, real_open64_;
typedef int (*openat_fn)(int, const char *, int, ...);
static openat_fn real_openat_, real_openat64_;
static rw_fn real_write_, real_read_;
static prw_fn real_pwrite_, real_pwrite64_;
static one_fn real_fsync_, real_fdatasync_, real_close_;
static two_fn real_rename_, real_link_;
static int (*real_unlink_)(const char *);
static int (*real_mkdir_)(const char *, mode_t);
static int (*real_rmdir_)(const char *);
static trunc_fn real_truncate_;
static ftrunc_fn real_ftruncate_;
static seek_fn real_lseek_;
static ssize_t (*real_writev_)(int, const struct iovec *, int);
static int (*real_fallocate_)(int, int, off_t, off_t);
static int (*real_renameat_)(int, const char *, int, const char *);
static int (*real_unlinkat_)(int, const char *, int);
static int (*real_mkdirat_)(int, const char *, mode_t);
static int (*real_linkat_)(int, const char *, int, const char *, int);
static int (*real_syncfs_)(int);
static void (*real_sync_)(void);
static int (*real_dup_)(int);
static int (*real_dup2_)(int, int);
static int (*real_dup3_)(int, int, int);

static pthread_mutex_t LOCK = PTHREAD_MUTEX_INITIALIZER;
static __thread int in_hook;
static int log_fd = -1;
static char blobs_dir[4096];
static char root_prefix[4096];
static long seq_counter;
static char *fd_path[65536];
static atomic_long fsync_ok_count, write_ok_count;
static long fail_fsync_after = -1, fail_write_after = -1;

static void resolve(void) {
    if (real_open_) return;
    real_open_ = (open_fn)dlsym(RTLD_NEXT, "open");
    real_open64_ = (open_fn)dlsym(RTLD_NEXT, "open64");
    real_openat_ = (openat_fn)dlsym(RTLD_NEXT, "openat");
    real_openat64_ = (openat_fn)dlsym(RTLD_NEXT, "openat64");
    real_write_ = (rw_fn)dlsym(RTLD_NEXT, "write");
    real_read_ = (rw_fn)dlsym(RTLD_NEXT, "read");
    real_pwrite_ = (prw_fn)dlsym(RTLD_NEXT, "pwrite");
    real_pwrite64_ = (prw_fn)dlsym(RTLD_NEXT, "pwrite64");
    real_fsync_ = (one_fn)dlsym(RTLD_NEXT, "fsync");
    real_fdatasync_ = (one_fn)dlsym(RTLD_NEXT, "fdatasync");
    real_close_ = (one_fn)dlsym(RTLD_NEXT, "close");
    real_rename_ = (two_fn)dlsym(RTLD_NEXT, "rename");
    real_link_ = (two_fn)dlsym(RTLD_NEXT, "link");
    real_unlink_ = (int (*)(const char *))dlsym(RTLD_NEXT, "unlink");
    real_mkdir_ = (int (*)(const char *, mode_t))dlsym(RTLD_NEXT, "mkdir");
    real_rmdir_ = (int (*)(const char *))dlsym(RTLD_NEXT, "rmdir");
    real_truncate_ = (trunc_fn)dlsym(RTLD_NEXT, "truncate");
    real_ftruncate_ = (ftrunc_fn)dlsym(RTLD_NEXT, "ftruncate");
    real_lseek_ = (seek_fn)dlsym(RTLD_NEXT, "lseek");
    real_writev_ = dlsym(RTLD_NEXT, "writev");
    real_fallocate_ = dlsym(RTLD_NEXT, "fallocate");
    real_renameat_ = dlsym(RTLD_NEXT, "renameat");
    real_unlinkat_ = dlsym(RTLD_NEXT, "unlinkat");
    real_mkdirat_ = dlsym(RTLD_NEXT, "mkdirat");
    real_linkat_ = dlsym(RTLD_NEXT, "linkat");
    real_syncfs_ = (int (*)(int))dlsym(RTLD_NEXT, "syncfs");
    real_sync_ = (void (*)(void))dlsym(RTLD_NEXT, "sync");
    real_dup_ = (int (*)(int))dlsym(RTLD_NEXT, "dup");
    real_dup2_ = (int (*)(int, int))dlsym(RTLD_NEXT, "dup2");
    real_dup3_ = (int (*)(int, int, int))dlsym(RTLD_NEXT, "dup3");
}

static long long now_ns(void) {
    struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
    return (long long)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

static void init_locked(void) {
    if (log_fd >= 0 || in_hook) return;
    in_hook = 1;
    const char *log = getenv("SHIM_LOG");
    const char *root = getenv("SHIM_ROOT");
    const char *blobs = getenv("SHIM_BLOBS");
    if (root) { strncpy(root_prefix, root, sizeof(root_prefix) - 1); }
    if (blobs) { strncpy(blobs_dir, blobs, sizeof(blobs_dir) - 1); real_mkdir_(blobs_dir, 0777); }
    if (log) {
        log_fd = real_open_(log, O_WRONLY | O_CREAT | O_APPEND, 0644);
    }
    const char *v;
    if ((v = getenv("SHIM_FAIL_FSYNC_AFTER")) && *v) fail_fsync_after = atol(v);
    if ((v = getenv("SHIM_FAIL_WRITE_AFTER")) && *v) fail_write_after = atol(v);
    in_hook = 0;
}

static int under_root(const char *p) {
    if (!root_prefix[0] || !p) return 0;
    size_t n = strlen(root_prefix);
    return strncmp(p, root_prefix, n) == 0 && (p[n] == '/' || p[n] == '\0');
}

/* Make a path absolute using cwd (for logging only). */
static char *abspath(const char *p) {
    if (!p) return strdup("");
    if (p[0] == '/') return strdup(p);
    char cwd[4096];
    if (!getcwd(cwd, sizeof(cwd))) return strdup(p);
    char *out = malloc(strlen(cwd) + 1 + strlen(p) + 1);
    sprintf(out, "%s/%s", cwd, p);
    return out;
}

static char *join_fd_path(int dirfd, const char *p) {
    if (!p || p[0] == '/') return abspath(p);
    if (dirfd == AT_FDCWD || dirfd < 0 || dirfd >= 65536 || !fd_path[dirfd]) return abspath(p);
    char *out = malloc(strlen(fd_path[dirfd]) + 1 + strlen(p) + 1);
    sprintf(out, "%s/%s", fd_path[dirfd], p);
    return out;
}

/* Log one op. buf/len optionally stored as blob_<seq>. Caller holds LOCK. */
static void log_op_locked(const char *op, const char *path, const char *path2,
                          int fd, long long off, long long len,
                          const void *data, long long dlen, int failed) {
    if (log_fd < 0) return;
    long myseq = ++seq_counter;
    char blobname[64] = "-";
    if (data && dlen > 0 && blobs_dir[0]) {
        snprintf(blobname, sizeof(blobname), "%ld", myseq);
        char bp[4352];
        snprintf(bp, sizeof(bp), "%s/%ld", blobs_dir, myseq);
        int bfd = real_open_(bp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (bfd >= 0) {
            const char *c = data; long long left = dlen;
            while (left > 0) { ssize_t w = real_write_(bfd, c, left); if (w <= 0) break; c += w; left -= w; }
            real_close_(bfd);
        }
    }
    char line[12288];
    int n = snprintf(line, sizeof(line), "%ld\t%lld\t%s\t%s\t%s\t%d\t%lld\t%lld\t%s\t%d\n",
                     myseq, now_ns(), op, path ? path : "-", path2 ? path2 : "-",
                     fd, off, len, blobname, failed ? 1 : 0);
    if (n > 0) { ssize_t w = real_write_(log_fd, line, n); (void)w; }
}

static void note_fd(int fd, const char *path) {
    if (fd < 0 || fd >= 65536) return;
    free(fd_path[fd]);
    fd_path[fd] = strdup(path ? path : "");
}

static int is_dir_fd(int fd) {
    struct stat st;
    if (fstat(fd, &st) != 0) return 0;
    return S_ISDIR(st.st_mode);
}

/* ---------------- open family ---------------- */
static int do_open(const char *path, int flags, mode_t mode, int is_at, int dirfd) {
    resolve();
    pthread_mutex_lock(&LOCK); init_locked(); pthread_mutex_unlock(&LOCK);
    char *abs = is_at ? join_fd_path(dirfd, path) : abspath(path);
    int track = under_root(abs);
    int fd;
    if (is_at == 2) fd = real_openat64_(dirfd, path, flags, mode);
    else if (is_at == 1) fd = real_openat_(dirfd, path, flags, mode);
    else if (flags & O_CREAT) fd = real_open_(path, flags, mode);
    else fd = real_open_(path, flags);
    if (track && !in_hook) {
        pthread_mutex_lock(&LOCK);
        if (fd >= 0) note_fd(fd, abs);
        /* off = flags (CREAT=1,TRUNC=2 bits packed by caller in len) */
        long long pack = ((flags & O_CREAT) ? 1 : 0) | ((flags & O_TRUNC) ? 2 : 0);
        char extra[32]; snprintf(extra, sizeof(extra), "%lld", pack);
        log_op_locked("open", abs, extra, fd, 0, pack, NULL, 0, fd < 0);
        pthread_mutex_unlock(&LOCK);
    }
    free(abs);
    return fd;
}
int open(const char *p, int flags, ...) { mode_t m = 0; va_list a; va_start(a, flags); if (flags & O_CREAT) m = va_arg(a, mode_t); va_end(a); return do_open(p, flags, m, 0, AT_FDCWD); }
int open64(const char *p, int flags, ...) { mode_t m = 0; va_list a; va_start(a, flags); if (flags & O_CREAT) m = va_arg(a, mode_t); va_end(a); return do_open(p, flags, m, 0, AT_FDCWD); }
int openat(int dirfd, const char *p, int flags, ...) { mode_t m = 0; va_list a; va_start(a, flags); if (flags & O_CREAT) m = va_arg(a, mode_t); va_end(a); return do_open(p, flags, m, 1, dirfd); }
int openat64(int dirfd, const char *p, int flags, ...) { mode_t m = 0; va_list a; va_start(a, flags); if (flags & O_CREAT) m = va_arg(a, mode_t); va_end(a); return do_open(p, flags, m, 2, dirfd); }
int creat(const char *p, mode_t m) { return do_open(p, O_WRONLY | O_CREAT | O_TRUNC, m, 0, AT_FDCWD); }

/* ---------------- write family ---------------- */
static int write_should_fail(void) {
    if (fail_write_after < 0) return 0;
    long c = atomic_fetch_add(&write_ok_count, 1);
    return c >= fail_write_after;
}
ssize_t write(int fd, const void *buf, size_t n) {
    resolve();
    char *p = (fd >= 0 && fd < 65536 && fd_path[fd]) ? fd_path[fd] : "";
    int track = under_root(p);
    if (track && write_should_fail()) {
        pthread_mutex_lock(&LOCK); init_locked();
        log_op_locked("write", p, "-", fd, -1, (long long)n, buf, (long long)n, 1);
        pthread_mutex_unlock(&LOCK);
        errno = EIO; return -1;
    }
    ssize_t r = real_write_(fd, buf, n);
    if (track && !in_hook && r > 0) {
        pthread_mutex_lock(&LOCK); init_locked();
        log_op_locked("write", p, "-", fd, -1, (long long)r, buf, r, 0);
        pthread_mutex_unlock(&LOCK);
    }
    return r;
}
static ssize_t do_pwrite(int fd, const void *buf, size_t n, off_t off, int is64) {
    resolve();
    char *p = (fd >= 0 && fd < 65536 && fd_path[fd]) ? fd_path[fd] : "";
    int track = under_root(p);
    if (track && write_should_fail()) {
        pthread_mutex_lock(&LOCK); init_locked();
        log_op_locked("pwrite", p, "-", fd, (long long)off, (long long)n, buf, (long long)n, 1);
        pthread_mutex_unlock(&LOCK);
        errno = EIO; return -1;
    }
    ssize_t r = is64 ? real_pwrite64_(fd, buf, n, off) : real_pwrite_(fd, buf, n, off);
    if (track && !in_hook && r > 0) {
        pthread_mutex_lock(&LOCK); init_locked();
        log_op_locked("pwrite", p, "-", fd, (long long)off, (long long)r, buf, r, 0);
        pthread_mutex_unlock(&LOCK);
    }
    return r;
}
ssize_t pwrite(int fd, const void *b, size_t n, off_t o) { return do_pwrite(fd, b, n, o, 0); }
ssize_t pwrite64(int fd, const void *b, size_t n, off_t o) { return do_pwrite(fd, b, n, o, 1); }
ssize_t writev(int fd, const struct iovec *iov, int iovcnt) {
    resolve();
    char *p = (fd >= 0 && fd < 65536 && fd_path[fd]) ? fd_path[fd] : "";
    int track = under_root(p);
    ssize_t r = real_writev_(fd, iov, iovcnt);
    if (track && !in_hook && r > 0) {
        /* Concatenate payload (cap total at 16MiB blob). */
        size_t total = 0; for (int i = 0; i < iovcnt; i++) total += iov[i].iov_len;
        if (total == (size_t)r && total <= 16u << 20) {
            char *tmp = malloc(total ? total : 1); size_t at = 0;
            for (int i = 0; i < iovcnt; i++) { memcpy(tmp + at, iov[i].iov_base, iov[i].iov_len); at += iov[i].iov_len; }
            pthread_mutex_lock(&LOCK); init_locked();
            log_op_locked("write", p, "-", fd, -1, (long long)r, tmp, r, 0);
            pthread_mutex_unlock(&LOCK);
            free(tmp);
        } else {
            pthread_mutex_lock(&LOCK); init_locked();
            log_op_locked("writev_partial", p, "-", fd, -1, (long long)r, NULL, 0, 0);
            pthread_mutex_unlock(&LOCK);
        }
    }
    return r;
}

/* ---------------- sync family ---------------- */
static int do_sync(int fd, int is_data) {
    resolve();
    char *p = (fd >= 0 && fd < 65536 && fd_path[fd]) ? fd_path[fd] : "";
    int track = under_root(p);
    int dir = track ? is_dir_fd(fd) : 0;
    if (track && !dir && fail_fsync_after >= 0) {
        long c = atomic_fetch_add(&fsync_ok_count, 1);
        if (c >= fail_fsync_after) {
            pthread_mutex_lock(&LOCK); init_locked();
            log_op_locked(is_data ? "fdatasync" : "fsync", p, "-", fd, dir ? 1 : 0, 0, NULL, 0, 1);
            pthread_mutex_unlock(&LOCK);
            errno = EIO; return -1;
        }
    }
    int r = is_data ? real_fdatasync_(fd) : real_fsync_(fd);
    if (track && !in_hook) {
        pthread_mutex_lock(&LOCK); init_locked();
        log_op_locked(is_data ? "fdatasync" : "fsync", p, "-", fd, dir ? 1 : 0, 0, NULL, 0, r != 0);
        pthread_mutex_unlock(&LOCK);
    }
    return r;
}
int fsync(int fd) { return do_sync(fd, 0); }
int fdatasync(int fd) { return do_sync(fd, 1); }

/* ---------------- misc path ops ---------------- */
static void log_path_op(const char *op, const char *p, const char *p2, int failed) {
    if (in_hook) return;
    pthread_mutex_lock(&LOCK); init_locked();
    log_op_locked(op, p, p2, -1, 0, 0, NULL, 0, failed);
    pthread_mutex_unlock(&LOCK);
}
int rename(const char *a, const char *b) {
    resolve(); char *aa = abspath(a), *bb = abspath(b); int t = under_root(aa) || under_root(bb);
    int r = real_rename_(a, b);
    if (t && r == 0) log_path_op("rename", aa, bb, 0);
    free(aa); free(bb); return r;
}
int renameat(int od, const char *a, int nd, const char *b) {
    resolve(); char *aa = join_fd_path(od, a), *bb = join_fd_path(nd, b); int t = under_root(aa) || under_root(bb);
    int r = real_renameat_(od, a, nd, b);
    if (t && r == 0) log_path_op("rename", aa, bb, 0);
    free(aa); free(bb); return r;
}
int link(const char *a, const char *b) {
    resolve(); char *aa = abspath(a), *bb = abspath(b); int t = under_root(aa) || under_root(bb);
    int r = real_link_(a, b);
    if (t && r == 0) log_path_op("link", aa, bb, 0);
    free(aa); free(bb); return r;
}
int linkat(int od, const char *a, int nd, const char *b, int fl) {
    resolve(); char *aa = join_fd_path(od, a), *bb = join_fd_path(nd, b); int t = under_root(aa) || under_root(bb);
    int r = real_linkat_(od, a, nd, b, fl);
    if (t && r == 0) log_path_op("link", aa, bb, 0);
    free(aa); free(bb); return r;
}
int unlink(const char *p) {
    resolve(); char *aa = abspath(p); int t = under_root(aa);
    int r = real_unlink_(p);
    if (t && r == 0) log_path_op("unlink", aa, "-", 0);
    free(aa); return r;
}
int unlinkat(int d, const char *p, int fl) {
    resolve(); char *aa = join_fd_path(d, p); int t = under_root(aa);
    int r = real_unlinkat_(d, p, fl);
    if (t && r == 0) log_path_op(fl & AT_REMOVEDIR ? "rmdir" : "unlink", aa, "-", 0);
    free(aa); return r;
}
int mkdir(const char *p, mode_t m) {
    resolve(); char *aa = abspath(p); int t = under_root(aa);
    int r = real_mkdir_(p, m);
    if (t && r == 0) log_path_op("mkdir", aa, "-", 0);
    free(aa); return r;
}
int mkdirat(int d, const char *p, mode_t m) {
    resolve(); char *aa = join_fd_path(d, p); int t = under_root(aa);
    int r = real_mkdirat_(d, p, m);
    if (t && r == 0) log_path_op("mkdir", aa, "-", 0);
    free(aa); return r;
}
int rmdir(const char *p) {
    resolve(); char *aa = abspath(p); int t = under_root(aa);
    int r = real_rmdir_(p);
    if (t && r == 0) log_path_op("rmdir", aa, "-", 0);
    free(aa); return r;
}
int truncate(const char *p, off_t len) {
    resolve(); char *aa = abspath(p); int t = under_root(aa);
    int r = real_truncate_(p, len);
    if (t && r == 0) { pthread_mutex_lock(&LOCK); init_locked(); log_op_locked("truncate", aa, "-", -1, 0, (long long)len, NULL, 0, 0); pthread_mutex_unlock(&LOCK); }
    free(aa); return r;
}
int ftruncate(int fd, off_t len) {
    resolve();
    char *p = (fd >= 0 && fd < 65536 && fd_path[fd]) ? fd_path[fd] : "";
    int t = under_root(p);
    int r = real_ftruncate_(fd, len);
    if (t && r == 0) { pthread_mutex_lock(&LOCK); init_locked(); log_op_locked("truncate", p, "-", fd, 0, (long long)len, NULL, 0, 0); pthread_mutex_unlock(&LOCK); }
    return r;
}
off_t lseek(int fd, off_t off, int whence) {
    resolve();
    off_t r = real_lseek_(fd, off, whence);
    char *p = (fd >= 0 && fd < 65536 && fd_path[fd]) ? fd_path[fd] : "";
    if (under_root(p) && r >= 0 && !in_hook) {
        pthread_mutex_lock(&LOCK); init_locked();
        log_op_locked("seek", p, "-", fd, (long long)r, 0, NULL, 0, 0);
        pthread_mutex_unlock(&LOCK);
    }
    return r;
}
int fallocate(int fd, int mode, off_t off, off_t len) {
    resolve();
    char *p = (fd >= 0 && fd < 65536 && fd_path[fd]) ? fd_path[fd] : "";
    int t = under_root(p);
    int r = real_fallocate_(fd, mode, off, len);
    if (t && r == 0) { pthread_mutex_lock(&LOCK); init_locked(); log_op_locked("fallocate", p, "-", fd, (long long)off, (long long)len, NULL, 0, 0); pthread_mutex_unlock(&LOCK); }
    return r;
}
int sync_file_range(int fd, off_t off, off_t nbytes, unsigned flags) {
    /* Logged as a no-op op so the model can see it; NOT treated as fsync. */
    resolve();
    static int (*real_sfr)(int, off_t, off_t, unsigned);
    if (!real_sfr) real_sfr = dlsym(RTLD_NEXT, "sync_file_range");
    char *p = (fd >= 0 && fd < 65536 && fd_path[fd]) ? fd_path[fd] : "";
    int r = real_sfr(fd, off, nbytes, flags);
    if (under_root(p) && !in_hook) {
        pthread_mutex_lock(&LOCK); init_locked();
        log_op_locked("sync_file_range", p, "-", fd, (long long)off, (long long)nbytes, NULL, 0, r != 0);
        pthread_mutex_unlock(&LOCK);
    }
    return r;
}
int close(int fd) {
    resolve();
    if (fd >= 0 && fd < 65536 && fd_path[fd] && under_root(fd_path[fd]) && !in_hook) {
        pthread_mutex_lock(&LOCK); init_locked();
        log_op_locked("close", fd_path[fd], "-", fd, 0, 0, NULL, 0, 0);
        pthread_mutex_unlock(&LOCK);
    }
    if (fd >= 0 && fd < 65536 && fd_path[fd]) { free(fd_path[fd]); fd_path[fd] = NULL; }
    return real_close_(fd);
}

int syncfs(int fd) {
    resolve();
    char *p = (fd >= 0 && fd < 65536 && fd_path[fd]) ? fd_path[fd] : "";
    int t_ = under_root(p);
    int r = real_syncfs_ ? real_syncfs_(fd) : -1;
    if (t_ && !in_hook) { pthread_mutex_lock(&LOCK); init_locked(); log_op_locked("syncfs", p, "-", fd, 0, 0, NULL, 0, r != 0); pthread_mutex_unlock(&LOCK); }
    return r;
}
void sync(void) {
    resolve();
    if (real_sync_) real_sync_();
    if (root_prefix[0] && !in_hook) { pthread_mutex_lock(&LOCK); init_locked(); log_op_locked("sync", root_prefix, "-", -1, 0, 0, NULL, 0, 0); pthread_mutex_unlock(&LOCK); }
}

/* dup family: cloned fds (e.g. File::try_clone for WAL sync waves)
 * must inherit the path so fsync/write on the clone is tracked.
 * Each clone is ALSO logged as a "dup" op (fd=new fd, off=old fd,
 * path=old fd's path) so the power-loss model can alias the new fd
 * to the same open file description / inode as the old fd. Without
 * the log line the model never learns the alias (round-2 F2). */
static void log_dup_locked(int newfd, int oldfd, const char *path) {
    init_locked();
    log_op_locked("dup", path, "-", newfd, oldfd, 0, NULL, 0, 0);
}
int dup(int oldfd) {
    resolve();
    int r = real_dup_ ? real_dup_(oldfd) : -1;
    if (r >= 0 && oldfd >= 0 && oldfd < 65536 && fd_path[oldfd]) {
        pthread_mutex_lock(&LOCK); note_fd(r, fd_path[oldfd]);
        if (under_root(fd_path[oldfd]) && !in_hook) log_dup_locked(r, oldfd, fd_path[oldfd]);
        pthread_mutex_unlock(&LOCK);
    }
    return r;
}
int dup2(int oldfd, int newfd) {
    resolve();
    int r = real_dup2_ ? real_dup2_(oldfd, newfd) : -1;
    if (r >= 0 && oldfd >= 0 && oldfd < 65536 && fd_path[oldfd]) {
        pthread_mutex_lock(&LOCK); note_fd(newfd, fd_path[oldfd]);
        if (under_root(fd_path[oldfd]) && !in_hook) log_dup_locked(newfd, oldfd, fd_path[oldfd]);
        pthread_mutex_unlock(&LOCK);
    }
    return r;
}
int dup3(int oldfd, int newfd, int flags) {
    resolve();
    int r = real_dup3_ ? real_dup3_(oldfd, newfd, flags) : -1;
    if (r >= 0 && oldfd >= 0 && oldfd < 65536 && fd_path[oldfd]) {
        pthread_mutex_lock(&LOCK); note_fd(newfd, fd_path[oldfd]);
        if (under_root(fd_path[oldfd]) && !in_hook) log_dup_locked(newfd, oldfd, fd_path[oldfd]);
        pthread_mutex_unlock(&LOCK);
    }
    return r;
}
int fcntl(int fd, int cmd, ...) {
    resolve();
    va_list a; va_start(a, cmd); void *arg = va_arg(a, void *); va_end(a);
    int r = ((int (*)(int, int, void *))dlsym(RTLD_NEXT, "fcntl"))(fd, cmd, arg);
    if (r >= 0 && (cmd == F_DUPFD || cmd == F_DUPFD_CLOEXEC) && fd >= 0 && fd < 65536 && fd_path[fd]) {
        pthread_mutex_lock(&LOCK); note_fd(r, fd_path[fd]);
        if (under_root(fd_path[fd]) && !in_hook) log_dup_locked(r, fd, fd_path[fd]);
        pthread_mutex_unlock(&LOCK);
    }
    return r;
}
