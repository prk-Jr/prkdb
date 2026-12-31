// Use the host's syscall number and structure layout, including on arm64.
#define _GNU_SOURCE
#include <errno.h>
#include <linux/mman.h>
#include <stdint.h>
#include <sys/syscall.h>
#include <unistd.h>

int pages(int fd, uint64_t *values) {
    struct cachestat_range range = {0}; // Entire file.
    struct cachestat stats = {0};
    if (syscall(SYS_cachestat, fd, &range, &stats, 0) < 0)
        return errno;
    values[0] = stats.nr_cache;
    values[1] = stats.nr_dirty;
    values[2] = stats.nr_writeback;
    return 0;
}
