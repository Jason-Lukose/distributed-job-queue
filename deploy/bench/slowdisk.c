// Makes every flush to disk take longer, for benchmarks only. Loaded into
// PostgreSQL with LD_PRELOAD. The wait is inside the flush, as on a slow disk:
// a commit that arrives meanwhile has to wait for the next one.
#include <stdlib.h>
#include <sys/syscall.h>
#include <unistd.h>

static void wait_for_disk(void) {
    const char *us = getenv("DISK_US");
    if (us) usleep((useconds_t)atoi(us));
}

int fdatasync(int fd) {
    wait_for_disk();
    return (int)syscall(SYS_fdatasync, fd);
}

int fsync(int fd) {
    wait_for_disk();
    return (int)syscall(SYS_fsync, fd);
}
