#define _GNU_SOURCE
#include <errno.h>
#include <linux/futex.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

__attribute__((noinline)) int probe_futex_wait(void)
{
    static int word;
    const struct timespec interval = {0, 2000000};
    long rc = syscall(SYS_futex, &word, FUTEX_WAIT_PRIVATE, 0, &interval, NULL, 0);
    return rc == -1 && errno == ETIMEDOUT;
}

__attribute__((noinline)) int bw27_probe_caller(void)
{
    return probe_futex_wait();
}

int main(int argc, char **argv)
{
    if (argc != 2 || prctl(PR_SET_PDEATHSIG, SIGTERM))
        return 1;
    int cpu = atoi(argv[1]);
    if (cpu < 0 || cpu >= CPU_SETSIZE)
        return 1;
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(cpu, &mask);
    if (sched_setaffinity(0, sizeof(mask), &mask))
        return 1;
    puts("ready");
    fflush(stdout);
    while (bw27_probe_caller()) {}
    return 1;
}
