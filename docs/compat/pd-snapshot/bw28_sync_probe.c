#define _GNU_SOURCE
#include <errno.h>
#include <linux/futex.h>
#include <pthread.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/prctl.h>
#include <signal.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

static int word;

__attribute__((noinline)) int enter_wait(void)
{
    long result = syscall(SYS_futex, &word, FUTEX_WAIT_PRIVATE, 1, NULL, NULL, 0);
    return result == -1 && errno == EAGAIN;
}

__attribute__((noinline)) int enter_wake(void)
{
    return syscall(SYS_futex, &word, FUTEX_WAKE_PRIVATE, 1, NULL, NULL, 0) == 0;
}

__attribute__((noinline)) int bw28_probe_eagain(void)
{
    return enter_wait();
}

__attribute__((noinline)) int bw28_probe_wake(void)
{
    return enter_wake();
}

static void *worker(void *arg)
{
    (void)arg;
    while (bw28_probe_wake()) {
        usleep(2000);
    }
    _exit(2);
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
    pthread_t thread;
    if (sched_setaffinity(0, sizeof(mask), &mask) || pthread_create(&thread, NULL, worker, NULL))
        return 1;
    puts("ready");
    fflush(stdout);
    while (bw28_probe_eagain())
        usleep(2000);
    return 1;
}
