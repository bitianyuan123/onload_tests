// SPDX-License-Identifier: Apache-2.0
// No device, no linking against a real provider.
#include <stdlib.h>
#include <string.h>
#include "urma_api.h"
#include "perftest_resources.h"

static void fail(const char *what, unsigned step, int detail)
{
    (void)what;
    (void)step;
    (void)detail;
    exit(2);
}

urma_status_t urma_post_jetty_send_wr(urma_jetty_t *j, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad)
{
    return URMA_EINVAL;
}

int urma_poll_jfc(urma_jfc_t *jfc, int n, urma_cr_t *cr)
{
    return -1;
}

#define HS_ENABLE_PROVIDER
#include "urma_sparse_dispatch.h"

static urma_status_t test_post(urma_jetty_t *j, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad)
{
    *bad = wr->next;
    return URMA_SUCCESS;
}

static int test_poll(urma_jfc_t *q, int n, urma_cr_t *cr)
{
    return n;
}

int main(int argc, char **argv)
{
    urma_device_t dev = {.name = "udma0"};
    urma_ops_t ops = {.post_jetty_send_wr=test_post, .poll_jfc=test_poll};
    urma_context_t c = {.ops=&ops, .dev=&dev};
    urma_jetty_t j = {.urma_ctx=&c}, *js[] = {&j};
    urma_jfc_t q = {.urma_ctx=&c}, *qs[] = {&q};
    perftest_context_t context = {.urma_ctx=&c, .jetty=js, .jfc_s=qs};
    urma_jfs_wr_t w2 = {0}, w1 = {.next=&w2}, *bad = NULL;
    urma_cr_t cr[2];
    if (post_list(&j,&w1,&bad) != URMA_EINVAL || poll_cq(&q,2,cr) != -1) return 1;
    if (argc > 1) {
        if (!strcmp(argv[1],"bond")) strcpy(dev.name,"bonding_dev_0");
        if (!strcmp(argv[1],"queue")) q.urma_ctx = NULL;
        if (!strcmp(argv[1],"ops")) ops.poll_jfc = NULL;
    }
    use_provider(&context,1);
    return post_list(&j,&w1,&bad) != URMA_SUCCESS || bad != &w2 || poll_cq(&q,2,cr) != 2;
}
