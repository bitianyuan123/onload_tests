#include <stdarg.h>
#include <stdio.h>

#include "bondp_datapath_schedule.h"
#include "urma_log.h"

/* The scheduler links only these two hooks from the URMA logging library. */
bool urma_log_drop(urma_vlog_level_t level)
{
    (void)level;
    return false;
}

void urma_log_loc(const char *file, const char *function, int line,
                  urma_vlog_level_t level, const char *format, ...)
{
    va_list args;
    fprintf(stderr, "%s:%d %s [%d] ", file, line, function, (int)level);
    va_start(args, format);
    vfprintf(stderr, format, args);
    va_end(args);
}

static bool expect_route(bondp_comp_t *sender, bondp_target_jetty_t *target,
                         int expected_source, int expected_target)
{
    int source_index = -1, target_index = -1;
    int rc = schedule_send(&target->v_tjetty, sender, &source_index, &target_index, NULL);
    printf("source=%d target=%d rc=%d (expected %d,%d)\n",
           source_index, target_index, rc, expected_source, expected_target);
    return rc == 0 && source_index == expected_source && target_index == expected_target;
}

int main(void)
{
    bondp_context_t context = {
        .bonding_mode = BONDP_BONDING_MODE_BALANCE,
        .bonding_level = BONDP_BONDING_LEVEL_PORT,
    };
    bondp_comp_t sender = {
        .bondp_ctx = &context,
        .active_count = 2, .active_indices = {2, 5}, .valid = {[2] = true, [5] = true},
    };
    bondp_target_jetty_t target = {
        .active_count = 2, .local_active_indices = {2, 5}, .active_indices = {6, 3},
        .valid = {[6] = true, [3] = true},
    };

    atomic_init(&sender.sqe_cnt[2], 9);
    atomic_init(&sender.sqe_cnt[5], 1);
    if (!expect_route(&sender, &target, 5, 3)) {
        return 1;
    }
    atomic_store(&sender.sqe_cnt[2], 1);
    atomic_store(&sender.sqe_cnt[5], 9);
    if (!expect_route(&sender, &target, 2, 6)) {
        return 1;
    }
    sender.valid[2] = false;
    if (!expect_route(&sender, &target, 5, 3)) {
        return 1;
    }
    sender.valid[5] = false;
    int source_index = -1, target_index = -1;
    if (schedule_send(&target.v_tjetty, &sender, &source_index, &target_index, NULL) == 0) {
        fputs("scheduler accepted an empty set of usable members\n", stderr);
        return 1;
    }
    puts("B089 port balance: 4 checks passed");
    return 0;
}
