// SPDX-License-Identifier: Apache-2.0
#include <signal.h>

// B131 links both management transports. The probe only selects TCP.
volatile sig_atomic_t g_exit_flag = 0;
