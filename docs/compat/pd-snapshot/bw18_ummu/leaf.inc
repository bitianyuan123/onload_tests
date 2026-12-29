// Optional, only for non-inlined arm_lpae_init_pte with the verified prototype.
kprobe:arm_lpae_init_pte
/@rid[tid] && @sz[tid]/
{
    if (@entries[tid]) { @invalid = count(); }
    @level[tid] = arg4 & 0xffffffff;
    @entries[tid] = arg5 & 0xffffffff;
    @cont[tid] = (arg3 >> 52) & 1;
}

kretprobe:arm_lpae_init_pte
/@rid[tid] && @sz[tid]/
{
    if (retval || !@entries[tid] || @level[tid] < 1 || @level[tid] > 3) {
        @invalid = count();
    } else {
        @leaves[@rid[tid], @domain[tid], @sz[tid], @level[tid], @cont[tid]] = sum(@entries[tid]);
    }
    delete(@entries[tid]);
    delete(@level[tid]);
    delete(@cont[tid]);
}
