// Optional. Correlate actual local/remote translation IDs only in this call.
kprobe:ummu_sva_matt_map
/@rid[tid]/
{
    if (@inside[tid]) { @invalid = count(); }
    $m = (struct {{matt}} *)kptr(arg0);
    @lt[tid] = $m->l_tid;
    @rt[tid] = $m->r_tid;
    @inside[tid] = 1;
}

kprobe:sva_matt_inner_map
/@inside[tid]/
{
    if (@lr[tid]) { @invalid = count(); }
    $t = arg0 & 0xffffffff;
    @lr[tid] = ($t == @lt[tid]) + 2 * ($t == @rt[tid]);
    if (@lr[tid] != 1 && @lr[tid] != 2) { @invalid = count(); }
}

kretprobe:sva_matt_inner_map
/@inside[tid]/
{
    if (retval) { @invalid = count(); }
    delete(@lr[tid]);
}

kretprobe:ummu_sva_matt_map
/@inside[tid]/
{
    if (retval || @lr[tid]) { @invalid = count(); }
    delete(@lt[tid]);
    delete(@rt[tid]);
    delete(@inside[tid]);
}
