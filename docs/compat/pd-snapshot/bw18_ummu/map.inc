kprobe:ummu_map_pages
/@rid[tid]/
{
    $r = @rid[tid];
    if (@sz[tid]) { @invalid = count(); }
    if (!@id[$r, arg0]) {
        @domains[$r] = @domains[$r] + 1;
        @id[$r, arg0] = @domains[$r];
    }
    $d = @id[$r, arg0];
    $bitmap = {{domain}};
    if (!$d || ($bitmap && !(arg3 & $bitmap)) || !arg3 || (arg3 & (arg3 - 1))
        || ((arg1 | arg2) & (arg3 - 1)) || arg1 != @base[tid] + @covered[$r, $d]) {
        @invalid = count();
    }
    @domain[tid] = $d;
    if (@mask[$r, $d] && @mask[$r, $d] != $bitmap) { @invalid = count(); }
    if ($bitmap) { @mask[$r, $d] = $bitmap; }
    if (@lr[tid]) {
        @role_calls[$r, $d, @lr[tid]] = count();
    }
    @sz[tid] = arg3;
    @req[tid] = arg4;
    @out[tid] = arg7;
    @entered[$r, $d] = count();
}

kretprobe:ummu_map_pages
/@rid[tid]/
{
    $r = @rid[tid];
    $d = @domain[tid];
    $s = @sz[tid];
    if (retval || !$d || !$s || !@out[tid]) {
        @invalid = count();
    } else {
        $n = *(uint64 *)kptr(@out[tid]);
        if (!$n || ($n % $s) || $n / $s > @req[tid] || $n + @covered[$r, $d] > $2) {
            @invalid = count();
        } else {
            @bytes[$r, $d, $s] = sum($n);
            @covered[$r, $d] = @covered[$r, $d] + $n;
            @success[$r, $d] = count();
        }
    }
    delete(@out[tid]);
    delete(@req[tid]);
    @sz[tid] = (uint64)0;
    delete(@domain[tid]);
}
