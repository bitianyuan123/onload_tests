// Optional, only when these names uniquely identify ummu-core/core_ioctl.c.
kretprobe:user_mode_device_init
/$1 == 0 || pid == $1/
{
    if (retval) { @invalid = count(); }
    else { @token_init[pid, 0] = count(); }
}

kretprobe:sva_separated_mode_dev_init
/$1 == 0 || pid == $1/
{
    if (retval) { @invalid = count(); }
    else { @token_init[pid, 1] = count(); }
}
