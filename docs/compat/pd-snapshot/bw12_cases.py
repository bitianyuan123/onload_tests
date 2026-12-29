"""4096-row H2H controls for 950DT. Rows, SQs, threads, credits and source slots are global."""
from bw5_native import check
from bw10_cases import main


ROWS = 4096
STEPS = {584: 65536, 656: 65536, 1968: 16384, 4096: 8192, 16384: 2048, 26624: 2048}


def cases(n=1):
    check(n in (1, 2, 4), "use one, two or four independent aliases")

    def read(*, t=4, q=4, depth=2048, width=128, schedule="base", signal=None,
             group=2, slots=16384, mib=2048, banks=1, repeat=False, stride=1, linear=False):
        flags = ["stock", "--mode", mode, "--layout", "linear" if linear else "random",
                 "--rows", ROWS, "--bytes", size, "--seed", 20260903, "--burst", burst,
                 "--steps", 1024 if burst == 1 else STEPS[size],
                 "--threads", t, "--queues", q, "--depth", depth, "--chain", width,
                 "--source-slots", slots // n, "--source-reg-mib", mib // n, "--plan-banks", banks]
        if not linear:
            flags += ["--source-stride", size * stride]
        if repeat:
            flags.append("--repeat-bank")
        if signal:
            flags += ["--exclusive", "--schedule", schedule,
                      "--order-group" if signal == "each" else "--cqe-group", group]
        return list(map(str, flags))

    for size in STEPS:
        for mode, burst in (("batch", 1), ("stream", 2)):
            prefix = f"{mode}-{size}-"
            yield prefix + "stock", read()
            yield prefix + "linear", read(linear=True)
            for tag, slots, mib in (("", 16384, 2048), ("wide-", 131072, 4096), ("large-", 524288, 16384)):
                banks = slots // (ROWS * burst)
                if banks > 64:
                    continue
                for kind in ("repeat", "rotate"):
                    yield prefix + tag + kind, read(slots=slots, mib=mib, banks=banks, repeat=kind == "repeat")
            for stride in (1, 8, 128):
                if stride * size * 16384 <= 8192 << 20:
                    yield prefix + f"stride{stride}", read(stride=stride, mib=8192)
            for policy in ("each", "tail"):
                for cores in (1, 2, 4):
                    if cores < n:
                        continue
                    params = dict(q=2*cores, t=cores, group=4//cores, signal=policy)
                    yield prefix + f"aiv-c{cores}-{policy}", read(schedule="aiv", **params)
                    if burst == 2:
                        yield prefix + f"ring-c{cores}-{policy}", read(**params)
                if n == 1:
                    for budget in ((512, 1024, 8192) if burst == 1 else (512, 1024)):
                        yield prefix + f"aiv-c1-i{budget}-{policy}", read(
                            q=2, t=1, depth=budget, schedule="aiv", group=budget//512, signal=policy)
                yield prefix + f"pull-{policy}", read(t=n, schedule="pull", width=32, group=16, signal=policy)
            if n == 1:
                for q in (1, 2, 4, 8):
                    yield prefix + f"q{q}-t1", read(t=1, q=q)
                yield prefix + "q4-t2", read(t=2)
                for credits in (512, 1024, 1536, 3072, 4096):
                    yield prefix + f"d{credits}", read(depth=credits)
                for chain in (1, 8, 32, 64, 256):
                    yield prefix + f"post{chain}", read(width=chain)
            if burst == 2:
                for chain in (8, 16, 32, 64, 128, 256):
                    yield prefix + f"ordered{chain}", read(width=chain, signal="each", group=256//chain)


if __name__ == "__main__":
    main(cases)
