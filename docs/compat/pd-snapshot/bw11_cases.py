"""Fixed-footprint, rotation, issue fairness and duration controls for raw H2H READ."""
from bw5_native import check
from bw10_cases import main


def cases(n=1):
    check(n in (1, 2, 4), "use 1, 2 or 4 independent aliases")

    def read(*, size=584, stride=0, offset=0, slots=262144, mib=1024, q=2, t=2, depth=512,
             banks=1, repeat=False, refill=0, rows=8192, chain=128, signal="", group=2,
             schedule="base", batch=False, steps=None, seed=2024):
        cycles = steps or (1024 if batch else 4096*n)
        flags = ["stock", "--threads", t*n, "--queues", q*n, "--depth", depth*q*n,
                 "--bytes", size, "--mode", "batch" if batch else "stream",
                 "--chain", chain, "--rows", rows, "--burst", 1 if batch else 4,
                 "--steps", cycles, "--seed", seed, "--source-slots", slots, "--source-reg-mib", mib,
                 "--source-stride", stride or size, "--source-offset", offset, "--plan-banks", banks,
                 "--refill-posts", refill]
        if repeat:
            flags.append("--repeat-bank")
        if signal:
            flags += ["--exclusive", "--schedule", schedule,
                      "--order-group" if signal == "each" else "--cqe-group", group]
        return list(map(str, flags))

    for rows in (2048, 8192):
        shape = dict(rows=rows, slots=131072//n, mib=512)
        yield f"anchor-{rows}", read(**shape, steps=4096)
        yield f"long-{rows}", read(**shape, steps=4096*n*(8192//rows))
        for signal in ("each", "tail"):
            yield f"long-{rows}-{signal}", read(**shape, steps=4096*n*(8192//rows), signal=signal)
    for queues in (4, 8):
        yield f"fixed-total-{queues}", read(q=queues//n, t=queues//n, steps=16384, slots=131072//n, mib=512)
    for size in (584, 656, 1968):
        yield f"local-{size}", read(size=size, slots=16384, mib=512)
        for repeated in (True, False):
            tag = "repeat" if repeated else "rotate"
            yield f"batch-{tag}-{size}", read(size=size, banks=8*n, repeat=repeated, batch=True)
        for t in (1, 2):
            yield f"dispatch-{size}-t{t}", read(size=size, t=t, slots=131072//n, mib=512, seed=1337)
        for regime, slots in (("compact", 32768//n), ("wide", 131072//n)):
            for mode in ("stream", "batch"):
                yield f"{regime}-{size}-{mode}", read(size=size, slots=slots, mib=512, batch=mode=="batch", seed=1337)
        for control in ("repeat", "rotate"):
            yield f"{control}-{size}", read(size=size, banks=8*n, repeat=control=="repeat")
        for signal in ("each", "tail"):
            yield f"wide-{size}-{signal}", read(size=size, slots=131072//n, mib=512, signal=signal)
    for stride in (584, 640, 768, 1024, 4096):
        for kind in ("fixed", "repeat", "rotate", "batch"):
            yield f"{kind}-s{stride}", read(stride=stride, banks=1 if kind=="fixed" else 8*n,
                                              repeat=kind=="repeat", batch=kind=="batch")
        if stride != 4096:
            for phase in (8, 32, 60):
                yield f"rotate-s{stride}-p{phase}", read(stride=stride, banks=8*n, offset=phase)
    for stride in (584, 640, 1024):
        for kind in ("repeat", "rotate"):
            yield f"full-{kind}-s{stride}", read(rows=65536, steps=2048, stride=stride, slots=(1 << 24)//n,
                                                  mib=16384//n, banks=64, repeat=kind=="repeat")
    for kind in ("repeat", "rotate"):
        yield f"span10-{kind}", read(stride=40960, mib=10240, banks=8*n, repeat=kind=="repeat")
    if n == 1:
        for q in (2, 4, 8):
            for depth in (128, 192, 256, 320, 384, 512, 1024):
                for chain in (64, 128):
                    yield f"knee-q{q}-d{depth}-c{chain}", read(q=q, t=q, depth=depth, chain=chain,
                                                                 slots=131072, mib=512, seed=1337)
    for q in (1, 2, 4, 8):
        for depth in (128, 256, 384, 512, 1024, 2048):
            yield f"sq{q}-d{depth}", read(q=q, t=min(2,q), depth=depth)
        if q > 1:
            for t in (1, 2, 4, 8):
                if t > q:
                    break
                for cap in ((0,) if t==q else (0, 1, 2, 4)):
                    yield f"sq{q}-t{t}-r{cap}", read(q=q, t=t, refill=cap)
    for signal in ("each", "tail"):
        yield f"rotate-pull-control-{signal}", read(banks=8*n, q=4, t=2, chain=32, signal=signal, group=16)
    for mode in ("base", "aiv", "pull"):
        for signal in ("each", "tail"):
            yield f"rotate-{mode}-{signal}", read(banks=8*n, q=4, t=2, schedule=mode, signal=signal,
                                                   group=16 if mode=="pull" else 2,
                                                   chain=32 if mode=="pull" else 128)


if __name__ == "__main__":
    main(cases)
