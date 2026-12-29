"""Matched per-SQ / per-issuer send-JFC cases. No switch to the private provider."""
from bw10_cases import main, params
from bw12_cases import cases as shapes


def cases(n=1):
    for name, flags in shapes(n):
        if "--schedule" not in flags or flags[flags.index("--schedule")+1] not in ("aiv", "pull"):
            continue
        queues = int(flags[flags.index("--queues")+1])
        threads = int(flags[flags.index("--threads")+1])
        if threads == queues:
            continue
        for mode in ("private", "shared"):
            control = [] if mode == "private" else ["--shared-jfc"]
            yield name + "-" + mode, flags + control
            if name.startswith(("stream-584-aiv-c2-", "stream-656-aiv-c2-", "stream-1968-aiv-c2-")):
                banks = flags.copy()
                banks[banks.index("--source-slots")+1] = str(131072//n)
                banks[banks.index("--source-reg-mib")+1] = str(4096//n)
                banks[banks.index("--plan-banks")+1] = "16"
                yield name + "-rotate-" + mode, banks + control
                yield name + "-repeat-" + mode, banks + ["--repeat-bank"] + control

    for size in (584, 656, 1968):
        for schedule, chain, group in (("aiv", 128, 2), ("pull", 32, 16)):
            for signal in ("each", "tail"):
                for mode in ("batch", "stream"):
                    flags = params(queues=4*n, threads=2*n, depth=2048*n, schedule=schedule, size=size,
                                   signal=signal, group=group, chain=chain, mode=mode)
                    flags += ["--seed", "2027", "--source-slots", str(131072//n)]
                    if mode == "stream":
                        flags += ["--steps", "8192" if size == 1968 else "16384"]
                    name = ("scale" if mode == "stream" else "scale-batch") + f"-{size}-{schedule}-t2-{signal}"
                    yield name + "-private", flags
                    yield name + "-shared", flags + ["--shared-jfc"]


if __name__ == "__main__":
    main(cases)
