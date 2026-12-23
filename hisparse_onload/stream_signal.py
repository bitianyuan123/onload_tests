"""An ordered CUDA stream write publishes a sequence after its mapped records."""
import ctypes as ct
import os
import torch


class StreamSignal:
    @classmethod
    def configured(cls, alias, library):
        spins = int(os.getenv("HISPARSE_MISS_SIGNAL", "0"))
        return cls(alias, library, spins) if spins else None

    def __init__(self, alias, library, spins):
        from _hisparse_read_plan import wait_signal
        if not 1 <= spins <= 65536:
            raise ValueError("invalid stream signal spin budget")
        self.spins, self.wait_native = spins, wait_signal
        self.storage = torch.zeros(64, pin_memory=True, device="cpu", dtype=torch.int32)
        self.word = self.storage.numpy()
        self.sequence = 0
        self.address = alias(library, self.storage)
        self.publish = ct.CDLL("libcuda.so.1").cuStreamWriteValue32_v2
        self.publish.argtypes = [ct.c_void_p, ct.c_uint64, ct.c_uint32, ct.c_uint32]
        self.publish.restype = ct.c_int

    def record(self, stream):
        self.sequence = self.sequence % 0xffffffff + 1
        error = self.publish(stream.cuda_stream, self.address, self.sequence, 0)
        if error:
            raise RuntimeError(f"cuStreamWriteValue32_v2 failed ({error})")

    def wait(self, counts):
        samples, sleeps = self.wait_native(self.word, self.sequence, self.spins, 2000000)
        counts.update(signal_batches=1, signal_polls=samples, signal_sleeps=sleeps)
