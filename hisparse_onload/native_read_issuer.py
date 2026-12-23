"""Session-local adapter for the registered A READ ABI."""

import ctypes as C
import os
from threading import local

from .urma_read_queue import RegisteredReadGroup

_workers = local()
_POST = b"hso_urma_post_read_vector_chain"
_POLL = b"hso_urma_poll_many"


def _function(library, name):
    function = getattr(library, name.decode(), None)
    if not isinstance(library, C.CDLL) or not isinstance(function, C._CFuncPtr):
        raise NotImplementedError(f"native READ issuer requires {name.decode()} from the registered URMA library")
    capsule = C.pythonapi.PyCapsule_New
    capsule.argtypes = [C.c_void_p, C.c_char_p, C.c_void_p]
    capsule.restype = C.py_object
    return capsule(C.cast(function, C.c_void_p), name, None)


class NativeIssuer:
    def __init__(self, group, starts, depth, chain, implicit, timing):
        from _hisparse_read_plan import issue

        if not isinstance(group, RegisteredReadGroup):
            raise NotImplementedError("native READ issuer requires registered URMA queues")
        queues = tuple(group._queues.values())
        lib = queues[0]._library
        if chain > group._post_chain or any(q._library is not lib for q in queues):
            raise ValueError("inconsistent native READ group")
        bindings = tuple(getattr(q, "_capsules", (q._capsule,)) for q in queues)
        self._group = group
        self._issue = issue
        self.threaded = os.getenv("HISPARSE_READ_THREAD", "0") == "1"
        self.stats = {}
        self._bindings = bindings, tuple(starts or (0,))
        self._post, self._poll = _function(lib, _POST), _function(lib, _POLL)
        self._limits = min(depth, 65536), chain, len(queues[0]._events), group._spins, implicit, timing

    def _wait(self, seconds):
        self._group._wait_activity(timeout_s=seconds)

    def run(self, requests, first, deadline, live, cqe_error):
        group = self._group
        if group._release_failed or not group._queues:
            raise RuntimeError("native READ group unavailable")
        args = (*self._bindings, requests, self._post, self._poll, first, *self._limits,
                deadline, live, self._wait, cqe_error)
        if self.threaded:
            from _hisparse_read_plan import open_worker, thread_issue
            if not hasattr(_workers, "handle"):
                _workers.handle = open_worker()
            result, queue, wall, cpu = thread_issue(_workers.handle, args, self._limits[-1])
            if self._limits[-1]:
                self.stats.update(thread_queue_ns=queue, thread_wall_ns=wall, thread_cpu_ns=cpu)
        else:
            result = self._issue(*args)
        if group._counts is not None:
            posts, complete, sges = result[3:6]
            polls, nonempty, batches, waits = result[8:12]
            group._counts.update(post_calls=posts, chain_calls=posts, posted_wrs=complete,
                                 posted_sges=sges, poll_calls=polls, empty_polls=polls - nonempty,
                                 completion_batches=batches, completion_events=complete,
                                 activity_waits=waits)
        return result
