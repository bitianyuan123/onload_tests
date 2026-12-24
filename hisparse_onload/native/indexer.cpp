#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <cstdint>
#include <ctime>
#include <cstring>
#include <memory>

namespace {
using Size = std::uint64_t;
struct Error {};
struct Drop { void operator()(PyObject *o) const { Py_DECREF(o); } };
using Ref = std::unique_ptr<PyObject, Drop>;

Ref own(PyObject *o) {
    if (!o) throw Error{};
    return Ref(o);
}

void check(bool ok, const char *message) {
    if (!ok) {
        PyErr_SetString(PyExc_ValueError, message);
        throw Error{};
    }
}

struct ReleaseGIL {
    PyThreadState *thread = PyEval_SaveThread();
    ~ReleaseGIL() { PyEval_RestoreThread(thread); }
};

Size clockNs() {
    timespec now{};
    clock_gettime(CLOCK_MONOTONIC, &now);
    return Size(now.tv_sec) * 1000000000 + now.tv_nsec;
}

PyObject *waitSignal(PyObject *, PyObject *args) {
    Py_buffer view{};
    long long expected;
    int spins, timeout;
    if (!PyArg_ParseTuple(args, "y*Lii", &view, &expected, &spins, &timeout)) return nullptr;
    struct Release { Py_buffer *p; ~Release() { PyBuffer_Release(p); } } release{&view};
    auto *word = static_cast<const uint32_t *>(view.buf);
    if (view.len < 4 || reinterpret_cast<uintptr_t>(word) % alignof(uint32_t) ||
        expected <= 0 || expected > UINT32_MAX || spins < 1 || spins > 65536 ||
        timeout < 1 || timeout > 10000000) {
        PyErr_SetString(PyExc_ValueError, "invalid stream completion word or wait budget");
        return nullptr;
    }
    Size polls = 1, sleeps = 0;
    if (__atomic_load_n(word, __ATOMIC_ACQUIRE) != expected) {
        bool expired = false;
        {
            ReleaseGIL allow;
            Size deadline = clockNs() + Size(timeout) * 1000;
            for (;;) {
                ++polls;
                if (__atomic_load_n(word, __ATOMIC_ACQUIRE) == expected) break;
                if (polls > unsigned(spins) || (polls & 63) == 0) {
                    if (clockNs() >= deadline) { expired = true; break; }
                }
                if (polls > unsigned(spins)) {
                    timespec interval{0, 5000};
                    nanosleep(&interval, nullptr);
                    ++sleeps;
                } else {
#if defined(__aarch64__)
                    __asm__ volatile("yield");
#elif defined(__x86_64__)
                    __builtin_ia32_pause();
#endif
                }
            }
        }
        if (expired) {
            PyErr_SetString(PyExc_TimeoutError, "GPU miss publication timed out");
            return nullptr;
        }
    }
    return Py_BuildValue("(KK)", (unsigned long long)polls, (unsigned long long)sleeps);
}

PyObject *indexRows(PyObject *, PyObject *args) {
    Py_buffer data{};
    int pitch, width, grouped;
    if (!PyArg_ParseTuple(args, "y*iip", &data, &pitch, &width, &grouped)) return nullptr;
    struct Release { Py_buffer *b; ~Release() { PyBuffer_Release(b); } } release{&data};
    try {
        check(width > 0 && width <= 65536 && pitch > width && pitch <= 65544 &&
              data.len > 0 && data.len % (16 * pitch) == 0, "invalid indexer mailbox");
        auto out = own(PyList_New(0));
        auto p = static_cast<const char *>(data.buf);
        Py_ssize_t total = 0;
        for (Py_ssize_t i = 0; i < data.len; i += 16 * pitch) {
            long long header[2];
            memcpy(header, p + i, 16);
            if (header[0] == -2) {
                PyErr_SetString(PyExc_IndexError, "invalid request index");
                throw Error{};
            }
            check(header[0] >= 0 && header[0] <= width, "invalid indexer count");
            auto batch = grouped ? own(PyList_New(header[0])) : Ref{};
            for (long long j = 0; j < header[0]; ++j) {
                long long pair[2];
                memcpy(pair, p + i + (j + 1) * 16, 16);
                if (grouped) {
                    auto row = own(Py_BuildValue("(LL)", pair[0], pair[1]));
                    PyList_SET_ITEM(batch.get(), j, row.release());
                } else {
                    auto row = own(Py_BuildValue("(LLL)", header[1], pair[0], pair[1]));
                    if (PyList_Append(out.get(), row.get()) < 0) throw Error{};
                }
            }
            if (grouped && PyList_Append(out.get(), batch.get()) < 0) throw Error{};
            total += header[0];
        }
        return Py_BuildValue("(On)", out.get(), total);
    } catch (const Error &) { return nullptr; }
}

PyMethodDef methods[] = {
    {"wait_signal", waitSignal, METH_VARARGS, nullptr},
    {"index_rows", indexRows, METH_VARARGS, nullptr},
    {nullptr, nullptr, 0, nullptr}
};
PyModuleDef module = {PyModuleDef_HEAD_INIT, "_hisparse_indexer", nullptr, -1, methods};
}

PyMODINIT_FUNC PyInit__hisparse_indexer() { return PyModule_Create(&module); }
