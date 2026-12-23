#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <algorithm>
#include <cstdint>
#include <memory>
#include <vector>
#include <ctime>
#include <functional>
#include <condition_variable>
#include <thread>
#include <unistd.h>
#include "urma_io.h"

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

Py_ssize_t length(PyObject *seq) {
    if (!PyTuple_CheckExact(seq) && !PyList_CheckExact(seq)) {
        PyErr_SetString(PyExc_NotImplementedError, "use reference planner for this READ sequence");
        throw Error{};
    }
    return PySequence_Fast_GET_SIZE(seq);
}

Size number(PyObject *item) {
    check(!PyBool_Check(item), "expected a READ integer");
    if (!PyLong_CheckExact(item)) {
        PyErr_SetString(PyExc_NotImplementedError, "use reference planner for this READ integer");
        throw Error{};
    }
    auto n = PyLong_AsLongLong(item);
    check(n >= 0 && !PyErr_Occurred(), "READ integer out of range");
    return static_cast<Size>(n);
}

#include "read_issuer.h"
#include "read_worker.h"
#include "joined_plan.h"

struct Span { Size src, dst, n; };

void merge(std::vector<Span> &rows, bool remote) {
    std::stable_sort(rows.begin(), rows.end(), [=](Span a, Span b) {
        return remote ? a.src < b.src : a.dst < b.dst;
    });
    std::size_t used = 0;
    for (auto s : rows) {
        if (used) {
            auto &prev = rows[used - 1];
            check(remote ? prev.src + prev.n <= s.src : prev.dst + prev.n <= s.dst,
                  "overlapping READ spans");
            if (prev.dst + prev.n == s.dst && prev.src + prev.n == s.src) {
                prev.n += s.n;
                continue;
            }
        }
        rows[used++] = s;
    }
    rows.resize(used);
}

// Match _balance: keep adjacent WRs, try largest-first placement, then split the original spans.
bool place(WorkList &work, Size total, unsigned count, bool contiguous, unsigned home) {
    if (count == 1) {
        if (contiguous && home) for (auto &wr : work) wr.rail = home;
        return true;
    }
    if (work.size() < count) return false;
    Size target = (total + count - 1) / count;
    if (contiguous) {
        std::vector<Size> sums(work.size() + 1);
        for (std::size_t i = 0; i < work.size(); ++i) sums[i + 1] = sums[i] + work[i].bytes;
        std::size_t start = 0;
        for (unsigned rail = 0; rail < count; ++rail) {
            auto end = work.size();
            if (rail + 1 < count) {
                Size goal = total * (rail + 1);
                auto last = end - (count - rail - 1);
                end = std::lower_bound(sums.begin() + start + 1, sums.begin() + last,
                                       (goal + count - 1) / count) - sums.begin();
                if (end > start + 1 && (sums[end - 1] + sums[end]) * count >= 2 * goal) --end;
            }
            if (sums[end] - sums[start] > target + target / 8) break;
            for (auto i = start; i < end; ++i) work[i].rail = rail;
            start = end;
        }
        if (start == work.size()) return true;
    }
    if (std::any_of(work.begin(), work.end(), [target](const Work &w) { return w.bytes > target; }))
        return false;
    std::vector<std::pair<Size, unsigned>> loads;
    for (unsigned i = 0; i < count; ++i) loads.emplace_back(0, i);
    std::stable_sort(work.begin(), work.end(), [](const Work &a, const Work &b) { return a.bytes > b.bytes; });
    for (auto &wr : work) {
        std::pop_heap(loads.begin(), loads.end(), std::greater<>());
        auto &slot = loads.back();
        slot.first += wr.bytes;
        if (slot.first > target) return false;
        wr.rail = slot.second;
        std::push_heap(loads.begin(), loads.end(), std::greater<>());
    }
    return true;
}

PyObject *plan(PyObject *, PyObject *args) {
    PyObject *raw, *sizes, *factory;
    long long source, destination, maxBytes;
    int sge, fanout, rails = 1, contiguous = 0, home = 0;
    long long threshold = 1;
    if (!PyArg_ParseTuple(args, "OOLLLiiO|iLii", &raw, &sizes, &source, &destination,
                          &maxBytes, &sge, &fanout, &factory, &rails, &threshold, &contiguous, &home))
        return nullptr;
    try {
        check(rails >= 1 && rails <= 256 && threshold > 0 && home >= 0 && home < rails,
              "invalid READ routing");
        const auto count = length(raw);
        check(count > 0 && count <= 4096 && source > 0 && destination > 0 && maxBytes > 0 &&
              maxBytes < (1LL << 32) && sge > 0 && sge <= 6, "invalid READ limits");
        const bool indexed = sizes != Py_None;
        std::vector<Size> starts;
        if (indexed) {
            const auto n = length(sizes);
            check(n > 0 && n <= 64, "invalid READ extent count");
            Size base = 0;
            for (Py_ssize_t i = 0; i < n; ++i) {
                starts.push_back(base);
                Size size = number(PySequence_Fast_GET_ITEM(sizes, i));
                check(size && base + size <= Size(source), "invalid READ extent");
                base += size + 1;
            }
            check(base - 1 == Size(source), "incorrect READ virtual size");
        }
        std::vector<Span> spans;
        spans.reserve(count);
        Size total = 0;
        for (Py_ssize_t i = 0; i < count; ++i) {
            auto row = PySequence_Fast_GET_ITEM(raw, i);
            check(length(row) == 3 + indexed, "incorrect READ dimensions");
            auto values = PySequence_Fast_ITEMS(row);
            Size base = 0, bound = source;
            if (indexed) {
                auto index = number(*values++);
                check(index < starts.size(), "unknown READ extent");
                base = starts[index];
                bound = number(PySequence_Fast_GET_ITEM(sizes, index));
            }
            Size src = number(values[0]), dst = number(values[1]), n = number(values[2]);
            check(n && src + n <= bound && dst + n <= Size(destination), "READ outside registered extent");
            total += n;
            check(total <= Size(maxBytes) * 65536, "READ plan exceeds WR budget");
            spans.push_back({base + src, dst, n});
        }
        merge(spans, false);
        if (fanout) {
            std::stable_sort(spans.begin(), spans.end(), [](Span a, Span b) { return a.src < b.src; });
        } else {
            merge(spans, true);
        }
        bool packed = factory == Py_None;
        auto runs = own(PyTuple_New(packed ? 0 : spans.size()));
        auto requests = own(PyList_New(0));
        auto work = std::make_unique<WorkList>();
        if (packed) work->reserve(spans.size());
        Work wr{};
        auto flush = [&]() {
            if (!wr.bytes) return;
            if (packed) {
                check(work->size() < 65536, "READ plan exceeds WR budget");
                work->push_back(wr);
            } else {
                check(PyList_GET_SIZE(requests.get()) < 65536, "READ plan exceeds WR budget");
                auto parts = own(PyTuple_New(wr.count));
                for (unsigned j = 0; j < wr.count; ++j) {
                    auto part = own(Py_BuildValue("(KK)", (unsigned long long)wr.ranges[j].offset,
                                                   (unsigned long long)wr.ranges[j].length));
                    PyTuple_SET_ITEM(parts.get(), j, part.release());
                }
                auto item = own(PyObject_CallFunction(factory, "iKOK", 0, (unsigned long long)wr.remote,
                                                       parts.get(), (unsigned long long)wr.bytes));
                if (PyList_Append(requests.get(), item.get()) < 0) throw Error{};
            }
            wr.count = wr.bytes = 0;
        };
        auto append = [&](Span s) {
            while (s.n) {
                if (s.src != wr.remote + wr.bytes || wr.bytes == Size(maxBytes) || wr.count == unsigned(sge))
                    flush();
                if (!wr.bytes) wr.remote = s.src;
                auto n = std::min(s.n, Size(maxBytes) - wr.bytes);
                wr.ranges[wr.count++] = {s.dst, n};
                s.src += n;
                s.dst += n;
                s.n -= n;
                wr.bytes += n;
            }
        };
        std::size_t i = 0;
        for (auto s : spans) {
            if (!packed) {
                auto entry = own(Py_BuildValue("(KKK)", (unsigned long long)s.dst, (unsigned long long)s.src,
                                               (unsigned long long)s.n));
                PyTuple_SET_ITEM(runs.get(), i++, entry.release());
            }
            append(s);
        }
        flush();
        if (packed) {
            unsigned lanes = total < Size(threshold) ? 1 : std::min(total, Size(rails));
            if (!place(*work, total, lanes, contiguous, home)) {
                work->clear();
                Size room = total / lanes + (total % lanes != 0);
                for (auto s : spans) {
                    while (s.n) {
                        auto n = std::min(s.n, room);
                        append({s.src, s.dst, n});
                        s.src += n;
                        s.dst += n;
                        s.n -= n;
                        room -= n;
                        if (!room) {
                            flush();
                            ++wr.rail;
                            room = total / lanes + (wr.rail < total % lanes);
                        }
                    }
                }
            }
            auto count = Py_ssize_t(work->size());
            auto capsule = own(PyCapsule_New(work.get(), planName, dropPlan));
            work.release();
            return Py_BuildValue("(nKO)", count, (unsigned long long)total, capsule.get());
        }
        auto result = own(PyList_AsTuple(requests.get()));
        return Py_BuildValue("(OKO)", runs.get(), (unsigned long long)total, result.get());
    } catch (const Error &) {
        return nullptr;
    } catch (const std::bad_alloc &) {
        return PyErr_NoMemory();
    }
}

Ref groupRecords(const char *bytes, Py_ssize_t size, int pageRows, int history, int hot) {
    auto pages = own(PyDict_New());
    auto journal = own(PyList_New(0));
    for (Py_ssize_t i = 0; i < size; i += 8) {
        int32_t row, slot;
        memcpy(&row, bytes + i, 4);
        memcpy(&slot, bytes + i + 4, 4);
        check(row >= 0 && slot >= 0 && slot < hot, "invalid compact queue pair");
        PyObject *group = journal.get();
        if (row < history) {
            auto key = own(PyLong_FromLong(row / pageRows));
            group = PyDict_GetItemWithError(pages.get(), key.get());
            if (!group) {
                if (PyErr_Occurred()) throw Error{};
                auto list = own(PyList_New(0));
                if (PyDict_SetItem(pages.get(), key.get(), list.get()) < 0) throw Error{};
                group = list.get();
            }
            row %= pageRows;
        }
        auto pair = own(Py_BuildValue("(ii)", row, slot));
        if (PyList_Append(group, pair.get()) < 0) throw Error{};
    }
    return own(PyTuple_Pack(2, pages.get(), journal.get()));
}

PyObject *splitBatch(PyObject *, PyObject *args) {
    Py_buffer data{};
    int pitch, width, hot, pageRows;
    PyObject *bound;
    if (!PyArg_ParseTuple(args, "y*iiiiO", &data, &pitch, &width, &hot, &pageRows, &bound)) return nullptr;
    struct Release { Py_buffer *p; ~Release() { PyBuffer_Release(p); } } release{&data};
    try {
        auto b = length(bound);
        check(b && pitch > width && pitch <= 65552 && width > 0 && width <= 65536 && hot > 0 &&
              pageRows > 0 && data.len > 0 && data.len % (8 * pitch) == 0 && data.len / (8 * pitch) == b,
              "invalid batch geometry");
        auto result = own(PyList_New(b));
        auto base = static_cast<const char *>(data.buf);
        Py_ssize_t empty = 0, total = 0;
        for (Py_ssize_t i = 0; i < b; ++i) {
            auto p = base + i * 8 * pitch;
            int32_t header[2];
            memcpy(header, p, 8);
            int n = header[0];
            check(header[1] == 0 && n >= 0 && n <= std::min(hot, width), "invalid or conflicting device miss plan");
            Size history = number(PySequence_Fast_GET_ITEM(bound, i));
            check(history <= INT_MAX, "invalid history length");
            auto groups = groupRecords(p + 8, n * 8, pageRows, int(history), hot);
            auto item = own(Py_BuildValue("(iOO)", n, PyTuple_GET_ITEM(groups.get(), 0), PyTuple_GET_ITEM(groups.get(), 1)));
            PyList_SET_ITEM(result.get(), i, item.release());
            total += n;
            empty += !n;
        }
        return Py_BuildValue("(Onn)", result.get(), total, empty);
    } catch (const Error &) { return nullptr; }
}

PyObject *splitMisses(PyObject *, PyObject *args) {
    Py_buffer data{};
    int pageRows, history;
    if (!PyArg_ParseTuple(args, "y*ii", &data, &pageRows, &history)) return nullptr;
    struct Release {
        Py_buffer *buffer;
        ~Release() { PyBuffer_Release(buffer); }
    } release{&data};
    try {
        check(pageRows > 0 && history >= 0 && data.len % 8 == 0 && data.len <= 65536 * 8,
              "invalid compact queue buffer");
        return groupRecords(static_cast<const char *>(data.buf), data.len, pageRows, history, INT_MAX).release();
    } catch (const Error &) {
        return nullptr;
    }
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
    {"split_batch", splitBatch, METH_VARARGS, nullptr},
    {"split_misses", splitMisses, METH_VARARGS, nullptr},
    {"open_worker", openWorker, METH_NOARGS, nullptr},
    {"thread_issue", threadIssue, METH_VARARGS, nullptr},
    {"issue", issue, METH_VARARGS, nullptr},
    {"plan", plan, METH_VARARGS, nullptr},
    {"joined_plan", joined_plan, METH_VARARGS, nullptr},
    {nullptr, nullptr, 0, nullptr}
};
PyModuleDef module = {PyModuleDef_HEAD_INIT, "_hisparse_read_plan", nullptr, -1, methods};
}

PyMODINIT_FUNC PyInit__hisparse_read_plan() { return PyModule_Create(&module); }
