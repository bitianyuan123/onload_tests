#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <algorithm>
#include <cstdint>
#include <memory>
#include <vector>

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

PyObject *plan(PyObject *, PyObject *args) {
    PyObject *raw, *sizes, *factory;
    long long source, destination, maxBytes;
    int sge, fanout;
    if (!PyArg_ParseTuple(args, "OOLLLiiO", &raw, &sizes, &source, &destination,
                          &maxBytes, &sge, &fanout, &factory)) return nullptr;
    try {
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
        auto runs = own(PyTuple_New(spans.size()));
        auto requests = own(PyList_New(0));
        auto segments = own(PyList_New(0));
        Size start = 0, bytes = 0;
        auto flush = [&]() {
            if (!bytes) return;
            check(PyList_GET_SIZE(requests.get()) < 65536, "READ plan exceeds WR budget");
            auto parts = own(PyList_AsTuple(segments.get()));
            auto wr = own(PyObject_CallFunction(factory, "iKOK", 0, (unsigned long long)start,
                                                parts.get(), (unsigned long long)bytes));
            if (PyList_Append(requests.get(), wr.get()) < 0) throw Error{};
            segments = own(PyList_New(0));
            bytes = 0;
        };
        std::size_t i = 0;
        for (auto s : spans) {
            auto entry = own(Py_BuildValue("(KKK)", (unsigned long long)s.dst, (unsigned long long)s.src,
                                           (unsigned long long)s.n));
            PyTuple_SET_ITEM(runs.get(), i++, entry.release());
            while (s.n) {
                if (s.src != start + bytes || bytes == Size(maxBytes) || PyList_GET_SIZE(segments.get()) == sge)
                    flush();
                if (!bytes) start = s.src;
                auto n = std::min(s.n, Size(maxBytes) - bytes);
                auto segment = own(Py_BuildValue("(KK)", (unsigned long long)s.dst, (unsigned long long)n));
                if (PyList_Append(segments.get(), segment.get()) < 0) throw Error{};
                s.src += n;
                s.dst += n;
                s.n -= n;
                bytes += n;
            }
        }
        flush();
        auto result = own(PyList_AsTuple(requests.get()));
        return Py_BuildValue("(OKO)", runs.get(), (unsigned long long)total, result.get());
    } catch (const Error &) {
        return nullptr;
    } catch (const std::bad_alloc &) {
        return PyErr_NoMemory();
    }
}

PyMethodDef methods[] = {{"plan", plan, METH_VARARGS, nullptr}, {nullptr, nullptr, 0, nullptr}};
PyModuleDef module = {PyModuleDef_HEAD_INIT, "_hisparse_read_plan", nullptr, -1, methods};
}

PyMODINIT_FUNC PyInit__hisparse_read_plan() { return PyModule_Create(&module); }
