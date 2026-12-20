#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <new>
#include <tuple>

namespace {
constexpr int kSlots = 513;
constexpr int kRows = 64;
constexpr int kPitch = 37440;
constexpr int kValues = 36864;
constexpr int kValue = 576;
constexpr int kScale = 8;

struct Release {
    void operator()(PyObject *p) const { Py_DECREF(p); }
};
using Object = std::unique_ptr<PyObject, Release>;

struct Entry {
    int key, order, slot;
};
struct Gap {
    int bytes, row;
};
struct Range {
    uint32_t page, src, dst, size;
};
struct Span {
    int64_t src, dst, size;
};
static_assert(sizeof(Range) == 16 && sizeof(Span) == 24);

enum Policy { Exact, ScaleSpan, Adaptive };

struct Planner {
    int dest[kSlots]{};
    Entry items[kSlots];
    Gap gaps[kSlots];
    int bridge[kSlots]{};
    Range ranges[2 * kSlots];
    Span scatter[2 * kSlots];
    int pages = 0, count = 0, unique = 0, nr = 0, ns = 0, total = 0;

    void add(int page, int src, int n)
    {
        if (nr && ranges[nr - 1].page == unsigned(page) &&
            ranges[nr - 1].src + ranges[nr - 1].size == unsigned(src)) {
            ranges[nr - 1].size += n;
        } else {
            ranges[nr++] = {unsigned(page), unsigned(src), unsigned(total), unsigned(n)};
        }
        total += n;
    }

    bool load(PyObject *groups, long capacity)
    {
        Object it(PyObject_GetIter(groups));
        if (!it) return false;
        while (Object group{PyIter_Next(it.get())}) {
            if (!PyTuple_CheckExact(group.get()) || PyTuple_GET_SIZE(group.get()) != 2) {
                PyErr_SetString(PyExc_TypeError, "expected a page number and its rows");
                return false;
            }
            long page = PyLong_AsLong(PyTuple_GET_ITEM(group.get(), 0));
            if (PyErr_Occurred()) return false;
            if (page < 0 || page > pages || page >= kSlots) {
                PyErr_SetString(PyExc_ValueError, "invalid C4 page index");
                return false;
            }
            if (page == pages) ++pages;
            Object pairs(PyObject_GetIter(PyTuple_GET_ITEM(group.get(), 1)));
            if (!pairs) return false;
            while (Object pair{PyIter_Next(pairs.get())}) {
                if (!PyTuple_CheckExact(pair.get())) pair.reset(PySequence_Tuple(pair.get()));
                if (!pair) return false;
                if (PyTuple_GET_SIZE(pair.get()) != 2) {
                    PyErr_SetString(PyExc_ValueError, "expected (row, slot)");
                    return false;
                }
                long r = PyLong_AsLong(PyTuple_GET_ITEM(pair.get(), 0));
                if (PyErr_Occurred()) return false;
                long slot = PyLong_AsLong(PyTuple_GET_ITEM(pair.get(), 1));
                if (PyErr_Occurred()) return false;
                if (r < 0 || r >= kRows || slot < 0 || slot >= kSlots) {
                    PyErr_SetString(PyExc_ValueError, "C4 row or slot out of range");
                    return false;
                }
                if ((slot / kRows) * kPitch + kValues + (slot % kRows + 1) * kScale > capacity) {
                    PyErr_SetString(PyExc_ValueError, "C4 destination exceeds buffer");
                    return false;
                }
                int key = int(page * kRows + r);
                if (dest[slot] == key + 1) continue;
                if (dest[slot]) {
                    PyErr_SetString(PyExc_ValueError, "conflicting C4 destination");
                    return false;
                }
                dest[slot] = key + 1;
                items[count] = {key, count, int(slot)};
                ++count;
            }
            if (PyErr_Occurred()) return false;
        }
        return !PyErr_Occurred();
    }

    void selectGaps(int bps)
    {
        int ng = 0;
        for (int i = 1; i < count; ++i) {
            int a = items[i - 1].key, b = items[i].key;
            if (a / kRows == b / kRows && b > a + 1) gaps[ng++] = {(b - a - 1) * kScale, i};
        }
        std::sort(gaps, gaps + ng,
                  [](Gap a, Gap b) { return std::tie(a.bytes, a.row) < std::tie(b.bytes, b.row); });
        int budget = int(int64_t(unique) * (kValue + kScale) * bps / 10000);
        for (int j = 0; j < ng && gaps[j].bytes <= budget; ++j) {
            bridge[gaps[j].row] = gaps[j].bytes;
            budget -= gaps[j].bytes;
        }
    }

    void plane(int begin, int end, int page, int size, bool span)
    {
        int base = size == kValue ? 0 : kValues;
        int cursor = total;
        for (int i = begin; i < end;) {
            int key = items[i].key, src = base + (key % kRows) * size;
            int gap = base ? bridge[i] : 0;
            int offset = span ? cursor + (key - items[begin].key) * size : total + gap;
            do {
                int slot = items[i++].slot;
                scatter[ns++] = {offset, (slot / kRows) * kPitch + base + (slot % kRows) * size, size};
            } while (i < end && items[i].key == key);
            if (!span) add(page, src - gap, size + gap);
        }
        if (span)
            add(page, base + items[begin].key % kRows * size, (items[end - 1].key - items[begin].key + 1) * size);
    }

    PyObject *build(int policy, int bps)
    {
        std::sort(items, items + count,
                  [](Entry a, Entry b) { return std::tie(a.key, a.order) < std::tie(b.key, b.order); });
        for (int i = 0; i < count; ++i) unique += !i || items[i - 1].key != items[i].key;
        if (policy == Adaptive) selectGaps(bps);
        int visited = 0;
        for (int i = 0; i < count;) {
            int page = items[i].key / kRows, first = i++;
            while (i < count && items[i].key / kRows == page) ++i;
            plane(first, i, page, kValue, false);
            plane(first, i, page, kScale, policy == ScaleSpan);
            ++visited;
        }
        if (!count || visited != pages) {
            PyErr_SetString(PyExc_ValueError, "empty C4 request");
            return nullptr;
        }
        return Py_BuildValue("(y#y#iii)", reinterpret_cast<const char *>(ranges), Py_ssize_t(nr * sizeof(Range)),
                             reinterpret_cast<const char *>(scatter), Py_ssize_t(ns * sizeof(Span)), total,
                             count * (kValue + kScale), unique * (kValue + kScale));
    }
};

PyObject *plan(PyObject *, PyObject *args)
{
    PyObject *groups;
    long capacity;
    int policy, bps;
    if (!PyArg_ParseTuple(args, "Olii", &groups, &capacity, &policy, &bps)) return nullptr;
    if (policy < Exact || policy > Adaptive || bps < 0 || bps > 10000) {
        PyErr_SetString(PyExc_ValueError, "invalid C4 range policy");
        return nullptr;
    }
    std::unique_ptr<Planner> worker(new (std::nothrow) Planner);
    if (!worker) return PyErr_NoMemory();
    if (!worker->load(groups, capacity)) return nullptr;
    return worker->build(policy, bps);
}

PyMethodDef methods[] = {{"plan", plan, METH_VARARGS, "Build a checked C4 transfer and scatter plan."},
                         {nullptr, nullptr, 0, nullptr}};
PyModuleDef module = {
    PyModuleDef_HEAD_INIT, "_hisparse_c4_plan", nullptr, -1, methods, nullptr, nullptr, nullptr, nullptr};
} // namespace

PyMODINIT_FUNC PyInit__hisparse_c4_plan()
{
    return PyModule_Create(&module);
}
