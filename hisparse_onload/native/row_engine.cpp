#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include "spans.h"
#include <algorithm>
#include <cstdint>
#include <memory>
#include <cstring>
#include <unordered_map>
#include <vector>

namespace {
using U64 = std::uint64_t;
struct Error {};
struct Drop { void operator()(PyObject *o) const { Py_DECREF(o); } };
using Ref = std::unique_ptr<PyObject, Drop>;

Ref own(PyObject *o) {
    if (!o) throw Error{};
    return Ref(o);
}

void require(bool ok, const char *msg = "invalid row planner input") {
    if (!ok) {
        if (!PyErr_Occurred()) PyErr_SetString(PyExc_ValueError, msg);
        throw Error{};
    }
}

Py_ssize_t count(PyObject *o) {
    if (PyTuple_CheckExact(o)) return PyTuple_GET_SIZE(o);
    require(PyList_CheckExact(o));
    return PyList_GET_SIZE(o);
}

PyObject *at(PyObject *o, Py_ssize_t i) {
    require(i >= 0 && i < count(o));
    return PySequence_Fast_GET_ITEM(o, i);
}

U64 number(PyObject *o) {
    require(PyLong_CheckExact(o));
    auto n = PyLong_AsLongLong(o);
    if (n < 0 || PyErr_Occurred()) {
        PyErr_Clear();
        require(false, "row index out of range");
    }
    return static_cast<U64>(n);
}

PyObject *lookup(PyObject *dict, PyObject *key) {
    require(PyDict_CheckExact(dict));
    auto item = PyDict_GetItemWithError(dict, key);
    if (!item && PyErr_Occurred()) throw Error{};
    return item;
}

void append(PyObject *dict, PyObject *key, PyObject *value) {
    auto list = lookup(dict, key);
    if (!list) {
        auto fresh = own(PyList_New(0));
        require(!PyDict_SetItem(dict, key, fresh.get()));
        list = fresh.get();
    }
    require(!PyList_Append(list, value));
}

struct Segment { U64 src, srcStride, dst, dstStride, size; };
struct Layout {
    U64 sourceRows, rows, bytes, base, bound, buffer;
    std::vector<Segment> segments;
    explicit Layout(PyObject *input)
        : sourceRows(number(at(input, 2))), rows(number(at(input, 3))), bytes(number(at(input, 4))),
          base(number(at(input, 6))), bound(number(at(input, 7))), buffer(number(at(input, 8))) {
        require(rows && bytes && sourceRows);
        auto list = at(input, 5);
        require(count(list) > 0);
        for (Py_ssize_t j = 0; j < count(list); ++j) {
            auto s = at(list, j);
            segments.push_back({number(at(s, 0)), number(at(s, 1)), number(at(s, 2)),
                                number(at(s, 3)), number(at(s, 4))});
        }
    }

    U64 offset(U64 row, const Segment &s) const {
        using Wide = unsigned __int128;
        Wide d = Wide(row / rows) * bytes + Wide(row % rows) * s.dstStride + s.dst;
        require(d + s.size <= bound, "row exceeds bound storage");
        return U64(d);
    }
};

PyObject *plan(PyObject *, PyObject *records) {
    auto consumers = own(PyDict_New());
    std::vector<std::pair<U64, U64>> spans;
    for (Py_ssize_t i = 0; i < count(records); ++i) {
        auto record = at(records, i);
        Layout target(record);
        auto page = at(record, 0), pairs = at(record, 1);
        auto group = own(PyLong_FromSsize_t(i));
        std::unordered_map<U64, U64> seen;
        for (Py_ssize_t j = 0; j < count(pairs); ++j) {
            auto pair = at(pairs, j);
            require(count(pair) == 2);
            U64 src = number(at(pair, 0)), dst = number(at(pair, 1));
            require(src < target.sourceRows, "source row exceeds bound storage");
            auto result = seen.emplace(dst, src);
            if (!result.second) {
                require(result.first->second == src, "distinct sources write the same destination");
                continue;
            }
            for (const auto &s : target.segments) {
                const auto start = target.base + target.offset(dst, s);
                spans.emplace_back(start, start + s.size);
            }
            auto key = own(PyTuple_Pack(2, page, at(pair, 0)));
            auto consumer = own(PyTuple_Pack(2, group.get(), at(pair, 1)));
            append(consumers.get(), key.get(), consumer.get());
        }
    }
    std::sort(spans.begin(), spans.end());
    for (std::size_t i = 1; i < spans.size(); ++i)
        require(spans[i - 1].second <= spans[i].first, "overlapping cache row destinations");
    return consumers.release();
}

void touch(PyObject *key, PyObject *recent, PyObject *hot, Py_ssize_t limit) {
    own(PyObject_CallMethod(recent, "pop", "(OO)", key, Py_None));
    if (!limit) {
        require(!PyObject_SetItem(recent, key, Py_None));
        return;
    }
    require(!PyObject_SetItem(hot, key, Py_None));
    own(PyObject_CallMethod(hot, "move_to_end", "(O)", key));
    if (PyObject_Length(hot) > limit) {
        auto oldest = own(PyObject_CallMethod(hot, "popitem", "(O)", Py_False));
        require(!PyObject_SetItem(recent, at(oldest.get(), 0), Py_None));
    }
}

PyObject *partition(PyObject *, PyObject *args) {
    PyObject *requests, *pages, *recent, *hot;
    Py_ssize_t limit;
    int history;
    if (!PyArg_ParseTuple(args, "O!OOOnp", &PyDict_Type, &requests, &pages, &recent, &hot, &limit, &history))
        return nullptr;
    auto hits = own(PyDict_New()), cold = own(PyDict_New()), pending = own(PyList_New(0));
    PyObject *key, *rows;
    Py_ssize_t pos = 0;
    unsigned long long selected = 0, unique = 0, n = 0, hitBytes = 0, hitUnique = 0, hitRows = 0;
    while (PyDict_Next(requests, &pos, &key, &rows)) {
        auto page = at(key, 0), row = at(key, 1);
        auto group = lookup(pages, page);
        auto slot = group ? lookup(group, row) : nullptr;
        auto width = number(own(PyObject_GetAttrString(page, "width")).get());
        auto size = width * count(rows);
        if (slot) {
            require(!PyDict_SetItem(hits.get(), key, slot));
            touch(key, recent, hot, limit);
            hitRows += count(rows);
            hitUnique += width;
            hitBytes += size;
        } else {
            auto candidate = history ? own(Py_BuildValue("(OK)", key, unique)) : own(Py_NewRef(key));
            require(!PyList_Append(pending.get(), candidate.get()));
            for (Py_ssize_t j = 0; j < count(rows); ++j) {
                auto consumer = at(rows, j);
                auto pair = own(PyTuple_Pack(2, row, at(consumer, 1)));
                append(cold.get(), at(consumer, 0), pair.get());
            }
        }
        n += count(rows);
        unique += width;
        selected += size;
    }
    return Py_BuildValue("(OOO(KKKKKK))", hits.get(), cold.get(), pending.get(),
                         selected, unique, n, hitBytes, hitUnique, hitRows);
}

PyObject *remap(PyObject *, PyObject *args) {
    PyObject *records, *slots, *consumers, *length;
    if (!PyArg_ParseTuple(args, "OO!OO", &records, &PyDict_Type, &slots, &consumers, &length)) return nullptr;
    U64 capacity = number(length);
    std::vector<Layout> layouts;
    for (Py_ssize_t i = 0; i < count(records); ++i) layouts.emplace_back(at(records, i));
    std::unordered_map<U64, std::vector<ByteSpan>> buffers;
    PyObject *key, *value;
    Py_ssize_t pos = 0;
    while (PyDict_Next(slots, &pos, &key, &value)) {
        auto rows = lookup(consumers, key);
        require(rows != nullptr);
        U64 slot = number(value);
        for (Py_ssize_t j = 0; j < count(rows); ++j) {
            auto pair = at(rows, j);
            U64 group = number(at(pair, 0)), row = number(at(pair, 1));
            require(group < layouts.size());
            const auto &layout = layouts[group];
            auto &spans = buffers[layout.buffer];
            for (const auto &s : layout.segments) {
                const unsigned __int128 start = s.src + static_cast<unsigned __int128>(slot) * s.srcStride;
                require(start + s.size <= capacity, "row slot outside registered slab");
                U64 dst = layout.offset(row, s);
                if (!spans.empty() && spans.back().destination + spans.back().size == dst &&
                    spans.back().source + spans.back().size == start) spans.back().size += s.size;
                else spans.push_back({U64(start), dst, s.size});
            }
        }
    }
    auto out = own(PyDict_New());
    for (auto &entry : buffers) {
        auto dst = own(PyLong_FromUnsignedLongLong(entry.first));
        const auto &spans = entry.second;
        auto data = own(PyBytes_FromStringAndSize(reinterpret_cast<const char *>(spans.data()),
                                                 static_cast<Py_ssize_t>(spans.size() * sizeof(ByteSpan))));
        require(!PyDict_SetItem(out.get(), dst.get(), data.get()));
    }
    return out.release();
}

class Buffer {
    Py_buffer view{};
public:
    Buffer(PyObject *o, int flags) {
        if (PyObject_GetBuffer(o, &view, flags) != 0) throw Error{};
    }
    ~Buffer() { PyBuffer_Release(&view); }
    Buffer(const Buffer &) = delete;
    Buffer &operator=(const Buffer &) = delete;
    char *data() const { return static_cast<char *>(view.buf); }
    U64 size() const { return static_cast<U64>(view.len); }
};

// All parts are disjoint by construction. Only adjacent source segments may share a range.
PyObject *unpack(PyObject *, PyObject *args) {
    PyObject *target, *pages;
    if (!PyArg_ParseTuple(args, "OO", &target, &pages)) return nullptr;
    Buffer out(target, PyBUF_WRITABLE);
    U64 moved = 0;
    std::vector<ByteSpan> parts;
    for (Py_ssize_t i = 0; i < count(pages); ++i) {
        auto page = at(pages, i);
        Buffer src(at(page, 0), PyBUF_SIMPLE);
        U64 bound = number(at(page, 1));
        auto ranges = at(page, 2), entries = at(page, 3);
        auto x = reinterpret_cast<std::uintptr_t>(src.data());
        auto y = reinterpret_cast<std::uintptr_t>(out.data());
        require(x <= y ? y - x >= src.size() : x - y >= out.size(), "aliased packed buffers");
        parts.clear();
        for (Py_ssize_t j = 0; j < count(entries); ++j) {
            auto part = at(entries, j);
            parts.push_back({number(at(part, 0)), number(at(part, 1)), number(at(part, 2))});
        }
        std::sort(parts.begin(), parts.end(), [](auto a, auto b) { return a.source < b.source; });
        U64 end = 0, packed = 0;
        std::size_t next = 0;
        for (Py_ssize_t j = 0; j < count(ranges); ++j) {
            auto range = at(ranges, j);
            U64 start = number(at(range, 0)), n = number(at(range, 1));
            require(n && start >= end && start + n <= bound && n <= src.size() - packed,
                    "invalid packed interval or length");
            end = start + n;
            while (start < end) {
                require(next < parts.size(), "missing packed slot");
                auto &part = parts[next++];
                require(part.source == start && part.size && part.size <= end - start &&
                        part.destination + part.size <= out.size(), "invalid packed row target");
                start += part.size;
                part.source = packed;
                packed += part.size;
            }
        }
        require(packed && packed == src.size() && next == parts.size(), "incomplete packed payload");
        for (const auto &part : parts)
            std::memcpy(out.data() + part.destination, src.data() + part.source, part.size);
        moved += packed;
    }
    return PyLong_FromUnsignedLongLong(moved);
}


template<PyCFunction F>
PyObject *checked(PyObject *self, PyObject *args) {
    try { return F(self, args); }
    catch (const Error &) { return nullptr; }
    catch (const std::bad_alloc &) { return PyErr_NoMemory(); }
    catch (...) { return PyErr_Format(PyExc_RuntimeError, "failed to build native row plan"); }
}

PyMethodDef methods[] = {
    {"plan", checked<plan>, METH_O, nullptr},
    {"partition", checked<partition>, METH_VARARGS, nullptr},
    {"unpack", checked<unpack>, METH_VARARGS, nullptr},
    {"remap", checked<remap>, METH_VARARGS, nullptr},
    {nullptr, nullptr, 0, nullptr}
};

PyModuleDef module = {PyModuleDef_HEAD_INIT, "_hisparse_rows", nullptr, -1, methods,
                      nullptr, nullptr, nullptr, nullptr};
}
PyMODINIT_FUNC PyInit__hisparse_rows() {
    auto m = PyModule_Create(&module);
    if (m && PyModule_AddIntConstant(m, "ABI", 1) != 0) {
        Py_DECREF(m);
        return nullptr;
    }
    return m;
}
