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
    Py_ssize_t rows() const {
        auto f = view.format;
        if (f && (*f == '=' || *f == '@')) ++f;
        require(f && *f && !f[1] && std::strchr("bBhHiIlLqQ", *f) && view.ndim == 2 &&
                view.shape[1] == 2 && view.shape[0] >= 0 &&
                (view.itemsize == 1 || view.itemsize == 2 || view.itemsize == 4 || view.itemsize == 8) &&
                static_cast<unsigned __int128>(view.shape[0]) * view.itemsize * 2 == size(),
                "expected contiguous integer pairs");
        return view.shape[0];
    }
    Ref index(Py_ssize_t i) const {
        auto addr = data() + i * view.itemsize;
        U64 value = 0;
        const char fmt = view.format[std::strlen(view.format) - 1];
        switch (view.itemsize) {
        case 1: value = *reinterpret_cast<unsigned char *>(addr); break;
        case 2: { std::uint16_t v; std::memcpy(&v, addr, 2); value = v; break; }
        case 4: { std::uint32_t v; std::memcpy(&v, addr, 4); value = v; break; }
        default: std::memcpy(&value, addr, 8);
        }
        require(value <= INT64_MAX && (!std::strchr("bhilq", fmt) || !(value >> (view.itemsize * 8 - 1))),
                "row index out of range");
        return own(PyLong_FromUnsignedLongLong(value));
    }
};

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
        segments.reserve(count(list));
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
        auto emit = [&](PyObject *source, PyObject *destination) {
            if (!PyLong_CheckExact(source) || !PyLong_CheckExact(destination)) {
                PyErr_SetString(PyExc_TypeError, "expected two integer indices");
                throw Error{};
            }
            U64 src = number(source), dst = number(destination);
            require(src < target.sourceRows, "source row exceeds bound storage");
            auto result = seen.emplace(dst, src);
            if (!result.second) {
                require(result.first->second == src, "distinct sources write the same destination");
                return;
            }
            for (const auto &s : target.segments) {
                const auto start = target.base + target.offset(dst, s);
                spans.emplace_back(start, start + s.size);
            }
            auto key = own(PyTuple_Pack(2, page, source));
            auto consumer = own(PyTuple_Pack(2, group.get(), destination));
            append(consumers.get(), key.get(), consumer.get());
        };
        if (PyList_CheckExact(pairs) || PyTuple_CheckExact(pairs)) {
            for (Py_ssize_t j = 0; j < count(pairs); ++j) {
                auto pair = at(pairs, j);
                if (!PyTuple_CheckExact(pair) && !PyList_CheckExact(pair)) {
                    PyErr_SetString(PyExc_TypeError, "expected a pair");
                    throw Error{};
                }
                require(count(pair) == 2);
                emit(at(pair, 0), at(pair, 1));
            }
        } else {
            Buffer input(pairs, PyBUF_C_CONTIGUOUS | PyBUF_FORMAT);
            auto n = input.rows();
            for (Py_ssize_t j = 0; j < n; ++j) {
                auto source = input.index(2 * j), destination = input.index(2 * j + 1);
                emit(source.get(), destination.get());
            }
        }
    }
    std::sort(spans.begin(), spans.end());
    for (std::size_t i = 1; i < spans.size(); ++i)
        require(spans[i - 1].second <= spans[i].first, "overlapping cache row destinations");
    return consumers.release();
}

void touch(PyObject *key, PyObject *recent, PyObject *hot, PyObject *move, Py_ssize_t limit) {
    if (limit) {
        int found = PyDict_Contains(hot, key);
        if (found < 0) throw Error{};
        if (found) {
            own(PyObject_CallOneArg(move, key));
            return;
        }
    }
    require(!PyObject_DelItem(recent, key));
    if (!limit) {
        require(!PyObject_SetItem(recent, key, Py_None));
        return;
    }
    require(!PyObject_SetItem(hot, key, Py_None));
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
    require(PyDict_Check(hot) && PyDict_Check(recent) && limit >= 0);
    Ref move;
    auto hits = own(PyDict_New()), cold = own(PyDict_New()), pending = own(PyList_New(0));
    PyObject *key, *rows;
    Py_ssize_t pos = 0;
    unsigned long long selected = 0, unique = 0, n = 0, hitBytes = 0, hitUnique = 0, hitRows = 0;
    PyObject *previous = nullptr, *group = nullptr;
    U64 width = 0;
    while (PyDict_Next(requests, &pos, &key, &rows)) {
        auto page = at(key, 0), row = at(key, 1);
        if (previous != page) {
            previous = page;
            group = lookup(pages, page);
            width = number(own(PyObject_GetAttrString(page, "width")).get());
        }
        auto slot = group ? lookup(group, row) : nullptr;
        auto size = width * count(rows);
        if (slot) {
            require(!PyDict_SetItem(hits.get(), key, slot));
            if (!move) move = own(PyObject_GetAttrString(hot, "move_to_end"));
            touch(key, recent, hot, move.get(), limit);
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
    layouts.reserve(count(records));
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

Ref attr(PyObject *obj, const char *key) {
    return own(PyObject_GetAttrString(obj, key));
}

U64 integer(PyObject *obj, const char *key) {
    return number(attr(obj, key).get());
}

PyObject *features(PyObject *, PyObject *args) {
    PyObject *consumers, *hits;
    if (!PyArg_ParseTuple(args, "O!O!", &PyDict_Type, &consumers, &PyDict_Type, &hits)) return nullptr;
    PyObject *key, *rows, *previous = nullptr;
    Py_ssize_t pos = 0;
    Ref layout;
    U64 segments = 0, padded = 0;
    unsigned long long all = 0, cold = 0;
    while (PyDict_Next(consumers, &pos, &key, &rows)) {
        auto page = at(key, 0);
        auto row = number(at(key, 1));
        if (previous != page) {
            previous = page;
            auto current = attr(page, "layout");
            if (layout.get() != current.get()) {
                layout = std::move(current);
                auto list = attr(layout.get(), "segments");
                segments = count(list.get());
                padded = 0;
                for (Py_ssize_t i = 0; i < count(list.get()); ++i) {
                    auto s = at(list.get(), i);
                    padded += integer(s, "stride") != integer(s, "length");
                }
            }
        }
        Ref prev;
        if (row && padded < segments) {
            auto index = own(PyLong_FromUnsignedLongLong(row - 1));
            prev = own(PyTuple_Pack(2, page, index.get()));
        }
        bool adjacent = prev && lookup(consumers, prev.get());
        all += adjacent ? padded : segments;
        if (!lookup(hits, key))
            cold += adjacent && !lookup(hits, prev.get()) ? padded : segments;
    }
    return Py_BuildValue("(KK)", all, cold);
}

PyObject *admit(PyObject *, PyObject *args) {
    PyObject *pending, *history, *origin, *distance, *visits, *capacity;
    if (!PyArg_ParseTuple(args, "OOOOOO", &pending, &history, &origin, &distance, &visits, &capacity))
        return nullptr;
    require(PyDict_Check(history));
    U64 base = number(origin), window = number(distance), threshold = number(visits), limit = number(capacity);
    auto ready = own(PyList_New(0));
    unsigned long long distant = 0;
    PyObject *previous = nullptr;
    U64 width = 0;
    Ref move, pop;
    for (Py_ssize_t i = 0; i < count(pending); ++i) {
        auto record = at(pending, i), key = at(record, 0), page = at(key, 0);
        if (page != previous) {
            width = integer(page, "width");
            previous = page;
        }
        U64 start = base + number(at(record, 1));
        require(start <= INT64_MAX - width, "history position overflow");
        auto old = PyDict_GetItemWithError(history, key);
        if (!old && PyErr_Occurred()) throw Error{};
        bool existed = old != nullptr;
        U64 n = 1;
        if (existed) {
            U64 last = number(at(old, 1));
            require(start >= last, "duplicate or unordered history entry");
            if (window && start - last > window) ++distant;
            else n += number(at(old, 0));
        }
        if (n >= threshold) require(!PyList_Append(ready.get(), key));
        auto seen = own(PyLong_FromUnsignedLongLong(std::min(n, threshold)));
        auto pos = own(PyLong_FromUnsignedLongLong(start + width));
        auto value = own(PyTuple_Pack(2, seen.get(), pos.get()));
        require(!PyObject_SetItem(history, key, value.get()));
        if (existed) {
            if (!move) move = attr(history, "move_to_end");
            own(PyObject_CallOneArg(move.get(), key));
        } else if (U64(PyDict_Size(history)) > limit) {
            if (!pop) pop = attr(history, "popitem");
            own(PyObject_CallOneArg(pop.get(), Py_False));
        }
    }
    return Py_BuildValue("(OK)", ready.get(), distant);
}

// All victims and output slots are validated before withdrawing any resident row.
PyObject *reserve(PyObject *, PyObject *args) {
    PyObject *keys, *pinned, *pages, *recent, *hot, *vacant;
    Py_ssize_t next, limit;
    if (!PyArg_ParseTuple(args, "OOOOOOnn", &keys, &pinned, &pages, &recent, &hot,
                          &vacant, &next, &limit)) return nullptr;
    require(PyList_CheckExact(vacant) && PyDict_CheckExact(pages) && PyDict_Check(recent) &&
            PyDict_Check(hot) && 0 <= next && next <= limit && PyList_GET_SIZE(vacant) <= next);
    auto requested = count(keys);
    auto available = PyList_GET_SIZE(vacant);
    auto need = std::max<Py_ssize_t>(0, requested - (limit - next + available));
    struct Victim { PyObject *queue; Ref key, rows, slot; };
    std::vector<Victim> victims;
    for (auto queue : {recent, hot}) {
        if (!need) break;
        auto it = own(PyObject_GetIter(queue));
        while (need) {
            Ref key(PyIter_Next(it.get()));
            if (!key) {
                if (PyErr_Occurred()) throw Error{};
                break;
            }
            int protect = PySequence_Contains(pinned, key.get());
            if (protect < 0) throw Error{};
            if (protect) continue;
            auto rows = lookup(pages, at(key.get(), 0));
            require(rows != nullptr);
            auto slot = lookup(rows, at(key.get(), 1));
            require(slot != nullptr);
            victims.push_back({queue, std::move(key), Ref(Py_NewRef(rows)), Ref(Py_NewRef(slot))});
            --need;
        }
    }
    if (need) return PyErr_Format(PyExc_BufferError, "not enough unpinned row slots");
    auto out = own(PyDict_New());
    for (Py_ssize_t i = 0; i < requested; ++i) {
        auto key = at(keys, i);
        require(count(key) == 2);
        auto rows = lookup(pages, at(key, 0));
        require(!rows || !lookup(rows, at(key, 1)), "resident row cannot be reserved");
        Ref fresh;
        PyObject *slot;
        if (std::size_t(i) < victims.size()) slot = victims[i].slot.get();
        else if (available) {
            --available;
            slot = PyList_GET_ITEM(vacant, available);
        } else {
            fresh = own(PyLong_FromSsize_t(next++));
            slot = fresh.get();
        }
        require(!PyDict_SetItem(out.get(), key, slot));
    }
    require(PyDict_GET_SIZE(out.get()) == requested, "duplicate row reservation");
    auto result = own(Py_BuildValue("(Onn)", out.get(), next, Py_ssize_t(victims.size())));
    if (available != PyList_GET_SIZE(vacant))
        require(!PyList_SetSlice(vacant, available, PyList_GET_SIZE(vacant), nullptr));
    for (auto &victim : victims) {
        auto key = victim.key.get();
        require(!PyObject_DelItem(victim.queue, key));
        require(!PyDict_DelItem(victim.rows.get(), at(key, 1)));
        if (!PyDict_GET_SIZE(victim.rows.get())) require(!PyDict_DelItem(pages, at(key, 0)));
    }
    return result.release();
}

PyObject *publish(PyObject *, PyObject *args) {
    PyObject *slots, *pages, *recent, *history;
    if (!PyArg_ParseTuple(args, "OOOO", &slots, &pages, &recent, &history)) return nullptr;
    require(PyDict_CheckExact(slots) && PyDict_CheckExact(pages) && PyDict_Check(recent) &&
            PyDict_Check(history));
    PyObject *key, *slot;
    Py_ssize_t pos = 0;
    while (PyDict_Next(slots, &pos, &key, &slot)) {
        auto rows = lookup(pages, at(key, 0));
        require(count(key) == 2 && (!rows || !lookup(rows, at(key, 1))), "resident row cannot be published");
        number(slot);
    }
    pos = 0;
    while (PyDict_Next(slots, &pos, &key, &slot)) {
        auto page = at(key, 0);
        auto rows = lookup(pages, page);
        if (!rows) {
            auto fresh = own(PyDict_New());
            require(!PyDict_SetItem(pages, page, fresh.get()));
            rows = fresh.get();
        }
        require(!PyDict_SetItem(rows, at(key, 1), slot));
        require(!PyObject_SetItem(recent, key, Py_None));
        if (PyDict_Size(history)) {
            int found = PyDict_Contains(history, key);
            if (found < 0) throw Error{};
            if (found) require(!PyObject_DelItem(history, key));
        }
    }
    Py_RETURN_NONE;
}

struct Plane { U64 offset, stride, width; };

std::vector<Plane> planesOf(PyObject *layout) {
    auto segments = attr(layout, "segments");
    std::vector<Plane> result;
    result.reserve(count(segments.get()));
    for (Py_ssize_t i = 0; i < count(segments.get()); ++i) {
        auto s = at(segments.get(), i);
        result.push_back({integer(s, "offset"), integer(s, "stride"), integer(s, "length")});
    }
    require(!result.empty());
    return result;
}

PyObject *transfers(PyObject *, PyObject *args) {
    PyObject *slots, *physical, *stride;
    if (!PyArg_ParseTuple(args, "O!OO", &PyDict_Type, &slots, &stride, &physical)) return nullptr;
    auto pitch = number(stride);
    auto out = own(PyList_New(0));
    if (!PyDict_Size(slots)) return out.release();
    auto planar = physical != Py_None;
    auto planes = planar ? planesOf(physical) : std::vector<Plane>{};
    auto limit = planar ? integer(physical, "page_rows") : U64(INT64_MAX);
    auto layout = Ref{}, ref = Ref{};
    U64 rows = 0;
    std::vector<Plane> src;
    for (std::size_t i = 0; i < (planar ? planes.size() : 1); ++i) {
        Py_ssize_t pos = 0;
        PyObject *key, *value, *previous = nullptr;
        ByteSpan part{};
        auto emit = [&] {
            auto start = own(PyLong_FromUnsignedLongLong(part.source));
            auto target = own(PyLong_FromUnsignedLongLong(part.destination));
            auto n = own(PyLong_FromUnsignedLongLong(part.size));
            auto item = own(PyTuple_Pack(4, ref.get(), start.get(), target.get(), n.get()));
            require(!PyList_Append(out.get(), item.get()));
        };
        while (PyDict_Next(slots, &pos, &key, &value)) {
            auto page = at(key, 0);
            if (previous != page) {
                if (part.size) { emit(); part.size = 0; }
                ref = attr(page, "ref");
                auto current = attr(page, "layout");
                if (current.get() != layout.get()) {
                    layout = std::move(current);
                    src = planesOf(layout.get());
                    rows = integer(layout.get(), "page_rows");
                    if (planar) require(planes.size() == src.size());
                }
                previous = page;
            }
            U64 row = number(at(key, 1)), slot = number(value);
            require(row < rows && slot < limit, "row or slot out of bounds");
            using Wide = unsigned __int128;
            Wide dst = planar ? Wide(slot) * planes[i].stride + planes[i].offset : Wide(slot) * pitch;
            for (std::size_t j = i; j < (planar ? i + 1 : src.size()); ++j) {
                auto &s = src[j];
                Wide start = s.offset + Wide(row) * s.stride;
                require(start + s.width <= INT64_MAX && dst + s.width <= INT64_MAX);
                if (planar) require(s.width == planes[i].width, "cache plane length mismatch");
                else require(dst + s.width <= Wide(slot + 1) * pitch, "row exceeds slot stride");
                if (planar && part.size && start == part.source + part.size &&
                    dst == part.destination + part.size) {
                    part.size += s.width;
                } else {
                    if (part.size) emit();
                    part = {U64(start), U64(dst), s.width};
                }
                dst += s.width;
            }
        }
        if (part.size) emit();
    }
    return out.release();
}

// plan() has rejected overlapping bytes. Only boundary granules can be shared.
struct Edges {
    U64 mask;
    std::unordered_map<U64, bool> writers;
    explicit Edges(PyObject *size) : mask(number(size) - 1) {
        require(mask < INT64_MAX && !(mask & (mask + 1)));
    }
    bool insert(U64 start, U64 length, bool hot) {
        require(length && start <= UINT64_MAX - length);
        for (auto edge : {start & ~mask, (start + length - 1) & ~mask})
            if (writers.emplace(edge, hot).first->second != hot) return false;
        return true;
    }
};

PyObject *separateTargets(PyObject *, PyObject *args) {
    PyObject *records, *consumers, *hits, *granule;
    if (!PyArg_ParseTuple(args, "OO!OO", &records, &PyDict_Type, &consumers, &hits, &granule)) return nullptr;
    Edges edges(granule);
    std::vector<Layout> layouts;
    layouts.reserve(count(records));
    for (Py_ssize_t i = 0; i < count(records); ++i) layouts.emplace_back(at(records, i));
    PyObject *key, *targets;
    Py_ssize_t pos = 0;
    while (PyDict_Next(consumers, &pos, &key, &targets)) {
        bool hot = lookup(hits, key) != nullptr;
        for (Py_ssize_t j = 0; j < count(targets); ++j) {
            auto pair = at(targets, j);
            auto group = number(at(pair, 0)), row = number(at(pair, 1));
            require(group < layouts.size());
            auto &layout = layouts[group];
            for (const auto &s : layout.segments)
                if (!edges.insert(layout.base + layout.offset(row, s), s.size, hot)) Py_RETURN_FALSE;
        }
    }
    Py_RETURN_TRUE;
}

PyObject *separateSlots(PyObject *, PyObject *args) {
    PyObject *hot, *cold, *base, *granule;
    if (!PyArg_ParseTuple(args, "OOOO", &hot, &cold, &base, &granule)) return nullptr;
    Edges edges(granule);
    U64 address = number(base);
    for (bool cached : {true, false}) {
        auto parts = cached ? hot : cold;
        for (Py_ssize_t i = 0; i < count(parts); ++i) {
            auto part = at(parts, i);
            if (!edges.insert(address + number(at(part, 2)), number(at(part, 3)), cached)) Py_RETURN_FALSE;
        }
    }
    Py_RETURN_TRUE;
}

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
    {"features", checked<features>, METH_VARARGS, nullptr},
    {"admit", checked<admit>, METH_VARARGS, nullptr},
    {"reserve", checked<reserve>, METH_VARARGS, nullptr},
    {"publish", checked<publish>, METH_VARARGS, nullptr},
    {"transfers", checked<transfers>, METH_VARARGS, nullptr},
    {"separate_targets", checked<separateTargets>, METH_VARARGS, nullptr},
    {"separate_slots", checked<separateSlots>, METH_VARARGS, nullptr},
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
    if (m && (PyModule_AddIntConstant(m, "ABI", 1) || PyModule_AddIntConstant(m, "PAIR_BUFFER", 1))) {
        Py_DECREF(m);
        return nullptr;
    }
    return m;
}
