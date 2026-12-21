#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <vector>

namespace {
constexpr int Banks = 16, MaxRows = 513, Value = 576, Scale = 8, Width = Value + Scale, ScaleBase = 64 * Value;
constexpr const char *Capsule = "hisparse.c4.rows";

struct Range { uint32_t page, source, dest, size; };
struct Span { int64_t source, dest, size; };
static_assert(sizeof(Range) == 16 && sizeof(Span) == 24);

struct Buffer {
    Py_buffer view{};
    ~Buffer() { if (view.obj) PyBuffer_Release(&view); }
    bool get(PyObject *o, bool write = false) {
        return PyObject_GetBuffer(o, &view, write ? PyBUF_WRITABLE : PyBUF_SIMPLE) == 0;
    }
};

struct Origin { int page, row, value, scale; };
struct Shape {
    std::vector<Range> ranges;
    std::vector<Origin> rows;
};
struct Entry {
    int page = -1, row = -1, prev = -1, next = -1, value = 0, scale = 0;
    int position[2] = {-1, -1};
    uint64_t generation[2]{};
    unsigned held = 0;
    bool protected_ = false;
};
struct Page {
    int slot[64];
    uint64_t seen = 0, epoch = 0;
    Page() { std::fill_n(slot, 64, -1); }
};
struct Queue { int first = -1, last = -1, size = 0; };
struct Action {
    int index, value, scale;
    bool hit, retained;
};
struct Scratch {
    int first = 0, end = 0, extent = 0;
    uint64_t recent = 0;
};

struct Cache {
    int base, window, windows, protection, threshold;
    bool mapped, direct, packed, templates, reuse;
    std::vector<Entry> slots;
    std::vector<Page> pages;
    std::vector<int> free;
    Queue queues[2];
    int unused = 0, peak = 0;
    uint64_t inserted = 0, evicted = 0, invalidated = 0, epoch = 0;
    std::array<int, MaxRows> holds[2];
    int held[2]{};
    Scratch scratch[2][Banks];
    int bank = 0;
    Shape shapes[8];
    int nextShape = 0;
    int pageIds[MaxRows], sourcePages[MaxRows];
    Origin rows[MaxRows];
    Action actions[MaxRows];
    Range ranges[2 * MaxRows];
    Span spans[2 * MaxRows];
    int count = 0, numSources = 0, nr = 0, pending = -1, cold = 0, admitted = 0, offset = 0;
    bool placed = false, cached = false;
    int reused = 0;

    Cache(int capacity, int b, int w, int n, int hits, int flags)
        : base(b), window(w), windows(n), protection(flags & 1 ? capacity * 3 / 4 : 0), threshold(hits),
          mapped(flags & 2), direct(flags & 4), packed(flags & 8), templates(flags & 16),
          reuse(!mapped && (flags & 32)), slots(capacity)
    {
        free.reserve(capacity);
        for (int i = 0; i < capacity; ++i) {
            slots[i].value = i * Width;
            slots[i].scale = i * Width + Value;
        }
    }

    void unlink(int i) {
        Entry &e = slots[i];
        Queue &q = queues[e.protected_];
        if (e.prev < 0) q.first = e.next;
        else slots[e.prev].next = e.next;
        if (e.next < 0) q.last = e.prev;
        else slots[e.next].prev = e.prev;
        --q.size;
    }

    void append(int i, bool protect) {
        Entry &e = slots[i];
        Queue &q = queues[protect];
        e.prev = q.last;
        e.next = -1;
        e.protected_ = protect;
        if (q.last < 0) q.first = i;
        else slots[q.last].next = i;
        q.last = i;
        ++q.size;
    }

    void touch(int i) {
        unlink(i);
        append(i, protection > 0);
        if (queues[1].size > protection) {
            int old = queues[1].first;
            unlink(old);
            append(old, false);
        }
    }

    void hold(int i) {
        slots[i].held |= 1u << pending;
        holds[pending][held[pending]++] = i;
    }

    void release(int id) {
        while (held[id]) slots[holds[id][--held[id]]].held &= ~(1u << id);
    }

    int take(int &victim, bool fresh) {
        if (!fresh && !free.empty()) {
            int i = free.back();
            free.pop_back();
            return i;
        }
        if (unused < int(slots.size())) return unused++;
        while (victim >= 0 && slots[victim].held) victim = slots[victim].next;
        if (victim < 0) return -1;
        int i = victim;
        Entry &e = slots[i];
        victim = e.next;
        pages[e.page].slot[e.row] = -1;
        unlink(i);
        e.page = -1;
        ++evicted;
        return i;
    }

    bool decode(const Range *input, int size, int np) {
        count = 0;
        cached = false;
        if (templates) {
            for (auto &shape : shapes) {
                if (int(shape.ranges.size()) == size && !std::memcmp(input, shape.ranges.data(), sizeof(Range) * size)
                    && !shape.rows.empty() && shape.rows.back().page + 1 == np) {
                    count = int(shape.rows.size());
                    std::copy(shape.rows.begin(), shape.rows.end(), rows);
                    cached = true;
                    return true;
                }
            }
        }
        int page = -1, position = 0, scales = 0, last = -1;
        for (int j = 0; j < size; ++j) {
            Range r = input[j];
            if (r.page >= unsigned(np) || !r.size || r.source >= 64 * Width ||
                r.size > 64 * Width - r.source || r.dest != unsigned(position)) return false;
            if (int(r.page) != page) {
                if (int(r.page) != page + 1 || scales != count) return false;
                ++page;
                last = -1;
            }
            while (r.size) {
                if (r.source < ScaleBase) {
                    int row = r.source / Value;
                    if (row <= last || r.source % Value || r.size < Value || count == MaxRows ||
                        (last >= 0 && rows[count - 1].scale >= 0)) return false;
                    rows[count++] = {page, row, position, -1};
                    last = row;
                    position += Value;
                    r.source += Value;
                    r.size -= Value;
                } else {
                    if (scales == count || r.size < Scale ||
                        r.source != unsigned(ScaleBase + rows[scales].row * Scale)) return false;
                    rows[scales++].scale = position;
                    position += Scale;
                    r.source += Scale;
                    r.size -= Scale;
                }
            }
        }
        if (!count || scales != count || page + 1 != np) return false;
        if (templates) {
            Shape &shape = shapes[nextShape++ % 8];
            shape.ranges.clear();
            shape.rows.assign(rows, rows + count);
            shape.ranges.assign(input, input + size);
            nextShape %= 8;
        }
        return true;
    }

    // Use spare space inside each consumer's window for alternating working sets.
    int chooseBank(int id, int bytes) {
        bank = 0;
        if (!reuse) return 0;
        int stride = window / (8 * Banks) * 8, width = 1;
        while (width < Banks && width * stride < bytes) width *= 2;
        auto &regions = scratch[id];
        int score[Banks]{};
        for (int j = 0; j < count; ++j) {
            auto &a = actions[j];
            if (!a.hit) continue;
            auto &e = slots[a.index];
            int prev = e.position[id];
            if (prev < 0) continue;
            int b = prev / MaxRows, pos = prev % MaxRows;
            auto &s = regions[b];
            if (pos >= cold && pos < count && pos >= s.first && pos < s.end && e.generation[id] == s.recent)
                ++score[b];
        }
        if (!cold && width < Banks) {
            bank = width;
            for (int b = 2 * width; b < Banks; b += width)
                if (regions[b].recent < regions[bank].recent) bank = b;
        }
        for (int b = 0; b < Banks; b += width)
            if (score[b] > score[bank]) bank = b;
        // Changing the tile size can overlap several old payloads or their descriptors.
        for (int b = 0; b < bank + width; ++b)
            if (b != bank && b + regions[b].extent > bank) regions[b] = {};
        regions[bank].extent = width;
        return bank * stride;
    }

    void select(int id, int bytes) {
        pending = id;
        cold = admitted = 0;
        int eligible = 0;
        reused = 0;
        for (int j = 0; j < count; ++j) {
            const auto &r = rows[j];
            int page = pageIds[r.page];
            Page &p = pages[page];
            int i = p.slot[r.row];
            actions[j] = {i, -1, -1, i >= 0, false};
            if (i >= 0) {
                hold(i);
                touch(i);
            } else {
                auto bit = uint64_t(1) << r.row;
                ++cold;
                if (threshold == 1 || (p.seen & bit)) ++eligible;
                else {
                    p.seen |= bit;
                    actions[j].index = -2;
                }
            }
        }
        int shift = chooseBank(id, bytes);
        Scratch &prior = scratch[id][bank];
        // Keep surviving hot rows in place, even if the current plan orders them differently.
        if (reuse && !mapped) {
            std::array<bool, MaxRows> occupied{};
            int start = std::max(cold, prior.first), end = std::min(count, prior.end);
            for (int j = 0; j < count; ++j) {
                auto &a = actions[j];
                if (!a.hit) continue;
                int pos = slots[a.index].position[id] - bank * MaxRows;
                if (pos < start || pos >= end || slots[a.index].generation[id] != prior.recent) continue;
                a.retained = occupied[pos] = true;
                a.value = pos * Width;
                ++reused;
            }
            int next = cold;
            for (int j = 0; j < count; ++j) {
                auto &a = actions[j];
                if (!a.hit || a.retained) continue;
                while (occupied[next]) ++next;
                a.value = next++ * Width;
            }
        }
        prior.end = 0;
        int victim = queues[0].first, first = -1;
        bool fresh = direct && packed && eligible == cold && unused + cold <= int(slots.size());
        bool contiguous = true;
        for (int j = 0; j < count; ++j) {
            auto &a = actions[j];
            if (a.index != -1) continue;
            int i = take(victim, fresh);
            if (i < 0) break;
            if (!admitted) first = i;
            contiguous &= i == first + admitted;
            ++admitted;
            a.index = i;
        }
        placed = cold && direct && admitted == cold && contiguous;
        // Only whole prior runs may be repacked. Other rows may still use either plane.
        if (placed && packed)
            placed = slots[first].value == first * Width &&
                     slots[first + cold - 1].scale + Scale == (first + cold) * Width;
        offset = placed ? base + first * Width : id * window + shift;
    }

    void add(int source, int &dst, int bytes) {
        if (nr && ranges[nr - 1].page == unsigned(numSources - 1) &&
            ranges[nr - 1].source + ranges[nr - 1].size == unsigned(source)) {
            ranges[nr - 1].size += bytes;
        } else {
            ranges[nr++] = {unsigned(numSources - 1), unsigned(source), unsigned(dst), unsigned(bytes)};
        }
        dst += bytes;
    }

    void plan() {
        int pos = 0, hot = cold * Width;
        numSources = nr = 0;
        for (int start = 0, end; start < count; start = end) {
            bool active = false;
            end = start;
            while (end < count && rows[end].page == rows[start].page) {
                int j = end++;
                auto &a = actions[j];
                if (a.hit) {
                    if (mapped) {
                        a.value = base + slots[a.index].value;
                        a.scale = base + slots[a.index].scale;
                    } else {
                        if (!reuse) a.value = hot;
                        a.scale = a.value + Value;
                        hot += Width;
                    }
                    continue;
                }
                if (!active) {
                    active = true;
                    sourcePages[numSources++] = rows[j].page;
                }
                a.value = pos;
                add(rows[j].row * Value, pos, Value);
                if (placed && !packed) {
                    a.scale = pos;
                    add(ScaleBase + rows[j].row * Scale, pos, Scale);
                }
            }
            if (placed && !packed) continue;
            for (int j = start; j < end; ++j) {
                if (actions[j].hit) continue;
                actions[j].scale = pos;
                add(ScaleBase + rows[j].row * Scale, pos, Scale);
            }
        }
    }

    bool remap(int n, Span *out, bool split, int &hot) {
        int k = 0, last = n;
        for (int start = 0, end; start < count; start = end) {
            end = start + 1;
            while (end < count && rows[end].page == rows[start].page) ++end;
            for (int plane = 0; plane < 2; ++plane) {
                for (int j = start; j < end; ++j) {
                    const auto &r = rows[j];
                    const auto &a = actions[j];
                    int old = plane ? r.scale : r.value, bytes = plane ? Scale : Value;
                    int src = (plane ? a.scale : a.value) + (mapped && !a.hit ? offset : 0);
                    if (k >= n || spans[k].source != old) return false;
                    do {
                        if (spans[k].size != bytes) return false;
                        spans[k].source = src;
                        if (out) {
                            int dest = !split ? k : a.hit ? hot++ : --last;
                            out[dest] = spans[k];
                        }
                        ++k;
                    } while (k < n && spans[k].source == old);
                }
            }
        }
        if (split && k == n) std::reverse(out + last, out + n);
        return k == n;
    }

    void cancel() {
        if (pending < 0) return;
        for (int j = count; j-- > 0;) {
            auto &a = actions[j];
            if (!a.hit && a.index >= 0) free.push_back(a.index);
        }
        for (auto &s : scratch[pending]) s.end = 0;
        release(pending);
        pending = -1;
    }

    void commit(char *slab) {
        char *cache = slab + base, *buf = slab + offset;
        Scratch &prior = scratch[pending][bank];
        for (int j = 0; j < count; ++j) {
            const auto &a = actions[j];
            if (a.index < 0) continue;
            Entry &e = slots[a.index];
            const auto &r = rows[j];
            if (a.hit) {
                if (mapped) continue;
                if (reuse) {
                    e.position[pending] = bank * MaxRows + a.value / Width;
                    e.generation[pending] = epoch;
                    if (a.retained) continue;
                }
                if (e.scale == e.value + Value)
                    std::memcpy(buf + a.value, cache + e.value, Width);
                else {
                    std::memcpy(buf + a.value, cache + e.value, Value);
                    std::memcpy(buf + a.scale, cache + e.scale, Scale);
                }
                continue;
            }
            if (placed) {
                e.value = offset - base + a.value;
                e.scale = offset - base + a.scale;
                hold(a.index);
            } else {
                std::memcpy(cache + e.value, buf + a.value, Value);
                std::memcpy(cache + e.scale, buf + a.scale, Scale);
            }
            e.position[0] = e.position[1] = -1;
            e.page = pageIds[r.page];
            e.row = r.row;
            pages[e.page].slot[e.row] = a.index;
            pages[e.page].seen &= ~(uint64_t(1) << e.row);
            append(a.index, false);
        }
        if (reuse && !mapped) {
            prior.recent = epoch;
            prior.first = cold;
            prior.end = count;
        }
        inserted += admitted;
        peak = std::max(peak, queues[0].size + queues[1].size);
        if (!mapped) release(pending);
        pending = -1;
    }
};


Cache *get(PyObject *obj) {
    return static_cast<Cache *>(PyCapsule_GetPointer(obj, Capsule));
}

PyObject *invalid(const char *message) {
    PyErr_SetString(PyExc_ValueError, message);
    return nullptr;
}

PyObject *create(PyObject *, PyObject *args) {
    int n, base, window, windows, threshold, flags;
    if (!PyArg_ParseTuple(args, "iiiiii", &n, &base, &window, &windows, &threshold, &flags)) return nullptr;
    if (n < 1 || windows < 1 || windows > 2 || window < Width || int64_t(window) * windows > base ||
        int64_t(n) * Width + base > (1 << 30) || threshold < 1 || threshold > 2 ||
        flags < 0 || flags > 63 || ((flags & 4) && !(flags & 2))) return invalid("invalid C4 row budget");
    try {
        auto c = std::make_unique<Cache>(n, base, window, windows, threshold, flags);
        auto result = PyCapsule_New(c.get(), Capsule, [](PyObject *obj) { delete get(obj); });
        if (result) c.release();
        return result;
    } catch (const std::bad_alloc &) {
        return PyErr_NoMemory();
    }
}

template<bool Into>
PyObject *prepare(PyObject *, PyObject *args) {
    PyObject *handle, *ids, *ranges, *spans;
    int slot, payload, cutoff = 0;
    PyObject *dest = nullptr;
    if (!PyArg_ParseTuple(args, Into ? "OO!OOiiOi" : "OO!OOii", &handle, &PyTuple_Type, &ids, &ranges, &spans,
                          &slot, &payload, &dest, &cutoff))
        return nullptr;
    Cache *c = get(handle);
    if (!c) return nullptr;
    Buffer wire, scatter, output;
    if (!wire.get(ranges) || !scatter.get(spans)) return nullptr;
    auto np = PyTuple_GET_SIZE(ids);
    auto nr = wire.view.len / sizeof(Range), ns = scatter.view.len / sizeof(Span);
    if (slot < 0 || slot >= c->windows || c->pending >= 0 || c->held[slot])
        return invalid("busy C4 cache slot");
    if (np < 1 || np > MaxRows || !nr || nr > MaxRows * 2 || !ns || ns > MaxRows * 2 ||
        wire.view.len % sizeof(Range) || scatter.view.len % sizeof(Span) ||
        reinterpret_cast<uintptr_t>(wire.view.buf) % alignof(Range))
        return invalid("malformed range or scatter buffers");
    if (Into) {
        if (PyObject_GetBuffer(dest, &output.view, PyBUF_WRITABLE | PyBUF_C_CONTIGUOUS | PyBUF_FORMAT))
            return nullptr;
        const auto &v = output.view;
        if (v.ndim != 2 || v.shape[1] != 3 || v.itemsize != 8 || v.len != scatter.view.len
            || (std::strcmp(v.format, "l") && std::strcmp(v.format, "q"))
            || reinterpret_cast<uintptr_t>(v.buf) % alignof(Span)
            || cutoff < 0 || cutoff > MaxRows || (cutoff && !c->mapped))
            return invalid("invalid C4 descriptor destination or hot threshold");
    }
    try {
        ++c->epoch;
        for (int i = 0; i < np; ++i) {
            auto obj = PyTuple_GET_ITEM(ids, i);
            if (!PyLong_CheckExact(obj)) return invalid("invalid page identifier");
            long key = PyLong_AsLong(obj);
            if (PyErr_Occurred()) return nullptr;
            if (key < 0 || key > 65535) return invalid("C4 page identifier out of range");
            if (size_t(key) >= c->pages.size()) c->pages.resize(key + 1);
            if (c->pages[key].epoch == c->epoch) return invalid("duplicate C4 page");
            c->pages[key].epoch = c->epoch;
            c->pageIds[i] = int(key);
        }
        if (!c->decode(static_cast<const Range *>(wire.view.buf), int(nr), int(np)) || c->count * Width != payload)
            return invalid("invalid exact C4 row geometry");
    } catch (const std::bad_alloc &) {
        return PyErr_NoMemory();
    }
    std::memcpy(c->spans, scatter.view.buf, scatter.view.len);
    c->select(slot, payload + int(scatter.view.len));
    if ((!c->mapped && payload > c->window) || (!c->placed && c->cold * Width > c->window)) {
        c->cancel();
        PyErr_SetString(PyExc_BufferError, "cold C4 rows exceed staging window");
        return nullptr;
    }
    c->plan();
    int hot = 0;
    bool split = cutoff && c->cold && c->count - c->cold >= cutoff;
    if (!c->remap(int(ns), static_cast<Span *>(output.view.buf), split, hot)) {
        c->cancel();
        return invalid("scatter does not match exact row plan");
    }
    if (Into) {
        auto result = Py_BuildValue("(y#y#iiiiiii)",
                                    reinterpret_cast<char *>(c->sourcePages), Py_ssize_t(c->numSources * sizeof(int)),
                                    reinterpret_cast<char *>(c->ranges), Py_ssize_t(c->nr * sizeof(Range)),
                                    hot, c->offset, c->cold, c->admitted, int(c->placed), int(c->cached), c->reused);
        if (!result) c->cancel();
        return result;
    }
    auto result = Py_BuildValue("(y#y#y#iiiiii)",
                                reinterpret_cast<char *>(c->sourcePages), Py_ssize_t(c->numSources * sizeof(int)),
                                reinterpret_cast<char *>(c->ranges), Py_ssize_t(c->nr * sizeof(Range)),
                                reinterpret_cast<char *>(c->spans), scatter.view.len, c->offset, c->cold,
                                c->admitted, int(c->placed), int(c->cached), int(c->reused));
    if (!result) c->cancel();
    return result;
}

PyObject *commit(PyObject *, PyObject *args) {
    PyObject *handle, *slab;
    if (!PyArg_ParseTuple(args, "OO", &handle, &slab)) return nullptr;
    Cache *c = get(handle);
    if (!c) return nullptr;
    Buffer data;
    if (!data.get(slab, true)) return nullptr;
    if (c->pending < 0 || size_t(data.view.len) != c->base + c->slots.size() * Width)
        return invalid("no pending plan or incorrect slab length");
    c->commit(static_cast<char *>(data.view.buf));
    Py_RETURN_NONE;
}

PyObject *abortPlan(PyObject *, PyObject *handle) {
    Cache *c = get(handle);
    if (!c) return nullptr;
    c->cancel();
    Py_RETURN_NONE;
}

PyObject *release(PyObject *, PyObject *args) {
    PyObject *handle;
    int slot;
    if (!PyArg_ParseTuple(args, "Oi", &handle, &slot)) return nullptr;
    Cache *c = get(handle);
    if (!c) return nullptr;
    if (slot < 0 || slot >= c->windows || c->pending == slot) return invalid("invalid C4 release");
    c->release(slot);
    Py_RETURN_NONE;
}

PyObject *retire(PyObject *, PyObject *args) {
    PyObject *handle;
    int id;
    if (!PyArg_ParseTuple(args, "Oi", &handle, &id)) return nullptr;
    Cache *c = get(handle);
    if (!c) return nullptr;
    if (id < 0 || id > 65535 || c->pending >= 0 || c->held[0] || c->held[1])
        return invalid("unknown or busy C4 page");
    if (size_t(id) >= c->pages.size()) Py_RETURN_NONE;
    for (int i : c->pages[id].slot) {
        if (i < 0) continue;
        c->unlink(i);
        c->slots[i].page = -1;
        c->free.push_back(i);
        ++c->invalidated;
    }
    c->pages[id] = Page{};
    Py_RETURN_NONE;
}

PyObject *separate(PyObject *, PyObject *args) {
    PyObject *handle, *slab;
    int granule;
    if (!PyArg_ParseTuple(args, "OOi", &handle, &slab, &granule)) return nullptr;
    Cache *c = get(handle);
    if (!c) return nullptr;
    Buffer buffer;
    if (!buffer.get(slab)) return nullptr;
    if (c->pending < 0 || !c->mapped || !c->cold || granule <= 0 || (granule & (granule - 1)) ||
        buffer.view.len < c->base + int64_t(c->slots.size()) * Width)
        return invalid("invalid mapped C4 overlap");
    const auto base = reinterpret_cast<uintptr_t>(buffer.view.buf);
    const auto mask = ~uintptr_t(granule - 1);
    const auto first = (base + c->offset) & mask;
    const auto last = (base + c->offset + c->cold * Width - 1) & mask;
    const auto touches = [&](int start, int size) {
        return ((base + start) & mask) <= last && ((base + start + size - 1) & mask) >= first;
    };
    for (int i = 0; i < c->count; ++i) {
        const auto &a = c->actions[i];
        if (a.hit && (touches(a.value, Value) || touches(a.scale, Scale))) Py_RETURN_FALSE;
    }
    Py_RETURN_TRUE;
}

PyObject *configure(PyObject *, PyObject *args) {
    PyObject *handle;
    int mapped, direct, reuse;
    if (!PyArg_ParseTuple(args, "Oppp", &handle, &mapped, &direct, &reuse)) return nullptr;
    Cache *c = get(handle);
    if (!c) return nullptr;
    if (c->pending >= 0 || c->held[0] || c->held[1] || (direct && !mapped) || (mapped && reuse))
        return invalid("invalid route or active C4 consumer");
    c->mapped = mapped;
    c->direct = c->packed = direct;
    c->reuse = reuse;
    // Bypass, mapped traffic and descriptors can overwrite prior compact payloads.
    for (auto &window : c->scratch)
        for (auto &region : window) region = {};
    Py_RETURN_NONE;
}

PyObject *stats(PyObject *, PyObject *handle) {
    Cache *c = get(handle);
    if (!c) return nullptr;
    int held = c->held[0];
    for (int i = 0; i < c->held[1]; ++i) held += c->slots[c->holds[1][i]].held == 2u;
    size_t bytes = sizeof(Cache) + c->slots.capacity() * sizeof(Entry) + c->free.capacity() * sizeof(int)
                   + c->pages.capacity() * sizeof(Page);
    for (const auto &s : c->shapes)
        bytes += s.ranges.capacity() * sizeof(Range) + s.rows.capacity() * sizeof(Origin);
    return Py_BuildValue("(iiiKKKK)", c->queues[0].size + c->queues[1].size, held, c->peak,
                         (unsigned long long)c->inserted, (unsigned long long)c->evicted,
                         (unsigned long long)c->invalidated, (unsigned long long)bytes);
}

PyMethodDef methods[] = {
    {"create", create, METH_VARARGS, nullptr}, {"prepare", prepare<false>, METH_VARARGS, nullptr},
    {"prepare_into", prepare<true>, METH_VARARGS, nullptr},
    {"commit", commit, METH_VARARGS, nullptr}, {"cancel", abortPlan, METH_O, nullptr},
    {"release", release, METH_VARARGS, nullptr}, {"retire", retire, METH_VARARGS, nullptr},
    {"separate", separate, METH_VARARGS, nullptr},
    {"configure", configure, METH_VARARGS, nullptr},
    {"stats", stats, METH_O, nullptr}, {nullptr, nullptr, 0, nullptr}
};
PyModuleDef module = {PyModuleDef_HEAD_INIT, "_hisparse_c4_rows", nullptr, -1, methods, nullptr, nullptr, nullptr, nullptr};
}

PyMODINIT_FUNC PyInit__hisparse_c4_rows() { return PyModule_Create(&module); }
