#pragma once

struct JoinedLayout {
    struct Plane { Size offset, stride, width; };
    Size rows, bytes;
    std::vector<Plane> planes;

    explicit JoinedLayout(PyObject *raw)
    {
        check(length(raw) == 3, "bad READ layout");
        auto parts = PySequence_Fast_ITEMS(raw);
        rows = number(parts[0]);
        bytes = number(parts[1]);
        auto count = length(parts[2]);
        check(rows && bytes && count, "empty READ layout");
        planes.reserve(count);
        for (Py_ssize_t i = 0; i < count; ++i) {
            auto plane = PySequence_Fast_GET_ITEM(parts[2], i);
            check(length(plane) == 3, "bad READ plane");
            auto data = PySequence_Fast_ITEMS(plane);
            Plane p{number(data[0]), number(data[1]), number(data[2])};
            check(p.width && p.stride >= p.width && p.offset + p.width <= bytes &&
                  rows - 1 <= (bytes - p.offset - p.width) / p.stride, "READ plane outside layout");
            planes.push_back(p);
        }
    }

    Size at(Size row, const Plane &plane, Size limit) const
    {
        const auto offset = plane.offset + row % rows * plane.stride;
        check(offset + plane.width <= limit && row / rows <= (limit - offset - plane.width) / bytes,
              "row exceeds bound storage");
        return (row / rows) * bytes + offset;
    }
};

struct JoinedSpan { Size ref, src, dst, n, entry; };

PyObject *joined_plan(PyObject *, PyObject *args)
{
    PyObject *entries, *objects;
    long long limit, capacity;
    if (!PyArg_ParseTuple(args, "OOLL", &entries, &objects, &limit, &capacity)) return nullptr;
    try {
        check(limit > 0 && capacity > 0, "invalid joined READ limits");
        const auto count = length(entries);
        const auto refs = length(objects);
        std::vector<JoinedSpan> spans;
        for (Py_ssize_t i = 0; i < count; ++i) {
            auto entry = PySequence_Fast_GET_ITEM(entries, i);
            check(length(entry) == 7, "bad joined READ entry");
            auto item = PySequence_Fast_ITEMS(entry);
            auto ref = number(item[0]), srcSize = number(item[1]), dstSize = number(item[2]), base = number(item[3]);
            check(ref < Size(refs) && base + dstSize <= Size(limit), "READ destination outside the target slab");
            JoinedLayout source(item[4]), target(item[5]);
            check(source.planes.size() == target.planes.size(), "logical segment lengths do not match");
            auto pairs = length(item[6]);
            for (Py_ssize_t j = 0; j < pairs; ++j) {
                auto pair = PySequence_Fast_GET_ITEM(item[6], j);
                check(length(pair) == 2, "expected integer READ pairs");
                auto both = PySequence_Fast_ITEMS(pair);
                auto src = number(both[0]), dst = number(both[1]);
                for (std::size_t k = 0; k < source.planes.size(); ++k) {
                    auto a = source.planes[k], b = target.planes[k];
                    check(a.width == b.width, "logical segment lengths do not match");
                    spans.push_back({ref, source.at(src, a, srcSize), base + target.at(dst, b, dstSize),
                                     a.width, Size(i)});
                }
            }
        }
        std::sort(spans.begin(), spans.end(), [](const JoinedSpan &a, const JoinedSpan &b) {
            return a.dst < b.dst;
        });
        std::size_t used = 0;
        for (auto s : spans) {
            if (used) {
                const auto &p = spans[used - 1];
                if (p.entry == s.entry && p.dst == s.dst && p.src == s.src && p.n == s.n) continue;
                check(p.dst + p.n <= s.dst, "overlapping pull targets");
            }
            spans[used++] = s;
        }
        spans.resize(used);
        std::sort(spans.begin(), spans.end(), [](const JoinedSpan &a, const JoinedSpan &b) {
            return a.ref != b.ref ? a.ref < b.ref : a.src < b.src;
        });
        check(used <= PY_SSIZE_T_MAX / (3 * sizeof(Size)), "joined scatter plan is too large");
        auto scatter = own(PyBytes_FromStringAndSize(nullptr, used * 3 * sizeof(Size)));
        auto out = PyBytes_AS_STRING(scatter.get());
        auto ranges = own(PyList_New(0));
        unsigned long long packed = 0, selected = 0;
        for (std::size_t i = 0; i < used;) {
            auto first = spans[i];
            Size end = first.src;
            do {
                auto s = spans[i++];
                end = std::max(end, s.src + s.n);
                const Size descriptor[3] = {packed + s.src - first.src, s.dst, s.n};
                memcpy(out, descriptor, sizeof(descriptor));
                out += sizeof(descriptor);
                selected += s.n;
            } while (i < used && spans[i].ref == first.ref && spans[i].src <= end);
            if (packed + (end - first.src) > Size(capacity)) Py_RETURN_NONE;
            auto ref = PySequence_Fast_GET_ITEM(objects, first.ref);
            auto row = own(Py_BuildValue("(OKKK)", ref, (unsigned long long)first.src, packed,
                                         (unsigned long long)(end - first.src)));
            if (PyList_Append(ranges.get(), row.get()) < 0) throw Error{};
            packed += end - first.src;
        }
        return Py_BuildValue("(OOKK)", ranges.get(), scatter.get(), selected, packed);
    } catch (const Error &) {
        return nullptr;
    } catch (const std::bad_alloc &) {
        return PyErr_NoMemory();
    }
}
