#pragma once

struct Work {
    Size remote;
    hso_urma_range ranges[HSO_URMA_MAX_READ_DST_SGE];
    unsigned count, bytes, rail;
};

using WorkList = std::vector<Work>;
constexpr const char *planName = "hisparse_onload.read_plan.v1";

void dropPlan(PyObject *capsule) {
    delete static_cast<WorkList *>(PyCapsule_GetPointer(capsule, planName));
}

using Post = int (*)(const hso_urma_lane *, const hso_urma_slice *const *, const hso_urma_slice *,
                     const hso_urma_read *, uint32_t, const hso_urma_range *, uint32_t, uint32_t *, int *);
using Poll = int (*)(hso_urma_poll_queue *, uint32_t, uint32_t, uint32_t, uint32_t *);

struct ReleaseGIL {
    PyThreadState *thread = PyEval_SaveThread();
    ~ReleaseGIL() { PyEval_RestoreThread(thread); }
};

Size clockNs() {
    timespec now{};
    clock_gettime(CLOCK_MONOTONIC, &now);
    return Size(now.tv_sec) * 1000000000 + now.tv_nsec;
}

double remaining(double deadline) {
    double left = deadline - double(clockNs()) / 1e9;
    if (!(left > 0)) {
        PyErr_SetString(PyExc_TimeoutError, "native READ deadline expired");
        throw Error{};
    }
    return left;
}

struct Rail {
    const hso_urma_binding *binding = nullptr;
    std::vector<const hso_urma_slice *> sources;
    std::vector<unsigned> indices;
    unsigned next = 0, outstanding = 0;
    Size moved = 0;
};

Work unpack(PyObject *wr) {
    Work w{};
    auto attr = [&](const char *name) { return own(PyObject_GetAttrString(wr, name)); };
    auto rail = number(attr("rail").get());
    check(rail < 256, "invalid READ rail");
    w.rail = rail;
    w.remote = number(attr("dst_offset").get());
    auto sges = attr("src_sges");
    auto count = length(sges.get());
    check(count > 0 && count <= HSO_URMA_MAX_READ_DST_SGE, "invalid READ SGE count");
    for (Py_ssize_t i = 0; i < count; ++i) {
        auto part = PySequence_Fast_GET_ITEM(sges.get(), i);
        check(length(part) == 2, "invalid READ SGE");
        auto n = number(PySequence_Fast_GET_ITEM(part, 1));
        check(n && n <= UINT32_MAX - w.bytes, "invalid READ SGE bytes");
        w.ranges[w.count++] = {number(PySequence_Fast_GET_ITEM(part, 0)), n};
        w.bytes += n;
    }
    check(w.bytes == number(attr("nbytes").get()), "inconsistent READ size");
    return w;
}

PyObject *issue(PyObject *, PyObject *args) {
    PyObject *bindings, *bases, *planObject, *postFn, *pollFn, *live, *wait, *cqeError;
    unsigned long long first;
    int depth, chain, capacity, spins, implicit, timed;
    double deadline;
    if (!PyArg_ParseTuple(args, "OOOOOKiiiippdOOO", &bindings, &bases, &planObject, &postFn,
                          &pollFn, &first, &depth, &chain, &capacity, &spins, &implicit,
                          &timed, &deadline, &live, &wait, &cqeError)) return nullptr;
    try {
        auto begin = timed ? clockNs() : 0;
        auto post = reinterpret_cast<Post>(PyCapsule_GetPointer(postFn, "hso_urma_post_read_vector_chain"));
        if (!post) throw Error{};
        auto poll = reinterpret_cast<Poll>(PyCapsule_GetPointer(pollFn, "hso_urma_poll_many"));
        if (!poll) throw Error{};
        check(depth > 0 && chain > 0 && chain <= HSO_URMA_CHAIN_MAX &&
              capacity > 0 && capacity <= HSO_URMA_CQ_MAX && spins >= 0 && spins <= HSO_URMA_SPIN_MAX,
              "invalid native READ limits");
        auto peers = length(bindings), regions = length(bases);
        check(peers && peers <= 256 && regions && regions <= 64, "invalid native READ dimensions");
        std::vector<Size> starts;
        for (Py_ssize_t i = 0; i < regions; ++i) {
            auto offset = number(PySequence_Fast_GET_ITEM(bases, i));
            check(i ? offset > starts.back() : offset == 0, "invalid READ source table");
            starts.push_back(offset);
        }
        std::vector<Rail> rails(peers);
        std::vector<hso_urma_cqe> events(peers * capacity);
        std::vector<hso_urma_poll_queue> queues(peers);
        for (Py_ssize_t i = 0; i < peers; ++i) {
            auto row = PySequence_Fast_GET_ITEM(bindings, i);
            check(length(row) == regions, "invalid READ binding count");
            auto &r = rails[i];
            r.sources.reserve(regions);
            for (Py_ssize_t j = 0; j < regions; ++j) {
                auto b = static_cast<const hso_urma_binding *>(
                    PyCapsule_GetPointer(PySequence_Fast_GET_ITEM(row, j), HSO_URMA_BINDING_CAPSULE));
                if (!b) throw Error{};
                if (!j) r.binding = b;
                check(b->source && b->lane && b->destination && b->lane == r.binding->lane &&
                      b->destination == r.binding->destination && b->local_jetty_id == r.binding->local_jetty_id,
                      "inconsistent READ bindings");
                r.sources.push_back(b->source);
            }
            queues[i] = {r.binding->lane, events.data() + i * capacity, 0};
        }
        WorkList unpacked;
        const WorkList *input;
        if (PyCapsule_CheckExact(planObject)) {
            input = static_cast<const WorkList *>(PyCapsule_GetPointer(planObject, planName));
            if (!input) throw Error{};
        } else {
            auto count = length(planObject);
            check(count && count <= 65536, "invalid native READ count");
            unpacked.reserve(count);
            for (Py_ssize_t i = 0; i < count; ++i)
                unpacked.push_back(unpack(PySequence_Fast_GET_ITEM(planObject, i)));
            input = &unpacked;
        }
        const auto &work = *input;
        check(first && !work.empty() && work.size() - 1 <= UINT64_MAX - first, "READ id overflow");
        std::vector<unsigned char> pending(work.size());
        for (unsigned i = 0; i < work.size(); ++i) {
            check(work[i].rail < rails.size(), "READ outside authorized rails");
            rails[work[i].rail].indices.push_back(i);
        }
        unsigned posted = 0, completed = 0, sges = 0, calls = 0, inferred = 0;
        Size inferredBytes = 0, polls = 0, nonempty = 0, batches = 0, waits = 0;
        Size packNs = timed ? clockNs() - begin : 0, postNs = 0, waitNs = 0, processNs = 0;
        int failed = 0, status = 0;
        hso_urma_read descriptors[HSO_URMA_CHAIN_MAX];
        hso_urma_range parts[HSO_URMA_CHAIN_MAX * HSO_URMA_MAX_READ_DST_SGE];
        const hso_urma_slice *sources[HSO_URMA_CHAIN_MAX];
        while (completed < posted || (!failed && posted < work.size())) {
            bool prefetched = false;
            int total = 0;
            unsigned sweeps = 0;
            Size pollStart = 0;
            for (auto &r : rails) {
                while (!failed && r.next < r.indices.size() && r.outstanding < unsigned(depth)) {
                    if (own(PyObject_CallNoArgs(live)).get() != Py_True) {
                        failed = 2;
                        break;
                    }
                    remaining(deadline);
                    auto start = timed ? clockNs() : 0;
                    unsigned n = std::min({unsigned(chain), unsigned(depth) - r.outstanding,
                                           unsigned(r.indices.size()) - r.next});
                    unsigned ranges = 0, accepted = 0;
                    int rc;
                    {
                        ReleaseGIL allow;
                        for (unsigned i = 0; i < n; ++i) {
                            auto id = r.indices[r.next + i];
                            const auto &w = work[id];
                            auto index = std::upper_bound(starts.begin(), starts.end(), w.remote) - starts.begin() - 1;
                            sources[i] = r.sources[index];
                            descriptors[i] = {w.remote - starts[index], first + id, w.count};
                            std::copy_n(w.ranges, w.count, parts + ranges);
                            ranges += w.count;
                        }
                        rc = post(r.binding->lane, sources, r.binding->destination,
                                  descriptors, n, parts, ranges, &accepted, &status);
                        // Keep the GIL released between the final accepted post and first CQ sweep.
                        if (!rc && accepted == n && posted + n == work.size()) {
                            pollStart = clockNs();
                            if (double(pollStart) / 1e9 < deadline) {
                                prefetched = true;
                                total = poll(queues.data(), queues.size(), capacity, spins, &sweeps);
                            }
                        }
                    }
                    if (timed) postNs += (prefetched ? pollStart : clockNs()) - start;
                    ++calls;
                    if (rc < 0 && !accepted) {
                        failed = 1;
                        status = rc;
                    } else if (rc == HSO_URMA_POST_PARTIAL && accepted < n) {
                        failed = 1;
                    } else {
                        check(!rc && accepted == n, "native READ acceptance unknown");
                    }
                    for (unsigned i = 0; i < accepted; ++i) pending[r.indices[r.next++]] = 1;
                    r.outstanding += accepted;
                    posted += accepted;
                }
            }
            if (posted == completed) break;
            auto start = prefetched ? pollStart : (timed ? clockNs() : 0);
            for (;;) {
                if (!prefetched) {
                    remaining(deadline);
                    sweeps = 0;
                    ReleaseGIL allow;
                    total = poll(queues.data(), queues.size(), capacity, spins, &sweeps);
                }
                prefetched = false;
                check(total >= 0 && sweeps && sweeps <= unsigned(spins + 1), "native READ CQ poll failed");
                polls += Size(sweeps) * queues.size();
                if (total) break;
                ++waits;
                own(PyObject_CallFunction(wait, "d", remaining(deadline)));
            }
            auto received = timed ? clockNs() : 0;
            if (timed) waitNs += received - start;
            ++batches;
            unsigned seen = 0;
            for (unsigned i = 0; i < queues.size(); ++i) {
                auto &q = queues[i];
                auto &r = rails[i];
                check(q.count <= unsigned(capacity), "native READ CQ count outside buffer");
                nonempty += bool(q.count);
                for (unsigned j = 0; j < q.count; ++j) {
                    auto e = q.events[j];
                    auto idx = e.wr_id - first;
                    check(e.is_send_wr && e.local_id == r.binding->local_jetty_id &&
                          idx < work.size() && pending[idx] && work[idx].rail == i, "foreign or duplicate READ CQE");
                    if (e.status) {
                        auto exc = own(PyObject_CallFunction(cqeError, "I", e.status));
                        PyErr_SetObject(cqeError, exc.get());
                        throw Error{};
                    }
                    const auto &w = work[idx];
                    if (e.nbytes != w.bytes) {
                        check(!e.nbytes && implicit, "unexpected READ CQE length");
                        ++inferred;
                        inferredBytes += w.bytes;
                    }
                    pending[idx] = 0;
                    --r.outstanding;
                    r.moved += w.bytes;
                    sges += w.count;
                    ++seen;
                }
            }
            check(seen == unsigned(total), "inconsistent READ CQ event count");
            completed += seen;
            if (timed) processNs += clockNs() - received;
        }
        auto moved = own(PyTuple_New(peers));
        for (Py_ssize_t i = 0; i < peers; ++i) {
            auto n = own(PyLong_FromUnsignedLongLong(rails[i].moved));
            PyTuple_SET_ITEM(moved.get(), i, n.release());
        }
        return Py_BuildValue("(iiOIIIIKKKKKKKKK)", failed, status, moved.get(), calls, completed, sges, inferred,
                             (unsigned long long)inferredBytes, (unsigned long long)polls, (unsigned long long)nonempty,
                             (unsigned long long)batches, (unsigned long long)waits, (unsigned long long)packNs,
                             (unsigned long long)postNs, (unsigned long long)waitNs, (unsigned long long)processNs);
    } catch (const Error &) {
        return nullptr;
    } catch (const std::bad_alloc &) {
        return PyErr_NoMemory();
    }
}
