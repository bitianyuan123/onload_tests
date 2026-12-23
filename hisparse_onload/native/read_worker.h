#pragma once

constexpr const char *workerName = "hisparse_onload.issuer.v1";

Size threadNs() {
    timespec now{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &now);
    return Size(now.tv_sec) * 1000000000 + now.tv_nsec;
}

struct Job {
    PyObject *args, *context;
    PyObject *result = nullptr, *error = nullptr, *value = nullptr, *trace = nullptr;
    bool timed = false;
    Size start = 0, wall = 0, cpu = 0;
};

// One mailbox per submitting thread. The caller retains the session and
// buffers until poll/drain returns, even if its Python task is cancelled.
class IssuerWorker {
    std::mutex lock;
    std::condition_variable changed;
    Job *pending = nullptr;
    bool stopping = false;
    std::thread thread;

    void serve() {
#ifdef __linux__
        pthread_setname_np(pthread_self(), "hso-read");
#endif
        std::unique_lock<std::mutex> guard(lock);
        for (;;) {
            changed.wait(guard, [this] { return stopping || pending; });
            if (stopping) return;
            auto &job = *pending;
            guard.unlock();
            Size cpu = job.timed ? threadNs() : 0;
            if (job.timed) job.start = clockNs();
            auto state = PyGILState_Ensure();
            if (PyContext_Enter(job.context) == 0) {
                try {
                    job.result = issue(nullptr, job.args);
                } catch (...) {
                    PyErr_SetString(PyExc_RuntimeError, "native issuer failed");
                }
                if (PyContext_Exit(job.context) != 0) Py_CLEAR(job.result);
            }
            if (!job.result) PyErr_Fetch(&job.error, &job.value, &job.trace);
            PyGILState_Release(state);
            if (job.timed) {
                job.wall = clockNs() - job.start;
                job.cpu = threadNs() - cpu;
            }
            guard.lock();
            pending = nullptr;
            changed.notify_one();
        }
    }

public:
    const pid_t pid = getpid();
    IssuerWorker() : thread(&IssuerWorker::serve, this) {}
    ~IssuerWorker() {
        {
            std::lock_guard<std::mutex> guard(lock);
            stopping = true;
        }
        changed.notify_one();
        thread.join();
    }
    bool submit(Job &job) {
        if (pid != getpid() || thread.get_id() == std::this_thread::get_id()) return false;
        std::unique_lock<std::mutex> guard(lock);
        if (pending || stopping) return false;
        pending = &job;
        changed.notify_one();
        changed.wait(guard, [this] { return pending == nullptr; });
        return true;
    }
};

void dropWorker(PyObject *capsule) {
    auto *worker = static_cast<IssuerWorker *>(PyCapsule_GetPointer(capsule, workerName));
    if (worker && worker->pid == getpid()) delete worker;
}

PyObject *openWorker(PyObject *, PyObject *) {
    if (PyInterpreterState_Get() != PyInterpreterState_Main()) {
        PyErr_SetString(PyExc_RuntimeError, "READ worker requires the main interpreter");
        return nullptr;
    }
    try {
        auto worker = std::make_unique<IssuerWorker>();
        auto result = PyCapsule_New(worker.get(), workerName, dropWorker);
        if (result) worker.release();
        return result;
    } catch (const std::exception &e) {
        PyErr_SetString(PyExc_RuntimeError, e.what());
        return nullptr;
    }
}

PyObject *threadIssue(PyObject *, PyObject *args) {
    PyObject *handle, *arguments;
    int timed;
    if (!PyArg_ParseTuple(args, "OO!p", &handle, &PyTuple_Type, &arguments, &timed)) return nullptr;
    auto *worker = static_cast<IssuerWorker *>(PyCapsule_GetPointer(handle, workerName));
    if (!worker) return nullptr;
    Ref context(PyContext_CopyCurrent());
    if (!context) return nullptr;
    Job job{arguments, context.get()};
    job.timed = timed;
    auto queued = timed ? clockNs() : 0;
    bool ran;
    {
        ReleaseGIL allow;
        ran = worker->submit(job);
    }
    if (!ran) {
        PyErr_SetString(PyExc_RuntimeError, "busy or inherited READ issuer");
        return nullptr;
    }
    if (!job.result) {
        PyErr_Restore(job.error, job.value, job.trace);
        return nullptr;
    }
    return Py_BuildValue("(NKKK)", job.result, (unsigned long long)(job.start - queued),
                         (unsigned long long)job.wall, (unsigned long long)job.cpu);
}
