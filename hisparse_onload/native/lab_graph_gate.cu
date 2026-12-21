#include <cuda_runtime.h>
#include <cstdint>
#include <new>
#include <thread>

#if CUDART_VERSION >= 12040
namespace {
__global__ void select_attention(cudaGraphConditionalHandle condition, const int *success)
{
    cudaGraphSetConditional(condition, *success == 1);
}

enum class Phase { failed, onload, attention, ready };

struct Gate {
    cudaStream_t stream;
    const int *success;
    std::thread::id owner = std::this_thread::get_id();
    Phase phase = Phase::failed;
    bool capturing = false;
    cudaGraph_t graph = nullptr, body = nullptr;
    cudaGraphExec_t exec = nullptr;
    cudaGraphConditionalHandle condition{};

    bool owned() const { return owner == std::this_thread::get_id(); }

    cudaError_t begin(cudaGraph_t target, Phase next)
    {
        auto rc = cudaStreamBeginCaptureToGraph(stream, target, nullptr, nullptr, 0,
                                               cudaStreamCaptureModeThreadLocal);
        if (rc == cudaSuccess) {
            phase = next;
            capturing = true;
        }
        return rc;
    }

    cudaError_t finish()
    {
        capturing = false;
        cudaGraph_t captured{};
        return cudaStreamEndCapture(stream, &captured);
    }

    cudaError_t release()
    {
        auto rc = capturing ? finish() : cudaSuccess;
        if (exec) {
            auto err = cudaGraphExecDestroy(exec);
            if (rc == cudaSuccess) rc = err;
        }
        // The parent graph owns both the conditional handle and its body graph.
        if (graph) {
            auto err = cudaGraphDestroy(graph);
            if (rc == cudaSuccess) rc = err;
        }
        return rc;
    }
};
} // namespace

extern "C" int hisparse_lab_gate_begin(void **out, cudaStream_t stream, const int *success)
{
    if (!out || *out || !stream || stream == cudaStreamLegacy || stream == cudaStreamPerThread ||
        !success || reinterpret_cast<std::uintptr_t>(success) % alignof(int))
        return cudaErrorInvalidValue;
    cudaPointerAttributes attr{};
    auto rc = cudaPointerGetAttributes(&attr, success);
    if (rc != cudaSuccess) return rc;
    int device;
    rc = cudaGetDevice(&device);
    if (rc != cudaSuccess) return rc;
    if (attr.type != cudaMemoryTypeDevice || attr.device != device) return cudaErrorInvalidValue;

    auto *g = new (std::nothrow) Gate{stream, success};
    if (!g) return cudaErrorMemoryAllocation;
    rc = cudaGraphCreate(&g->graph, 0);
    if (rc == cudaSuccess)
        rc = cudaGraphConditionalHandleCreate(&g->condition, g->graph, 0, cudaGraphCondAssignDefault);
    if (rc == cudaSuccess) rc = g->begin(g->graph, Phase::onload);
    if (rc != cudaSuccess) {
        g->release();
        delete g;
        return rc;
    }
    *out = g;
    return cudaSuccess;
}

extern "C" int hisparse_lab_gate_attention(void *handle)
{
    auto *g = static_cast<Gate *>(handle);
    if (!g || !g->owned() || g->phase != Phase::onload) return cudaErrorInvalidValue;
    g->phase = Phase::failed;
    select_attention<<<1, 1, 0, g->stream>>>(g->condition, g->success);
    auto rc = cudaGetLastError();
    if (rc != cudaSuccess) return rc;

    cudaStreamCaptureStatus status{};
    cudaGraph_t graph{};
    const cudaGraphNode_t *deps = nullptr;
    size_t count = 0;
    rc = cudaStreamGetCaptureInfo(g->stream, &status, nullptr, &graph, &deps,
#if CUDART_VERSION >= 13000
                                  nullptr,
#endif
                                  &count);
    if (rc != cudaSuccess) return rc;
    if (status != cudaStreamCaptureStatusActive || graph != g->graph || count != 1 || !deps)
        return cudaErrorInvalidValue;
    const auto selector = deps[0];
    rc = g->finish();
    if (rc != cudaSuccess) return rc;

    cudaGraphNode_t node{};
    cudaGraphNodeParams params{};
    params.type = cudaGraphNodeTypeConditional;
    params.conditional.handle = g->condition;
    params.conditional.type = cudaGraphCondTypeIf;
    params.conditional.size = 1;
    rc = cudaGraphAddNode(&node, g->graph, &selector,
#if CUDART_VERSION >= 13000
                          nullptr,
#endif
                          1, &params);
    if (rc != cudaSuccess) return rc;
    g->body = params.conditional.phGraph_out[0];
    return g->begin(g->body, Phase::attention);
}

extern "C" int hisparse_lab_gate_end(void *handle)
{
    auto *g = static_cast<Gate *>(handle);
    if (!g || !g->owned() || g->phase != Phase::attention) return cudaErrorInvalidValue;
    g->phase = Phase::failed;
    auto rc = g->finish();
    if (rc != cudaSuccess) return rc;
    size_t count = 0;
    rc = cudaGraphGetNodes(g->body, nullptr, &count);
    if (rc != cudaSuccess) return rc;
    if (!count) return cudaErrorInvalidValue;
    rc = cudaGraphInstantiate(&g->exec, g->graph, 0);
    if (rc == cudaSuccess) g->phase = Phase::ready;
    return rc;
}

extern "C" int hisparse_lab_gate_launch(void *handle, cudaStream_t stream)
{
    auto *g = static_cast<Gate *>(handle);
    if (!g || !g->owned() || g->phase != Phase::ready) return cudaErrorInvalidValue;
    return cudaGraphLaunch(g->exec, stream);
}

extern "C" int hisparse_lab_gate_close(void *handle)
{
    auto *g = static_cast<Gate *>(handle);
    if (!g) return cudaSuccess;
    if (!g->owned()) return cudaErrorStreamCaptureWrongThread;
    auto rc = g->release();
    delete g;
    return rc;
}
#else
extern "C" int hisparse_lab_gate_begin(void **, cudaStream_t, const int *) { return cudaErrorNotSupported; }
extern "C" int hisparse_lab_gate_attention(void *) { return cudaErrorNotSupported; }
extern "C" int hisparse_lab_gate_end(void *) { return cudaErrorNotSupported; }
extern "C" int hisparse_lab_gate_launch(void *, cudaStream_t) { return cudaErrorNotSupported; }
extern "C" int hisparse_lab_gate_close(void *g) { return g ? cudaErrorNotSupported : cudaSuccess; }
#endif
