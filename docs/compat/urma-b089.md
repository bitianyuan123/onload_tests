# UMDK B089 与 DataSystem 的 URMA 兼容性

> 本文记录此前的 provider 和 bonding 方案。当前 R9 的 DS 原生 packed Get 已支持显式独立多设备，无需改 UMDK。请先读[原生多口实现](r9-native-rails.md)和[短测](r9-fast-field.md)。

[多设备 bonding 移植、隔离验证与独立 UDMA 分流](r9-b089-bond.md) · [现场 Agent 完整任务](r9-lease-field.md)

稳定基线 `abbfde3b6fbdf3f94a7cc3417ec326c4b129bac1` 可以继续使用现场 B089。其 URMA 适配器需要的 38 个函数全部存在。对照 DataSystem 开发提交 `372256457abab456fea479a31872206ae02d896b`，面向真实硬件的适配器直接调用 42 个函数。B089 缺少其中的 `urma_get_rjetty`、`urma_put_rjetty`、`urma_get_seg_ctx`、`urma_put_seg_ctx`，分别用于取得和释放远端 jetty、segment 的握手上下文。将新握手原样移回稳定版需要新的软件栈。HiSparse 页、清单、窗口和算子均不依赖这四个函数。稳定分支继续用原握手，在传输层之上实现同一份对象契约。[DataSystem 移植与 API](datasystem-b089.md) · [上游握手变更](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/5a383b7ccaeb31c0fac7045b007645ed4ac328e8)

## 取得与现场版本一致的源代码

锁定打包仓库 `src-openeuler/umdk` 的提交 `a3326ec4de8fba5abf6a1aff5e03161e5564c54a`。该 spec 的默认 Release 是 B089，使用 Source0 和 198 个顺序补丁，通过 `%autosetup -c -p1` 准备源码。仅有上游 `25.12.0` 标签无法标识该补丁集。[B089 打包文件](https://gitcode.com/src-openeuler/umdk/blob/a3326ec4de8fba5abf6a1aff5e03161e5564c54a/umdk.spec)

以下 Bash 命令从含完整 Git blob 的打包仓库提取精确内容。`PKG` 指向含上述提交的仓库，`WORK` 指向新建的空工作目录。本次也对镜像取回的 spec、Source0 和每个 patch 校验了提交树中的 Git blob ID，再按序应用全部补丁，未开启模糊匹配。

```bash
set -euo pipefail
rev=a3326ec4de8fba5abf6a1aff5e03161e5564c54a
mkdir -p "$WORK"/{inputs,src}
git -C "$PKG" archive "$rev" | tar -x -C "$WORK/inputs"
cd "$WORK/inputs"
test "$(git hash-object umdk-25.12.0.tar.gz)" = 8f39e6ab973ee450c7e50f0d2df6e60b2b95153b
echo '0b1be66034dc7bd6e53303bd23b0cc44ded02b4f0b6f160935c122dcf6a5a770  umdk-25.12.0.tar.gz' | sha256sum -c -
tar -xzf umdk-25.12.0.tar.gz -C "$WORK/src"
mapfile -t patches < <(awk '/^Patch[0-9]+:/ {print $2}' umdk.spec)
test "${#patches[@]}" -eq 198
for p in "${patches[@]}"; do
    test "$(git hash-object "$p")" = "$(git -C "$PKG" rev-parse "$rev:$p")"
    patch -d "$WORK/src" --batch --forward --fuzz=0 -p1 -i "$WORK/inputs/$p"
done
```

## AArch64 用户态构建和装载

复核使用 x86-64 宿主、AArch64 GNU GCC 14 交叉工具链、AArch64 sysroot 和目标架构的 libnl3 开发文件。`CC_ARM` 与 `CXX_ARM` 是交叉编译器的绝对路径，`SYSROOT` 包含目标 libc，`NL_INCLUDE` 和 `NL_LIB` 指向目标架构的 libnl3 头文件目录和库目录。独立打包的 binutils 可以设置 `ARM_BIN_FLAGS=-B<工具链的 bin 目录>`，常规交叉工具链可以留空。B089 的 CMake 根据 `CMAKE_HOST_SYSTEM_PROCESSOR` 选择指令集参数，因此交叉构建时要同时设置这个条件，避免选中 x86 专用的 SSE 编译选项。

```bash
printf '%s\n' 'set(CMAKE_HOST_SYSTEM_PROCESSOR aarch64)' > "$WORK/target-arch.cmake"
export C_INCLUDE_PATH="$NL_INCLUDE${C_INCLUDE_PATH:+:$C_INCLUDE_PATH}"
cmake -S "$WORK/src/src" -B "$WORK/build" \
    -DCMAKE_SYSTEM_NAME=Linux -DCMAKE_SYSTEM_PROCESSOR=aarch64 \
    -DCMAKE_PROJECT_INCLUDE="$WORK/target-arch.cmake" -DCMAKE_SYSROOT="$SYSROOT" \
    -DCMAKE_C_COMPILER="$CC_ARM" -DCMAKE_CXX_COMPILER="$CXX_ARM" \
    -DCMAKE_C_FLAGS="${ARM_BIN_FLAGS:-}" -DCMAKE_CXX_FLAGS="${ARM_BIN_FLAGS:-}" \
    -DCROSS_COMPILE="$CC_ARM" -DCROSS_COMPILE_LINK="--sysroot=$SYSROOT ${ARM_BIN_FLAGS:-}" \
    -DCMAKE_SHARED_LINKER_FLAGS="-L$NL_LIB" \
    -DBUILD_ALL=disable -DBUILD_URMA=enable -DBUILD_DEBUG=off -DUB_AGG=enable -DBUILD_UDMA=disable
cmake --build "$WORK/build" --target urma_ubagg --parallel 1
core="$WORK/build/urma/lib/urma/core/liburma.so.0"
provider="$WORK/build/urma/lib/urma/bond/liburma_ubagg.so.0"
file -L "$core" "$provider"
sha256sum "$core" "$provider"
```

| 验证对象 | 本次结果 |
|---|---|
| Source0 | 3,525,820 字节，Git blob `8f39e6ab973ee450c7e50f0d2df6e60b2b95153b` |
| 本次编译的 `liburma.so.0.0.3` | AArch64 ELF，SHA-256 `5fe98702364677c32245a26591632e7c32d3c485d31895d7f5de69e671c306ba` |
| 本次编译的 `liburma_ubagg.so.0.0.3` | AArch64 ELF，SHA-256 `cd69cfa60d9d7004f2ea930025ce639bf1e791ed6a7ad37b9d76a9ac7d370bd3` |
| 动态加载 | QEMU-AArch64 进程使用目标 glibc 并装入该 core 和 provider，使用 `RTLD_NOW \| RTLD_GLOBAL`，从 core 成功解析历史适配器全部 38 个函数。provider 的用户态依赖包括 `liburma_common.so.0`、`libnl-genl-3.so.200`、`libnl-3.so.200`。 |

表中二进制校验和标识本次本地编译的样本。不同编译器、构建路径和发行版 RPM 的 ELF 校验和可以不同。现场复核应从 worker 实际装入的系统库获取路径和校验和。稳定 DataSystem 会尝试系统搜索路径中的 `liburma.so.0` / `liburma.so` 和绝对路径 `/usr/lib64/urma/liburma_ubagg.so.0` / `/usr/lib64/urma/liburma_ubagg.so`。QEMU 复核显式提供了两个构建产物路径。现场启用 URMA 时可用 worker 的 `[UrmaDlopen]` 初始化日志核对路径。

要在相同条件下单独重跑动态装载，可从历史适配器提取符号，由一次 QEMU 进程逐个解析。`ARM_RUNTIME` 指向含目标 glibc 动态加载器的目录（其下应有 `lib/ld-linux-aarch64.so.1`）。下面的探针只使用用户态加载器，无需启动 worker。

```bash
cat > "$WORK/load.c" <<'C'
#include <dlfcn.h>
#include <stdio.h>
int main(int argc, char **argv) {
    void *core = dlopen(argv[1], RTLD_NOW | RTLD_GLOBAL);
    if (!core || !dlopen(argv[2], RTLD_NOW | RTLD_GLOBAL)) { puts(dlerror()); return 1; }
    for (int i = 3; i < argc; ++i) {
        if (!dlsym(core, argv[i])) { puts(dlerror()); return 1; }
    }
    printf("%d resolved\n", argc - 3);
    return 0;
}
C
"$CC_ARM" --sysroot="$SYSROOT" ${ARM_BIN_FLAGS:+"$ARM_BIN_FLAGS"} "$WORK/load.c" -ldl -o "$WORK/load"
mapfile -t symbols < <(grep -oE '"urma_[a-z0-9_]+"' \
    "$DS_STABLE/src/datasystem/common/rdma/urma_dlopen_util.cpp" | tr -d '"' | sort -u)
test "${#symbols[@]}" -eq 38
libs="$WORK/build/urma/common:$(dirname "$core"):$(dirname "$provider"):$NL_LIB"
qemu-aarch64 -L "$ARM_RUNTIME" -E LD_LIBRARY_PATH="$libs" "$WORK/load" "$core" "$provider" "${symbols[@]}"
```

## 编译 DataSystem 的真实适配器

从稳定源码的 `src/datasystem/common/rdma/CMakeLists.txt` 取 `BUILD_WITH_URMA` 条件内的五个翻译单元。本次以 `-std=c++17 -mcpu=neoverse-n2 -DUSE_URMA`、B089 的头文件、稳定 DataSystem 自身的 protobuf 生成物编译为 AArch64 ELF 对象，未定义 `USE_URMA_MOCK`。

| 翻译单元 | 检查范围 |
|---|---|
| `urma_dlopen_util.cpp` | 动态装载包装、各入口的 C 函数签名 |
| `urma_info.cpp`、`urma_async_event_handler.cpp` | 设备信息和异步事件表示 |
| `urma_resource.cpp`、`urma_manager.cpp` | segment/jetty 等资源创建与释放、请求提交和连接管理 |

在已有目标架构开发包和 DataSystem 构建依赖的稳定节点，可按原部署指南配置 `BUILD_WITH_URMA=ON`、`BUILD_PIPLN_H2D=OFF`，通过 `cmake --build "$DS_BUILD" --target common_rdma --parallel 1` 重编同一组源文件，再构建 worker 和 SDK。独立检查头文件兼容性时，可以在开发机使用下面的交叉编译方式。`DS_STABLE` 是稳定版 DataSystem 工作树，`PROTOC` 是与 DataSystem 构建一致的宿主机 protoc（本次为 25.5），`PROTO_INCLUDE` 是其标准 proto 文件目录。`DS_INC` 是 Bash 数组，使用 DataSystem 构建的第三方 include 参数，包括 protobuf、absl、TBB、spdlog、securec、brpc 及目标架构系统头文件。使用该数组时应排除其他 UMDK 版本的头文件路径。

```bash
mkdir -p "$WORK"/{headers/ub/umdk/urma,generated,objects}
cp "$WORK"/src/src/urma/lib/urma/core/include/*.h \
   "$WORK/src/src/urma/lib/urma/bond/include/urma_ubagg.h" "$WORK/headers/ub/umdk/urma/"
cd "$DS_STABLE"
"$PROTOC" -I src -I "$PROTO_INCLUDE" --cpp_out="$WORK/generated" src/datasystem/protos/*.proto
for unit in urma_dlopen_util urma_info urma_async_event_handler urma_resource urma_manager; do
    "$CXX_ARM" --sysroot="$SYSROOT" ${ARM_BIN_FLAGS:+"$ARM_BIN_FLAGS"} \
        -std=c++17 -mcpu=neoverse-n2 -fPIC -pthread -DUSE_URMA \
        -I"$WORK/headers" -Isrc -Iinclude -I"$WORK/generated" "${DS_INC[@]}" \
        -c "src/datasystem/common/rdma/$unit.cpp" -o "$WORK/objects/$unit.o"
done
file "$WORK"/objects/*.o
```

## 在目标版本与当前上游之间重复对照

在共享测试仓库根目录运行以下命令。脚本从 DataSystem 的适配器源码中提取它使用的函数，再与指定动态库实际导出的全局符号比较。开发版对 B089 的负例应报告上文的四个缺失符号并返回退出码 1。现场记录另列了 36/36 个适配器符号匹配，以及整库 344 个导出符号。现场检查未附 36 项名称，尚无法逐项对照。本次 38/38 与 38/42 均由同一脚本按对应提交的源文件取名、去重后核对。

```bash
python3 -m onload_tests.urma_abi --source "$DS_STABLE"  --library "$core"
python3 -m onload_tests.urma_abi --source "$DS_CURRENT" --library "$core"
```

以上测试覆盖源代码与头文件兼容、AArch64 指令集、用户态 ABI 及装载依赖。设备初始化、内存注册、两节点握手、网卡实际传输和带宽仍需在双机验收。先按本机记录验证 UMDK 版本和跨机可达的端口，再在普通 DRAM 页上运行集成测试，同时采集 worker 选路日志与设备计数器。通过 TCP 的结果只计入对象层验证。[双机验证与版本配置](datasystem-b089.md)
