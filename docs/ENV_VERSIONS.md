# 环境版本基线（内核 / UB 软件栈 / GPU-NPU 驱动）— 版本 + 源码仓库 + commit 点

> 整理日期：2026-12-11。本文档自包含，不依赖任何本地目录布局，可带到任意环境/任意 agent 使用。
> **核心原则：全栈锁定运行时版本，禁止升级**（UB 栈版本配套复杂；GPU 620.x 驱动与 openEuler kernel 6.6 存在兼容性问题，已实测）。

## 1. 硬件 / 系统背景

| 项 | 值 |
|---|---|
| 平台 | aarch64（鲲鹏），openEuler 24.03 LTS SP3 兼容发行版（本机显示 VesselOS 2.0 LTS-SP2） |
| 运行内核 | `6.6.0-145.3.13.143.oe2403sp3.aarch64` |
| kernel-source / kernel-devel 包 | `6.6.0-145.3.13.143.20260530.1c4ae507d1ee.oe2403sp3`（模块编译目标内核即上述运行内核） |
| GPU | NVIDIA GeForce RTX 4090 D 24GB（仅 worker 机 188 有；master 机 189 无 GPU、驱动未加载） |

## 2. GPU / NPU 驱动栈（闭源，红线：不升级）

| 组件 | 版本 | 源码 | commit 点 |
|---|---|---|---|
| GPU 驱动（worker 188，运行中） | **570.144**（NVIDIA GeForce，Release Build，`.run` 安装包） | 内核模块源码仓 https://github.com/NVIDIA/open-gpu-kernel-modules | **tag `570.144` = commit `8ec351aeb96a93a4bb69ccc12a542bf8a8df2b6f`**（2025-04-27）；本地另已解压于 /usr/src/nvidia-570.144 |
| GPU 驱动（master 189，历史参考） | 570.124.06（源码解压于 /usr/src/nvidia-570.124.06，仅参考） | 同上 | tag `570.124.06` = commit `25bef4626e6c5ccf5b433e1c22b6b1bd59e6f1bd`（2025-03-03） |
| nvidia-container 栈 | nvidia-container-toolkit 1.19.0、container-runtime 3.14.0 | — | — |

**兼容性结论（实测，勿推翻）**：
- 570.144 + kernel 6.6.0-145 可正常编译运行 —— 这是**唯一验证可用**的组合。
- **620.85.02（tag `620.85.02` = commit `f6913565`，2026-12-01）与 openEuler kernel 6.6 编译不兼容，禁止用于本环境**。
- BIOS 中 SMMU=Disabled，`dma_mask_bits=47`（sysfs 实证）：GPU 无法 DMA 访问 >2^47 的 UB 跨机 import 窗口（如 0x980000000000），这是平台级硬约束。

## 3. UB 软件栈（以已安装 rpm 版本为准，red line：不升级）

### 3.1 已安装版本（双机一致）

| 组件 | 已安装 rpm 版本 | 配套源码 tarball（版本标识） |
|---|---|---|
| obmm / obmm-devel | obmm-1.0-3.oe2403sp3 | obmm-1.0.tar.gz |
| ubctl | ubctl-1.0.3-3.oe2403sp3 | ubctl-1.0.3.tar.gz |
| ubs-comm-devel / -lib | 1.0.0-25.oe2403sp3 | ubs-comm-1.0.0.tar.gz |
| ubs-engine / -client-devel / -client-libs / python3-ubs-engine | 1.0.0-61.oe2403sp3 | ubs-engine-1.0.0.tar.gz |
| ubs-mem-shmem | 1.0.0-8.oe2403sp3 | ubs-mem-1.0.0.tar.gz |
| ubutils | 1.0.2-6.oe2403sp3 | ubutils-1.0.2.tar.gz |
| umdk-urma（bin/devel/example/lib/tools） | 25.12.0-**B089**.oe2403sp3 | umdk-25.12.0.tar.gz（即 B089 配套） |
| UBEngine-mami | 1.1.10.0.b120（内部闭源二进制） | 无源码 |
| UBM | 2.0.RC1（内部管理面包，systemd） | 无源码 |

> 重编一律用上表同名同版本 tarball；**以安装版本为准**，勿被制品仓已滚动的 spec 诱导替换（见 3.2 注意事项）。

### 3.2 制品仓库（src-openeuler，spec + 补丁 + tar 来源）与检出 commit 点

| 仓库 | 分支 | 检出 commit（HEAD） | 日期 | 注意事项 |
|---|---|---|---|---|
| https://gitcode.com/src-openeuler/obmm | openEuler-24.03-LTS-SP3 | `8098bb6`（tag `openEuler-24.03-LTS-SP3-20260713`） | 2026-05-21 | spec 1.0-3 与安装版本完全一致 |
| https://gitcode.com/src-openeuler/ubctl | master | `0aa6155` | 2026-12-02 | master 即含 spec+tar |
| https://gitcode.com/src-openeuler/ubs-comm | openEuler-24.03-LTS-SP3 | `8c74a1c` | 2026-09-28 | |
| https://gitcode.com/src-openeuler/ubs-engine | openEuler-24.03-LTS-SP3 | `8f657fb` | 2026-11-28 | **分支 spec 已滚动到 1.0.1-3，比安装的 1.0.0-61 新；以安装版本为准，必要时回退 spec git 历史** |
| https://gitcode.com/src-openeuler/ubs-mem | openEuler-24.03-LTS-SP3 | `1e3f93b`（tag `openEuler-24.03-LTS-SP3-update-20260920`） | 2026-09-14 | **分支 spec 已是 1.0.0-14，比安装的 -8 新；重编时注意源码点对应关系，必要时回退历史提交** |
| https://gitcode.com/src-openeuler/ubutils | master | `292fea0` | 2026-11-16 | master 即含 spec+tar |
| https://gitcode.com/src-openeuler/umdk | openEuler-24.03-LTS-SP3 | `4a59ec5` | 2026-12-09 | 分支已同步到 B149；**运行版本为 B089（umdk-25.12.0.tar.gz），勿用新 B 版重编替换** |
| https://gitcode.com/src-openeuler/yuanrong-datasystem | openEuler-24.03-LTS-SP5 | `f4c4c02` | 2026-12-09 | 无 SP3 分支 |

### 3.3 源码仓库（openeuler 滚动源码，仅参考/后续开发，不可用于行号引用与重编）

| 仓库 | 分支 | 检出 commit（HEAD） | 日期 |
|---|---|---|---|
| https://gitcode.com/openeuler/obmm | master | `5890aaa` | 2026-11-20 |
| https://gitcode.com/openeuler/ubs-comm | master | `44b50363` | 2026-12-08 |
| https://gitcode.com/openeuler/ubs-engine | master | `35cb5a52` | 2026-12-09 |
| https://gitcode.com/openeuler/ubs-mem | master | `097f78d` | 2026-12-08 |
| https://gitcode.com/openeuler/umdk | master | `1194632d` | 2026-12-09 |
| https://gitcode.com/openeuler/yuanrong-datasystem | （默认分支） | `abbfde3b6` | 2026-07-08 |

## 4. 重编规则（摘要）

1. **禁止升级**任何运行时版本（UB 栈、GPU 驱动、内核）。
2. UB 组件：用 3.1 表中同名同版本 tarball + 3.2 表中对应分支的 spec/补丁；spec release 与已装版本不一致时**以已装版本为准**并回退 git 历史找对应点。
3. GPU 驱动：open-gpu-kernel-modules **tag 570.144（commit `8ec351aeb`）**，编 against `6.6.0-145.3.13.143`；620.x 勿用。
4. 内核模块类编译目标内核一律 `6.6.0-145.3.13.143.oe2403sp3.aarch64`。
