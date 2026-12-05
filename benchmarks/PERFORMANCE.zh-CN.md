# CPU 实测 —— 基准机（台式机）

本文件是基准台式机（i7-14700KF）上的正式实测记录，分三部分：

- **第一部分：跨框架横评**（NexusFlow / raw / TBB ×2 / Taskflow / FastFlow），2026-11-26
  （FastFlow 行 2026-11-30 补测，仅 WSL2）；
  另加 2026-12-04 对比矩阵（NexusFlow 行为 2026-12-04；四种 comparison 实现于 2026-12-05 重测）
  与 2026-11-29 的补充：在同一组用例上
  分别用 NexusFlow 的两种队列满模式（不丢数据的 `block` / 实时的 `drop-oldest`）各测一遍；
- **第二部分：NexusFlow 自身的参数扫描**（深度、容量、batch（2.0 前历史口径）、载荷、扇出/融合、外部注入、线程池、`--queue-full`、计时归因、perf/round2 的 A/B），2026-11-18 起；
- **第三部分：Message 时间戳 A/B**（2026-12-03）：对比内置每消息时间戳与 `MessageMeta`
  移除时间戳，同机同编译器测量。

中文版；英文版见 [`PERFORMANCE.md`](PERFORMANCE.md)。第一部分的成本归因与代码级分析见英文技术附录
[`COMPARISON.md`](COMPARISON.md)，本文件不重复维护。
逐次运行的原始行在 [`comparison/results/`](comparison/results/)。

GPU benchmark 是另一份计划：[`gpu/README.md`](gpu/README.md)。

## 第一部分：跨框架横评（2026-11-26）

### 对比的仓库

| 项目 | 仓库地址 | 受测版本 |
| --- | --- | --- |
| NexusFlow | https://github.com/yangzeelong/Nexusflow | `2f2d021` + passive-source 修复 `2593711`（本地，未提交） |
| oneTBB | https://github.com/uxlfoundation/oneTBB | tag `v2021.13.0` |
| Taskflow | https://github.com/taskflow/taskflow | `9d9cea0`（2026-10-14），header-only，C++20 |
| FastFlow | https://github.com/fastflow/fastflow | master `2026-11-30`，header-only；仅 WSL2（MSVC 的 pthread shim 缺 `pthread_cond_timedwait`） |

### 测试机（基准台式机）

| 项 | 值 |
| --- | --- |
| CPU | Intel Core i7-14700KF，8 P + 12 E，28 逻辑线程 |
| 内存 | 31.8 GiB |
| 系统 | Windows 11 Pro 10.0.26200（build 26200） |
| GPU | NVIDIA GeForce RTX 4070 SUPER，12,282 MiB，驱动 616.56 |
| WSL2 | Kali GNU/Linux Rolling，内核 6.18.58.1-microsoft-standard-WSL2 |
| 计时 | TSC 3.41762 GHz；每次运行期间保持 1 ms 定时器精度 |
| 绑核 | 前 8 个逻辑 CPU（`--cpus 8`）：Windows 用进程掩码，WSL 用 `sched_setaffinity` |

本台式机以后就是参考测试机。跨机器的数字不可比；同一台机器跨会话也要看下面的
波动说明。

### 工具链与编译选项

| 侧 | 编译器 | 选项 |
| --- | --- | --- |
| NexusFlow（Windows） | MSVC 14.40（VS 17.10），CMake `Release` | `/MD /O2 /Ob2 /DNDEBUG` |
| NexusFlow（WSL2） | g++-11 11.4.0，CMake `Release` | `-O3 -DNDEBUG` |
| raw / TBB / Taskflow（Windows） | MSVC 14.40 | `/O2 /DNDEBUG /std:c++20` |
| raw / TBB / Taskflow（WSL2） | g++-11 11.4.0 | `-O3 -DNDEBUG -std=c++17`（Taskflow `-std:c++20`） |
| FastFlow（WSL2） | g++-11 11.4.0，header-only | `-O3 -DNDEBUG -std=c++17` |

两侧都按各自平台 CMake `Release` 给 NexusFlow 用的那套 flags 编译。MSVC 没有
`-O3`，`/O2` 就是它的“最大化速度”开关。

### 测试用例

两个用例跑同一张线性图，只有每级的工作量不同。

| 用例 | 模块数 | 边数 | 每级工作 | 窗口 |
| --- | ---: | ---: | --- | --- |
| empty | 6（source + 4 stage + sink） | 5 | 无（`--iters 0`） | 30 s × 3 次 |
| compute | 6（source + 4 stage + sink） | 5 | 每帧 500 次 `sin(x)*cos(x)` | 60 s × 3 次 |

公共参数：每条边容量 64（`--capacity 64`），4 个并发的 stage worker（各实现实际用的线程数见下表），绑定 8 个逻辑 CPU；对比
程序丢弃 1 s warm-up，NexusFlow 丢弃一整次重复；只统计窗口内到达 sink 的帧，排水
不计；结束时采 RSS。`cycles/帧` = CPU 秒 × 3.4176 GHz。NexusFlow 的边也支持无界队列
（capacity ≤ 0 时回落到 `ConcurrentQueue`），横评统一用 64 是为了让 NexusFlow、
TBB `parallel_pipeline`、FastFlow 显式设定的队列和 raw 的环深度一致；Part II §4 已证明容量 ≥4 后
吞吐就平了，这个上限不产生可测成本。

| 实现 | 线程 / worker | 细节 |
| --- | --- | --- |
| raw | 6（producer + 4 stage + sink） | 每条边一个有界 SPSC 环（64），满/空时 `yield`；`--workers` 被忽略，因为这个基线就是“每级一条线程” |
| Taskflow | 4（`tf::Executor executor(4)`） | `tf::Pipeline` 4 行、6 条 serial pipe（造帧 + 4 级 + sink）；token 留在本行，级间无队列，所以 `--capacity` 不生效 |
| TBB `parallel_pipeline` | 4 个 arena 槽（`global_control::max_allowed_parallelism(4)`） | 6 个 `serial_in_order` filter（source + 4 级 + sink）；`max_live_tokens` = capacity（64） |
| TBB `flow::graph` | 4 个 arena 槽 | 1 个 `input_node` source + 4 个 serial `function_node` stage + 1 个 serial sink 节点；TBB 节点缓冲无界，64 帧的上限是 source 里的在飞计数 |
| NexusFlow（默认） | 6 个模块线程 | 活跃 source 模块 + 4 stage + sink，每模块一线程，每条边 capacity 64；`--workers` 不是 NexusFlow 的参数 |
| NexusFlow（pool 4） | 4 个池槽 | 同图，`--pool-size 4`（source 也在池里） |
| FastFlow（WSL2） | 6 个节点线程 | 每级一个 `ff_node_t`（source + 4 级 + sink），`--workers` 被忽略；队列默认无界，程序自己调 `setXNode{Input,Output}QueueLength(64, true)` |

### 结果 —— empty（只算框架成本）

3 次运行的中位数。`dropped (running)` 是运行期丢帧；`droppedAtStop` 是窗口结束时仍在
流水线里、没到 sink 的帧。

| implementation | platform | throughput (M frames/s) | delivered (M frames) | µs/frame | µs CPU/frame | cores | cycles/frame | p50/p95/p99 µs | dropped (running) | droppedAtStop | RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| raw | Windows | 11.703 | 351.1 | 0.09 | 0.53 | 6.16 | 1,800 | 14/29/30 | 0 | 0 | 5.7 |
| raw | WSL2 | 10.923 | 327.7 | 0.09 | 0.58 | 6.33 | 1,982 | 25/31/49 | 0 | 0 | 4.3 |
| Taskflow | Windows | 3.837 | 115.1 | 0.26 | 1.01 | 3.90 | 3,449 | 0/1/1 | 0 | 0 | 6.0 |
| Taskflow | WSL2 | 4.739 | 142.2 | 0.21 | 0.84 | 3.97 | 2,864 | 0/1/1 | 0 | 0 | 4.4 |
| TBB parallel_pipeline | Windows | 2.040 | 61.2 | 0.49 | 1.94 | 3.95 | 6,613 | 0/35/39 | 0 | 0 | 6.7 |
| TBB parallel_pipeline | WSL2 | 3.093 | 92.8 | 0.32 | 1.29 | 4.00 | 4,420 | 0/24/30 | 0 | 0 | 5.3 |
| TBB flow::graph | Windows | 1.115 | 33.4 | 0.90 | 2.66 | 2.95 | 9,081 | 45/60/70 | 0 | 0 | 6.8 |
| TBB flow::graph | WSL2 | 1.107 | 33.2 | 0.90 | 2.71 | 3.00 | 9,263 | 3/64/75 | 0 | 0 | 5.4 |
| NexusFlow（默认） | Windows | 2.967 | 89.0 | 0.34 | 1.97 | 5.80 | 6,723 | 62/94/141 | 0 | 51 | 5.3 |
| NexusFlow（默认） | WSL2 | 3.459 | 103.8 | 0.29 | 1.66 | 5.75 | 5,662 | 32/78/161 | 0 | 155 | 4.7 |
| NexusFlow（pool 4） | Windows | 2.368 | 71.1 | 0.42 | 1.67 | 3.95 | 5,724 | 76/106/131 | 0 | 8 | 5.3 |
| NexusFlow（pool 4） | WSL2 | 2.962 | 88.9 | 0.34 | 1.35 | 4.00 | 4,616 | 66/80/118 | 0 | 16 | 4.7 |
| FastFlow | WSL2 | 7.729 | 231.9 | 0.13 | 0.78 | 6.00 | 2,653 | 1/38/54 | 0 | 0 | 4.7 |

### 结果 —— compute（每级 500 次迭代）

| implementation | platform | throughput (M frames/s) | delivered (M frames) | µs/frame | µs CPU/frame | cores | cycles/frame | p50/p95/p99 µs | dropped (running) | droppedAtStop | RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| raw | Windows | 0.452 | 27.1 | 2.21 | 13.32 | 6.02 | 45,526 | 288/454/554 | 0 | 0 | 5.7 |
| raw | WSL2 | 0.408 | 24.5 | 2.45 | 15.11 | 6.17 | 51,637 | 381/777/1,060 | 0 | 0 | 4.5 |
| Taskflow | Windows | 0.483 | 29.0 | 2.07 | 7.97 | 3.85 | 27,252 | 6/11/15 | 0 | 0 | 6.0 |
| Taskflow | WSL2 | 0.324 | 19.4 | 3.09 | 12.14 | 3.92 | 41,490 | 11/15/30 | 0 | 0 | 4.6 |
| TBB parallel_pipeline | Windows | 0.483 | 29.0 | 2.07 | 8.19 | 3.96 | 27,976 | 131/183/217 | 0 | 0 | 6.7 |
| TBB parallel_pipeline | WSL2 | 0.335 | 20.1 | 2.98 | 11.94 | 4.00 | 40,799 | 197/232/279 | 0 | 0 | 5.5 |
| TBB flow::graph | Windows | 0.301 | 18.1 | 3.32 | 9.80 | 2.95 | 33,505 | 178/309/341 | 0 | 0 | 6.7 |
| TBB flow::graph | WSL2 | 0.217 | 13.0 | 4.62 | 13.85 | 3.00 | 47,320 | 286/359/497 | 0 | 0 | 5.6 |
| NexusFlow（默认） | Windows | 0.415 | 24.9 | 2.41 | 14.28 | 5.90 | 48,798 | 498/692/748 | 0 | 126 | 5.9 |
| NexusFlow（默认） | WSL2 | 0.403 | 24.2 | 2.48 | 14.69 | 5.91 | 50,194 | 470/716/1,020 | 0 | 96 | 5.5 |
| NexusFlow（pool 4） | Windows | 0.282 | 16.9 | 3.55 | 13.96 | 3.93 | 47,696 | 684/1,020/1,176 | 0 | 0 | 5.8 |
| NexusFlow（pool 4） | WSL2 | 0.221 | 13.2 | 4.53 | 18.14 | 4.00 | 61,997 | 948/1,096/1,576 | 0 | 0 | 5.4 |
| FastFlow | WSL2 | 0.382 | 22.9 | 2.62 | 15.73 | 6.00 | 53,744 | 386/901/1,136 | 0 | 0 | 4.8 |

### 结果 —— 对比矩阵（comparison 2026-12-05，NexusFlow 2026-12-04）

上面的 2026-11-26 表是历史排名。下面的对比矩阵包含两组日期不同的数据：

- **NexusFlow 行**：2.0.0 构建（`b5a87da`）与 2026-11-26 构建（`2f2d021` 加 passive-source
  修复 `2593711`）来自 2026-12-04 的同一场测量；这两组在同一场重新编译并复测，
  “2026-11-26”行是那个构建当天的数字，不是从上面表里抄下来的。
- **四种 comparison 实现**（raw / TBB ×2 / Taskflow）：2026-12-05 在当前 master 上整体重测。

两组各自同场、只在组内可比；NexusFlow 与 comparison 之间只能作量级参考，
不能当作严格的同会话差异。

协议不变：6 模块 / 5 条边、capacity 64、丢弃一次完整预热、3 次取中位；空链 30 s、
计算链 60 s；NexusFlow 用 `--observe full`。WSL2 是 Ubuntu 20.04 + g++ 11.4
（2026-11-26 表是 Kali），Windows 是 MSVC 19.40。行只在下面对应的块内可比，不与
2026-11-26 表做跨块对比。

2026-12-05：对比程序修正 CPU 采样点到测量窗口结束（原实现把停机 drain 计入 CPU），
并在当前 master 上把四框架的 Part I 对比矩阵整体重跑；NexusFlow 行沿用 2026-12-04 的同场数据。

**WSL2，8 个逻辑 CPU**

| 实现 | 用例 | 吞吐（M frames/s） | delivered（M frames） | µs/frame | µs CPU/frame | cores | cycles/frame | p50/p95/p99 µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| raw | 空链 | 11.523 [11.342 .. 11.872] | 345.7 | 0.087 | 0.52 | 6.00 | 1,780 | 25/29/39 |
| Taskflow | 空链 | 4.676 [4.631 .. 4.746] | 140.3 | 0.214 | 0.85 | 3.99 | 2,915 | 0/1/1 |
| TBB parallel_pipeline | 空链 | 3.194 [3.112 .. 3.195] | 95.8 | 0.313 | 1.25 | 4.00 | 4,280 | 0/24/30 |
| TBB flow::graph | 空链 | 1.141 [1.122 .. 1.196] | 34.2 | 0.877 | 2.63 | 3.00 | 8,989 | 1/58/65 |
| NexusFlow 2.0.0 | 空链 | 5.006 [4.563 .. 5.026] | 150.2 | 0.200 | 1.20 | 6.00 | 4,095 | 6.03/50.25/66.5 |
| NexusFlow 2026-11-26 | 空链 | 3.883 [3.854 .. 3.885] | 116.5 | 0.258 | 1.51 | 5.84 | 5,144 | 3.02/46.25/107.5 |
| raw | 计算链 | 0.452 [0.447 .. 0.453] | 27.1 | 2.215 | 13.29 | 6.00 | 45,421 | 351/544/879 |
| Taskflow | 计算链 | 0.347 [0.347 .. 0.347] | 20.8 | 2.880 | 11.41 | 3.96 | 39,001 | 10/12/22 |
| TBB parallel_pipeline | 计算链 | 0.334 [0.334 .. 0.335] | 20.0 | 2.993 | 11.98 | 4.00 | 40,927 | 199/226/265 |
| TBB flow::graph | 计算链 | 0.219 [0.219 .. 0.220] | 13.1 | 4.574 | 13.73 | 3.00 | 46,909 | 286/330/387 |
| NexusFlow 2.0.0 | 计算链 | 0.417 [0.415 .. 0.417] | 25.0 | 2.399 | 14.40 | 6.00 | 49,198 | 434/628/956 |
| NexusFlow 2026-11-26 | 计算链 | 0.431 [0.430 .. 0.431] | 25.9 | 2.320 | 13.80 | 5.95 | 47,160 | 510/620/796 |

**WSL2，16 个逻辑 CPU**

| 实现 | 用例 | 吞吐（M frames/s） | delivered（M frames） | µs/frame | µs CPU/frame | cores | cycles/frame | p50/p95/p99 µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| raw | 空链 | 11.797 [11.213 .. 11.871] | 353.9 | 0.085 | 0.51 | 6.00 | 1,738 | 24/28/39 |
| Taskflow | 空链 | 4.613 [4.491 .. 4.670] | 138.4 | 0.217 | 0.86 | 3.99 | 2,954 | 0/1/1 |
| TBB parallel_pipeline | 空链 | 3.096 [3.078 .. 3.192] | 92.9 | 0.323 | 1.29 | 4.00 | 4,416 | 0/24/30 |
| TBB flow::graph | 空链 | 1.190 [1.163 .. 1.190] | 35.7 | 0.841 | 2.52 | 3.00 | 8,620 | 1/55/62 |
| NexusFlow 2.0.0 | 空链 | 4.909 [4.879 .. 5.029] | 147.3 | 0.204 | 1.22 | 6.00 | 4,176 | 1.01/44.25/66.5 |
| NexusFlow 2026-11-26 | 空链 | 3.872 [3.795 .. 3.883] | 116.2 | 0.258 | 1.51 | 5.84 | 5,144 | 3.02/47.25/109.5 |
| raw | 计算链 | 0.449 [0.447 .. 0.451] | 26.9 | 2.228 | 13.37 | 6.00 | 45,700 | 346/542/908 |
| Taskflow | 计算链 | 0.347 [0.346 .. 0.348] | 20.8 | 2.884 | 11.43 | 3.96 | 39,062 | 10/12/21 |
| TBB parallel_pipeline | 计算链 | 0.336 [0.335 .. 0.336] | 20.1 | 2.978 | 11.91 | 4.00 | 40,718 | 198/225/261 |
| TBB flow::graph | 计算链 | 0.219 [0.218 .. 0.220] | 13.1 | 4.571 | 13.72 | 3.00 | 46,881 | 286/330/390 |
| NexusFlow 2.0.0 | 计算链 | 0.392 [0.391 .. 0.393] | 23.5 | 2.550 | 15.30 | 6.00 | 52,296 | 478/604/948 |
| NexusFlow 2026-11-26 | 计算链 | 0.429 [0.425 .. 0.429] | 25.7 | 2.333 | 13.86 | 5.94 | 47,381 | 510/628/796 |

**Windows，16 个逻辑 CPU**

| 实现 | 用例 | 吞吐（M frames/s） | delivered（M frames） | µs/frame | µs CPU/frame | cores | cycles/frame | p50/p95/p99 µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| raw | 空链 | 10.852 [9.904 .. 11.374] | 325.6 | 0.092 | 0.54 | 5.91 | 1,860 | 29/33/35 |
| Taskflow | 空链 | 3.582 [3.551 .. 3.636] | 107.5 | 0.279 | 1.11 | 3.97 | 3,791 | 0/1/1 |
| TBB parallel_pipeline | 空链 | 2.306 [2.299 .. 2.306] | 69.2 | 0.434 | 1.72 | 3.98 | 5,894 | 0/32/35 |
| TBB flow::graph | 空链 | 1.183 [1.171 .. 1.184] | 35.5 | 0.846 | 2.52 | 2.98 | 8,608 | 1/52/58 |
| NexusFlow 2.0.0 | 空链 | 4.278 [4.268 .. 4.442] | 128.3 | 0.234 | 1.39 | 5.97 | 4,758 | 42.25/74.5/87.5 |
| NexusFlow 2026-11-26 | 空链 | 3.567 [3.426 .. 3.584] | 107.0 | 0.280 | 1.66 | 5.93 | 5,664 | 4.03/78.5/86.5 |
| raw | 计算链 | 0.828 [0.826 .. 0.829] | 49.7 | 1.208 | 7.14 | 5.91 | 24,407 | 199/300/326 |
| Taskflow | 计算链 | 0.586 [0.580 .. 0.587] | 35.1 | 1.708 | 6.75 | 3.96 | 23,053 | 6/9/10 |
| TBB parallel_pipeline | 计算链 | 0.482 [0.481 .. 0.483] | 28.9 | 2.075 | 8.26 | 3.98 | 28,223 | 134/148/171 |
| TBB flow::graph | 计算链 | 0.356 [0.354 .. 0.361] | 21.4 | 2.807 | 8.37 | 2.98 | 28,590 | 173/220/300 |
| NexusFlow 2.0.0 | 计算链 | 0.640 [0.633 .. 0.640] | 38.4 | 1.562 | 9.32 | 5.96 | 31,838 | 350/532/764 |
| NexusFlow 2026-11-26 | 计算链 | 0.614 [0.607 .. 0.616] | 36.8 | 1.630 | 9.68 | 5.95 | 33,081 | 374/516/668 |

NexusFlow 行的 `delivered` 是吞吐 × 窗口（该基准报的是速率）；对比程序的 `delivered`
是三次运行的中位帧数。

**2026-11-26 构建 vs 2.0.0（`b5a87da`），同场**

| 平台 | 用例 | 2026-11-26（M frames/s） | 2.0.0（M frames/s） | 变化 |
| --- | --- | ---: | ---: | ---: |
| WSL2，8 CPU | 空链 | 3.883 | 5.006 | +28.9% |
| WSL2，8 CPU | 计算链 | 0.431 | 0.417 | -3.2% |
| WSL2，16 CPU | 空链 | 3.872 | 4.909 | +26.8% |
| WSL2，16 CPU | 计算链 | 0.429 | 0.392 | -8.6% |
| Windows，16 CPU | 空链 | 3.567 | 4.278 | +19.9% |
| Windows，16 CPU | 计算链 | 0.614 | 0.640 | +4.2% |

空链的提升在三个平台一致（+19.9% 到 +28.9%），并且每帧 CPU 更低（Windows 1.66 → 1.39 µs，
WSL2 1.51 → 1.20 µs）。计算链在 Windows 上持平（+4.2%），在 WSL2 上低 3–9%；它是唯一
2.0.0 没有领先的用例。

Windows 的 `--cpus 8` 块也跑了，但空链塌成 0.45 M frames/s、波动 23.6%，而同一个
2026-11-26 二进制在 WSL2 绑 8 CPU 下是 3.883 M、波动 0.78%；该块是 Windows 平台
伪影，未纳入。

**Compute 的 Message 布局对照。** 为确认 2.0 的消息布局是否解释 WSL2 的 compute 差值，
用三个构建重跑了同一个 compute 用例：A 当前 56 B / `alignof` 8；B
`Message alignas(64)` + aligned new；E 56 B、`SpscQueue` 槽位 64 对齐 + aligned new。
WSL2 绑 8 CPU、10 s、`--repeat 3`：A 0.405、B 0.411（+1.4%）、E 0.415（+2.4%）
M frames/s。布局与对齐因此不解释 −3.2% / −8.6%；WSL2 的 compute 回退仍未归因，需要
profile。

原始行：[`comparison/results/part1-20261204-wsl-cpus8.csv`](comparison/results/part1-20261204-wsl-cpus8.csv)、
[`comparison/results/part1-20261204-wsl-cpus16.csv`](comparison/results/part1-20261204-wsl-cpus16.csv) 与
[`comparison/results/part1-20261204-windows-cpus16.csv`](comparison/results/part1-20261204-windows-cpus16.csv)。
`COMPARISON.md` 未重跑，保持不变。

### 结果 —— NexusFlow 的两种队列满模式（2026-11-29）

上面的 NexusFlow 行是默认 `block` 策略：一条都不丢。同一个框架还有 `drop-oldest`，所以在当前 HEAD
上用两种策略重跑了这两个用例——同样的 6 模块 / 5 条边、capacity 64、batch 4（2.0 前的消息
契约）、8 个固定 CPU，
一次完整预热丢弃 + 3 次取中位，empty 30 s、compute 60 s。其余实现没有改动，沿用 2026-11-26 的行。

| 用例 | 平台 | 策略 | 吞吐（M 帧/秒） | 交付（M 帧） | µs/帧 | µs CPU/帧 | 核 | cycles/帧 | p50/p95/p99 µs | 丢弃占比 | RSS MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| empty | Windows | block | 3.019 | 90.6 | 0.33 | 1.93 | 5.77 | 6,587 | 38/93/137 | 0 | 5.9 |
| empty | Windows | drop-oldest | 2.742 | 82.3 | 0.36 | 2.15 | 5.91 | 7,362 | 18/49/78 | 2.73 | 5.9 |
| empty | WSL2 | block | 3.526 | 105.8 | 0.28 | 1.60 | 5.63 | 5,454 | 3/84/163 | 0 | 4.3 |
| empty | WSL2 | drop-oldest | 3.495 | 104.9 | 0.29 | 1.68 | 5.86 | 5,728 | 4/21/42 | 2.00 | 4.3 |
| compute | Windows | block | 0.417 | 25.0 | 2.40 | 14.25 | 5.94 | 48,704 | 450/676/708 | 0 | 6.5 |
| compute | Windows | drop-oldest | 0.397 | 23.8 | 2.52 | 14.93 | 5.93 | 51,020 | 205/374/446 | 65.31 | 6.4 |
| compute | WSL2 | block | 0.395 | 23.7 | 2.53 | 14.87 | 5.89 | 50,804 | 450/780/1,080 | 0 | 5.0 |
| compute | WSL2 | drop-oldest | 0.369 | 22.1 | 2.71 | 16.14 | 5.95 | 55,153 | 195/358/458 | 79.55 | 5.0 |

读法：

1. **默认路径没有回退。** 这里的 block 行是 3.019 / 3.526 M fps（empty）与 0.417 / 0.395 M fps
   （compute），2026-11-26 是 2.967 / 3.459 与 0.415 / 0.403；CPU/帧 1.93 / 1.60、14.25 / 14.87，
   旧值为 1.97 / 1.66、14.28 / 14.69。差异都在运行间波动之内，`kDropOldest` 没有动到 `block`。
2. **两种模式，一个框架。** `block` 是高稳定模式：零丢失、逐级背压、吞吐由最慢一级决定。
   `drop-oldest` 是实时模式：满时不阻塞、驱逐队首，平均延迟大约减半（42→20、453→224、18→8、
   464→210 µs），尾部改善 1.6–4.0×，最宽的是 WSL2 empty 档（p95 84→21 µs）。
3. **代价以帧计，且随 stage 的 CPU 密集程度放大**：empty 只丢 2.0–2.7%，compute 则丢
   65.3%（Windows）/ 79.6%（WSL2）。compute 每个 stage 都饱和，源不阻塞后跑得远快于 sink，
   大部分产出的帧在边上有空位时已经过时。
4. **吞吐代价不大**（0.9–9.2%），**CPU 略升**（1.93→2.15、1.60→1.68、14.25→14.93、
   14.87→16.14 µs/帧）：生产者不再在阻塞的 push 上空等。驱逐本身很便宜，真正的代价是丢掉的那些帧。
5. `丢弃占比` = `cov` 行 `discarded / pushed`。所有运行 `cov` 均 `ok`、`midDropped` 为 0、模块
   `droppedTotal` 保持 0——驱逐记在边上，不记在模块上。
6. **跨会话 p50 提醒**：WSL2 的 empty block p50 这里是 3 µs，2026-11-26 是 32 µs，而
   p95/p99 对得上（84/163 vs 78/161）。WSL2 的 p50 是会话敏感量（§14.6）：p50 只在同一会话内比，
   p95/p99 可以跨会话比。

**复现**

```bash
# Windows；WSL2 用 g++-11 的二进制跑同样的命令
build/benchmarks/Release/pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 \
    --cpus 8 --repeat 3 --workload none --duration 30 --queue-full block --label p1-empty-block
build/benchmarks/Release/pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 \
    --cpus 8 --repeat 3 --workload none --duration 30 --queue-full drop-oldest \
    --label p1-empty-drop-oldest
# compute：加 --workload compute --compute-iters 500 --duration 60，同样两种策略
```

原始行：`comparison/results/part1-nf-2026-11-29-windows.csv` 与 `...-wsl.csv`。

### 备注

* empty 档的“µs CPU/帧”包含等待策略：raw 在循环里 `yield`，NexusFlow 先自旋后
  park，TBB 阻塞。compute 档线程基本饱和，它是真实工作量。
* `dropped (running)` 是运行期丢帧（harness 的 `midDropped`）：24 次 NF 运行全为 0；
  其余对比程序按定义也是 0。`droppedAtStop` 是窗口结束调 `Stop()` 时还在流水线
  里、没到 sink 的帧（停机残留，三次合计 0–155 帧），不是稳态丢帧。上面模式表里的
  `drop-oldest` 行是另一种策略：丢失记在边的 `discardedTotal` 上，不是模块丢帧，所以那张表
  给的是 `丢弃占比`。
* FastFlow 只在 WSL2 测：它的 MSVC 端（`pthread_minport_windows.h`）没有
  `pthread_cond_timedwait`，`build_win.bat` 不构建它。它的队列默认无界
  （`ff/config.hpp` 只有定义了 `FF_BOUNDED_BUFFER` 才置 `FF_FIXED_SIZE`）；用默认
  配置时该程序在 2 s 窗口内涨到 1.8 GB 常驻、p50 100 ms，所以表里这一行是显式把两个
  方向都限到 64 的版本。
* 运行间波动：raw 单程序三次 Windows 为 9.90–11.37 M fps，WSL2 绑 8 CPU 为
  11.34–11.87 M。只在同一会话内比较行。
* Windows 的 compute 表有一部分是 codegen 差异：MSVC 内联了 Taskflow 的 lambda
  （7.97 µs CPU/帧），但没有内联 NexusFlow 的 `RunCompute`（14.28 µs）；WSL2 上
  同一对是 12.14 vs 14.69 µs。

### 复现

```bash
# NexusFlow 库与 harness（两侧都适用）
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 16

# 对比程序
benchmarks/comparison/build_win.bat          # Windows：cmp_raw、cmp_tbb、cmp_tbbpipe、cmp_tf
benchmarks/comparison/build_wsl.sh           # WSL2：/root/cmp_*（多一个 cmp_ff）

# 各跑一格
build/benchmarks/Release/pipeline_benchmark.exe --topology linear --modules 6 \
  --capacity 64 --cpus 8 --repeat 1 --workload none --duration 30 --label nf-empty-default-r1
benchmarks/comparison/cmp_raw.exe --workers 4 --capacity 64 --cpus 8 \
  --iters 0 --seconds 30 --label empty-r1
```

逐次 CSV：`comparison/results/windows.csv`、`comparison/results/wsl.csv`
（头部记录本次会话条件；`cmp,`/`csv,` 是测量行，`rss,` 是常驻内存，本部分所有程序
都阻塞而不丢弃）。

## 第二部分：NexusFlow 自身参数扫描（同一台基准机）

以下 0–16 节是 NexusFlow 自身的参数扫描。机器与第一部分相同（i7-14700KF，20 物理 / 28 逻辑核），
但工具参数、commit 与测量日期在各节注明；数字只对这台机器、这个 commit 有效，跨机器只比趋势。

### 0. 环境与口径

| 项 | 值 |
| --- | --- |
| 机器 | 台式机；Intel Core i7-14700KF，**20 物理核 / 28 逻辑核**（8 个 P 核带 SMT + 12 个 E 核） |
| 内存 | 32 GiB |
| 系统 | Windows 11（build 26200） |
| 工具链 | Visual Studio 17 2022（v143），Release / x64，MSVC 19.40 |
| 代码 | commit `31b4420`（v1.0.0） |
| 测量日期 | 2026-11-18 |
| 矩阵口径 | `--topology linear`、`--capacity 8`、空载荷（容量/载荷/扇出等维度按小节注明） |
| 次数 | 每档 1 次预热丢弃 + 3 次（深度 18/20/24 拐点区复测用 5 次）；报中位数与 `[最小 .. 最大]` |
| 每轮时长 | **5 s** |
| 观测 | `--observe full`（§3 另有 A/B） |

**记号（本文件内部，不是命令行参数）**：`L<n>` = `--topology linear --modules <n>`；`cap<n>` = `--capacity <n>`；`p<n>` = `--pool-size <n>`；`S-` 前缀 = 在 WSL2 里跑；`D<n>` = `--topology diamond --branches <n>`；`I<n>` = `--topology inject --modules <n>`。例如 `L16cap8 p4` 展开就是 `--topology linear --modules 16 --capacity 8 --pool-size 4`，每节的「复现」给出完整命令。

本部分覆盖 **116 个 stat 档 / 489 条覆盖率断言**（`cov,` 行全部 ok，没有任何一次运行中出现丢弃）。

三个同构基线（`--baseline`，都不分批，与 2.0 的框架侧同口径）：

| 口径 | 消息长什么样 | 用途 |
| --- | --- | --- |
| `raw` | 普通结构体，**不分配** | 任何框架成本的下界 |
| `raw-alloc` | 每消息 `make_shared` 一个 payload 包装 | 扣掉「分配」这一项 |
| `raw-message` | 直接用框架的 `nexusflow::Message` | 扣掉「Message 自身」这一项 |

#### 0.0 2.0 单消息基线（2026-11-30，commit `8b0e115`，PR #47）

2.0 删除了框架攒批，`--batch` 参数也已从 harness 删除（下表的数据是在它还只在 1 时跑的）。下表用与 §1 相同的口径重跑（linear、cap 8、空载荷、
5 s × 3、`--observe full`、不绑核），用于确认去掉攒批后的基线：

| 模块数 | 吞吐 (M msg/s) | CPU/消息 (µs) | 比上一档多花 (µs) | spread |
| --- | --- | --- | --- | --- |
| 2 | 2.766 | 0.719 | — | 3.3% |
| 3 | 2.808 | 1.054 | +0.335 | 8.7% |
| 4 | 2.606 | 1.511 | +0.457 | 6.9% |
| 5 | 2.627 | 1.879 | +0.368 | 2.4% |
| 6 | 2.585 | 2.256 | +0.377 | 3.1% |
| 8 | 2.409 | 3.265 | +0.505/模块 | 1.8% |
| 10 | 2.280 | 4.184 | +0.459/模块 | 3.0% |
| 12 | 2.215 | 5.272 | +0.544/模块 | 4.8% |
| 16 | 2.197 | 5.923 | +0.163/模块 | 1.7% |

与 §1 的 1.0 batch1 同口径对比：3 模块 2.05 → 2.81 M msg/s（+37%），16 模块 1.76 → 2.20 M
（+25%），16 模块 CPU/消息 8.755 → 5.923 µs（−32%）。拐点仍在 16 附近（16 模块 2.20 M，
未跨到 18），与 §1 的结论一致。

外部注入（`--topology inject`，cap 8，5 s × 3）：

| 配置 | 吞吐 (M msg/s) | CPU/消息 (µs) | spread |
| --- | --- | --- | --- |
| inject 3, block | 2.984 | 0.993 | 2.3% |
| inject 3, try | 2.934 | 1.003 | 2.0% |
| inject 6, block | 2.465 | 2.343 | 5.6% |
| inject 6, try | 2.540 | 2.321 | 5.1% |

所有 `cov,` 行 `ok=1`，跑动中无丢弃/失败。历史 batch4 列只属于 1.0，不能与本节混读。

#### 0.1 术语速查（先看这个再看表）

| 词 | 意思 |
| --- | --- |
| **模块 / 模块数** | 等于线程数。`--modules 3` = source + 1 个中间模块 + sink（source 和 sink 也各算一个模块）。 |
| **每多一个模块** | 在链上多接一个中间模块（多一个线程 + 一条队列 + 一次拷贝），每条消息多花多少 CPU。2 个模块有 1 次传递，16 个模块有 15 次。 |
| **档** | 阶梯里的一个取值，例如「`--modules 4` 这一档」；「比上一档多花」= 相邻两档的 CPU/消息差。 |
| **分配** | 每产生一条消息的那一次堆分配。算 `raw-alloc − raw`，按**每消息**计，与模块数无关。 |
| **Message** | 消息被复制一次的开销（shared_ptr + 元数据）。算 `raw-message − raw-alloc`，按**每多一个模块**计。 |
| **调度** | 框架把消息从上游搬到下游那一圈的额外开销。算 `框架 − raw-message`，按**每多一个模块**计。 |
| **batch** | 历史口径：1.0 允许一个 worker 一次取几条消息再处理（`maxBatchSize`，默认 4）。2.0 起一次 `Process()` 只处理一条消息，`--batch` 参数已删除；下文的 `batch4` 列是 2.0 之前的记录。 |
| **高精度定时器** | delay 负载在 Windows 上用 `CREATE_WAITABLE_TIMER_HIGH_RESOLUTION`，不用 `sleep_for`；后者在长跑里会被合并到 15.6 ms tick（§8 末）。 |

### 1. 线性深度阶梯（CPU，µs/消息，中位数）

| 模块数 | batch1 吞吐 (M msg/s) | batch1 CPU/消息 (µs) | 比上一档多花 (µs) | batch4 吞吐 (M msg/s) | batch4 CPU/消息 (µs) | 比上一档多花 (µs) | 稳定 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2 | 2.26 | 0.876 | — | 2.67 | 0.739 | — | ok |
| 3 | 2.05 | 1.449 | +0.573 | 2.49 | 1.161 | +0.422 | ok |
| 4 | 1.91 | 2.052 | +0.603 | 2.47 | 1.568 | +0.407 | ok |
| 5 | 1.87 | 2.580 | +0.528 | 2.43 | 1.981 | +0.413 | ok |
| 6 | 1.82 | 3.173 | +0.592 | 2.38 | 2.439 | +0.458 | ok |
| 8 | 1.79 | 4.278 | +1.106 | 2.37 | 3.292 | +0.852 | ok |
| 10 | 1.80 | 5.364 | +1.085 | 2.29 | 4.074 | +0.783 | ok |
| 12 | 1.77 | 6.481 | +1.117 | 2.37 | 4.934 | +0.859 | ok |
| 16 | 1.76 | 8.755 | +2.274 | 2.24 | 6.791 | +1.857 | ok |
| 18 | 1.04 | 12.622 | +3.867 | 1.49 | 10.050 | +3.259 | ok |
| 20 | 1.46 | 11.766 | -0.856 | 2.13 | 8.779 | -1.271 | ★ |
| 24 | 1.21 | 16.447 | +4.681 | 0.81 | 18.177 | +9.398 | ★ |
| 28 | 0.43 | 35.607 | +19.160 | 0.45 | 31.757 | +13.580 | ★ |
| 32 | 0.33 | 46.649 | +11.042 | 0.42 | 39.405 | +7.648 | ok |
| 40 | 0.23 | 77.149 | +30.499 | 0.25 | 71.053 | +31.648 | ok |

同一阶梯的裸基线，只列 CPU/消息（µs）：

| 模块数 | raw | raw-alloc | raw-message |
| --- | --- | --- | --- |
| 2 | 0.234 ★ | 0.471 | 0.564 |
| 3 | 0.515 | 0.784 | 0.980 |
| 4 | 0.863 | 1.012 | 1.306 |
| 5 | 1.143 | 1.485 | 1.758 |
| 6 | 1.565 ★ | 1.996 ★ | 1.906 |
| 8 | 2.668 | 2.372 | 2.854 |
| 10 | 3.614 | 3.511 | 3.452 |
| 12 | 4.786 | 4.717 | 4.512 |
| 16 | 6.437 | 7.030 | 5.998 |
| 18 | 8.247 ★ | — | 7.978 ★ |
| 20 | 10.237 ★ | 11.754 ★ | 8.471 ★ |
| 24 | 14.254 ★ | 28.693 ★ | 26.162 ★ |
| 28 | 22.346 ★ | 33.810 | 24.040 ★ |
| 32 | 48.657 ★ | 57.755 ★ | 43.264 ★ |
| 40 | 68.379 | 70.113 | 78.890 ★ |

★ = `unstable`（spread > 10%），该格不读，也没有参与 §2。

注意：「比上一档多花」是相邻两行之间的总差：6 模块之后每档跨 2 个，20→24 与 24→28 与 28→32 跨 4 个，32→40 跨 8 个。摊到每多一个模块要除以跨度；表里保留总差是为了让跳档处的拐点不被摊平吃掉。

两句结论：

1. **拐点在 16→18 个模块**：16 个模块 batch1 为 8.755 µs/消息、1.76M msg/s；18 个模块跳到 12.622 µs（每多一个模块 +1.93 µs，是 2→16 段 0.56 µs 的约 3.4 倍），吞吐掉到 1.04M（59%）。18–28 这段样本大面积 `unstable`（P/E 混合调度），表中带 ★ 的格不引用单值；32、40 个模块重新稳定：46.65 / 77.15 µs、0.33M / 0.23M msg/s。
2. **拐点是机器满了，不是框架调度**：40 个模块上裸 `raw` 是 68.38 µs/消息、框架是 77.15 µs，差 8.77 µs（约 0.23 µs/每模块，和 16 模块前的框架增量同一量级）；裸线程自己从 16 模块的 6.44 µs 涨到 40 模块的 68.38 µs（约 10.6 倍），所以跳变在裸线程一侧。8 个 P 核 × SMT = 16 个 P 线程，第 17 个模块线程开始落到 E 核，整条链由最慢的 E 核 stage 决定。batch4 把拐点推后：20 个模块还有 8.78 µs（2.13M，spread 5.6%），到 32 个模块才 39.41 µs。

> **2026-11-20 复测修订**：上面两条结论都没能重现——18 模块只比 16 模块慢 2.6%，真正的塌陷在 28 模块；P 核钉死反而更差。详见 §1.1。

#### 1.1 拐点复测（2026-11-20）

同机（i7-14700KF）、同参数（linear、cap 8、`--batch 1`、5 s × 1 预热 + 5 次取中位）复跑拐点区，结果与上表不一致：

| 模块数 | 本次吞吐 | 本次 CPU/消息 | spread | 上表 |
| --- | --- | --- | --- | --- |
| 16 | 1.742 M msg/s | 8.79 µs | 2.9% | 1.76 M / 8.755 µs |
| 18 | 1.697 M | 10.076 µs | 1.3% | **1.04 M / 12.622 µs** |
| 20 | 1.681 M | 11.483 µs | 26.1% | 1.46 M / 11.766 µs |
| 24 | 1.632 M | 13.594 µs | 1.3% | 1.21 M / 16.447 µs |
| 28 | 0.856 M | 23.501 µs | 47.8% | 0.43 M / 35.607 µs |

（16 与 18 各重跑一次：16 = 1.744 M / 8.783 µs，18 = 1.695 M / 10.438 µs。）

三个结论：

1. **18 不是拐点**：今日 18 模块只比 16 模块低 2.6%（1.697 vs 1.742 M），16→24 一路只掉 6%；上表 18 行的 −41% 是 unstable 样本，不应作为结论引用。
2. **真正的塌陷在 28 模块**（= 逻辑核数）：吞吐掉到 16 模块的 49%（0.856 M），CPU/消息翻到 23.50 µs，spread 47.8%。
3. **P 核钉死不解决问题，反而更差**：`--cpus 16` 把 18 个模块线程压到 16 个 P 线程上，吞吐 0.419 M（−75%）、24.902 µs；说明多余线程落到 E 核是在吸收溢出，不是主因。E 核归因需要更直接的证据（`GetSystemCpuSetInformation` 的 `EfficiencyClass` 记账），在此之前 §1 结论 2 的 P/E 解释应视为假设。

#### 1.2 cycles/消息（补充指标，2026-11-20）

`--batch` 默认 4、linear、5 s × 3 次取中位，TSC 校准值 3.4176 GHz（每次启动打印 `tsc` 行）。
`cycles/msg = cpu/msg × TSC`：把主频从数字里拿掉，换机器/换频点后仍可比。

| 模块数 | 容量 | 吞吐 msg/s | 核 | CPU/msg µs | cycles/msg |
| --- | --- | --- | --- | --- | --- |
| 3 | 8 | 3.440 M | 2.99 | 0.864 | 2,954 |
| 4 | 16 | 3.220 M | 3.91 | 1.215 | 4,152 |
| 16 | 8 | 2.250 M | 15.60 | 6.805 | 23,257 |

读法：3 模块是 2 跳，约 1,477 cycles/跳；16 模块是 15 跳，约 1,550 cycles/跳。
**浅链的每跳成本几乎不随深度变化**，23K 只是"15 跳 × 每跳 1.5K"的线性累加，
不是深链本身变贵。口径定义与三条恒等式见 `benchmarks/README.md` 的「测量协议」节 §4。

### 2. 三层拆分（每多一个模块多花多少，µs）

只取两端都稳定、且裸基线没有交叉的浅档位：

| 模块数 | 分配/消息 | Message 每多一个模块 | 调度每多一个模块（batch1） | 调度每多一个模块（batch4） |
| --- | --- | --- | --- | --- |
| 3 | 0.269 | 0.098 | 0.234 | 0.091 |
| 4 | 0.149 | 0.098 | 0.249 | 0.087 |
| 5 | 0.343 | 0.068 | 0.206 | 0.056 |

读法：分配是「每消息」，另外两列是「每多一个模块」。6 个模块以上，`raw` 与 `raw-alloc` 开始交叉（5 s × 3 的噪声把差值吃掉了），本表不再往下取：

- **Message 每多一个模块约 0.098 µs**（三档一致）；这是重做消息层的上限。
- **调度每多一个模块约 0.21–0.25 µs（batch1）、0.06–0.09 µs（batch4）**；batch 把调度链砍掉约 65%。
- **分配每消息约 0.15–0.34 µs**，不随模块数增长。

### 3. 观测开销（harness 自己花了多少）

| 量法 | 吞吐 (M msg/s) | CPU/消息 (µs) | p50 (µs) |
| --- | --- | --- | --- |
| `--observe full` | 2.60 | 1.114 | 3.016 |
| `--observe none` | 2.61 | 1.131 | —（不记延迟） |

差值：**CPU/消息 +0.02 µs，落在 ±0.02 µs 的批次噪声内，测不出来**。所以本附录不需要做「减去观测」的修正。
台式机上没有跑 `--micro-observer`；早期另一台机器上同一段微基准约 40 ns/消息，可作为量级参考。

### 4. 队列容量（linear 3 模块，batch 4 默认）

| capacity | 吞吐 (msg/s) | CPU/消息 (µs) | 比上一档多花 (µs) | p50 (µs) | p99 (µs) | 稳定 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1,675,373 | 1.767 | — | 2.016 | 5.031 | ok |
| 2 | 2,033,582 | 1.467 | -0.300 | 2.016 | 5.031 | ok |
| 4 | 2,651,823 | 1.118 | -0.349 | 2.016 | 5.031 | ok |
| 8 | 2,632,877 | 1.115 | -0.003 | 2.016 | 6.031 | ok |
| 16 | 2,740,867 | 1.068 | -0.047 | 3.016 | 10.062 | ok |
| 64 | 2,683,154 | 1.100 | +0.032 | 7.031 | 31.125 | ok |
| 256 | 2,747,269 | 1.074 | -0.026 | 46.250 | 112.500 | ★ |

两句结论：

1. **capacity 4 就饱和了**：1→4 吞吐 +58%，4 之后到 64 在 2.63–2.74M 之间打转（CPU/消息 1.07–1.12 µs）。
2. **再开大只买到尾部延迟**：p50 从 capacity 4 的 2 µs 涨到 64 的 7 µs、256 的 46 µs；p99 从 5 µs 涨到 112 µs，且 256 这一档 spread 21.9%，标 `unstable`。

### 5. 批大小（linear 3 模块，capacity 8）

> 2.0 起该维度不存在：一次 `Process()` 只处理一条消息，`--batch` 参数也已删除。下表是 1.0 的历史
> 记录，不能与 §0.0 的 2.0 结果混读。

| batch | 吞吐 (msg/s) | CPU/消息 (µs) | 比上一档多花 (µs) | p50 (µs) | p99 (µs) | 稳定 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 2,571,834 | 1.153 | — | 3.016 | 7.031 | ok |
| 2 | 2,919,243 | 0.988 | -0.165 | 3.016 | 5.031 | ok |
| 4 | 3,155,601 | 0.931 | -0.057 | 2.016 | 5.031 | ok |
| 8 | 2,767,708 | 1.071 | +0.140 | 4.031 | 8.062 | ok |
| 16 | 2,025,843 | 1.453 | +0.381 | 9.062 | 16.125 | ok |

两句结论：

1. **batch 4 是甜点**：比 batch1 少 19% CPU/消息、吞吐高 23%；batch 8 已回落 12%，batch 16 掉 36% 且 p50 涨到 9 µs。
2. **归因是「凑批等待」**：capacity 只有 8，一批 16 条要等生产端把队列重新填几轮，`PullBatchMessage` 最多等 100 ms 超时才交付；所以 batch 不该明显大于 capacity。

### 6. 载荷（linear 3 模块，capacity 4）

复用同一块帧缓冲（框架开销口径）：

| 载荷 | 帧大小 | 吞吐 (msg/s) | CPU/消息 (µs) | 比 none 多花 (µs) | p99 (µs) |
| --- | --- | --- | --- | --- | --- |
| none | 0 | 2,481,762 | 1.169 | +0.000 | 4.031 |
| 1080p-yuv420 | 2.97 MiB | 2,361,255 | 1.251 | +0.082 | 4.031 |
| 1080p-rgb | 5.93 MiB | 2,377,994 | 1.240 | +0.070 | 5.031 |
| 2k-yuv420 | 5.27 MiB | 2,380,797 | 1.208 | +0.039 | 5.031 |
| 2k-rgb | 10.55 MiB | 2,382,874 | 1.228 | +0.058 | 5.031 |

每帧新建（解码器口径，含分配与写零）：

| 载荷 | 帧大小 | 吞吐 (帧/s) | CPU/消息 (µs) | p50 (µs) | p99 (µs) |
| --- | --- | --- | --- | --- | --- |
| 1080p-rgb | 5.93 MiB | 692 | 1797.610 | 3600.000 | 7264.000 |
| 2k-rgb | 10.55 MiB | 476 | 2472.190 | 4960.000 | 9792.000 |

两句结论：

1. **复用模式里帧大小几乎不影响框架成本**：0 到 10.55 MiB 的吞吐都在 2.36–2.48M（差约 5%），CPU/消息 1.17–1.25 µs——这是「Message 拷贝只是引用计数」的实测。
2. **每帧新建掉到 692 / 476 帧/s**（约 3400 倍），CPU/消息 1797.6 / 2472.2 µs，p50 3.6 / 4.96 ms：这是 malloc + 写零的成本，不是框架的。

### 7. 扇出与融合（diamond，capacity 8，5 s × 3）

非融合（sink 各读各的分支消息，一条分支消息算一条）：

| 分支数 | 消息/s | 帧/s | 每帧 CPU (µs) | 比上一档多花 (µs) | p50 (µs) | p99 (µs) | 稳定 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 2,583,181 | 2,583,181 | 1.143 | — | 2.016 | 6.031 | ok |
| 2 | 3,992,591 | 1,996,296 | 1.958 | +0.815 | 2.016 | 11.062 | ok |
| 3 | 4,515,944 | 1,505,315 | 3.255 | +1.297 | 3.016 | 15.062 | ok |
| 4 | 4,753,142 | 1,188,286 | 4.886 | +1.630 | 3.016 | 21.125 | ok |
| 6 | 4,938,732 | 823,122 | 9.298 | +4.412 | 4.031 | 32.250 | ok |
| 8 | 4,949,565 | 618,696 | 14.877 | +5.579 | 5.031 | 53.250 | ok |

融合（`--sync-inputs`，sink 收到一条融合消息 = 一帧）：

| 分支数 | 帧/s | 每帧 CPU (µs) | 比上一档多花 (µs) | p50 (µs) | p99 (µs) | 稳定 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1,144,116 | 2.564 | — | 17.125 | 23.125 | ok |
| 2 | 854,930 | 4.594 | +2.029 | 23.125 | 31.125 | ok |
| 4 | 594,751 | 9.999 | +5.406 | 34.250 | 43.250 | ok |
| 8 | 361,133 | 26.749 | +16.750 | 55.250 | 72.500 | ★ |

两句结论：

1. **非融合扇出只加成本、不加帧率**：每多一个分支，每帧 CPU 从 1.14 涨到 14.88 µs（约 13 倍），帧率从 2.58M 掉到 618K；sink 单线程串行收全部分支，分支越多每帧等得越久。
2. **融合更贵**：2 分支 855K 帧/s vs 非融合 2.00M，每帧 CPU 4.59 vs 1.96 µs（2.3 倍）；8 分支 361K 帧/s、26.75 µs/帧，且这一档 spread 13.9% 标 `unstable`。

### 8. 负载节点（linear 3 模块，capacity 4，`--batch 1`）

把「框架空转」换成「每帧真有活干」：compute 是忙等（sin × cos 迭代），memory 是 memcpy，delay 是等待。

| 负载 | 参数 | 吞吐 (msg/s) | CPU/消息 (µs) | 比上一档多花 (µs) | p50 (µs) | p99 (µs) | 稳定 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| compute | 500 次 | 311,026 | 9.619 | — | 22.125 | 28.125 | ok |
| compute | 2000 次 | 51,148 | 53.499 | +43.880 | 67.500 | 225.000 | ok |
| compute | 5000 次 | 17,868 | 107.669 | +54.170 | 219.000 | 572.000 | ok |
| memory | 4096 B | 1,847,891 | 1.587 | — | 3.016 | 4.031 | ok |
| memory | 65536 B | 385,248 | 7.683 | +6.096 | 18.125 | 25.125 | ok |
| memory | 524288 B | 57,902 | 48.839 | +41.156 | 108.500 | 211.000 | ok |
| delay | 2 ms | 419 | 81.342 | — | 14400.000 | 15552.000 | ok |
| delay | 5 ms | 188 | 65.582 | -15.759 | 31872.000 | 33024.000 | ok |
| delay | 10 ms | 98 | 95.468 | +29.886 | 61696.000 | 63232.000 | ok |

两句结论：

1. **compute / memory 的吞吐随工作量近似倒数下降**：compute 500→5000 次，吞吐 311K→17.9K msg/s（CPU/消息 9.62→107.67 µs）；memory 4 KiB→512 KiB，吞吐 1.85M→57.9K（CPU/消息 1.59→48.84 µs）。
2. **delay 只吃等待不吃 CPU**：2/5/10 ms 三档 419/188/98 msg/s，核数 0.034/0.012/0.009；p50 14.4/31.9/61.7 ms 大于 delay 本身，是因为 capacity 4 的队列在排队，不是 sleep 精度——这里用的是高精度 waitable timer。


delay 档的「比上一档多花」会出现负数：等待本身不烧 CPU，CPU/消息主要由排队与自旋决定。这一维度只读吞吐、核数和 p50。

### 9. 外部注入（`--topology inject`，3 个模块，capacity 8）

主线程扮演外部解码器，用 `Pipeline::Push` / `TryPush` 往 passive source 里送消息。

| 模式 | 吞吐 (msg/s) | CPU/消息 (µs) | p99 (µs) | 尝试推送 | 被拒重试 | 停机 (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| block（Push 阻塞） | 2,802,874 | 1.048 | 6.031 | 14,014,535 | 0 | 8.37 |
| try（TryPush 重试） | 2,927,649 | 0.998 | 6.031 | 14,638,413 | 5,743,614 | 14.65 |

读法：两种模式吞吐与 CPU/消息几乎一样（2.803M vs 2.927M，差值在噪声内）；`try` 模式约 39% 的尝试撞上满队列并重试，但没有变成丢帧——`cov,` 全 ok。

### 10. 内存与停机（抽样）

| 配置 | RSS 起始 (MiB) | RSS 峰值 (MiB) | 停机 (ms) | 边最大深度 |
| --- | --- | --- | --- | --- |
| capacity 4, none | 5.8 | 5.8 | 0.19 | 4 |
| capacity 64, none | 5.8 | 5.9 | 0.20 | 64 |
| capacity 256, none | 5.8 | 5.9 | 0.21 | 256 |
| capacity 4, 1080p-rgb | 5.8 | 11.8 | 0.22 | 4 |
| capacity 4, 2k-rgb | 5.8 | 16.4 | 0.23 | 4 |
| 16 模块, capacity 8 | 6.0 | 6.3 | 15.60 | 8 |
| 8 分支 | 5.9 | 6.1 | 0.71 | 8 |
| 8 分支融合 | 6.0 | 6.2 | 0.67 | 8 |

读法：空载荷常驻约 5.8 MiB；复用帧时 1080p-rgb 只涨到 11.8、2k-rgb 涨到 16.4 MiB——队列里放的是同一块帧的引用，不是每槽一份。16 模块的停机 15.6 ms 明显高于浅链（约 0.2 ms），因为要等 15 个 worker 排空退出。

### 11. 已知不稳 / 还没测

- **标了 `unstable` 的档一律不读**：`d2-raw`（14.8%）、`d6-raw`（16.7%）、`d6-rawalloc`（29.6%）、`capacity 256`（21.9%）、`join 8 分支`（13.9%）。其余档重跑后都在 10% 以内。
- **深度拐点区 18–28 模块**：首轮和 5 次复测里多数 arms 的 spread 在 15–126%，这是 P/E 混合调度下线程落点每次不同导致的；`d18-fw-b1` 复测后稳定（8.3%），`d20-fw-b4` 也稳定（5.6%），其余按表中 ★ 处理，不引用单值。
- **三层拆分只取浅档**：6 个模块以上裸基线开始交叉（噪声大于差值），§2 已按 3/4/5 模块取样。
- **没跑 `--micro-observer`**：观测微基准只在早期另一台机器上量过（约 40 ns/消息）。
- **5 s × 3 是本次统一口径**：10 s 长跑没做。
- **本附录只对台式机有效**：与其它机器的数据不许混读，只能比趋势。
- **线程池（v1.1 `--pool-size`）已测**：见 §14；结论是线程数换吞吐，默认仍为每模块一线程。
- **下版优化清单**：本报告暴露的框架问题（跨 P 核断崖、低速率定时器地板、每消息固定开销、fan/join、批处理语义）已整理进 [`NEXT-VERSION.md`](../NEXT-VERSION.md) §3.4，并带验收阈值。

### 12. 复现

命令按版本分成两组。第一组是 1.x 的原始命令集，包含 2.0 已删除的 `--batch`；
在当前构建上这些命令会失败，只用于复现上方的历史表。第二组是当前 2.0+ 的等价命令。

**1.x 历史命令（`--batch` 已不存在）：**

```powershell
# 深度（1.x 框架 batch1，与裸基线同口径）
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 16 --capacity 8 --duration 5 --repeat 3 --batch 1
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 18 --capacity 8 --duration 5 --repeat 5 --batch 1
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 40 --capacity 8 --duration 5 --repeat 3 --batch 1

# 三种裸基线
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 8 --capacity 8 --duration 5 --repeat 3 --baseline raw
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 8 --capacity 8 --duration 5 --repeat 3 --baseline raw-alloc
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 8 --capacity 8 --duration 5 --repeat 3 --baseline raw-message

# 容量 / batch / 载荷 / 观测
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 16 --duration 5 --repeat 3 --batch 4
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 8 --duration 5 --repeat 3 --batch 8
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --payload 1080p-rgb --payload-fresh --duration 5 --repeat 3 --batch 4
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 8 --duration 5 --repeat 3 --batch 4 --observe none

# 扇出 / 融合
.\build\benchmarks\Release\pipeline_benchmark.exe --topology diamond --branches 8 --capacity 8 --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology diamond --branches 4 --capacity 8 --duration 5 --repeat 3 --sync-inputs

# 负载 / 注入
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 4 --duration 5 --repeat 3 --batch 1 --workload compute --compute-iters 2000
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 4 --duration 5 --repeat 3 --batch 1 --workload delay --delay-us 2000
.\build\benchmarks\Release\pipeline_benchmark.exe --topology inject --modules 3 --capacity 8 --duration 5 --repeat 3 --push-mode block
```

**2.0+ 当前命令（框架攒批已删除）：**

```powershell
# 深度
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 16 --capacity 8 --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 18 --capacity 8 --duration 5 --repeat 5
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 40 --capacity 8 --duration 5 --repeat 3

# 三种裸基线
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 8 --capacity 8 --duration 5 --repeat 3 --baseline raw
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 8 --capacity 8 --duration 5 --repeat 3 --baseline raw-alloc
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 8 --capacity 8 --duration 5 --repeat 3 --baseline raw-message

# 容量 / 载荷 / 观测
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 4 --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 8 --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 16 --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --payload 1080p-rgb --payload-fresh --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 8 --duration 5 --repeat 3 --observe none

# 扇出 / join
.\build\benchmarks\Release\pipeline_benchmark.exe --topology diamond --branches 8 --capacity 8 --duration 5 --repeat 3
.\build\benchmarks\Release\pipeline_benchmark.exe --topology diamond --branches 4 --capacity 8 --duration 5 --repeat 3 --sync-inputs

# 负载 / 注入
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 4 --duration 5 --repeat 3 --workload compute --compute-iters 2000
.\build\benchmarks\Release\pipeline_benchmark.exe --topology linear --modules 3 --capacity 4 --duration 5 --repeat 3 --workload delay --delay-us 2000
.\build\benchmarks\Release\pipeline_benchmark.exe --topology inject --modules 3 --capacity 8 --duration 5 --repeat 3 --push-mode block
```

取数：`grep "^stat,"` 拼阶梯；`grep "^cov,"` 查覆盖率；`grep "^csv,"` 看单次样本。

### 13. 工作区

本附录对应的基准工具改动已随 `31b4420`（v1.0.0）提交；报告中的数字都来自该提交构建的 `pipeline_benchmark`。`benchmarks/` 之外的 `docs/` 是本地笔记，不在仓库内。


### 14. 线程池（v1.1 实验，`--pool-size N`）

`PipelineContext::WithThreadPoolSize(N)` 把非融合模块交给 N 个共享线程：模块按注册顺序固定绑定到 `index % N` 个线程，每个线程用非阻塞 `StepOnce()` 推进自己槽内的模块；融合模块（`--sync-inputs`）始终保留独立线程。`N = 0`（默认）就是 1.0 的“每模块一条线程”。

共享线程上不能阻塞 push（被填满的边的消费者可能正在同一线程），所以池模式用**精确配额背压**：`Worker::OutputRoom()` 取最紧输出边的剩余槽位，`StepOnce()` 每轮最多取 `min(batch, room)` 条。每条边只有一个生产者，room 只会变大，因此不溢出、不丢帧——所有池化配置的 `cov` 都是 `ok`。

下表是同一台机器、同一份代码、5 s × 1；两列平台分别是 Windows/MSVC 与同机 WSL2/g++ 9.4。

| 场景（linear） | Win pool 0 | Win pool 4 | WSL pool 0 | WSL pool 4 | WSL pool 8 |
| --- | --- | --- | --- | --- | --- |
| 4 模块 cap 16 | 3.141 M | **1.742 M（55%）** | 3.147 M | **2.808 M（89%）** | — |
| 4 模块 cap 16，pool 2 | 3.141 M | 2.177 M（69%） | 3.147 M | 2.248 M（71%） | — |
| 4 模块 cap 1024 | 3.540 M | 3.140 M（89%） | 3.638 M | 3.399 M（93%） | — |
| 16 模块 cap 8 | 2.229 M | 0.946 M（42%） | 1.274 M | 0.950 M（75%） | 1.378 M（108%） |
| 4 模块 cap 16 + compute 500 | 0.639 M | 0.441 M（69%） | 0.409 M | 0.399 M（98%） | — |

结论：池化是**线程数换吞吐**，且换多少**强依赖 OS 调度器**。

- **Windows/MSVC**：浅边 + 深链最吃亏，16 模块 cap 8 下 pool 8 只剩 23%（0.514 M vs 2.229 M），4 模块 cap 16 也只有 55%。瓶颈是满边交接：被阻塞的槽要等下一轮才被重新调度，深链把这段延迟逐跳累加。
- **WSL2/g++**：同一份代码好得多——4 模块 cap 16 有 89%，cap 1024 有 93%，16 模块 cap 8 用 8 个线程反而**超过**基线 8%（1.378 M vs 1.274 M）。
- **两平台差 20–34 个百分点**：不是代码路径不同（`cov` 都是 ok），而是“被阻塞的线程多久能被重新调度”不同：Linux 上池线程一直可运行（非阻塞 + `pause`），MSVC 下更多时间花在调度切换与就绪队列上。
- **默认仍是每模块一线程**（`pool = 0`），池是 opt-in。要拿到“少线程且不掉吞吐”，还差一步：per-module 完成信号 + 有界阻塞（`NEXT-VERSION.md` §3.1 的 L2 下一步）。

#### 14.1 同机 A/B：v1.0.1 对比池化（2026-11-20 补测）

上一节是 5 s x 1 的粗测。这里换成同机、同源码族的两份二进制：`v1.0.1`（tag 构建）与分支构建，各 5 s x 1 预热 + 3 次取中位。
先回答“不改配置会不会变慢”：**`pool = 0` 与 v1.0.1 走同一条代码路径，实测落在噪声内**（+2.0% / +1.1%，p50 一致）。

| 场景（linear） | v1.0.1 | 分支 pool 0 | 分支 pool 2 | 分支 pool 4 | 分支 pool 8 |
| --- | --- | --- | --- | --- | --- |
| 4 模块 cap 16 / MSVC | 3.226 M | 3.291 M（+2.0%） | 2.134 M（65%） | 1.662 M（50%） | — |
| 16 模块 cap 8 / MSVC | 2.221 M | 2.246 M（+1.1%） | — | 0.855 M（38%） | 0.480 M（21%） |
| 4 模块 cap 16 / WSL2 | — | 3.483 M | 2.482 M（71%） | 3.127 M（90%） | 3.014 M（87%） |
| 16 模块 cap 8 / WSL2 | — | 1.130 M（spread 25%，不稳） | 0.668 M（59%） | 1.123 M（99%） | 1.478 M（131%） |

两个新事实：

- **WSL2、16 模块 cap 8：pool 4 用 3.98 核跑出和 pool 0（11.61 核）相同的吞吐**（1.123 M vs 1.130 M），
  代价是 p50 从 29 µs 升到 58 µs。同样交付能力，CPU 只要三分之一。
- **WSL2、同场景 pool 8 到 1.478 M（+31%）**，但 pool 0 的中位 spread 25%，只能当区间读（930 K–1.215 M）。

结论不变：池化在 MSVC 上仍是负收益（深链 -62% … -79%），在 Linux 上从“接近持平”变成
“少线程不掉吞吐、深链还能更高”；默认 `pool = 0` 保持不变。

#### 14.2 回归检查：pool = 0 与 v1.0.1 横向对比（2026-11-20，合并后）

v1.0.1 合进分支后，同一个二进制里 `pool = 0` 走的就是旧路径。为了确认“合并没把老路径改慢”，
拿 `v1.0.1` tag 构建的二进制与合并后二进制做同机横向矩阵（`--duration 5 --repeat 3`，中位；M msg/s）：

| 配置 | v1.0.1 | 合并后 pool 0 | Δ |
| --- | --- | --- | --- |
| linear 3 cap 8 | 3.315 | 3.330 | +0.4% |
| linear 4 cap 16 | 3.322 | 3.390 | +2.1% |
| linear 8 cap 16 | 2.824 | 2.883 | +2.1% |
| linear 16 cap 8 | 2.224 | 2.177 | -2.1% |
| linear 4 cap 64 | 3.440 | 3.321 | -3.4% |
| linear 4 cap 16, batch 1 | 2.680 | 2.688 | +0.3% |
| linear 4 cap 16, 1080p | 2.989 | 2.941 | -1.6% |
| linear 4 cap 16, compute 500 | 0.634 | 0.632 | -0.3% |
| diamond 2 cap 8, sync | 1.230 | 1.285 | +4.5% |
| inject 6 cap 64 | 3.581 | 3.345 | -6.6% |

差异超过 ±2% 的六个配置又用 `--repeat 7` 复跑（交替先后顺序）：L4c16 +2.9%、L8c16 -0.5%、
L16c8 +1.5%、L4c64 +1.3%、D2c8 +4.4%、I6c64 -3.7%；两边的 min–max 区间全部重叠
（例如 I6c64 是 3.291–3.634 对 3.303–3.542），且符号不一致。结论：**合并后的 pool = 0 与 v1.0.1
落在同一噪声带内，没有系统性回归**；单次 5 s 的 p50 会双峰跳（2 µs 与 8–10 µs 之间），
延迟列的对照只能看区间，不能看单次中位。

#### 14.3 池化热路径：四刀下去，买到了多少（2026-11-20）

池化路径（pool > 0）比串行路径多花时间的地方就四处：槽轮本身
（`ThreadPool::Loop`）、`Worker::StepOnce()`、每 turn 一次的 `OutputRoom()`
扫描、每 turn 一个的批量 vector。这四处各切了一刀，全部只影响池化路径：

1. `StepOnce()` 每次调用只测一次 `OutputRoom()`，不再每 turn 测。每条边只有
   一个生产者，所以"本地预算按本次产出递减"对该语义是精确的；`ThreadPool::Loop`
   末尾也不再重扫所有边，改读 `Worker::BlockedOnOutputs()`。
2. 拉取路径走一条平铺的输入队列 vector，不再每 turn 对队列名做字符串哈希。
3. `StepOnce()` 复用一个批量缓冲；原先每 turn 新建一个 vector（分配器占池化
   profile 的 6.3%）。
4. 生产者和消费者落在同一个槽位上的边被标记为 local：其队列跳过 `seq_cst`
   发布存储和唤醒检查，因为两端是同一个线程。`SpscQueue::SetLocalMode()` 由
   `ThreadPool::Start()` 在任何 worker 线程存在之前调用。

| 配置（5 s × 3） | pool 0 | pool 4 | 池化 / 串行 |
| --- | --- | --- | --- |
| L4cap16，MSVC | 3.468 M | 2.197 M | 63% |
| L16cap8，MSVC | 2.470 M | 1.002 M | 41% |
| L4cap16，WSL2 | 3.689 M | 3.472 M | 94% |
| L16cap8，WSL2 | 1.575 M | 1.855 M | 118% |

这张表比之前的表多说了两件事：

- **差距来自背压，不来自每消息的常规工作。** 把容量放大到 1024、边几乎不填满时，
  pool4 在两个平台上都是串行的 89–93%；同一份二进制把容量换回 16，MSVC 上就掉到
  63%。按消息收的税不会随容量变，背压会。
- **Windows 与 Linux 不一致，损失全在 Windows。** WSL2 上池化基本打平（L4）甚至
  反超（L16）；MSVC 上只有 40–63%。区别在 blocked 分支（`Pause()` 自旋）和
  Windows 对四个自旋线程的调度，不在队列本身。

第四刀单独看曾给出 +24.6%（Windows L16cap8 pool4，0.794 → 0.989 M），但同一对二进制在下一批里只有 +0.3%（0.999 → 1.002 M），所以这一刀目前只能算**未证实**；前两刀（统一时钟读取、room 单次测量）的收益远大于噪声，这一刀不是。

测量告示（故意写进文档）：同一份二进制在不同时段复跑，最多漂移 70%（L4cap16
pool4 出现过 1.24–1.42 M 与 2.07–2.10 M 两簇），所以本节 10% 以内的
差异不可信；表中每个数是三次 5 s 的中位，pool4 行是把进程钉到 8 个 P 线程上取的。

#### 14.4 修复：空闲退避的单位错了一个数量级（2026-11-21）

§14.3 把池化与 p0 的差距记成了"背压 + 派发"，但 MSVC 上 p4/p0 只有 63–68%，WSL2 却打平，
这个平台差异一直没解释。根因不是池化的固有开销，而是 `ThreadPool::Loop()` 的空闲退避：

- `sleep_for(10us)` / `sleep_for(50us)` 在 MSVC 上被 `chrono::ceil<milliseconds>` 向上取整成
  `Sleep(1)`，而 `Sleep(1)` 等的是系统 tick——实测平均 **1.907 ms**（有 `timeBeginPeriod(1)`），
  默认分辨率下 **15.374 ms**；
- 池线程靠轮询，`push` 不唤醒它，所以一次停泊就是这一级流水线停一个 tick，cap 16 的边后面整队堵住；
- 诊断计数：sink 线程 5 s 内 `sleep10=756` 次，`tscIdle ≈ 1.96 s`（约 40% 的墙钟）。

修复 `8e628b0`：退避阶梯改成"4096 轮 PAUSE → 4096 轮 yield → 1 ms 停泊"，门槛用轮数而不是微秒。

| 配置（5 s × 3，cpus 8） | 修复前 | 修复后 | 变化 |
|---|---|---|---|
| L4cap16 p4 | 2.221 M / 3.475 核 / p50 9.06 µs | 3.019 M / 3.958 核 / p50 8.06 µs | +36% |
| L4cap16 p0 | 3.267 M / 3.875 核 | 3.225 M / 3.876 核 | 噪声内 |
| L16cap8 p4 | 0.980 M / 3.486 核 | 1.411 M / 3.961 核 | +44% |
| p4 / p0 | 68.0% | **93.6%** | — |

残余 6–7% 是轮询设计本身（空 `StepOnce` + 每批只拿约 2.4 条），不是这个 bug。
详细机制、API 对照与终端对照见 [`TIMERS.md`](TIMERS.md)。

#### 14.5 修复后重测：池化 vs 非池化，双平台（2026-11-22）

协议：矩阵 `--duration 300 --repeat 2`（另有 1 次预热，每配置 3 × 5 分钟）；扫描段
`--duration 60 --repeat 2`，只用来对照窗口长度。`pool 0` 不钉核，`pool N` 钉到 2N 个逻辑核
（`--cpus 2N`）。两平台同一份 HEAD（含 `8e628b0` 的退避修复与 `98d3790` 的封装）。所有池化运行
`coverage: ok`。

**表 1 · 300 s 矩阵（中位；括号内为两次的范围）**

| 配置（linear） | Windows | pool/p0 | WSL2 | pool/p0 |
| --- | --- | --- | --- | --- |
| L4cap16 p0 | 2,876,440（2.845–2.907 M） | — | 3,742,427（3.717–3.768 M） | — |
| L4cap16 p4 | **3,015,422**（2.939–3.092 M） | **104.8%** | 3,633,264（3.600–3.666 M） | 97.1% |
| L16cap8 p0 | 2,625,565（2.587–2.664 M） | — | **767,206**（750–784 K） | — |
| L16cap8 p4 | 1,489,342（1.470–1.509 M） | 56.7% | 1,930,952（1.915–1.947 M） | 251.7% |
| L16cap8 p8 | 2,109,795（2.093–2.126 M） | 80.4% | 2,573,464（2.569–2.578 M） | 335.4% |

**表 2 · 60 s 扫描（同批、同构建，只作窗口对照）**

| 配置 | Windows | WSL2 |
| --- | --- | --- |
| L16cap8 p0 | 2,688,464 | 691,074 |
| L16cap8 p4 | 1,422,041（52.9%） | 1,894,718（274%） |

Windows 的 60 s 与 300 s 比值只差 3.8 个百分点（52.9% vs 56.7%），**窗口长度不是主因**；
WSL2 深链 p0 在两个窗口里都落在慢态（691 K / 767 K）。

**表 3 · 每核吞吐（M msg/s/核）与每消息周期（cycles 取 csv 最后一列，TSC 校准值见 §1.2）**

| 配置 | Win 每核 | Win cycles | WSL 每核 | WSL cycles |
| --- | --- | --- | --- | --- |
| L4cap16 p0 | 0.728 | 4,706 | 0.945 | 3,616 |
| L4cap16 p4 | 0.757 | 4,513 | 0.908 | 3,764 |
| L16cap8 p0 | 0.169 | 20,249 | 0.075 | 45,354 |
| L16cap8 p4 | 0.374 | 9,138 | 0.483 | 7,083 |
| L16cap8 p8 | 0.265 | 12,909 | 0.322 | 10,627 |

**WSL2 的批次间差异（上表里“慢态”指的就是这个）**

- 同一二进制、同一参数（`L16cap8 p0`）在 WSL2 上今天测到两簇数值：**0.69–0.90 M**
  （四次独立测量：691 K、742 K、901 K、767 K）与 **2.39–2.59 M**（12:00 那批 60 s × 3）。
  Windows 同配置稳定在 2.63–2.69 M。
- 这不是窗口长度造成的（60 s 与 300 s 都落在同一簇），也不是 VM 生命周期：
  `wsl --shutdown` 重建 VM 后仍从 742 K 到 901 K，没有回到快簇。
- 宿主侧采样（Windows `Get-Counter '\Processor Information(*)\% Processor Time'`，
  P 核 = 0–15、E 核 = 16–27，先由 `GetSystemCpuSetInformation` 确认核型）：
  空闲时 P 平均 ~20%、E ~4%；慢簇运行时 **12 个 E 核全忙、均值 ~60%**，P 仅 ~45%；
  池化快批（p4 1.86 M）E 均值 ~20%。慢簇确实把大量工作压在 E 核上，但快批也用到 E 核，
  所以这只是**相关，不是因果**。
- 因此：WSL2 深链 `p0` 的绝对值只能按区间引用，不按单次数值；池化侧（p4 / p8）在两簇里都稳定
  （1.89–1.93 M / 2.57 M），不受影响。

**验收口径（2026-11-22 定）**：以 **Windows 的 p0 / p4 与 WSL2 的 p4** 为准；
WSL2 深链 `p0` 只作为区间记录，不参与判定。浅链按 parity 验收（≥95%），深链不按吞吐比、
按每核效率验收（p4 ≥2× 每核、p8 ≥1.5×），否则“用 4 个核打出 4 个核的量”会被误判为失败。

#### 14.6 WSL2 的两态与线程数扫描（2026-11-23）

§14.5 里出现过一个没解释干净的现象：WSL2 上同一个二进制、同一组参数，深链 `pool 0` 会跑出
两簇相差 3 倍的吞吐。这一节把它钉成可判定的指标，并把线程数 8 / 12 / 16 单独列出来。

协议：`--duration 300 --repeat 1`（1 个 5 分钟预热窗口 + 1 个 5 分钟测量窗口，每配置约 10 分钟）；
`pool 0` 不钉核，`pool N` 钉到 2N 个逻辑核（`--cpus 2N`）。两平台同一份 HEAD。所有池化运行
`coverage: ok`。

**表 A：Windows / MSVC（300 s，同批）**

| 配置 | 吞吐 (msg/s) | 核数 | p50 (µs) | p95 (µs) | p99 (µs) | µs/消息 |
| --- | --- | --- | --- | --- | --- | --- |
| L4cap16 p0 | 2,858,586 | 3.95 | 7.03 | 14.06 | 15.06 | 1.383 |
| L4cap16 p4 | 3,002,675（105.0%） | 3.98 | 7.03 | 11.06 | 12.06 | 1.325 |
| L16cap8 p0 | 2,625,253 | 15.59 | 40.25 | 53.25 | 63.25 | 5.940 |
| L16cap8 p8 | 2,035,490（77.5%） | 7.96 | 22.12 | 41.25 | 47.25 | 3.912 |
| L16cap8 p16 | 2,527,911（96.3%） | 15.92 | 31.12 | 40.25 | 44.25 | 6.297 |

**表 B：WSL2（300 s，同批；两态在同一批里都出现了）**

| 配置 | 吞吐 (msg/s) | 核数 | p50 (µs) | p95 (µs) | p99 (µs) | µs/消息 |
| --- | --- | --- | --- | --- | --- | --- |
| L4cap16 p0 | 3,645,733 | 3.94 | 2.02 | 9.06 | 15.06 | 1.080 |
| L4cap16 p4 | 3,529,947（96.8%） | 4.00 | 8.06 | 9.06 | 16.12 | 1.133 |
| L16cap8 p0a（慢态） | 776,331 | 10.12 | 27.12 | 434.00 | 564.00 | 13.037 |
| L16cap8 p0b（慢态） | 658,593 | 9.82 | 27.12 | 454.00 | 580.00 | 14.917 |
| L16cap8 p8 | 2,587,774 | 8.00 | 25.12 | 34.25 | 48.25 | 3.092 |
| L16cap8 p12 | 2,313,519 | 12.00 | 20.12 | 38.25 | 55.25 | 5.187 |
| L16cap8 p16 | 2,863,602 | 16.00 | 26.12 | 39.25 | 56.25 | 5.587 |

**读法一：慢态的判据是尾巴，不是中位。** 两次 `p0` 的 p50 都是 27.12 µs，和池化（25.12 / 26.12 µs）
几乎一样；但 p95 / p99 是 434 / 564 µs 与 454 / 580 µs，而池化只有 34–39 / 48–56 µs。每消息 CPU
也同步从 3.1–5.6 µs 涨到 13–15 µs。也就是说，异常不是"每条消息都变慢"，而是**一小部分消息在
等唤醒**——这与 §16 的 profile 对得上：非池化每跳要 park / wake，WSL2 的唤醒延迟 p50 就有
43–46 µs（`handoff_lat` 探针）。池化路径不 park，所以两批都稳（2.588 M vs 2.580 M，前一批 60 s 的 p8）。

> 标注：p50 / p95 / p99 / µs/消息是**实测**；"慢态由 park/wake 与宿主放置导致"是**假设**，
> 证据是 §14.5 的宿主采样（慢批 12 个 E 核全忙）与 `wsl --shutdown` 清不掉，但还没做因果实验。

**读法二：8 / 12 / 16 线程。** 同样 16 个模块：

- **16 线程最快**：2,863,602 msg/s；
- **8 线程最省 CPU**：3.092 µs/消息（比 16 线程少 44.7%），吞吐只少 9.6%，尾延迟还更紧（p99 48.25 vs 56.25 µs）；
- **12 线程双输**：比 8 线程慢 10.6%，每消息 CPU 却多 67.7%（5.187 vs 3.092 µs）。`poolstats` 显示
  它的 idle 轮次占 51.5%，线程比模块少又不够少，一半轮次在空转。

结论：WSL2 用 **8 或 16**，不要 12；要吞吐选 16，要省 CPU 选 8。

**读法三：Windows 只是对照。** 浅链 `p4` 105.0%（无损），深链 16 线程 96.3%（几乎无损，且 p50 / p99
都比串行好：31.12 / 44.25 vs 40.25 / 63.25 µs），深链 8 线程 77.5%。Windows 的池化损失是另一个
问题（候选原因：核少之后每次交接更贵），本节的表只为对照，不在本节解释。

**验收口径（按本节数据）**

| 场景 | 阈值 | 实测 |
| --- | --- | --- |
| 浅链（4 模块） | ≥95% | Windows 105.0% / WSL2 96.8% |
| 深链（16 模块）16 线程 | ≥95% | Windows 96.3% / WSL2 110.6%（对 8 线程） |
| 深链 8 线程 | 允许 −20% 换 45% CPU | WSL2 持平；Windows 77.5%（不达标） |

**复现**

```bash
# Windows
build/benchmarks/Release/pipeline_benchmark.exe --topology linear --modules 16 --capacity 8 \
    --pool-size 16 --cpus 28 --duration 300 --repeat 1 --label W-L16cap8-p16
# WSL2（同一份源码）
/root/nf7/build-wsl/benchmarks/pipeline_benchmark --topology linear --modules 16 --capacity 8 \
    --pool-size 8 --cpus 16 --duration 300 --repeat 1 --label S-L16cap8-p8
```

原始日志：`accept_win.log`、`accept_wsl.log`（本机临时目录，不入库）。

### 15. 队列满策略：`--queue-full drop` / `drop-oldest`

#### 15.1 它做什么

`--queue-full drop` 打开 `QueueFullPolicy::kDropCurrent`：模块在广播前先看所有输出队列，
**只要有一条满了就整条消息丢掉**并计数（计入 `ModuleSnapshot::droppedTotal`），而不是阻塞在
`queue->push()` 上。默认 `block` 保持历史行为：阻塞，慢下游给上游施加背压。

丢弃点不在队列里，而在模块的发送路径：`Dispatcher::Broadcast` 先读 `queue->capacity()/getSize()`，
发现满就 `return`，消息**根本没有入队**。队列中已有的消息不会被驱逐（DropHead/DropTail 式
的策略是队列内部 evict，这里是入队前拒收）。`drop-oldest`
（§15.4）是它的反面：发送路径不阻塞，改为驱逐队首。

全有或全无是刻意的：如果一条消息只进了部分输出队列，join 组就永远等不到另一半，下游会挂到
`joinTimeoutMs` 超时为止。所以“丢”在这里不是“给快分支让路”，而是“这一帧不要了”。

#### 15.2 实测（i7-14700KF，MSVC，5 s × 3 中位）

| 场景 | 策略 | 交付/秒 | p50 µs | 核 | 运行期丢弃 | `cov` |
| --- | --- | --- | --- | --- | --- | --- |
| diamond 2 cap 4，branch_0 慢 2 ms（非 join） | block | 843 | 12,608 | 0.05 | 0 | ok |
| 同上 | drop | 814 | 10,048 | **1.05** | **30,945,511** | ok |
| diamond 2 cap 4，branch_0 慢 2 ms（join） | block | 407 | 17,792 | 0.99 | 0 | ok |
| 同上 | drop | 410 | 15,424 | **2.00** | **30,736,662** | ok |
| linear 4 cap 4，每 stage 延迟 1 ms | block | 678 | 19,584 | 0.03 | 0 | ok |
| 同上 | drop | 667 | 18,304 | **1.03** | **30,679,573** | ok |
| inject 6 cap 4（健康链） | block | 3.105 M | 6 | 5.88 | 0 | ok |
| 同上 | drop | 2.950 M | 5 | 5.93 | 1,839,919 | ok |

#### 15.3 结论：默认继续 `block`

1. **吞吐完全没变好**，反而在健康链上 −5%。这是全有或全无的直接后果：能交付的帧数仍然由最慢的
   那条路决定，丢帧只改变了“谁在等”，没有改变“谁快”。
2. **活性是买到的，代价是一整个核**：被堵的场景里 CPU 从 0.05 核涨到 1.05 核，因为生产者不再被
   队列挡住，会以每秒约 200 万条的速度空转丢弃（15 s 里丢掉 3,000 万条）。这不是免费的保险。
3. **join 链上更贵**（2.00 核）：每条被丢的帧本来要在两支上都占一次队列入队机会。
4. `cov` 在两种策略下都是 `ok`：策略丢弃在 `--queue-full drop` 下是预期结果，harness 把它计入
   `cov,` 行；默认策略下运行期出现丢弃仍然判 MISMATCH。

要继续做，正确的方向不是“丢得更多”，而是 ① 给丢弃加节流（丢完一条就退避一个 tick，别空转），
② 把策略下沉到**单边**（非 join 的扇出允许部分投递），③ 或者干脆用 `--push-mode try` 从源头
限速。三者都还没做。

#### 15.4 Drop-oldest：`--queue-full drop-oldest`（2026-11-29）

`--queue-full drop-oldest` 打开 `QueueFullPolicy::kDropOldest`，是队列满时的另一种活法：不拒收
新消息，而是**驱逐队首**（队列里最旧的那条），把新消息放进尾部，于是下游拿到的永远是最新
数据。驱逐只计入 `EdgeSnapshot::discardedTotal`；模块的 `droppedTotal` 保持 0——消息确实到达了
输出边、是在那里被淘汰的，不是在派发点被拒收。生产者也不再被阻塞：该策略下 `OutputRoom()`
不施加配额，发送路径就是“push，满了就覆盖最旧的一条”。

容量 64 的均衡链根本填不满边，所以策略必须在**过载**形状上测：`linear`，6 模块 / 5 条边，
capacity 64，8 个固定 CPU，stage 1 每帧延迟 2 ms，源不限速，30 s × 3 次取中位。
此时吞吐对所有策略都被瓶颈钉住，有信息量的是延迟与丢弃占比两列。

| 平台 | 策略 | 交付/秒 | p50 | p95 | p99 | 丢弃占比 | 核 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Windows（MSVC） | block | 417 | 317.44 ms | 325.63 ms | 329.73 ms | 0 | 0.10 |
| Windows（MSVC） | drop-oldest | 414 | 2,544 µs | 2,640 µs | 2,832 µs | 51.6% | 2.03 |
| WSL2（g++-11） | block | 474 | 276.48 ms | 280.58 ms | 280.58 ms | 0 | 0.17 |
| WSL2（g++-11） | drop-oldest | 474 | 2,224 µs | 2,320 µs | 2,544 µs | 52.8% | 2.11 |

`丢弃占比` = `cov` 行的 `discarded / pushed`。四行 `cov` 全 `ok`，residual 为 0；所有模块的
`droppedTotal` 与 `failedTotal` 都是 0。平台之间只比趋势，绝对值不跨机器比较（同第一部分口径）。

读法：

1. **延迟降两个数量级**：Windows 125×（p50 317.44 ms → 2.544 ms），WSL2 124×（276.48 ms →
   2.224 ms）。`block` 下一条帧要排在约 150 条、每条 2 ms 的队列后面；`drop-oldest` 下它只
   等瓶颈里正在处理的那一条。
2. **吞吐不动**（417 → 414，474 → 474）：sink 仍然按瓶颈速率排出，策略只决定“哪些帧到达”，
   不决定“到达多少”。
3. **代价是 CPU**：Windows 0.10 → 2.03 核（20×），WSL2 0.17 → 2.11 核（12.6×）。生产者不再被
   堵住，会以约 600–700 万次/秒的速度 push，其中一半左右是驱逐。§15.2 的 `drop` 同样用一个
   空转的生产者换活性，但保留旧帧；`drop-oldest` 还要为每次满队列多付一次驱逐。
4. **账单写在数据里**：全部产出的帧约有一半被丢掉（51.6% / 52.8%）。这就是该策略的定义——
   用完整性换新鲜度，只适合下游确实只要最新帧（实时预览、遥测）且能接受丢一半的场景。
5. **记账仍成立**：WSL2 第 1 次运行 `popped 98,777,339 + discarded 110,314,620 =
   pushed 209,091,959`，residual 0——驱逐从不被算作已交付。

结论：默认仍是 `block`。`drop-oldest` 是“要新鲜度、不要完整性”时的显式选择，不是无痛升级：
它多花一个忙核，并且静默丢掉一半输入。

**复现**

```bash
# Windows
build/benchmarks/Release/pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 \
    --cpus 8 --duration 30 --repeat 3 --queue-full block \
    --slow-stage 1 --slow-us 2000 --label overload-block
build/benchmarks/Release/pipeline_benchmark.exe --topology linear --modules 6 --capacity 64 \
    --cpus 8 --duration 30 --repeat 3 --queue-full drop-oldest \
    --slow-stage 1 --slow-us 2000 --label overload-drop-oldest
# WSL2（g++-11 构建，同一份源码）
/tmp/nf-wsl-build-g11/benchmarks/pipeline_benchmark --topology linear --modules 6 --capacity 64 \
    --cpus 8 --duration 30 --repeat 3 --queue-full drop-oldest \
    --slow-stage 1 --slow-us 2000 --label overload-drop-oldest
```

原始行：`comparison/results/drop-oldest-ab-windows.csv` 与 `...-wsl.csv`。

### 16. 归因案例：热路径上的两次时钟读取（2026-11-20）

#### 16.1 问题：p0 与 p4 的差距到底是谁的

在 `L4cap16`（linear 4 模块、capacity 16）上，MSVC 实测 `pool=0` 3.287 M msg/s、`pool=4` 1.946 M msg/s，差 40.8%。此前只有"池化开销"这一句猜测，没有任何可观察证据。

#### 16.2 方法：能看栈的采样

- Windows 的 xperf/wpr 采样导不出可用调用栈（ETL 407 MB、命令行没有符号化导出），改在 WSL2 上做。
- **必须带帧指针重编**：`-DCMAKE_CXX_FLAGS_RELEASE="-O2 -g -fno-omit-frame-pointer"`。不带时栈只有 2–3 层、满屏 `[unknown]`，只能看到"哪个函数占得多"，看不到"谁调用它"。
- 采样：`perf record -e cpu-clock -F 1999 -g --call-graph fp`，每配置 5 s、约 7.85 万样本；`perf script` 导出后用脚本画火焰图（自底向上，宽度 = 样本占比）。
- 两个被剖的进程：`L4cap16 pool=0`（1.185 µs/msg）与 `pool=4`（1.323 µs/msg）。

#### 16.3 发现：两边都在付同一笔钱

self time（占本进程样本）：

| 符号 | p0 | p4 | 归属 |
|---|---|---|---|
| `SpscQueue::PutIfSpace` | 21.98% | 19.72% | 入队交接，两个模型都付 |
| `__vdso_clock_gettime` | **14.74%** | **9.55%** | 纯浪费，见 16.4 |
| `SpscQueue::waitAndPopFor` | 12.64% | — | p0 的空等（1 ms 超时） |
| `Worker::PullBatchMessage` / `PullBatchNow` | 11.48% | 15.19% | 取批 |
| `ThreadPool::Loop` | — | 10.31% | 池调度器自身 |
| `Worker::StepOnce` | — | 6.50% | 单步派发 |
| `Module::Broadcast` | 6.20% | 5.24% | 发送路径 |
| `Worker::OutputRoom` | — | 2.49% | 每步扫输出边 |
| `__schedule` | — | 2.68% | 线程被换出 |

换算成绝对成本：

- 池化只有的部分（`Loop`+`StepOnce`+`OutputRoom`+`__schedule`）= 22.0% × 1.323 µs ≈ **0.29 µs/消息**；
- p0 只有的部分（`PullBatchMessage`+`waitAndPopFor`+`WorkLoop`）= 27.7% × 1.185 µs ≈ **0.33 µs/消息**。

**两者基本抵消**。所以"22% 正好解释 p4 慢出的 0.14 µs"是错的——0.29 ≠ 0.14；真实差距来自批填充方式、跨线程调度与缓存效应，不能记在"池化开销"这一个科目上。

#### 16.4 修复：关掉计时就别读钟

`Module::ProcessTimed`（`src/module/Module.cpp`）每条消息无条件读两次 `steady_clock::now()`（`started` 与 `elapsed`），即使 `EnableModuleTimings` 从未开启。改为只在 `CapturesModuleTimings()` 为真时读钟，否则 `elapsedMs = 0`（TRACE 日志保留）。

#### 16.5 结果（MSVC，5 s × 3 中位；WSL2 复核 5 s × 1）

| 配置 | 修复前 | 修复后 | Δ | µs/msg 前 → 后 | p50 前 → 后 |
|---|---|---|---|---|---|
| `L4cap16-p0` | 3.287 M | 3.698 M | **+12.5%** | 1.184 → 1.064 | 3.02 → 2.02 µs |
| `L4cap16-p4` | 1.946 M | 2.052 M | +5.5% | 1.852 → 1.655 | 9.06 → 8.06 µs |
| `L16cap8-p0` | 2.223 M | 2.484 M | +11.7% | 6.823 → 6.364 | 39.25 → 34.25 µs |
| `L16cap8-p4` | 0.952 M | 1.352 M | **+42.0%** | 3.709 → 2.716 | 52.25 → 36.25 µs |

WSL2 复核：`L4cap16-p0` 3.292 → 3.563 M（+8.2%）、`p4` 2.970 → 3.258 M（+9.7%）。

7 次重复复核（同机、交替顺序）：`L4cap16-p4` 2.123 → 2.241 M（+5.6%）、`L16cap8-p4` 0.853 → 1.202 M（+40.9%）。前者区间仍有重叠（2.025–2.288 vs 1.892–2.309），但 µs/消息 1.660 → 1.545、p50 10.06 → 8.06 一致，判为真实收益。

p4 的相对收益更大，因为它每消息的固定成本占比更高。同一份时钟开销删掉后，绝对吞吐都涨了，但 p4/p0 的比值从 59.2%（1.946/3.287）变成 55.5%（2.052/3.698）——单线程/模块模型吃得更多，池化的**相对**代价反而略微变大。

#### 16.6 剩下的与教训

- 修复后 profile 里 `clock_gettime` 从 14.74%→8.04%（p0）、9.55%→3.07%（p4）；剩下的来自 `SpscQueue::waitAndPopFor` 的 1 ms 超时等待，下一个候选是"有消息就取、没消息才看钟"或复用一个时间戳。
- 教训一：**注释里的成本假设会过期**。`Module::ProcessTimed` 原注释断言"复制 timing map 是热路径最大开销"，采样显示关掉计时的路径根本不做这次复制，而钟照读。
- 教训二：没有帧指针的采样只能看顶层 self，看不到调用链，很容易把"某个叶函数占 20%"误读成"这个函数该优化"，而真正该删的是一次没人要的 API 调用。

#### 16.7 复现

```bash
cmake -S . -B build-perf -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_CXX_FLAGS_RELEASE="-O2 -g -fno-omit-frame-pointer"
cmake --build build-perf --target pipeline_benchmark -j
perf record -e cpu-clock -F 1999 -g --call-graph fp -o p0.data -- \
  ./build-perf/benchmarks/pipeline_benchmark --topology linear --modules 4 --capacity 16 --duration 5
perf script -i p0.data > p0.txt
```

#### 16.8 又试了两条，都没留住

以后再有"热路径上还有钟"的直觉，先看这一节。

**第一条：`waitAndPopFor()` 的 deadline 读钟时机。** 原来的代码在自旋**之前**就
`const auto deadline = steady_clock::now() + timeout;`，即使自旋 20 µs 内就拿到了消息，
这次读钟也白付。改成自旋失败、确定要停车时才读，语义上只多一件事：一旦真的停车，
最多多等一个自旋预算（`kSpinBudgetMicros = 20` µs）。

| 配置（5 s × 3 中位） | Windows 改前 | 改后 | 变化 | WSL2 改前 | 改后 | 变化 |
| --- | --- | --- | --- | --- | --- | --- |
| L4cap16 p0 | 3.524 M | 3.464 M | −1.7% | 3.676 M | 3.605 M | −2.0% |
| L4cap16 p4 | 2.241 M | 2.269 M | +1.2% | 3.355 M | 3.273 M | −2.4% |
| L16cap8 p0 | 2.463 M | 2.415 M | −2.0% | 1.475 M | 1.428 M | −3.2% |
| L16cap8 p4 | 1.104 M | 1.091 M | −1.1% | 1.896 M | 1.875 M | −1.1% |

两个平台、四个配置，符号在零附近抖，没有一处收益超过本机的重复误差。

**第二条：`PullBatchMessage()` 的 Phase 2 每轮读钟。** 那里的
`steady_clock::now()` 只是判断 batch timeout（默认 100 ms），却跑在"队列恰好空一下"
的每一轮上。改成每 4 轮采样一次，最坏多等 4 个 1 ms 的停车。

| 配置（5 s × 3 中位） | Windows 改前 | 改后 | 变化 | WSL2 改前 | 改后 | 变化 |
| --- | --- | --- | --- | --- | --- | --- |
| L4cap16 p0 | 3.420 M | 3.473 M | +1.5% | 3.426 M | 3.482 M | +1.6% |
| L4cap16 p4 | 2.225 M | 2.080 M | −6.5% | 3.211 M | 2.899 M | −9.7% |
| L16cap8 p0 | 2.146 M | 1.860 M | −13.3% | 0.33 M（不稳） | 1.50 M | — |
| L16cap8 p4 | 1.283 M | 1.258 M | −1.9% | 1.654 M | 1.829 M | +10.6% |

这一轮里 L16cap8 在 WSL2 上的基线自己就散成 0.33–1.48 M（16 模块在 WSL 上历来不稳，
§14.3 已记过），Windows 的 −13.3% 与 WSL2 的 +10.6% 方向相反，只能判**噪声**。

**为什么两条都没换来吞吐：** 改后再采一次 profile（WSL2，p0，5 s，7.8 万样本）：
`clock_gettime` 合计 8.04% → 7.53%，而 `PullBatchMessage` 那一档仍是 2.55%——因为真正的
读钟点是 `waitAndPopFor()` 的 deadline，它属于第一条、已被回退。剩下的钟里约 3 个百分点
是 **harness 自己**：`SourceModule` 每条消息写 `creationTime`、`SinkModule` 每条消息读钟
算时延，都挂在 `Module::ProcessTimed` 的 `Process` 之下。要让这部分归零，只能把"测时延"
本身变成可选（`--no-latency`），那是测量成本，不是框架成本。

两条改动都已回退；真正留下的是 16.4 的那一处（关掉计时就不读钟）。

### 17. perf/round2 的优化与 A/B 结果（2026-12-02）

提交为 `perf/round2` 的 perf commit（基于 `8470137`）。本轮只改热路径实现，公开 API
不变；`m_tail` / `m_head` 与唤醒标志仍为 `seq_cst`。A/B 脚本是本地临时脚本，不随仓库跟踪。

#### 17.1 改动

| # | 文件 | 改动 | 预期作用 |
| --- | --- | --- | --- |
| 1 | `common/SpscQueue.hpp` | 容量为 2 的幂时 `SlotIndex()` 用 `& (N-1)` 代替 `% N` | 去掉热路径上的运行期除法（约 30–40 周期）；非 2 的幂仍取模 |
| 2 | `common/SpscQueue.hpp` | 自旋轮询拆分：进度每 16 tick、时钟与 shutdown 每 128 tick；重试每 4 tick 才重读一次 cached head | 减少自旋期间的读钟与跨核 cache line 争用 |
| 3 | `Message.hpp` | `GenerateMessageId()` 每线程按 64 个一块领取，线程内自增 | 每条消息一次 `lock xadd` 摊到 64 条一次；id 仍唯一，跨线程不保序 |
| 4 | `core/Worker.cpp` | 单输入边直接 `tryPop(0)`，跳过 `(cursor+i) % n` | 线性链上省一次取模、分支和 cursor 自增 |
| 5 | `core/Worker.hpp` | `PublishCounters()` 由 seq_cst fence 改为 release fence | 去掉写端每轮一次的全屏障 |
| 6 | `dispatcher/Dispatcher.*` | 缓存唯一订阅者，`Broadcast` 两个重载走快路径 | 跳过 `unordered_map` 遍历 |

#### 17.2 口径

m6、capacity 64、`--cpus 8`；每轮 `--duration 10 --repeat 1`，取 `csv,` 第 17 列
（`delivered/wall`）的逐轮中位数。A = `8470137` 构建，B = 本轮 perf commit 的构建
（两者源码差异就是 §17.1 这六项；之后只改过文档，源码未变）；同机 WSL2 g++-11，每轮先 A 后 B。

每行是一次对照：`N × 10 s` = N 轮、每轮 10 s；A/B 是这 N 轮的中位吞吐；`变化` =
(B−A)/A；`逐轮 B>A` = N 轮里 B 更快的轮数。方向看"逐轮 B>A"是否一边倒，幅度看中位差，
单轮本身的波动（约 2%–7%）比中位差还大时只能当区间。

#### 17.3 结果

| 场景 | A | B | 变化 | 逐轮 B>A |
| --- | ---: | ---: | ---: | ---: |
| empty，3 × 10 s（最终提交） | 3.899 M | 4.087 M | +4.8% | 3/3 |
| empty，7 × 10 s（06:45） | 4.439 M | 4.551 M | +2.5% | 7/7 |
| empty，5 × 10 s，B 先（反向校验） | 4.440 M | 4.636 M | +4.4% | 5/5 |
| compute，3 × 10 s（最终提交） | 0.223 M | 0.226 M | +1.3% | 2/3 |
| compute，7 × 10 s（06:45） | 0.379 M | 0.387 M | +2.1% | 5/7 |

#### 17.4 读法

- empty 方向可信（同会话 12/12 与最终 3/3 同向），幅度落在 **+2.5% ~ +4.8%**；
  20 s 窗口的中间版本测到过 +5.4%。
- compute 的符号在 −0.8% ~ +3.2% 之间翻转，**判噪声，不宣称提升**。
- 跨会话绝对值漂移约 7%（同一 HEAD 的 empty 中位 4.20–4.49 M），跨会话绝对值不可比。
- 本轮没有逐条改动的单变量对照，只有合并 A/B；表 17.1 的"预期作用"是机理推测，
  不是单独测得的收益。
- 同提交下 `nexusflow_tests` 236/236 通过（含 4 个新增回归用例）。

#### 17.5 复现

空链；compute 加 `--workload compute --compute-iters 500`：

```bash
./pipeline_benchmark --topology linear --modules 6 --capacity 64 \
    --duration 10 --repeat 1 --cpus 8 --label A
./pipeline_benchmark --topology linear --modules 6 --capacity 64 \
    --duration 10 --repeat 1 --cpus 8 --label B
```

## 第三部分：Message 时间戳 A/B（2026-12-03）

对比“每条 Message 构造读取一次墙上时钟”（A）与“MessageMeta 不再带 timestamp”（B）：

| 项 | 值 |
| --- | --- |
| A | `f268d57`，内置 timestamp，构造时读系统时钟 |
| B | `b926d6c`，移除内置 timestamp |
| 机器 | Intel i7-14700KF，Windows 11 |
| 编译器 | MSVC 19.40，Release |
| 绑定 | `--cpus 8`（前 8 个逻辑 CPU） |
| 命令 | `pipeline_benchmark --topology linear --modules 6 --capacity 64 --duration 10 --repeat 3 --cpus 8` |
| 负载 | 空链 `--workload none`；计算链 `--workload compute --compute-iters 500` |
| 观察 | 吞吐主数据用 `--observe none`；延迟另跑 `--observe full` |
| 原始数据 | [`comparison/results/message-timestamp-ab-windows-20261203.csv`](comparison/results/message-timestamp-ab-windows-20261203.csv) |

每个实现/负载跑 2 个 session，顺序交替；每个 session 为 10 s × 3 次测量，另含 1 次预热。

| 用例 | A session 中位 (msg/s) | B session 中位 (msg/s) | B/A |
| --- | ---: | ---: | ---: |
| 空链，observe none | 3,639,192 / 3,583,247 | 3,691,560 / 3,752,987 | +3.1%（两个 session 同向） |
| 计算链（500 iters），observe none | 426,572 / 423,649 | 421,441 / 426,744 | −0.2%（噪声） |
| 空链，observe full | 3,543,303 / 3,648,565 | 3,483,273 / 3,616,669 | −1.3%（落在 session 波动内） |

延迟（`observe full`，两个 session 的 p50 / p95 / p99，单位 µs）：

| 实现 | session 1 | session 2 |
| --- | --- | --- |
| A | 34.25 / 78.5 / 82.5 | 35.25 / 79.5 / 84.5 |
| B | 19.125 / 75.5 / 81.5 | 29.125 / 72.5 / 77.5 |

结论：

- 空链上 B 在 2 个 session 都高于 A，中位约 **+3.1%**；session 内 spread 为 1.9%–3.8%，是可测但不大的收益。
- 计算链相差 −0.2%，被计算负载掩盖，不能据此宣称收益。
- `observe full` 下 B 的 p50/p95/p99 在两个 session 都更低；p50 差异较明显
  （A 为 34.25/35.25 µs，B 为 19.125/29.125 µs），p95/p99 只低几微秒。只有两个
  session，这是方向性证据，不能宣称稳定的延迟收益。
- 同一 `observe full` 模式下 B 的吞吐约低 1.3%，落在 session 波动内；观测器本身的
  时钟读取成本两边相同，本对比只回答“消息构造路径是否更便宜”。
- 结果仅适用于同机、同编译器、同参数的 A/B；`COMPARISON.md` 未重跑，跨框架表保持不变。
