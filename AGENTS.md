# AGENTS.md — NexusFlow 框架开发规则

面向**在本仓库工作的 agent**。人类向总览见 `README.md`。本文件只写框架本体的
规则；扩展专属规程在 `extensions/<name>/AGENTS.md`。

容易变化的事实（示例清单、测试数量、构建选项默认值等）不在本文件维护；权威来源
与变更检查清单见 [`HARNESS.md` §4](HARNESS.md)。

---

## 1. 这是什么项目

**NexusFlow**：C++14 的数据流/DAG 流水线框架——`include/nexusflow/` + `src/`。
核心概念：`Message`（Copy-On-Write）、`Module`（每个模块一个工作线程）、
`Pipeline`（YAML 声明式建图 / `PipelineBuilder` 编程式建图）、`Dispatcher`
（每个订阅者各拿一份 Message 拷贝；Message 拷贝只是 shared_ptr 引用计数）、
`MetricsCollector`（命名空间 `nexusflow::profiling`，单轴计时 + p95 滑窗）。

可选功能（AI-Football 算法流水线等）放在 `extensions/<name>/`，通过
`-DNEXUSFLOW_EXTENSIONS=<name>` 启用。**框架核心不得依赖任何扩展**：核心
CMake、`cmake/include.cmake`、`examples/`、`benchmarks/` 里不出现具体扩展名。

| 路径 | 作用 |
| --- | --- |
| `include/nexusflow/` | 公开头文件（Message/Module/Pipeline/PipelineBuilder/ModuleFactory/MetricsCollector/Logging…） |
| `src/` | 框架实现：`base/`（Graph、队列）、`core/`（Worker）、`module/`（ModuleActor）、`dispatcher/`、`pipeline/impl/`、`common/`（MetricsCollector、Logging 实现） |
| `include/nexusflow/common/` | 公开的 header-only 容器/工具：`Any`、`ConcurrentQueue`、`Optional`、`ViewPtr`（`Nexusflow::nexusflow_common` INTERFACE target） |
| `tests/test/` | gtest 用例源码（目标 `nexusflow_tests`）；用例如何被发现与构建见 `tests/CMakeLists.txt` |
| `examples/` | 纯框架示例；清单与用途见 [`examples/README.md`](examples/README.md)，构建目标见 [`examples/CMakeLists.txt`](examples/CMakeLists.txt) |
| `benchmarks/` | 基准程序；测量协议与结果见 [`benchmarks/README.md`](benchmarks/README.md) 与 `benchmarks/PERFORMANCE*.md` |
| `cmake/` | `include.cmake`（第三方依赖 include）、`Summary.cmake`、`3rdparty/*.cmake`（第三方依赖集成：FetchContent 与 vendor） |
| `extensions/` | 可选扩展；机制与新增扩展见 [`extensions/README.md`](extensions/README.md) |
| `tools/` | 仓库级脚本（文档/发布一致性检查等） |

### 代码地图（改哪里找哪里）

| 想改的东西 | 文件 |
| --- | --- |
| 消息容器 / COW | `include/nexusflow/Message.hpp` |
| 版本宏 / 运行时版本 | `include/nexusflow/Version.hpp`（构建时由 `cmake/Version.hpp.in` 生成） |
| 模块基类（`Process` 单消息单输出 / 广播发送；`OnStop`/`OnError`/`OnDropped` 生命周期钩子；逐跳计时链默认关闭，用 `PipelineContext::EnableModuleTimings()` 打开） | `include/nexusflow/Module.hpp`、`include/nexusflow/ModuleTypes.hpp` |
| 流水线对外 API | `include/nexusflow/Pipeline.hpp`、`include/nexusflow/PipelineBuilder.hpp` |
| 交付参数（容量 / 队列满策略） | `PipelineBuilder::Build(capacity)` 或 YAML `graph.messageQueueCapacity`；`PipelineContext::WithQueueFullPolicy`；YAML `graph.queueFullPolicy` |
| 流水线实现 / 模块线程编排 | `src/pipeline/impl/PipelineImpl.hpp`、`src/module/ModuleActor.hpp`、`src/core/Worker.hpp` |
| 消息分发 | `src/dispatcher/Dispatcher.hpp` |
| YAML → DAG、拓扑排序 | `src/base/Graph.hpp`、`src/base/GraphUtils.*` |
| 模块注册 | `include/nexusflow/ModuleFactory.hpp` |
| 计时器 / profile（`nexusflow::profiling`，p95、单轴） | `include/nexusflow/MetricsCollector.hpp`、`src/common/MetricsCollector.cpp` |
| 运行期快照（边/模块计数、`ToString()`） | `include/nexusflow/Stats.hpp`、`src/common/Stats.cpp` |
| 计数器/快照的命名与并发规则 | 本文件 §5 |
| 容器/工具（Any、队列、Optional、ViewPtr、Timer） | `include/nexusflow/common/*.hpp` |
| 日志 | `include/nexusflow/Logging.hpp`（公开门面：Level/LoggerParam/LogRecord/LogSink/SetSink，不 include spdlog）+ `src/common/Logging.cpp`（spdlog 后端） |
| 每 pipeline 上下文（日志 sink / profiler / 自定义指标 / 停止令牌） | `include/nexusflow/PipelineContext.hpp`、`src/pipeline/PipelineContext.cpp` |
| 单测 | `tests/test/*.cpp` |

---

## 2. 构建

**C++14**（根 `CMakeLists.txt:5` → `set(CMAKE_CXX_STANDARD 14)`）；构建目录统一
叫 `build`（不要新建 `build-release` 之类的名字）。

```bash
# 配置（默认 WITH_TESTING/WITH_BENCHMARK/WITH_EXAMPLES 都是 ON）
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
# 增量构建
cmake --build build --parallel 16
```

启用扩展：`cmake -S . -B build -DNEXUSFLOW_EXTENSIONS=<name>`（详见
`extensions/README.md`）。

产物（Unix Makefiles）：库在 `build/src/libnexusflow.a`，测试在
`build/tests/nexusflow_tests`，示例在 `build/examples/<name>/<exe>`。这份树没有设置
任何 `*_OUTPUT_DIRECTORY`，所以是 CMake 的默认布局——**没有** `build/bin/` 或
`build/lib/`。多配置生成器（Visual Studio）落在 `build/<subdir>/<Config>/`，
例如 `build/src/Release/nexusflow.lib`。

安装/导出：`cmake --install build --prefix <dir>` 会装 `lib/libnexusflow.a`、
`include/nexusflow/**`（含 `include/nexusflow/common/`）与
`lib/cmake/Nexusflow/NexusflowConfig.cmake`（导出 `Nexusflow::nexusflow`、
`Nexusflow::nexusflow_common`，下游 `find_package(Nexusflow CONFIG)`）。
同一次 install 也会把 `spdlog`、`yaml-cpp` 装进同一 prefix（嵌套 FetchContent 默认
不装），因此导出的 target 能自解析依赖。

### 离线构建（无外网）

运行时依赖走 `FetchContent`（`cmake/3rdparty/`：spdlog、yaml-cpp、jsoncpp）；
googletest、google benchmark 与 Containers 的 CLI 解析头已经 vendor 到 `vendor/`
（版本与来源见 `vendor/README.md`），不再下载。离线时只需指向 spdlog / yaml-cpp：

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
      -DFETCHCONTENT_SOURCE_DIR_SPDLOG=$PWD/build/_deps/spdlog-src \
      -DFETCHCONTENT_SOURCE_DIR_YAML=$PWD/build/_deps/yaml-src \
      -DFETCHCONTENT_SOURCE_DIR_JSONCPP=$PWD/build/_deps/jsoncpp-src
```

`-DFETCHCONTENT_FULLY_DISCONNECTED=ON` **不行**：它会让 `spdlog::spdlog` /
`yaml-cpp` 这些别名目标不生成。

改名/搬迁构建目录时注意 cache 里的绝对输出目录（`CMAKE_*_OUTPUT_DIRECTORY`）
与生成物里的旧路径（如 `build/CMakeFiles/VerifyGlobs.cmake`）：换目录后先重新
`cmake -S . -B <dir>` 再 build。

### Windows（MSVC，已实测）

```bash
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DCMAKE_BUILD_TYPE=Release \
      -DFETCHCONTENT_SOURCE_DIR_SPDLOG=C:/Code/3rdparty/spdlog-1.15.3 \
      -DFETCHCONTENT_SOURCE_DIR_YAML=C:/Code/3rdparty/yaml-cpp-0.8.0
cmake --build build --config Release --parallel 16
./build/tests/Release/nexusflow_tests.exe
```

---

## 3. 测试

```bash
./build/tests/nexusflow_tests   # Unix（Makefiles 默认布局）；Windows 见上（build/tests/Release/）
```

- 用例与 suite 数量不写死在文档里：以 `./build/tests/nexusflow_tests --gtest_list_tests`
  或实际运行输出为准；CI 会把二进制里的数量与 `EXPECTED_TEST_COUNT`/`EXPECTED_SUITE_COUNT`
  比对，漂移即失败。
- 改框架（Message/Module/Pipeline/Dispatcher/Graph/Timer）**必须**跑；不要为了
  让测试通过而改测试语义。

---

## 4. 扩展

- 启用：`-DNEXUSFLOW_EXTENSIONS=<name>`（分号分隔多个）；未知名字在配置阶段
  `FATAL_ERROR`。
- 框架侧只做 `add_subdirectory("extensions/${ext}" "extensions/${ext}")`；扩展
  自己声明第三方依赖、自己的目标与 install 规则。
- `-DNEXUSFLOW_EXTENSIONS` 为空时，删除整个 `extensions/` 目录不得影响框架构建。
- 新增扩展的写法与验收标准见 [`extensions/README.md`](extensions/README.md)。

---

## 5. 计数器与快照的命名/并发规则

写新的运行期指标时按这一节走（速查见 [`docs/design/telemetry.md`](docs/design/telemetry.md)，设计讨论见 [`docs/design/telemetry-design.md`](docs/design/telemetry-design.md)）。

**命名**

| 后缀/形式 | 含义 | 例子 |
| --- | --- | --- |
| `*Total` | **累计计数**："发生了几次"，只增不减；两次快照相减才有意义 | `pushedTotal`、`poppedTotal`、`discardedTotal`、`processedTotal`、`droppedTotal`、`joinExpiredTotal`、`failedTotal` |
| `*Ms` | 毫秒值；**不要**在毫秒值上用 `*Total`——"total 多少毫秒"在 `items` 旁边读起来像计数 | `sumMs`（样本耗时之和）、`avgMs`、`p95Ms`、`p99Ms`、`minMs`、`maxMs`、`windowSpanMs`、`drainInputsMs`、`exitLoopMs`、`stopPipelineMs` |
| 无后缀名词 | 此刻的瞬时值（gauge） | `size`、`capacity` |
| `max*` | 自上次 `ResetMetrics()` 以来的极值（water mark） | `maxSize` |

- **`*Total` 只给计数用**。一个"值的累加和"（耗时、字节、像素）用 `*Ms`/`*Bytes` 之类带单位的
  名字，不要写成 `totalMs`：`items` 与它并列时，`totalMs` 会让读者以为"相对谁的 total"，而
  `sumMs` 读作"这些样本加起来是多少毫秒"。早先的 `TimerStats::totalMs` 就是因此改名为
  `sumMs`。
- 不要再造 `Stats` / `Metrics` 这种泛称做结构体名：快照用 `*Snapshot`
  （`EdgeSnapshot`/`ModuleSnapshot`/`PipelineSnapshot`），队列计数用
  `QueueCounters`，采样统计用 `MetricSamples`。
- 模块自报指标名必须带模块名前缀（`"detect.frames"`），因为 context 是整条流水线共享的。

**并发**

- 计数器是 `std::atomic<uint64_t>`：写用 relaxed `fetch_add`，读用 relaxed `load`。之所以
  不是"普通 `uint64_t` + `++`"：两侧只有一对 fence、中间没有任何原子对象时，fence-to-fence
  并不建立 happens-before，按标准就是 data race。注意 relaxed `fetch_add` 在 x86 上仍是
  一条**带 lock 前缀的 `lock xadd`**（locked RMW），不是普通 `add`；relaxed 省的是环绕的
  屏障，不是 lock 前缀本身。热路径成本以目标编译器生成的汇编与实测为准。
- 写者每个循环迭代结束调一次 `PublishCounters()` 发布；读者先调
  `ObserveCounters()`（acquire fence）再读。`Worker::PublishCounters()` 与
  `Dispatcher` 内部都用 **release fence**。注意这对 fence 之间没有原子握手，
  fence-to-fence 并不建立 happens-before；快照的可见性由每个计数器自身的 relaxed
  原子保证，fence 只影响重排。每个计数器各自单调，但**跨计数器的快照是近似的**：
  读者可能读到"从未同时出现"的组合（例如 pushed 已经 `+1` 而 popped 还没跟上，
  或模块 `processedTotal` 还是旧的而边 `pushedTotal` 已经是新的）。`GetSnapshot()`
  先填 modules 再填 edges 只能让偏差方向更常见，并不能保证快照内部一致；要严格一致
  得在所有计数器之间做版本/序列号握手，当前没有这样做。
- 对外可写的入口（`Worker::RecordDropped` / `RecordFailed`）第一次被第二个线程调用时，
  用一次 compare-exchange 把 `m_counterWriters` 由 1 翻到 0，此后
  `CountersAreSingleWriter()` 返回 false。这是**检测**而非约定；正确性不依赖它，因为计数器
  本身已经是原子的。
- `Pipeline::ResetMetrics()` **只清 water mark**（`maxSize`）；`*Total` 在流水线生命周期内
  永不回退，重新 `Start()` 也不清零。写新字段时别打破这条。
- 停机计时（`PipelineSnapshot::stopPipelineMs`、`ModuleSnapshot::drainInputsMs`/`exitLoopMs`）是"最近一次停机"
  的描述，**由 `Start()` 清零**：一次运行中的快照不该报上一轮是怎么结束的。它们不是 `*Total`，
  不受上一条约束。
- 停止报告（`PipelineSnapshot::reason`/`drainComplete`/`executionSucceeded`/`errorModule`/`errorCode`）
  是**本轮**结论，不是生命周期累计：`Start()` 记录各模块 `failedTotal`/`droppedTotal` 与各边 `discardedTotal`
  的基线并清空报告，`Stop()`/`Cancel()` 用差值发布。因此上一轮的失败不会让干净重启被判失败，
  累计计数仍单调。运行中 `reason == kNone`；`Cancel()` 恒为 `kCancelled` 且 `drainComplete == false`。

---

## 6. 硬规则（务必遵守）

> 文档、流程与提交的约束统一在 [`HARNESS.md`](HARNESS.md)；本节只留代码与构建相关的规则。

1. **不要自动 `git commit`**。只有用户明确说"提交/commit"时才提交；否则改动一律
   留在工作区，并在汇报里说明未提交。
2. **C++14**，不用 C++17+ 语法（结构化绑定、`if constexpr`、`std::optional`、
   `string_view`、inline 变量、if-init 等）。需要 optional 时用框架内的
   `include/nexusflow/common/Optional.hpp`。
3. **构建目录固定为 `build`**；不要新建或沿用 `build-release` 等其他名字。
4. 改完必须验证：构建退出码 0 + `nexusflow_tests` 全绿；**跑了就说跑了，没跑就
   明确说没跑**，不要含糊。
5. **行尾**：提交前比对 `git diff --stat` 与 `git diff --stat --ignore-cr-at-eol`。
   本机 `git` 的 `core.autocrlf` 是 `true`（全局配置，不是仓库局部）。在 Windows
   上用 Git Bash 时 `git` 默认 `autocrlf=false`，会把整个工作区显示成 CRLF 假 diff。
6. 汇报带**数字 + 命令原文**；拿不准标"未确认"，不要猜。
7. **流程与提交约束**：提交收敛、PR 只能由用户提交、PR 自解释（架构对比表 + 新增函数说明）、文档落点——全部见 [`HARNESS.md`](HARNESS.md)。
8. **合并策略**：PR 默认 Create a merge commit，不得为缩短历史而 Squash；未经明确授权不得改写已推送分支历史。规则见 §7。

---

## 7. Pull Request Merge Policy

本节是长期的、不可违反的行为约束；PR 合并前要执行的具体检查见
[`HARNESS.md` §6.6](HARNESS.md)。

- Create a merge commit is the default merge strategy.
- Preserve meaningful commits whenever possible.
- Squash merge is allowed only when a PR contains mostly temporary, trivial, or logically inseparable commits.
- Do not squash a PR merely to make the commit history shorter.
- Before squashing, verify that no meaningful commit-level history or attribution will be lost.
- Rebase and merge is not the default strategy and should generally be avoided.
- Release PRs must use Create a merge commit to preserve the release integration boundary.
- Never rewrite published branch history without explicit authorization.

---

## 8. Message Metadata Boundary

`MessageMeta` 只保存框架通用的消息元数据（`messageId`、`sourceName`、逐跳计时表）。

- 不要把应用层特定的数据或属性直接加进 `MessageMeta`。
- 时间戳、帧号、业务事件时间等由用户通过自定义数据结构（payload）维护，框架不强制、不生成、不改写。
- 不要为了方便某个 Example 或特定业务场景而扩展核心 Message API；示例展示的是用 payload 承载业务元数据。
- 删除或调整 `MessageMeta` 字段属于公开语义与布局变更，必须先确认没有其他模块依赖，并在 CHANGELOG 说明原因。

---

## 9. Release Management

本节只写约束；具体操作步骤见 [`HARNESS.md` §6.5](HARNESS.md)，Release Notes 的写作结构见
[`docs/releases/README.md`](docs/releases/README.md)。

1. **职责边界**：`CHANGELOG.md` 是完整变更记录的事实来源；GitHub Release 是面向使用者的
   发布说明；`docs/releases/<version>.md` 是该正文的草案与存档。三者不得互相替代。
2. **与代码一致**：Release Notes 不得与对应 tag 的实际代码矛盾。已发布的 Release 不覆盖、
   不重写；需要更正时追加说明并同步存档。
3. **Breaking 必带迁移**：含 `**breaking**` 的版本必须在 CHANGELOG 与 Release Notes 中都有
   迁移说明；只写“重构了 X”不算说明，必须给出旧 API → 新 API。
4. **性能必须可追溯**：写入 Release 的性能结论必须注明平台、编译器、测试参数、对比对象
   （commit/构建）与数据来源；未验证或跨机器/跨 commit 的绝对值不写。
5. **发布前一致性检查**：必须运行 `python3 tools/check_release.py` 与
   `python3 tools/check_docs.py`，并确认版本号、Tag、CHANGELOG、Release Notes 四者一致。
6. **人工授权**：未经用户明确确认，Agent 不得创建正式 GitHub Release、不得推送或移动
   版本 tag、不得擅自修改版本号。自动生成的 Release Notes 只是草稿，不能直接发布。
