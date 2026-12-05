# NexusFlow vs TBB vs Taskflow vs FastFlow vs a hand-written chain

Draft, 2026-11-26 (first measured 2026-11-25; re-measured after the fairness
fixes below). Numbers on this machine, both platforms, same harness parameters.
Everything below is a comparison of *pipeline throughput*, not of feature sets.

The identical command lines for every case (C1–C8, including the 1080p/2K yuv
and rgb payload runs) are in [`comparison/CASES.md`](comparison/CASES.md); this
file reports the default case: four stages, 64-byte frames, `--workers 4
--capacity 64`.

## Update 2026-12-01 — the 2.0 hot-path optimization

The tables below are the pre-optimization baseline (2026-11-26). A later pass
over the framework hot path moved the empty-chain number by a third; this
section records what changed and the re-measured comparison. Raw rows are in
[`comparison/results/opt-2026-12-01-wsl.csv`](comparison/results/opt-2026-12-01-wsl.csv).

### What changed

Six commits, all in `include/` and `src/` (the harness is untouched):

| commit | change | why |
| --- | --- | --- |
| `122c609` | `Module::ProcessTimed` resets its output slot in place; `Broadcast` stages without a temporary `PendingOutput`; `DispatchOutput` moves instead of copies | one fewer `std::string` + `Message` constructed and destroyed per message |
| `6a68201` | `SpscQueue` caches the far index on each side (`m_cachedHead` / `m_cachedTail`) | the producer no longer pulls the consumer's `head` line on every push, nor the consumer the producer's `tail` on every pop |
| `bede635` | `Message::GetCurrentTimestamp()` caches the millisecond value per thread, refreshed every 64 messages | removes a `system_clock::now()` per message |
| `b43c3b6` | the blocking path's spin budget adapts per side: a successful spin raises it to 200 µs, a timeout drops it to 20 µs | a fixed 20 µs parks too early on a saturated edge; a fixed 100 µs burns a core when idle |
| `78c1f81` | `MessageMeta::sourceName` becomes a 16-byte `SourceName` wrapper (an immutable string behind a `shared_ptr`, null when empty), so `Message` is 64 bytes instead of 80 | every edge moves a Message per hop; 80 bytes touched a second cache line |
| `a38ccba` | the worker loop keeps its scratch `Message`s outside the loop; `ProcessTimed` resets in place | removes a default `Message` construction per iteration |

### Re-measured (WSL2, 8 pinned CPUs, 30 s × 3, median)

Empty chain (`--iters 0`), six modules, `--capacity 64`:

| build | M msg/s (median, 3-run range) | vs original |
| --- | ---: | ---: |
| NexusFlow original | 3.16 (3.16–3.22) | — |
| NexusFlow after the first four commits | 3.48 (3.42–3.52) | +10% |
| NexusFlow current | 4.24 (4.13–4.25) | +34% |

Against Taskflow on the same machine and window:

| implementation | threads | M msg/s (median, 3-run range) |
| --- | ---: | ---: |
| Taskflow `--workers 4` | 4 | 4.51 (4.42–4.53) |
| Taskflow `--workers 6` | 6 | 3.97 (3.81–4.12) |
| NexusFlow `--modules 6 --capacity 64` | 6 | 4.24 (4.13–4.25) |
| NexusFlow `--modules 6 --capacity 256` | 6 | 4.38 (4.36–4.38) |
| NexusFlow `--modules 6 --capacity 1024` | 6 | 4.78 (4.72–4.79) |

At the protocol's `--capacity 64` NexusFlow is 6% behind Taskflow's four-line
run; at equal thread count (six) it is 7% ahead; with a 256-deep edge it is
within 3%, and at 1024 it is 6% ahead. The remaining gap at capacity 64 is the
edge buffer, not the hot path: the ring is full for most of the run, so the
producer and consumer keep re-reading each other's index line, and a deeper
ring removes that.

Compute (`--iters 500`):

| implementation | M msg/s (median, 3-run range) |
| --- | ---: |
| Taskflow `--workers 4` | 0.321 (0.321–0.322) |
| NexusFlow `--modules 6 --capacity 64` | 0.350 (0.342–0.361) |

Fixed rate (`--fps 60`, `--iters 500`): NexusFlow holds 0.137 cores
(0.137–0.138) and p50 ~104 µs (101.5–107.5), i.e. the adaptive spin does not
turn an idle pipeline into a busy one.

## What was run

All implementations process the same six-module chain:

    source → 4 processing stages → sink

Each stage does the same 500-iteration `sin(x) * cos(x)` loop per frame
(`benchmarks/BenchmarkNodes.hpp` `RunCompute` and
`benchmarks/comparison/common.hpp` `Work` are the same code). Every run passes
`--workers 4 --capacity 64` (NexusFlow also supports unbounded edges, but 64
matches TBB's token pool, FastFlow's explicit bound and raw's ring); the thread
count each implementation actually ends up with is listed per program below.
60 s × 3 for the loaded runs, 30 s × 3 for the empty ones,
process pinned to eight logical CPUs (`--cpus 8`), 1 s warm-up for the
comparison programs and one discarded repetition for NexusFlow, before every
measured window. Throughput counts frames delivered *inside* the window;
the shutdown drain is not part of it.

The implementations, and the threads each one runs inside the measured window
(the calling/producer thread is outside every count, and `--cpus 8` pins the
whole process):

| Implementation | Threads | How the flags map onto it |
| --- | --- | --- |
| raw (`raw_pipeline.cpp`) | 6: producer + 4 stage threads + sink | one thread per stage is the point of this lower bound, so `--workers` is ignored; one bounded SPSC ring per edge, `--capacity 64` |
| TBB `flow::graph` (`tbb_graph.cpp`) | 4 (`tbb::global_control::max_allowed_parallelism(4)`) | one `input_node` source + four `function_node<Frame, Frame, serial>` stages + one serial sink; TBB's internal queues are unbounded, the 64-frame bound is an in-flight counter in the source |
| TBB `parallel_pipeline` (`tbb_pipeline.cpp`) | 4 arena slots (`global_control::max_allowed_parallelism(4)`) | six `serial_in_order` filters (source, four stages, sink); `max_live_tokens` = `--capacity` = 64 |
| Taskflow master (`tf_pipeline.cpp`) | 4 (`tf::Executor executor(4)`) | `--workers` = number of parallel lines; `tf::Pipeline` has four lines and six serial pipes (frame creation + four stages + sink); no queues, so `--capacity` is unused |
| FastFlow master (`fastflow_pipeline.cpp`, WSL2 only) | 6: one `ff_node_t` per stage (source + four stages + sink) | `--workers` is ignored (no pool); FastFlow's queues are unbounded unless `FF_BOUNDED_BUFFER` is defined, so the program calls `setXNode{Input,Output}QueueLength(64, true)` itself |
| NexusFlow default (`--topology linear --modules 6 --capacity 64`) | 6: one thread per module (source + four stages + sink) | `--modules 6` / `--capacity 64`; `--workers` is not a NexusFlow flag |
| NexusFlow `--pool-size 4` | 4 | same graph; the four non-join modules share four pool threads |

Only the four stage workers are the compared quantity; the extra producer/sink
threads in raw and FastFlow are how those baselines are written, and TBB's sink
node shares the four-slot arena with its stages. FastFlow is measured on WSL2
only: its MSVC port in `pthread_minport_windows.h` lacks
`pthread_cond_timedwait`, so `build_win.bat` does not build it.

Windows and WSL2 run the same tree: `2f2d021` plus the passive-source fix
(`2593711`) and the comparison changes; the WSL2 build is an rsync of that tree
into `/root/nf7`, same CMake flags. Per-run rows, not just the medians below,
are in `benchmarks/comparison/results/`.

### Conditions

| | Windows | WSL2 |
| --- | --- | --- |
| OS | Windows 11 Pro 10.0.26200 | Kali Rolling, kernel 6.18.58.1-microsoft-standard-WSL2 |
| CPU | Core i7-14700KF, 8 P + 12 E, 28 logical | same, 28 logical visible |
| NexusFlow build | MSVC 14.40 (VS 17.10), `/MD /O2 /Ob2 /DNDEBUG`, CMake `Release` | g++-11 11.4.0, `-O3 -DNDEBUG`, CMake `Release` |
| Comparison programs | MSVC 14.40, `/O2 /DNDEBUG /std:c++20` | g++-11 11.4.0, `-O3 -DNDEBUG -std=c++17` (Taskflow `-std=c++20`) |
| FastFlow | not built (MSVC shim lacks `pthread_cond_timedwait`) | master `2026-11-30`, header-only, g++-11 `-O3 -DNDEBUG -std=c++17` |
| TBB | oneTBB 2021.13 (`tbb12.dll`) | oneTBB 2021.13, built from `v2021.13.0` into `/root/onetbb-install` (`libtbb.so.12.13`) |
| Taskflow | `9d9cea0` (2026-10-14), header-only | same tree |
| Clock | TSC 3.41762 GHz, 1 ms timer resolution held for the run | TSC 3.41762 GHz |
| Pin | first 8 logical CPUs (`--cpus 8`, process mask) | first 8 of 28 (`sched_setaffinity`) |

Both sides are compiled the way each platform's CMake `Release` compiles the
NexusFlow library: MSVC has no `-O3`, `/O2` *is* its maximise-speed switch and
CMake passes `/O2 /DNDEBUG`; GCC's `Release` is `-O3 -DNDEBUG`. The comparison
programs therefore use exactly those flags. An earlier revision of this
comparison built the WSL2 programs with `-O2` and no `NDEBUG`, one optimisation
level below the NexusFlow build on the same machine.

One caveat applies to the per-platform tables below:

* Run-to-run spread is real on this box: the same raw binary measured
  11.09–12.00 M fps over three Windows runs and 9.72–11.81 M fps over three WSL2
  runs. Compare rows inside one session; do not mix sessions or reuse a number
  from an older build.
* FastFlow leaves its inter-stage queues unbounded by default: `ff/config.hpp`
  only sets `FF_FIXED_SIZE` when `FF_BOUNDED_BUFFER` is defined. With that default
  the same binary grew to a 1.8 GB working set and 100 ms sink latency inside a
  two-second window. The row below is the same program with both queue directions
  explicitly bounded at 64 (`setXNode{Input,Output}QueueLength(64, true)`), which
  is the only configuration comparable with the others.

## Table 1 — empty stage (framework cost only)

`--iters 0`, so every number is per-message overhead: routing, queues,
scheduling, latency stamps.

| implementation | Windows fps | µs/frame | µs CPU/frame | cores | WSL2 fps | µs/frame | µs CPU/frame | cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| raw | 11.70 M | 0.09 | 0.53 | 6.16 | 10.92 M | 0.09 | 0.58 | 6.33 |
| Taskflow | 3.84 M | 0.26 | 1.01 | 3.90 | 4.74 M | 0.21 | 0.84 | 3.97 |
| NexusFlow (default threads) | 2.97 M | 0.34 | 1.97 | 5.80 | 3.46 M | 0.29 | 1.66 | 5.75 |
| NexusFlow (pool 4) | 2.37 M | 0.42 | 1.67 | 3.95 | 2.96 M | 0.34 | 1.35 | 4.00 |
| TBB parallel_pipeline | 2.04 M | 0.49 | 1.94 | 3.95 | 3.09 M | 0.32 | 1.29 | 4.00 |
| TBB flow::graph | 1.12 M | 0.90 | 2.66 | 2.95 | 1.11 M | 0.90 | 2.71 | 3.00 |
| FastFlow | — | — | — | — | 7.73 M | 0.13 | 0.78 | 6.00 |

Raw is the floor: a frame crosses five SPSC rings and nothing else. FastFlow,
with one thread per node and its queues explicitly bounded, lands second at
0.78 µs of CPU per frame (raw: 0.58); Taskflow is the cheapest of the work-stealing
engines because it adds no queue at all; TBB's graph is the most expensive of the
queued frameworks because every hop crosses a queue node and the scheduler.
NexusFlow's default setting sits between Taskflow and TBB. `--pool-size 4`
brings the core count down to 3.95–4.00 but keeps only 80% (Windows) / 86% (WSL2)
of the default throughput, because a pool slot has to be scheduled between turns.

## Table 2 — 500-iteration compute per stage

| implementation | Windows fps | µs/frame | µs CPU/frame | cores | WSL2 fps | µs/frame | µs CPU/frame | cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| raw | 450 K | 2.21 | 13.32 | 6.02 | 408 K | 2.45 | 15.11 | 6.17 |
| Taskflow | 483 K | 2.07 | 7.97 | 3.85 | 324 K | 3.09 | 12.14 | 3.92 |
| NexusFlow (default threads) | 415 K | 2.41 | 14.28 | 5.90 | 403 K | 2.48 | 14.69 | 5.91 |
| NexusFlow (pool 4) | 282 K | 3.55 | 13.96 | 3.93 | 221 K | 4.53 | 18.14 | 4.00 |
| TBB parallel_pipeline | 483 K | 2.07 | 8.19 | 3.96 | 335 K | 2.98 | 11.94 | 4.00 |
| TBB flow::graph | 301 K | 3.32 | 9.80 | 2.95 | 217 K | 4.62 | 13.85 | 3.00 |
| FastFlow | — | — | — | — | 382 K | 2.62 | 15.73 | 6.00 |

NexusFlow's default setting uses 5.90–5.91 cores because every module has its own
thread; with `--pool-size 4` it drops to 3.93–4.00 cores and 68% (Windows) / 55% (WSL2)
of the throughput.

**This table is not a framework ranking.** The identical loop compiles
differently. On MSVC, Taskflow's lambda is inlined into the pipe body while
NexusFlow's `RunCompute` stays a separate frame: 7.97 vs 14.28 µs of CPU per
frame, 1.8×. On WSL2 with g++-11 the same pair is 12.14 vs 14.69 µs, 1.2×. So
the Windows loaded table is partly a codegen artifact; the WSL2 pair is the
fairer read, and there NexusFlow's default setting is the fastest of the
four-thread implementations. FastFlow's WSL2 row (15.7 µs of CPU per frame, 5.99
cores) is work-bound like the others; its latency is discussed below.

## Latency (p50 / p95 / p99, µs)

| implementation | Windows | WSL2 |
| --- | --- | --- |
| raw | 288 / 454 / 554 | 381 / 777 / 1,060 |
| Taskflow | 6 / 11 / 15 | 11 / 15 / 30 |
| TBB parallel_pipeline | 131 / 183 / 217 | 197 / 232 / 279 |
| TBB flow::graph | 178 / 309 / 341 | 286 / 359 / 497 |
| NexusFlow (default) | 498 / 692 / 748 | 470 / 716 / 1,020 |
| NexusFlow (pool 4) | 684 / 1,020 / 1,176 | 948 / 1,096 / 1,576 |
| FastFlow | — | 386 / 901 / 1,136 |

These are the 500-iteration runs, measured at the sink from the stamp the source
put on the frame. Taskflow's latency is low because a token stays on its line —
there is no queue between stages. Raw's rings add a hop but no batching, so it
sits above Taskflow and below TBB's graph, whose unbounded queue grows with the
backlog. FastFlow lands next to raw on WSL2 (386 against 381 µs p50): six threads,
a fixed 64-frame queue per hop and no scheduler between stages. NexusFlow is the
highest of the blocking implementations because a frame waits in five queues, the
source module runs on its own thread, and pool 4 adds the wait for a slot on top
of that.

## Per-frame bill

The same runs as Tables 1 and 2, one row per implementation and platform:
throughput, CPU per frame, the same cost in cycles, frames dropped,
and the process working set. `cycles/frame` is CPU seconds × the TSC rate
`pipeline_benchmark` prints (3.4176 GHz); the NexusFlow rows use the harness's
own `cyclesPerMsg`. `dropped` is the total over the three runs of a cell. For
NexusFlow it is the harness's `droppedAtStop` (its `droppedWhileRunning` is zero
everywhere), so nothing is lost in the steady state; every comparison program
blocks instead of dropping and reports 0 by construction. RSS is the working set
at the end of a run, so it includes the framework's own footprint.

### Empty stage (`--iters 0`)

| implementation | platform | throughput (M frames/s) | µs CPU/frame | cycles/frame | dropped | RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| raw | Windows | 11.703 | 0.53 | 1,800 | 0 | 5.7 |
| raw | WSL2 | 10.923 | 0.58 | 1,982 | 0 | 4.3 |
| Taskflow | Windows | 3.837 | 1.01 | 3,449 | 0 | 6.0 |
| Taskflow | WSL2 | 4.739 | 0.84 | 2,864 | 0 | 4.4 |
| NexusFlow (default) | Windows | 2.967 | 1.97 | 6,723 | 51 | 5.3 |
| NexusFlow (default) | WSL2 | 3.459 | 1.66 | 5,662 | 155 | 4.7 |
| NexusFlow (pool 4) | Windows | 2.368 | 1.67 | 5,724 | 8 | 5.3 |
| NexusFlow (pool 4) | WSL2 | 2.962 | 1.35 | 4,616 | 16 | 4.7 |
| TBB parallel_pipeline | Windows | 2.040 | 1.94 | 6,613 | 0 | 6.7 |
| TBB parallel_pipeline | WSL2 | 3.093 | 1.29 | 4,420 | 0 | 5.3 |
| TBB flow::graph | Windows | 1.115 | 2.66 | 9,081 | 0 | 6.8 |
| TBB flow::graph | WSL2 | 1.107 | 2.71 | 9,263 | 0 | 5.4 |
| FastFlow | WSL2 | 7.729 | 0.78 | 2,653 | 0 | 4.7 |

### 500-iteration compute per stage

| implementation | platform | throughput (M frames/s) | µs CPU/frame | cycles/frame | dropped | RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| raw | Windows | 0.452 | 13.32 | 45,526 | 0 | 5.7 |
| raw | WSL2 | 0.408 | 15.11 | 51,637 | 0 | 4.5 |
| Taskflow | Windows | 0.483 | 7.97 | 27,252 | 0 | 6.0 |
| Taskflow | WSL2 | 0.324 | 12.14 | 41,490 | 0 | 4.6 |
| NexusFlow (default) | Windows | 0.415 | 14.28 | 48,798 | 126 | 5.9 |
| NexusFlow (default) | WSL2 | 0.403 | 14.69 | 50,194 | 96 | 5.5 |
| NexusFlow (pool 4) | Windows | 0.282 | 13.96 | 47,696 | 0 | 5.8 |
| NexusFlow (pool 4) | WSL2 | 0.221 | 18.14 | 61,997 | 0 | 5.4 |
| TBB parallel_pipeline | Windows | 0.483 | 8.19 | 27,976 | 0 | 6.7 |
| TBB parallel_pipeline | WSL2 | 0.335 | 11.94 | 40,799 | 0 | 5.5 |
| TBB flow::graph | Windows | 0.301 | 9.80 | 33,505 | 0 | 6.7 |
| TBB flow::graph | WSL2 | 0.217 | 13.85 | 47,320 | 0 | 5.6 |
| FastFlow | WSL2 | 0.382 | 15.73 | 53,744 | 0 | 4.8 |

## Complete table

All 26 measured cells in one place: medians of three runs per cell, both
workloads, both platforms (FastFlow WSL2 only — its MSVC port does not build).

| workload | implementation | platform | throughput (M frames/s) | µs/frame | µs CPU/frame | cores | cycles/frame | p50 | p95 | p99 | dropped | RSS MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| empty | raw | Windows | 11.703 | 0.09 | 0.53 | 6.16 | 1,800 | 14 | 29 | 30 | 0 | 5.7 |
| empty | raw | WSL2 | 10.923 | 0.09 | 0.58 | 6.33 | 1,982 | 25 | 31 | 49 | 0 | 4.3 |
| empty | Taskflow | Windows | 3.837 | 0.26 | 1.01 | 3.90 | 3,449 | 0 | 1 | 1 | 0 | 6.0 |
| empty | Taskflow | WSL2 | 4.739 | 0.21 | 0.84 | 3.97 | 2,864 | 0 | 1 | 1 | 0 | 4.4 |
| empty | TBB `parallel_pipeline` | Windows | 2.040 | 0.49 | 1.94 | 3.95 | 6,613 | 0 | 35 | 39 | 0 | 6.7 |
| empty | TBB `parallel_pipeline` | WSL2 | 3.093 | 0.32 | 1.29 | 4.00 | 4,420 | 0 | 24 | 30 | 0 | 5.3 |
| empty | TBB `flow::graph` | Windows | 1.115 | 0.90 | 2.66 | 2.95 | 9,081 | 45 | 60 | 70 | 0 | 6.8 |
| empty | TBB `flow::graph` | WSL2 | 1.107 | 0.90 | 2.71 | 3.00 | 9,263 | 3 | 64 | 75 | 0 | 5.4 |
| empty | NexusFlow (default) | Windows | 2.967 | 0.34 | 1.97 | 5.80 | 6,723 | 62 | 94 | 141 | 51 | 5.3 |
| empty | NexusFlow (default) | WSL2 | 3.459 | 0.29 | 1.66 | 5.75 | 5,662 | 32 | 78 | 161 | 155 | 4.7 |
| empty | NexusFlow (pool 4) | Windows | 2.368 | 0.42 | 1.67 | 3.95 | 5,724 | 76 | 106 | 131 | 8 | 5.3 |
| empty | NexusFlow (pool 4) | WSL2 | 2.962 | 0.34 | 1.35 | 4.00 | 4,616 | 66 | 80 | 118 | 16 | 4.7 |
| empty | FastFlow | WSL2 | 7.729 | 0.13 | 0.78 | 6.00 | 2,653 | 1 | 38 | 54 | 0 | 4.7 |
| compute | raw | Windows | 0.452 | 2.21 | 13.32 | 6.02 | 45,526 | 288 | 454 | 554 | 0 | 5.7 |
| compute | raw | WSL2 | 0.408 | 2.45 | 15.11 | 6.17 | 51,637 | 381 | 777 | 1,060 | 0 | 4.5 |
| compute | Taskflow | Windows | 0.483 | 2.07 | 7.97 | 3.85 | 27,252 | 6 | 11 | 15 | 0 | 6.0 |
| compute | Taskflow | WSL2 | 0.324 | 3.09 | 12.14 | 3.92 | 41,490 | 11 | 15 | 30 | 0 | 4.6 |
| compute | TBB `parallel_pipeline` | Windows | 0.483 | 2.07 | 8.19 | 3.96 | 27,976 | 131 | 183 | 217 | 0 | 6.7 |
| compute | TBB `parallel_pipeline` | WSL2 | 0.335 | 2.98 | 11.94 | 4.00 | 40,799 | 197 | 232 | 279 | 0 | 5.5 |
| compute | TBB `flow::graph` | Windows | 0.301 | 3.32 | 9.80 | 2.95 | 33,505 | 178 | 309 | 341 | 0 | 6.7 |
| compute | TBB `flow::graph` | WSL2 | 0.217 | 4.62 | 13.85 | 3.00 | 47,320 | 286 | 359 | 497 | 0 | 5.6 |
| compute | NexusFlow (default) | Windows | 0.415 | 2.41 | 14.28 | 5.90 | 48,798 | 498 | 692 | 748 | 126 | 5.9 |
| compute | NexusFlow (default) | WSL2 | 0.403 | 2.48 | 14.69 | 5.91 | 50,194 | 470 | 716 | 1,020 | 96 | 5.5 |
| compute | NexusFlow (pool 4) | Windows | 0.282 | 3.55 | 13.96 | 3.93 | 47,696 | 684 | 1,020 | 1,176 | 0 | 5.8 |
| compute | NexusFlow (pool 4) | WSL2 | 0.221 | 4.53 | 18.14 | 4.00 | 61,997 | 948 | 1,096 | 1,576 | 0 | 5.4 |
| compute | FastFlow | WSL2 | 0.382 | 2.62 | 15.73 | 6.00 | 53,744 | 386 | 901 | 1,136 | 0 | 4.8 |

### Reading the CPU numbers

The harness counts process CPU seconds, so a thread that polls while waiting is
part of the bill. On the empty chain that makes `µs CPU/frame` partly a measure
of the wait strategy: raw's stages `yield` in a tight loop (0.53 µs/frame, 6.2
cores for six threads), NexusFlow spins and then parks (1.97), TBB's graph
blocks on its queue yet still pays 2.66 because every hop enters the scheduler.
Under the 500-iteration load the threads are busy and the number is real work:
13.3 (raw), 8.0 (Taskflow), 8.2 (TBB pipeline), 9.8 (TBB graph), 14.3
(NexusFlow default) µs/frame on Windows.

Throughput per core on the WSL2 compute runs separates "cheap per frame" from
"cheap per core": Taskflow 83 K fps/core and TBB's pipeline 84 K, against
NexusFlow default 68 K and raw 66 K. Taskflow's line model wins that ratio by
using exactly four workers; NexusFlow pays for its sixth thread and its queues.
FastFlow sits with raw (64 K fps/core on six threads), which is what one thread
per stage plus a queue per hop buys.

## Case sweep (C1–C8)

The tables above answer "what does one frame cost". This sweep answers "how does
that cost move when the shape changes". Definitions and the exact commands are in
[`comparison/CASES.md`](comparison/CASES.md); raw rows are in
`results/cases-wsl-20261130.csv` (WSL2, 8 pinned logical CPUs, three runs per
cell, medians below). Every cell is a measurement; a cell that cannot be run is
`—`, never a zero and never an extrapolation.

Run-to-run spread over the three runs is small for most cells (C6 0.7–2.0%,
C3 0.7–4.7%, C7 0% by construction) but not for C1's raw row: 10.08–12.36 M
frames/s, 18.7% around the median. raw's six threads spin on the pinned cores,
so anything co-scheduled on those cores costs it throughput; read that row as a
range, not a point. The other C1 rows are 0.9–7.3%.

### C1 — chain depth (`--iters 0`, 30 s)

M frames/s:

| stages | raw | TBB flow::graph | TBB parallel_pipeline | Taskflow | FastFlow | NexusFlow |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 12.27 | 1.81 | 4.28 | 5.71 | 8.31 | 3.30 |
| 4 | 12.18 | 1.15 | 3.21 | 4.85 | 8.34 | 3.39 |
| 8 | 9.39 | 0.764 | 2.37 | 2.88 | 0.026 | 1.39 |
| 16 | 7.13 | 0.455 | 1.84 | 1.46 | 0.006 | 0.649 |

µs CPU per frame:

| stages | raw | TBB flow::graph | TBB parallel_pipeline | Taskflow | FastFlow | NexusFlow |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 0.34 | 1.66 | 0.93 | 0.70 | 0.48 | 1.19 |
| 4 | 0.52 | 2.60 | 1.24 | 0.82 | 0.72 | 1.72 |
| 8 | 0.91 | 3.93 | 1.69 | 1.38 | 303.76 | 3.76 |
| 16 | 1.20 | 6.60 | 2.18 | 2.71 | 1,371.74 | 10.15 |

**FastFlow at 8 and 16 stages is a real result, not a harness fault.** FastFlow
runs one thread per node, so 8 stages means 10 threads and 16 stages means 18,
all pinned to the same 8 logical CPUs as every other row. Above 8 threads the
bounded queues (`setXNode{Input,Output}QueueLength(64, true)`) spin on full/empty
and the run livelocks. Control run, same binary, same 8 s window, only the pin
removed: `--stages 8 --cpus 0` gives **64.1 M frames/s at p50 2 µs** against
35 K frames/s at p50 4,006 µs pinned. The pinned numbers stay in the table
because they are what this framework does under the comparison's 8-core budget;
the unpinned run is the evidence for the cause.

### C2 — one slow stage (`--slow-stage K --slow-us 2000`, `--iters 0`, 30 s)

Throughput is the same everywhere (~480 frames/s: one 2 ms stage caps the chain),
so the interesting column is what waiting costs. µs CPU per frame, K = 0:

| raw | TBB flow::graph | TBB parallel_pipeline | Taskflow | FastFlow | NexusFlow |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 11,073 | 3,177 | 2,855 | 100 | 10,388 | 353 |

K = 1/2/3 move the slow stage downstream and change nothing structural: raw
11,105/11,126/11,124, TBB graph 3,176/3,179/3,175, TBB pipeline
2,855/2,857/2,852, Taskflow 94/79/83, FastFlow 10,413/10,432/10,447, NexusFlow
341/321/278 µs CPU per frame.

The spread is the wait strategy: raw and FastFlow spin in their rings (≈5.1
cores burned to deliver 480 frames/s), TBB blocks on its queue but still pays a
scheduler hop (≈1.4–1.6 cores), Taskflow's line parks (≈0.05 core), and NexusFlow
parks its module threads (≈0.17 core). p50 is `99999` for raw, both TBB builds
and FastFlow: that is the histogram's 100 ms cap, i.e. the frame waited longer
than the histogram can express. NexusFlow has no cap and reports the real
138–553 ms.

### C3 — payload size (`--iters 0`, `--capacity 8`, 30 s)

Both sides do the same thing per frame: allocate a buffer, zero it, hand the
handle down the chain, free it at the sink. No per-hop pixel scan — NexusFlow's
module chain does not read the payload either. NexusFlow runs with
`--payload-fresh` so it allocates per message instead of reusing one buffer.

frames/s (p50 µs in parentheses):

| payload | bytes | raw | TBB flow::graph | TBB parallel_pipeline | Taskflow | FastFlow | NexusFlow |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| yuv420 1080p | 3,110,400 | 16.7 K (57) | 18.4 K (53) | 18.3 K (52) | 15.4 K (62) | 16.7 K (58) | 13.4 K (122) |
| rgb24 1080p | 6,220,800 | 8.2 K (116) | 8.4 K (115) | 8.0 K (116) | 7.6 K (126) | 8.1 K (118) | 7.7 K (177) |
| yuv420 2K (QHD) | 5,529,600 | 9.2 K (105) | 9.5 K (102) | 9.3 K (101) | 8.6 K (113) | 9.2 K (105) | 8.5 K (165) |
| rgb24 2K (QHD) | 11,059,200 | 4.4 K (216) | 3.6 K (243) | 2.9 K (314) | 4.3 K (221) | 4.4 K (216) | 4.2 K (278) |

Peak RSS, MiB (8 frames in flight × payload):

| payload | raw | TBB flow::graph | TBB parallel_pipeline | Taskflow | FastFlow | NexusFlow |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| yuv420 1080p | 17.8 | 26.1 | 28.9 | 40.1 | 18.9 | 40.5 |
| rgb24 1080p | 28.1 | 34.9 | 40.8 | 40.2 | 28.2 | 46.6 |
| yuv420 2K | 25.5 | 36.9 | 42.1 | 51.9 | 25.6 | 44.0 |
| rgb24 2K | 46.6 | 36.9 | 68.5 | 46.7 | 46.6 | 78.9 |

Throughput tracks bytes/frame almost exactly (2× the bytes, half the frames), so
the cost here is the allocation and the memory traffic, not the framework.
NexusFlow's RSS is the highest because `--payload-fresh` plus eight in-flight
frames holds 8 × 5.5–11 MB of live buffers; the others either reuse a buffer or
hold fewer.

### C4 — fan-out diamond (`--branches 3`, `--iters 0`, 30 s)

| implementation | frames/s | µs CPU/frame | p50 µs |
| --- | ---: | ---: | ---: |
| raw | 5.77 M | 1.10 | 1 |
| NexusFlow (`--topology diamond --sync-inputs`) | 1.53 M | 3.22 | 80 |
| TBB flow::graph | — | — | — |
| TBB parallel_pipeline | — | — | — |
| Taskflow | — | — | — |
| FastFlow | — | — | — |

`—` is an API limit, not a slow result: a runtime-width join needs a fixed
`tbb::flow::join_node` tuple, `parallel_pipeline` has no fan-out, Taskflow's
`tf::Pipeline` is a fixed set of lines, and `ff_pipeline` is a linear chain. The
programs reject `--branches` with a message instead of silently running a
different shape.

### C5 — worker count (`--iters 500`, 60 s)

frames/s:

| workers | TBB flow::graph | TBB parallel_pipeline | Taskflow | NexusFlow (`--pool-size`) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | — | 116.9 K | 119.1 K | 113.9 K |
| 2 | — | 218.9 K | 226.6 K | 217.6 K |
| 4 | 212.0 K | 334.5 K | 339.2 K | 216.7 K |
| 8 | 339.3 K | 348.1 K | 274.8 K | 364.5 K |

TBB `flow::graph` at 1 and 2 workers is `—`: with at most two arena slots the
graph does not advance at all (60 s window, 0 frames delivered, ≈0.1 s CPU). That
is "cannot run", not "runs at zero", so it is not written as 0. raw and FastFlow
have no pool knob (one thread per stage), so they are absent from this table.

NexusFlow's pool is the only column that is flat between 2 and 4 and then jumps
at 8: the four non-join modules share the pool, so one pool thread serializes the
whole chain (113.9 K), two already overlap source and sink with the stages
(217.6 K), a fourth adds nothing (216.7 K), and at 8 the extra threads let the
source and sink run ahead of the stages (364.5 K).

### C6 — queue capacity (`--iters 500`, 60 s)

frames/s:

| capacity | raw | TBB flow::graph | TBB parallel_pipeline | FastFlow | NexusFlow |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 367.6 K | 191.0 K | 292.2 K | 384.1 K | 399.0 K |
| 64 | 369.3 K | 213.0 K | 333.6 K | 383.2 K | 394.6 K |
| 256 | 379.2 K | 215.0 K | 369.8 K | 395.1 K | 393.3 K |

Taskflow is absent: `tf::Pipeline` has no queue, so `--capacity` has nothing to
size. Throughput barely moves with capacity on any implementation — the chain is
compute-bound at 500 iterations — but p50 does: at capacity 256 raw goes from
395 to 1,531 µs and NexusFlow from 358 to 1,528 µs, because a deeper queue lets
more frames sit between stages.

### C7 — fixed rate (`--fps 60`, `--iters 500`, 60 s)

All six deliver exactly 60 frames/s (the source is the bottleneck by design).
What differs is latency, p50 µs:

| raw | FastFlow | Taskflow | TBB flow::graph | TBB parallel_pipeline | NexusFlow |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 12 | 14 | 36 | 60 | 70 | 137 |

At 60 fps the chain is idle most of the time, so this is the "how fast does one
frame get through an empty pipeline" number: raw and FastFlow are one queue hop
per stage with no scheduler, Taskflow keeps the frame on one line, TBB pays a
scheduler hop per filter, and NexusFlow pays its five queue hops plus the
module-thread wake-up.

### C8 — burst (`--burst 500 --period-ms 100`, `--iters 500`, 60 s)

All six settle at ~4.9 K frames/s (10 bursts of 500 per second). p50 µs:

| raw | FastFlow | Taskflow | TBB flow::graph | TBB parallel_pipeline | NexusFlow |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 167 | 168 | 20 | 380 | 264 | 394 |

The burst case is where the queue depth shows up as latency: a 500-frame burst
fills every 64-slot queue, so the last frame of a burst waits behind 500 frames
of work. Taskflow has no queue and therefore no burst latency (20 µs); the
queued implementations all pay for the backlog, and NexusFlow pays the most
because its five hops each hold up to 64 frames.

## What this comparison says

1. **Framework overhead per frame**: raw ≪ FastFlow < Taskflow < NexusFlow <
   TBB parallel_pipeline < TBB flow::graph on WSL2 (Table 1); Windows has the
   same order minus FastFlow. Taskflow is the cheapest work-stealing engine
   because nothing queues; TBB's graph is the most expensive of the queued ones
   because every hop crosses a queue node and its scheduler.
2. **Latency**: Taskflow ≪ TBB parallel_pipeline < TBB flow::graph < raw ≈
   FastFlow < NexusFlow. If tail latency matters more than throughput, that
   ordering is the one to look at; NexusFlow's five queue hops and its
   one-thread-per-module source are what push it to the back.
3. **Core efficiency**: Taskflow and TBB's pipeline get the most frames per
   core (3.9 cores for 2–4 M fps); NexusFlow's default one-thread-per-module
   setting spends 5.8–5.9 cores on less work.
4. **Thread pool**: `--pool-size 4` matches the other frameworks' worker count
   but costs 14–20% of the throughput on the empty shape and 32–45% on the
   compute-heavy one (see `PERFORMANCE.md` Part II §14.6 for the same trade in
   the pure-throughput case).

## Where the cost comes from

The throughput numbers above are symptoms; this section is the bill. All of it
was measured on the same machine, same run shape, same 64-byte frame; the
per-frame numbers are tabulated in the previous section.

### Taskflow: what it does not pay for

1. **A token stays on its line.** With `--workers` lines each held by one
   worker, a frame is processed by the same thread from pipe 1 to pipe 6. No
   queue, no wake-up, no cross-core hand-off.
2. **No per-message allocation or atomics.** Frames live in a per-line
   `std::array` indexed by `Pipeflow::line()`; the steady state touches no heap
   and no shared counter except the sink's own.
3. **A cheap executor.** Work-stealing workers with per-worker queues make the
   continuation of a line a local push, not a synchronization event.

On the 500-iteration compute shape it costs **12.1 µs of CPU per frame** at
4 threads (WSL2), against NexusFlow's 14.7 µs.

### NexusFlow: the three bills it pays for generality

| What it pays | Where | Why it exists |
|---|---|---|
| `Message` refcount per hop | `std::shared_ptr` payload across each edge | one payload, many consumers (fan-out, join, sink) |
| A queue crossing per hop | SPSC edge queue, atomic publish even same-thread | decoupling, backpressure, pool scheduling |
| Pool dispatch per turn | `StepOnce`/`OutputRoom`/counters in `ThreadPool::Loop` | `--pool-size n`, metrics, observable state |

Those three are what a general DAG engine buys: dynamic shapes, fan-in/fan-out,
external injection with blocking backpressure, per-module counters, and a
shutdown that drains. Taskflow has none of them, which is exactly why its bill
is smaller.

### FastFlow: one thread per stage, a queue per hop

Measured on the same empty chain on WSL2, FastFlow spends **2,653 cycles per
frame** — below NexusFlow's 5,662 — and delivers 7.73 M fps on six threads
(6.00 cores). Under the 500-iteration load it lands at 15.7 µs of CPU per frame
and 386 µs p50, next to raw.

Two things dominate the result:

1. **One thread per stage.** `ff_node_t` hands a pointer to the next stage's
   SWSR queue; there is no scheduler step and no pool slot to wait for.
2. **Queues are unbounded unless the build asks otherwise.** `ff/config.hpp` sets
   `FF_FIXED_SIZE` only when `FF_BOUNDED_BUFFER` is defined, so a default build
   never blocks the producer. Measured with that default, this same program grew
   to a 1.8 GB working set and a 100 ms sink p50 inside a two-second window. The
   row above is the bounded form (`setXNode{Input,Output}QueueLength(64, true)`),
   i.e. what the other implementations do with `--capacity 64`.

FastFlow is WSL2-only here: its Windows port (`pthread_minport_windows.h`) does
not implement `pthread_cond_timedwait`, so the MSVC build fails at compile time.

### The trade, stated once

| Framework | Model | Wins on | Pays with |
|---|---|---|---|
| raw | hand-written rings, one thread per stage | the lowest per-frame cost measured | no reuse, no metrics, no dynamic shape |
| Taskflow | static pipeline, one thread per line | zero hand-off, zero allocation | no queue, no fan-in/out, no injection, no runtime graph edits |
| TBB parallel_pipeline | static filter chain, tokens | cheap ordering, no graph nodes | fixed chain, no fan-in/out, no injection, no observable queue |
| TBB flow::graph | dataflow nodes + unbounded queues | composability, flow control nodes | a queue and scheduler hop per edge |
| DeepStream | GStreamer plugins over NVDEC + TensorRT `nvinfer`, batched | GPU decode/infer throughput, multi-stream batching, tracker/OSD out of the box | NVIDIA-only, GStreamer/plugin complexity, batch latency, no generic CPU DAG |
| FastFlow | static `ff_pipeline`, one thread per node | one thread per stage, no scheduler hop | unbounded queues by default, no fan-in/out, no injection |
| NexusFlow | static DAG, per-edge queues, opt-in pool | injection/backpressure, join by key, metrics, pool | refcount + queue + dispatch per hop |

None of these is "better"; the benchmark exists to show what each choice costs
on the same shape, so the choice can be made on purpose.

### GPU pipelines

The tables above measure the executor with no GPU work; they are not a claim
that NexusFlow is CPU-only. The archived `aifootball` extension (remote branch
`archive/aifootball`) is a real GPU pipeline on the
same framework — TensorRT stages wired as ordinary NexusFlow modules — and the
executor does not change for GPU stages. That application is not a benchmark:
its numbers describe one sport, one clip, one ROI. The GPU comparison therefore
has its own plan and directory, `benchmarks/gpu/README.md`: YOLOv8/YOLO11
detection with YOLO-pose or HRNet-W32 second stages, fp16 only, 1–16 streams,
300 s windows, engines built with `--builderOptimizationLevel=3 --noTF32`.

Why the DeepStream row still has no number: it needs the same clip, the same
ONNX→engine builds and the same ROI semantics. `nvinfer` hosts YOLO and ResNet
fine, but its tracker is NvDCF, not ByteTrack, so preset D is not the same
pipeline. It also needs the ~15 GB container and a running Docker engine —
Docker Desktop is installed here but not running, and CUDA, TensorRT, FFmpeg and
the engines are not present. Until that setup exists, the DeepStream row in the
trade table below is architecture, not measurement.

> Planned additions: OpenCV G-API (streaming DAG).
> HPX and Arrow Acero are not measured: neither builds in this WSL2 image
> without a source build, and a 30-minute build per framework would not change
> the conclusion above.

## Known issues found while measuring

* `--topology inject` with `--pool-size 4` first produced `delivered = 64`:
  the pool marked the passive source's output edge as thread-local because the
  source worker and its consumer shared a slot, but the real producer is the
  thread calling `Pipeline::Push`. A local edge does not block when full, so
  `Push` returned `kQueueFull` and the harness stopped the window. Fixed by
  `Worker::SetExternalProducer()` / `ThreadPool::Start()` skipping such edges;
  the numbers above are with the fix.
* The first WSL2 numbers came from a NexusFlow build made out of a snapshot
  (`/root/nf8`) that already had the passive-source fix while the benchmark
  branch did not, and with the image's default g++ 9.4 while Taskflow used
  g++-11. Everything above was re-measured after merging the fix, from one
  tree, with g++-11 for every WSL2 program.
* `tbb::parallel_pipeline` first took `--workers` as `max_live_tokens`, which
  left the arena at its default 28 threads (7.1 cores measured) and the chain
  at four tokens instead of the capacity. It now bounds the arena with
  `global_control` and sizes the tokens from `--capacity`.
* The blocking comparison programs share `--warmup-ms` (1 s) and count a
  frame only if it reaches the sink inside the window; NexusFlow's harness
  discards one full repetition instead. Warm-up and shutdown drain are excluded
  on both sides. Per-run rows are kept in `results/windows.csv` and
  `results/wsl.csv`.
* FastFlow runs through `fastflow_pipeline.cpp`: same `Work` loop, same
  warm-up/window/pinning, and its own sink so latency lands in the same
  histogram. RaftLib was tried for the same slot and dropped: master (2026-11-30)
  does not compile with `cmp::Frame` ports on GCC 9/11 — value ports fail inside
  `RingBufferBase`'s `inline_class_alloc` path (`producer_data.write_stats` is not
  found), and pointer ports fail in `Buffer::Data`'s specialization.
