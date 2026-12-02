# 虚拟采集卡 · 采集回调内存生命周期原型

在同一个模拟采集设备上，对比两种缓冲交付策略：

- **租约（lease）**：异步租用采集块，消费方在租期内持有设备块（零拷贝保留）。
- **复制（copy）**：回调内把帧复制到独立预算的复制池，回调结束即归还设备块。

设备默认只暴露 **2 个采集块**，慢消费者可以跨过下一次回调。面板把回调线程的真实状态（头阻塞、回调尾延迟、租约越期、峰值驻留、异常）直接显示出来，并用归档帧号条码和预览延迟作为证据。

## 图形入口（采集回调原型的主入口）

采集回调的运行与观测以**图形面板**为主入口；CLI 只作辅助。

```bash
python3 -m virtual_capture.panel            # 自动打开浏览器
python3 -m virtual_capture.panel --no-browser --port 8765
```

打开后：

1. 「虚拟设备」下拉切换设备（默认 `label-320`，带帧号条码）。
2. 「交付策略」选择 `auto` / `lease` / `copy`；「虚拟设备暴露采集块数」选 **2 块**。
3. 「回调头等待上限」「消费方释放延迟」「模拟慢渲染」控制压力；「中途停止」可在第 N 个视频回调后自动停。
4. 点击「开始采集」。

面板上同时可见：

- **实时预览**：真实回调帧经 SSE 绘制的画布 + 音频表。
- **回调内核状态**：回调计数、头阻塞、回调尾 p95/max、设备块驻留、租约越期、复制池峰值。
- **采集回调实时状态 / 异常**：逐条列出 `lease_term_overrun`、`callback_head_blocked`、`archive_frame_*` 等异常。

停止后「核验结果」显示 `通过 x/y；头阻塞 …；租期越界 …；异常 …`，完整明细写入运行目录的 `verification.json`。

> 当 `回调头等待上限 = 0` 且 2 个块都被慢消费者占住时，回调线程会因 `BufferExhausted` 立即失败；这是租约策略把块占死后的真实表现。要看阻塞而不立刻失败，把该上限调到约 300ms。

## 可复现实验（回调尾延迟 / 缓冲存活，均由代码重算）

```bash
python3 -m virtual_capture.experiments --output-root runtime_outputs/experiments
python3 -m virtual_capture.experiments --recompute-only runtime_outputs/experiments/two-slot-slow-preview-lease
```

`experiments` 会跑 4 个场景（lease / copy × 持续慢预览 / 中途停止），并把结果写入 `runtime_outputs/experiments/evidence.json`。**evidence 中的回调尾延迟、帧序、条码、记录帧数全部从 `callbacks.jsonl` / `preview-timeline.jsonl` / `media-timeline.jsonl` / `recording.avi` 重算**，不复用内核自报值。结论见 [`docs/capture-memory-decision.md`](docs/capture-memory-decision.md)。

## CLI 辅助

```bash
python3 -m virtual_capture.demo --seconds 3 --retention auto   # 跑一次媒体链
python3 -m unittest discover -s tests                          # 21 个测试
```

`demo` 只验证媒体链是否写通；采集回调的策略/占用结论以面板与 `experiments` 为准。
