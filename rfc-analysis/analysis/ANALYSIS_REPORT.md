# RJDAP Phase 2 Experiment Analysis

Analysis of all 20 automated runs (4 scenarios × 5 runs, `1,000` tasks, `4` workers) and 8 `libpcap` captures in [`results_20261225_192238/`](../../results_20261225_192238/), executed in WSL2 (`Ubuntu-24.04`) on the unified `server.py` + `TaskManager` stack. Every run completed `1000/1000` unique tasks with zero `stderr` output; Worker 2 logged one retry-exhaustion event (`gave_up_count = 1`) in `severe_loss/run_2`, though the server had already recorded that task's result.

## Reproduce

```powershell
uv run --with matplotlib --with numpy python rfc-analysis/analysis/analyze_experiments.py
```

Generated datasets live under [`data/`](data/) (`runs_summary.csv`, `worker_distribution.csv`, `scenario_stats.csv`, `progress_timeseries.csv`, `pcap_summary.csv`, `pcap_excerpts.txt`) and figures under [`plots/`](plots/) (300 DPI `.png` + `.svg`). Each run directory under `results_20261225_192238/` also archives its per-run `worker_*.csv` files (155 CSVs total).

## Summary Metrics (Min / Median / Max, n = 5 runs)

| Scenario | `total_completion_time` (s) | Throughput (tasks/s) | `reassigned_task_count` | `duplicate_results_dropped` | Worker Retransmissions | Mean Worker Idle (ms) | Mean ACK Wait (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Baseline (LAN)** | 12.05 / **13.19** / 14.47 | 69.1 / **75.8** / 83.0 | 0 / **0** / 0 | 0 / **0** / 5 | 0 / **0** / 5 | 19.3 / **23.3** / 27.3 | 132.2 / **148.2** / 264.5 |
| **Worker Crash (Kill W1)** | 14.97 / **15.79** / 17.05 | 58.7 / **63.3** / 66.8 | 1 / **1** / 1 | 0 / **0** / 0 | 0 / **0** / 0 | 17.9 / **20.8** / 30.1 | 171.2 / **188.5** / 198.5 |
| **Severe Loss (`loss 10%`)** | 34.58 / **41.42** / 45.69 | 21.9 / **24.1** / 28.9 | 0 / **0** / 0 | 92 / **109** / 119 | 193 / **232** / 257 | 15,027 / **21,989** / 24,396 | 6,562 / **7,759** / 8,521 |
| **Delayed ACKs (`delay 150ms`)** | 84.65 / **85.09** / 85.46 | 11.7 / **11.8** / 11.8 | 0 / **0** / 0 | 1,000 / **1,000** / 1,000 | 1,000 / **1,000** / 1,000 | 314.1 / **316.2** / 321.1 | 73,091 / **73,366** / 73,401 |

## Wire-Level PCAP Summary (UDP Port 5005, Runs 1–2)

All 8 `.pcap` captures contain `0` malformed RJDAP packets (`bad_pkts = 0`), and `tcpdump -U` + `0.5 s` drain pause eliminated fast-run truncation (`1,000/1,000` task results captured in both `baseline` and `worker_crash`).

| Capture | Duration (s) | Total Pkts | Dispatch | Result (att. 1) | Result (retry) | ACK | Heartbeat | Join | Header Overhead | Signaling Overhead |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `baseline_run1.pcap` | 13.205 | 3,060 | 1,004 | 1,000 | 0 | 1,000 | 52 | 4 | 75.48% | 26.33% |
| `baseline_run2.pcap` | 14.475 | 3,067 | 1,007 | 1,000 | 0 | 1,000 | 56 | 4 | 75.51% | 26.40% |
| `worker_crash_run1.pcap` | 16.723 | 3,057 | 1,005 | 1,000 | 0 | 1,000 | 48 | 4 | 75.47% | 26.24% |
| `worker_crash_run2.pcap` | 17.049 | 3,057 | 1,005 | 1,000 | 0 | 1,000 | 48 | 4 | 75.47% | 26.24% |
| `severe_loss_run1.pcap` | 41.424 | 3,273 | 1,007 | 901 | 208 | 1,000 | 153 | 4 | 75.36% | 27.42% |
| `severe_loss_run2.pcap` | 40.631 | 3,244 | 1,004 | 913 | 179 | 999 | 145 | 4 | 75.37% | 27.42% |
| `delayed_acks_run1.pcap` | 84.975 | 5,347 | 1,007 | 1,000 | 1,000 | 2,000 | 336 | 4 | 77.51% | 35.01% |
| `delayed_acks_run2.pcap` | 85.240 | 5,347 | 1,007 | 1,000 | 1,000 | 2,000 | 336 | 4 | 77.51% | 35.01% |

## Key Findings & Variance Explanations

1. **Baseline (LAN):** Median completion time is `13.19 s` (`12.05–14.47 s`, SD `0.881 s`), slower than the earlier pre-refactor native run (`results_20261218_201438/`, `5.13 s`) because WSL2 writes per-task logs and CSVs across the Windows NTFS mount (`/mnt/c/`). Workers split tasks evenly (`247–252`). Run 3 experienced `5` transient loopback retries (`1` on W1, `2` on W2, `1` on W3, `1` on W4; `ack_wait_ms` mean rose to `264.5 ms`), all suppressed cleanly by `TaskManager.process_result()`.
2. **Worker Crash (Kill W1 after 3 tasks):** Completion time rises from `13.19 s` to `15.79 s` (`1.20x`, `63.3 tasks/s`, `83.5%` of baseline). In every run, Worker 1 crashes after 3 tasks, one in-flight task times out at `5.0 s` and is reassigned (`reassigned_task_count = 1`; Task 13 in Run 1, captured end-to-end in `worker_crash_run1.pcap` from `132.0 ms` to `5,212.9 ms`), and Workers 2–4 absorb the remaining `997` tasks evenly (`330–334` each) with zero duplicates.
3. **Severe Loss (`tc netem loss 10%` on `lo`):** Highest variance across all metrics (`34.58–45.69 s`, SD `4.243 s`; duplicates `92–119`; retransmissions `193–257`; zero server reassignments). Applying `netem` on `lo` drops packets in both directions (`TASK_DISPATCH`, `TASK_RESULT`, and `ACK_RESULT`). Lost `TASK_DISPATCH` frames wait for a `1.0 s` `IDLE` heartbeat to re-trigger dispatch, driving mean worker idle time to **~22.0 s**. In Run 2, Worker 2 logged `gave_up_count = 1` (server still stored `1000/1000` unique tasks; `999` ACKs captured in `severe_loss_run2.pcap`). In Runs 4 (W2: `59.6 s`) and 5 (W1: `49.3 s`), one worker missed the dropped `task_id=0` shutdown sentinel and exited cleanly via the `15.0 s` `idle_timeout` fallback. Uneven drop bursts skew task shares (`204–288`).
4. **Delayed ACKs (`tc netem delay 150ms` on `lo`):** Tightest relative variance (`84.65–85.46 s`, SD `0.318 s`, CV `0.4%`), **but exactly `1,000` retransmissions and `1,000` duplicate results dropped on every run.** Two factors combine: `netem delay 150ms` on `lo` delays both directions (~`300 ms` RTT), and `worker.py` starts `RtoEstimator` at `INITIAL_RTO_SECONDS = 0.2 s` while enforcing Karn's rule, pinning `RTO` at `200 ms` for the entire queue. Throughput caps at `11.75 tasks/s`, and ACK wait consumes `73.4 s`.
5. **High Header Overhead (75.4–77.5%):** Because Phase 2 task payloads are tiny (`5–11 B` CSV strings and `7–8 B` results) plus `0 B` ACKs, the fixed `18 B` header accounts for ~75.5% of UDP application bytes (`77.5%` under Delayed ACKs). Larger real compute payloads reduce this ratio sharply.

## Resolved Caveats & Remaining Limitations

- **Resolved:** `server.py` now imports and delegates to `TaskManager`, and `TaskManager.load_tasks()` generates the exact `WORKER_CONTRACT.md` CSV `<start>,<end>,<zeros>` payloads (15/15 unit & integration tests passing).
- **Resolved:** `run_experiments.sh` now passes `tcpdump -U` with a `0.5 s` drain pause (capturing `1,000/1,000` results in all baseline and crash PCAPs) and archives per-run `worker_*.csv` files into each `$RUN_DIR` (155 CSVs saved).
- **Remaining:** `tc netem delay 150ms` on `lo` delays both directions (~`300 ms` RTT) rather than server-outbound ACKs only; `INITIAL_RTO_SECONDS = 0.2 s` triggers the Karn's-rule lock above `200 ms` RTT; WSL2 `/mnt/c/` NTFS I/O slows absolute compute/log wall time (`13.19 s` vs. `5.13 s` on native Linux); and `Compute + Overhead` in Fig. 3 is a subtracted residual rather than direct CPU timing.
