# RJDAP Phase 2 Experiment Analysis

Analysis of all 20 automated runs (4 scenarios × 5 runs, `1,000` tasks, `4` workers) and 8 `libpcap` captures in [`results_20261218_201438/`](../../results_20261218_201438/). Every run completed `1000/1000` unique tasks with zero `stderr` output and zero `gave_up` tasks.

## Reproduce

```powershell
uv run --with matplotlib --with numpy python rfc-analysis/analysis/analyze_experiments.py
```

Generated datasets live under [`data/`](data/) (`runs_summary.csv`, `worker_distribution.csv`, `scenario_stats.csv`, `progress_timeseries.csv`, `pcap_summary.csv`, `pcap_excerpts.txt`) and figures under [`plots/`](plots/) (300 DPI `.png` + `.svg`).

## Summary Metrics (Min / Median / Max, n = 5 runs)

| Scenario | `total_completion_time` (s) | Throughput (tasks/s) | `reassigned_task_count` | `duplicate_results_dropped` | Worker Retransmissions | Mean Worker Idle (ms) | Mean ACK Wait (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Baseline (LAN)** | 5.02 / **5.13** / 5.23 | 191.2 / **195.1** / 199.1 | 0 / **0** / 0 | 0 / **0** / 0 | 0 / **0** / 0 | 9.3 / **12.7** / 15.3 | 100.2 / **105.5** / 116.2 |
| **Worker Crash (Kill W1)** | 6.87 / **6.99** / 7.14 | 140.1 / **143.2** / 145.5 | 1 / **1** / 1 | 0 / **0** / 0 | 0 / **0** / 0 | 11.4 / **13.0** / 14.6 | 143.9 / **151.0** / 154.3 |
| **Severe Loss (`loss 10%`)** | 33.48 / **40.54** / 41.54 | 24.1 / **24.7** / 29.9 | 0 / **0** / 2 | 82 / **110** / 123 | 204 / **236** / 264 | 20,139 / **25,935** / 28,377 | 6,491 / **8,382** / 8,897 |
| **Delayed ACKs (`delay 150ms`)** | 80.79 / **83.64** / 84.55 | 11.8 / **12.0** / 12.4 | 0 / **0** / 0 | 1,000 / **1,000** / 1,000 | 1,000 / **1,000** / 1,000 | 316.0 / **318.0** / 322.1 | 73,211 / **73,326** / 74,028 |

## Wire-Level PCAP Summary (UDP Port 5005, Runs 1–2)

All 8 `.pcap` captures contain `0` malformed RJDAP packets (`bad_pkts = 0`).

| Capture | Duration (s) | Total Pkts | Dispatch | Result (att. 1) | Result (retry) | ACK | Heartbeat | Join | Header Overhead | Signaling Overhead |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `baseline_run1.pcap` | 4.325 | 2,697 | 895 | 891 | 0 | 891 | 16 | 4 | 75.43% | 25.58% |
| `baseline_run2.pcap` | 4.307 | 2,688 | 892 | 888 | 0 | 888 | 16 | 4 | 75.43% | 25.58% |
| `worker_crash_run1.pcap` | 6.332 | 2,816 | 934 | 930 | 0 | 930 | 18 | 4 | 75.41% | 25.60% |
| `worker_crash_run2.pcap` | 6.328 | 2,780 | 922 | 918 | 0 | 918 | 18 | 4 | 75.42% | 25.61% |
| `severe_loss_run1.pcap` | 41.234 | 3,272 | 1,000 | 898 | 225 | 1,000 | 145 | 4 | 75.27% | 27.17% |
| `severe_loss_run2.pcap` | 33.182 | 3,230 | 1,000 | 904 | 201 | 1,000 | 121 | 4 | 75.27% | 26.84% |
| `delayed_acks_run1.pcap` | 80.935 | 5,328 | 1,004 | 1,000 | 1,000 | 2,000 | 320 | 4 | 77.49% | 34.84% |
| `delayed_acks_run2.pcap` | 83.002 | 5,332 | 1,000 | 1,000 | 1,000 | 2,000 | 328 | 4 | 77.49% | 34.95% |

## Key Findings & Variance Explanations

1. **Baseline (LAN):** Very tight variance (`5.02–5.23 s`, SD `0.074 s`). Four workers split the queue evenly (`249–251` tasks each, median `250`). Compute dominates worker runtime (~98%), with `~105 ms` total ACK wait and `~12.7 ms` idle time across all 250 tasks.
2. **Worker Crash (Kill W1 after 3 tasks):** Completion time rises from `5.13 s` to `6.99 s` (`143.2 tasks/s`, ~73% of baseline, matching the 3/4 drop in worker capacity). In every run, Worker 1 crashes after 3 tasks, one in-flight task times out at `5 s` and is reassigned (`reassigned_task_count = 1`), and Workers 2–4 absorb the remaining `997` tasks evenly (`332–333` each) with zero duplicates.
3. **Severe Loss (`tc netem loss 10%` on `lo`):** Highest variance across all metrics (`33.48–41.54 s`, SD `3.37 s`; duplicates `82–123`; retransmissions `204–264`). Applying `netem` on `lo` drops packets in both directions (`TASK_DISPATCH`, `TASK_RESULT`, and `ACK_RESULT`). Lost `TASK_DISPATCH` frames wait for a `1.0 s` `IDLE` heartbeat to re-trigger dispatch, driving mean worker idle time to **~25.9 s (62% of runtime)**. Occasional `5 s` server-side timeout reassignments occurred in Run 2 (`reassigned_task_count = 2`). Uneven per-worker loss bursts also skew task shares (medians `235–260`, full range `211–304`).
4. **Delayed ACKs (`tc netem delay 150ms` on `lo`):** Lowest variance relative to duration (`80.79–84.55 s`, SD `1.42 s`), **but exactly `1,000` retransmissions and `1,000` duplicate results dropped on every run.** Two factors combine:
   - `netem delay 150ms` on loopback (`lo`) delays traffic in **both directions**, producing an actual RTT of **~300 ms**.
   - `worker.py` starts `RtoEstimator` at `INITIAL_RTO_SECONDS = 0.2 s` (`200 ms`) and enforces **Karn's rule** (skipping RTT sampling on retransmitted attempts). Because attempt 1 always times out at `200 ms < 300 ms`, **no task ever records an RTT sample**, pinning `RTO` at `200 ms` for the entire 1,000-task queue. Throughput stabilizes at `4 workers / ~0.333 s ≈ 12.0 tasks/s`, and ACK wait consumes **88%** of worker runtime. The server still suppresses every duplicate cleanly (`unique = 1000/1000`).
5. **High Header Overhead (75–77%):** Because Phase 2 task payloads are tiny (`5–11 B` CSV strings and `~8 B` results) plus `0 B` ACKs, the fixed `18 B` header accounts for ~75% of UDP application bytes (`77.5%` under Delayed ACKs). Larger real compute payloads would reduce this ratio sharply.

## Measurement & Code Limitations to Note

- **PCAP truncation on fast runs:** In `baseline` and `worker_crash`, `tcpdump` captured `~890–930` of `1,000` task cycles (`~0.8–0.9 s` short of run duration) because `run_experiments.sh` kills `tcpdump` immediately after server exit without flushing (`-U` or short drain sleep). `severe_loss` and `delayed_acks` captured all `1,000` task cycles.
- **Missing per-run worker CSVs in raw results:** `run_experiments.sh` did not copy `results/worker_*.csv` into `$RUN_DIR`, so these datasets were parsed from the 20 `server.log` + `workers.log` pairs.
- **`task_manager.py` vs. `mock_server.py` drift:** `mock_server.py` does not import `task_manager.py` (CSV `<start>,<end>,<zeros>` payloads and `5.0 s` timeout vs. JSON payloads and `0.2 s` timeout in `task_manager.py`).
- **Residual `Compute + Overhead` bar in Fig. 3:** Calculated as `total_runtime - ack_wait - idle_wait`, so in `delayed_acks` (`9.9 s`) it includes `netem` dispatch/heartbeat/scheduling overhead outside `ack_wait_ms` alongside CPU hash compute.
