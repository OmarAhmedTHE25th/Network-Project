"""Reproducible Phase 2 data analysis and plotting pipeline for RJDAP.

Parses all 20 experiment runs (4 scenarios x 5 runs) and 8 libpcap captures
from the results directory, exports clean CSV summaries and annotated PCAP
wire excerpts, and generates 6 publication-quality plots (PNG + SVG).

Usage:
    uv run --with matplotlib --with numpy python rfc-analysis/analysis/analyze_experiments.py
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import re
import struct
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

# Ensure repository root is importable for protocol.py
REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from protocol import HEADER_SIZE, MessageType, ProtocolError, unpack_message  # noqa: E402

SCENARIOS = ["baseline", "worker_crash", "severe_loss", "delayed_acks"]
SCENARIO_LABELS = {
    "baseline": "Baseline\n(LAN)",
    "worker_crash": "Worker Crash\n(Kill W1)",
    "severe_loss": "Severe Loss\n(netem 10%)",
    "delayed_acks": "Delayed ACKs\n(150 ms ea. way)",
}
SCENARIO_SHORT = {
    "baseline": "Baseline (LAN)",
    "worker_crash": "Worker Crash (Kill W1)",
    "severe_loss": "Severe Loss (10%)",
    "delayed_acks": "Delayed ACKs (150 ms)",
}
SCENARIO_COLORS = {
    "baseline": "#1B365D",      # navy
    "worker_crash": "#D97706",  # amber
    "severe_loss": "#B91C1C",   # crimson
    "delayed_acks": "#0F766E",  # teal
}

SERVER_LINE_RE = re.compile(
    r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3})\]\s+(.*)$"
)
CONNECTED_RE = re.compile(r"WORKER CONNECTED worker_id=(\d+)")
COMPLETED_RE = re.compile(
    r"ALL TASKS COMPLETED unique=(\d+)/(\d+) duplicate_results=(\d+)"
)
REASSIGN_RE = re.compile(
    r"REASSIGN task_id=(\d+)(?: previous_worker=(\d+|None))? timeout=([\d.]+)s"
)
DUP_RE = re.compile(r"DUPLICATE TASK_RESULT task_id=(\d+) attempt_num=(\d+)")
STATUS_RE = re.compile(
    r"STATUS completed=(\d+)/(\d+) pending=(\d+) in_flight=(\d+) workers=(\d+)"
)
WORKER_SUMMARY_RE = re.compile(
    r"Worker (\d+): \[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3})\].*"
    r"FINAL SUMMARY total_tasks=(\d+) total_retransmissions=(\d+) "
    r"duplicates_resent_from_cache=(\d+) gave_up_count=(\d+) "
    r"worker_idle_time_ms=([\d.]+) ack_wait_ms=([\d.]+) total_runtime_ms=([\d.]+)"
)
WORKER_CRASH_RE = re.compile(
    r"Worker (\d+): stopped by --kill-after (\d+) tasks"
)


def parse_ts(ts_str: str) -> dt.datetime:
    return dt.datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S.%f")


def parse_server_log(path: Path) -> dict[str, Any]:
    first_connected_ts: dt.datetime | None = None
    all_completed_ts: dt.datetime | None = None
    unique_completed = 0
    total_tasks = 0
    dup_reported = 0
    dup_lines = 0
    reassign_count = 0
    reassigned_task_ids: list[int] = []
    status_rows: list[dict[str, Any]] = []
    connected_workers: set[int] = set()

    for line in path.read_text(encoding="utf-8").splitlines():
        m = SERVER_LINE_RE.match(line)
        if not m:
            continue
        ts = parse_ts(m.group(1))
        msg = m.group(2)

        cm = CONNECTED_RE.search(msg)
        if cm:
            connected_workers.add(int(cm.group(1)))
            if first_connected_ts is None:
                first_connected_ts = ts
            continue

        rm = REASSIGN_RE.search(msg)
        if rm:
            reassign_count += 1
            reassigned_task_ids.append(int(rm.group(1)))
            continue

        dm = DUP_RE.search(msg)
        if dm:
            dup_lines += 1
            continue

        sm = STATUS_RE.search(msg)
        if sm and first_connected_ts is not None:
            status_rows.append(
                {
                    "elapsed_s": (ts - first_connected_ts).total_seconds(),
                    "completed": int(sm.group(1)),
                    "total": int(sm.group(2)),
                    "pending": int(sm.group(3)),
                    "in_flight": int(sm.group(4)),
                    "workers": int(sm.group(5)),
                }
            )
            continue

        am = COMPLETED_RE.search(msg)
        if am:
            all_completed_ts = ts
            unique_completed = int(am.group(1))
            total_tasks = int(am.group(2))
            dup_reported = int(am.group(3))

    if first_connected_ts is None or all_completed_ts is None:
        raise ValueError(f"Incomplete server log: {path}")

    completion_s = (all_completed_ts - first_connected_ts).total_seconds()
    return {
        "first_connected_ts": first_connected_ts,
        "all_completed_ts": all_completed_ts,
        "total_completion_time_s": completion_s,
        "unique_tasks_completed": unique_completed,
        "expected_tasks": total_tasks,
        "duplicate_results_dropped": dup_reported,
        "duplicate_log_lines": dup_lines,
        "reassigned_task_count": reassign_count,
        "reassigned_task_ids": reassigned_task_ids,
        "workers_connected": len(connected_workers),
        "status_rows": status_rows,
    }


def parse_workers_log(path: Path, expected_tasks: int) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    crashed_indices: list[tuple[int, int]] = []

    for line in path.read_text(encoding="utf-8").splitlines():
        sm = WORKER_SUMMARY_RE.search(line)
        if sm:
            wid = int(sm.group(1))
            tt = int(sm.group(3))
            retrans = int(sm.group(4))
            dup_cache = int(sm.group(5))
            gave_up = int(sm.group(6))
            idle_ms = float(sm.group(7))
            ack_ms = float(sm.group(8))
            runtime_ms = float(sm.group(9))
            compute_ms = max(0.0, runtime_ms - idle_ms - ack_ms)
            rows.append(
                {
                    "worker_id": wid,
                    "status": "completed",
                    "total_tasks": tt,
                    "total_retransmissions": retrans,
                    "duplicates_resent_from_cache": dup_cache,
                    "gave_up_count": gave_up,
                    "worker_idle_time_ms": idle_ms,
                    "ack_wait_ms": ack_ms,
                    "total_runtime_ms": runtime_ms,
                    "est_compute_ms": compute_ms,
                }
            )
            continue

        cm = WORKER_CRASH_RE.search(line)
        if cm:
            crashed_indices.append((len(rows), int(cm.group(1))))
            rows.append(
                {
                    "worker_id": int(cm.group(1)),
                    "status": "crashed",
                    "total_tasks": 0,  # filled from conservation check below
                    "total_retransmissions": "",
                    "duplicates_resent_from_cache": "",
                    "gave_up_count": "",
                    "worker_idle_time_ms": "",
                    "ack_wait_ms": "",
                    "total_runtime_ms": "",
                    "est_compute_ms": "",
                }
            )

    if len(crashed_indices) == 1:
        idx, _ = crashed_indices[0]
        completed_sum = sum(
            int(r["total_tasks"]) for r in rows if r["status"] == "completed"
        )
        rows[idx]["total_tasks"] = expected_tasks - completed_sum

    rows.sort(key=lambda r: int(r["worker_id"]))
    return rows


def parse_pcap(path: Path, port: int = 5005) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    data = path.read_bytes()
    if len(data) < 24:
        raise ValueError(f"Truncated pcap global header: {path}")

    magic = struct.unpack("<I", data[:4])[0]
    if magic == 0xA1B2C3D4:
        endian = "<"
    elif magic == 0xD4C3B2A1:
        endian = ">"
    else:
        raise ValueError(f"Unsupported pcap magic {hex(magic)} in {path}")

    _, v_maj, v_min, _, _, _, linktype = struct.unpack(f"{endian}IHHiIII", data[:24])
    if linktype != 1:
        raise ValueError(f"Expected Ethernet linktype=1, got {linktype} in {path}")

    offset = 24
    counts: dict[str, int] = defaultdict(int)
    bytes_by_type: dict[str, int] = defaultdict(int)
    result_attempt1 = 0
    result_retries = 0
    bad_pkts = 0
    valid_pkts = 0
    total_header_bytes = 0
    total_payload_bytes = 0
    total_udp_bytes = 0
    total_wire_bytes = 0
    first_ts: float | None = None
    last_ts = 0.0
    sample_records: list[dict[str, Any]] = []

    while offset + 16 <= len(data):
        ts_sec, ts_usec, incl_len, orig_len = struct.unpack(
            f"{endian}IIII", data[offset : offset + 16]
        )
        offset += 16
        frame = data[offset : offset + incl_len]
        offset += incl_len
        if len(frame) < 14:
            continue

        eth_type = struct.unpack("!H", frame[12:14])[0]
        ip_off = 14
        if eth_type == 0x8100:  # VLAN tag
            eth_type = struct.unpack("!H", frame[16:18])[0]
            ip_off = 18
        if eth_type != 0x0800 or len(frame) < ip_off + 20:
            continue

        ihl = (frame[ip_off] & 0x0F) * 4
        ip_proto = frame[ip_off + 9]
        if ip_proto != 17:  # UDP only
            continue

        udp_off = ip_off + ihl
        if len(frame) < udp_off + 8:
            continue
        sport, dport, ulen, _ = struct.unpack("!HHHH", frame[udp_off : udp_off + 8])
        if sport != port and dport != port:
            continue

        udp_payload = frame[udp_off + 8 : udp_off + ulen]
        ts = ts_sec + ts_usec / 1_000_000.0
        if first_ts is None:
            first_ts = ts
        last_ts = ts

        try:
            hdr, payload = unpack_message(udp_payload)
        except ProtocolError:
            bad_pkts += 1
            continue

        valid_pkts += 1
        mname = hdr.msg_type.name
        counts[mname] += 1
        bytes_by_type[mname] += len(udp_payload)
        total_header_bytes += HEADER_SIZE
        total_payload_bytes += hdr.payload_len
        total_udp_bytes += len(udp_payload)
        total_wire_bytes += orig_len

        if hdr.msg_type == MessageType.TASK_RESULT:
            if hdr.attempt_num == 1:
                result_attempt1 += 1
            elif hdr.attempt_num > 1:
                result_retries += 1

        sample_records.append(
            {
                "rel_ms": (ts - first_ts) * 1000.0,
                "sport": sport,
                "dport": dport,
                "msg_type": mname,
                "task_id": hdr.task_id,
                "worker_id": hdr.worker_id,
                "attempt_num": hdr.attempt_num,
                "payload_len": hdr.payload_len,
                "payload": payload.decode("utf-8", errors="replace"),
                "crc32": f"0x{hdr.checksum:08X}",
                "udp_len": len(udp_payload),
            }
        )

    signaling_bytes = (
        bytes_by_type["WORKER_JOIN"]
        + bytes_by_type["HEARTBEAT"]
        + bytes_by_type["ACK_RESULT"]
    )
    summary = {
        "pcap_file": path.name,
        "pcap_version": f"{v_maj}.{v_min}",
        "capture_duration_s": round(last_ts - first_ts, 3) if first_ts is not None else 0.0,
        "total_rjdap_pkts": valid_pkts,
        "bad_pkts": bad_pkts,
        "worker_join_pkts": counts["WORKER_JOIN"],
        "heartbeat_pkts": counts["HEARTBEAT"],
        "task_dispatch_pkts": counts["TASK_DISPATCH"],
        "task_result_attempt1_pkts": result_attempt1,
        "task_result_retry_pkts": result_retries,
        "task_result_total_pkts": counts["TASK_RESULT"],
        "ack_result_pkts": counts["ACK_RESULT"],
        "rjdap_header_bytes": total_header_bytes,
        "rjdap_payload_bytes": total_payload_bytes,
        "rjdap_udp_bytes": total_udp_bytes,
        "wire_frame_bytes": total_wire_bytes,
        "signaling_udp_bytes": signaling_bytes,
        "header_overhead_pct": round(100.0 * total_header_bytes / total_udp_bytes, 2)
        if total_udp_bytes
        else 0.0,
        "signaling_overhead_pct": round(100.0 * signaling_bytes / total_udp_bytes, 2)
        if total_udp_bytes
        else 0.0,
    }
    return summary, sample_records


def write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def compute_stats(values: list[float]) -> dict[str, float]:
    arr = np.asarray(values, dtype=float)
    return {
        "min": float(np.min(arr)),
        "median": float(np.median(arr)),
        "max": float(np.max(arr)),
        "mean": float(np.mean(arr)),
        "std": float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0,
    }


def setup_mpl_style() -> None:
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 9.5,
            "axes.titlesize": 10.5,
            "axes.titleweight": "bold",
            "axes.labelsize": 9.5,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.edgecolor": "#475569",
            "axes.linewidth": 0.8,
            "xtick.color": "#1E293B",
            "ytick.color": "#1E293B",
            "grid.color": "#CBD5E1",
            "grid.linestyle": "--",
            "grid.linewidth": 0.6,
            "grid.alpha": 0.8,
            "legend.frameon": True,
            "legend.facecolor": "white",
            "legend.edgecolor": "#CBD5E1",
            "legend.fontsize": 8.2,
            "figure.facecolor": "white",
            "axes.facecolor": "white",
            "savefig.bbox": "tight",
            "savefig.pad_inches": 0.12,
        }
    )


def save_fig(fig: plt.Figure, out_dir: Path, name: str) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_dir / f"{name}.png", dpi=300)
    fig.savefig(out_dir / f"{name}.svg")
    plt.close(fig)


def plot_range_bars(
    ax: plt.Axes,
    runs_by_scenario: dict[str, list[dict[str, Any]]],
    metric: str,
    ylabel: str,
    title: str,
    fmt: str = "{:.1f}",
    ylim_pad: float = 1.24,
    y_offset_frac: float = 0.03,
) -> None:
    x = np.arange(len(SCENARIOS))
    medians, mins, maxs = [], [], []
    all_vals = []
    for sc in SCENARIOS:
        vals = [float(r[metric]) for r in runs_by_scenario[sc]]
        all_vals.append(vals)
        medians.append(float(np.median(vals)))
        mins.append(float(np.min(vals)))
        maxs.append(float(np.max(vals)))

    colors = [SCENARIO_COLORS[sc] for sc in SCENARIOS]
    yerr = [
        [med - mn for med, mn in zip(medians, mins)],
        [mx - med for med, mx in zip(medians, maxs)],
    ]
    ax.bar(
        x,
        medians,
        width=0.58,
        color=colors,
        alpha=0.86,
        edgecolor="#0F172A",
        linewidth=0.7,
        zorder=2,
    )
    ax.errorbar(
        x,
        medians,
        yerr=yerr,
        fmt="none",
        ecolor="#0F172A",
        elinewidth=1.2,
        capsize=4,
        capthick=1.2,
        zorder=4,
    )

    rng = np.random.default_rng(7)
    for i, vals in enumerate(all_vals):
        jitter = rng.uniform(-0.12, 0.12, size=len(vals))
        ax.scatter(
            np.full(len(vals), x[i]) + jitter,
            vals,
            s=18,
            color="#FFFFFF",
            edgecolor="#0F172A",
            linewidth=0.8,
            zorder=5,
        )

    ymax = max(max(maxs), 1.0)
    ax.set_ylim(0, ymax * ylim_pad)
    for i, (med, mx) in enumerate(zip(medians, maxs)):
        ax.text(
            x[i],
            mx + ymax * y_offset_frac,
            fmt.format(med),
            ha="center",
            va="bottom",
            fontsize=8.2,
            fontweight="bold",
            color="#0F172A",
        )

    ax.set_xticks(x)
    ax.set_xticklabels([SCENARIO_LABELS[sc] for sc in SCENARIOS], fontsize=8.3)
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(axis="y", zorder=0)


def generate_plots(
    runs: list[dict[str, Any]],
    workers: list[dict[str, Any]],
    progress: list[dict[str, Any]],
    pcap_rows: list[dict[str, Any]],
    plots_dir: Path,
) -> None:
    setup_mpl_style()
    runs_by_sc: dict[str, list[dict[str, Any]]] = {sc: [] for sc in SCENARIOS}
    for r in runs:
        runs_by_sc[r["scenario"]].append(r)

    # Fig 1: Completion Time & Throughput
    fig, axes = plt.subplots(1, 2, figsize=(10.2, 4.0))
    plot_range_bars(
        axes[0],
        runs_by_sc,
        "total_completion_time_s",
        "Total Completion Time (s)",
        "(a) 1,000-Task Completion Time (Median & Min–Max)",
        fmt="{:.2f} s",
    )
    plot_range_bars(
        axes[1],
        runs_by_sc,
        "throughput_tasks_per_s",
        "Throughput (tasks/s)",
        "(b) Aggregate Throughput (Median & Min–Max)",
        fmt="{:.1f}",
    )
    fig.suptitle(
        "RJDAP Phase 2: Completion Time and Throughput Across Scenarios (n = 5 runs each)",
        fontsize=11.5,
        fontweight="bold",
        y=1.02,
    )
    fig.tight_layout()
    save_fig(fig, plots_dir, "fig1_completion_time")

    # Fig 2: Reliability Metrics (Duplicates/Retransmissions & Reassignments)
    fig, axes = plt.subplots(1, 2, figsize=(10.4, 4.0))
    x = np.arange(len(SCENARIOS))
    w = 0.34
    dup_med = [float(np.median([r["duplicate_results_dropped"] for r in runs_by_sc[sc]])) for sc in SCENARIOS]
    dup_min = [float(np.min([r["duplicate_results_dropped"] for r in runs_by_sc[sc]])) for sc in SCENARIOS]
    dup_max = [float(np.max([r["duplicate_results_dropped"] for r in runs_by_sc[sc]])) for sc in SCENARIOS]
    ret_med = [float(np.median([r["total_worker_retransmissions"] for r in runs_by_sc[sc]])) for sc in SCENARIOS]
    ret_min = [float(np.min([r["total_worker_retransmissions"] for r in runs_by_sc[sc]])) for sc in SCENARIOS]
    ret_max = [float(np.max([r["total_worker_retransmissions"] for r in runs_by_sc[sc]])) for sc in SCENARIOS]

    axes[0].bar(
        x - w / 2,
        ret_med,
        width=w,
        color="#2563EB",
        alpha=0.88,
        edgecolor="#0F172A",
        linewidth=0.7,
        label="Worker retransmissions",
        zorder=2,
    )
    axes[0].errorbar(
        x - w / 2,
        ret_med,
        yerr=[[a - b for a, b in zip(ret_med, ret_min)], [c - a for a, c in zip(ret_med, ret_max)]],
        fmt="none",
        ecolor="#0F172A",
        capsize=3.5,
        elinewidth=1.1,
        zorder=4,
    )
    axes[0].bar(
        x + w / 2,
        dup_med,
        width=w,
        color="#0F766E",
        alpha=0.88,
        edgecolor="#0F172A",
        linewidth=0.7,
        label="Duplicate results dropped (server)",
        zorder=2,
    )
    axes[0].errorbar(
        x + w / 2,
        dup_med,
        yerr=[[a - b for a, b in zip(dup_med, dup_min)], [c - a for a, c in zip(dup_med, dup_max)]],
        fmt="none",
        ecolor="#0F172A",
        capsize=3.5,
        elinewidth=1.1,
        zorder=4,
    )
    ymax0 = max(max(ret_max), max(dup_max), 10)
    axes[0].set_ylim(0, ymax0 * 1.24)
    for i in range(len(SCENARIOS)):
        axes[0].text(x[i] - w / 2, ret_max[i] + ymax0 * 0.025, f"{int(ret_med[i])}", ha="center", va="bottom", fontsize=7.8, fontweight="bold")
        axes[0].text(x[i] + w / 2, dup_max[i] + ymax0 * 0.025, f"{int(dup_med[i])}", ha="center", va="bottom", fontsize=7.8, fontweight="bold")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels([SCENARIO_LABELS[sc] for sc in SCENARIOS], fontsize=8.3)
    axes[0].set_ylabel("Packet / Result Count")
    axes[0].set_title("(a) Retransmissions vs. Duplicate Suppression")
    axes[0].legend(loc="upper left")
    axes[0].grid(axis="y", zorder=0)

    plot_range_bars(
        axes[1],
        runs_by_sc,
        "reassigned_task_count",
        "Reassigned Tasks (count)",
        "(b) Server Timeout Reassignments (5 s window)",
        fmt="{:.0f}",
        ylim_pad=1.35,
        y_offset_frac=0.04,
    )
    axes[1].set_ylim(0, 2.8)
    fig.suptitle(
        "RJDAP Phase 2: Reliability, Deduplication, and Reassignment Metrics (n = 5 runs each)",
        fontsize=11.5,
        fontweight="bold",
        y=1.02,
    )
    fig.tight_layout()
    save_fig(fig, plots_dir, "fig2_reliability_metrics")

    # Fig 3: Surviving Worker Time Breakdown (Compute vs ACK Wait vs Idle)
    fig, axes = plt.subplots(1, 2, figsize=(10.2, 4.0))
    comp_s, ack_s, idle_s = [], [], []
    for sc in SCENARIOS:
        ws = [w for w in workers if w["scenario"] == sc and w["status"] == "completed"]
        comp_s.append(float(np.mean([float(w["est_compute_ms"]) for w in ws])) / 1000.0)
        ack_s.append(float(np.mean([float(w["ack_wait_ms"]) for w in ws])) / 1000.0)
        idle_s.append(float(np.mean([float(w["worker_idle_time_ms"]) for w in ws])) / 1000.0)

    comp_arr, ack_arr, idle_arr = np.array(comp_s), np.array(ack_s), np.array(idle_s)
    totals = comp_arr + ack_arr + idle_arr

    axes[0].bar(x, comp_arr, width=0.58, color="#1B365D", edgecolor="#0F172A", linewidth=0.6, label="Compute + Overhead", zorder=2)
    axes[0].bar(x, ack_arr, width=0.58, bottom=comp_arr, color="#2563EB", edgecolor="#0F172A", linewidth=0.6, label="ACK Wait", zorder=2)
    axes[0].bar(x, idle_arr, width=0.58, bottom=comp_arr + ack_arr, color="#D97706", edgecolor="#0F172A", linewidth=0.6, label="Idle Wait (for task)", zorder=2)
    axes[0].set_ylim(0, max(totals) * 1.18)
    for i, tot in enumerate(totals):
        axes[0].text(x[i], tot + max(totals) * 0.02, f"{tot:.1f} s", ha="center", va="bottom", fontsize=8.0, fontweight="bold")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels([SCENARIO_LABELS[sc] for sc in SCENARIOS], fontsize=8.3)
    axes[0].set_ylabel("Mean Time per Surviving Worker (s)")
    axes[0].set_title("(a) Absolute Runtime Breakdown")
    axes[0].legend(loc="upper left")
    axes[0].grid(axis="y", zorder=0)

    c_pct = 100.0 * comp_arr / totals
    a_pct = 100.0 * ack_arr / totals
    i_pct = 100.0 * idle_arr / totals
    axes[1].bar(x, c_pct, width=0.58, color="#1B365D", edgecolor="#0F172A", linewidth=0.6, label="Compute + Overhead", zorder=2)
    axes[1].bar(x, a_pct, width=0.58, bottom=c_pct, color="#2563EB", edgecolor="#0F172A", linewidth=0.6, label="ACK Wait", zorder=2)
    axes[1].bar(x, i_pct, width=0.58, bottom=c_pct + a_pct, color="#D97706", edgecolor="#0F172A", linewidth=0.6, label="Idle Wait (for task)", zorder=2)
    for i in range(len(SCENARIOS)):
        if c_pct[i] >= 12:
            axes[1].text(x[i], c_pct[i] / 2, f"{c_pct[i]:.0f}%", ha="center", va="center", color="white", fontsize=8, fontweight="bold")
        if a_pct[i] >= 12:
            axes[1].text(x[i], c_pct[i] + a_pct[i] / 2, f"{a_pct[i]:.0f}%", ha="center", va="center", color="white", fontsize=8, fontweight="bold")
        if i_pct[i] >= 12:
            axes[1].text(x[i], c_pct[i] + a_pct[i] + i_pct[i] / 2, f"{i_pct[i]:.0f}%", ha="center", va="center", color="white", fontsize=8, fontweight="bold")
    axes[1].set_ylim(0, 105)
    axes[1].set_xticks(x)
    axes[1].set_xticklabels([SCENARIO_LABELS[sc] for sc in SCENARIOS], fontsize=8.3)
    axes[1].set_ylabel("Share of Worker Runtime (%)")
    axes[1].set_title("(b) Normalized Time Allocation")
    axes[1].legend(loc="lower center", bbox_to_anchor=(0.48, -0.34), ncol=3, fontsize=7.6)
    axes[1].grid(axis="y", zorder=0)

    fig.suptitle(
        "RJDAP Phase 2: Worker Compute vs. ACK Wait vs. Idle Time (mean of surviving workers)",
        fontsize=11.5,
        fontweight="bold",
        y=1.02,
    )
    fig.tight_layout()
    save_fig(fig, plots_dir, "fig3_worker_time_breakdown")

    # Fig 4: Task Distribution Across Workers 1–4
    fig, ax = plt.subplots(figsize=(8.6, 4.1))
    w_colors = ["#1B365D", "#2563EB", "#0F766E", "#D97706"]
    bw = 0.19
    for wi, wid in enumerate([1, 2, 3, 4]):
        meds, mins, maxs = [], [], []
        for sc in SCENARIOS:
            vals = [float(r["total_tasks"]) for r in workers if r["scenario"] == sc and int(r["worker_id"]) == wid]
            meds.append(float(np.median(vals)))
            mins.append(float(np.min(vals)))
            maxs.append(float(np.max(vals)))
        pos = x + (wi - 1.5) * bw
        ax.bar(pos, meds, width=bw, color=w_colors[wi], alpha=0.9, edgecolor="#0F172A", linewidth=0.6, label=f"Worker {wid}", zorder=2)
        ax.errorbar(
            pos,
            meds,
            yerr=[[a - b for a, b in zip(meds, mins)], [c - a for a, c in zip(meds, maxs)]],
            fmt="none",
            ecolor="#0F172A",
            capsize=2.5,
            elinewidth=1.0,
            zorder=4,
        )
        for i, (med, mx) in enumerate(zip(meds, maxs)):
            ax.text(pos[i], mx + 8, f"{int(med)}", ha="center", va="bottom", fontsize=7.0, color="#0F172A")

    ax.axhline(250, color="#64748B", linestyle=":", linewidth=1.1, label="Ideal 4-worker share (250)", zorder=1)
    ax.axhline(333.3, color="#B91C1C", linestyle="--", linewidth=0.9, alpha=0.75, label="3-worker share (~333)", zorder=1)
    ax.set_xticks(x)
    ax.set_xticklabels([SCENARIO_LABELS[sc] for sc in SCENARIOS], fontsize=8.8)
    ax.set_ylabel("Completed Tasks per Worker")
    ax.set_ylim(0, 415)
    ax.set_title("Task Distribution Across Compute Nodes (Median & Min–Max, n = 5 runs)")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.17), ncol=3)
    ax.grid(axis="y", zorder=0)
    fig.tight_layout()
    save_fig(fig, plots_dir, "fig4_task_distribution")

    # Fig 5: Progress Timeline (0 -> 1000 tasks)
    fig, ax = plt.subplots(figsize=(8.8, 4.1))
    for sc in SCENARIOS:
        color = SCENARIO_COLORS[sc]
        for run in range(1, 6):
            pts = sorted(
                [(float(p["elapsed_s"]), int(p["completed"])) for p in progress if p["scenario"] == sc and int(p["run"]) == run],
                key=lambda t: t[0],
            )
            if not pts:
                continue
            xs, ys = zip(*pts)
            if run == 1:
                ax.plot(xs, ys, color=color, linewidth=2.0, label=f"{SCENARIO_SHORT[sc]} (run 1 + 4 faint)", zorder=3)
            else:
                ax.plot(xs, ys, color=color, linewidth=0.9, alpha=0.28, zorder=2)

    ax.set_xlabel("Elapsed Time Since First Worker Joined (s)")
    ax.set_ylabel("Unique Tasks Completed")
    ax.set_xlim(left=0)
    ax.set_ylim(0, 1060)
    ax.axhline(1000, color="#64748B", linestyle=":", linewidth=0.9, zorder=1)
    ax.set_title("Task Queue Completion Timeline Across All 20 Runs (1,000 tasks)")
    ax.legend(loc="lower right")
    ax.grid(True, zorder=0)
    fig.tight_layout()
    save_fig(fig, plots_dir, "fig5_progress_timeline")

    # Fig 6: Wire-Level PCAP Packet Breakdown (mean of runs 1–2)
    fig, ax = plt.subplots(figsize=(8.8, 4.2))
    cats = [
        ("task_dispatch_pkts", "TASK_DISPATCH", "#1B365D"),
        ("task_result_attempt1_pkts", "TASK_RESULT (attempt 1)", "#2563EB"),
        ("task_result_retry_pkts", "TASK_RESULT (retry)", "#B91C1C"),
        ("ack_result_pkts", "ACK_RESULT", "#0F766E"),
        ("heartbeat_pkts", "HEARTBEAT", "#D97706"),
        ("worker_join_pkts", "WORKER_JOIN", "#64748B"),
    ]
    bottom = np.zeros(len(SCENARIOS))
    for key, label, color in cats:
        vals = np.array(
            [float(np.mean([p[key] for p in pcap_rows if p["scenario"] == sc])) for sc in SCENARIOS]
        )
        ax.bar(x, vals, width=0.56, bottom=bottom, color=color, edgecolor="#0F172A", linewidth=0.5, label=label, zorder=2)
        bottom += vals

    ax.set_ylim(0, max(bottom) * 1.18)
    for i, sc in enumerate(SCENARIOS):
        sc_pcaps = [p for p in pcap_rows if p["scenario"] == sc]
        hdr_pct = float(np.mean([p["header_overhead_pct"] for p in sc_pcaps]))
        ax.text(
            x[i],
            bottom[i] + max(bottom) * 0.02,
            f"{int(round(bottom[i]))} pkts\n({hdr_pct:.0f}% hdr)",
            ha="center",
            va="bottom",
            fontsize=7.9,
            fontweight="bold",
            color="#0F172A",
        )

    ax.set_xticks(x)
    ax.set_xticklabels([SCENARIO_LABELS[sc] for sc in SCENARIOS], fontsize=8.8)
    ax.set_ylabel("Packets Captured (mean of runs 1–2)")
    ax.set_title("Wire-Level RJDAP Packet Breakdown from libpcap Traces (UDP port 5005)")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.17), ncol=3)
    ax.grid(axis="y", zorder=0)
    fig.tight_layout()
    save_fig(fig, plots_dir, "fig6_pcap_wire_breakdown")


def write_pcap_excerpts(
    excerpts: dict[str, list[dict[str, Any]]], out_path: Path, results_dir_name: str
) -> None:
    lines = [
        "RJDAP Phase 2 Annotated PCAP Wire Excerpts (UDP Port 5005)",
        f"Decoded via protocol.unpack_message() from {results_dir_name} captures.",
        "=" * 88,
    ]
    for label, records in excerpts.items():
        lines.append(f"\n[{label}]")
        lines.append(
            f"{'t (ms)':>9}  {'Src->Dst':>11}  {'Type':<14} {'TID':>4} {'WID':>3} {'Att':>3} {'Len':>3}  {'CRC32':<10} Payload"
        )
        for rec in records:
            payload_disp = rec["payload"] if rec["payload_len"] else "-"
            lines.append(
                f"{rec['rel_ms']:9.3f}  {rec['sport']:>5}->{rec['dport']:<5}  "
                f"{rec['msg_type']:<14} {rec['task_id']:>4} {rec['worker_id']:>3} "
                f"{rec['attempt_num']:>3} {rec['payload_len']:>3}  {rec['crc32']:<10} {payload_disp}"
            )
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Analyze RJDAP Phase 2 experiments")
    parser.add_argument(
        "--results-dir",
        default="results_20261225_192238",
        help="Path to raw experiment results directory",
    )
    parser.add_argument(
        "--out-dir",
        default="rfc-analysis/analysis",
        help="Output directory for CSVs, plots, and excerpts",
    )
    args = parser.parse_args()

    results_dir = Path(args.results_dir)
    out_dir = Path(args.out_dir)
    data_dir = out_dir / "data"
    plots_dir = out_dir / "plots"

    runs_rows: list[dict[str, Any]] = []
    worker_rows: list[dict[str, Any]] = []
    progress_rows: list[dict[str, Any]] = []
    pcap_rows: list[dict[str, Any]] = []
    excerpts: dict[str, list[dict[str, Any]]] = {}

    for sc in SCENARIOS:
        for run in range(1, 6):
            run_dir = results_dir / sc / f"run_{run}"
            srv = parse_server_log(run_dir / "server.log")
            wlist = parse_workers_log(run_dir / "workers.log", srv["expected_tasks"])

            surviving = [w for w in wlist if w["status"] == "completed"]
            sum_worker_tasks = sum(int(w["total_tasks"]) for w in wlist)
            assert sum_worker_tasks == srv["expected_tasks"], (
                f"Task conservation failed in {sc} run {run}: {sum_worker_tasks} != {srv['expected_tasks']}"
            )
            total_retrans = sum(int(w["total_retransmissions"]) for w in surviving)
            total_gave_up = sum(int(w["gave_up_count"]) for w in surviving)
            total_dup_cache = sum(int(w["duplicates_resent_from_cache"]) for w in surviving)
            mean_idle_ms = float(np.mean([float(w["worker_idle_time_ms"]) for w in surviving]))
            total_idle_ms = float(np.sum([float(w["worker_idle_time_ms"]) for w in surviving]))
            mean_ack_ms = float(np.mean([float(w["ack_wait_ms"]) for w in surviving]))
            mean_compute_ms = float(np.mean([float(w["est_compute_ms"]) for w in surviving]))
            comp_s = float(srv["total_completion_time_s"])

            runs_rows.append(
                {
                    "scenario": sc,
                    "run": run,
                    "seed": run,
                    "total_completion_time_s": round(comp_s, 3),
                    "throughput_tasks_per_s": round(srv["unique_tasks_completed"] / comp_s, 2),
                    "unique_tasks_completed": srv["unique_tasks_completed"],
                    "reassigned_task_count": srv["reassigned_task_count"],
                    "duplicate_results_dropped": srv["duplicate_results_dropped"],
                    "duplicate_log_lines": srv["duplicate_log_lines"],
                    "total_worker_retransmissions": total_retrans,
                    "total_duplicates_resent_from_cache": total_dup_cache,
                    "total_gave_up": total_gave_up,
                    "surviving_workers": len(surviving),
                    "worker_idle_time_ms_mean": round(mean_idle_ms, 3),
                    "worker_idle_time_ms_total": round(total_idle_ms, 3),
                    "worker_ack_wait_ms_mean": round(mean_ack_ms, 3),
                    "worker_est_compute_ms_mean": round(mean_compute_ms, 3),
                }
            )

            for w in wlist:
                wrow = {"scenario": sc, "run": run}
                wrow.update(w)
                worker_rows.append(wrow)

            # Time-series progress (start + status samples + final completion)
            progress_rows.append(
                {"scenario": sc, "run": run, "elapsed_s": 0.0, "completed": 0, "pending": srv["expected_tasks"], "in_flight": 0}
            )
            for srow in srv["status_rows"]:
                progress_rows.append(
                    {
                        "scenario": sc,
                        "run": run,
                        "elapsed_s": round(srow["elapsed_s"], 3),
                        "completed": srow["completed"],
                        "pending": srow["pending"],
                        "in_flight": srow["in_flight"],
                    }
                )
            progress_rows.append(
                {
                    "scenario": sc,
                    "run": run,
                    "elapsed_s": round(comp_s, 3),
                    "completed": srv["unique_tasks_completed"],
                    "pending": 0,
                    "in_flight": 0,
                }
            )

            for pcap_path in sorted(run_dir.glob("*.pcap")):
                psummary, recs = parse_pcap(pcap_path)
                prow = {"scenario": sc, "run": run}
                prow.update(psummary)
                pcap_rows.append(prow)

                if sc == "baseline" and run == 1:
                    excerpts["Baseline Run 1 — First 16 Packets"] = recs[:16]
                elif sc == "severe_loss" and run == 1:
                    retry_idx = next((i for i, r in enumerate(recs) if r["attempt_num"] > 1), 0)
                    start = max(0, retry_idx - 4)
                    excerpts["Severe Loss Run 1 — First Retransmission Window"] = recs[start : start + 14]
                elif sc == "delayed_acks" and run == 1:
                    retry_idx = next((i for i, r in enumerate(recs) if r["attempt_num"] > 1), 0)
                    start = max(0, retry_idx - 4)
                    excerpts["Delayed ACKs Run 1 — Timeout & Retry Window"] = recs[start : start + 14]
                elif sc == "worker_crash" and run == 1:
                    # Show first reassigned task neighborhood from server.log
                    target_tid = (
                        srv["reassigned_task_ids"][0]
                        if srv["reassigned_task_ids"]
                        else 14
                    )
                    t_hits = [i for i, r in enumerate(recs) if r["task_id"] == target_tid]
                    if t_hits:
                        start = max(0, t_hits[0] - 2)
                        excerpts[f"Worker Crash Run 1 - Task {target_tid} Initial Dispatch"] = recs[start : start + 6]
                        if len(t_hits) > 1:
                            start2 = max(0, t_hits[-1] - 3)
                            excerpts[f"Worker Crash Run 1 - Task {target_tid} Recovery"] = recs[start2 : start2 + 8]

    # Scenario summary stats (min / median / max / mean / std)
    stat_metrics = [
        "total_completion_time_s",
        "throughput_tasks_per_s",
        "reassigned_task_count",
        "duplicate_results_dropped",
        "total_worker_retransmissions",
        "worker_idle_time_ms_mean",
        "worker_ack_wait_ms_mean",
        "worker_est_compute_ms_mean",
    ]
    scenario_stats_rows: list[dict[str, Any]] = []
    for sc in SCENARIOS:
        sc_runs = [r for r in runs_rows if r["scenario"] == sc]
        for metric in stat_metrics:
            st = compute_stats([float(r[metric]) for r in sc_runs])
            scenario_stats_rows.append(
                {
                    "scenario": sc,
                    "metric": metric,
                    "n": len(sc_runs),
                    "min": round(st["min"], 3),
                    "median": round(st["median"], 3),
                    "max": round(st["max"], 3),
                    "mean": round(st["mean"], 3),
                    "std": round(st["std"], 3),
                }
            )

    write_csv(data_dir / "runs_summary.csv", list(runs_rows[0].keys()), runs_rows)
    write_csv(data_dir / "worker_distribution.csv", list(worker_rows[0].keys()), worker_rows)
    write_csv(data_dir / "scenario_stats.csv", list(scenario_stats_rows[0].keys()), scenario_stats_rows)
    write_csv(data_dir / "progress_timeseries.csv", list(progress_rows[0].keys()), progress_rows)
    write_csv(data_dir / "pcap_summary.csv", list(pcap_rows[0].keys()), pcap_rows)
    write_pcap_excerpts(excerpts, data_dir / "pcap_excerpts.txt", results_dir.name)

    generate_plots(runs_rows, worker_rows, progress_rows, pcap_rows, plots_dir)

    print(f"Processed {len(runs_rows)} runs, {len(worker_rows)} worker rows, {len(pcap_rows)} pcaps.")
    print(f"CSVs written to: {data_dir}")
    print(f"Plots written to: {plots_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
