#!/usr/bin/env bash

set -u

SERVER_SCRIPT="server.py"
WORKERS_SCRIPT="run_workers.py"
IFACE="lo"
PORT=5005
TASKS=1000
RUNS=5
TASK_TIMEOUT=5.0
RESULTS_DIR="results_$(date +%Y%m%d_%H%M%S)"

mkdir -p "$RESULTS_DIR"

SCENARIOS=("baseline" "worker_crash" "severe_loss" "delayed_acks")

cleanup_netem() {
    sudo tc qdisc del dev "$IFACE" root 2>/dev/null || true
}

apply_netem() {
    local scenario="$1"
    cleanup_netem
    case "$scenario" in
        baseline)
            ;;
        worker_crash)
            ;;
        severe_loss)
            sudo tc qdisc add dev "$IFACE" root netem loss 10%
            ;;
        delayed_acks)
            sudo tc qdisc add dev "$IFACE" root netem delay 150ms
            ;;
    esac
}

trap 'cleanup_netem; kill 0 2>/dev/null || true' EXIT INT TERM

for script in "$SERVER_SCRIPT" "$WORKERS_SCRIPT"; do
    if [[ ! -f "$script" ]]; then
        echo "[ERROR] $script not found in current directory."
        exit 1
    fi
done

echo "============================================================"
echo "Starting RJDAP Phase 2 Automated Experiments"
echo "Results directory: $RESULTS_DIR"
echo "Interface: $IFACE | Port: $PORT | Tasks: $TASKS | Runs/Scenario: $RUNS"
echo "============================================================"

for scenario in "${SCENARIOS[@]}"; do
    for run in $(seq 1 "$RUNS"); do
        RUN_DIR="$RESULTS_DIR/$scenario/run_$run"
        mkdir -p "$RUN_DIR"
        rm -f results/worker_*.csv 2>/dev/null || true

        echo ""
        echo "[*] Scenario: $scenario | Run: $run/$RUNS"

        apply_netem "$scenario"

        TCPDUMP_PID=""
        if [[ "$run" -le 2 ]] && command -v tcpdump >/dev/null 2>&1; then
            PCAP_FILE="$RUN_DIR/${scenario}_run${run}.pcap"
            sudo tcpdump -U -i "$IFACE" udp port "$PORT" -w "$PCAP_FILE" >/dev/null 2>&1 &
            TCPDUMP_PID=$!
            sleep 0.5
        fi

        python3 -u "$SERVER_SCRIPT" --tasks "$TASKS" --server-port "$PORT" --task-timeout "$TASK_TIMEOUT" --seed "$run" > "$RUN_DIR/server.log" 2> "$RUN_DIR/server.err" &
        SERVER_PID=$!
        sleep 1.0

        WORKER_ARGS=(--server-port "$PORT" --seed "$run")
        if [[ "$scenario" == "worker_crash" ]]; then
            WORKER_ARGS+=(--kill-worker 1 --kill-after 3)
        fi

        START_TS=$(date +%s)
        python3 -u "$WORKERS_SCRIPT" "${WORKER_ARGS[@]}" > "$RUN_DIR/workers.log" 2> "$RUN_DIR/workers.err"
        WORKERS_EXIT=$?
        END_TS=$(date +%s)
        ELAPSED=$((END_TS - START_TS))

        wait "$SERVER_PID" 2>/dev/null || true
        cp results/worker_*.csv "$RUN_DIR/" 2>/dev/null || true

        if [[ -n "$TCPDUMP_PID" ]]; then
            sleep 0.5
            sudo kill "$TCPDUMP_PID" 2>/dev/null || true
            wait "$TCPDUMP_PID" 2>/dev/null || true
        fi

        cleanup_netem

        echo "    [OK] Completed in ${ELAPSED}s (workers_exit=$WORKERS_EXIT) -> saved in $RUN_DIR"
    done
done

echo ""
echo "============================================================"
echo "All experiments finished. Outputs saved in: $RESULTS_DIR"
echo "============================================================"
