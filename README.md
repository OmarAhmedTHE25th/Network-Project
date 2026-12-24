# CSE361 — Computer Networks Major Task (Fall 2026)
### Project 2: RJDAP (Reliable Job Dispatch & Aggregation Protocol) — Phase 1 & 2



Team Members:
- Omar Ahmed Abdel Hameed (24P0201)
- Ahmed Mohamed Abd-Elmageed (2400136)
- Osama Ibrahim Ali (23P0323)
- Zyad Senousy (23P0139)
- Mohamed Amr Nady (24P0477)

Demo Video Link (5-Minute Walkthrough):
https://drive.google.com/file/d/1vj3QFIOKCD_ijq8Of1PhjH5vRLTmkXws/view?usp=sharing

--------------------------------------------------------------------------------
1. Prerequisites & Environment
--------------------------------------------------------------------------------
- Python 3.8+ (tested on Windows 10/11 and Linux/WSL2)
- Standard library only (socket, struct, zlib, subprocess, datetime) — no external
  packages or third-party networking libraries required.

--------------------------------------------------------------------------------
2. Repository Structure
--------------------------------------------------------------------------------
- protocol.py      : Binary wire framing (18-byte header), IEEE 802.3 CRC32 checksum, 
                     and message type definitions (JOIN, HEARTBEAT, DISPATCH, RESULT, ACK).
- task_manager.py  : Server-side task state machine (PENDING -> IN_FLIGHT -> COMPLETED)
                     with timeout tracking and duplicate suppression.
- mock_server.py   : Phase 2 UDP server supporting multiple concurrent workers,
                     dynamic task generation, and fault injection.
- worker.py        : UDP worker client with WORKER_JOIN handshake, adaptive RTO 
                     estimation, heartbeat signaling, and metrics collection.
- run_workers.py   : Orchestration script to launch multiple worker instances locally.
- run_experiments.sh: Bash script to automate Phase 2 scenarios using Linux netem 
                     (loss, delay) and process-level fault injection (crashes).
- run_baseline.py  : Automated Phase 1 legacy baseline test script.
- README.md        : Project documentation and execution guide.

--------------------------------------------------------------------------------
3. How to Run Locally
--------------------------------------------------------------------------------
Option A — Automated Baseline Test (Recommended for Verification):
Run the automated baseline script from the project root directory:

    python run_baseline.py

What this does:
1. Launches mock_server.py on 127.0.0.1:5005.
2. Launches worker.py (worker_id=1) and initiates the WORKER_JOIN -> TASK_DISPATCH
   -> TASK_RESULT -> ACK_RESULT exchange over UDP.
3. Saves timestamped execution logs into the `logs/` directory:
   - logs/baseline_run_<YYYYMMDD_HHMMSS>.log
   - logs/worker_1.log
4. Verifies exit codes and required protocol events, printing:
   "FINAL RESULT: BASELINE TEST PASSED SUCCESSFULLY!"

Option B — Manual Two-Terminal Execution & Fault Simulation:
Terminal 1 (Start the Server):
    python mock_server.py

Optional fault-injection flags for testing reliability in Terminal 1:
    python mock_server.py --drop-first-ack    # Drops 1st ACK to verify worker retry
    python mock_server.py --wrong-ack-first   # Sends mismatched task_id ACK first
    python mock_server.py --never-ack         # Tests worker max retry limit (5)
    python mock_server.py --send-garbage      # Sends malformed bytes to test CRC/header check

Terminal 2 (Start the Worker):
    python worker.py [worker_id] [server_ip] [server_port]
    # Default: python worker.py 1 127.0.0.1 5005

Option C — Multi-Worker Execution (Phase 2):
To simulate a cluster of workers:

    python run_workers.py --server-ip 127.0.0.1 --server-port 5005

--------------------------------------------------------------------------------
4. Phase 2 Features & Experiments
--------------------------------------------------------------------------------
Phase 2 introduces advanced reliability and performance features:

- Adaptive RTO: Workers implement Karn's Algorithm and Jacobson’s RTT estimation
  to dynamically adjust retransmission timeouts based on network conditions.
- Heartbeats: Active workers send periodic HEARTBEAT packets to maintain their 
  session on the server, allowing the server to detect and reclaim tasks from 
  silent/crashed workers.
- Multi-Worker Support: The system is tested with 4+ concurrent workers, 
  ensuring proper task distribution and result aggregation.
- Automated Experiments: `run_experiments.sh` (requires Linux/WSL2 with `tc`) 
  automates the following scenarios:
    1. Baseline: Optimal conditions, no loss/delay.
    2. Worker Crash: Forces a worker to exit mid-task to verify task reclamation.
    3. Severe Loss: 10% packet loss via netem.
    4. Delayed ACKs: 150ms network delay to test adaptive RTO.

To run the full experiment suite:
    ./run_experiments.sh

Results are saved in timestamped directories (e.g., `results_20261224_.../`) 
including PCAPs, server/worker logs, and metrics.
