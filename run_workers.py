"""Launch four RJDAP workers and print their final summaries."""

import argparse
import os
import subprocess
import sys
import tempfile
import time


WORKER_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")
DEFAULT_SERVER_IP = "127.0.0.1"
DEFAULT_SERVER_PORT = 5005


def parse_arguments(arguments):
    parser = argparse.ArgumentParser(description="Run four RJDAP workers")
    parser.add_argument("--server-ip", default=DEFAULT_SERVER_IP)
    parser.add_argument("--server-port", type=int, default=DEFAULT_SERVER_PORT)
    parser.add_argument("--max-retries", type=int, default=5)
    parser.add_argument("--idle-timeout", type=float, default=15.0)
    parser.add_argument("--hb-interval", type=float, default=1.0)
    parser.add_argument("--work-ms", type=float, default=0.0)
    parser.add_argument("--drop-prob", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--kill-worker", type=int, choices=range(1, 5))
    parser.add_argument("--kill-after", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=300.0)
    settings = parser.parse_args(arguments)

    if not 1 <= settings.server_port <= 65535:
        parser.error("--server-port must be between 1 and 65535")
    if not 1 <= settings.max_retries <= 255:
        parser.error("--max-retries must be between 1 and 255")
    if settings.idle_timeout <= 0 or settings.hb_interval <= 0:
        parser.error("timeouts and heartbeat interval must be greater than zero")
    if settings.work_ms < 0:
        parser.error("--work-ms cannot be negative")
    if not 0 <= settings.drop_prob <= 1:
        parser.error("--drop-prob must be between 0 and 1")
    if settings.kill_after < 1:
        parser.error("--kill-after must be at least 1")
    if settings.timeout <= 0:
        parser.error("--timeout must be greater than zero")
    return settings


def main(arguments=None):
    settings = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    processes = {}
    output_files = {}
    error_files = {}
    exit_codes = {}

    try:
        with tempfile.TemporaryDirectory(prefix="rjdap-workers-") as output_dir:
            for worker_id in range(1, 5):
                output_path = os.path.join(output_dir, f"worker_{worker_id}.out")
                error_path = os.path.join(output_dir, f"worker_{worker_id}.err")
                output_files[worker_id] = open(output_path, "w", encoding="utf-8")
                error_files[worker_id] = open(error_path, "w", encoding="utf-8")
                command = [
                    sys.executable,
                    "-u",
                    WORKER_SCRIPT,
                    str(worker_id),
                    "--server-ip",
                    settings.server_ip,
                    "--server-port",
                    str(settings.server_port),
                    "--max-retries",
                    str(settings.max_retries),
                    "--idle-timeout",
                    str(settings.idle_timeout),
                    "--hb-interval",
                    str(settings.hb_interval),
                    "--work-ms",
                    str(settings.work_ms),
                    "--drop-prob",
                    str(settings.drop_prob),
                    "--seed",
                    str(settings.seed),
                ]
                if settings.kill_worker == worker_id:
                    command.extend(["--crash-after", str(settings.kill_after)])
                processes[worker_id] = subprocess.Popen(
                    command,
                    stdout=output_files[worker_id],
                    stderr=error_files[worker_id],
                )
                print(f"Started worker {worker_id} (pid={processes[worker_id].pid})")

            deadline = time.monotonic() + settings.timeout
            for worker_id, process in processes.items():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    exit_codes[worker_id] = process.wait(timeout=remaining)
                except subprocess.TimeoutExpired:
                    break

            for worker_id, process in processes.items():
                if process.poll() is None:
                    process.kill()
                    process.wait()
                    exit_codes[worker_id] = process.returncode
                    print(f"Worker {worker_id} exceeded --timeout and was stopped")
                else:
                    exit_codes[worker_id] = process.returncode

            for file_handle in output_files.values():
                file_handle.close()
            for file_handle in error_files.values():
                file_handle.close()

            failed = False
            for worker_id in range(1, 5):
                output_path = os.path.join(output_dir, f"worker_{worker_id}.out")
                error_path = os.path.join(output_dir, f"worker_{worker_id}.err")
                with open(output_path, encoding="utf-8") as output_file:
                    lines = output_file.read().splitlines()
                with open(error_path, encoding="utf-8") as error_file:
                    errors = error_file.read().strip()

                summary_lines = [line for line in lines if "FINAL SUMMARY" in line]
                expected_crash = (
                    settings.kill_worker == worker_id
                    and exit_codes[worker_id] != 0
                    and any("Hard exit requested" in line for line in lines)
                )
                if summary_lines:
                    print(f"Worker {worker_id}: {summary_lines[-1]}")
                elif expected_crash:
                    print(
                        f"Worker {worker_id}: stopped by --kill-after "
                        f"{settings.kill_after} tasks"
                    )
                else:
                    print(
                        f"Worker {worker_id}: no final summary "
                        f"(exit_code={exit_codes[worker_id]})"
                    )

                if errors:
                    print(f"Worker {worker_id} stderr:\n{errors}")
                if exit_codes[worker_id] != 0 and not expected_crash:
                    failed = True

            return 1 if failed else 0
    finally:
        for file_handle in list(output_files.values()) + list(error_files.values()):
            if not file_handle.closed:
                file_handle.close()


if __name__ == "__main__":
    sys.exit(main())
