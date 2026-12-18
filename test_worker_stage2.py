"""Stage 2 seeded-loss and metrics integration tests."""

import csv
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from decimal import Decimal

from protocol import MessageType, ProtocolError, pack_message, unpack_message


TASK_COUNT = 20
WORKER_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")
SUMMARY_FIELDS = [
    "total_tasks",
    "total_retransmissions",
    "duplicates_resent_from_cache",
    "gave_up_count",
    "worker_idle_time_ms",
    "ack_wait_ms",
    "total_runtime_ms",
]
METRIC_FIELDS = [
    "task_id",
    "attempts",
    "rto_ms_at_send",
    "rtt_ms",
    "compute_ms",
    "wait_for_task_ms",
    "gave_up",
]


class WorkerStage2Tests(unittest.TestCase):
    def run_seeded_worker(
        self,
        drop_prob="0.10",
        crash_after=None,
        ack_delay_ms=0,
        initial_dispatch_delay_ms=0,
    ):
        server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        server.bind(("127.0.0.1", 0))
        server.settimeout(0.1)
        port = server.getsockname()[1]
        stop_event = threading.Event()
        state = {
            "completed": set(),
            "active_task": None,
            "dispatch_attempts": {},
            "initial_dispatch_delayed": False,
            "errors": [],
        }

        def send_dispatch(address, task_id):
            payload = f"{task_id},{task_id + 1},0".encode("utf-8")
            attempt_num = state["dispatch_attempts"].get(task_id, 0)
            state["dispatch_attempts"][task_id] = attempt_num + 1
            packet = pack_message(
                MessageType.TASK_DISPATCH,
                task_id=task_id,
                worker_id=1,
                attempt_num=attempt_num,
                payload=payload,
            )
            server.sendto(packet, address)

        def serve():
            try:
                while not stop_event.is_set():
                    try:
                        data, address = server.recvfrom(1024)
                    except socket.timeout:
                        continue
                    except OSError:
                        return

                    try:
                        header, payload = unpack_message(data)
                    except ProtocolError as error:
                        state["errors"].append(str(error))
                        continue

                    if header.msg_type == MessageType.WORKER_JOIN:
                        if (
                            initial_dispatch_delay_ms
                            and not state["initial_dispatch_delayed"]
                        ):
                            state["initial_dispatch_delayed"] = True
                            time.sleep(initial_dispatch_delay_ms / 1000.0)
                        if state["active_task"] is None:
                            state["active_task"] = 1
                        if state["active_task"] not in state["completed"]:
                            send_dispatch(address, state["active_task"])
                    elif header.msg_type == MessageType.HEARTBEAT:
                        if (
                            payload == b"IDLE"
                            and state["active_task"] is not None
                            and state["active_task"] not in state["completed"]
                        ):
                            send_dispatch(address, state["active_task"])
                    elif header.msg_type == MessageType.TASK_RESULT:
                        first_result = header.task_id not in state["completed"]
                        state["completed"].add(header.task_id)
                        ack = pack_message(
                            MessageType.ACK_RESULT,
                            task_id=header.task_id,
                            worker_id=1,
                            attempt_num=header.attempt_num,
                        )
                        if ack_delay_ms:
                            time.sleep(ack_delay_ms / 1000.0)
                        server.sendto(ack, address)
                        if first_result and header.task_id < TASK_COUNT:
                            state["active_task"] = header.task_id + 1
                            send_dispatch(address, state["active_task"])
            except Exception as error:
                state["errors"].append(repr(error))

        server_thread = threading.Thread(target=serve, daemon=True)
        server_thread.start()
        command = [
            sys.executable,
            "-u",
            WORKER_SCRIPT,
            "1",
            "--server-ip",
            "127.0.0.1",
            "--server-port",
            str(port),
            "--hb-interval",
            "0.05",
            "--max-retries",
            "5",
            "--idle-timeout",
            "2",
            "--drop-prob",
            drop_prob,
            "--seed",
            "1",
        ]
        if crash_after is not None:
            command.extend(["--crash-after", str(crash_after)])
        try:
            with tempfile.TemporaryDirectory() as working_directory:
                process = subprocess.run(
                    command,
                    cwd=working_directory,
                    capture_output=True,
                    text=True,
                    timeout=45,
                    check=False,
                )
                metrics_path = os.path.join(
                    working_directory, "results", "worker_1_metrics.csv"
                )
                with open(metrics_path, newline="", encoding="utf-8") as metrics_file:
                    rows = list(csv.reader(metrics_file))
                summary_path = os.path.join(
                    working_directory, "results", "worker_1_summary.csv"
                )
                try:
                    with open(
                        summary_path, newline="", encoding="utf-8"
                    ) as summary_file:
                        summary_rows = list(csv.reader(summary_file))
                except FileNotFoundError:
                    summary_rows = []
        finally:
            stop_event.set()
            server.close()
            server_thread.join(timeout=1)

        if not summary_rows:
            summary = {}
        else:
            summary_header = summary_rows[0]
            summary_values = summary_rows[1]
            summary = dict(zip(summary_header, summary_values))
        output_summary = next(
            (
                line
                for line in process.stdout.splitlines()
                if "FINAL SUMMARY" in line
            ),
            "",
        )
        return {
            "returncode": process.returncode,
            "output": process.stdout,
            "stderr": process.stderr,
            "completed": state["completed"],
            "errors": state["errors"],
            "summary": summary,
            "output_summary": output_summary,
            "metrics_rows": rows,
            "summary_rows": summary_rows,
        }

    def test_seeded_loss_is_repeatable_and_metrics_are_written(self):
        first = self.run_seeded_worker()
        second = self.run_seeded_worker()

        for run in (first, second):
            self.assertEqual(run["returncode"], 0, run["output"])
            self.assertFalse(run["errors"], run["errors"])
            self.assertEqual(len(run["completed"]), TASK_COUNT)
            self.assertEqual(
                int(run["summary"]["total_tasks"]), TASK_COUNT, run["output"] + run["stderr"]
            )
            self.assertGreater(int(run["summary"]["total_retransmissions"]), 0)
            self.assertEqual(run["summary"]["gave_up_count"], "0")
            self.assertGreater(float(run["summary"]["ack_wait_ms"]), 0)
            self.assertEqual(run["metrics_rows"][0], METRIC_FIELDS)
            self.assertEqual(run["summary_rows"][0], SUMMARY_FIELDS)
            self.assertEqual(len(run["summary_rows"]), 2)
            self.assertIn("DROP SEND (software loss)", run["output"])
            self.assertIn("DROP RECV (software loss)", run["output"])
            metric_rows = run["metrics_rows"][1:]
            self.assertEqual(len(metric_rows), TASK_COUNT)
            self.assertEqual(
                sum(int(row[1]) - 1 for row in metric_rows),
                int(run["summary"]["total_retransmissions"]),
            )
            for row in metric_rows:
                self.assertRegex(row[4], r"^\d+\.\d{3}$")
                self.assertRegex(row[5], r"^\d+\.\d{3}$")
                if row[3]:
                    self.assertRegex(row[3], r"^\d+\.\d{3}$")
                    task_id = row[0]
                    sample_line = next(
                        index
                        for index, line in enumerate(run["output"].splitlines())
                        if f"task_id={task_id} " in line and "RTT sample=" in line
                    )
                    prior_timeouts = [
                        index
                        for index, line in enumerate(run["output"].splitlines())
                        if f"task_id={task_id} " in line
                        and "ACK timeout" in line
                        and index < sample_line
                    ]
                    self.assertFalse(
                        prior_timeouts,
                        f"task {task_id} had a timeout before its RTT sample",
                    )

        self.assertEqual(
            first["summary"]["total_retransmissions"],
            second["summary"]["total_retransmissions"],
        )
        print("Seeded-loss run 1:", first["output_summary"])
        print("CSV summary 1:", first["summary"])
        print("Seeded-loss run 2:", second["output_summary"])
        print("CSV summary 2:", second["summary"])

    def test_crash_after_writes_task_metrics_before_hard_exit(self):
        run = self.run_seeded_worker(drop_prob="0", crash_after=2)
        task_rows = [
            row
            for row in run["metrics_rows"][1:]
            if row and row[0].isdigit()
        ]
        self.assertEqual(run["returncode"], 1, run["output"])
        self.assertEqual(len(task_rows), 2)
        self.assertIn("Hard exit requested after 2 completed tasks", run["output"])
        self.assertEqual(run["summary"], {})
        self.assertEqual(len(run["metrics_rows"][0]), len(METRIC_FIELDS))

    def test_idle_time_excludes_ack_wait_and_final_idle_timeout(self):
        run = self.run_seeded_worker(
            drop_prob="0",
            ack_delay_ms=150,
            initial_dispatch_delay_ms=100,
        )
        self.assertEqual(run["returncode"], 0, run["output"] + run["stderr"])
        self.assertEqual(
            int(run["summary"]["total_tasks"]),
            TASK_COUNT,
            run["output"] + run["stderr"],
        )
        self.assertGreater(float(run["summary"]["ack_wait_ms"]), 2500)
        self.assertLess(float(run["summary"]["worker_idle_time_ms"]), 500)
        wait_for_task_total = sum(
            Decimal(row[5]) for row in run["metrics_rows"][1:]
        )
        self.assertGreaterEqual(
            Decimal(run["metrics_rows"][1][5]), Decimal("80.000")
        )
        self.assertEqual(
            Decimal(run["summary"]["worker_idle_time_ms"]),
            wait_for_task_total,
        )
        for row in run["metrics_rows"][1:]:
            self.assertRegex(row[5], r"^\d+\.\d{3}$")


if __name__ == "__main__":
    unittest.main(verbosity=2)
