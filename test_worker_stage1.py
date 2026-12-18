"""Local UDP integration tests for the Stage 1 worker."""

import collections
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from protocol import MessageType, ProtocolError, pack_message, unpack_message


TASK_COUNT = 20
WORKER_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")


class WorkerUdpTests(unittest.TestCase):
    def run_worker(self, scenario, max_retries=5):
        server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        server.bind(("127.0.0.1", 0))
        server.settimeout(0.2)
        port = server.getsockname()[1]
        stop_event = threading.Event()
        state = {
            "completed": set(),
            "next_issued": set(),
            "result_attempts": collections.Counter(),
            "result_payloads": {},
            "errors": [],
            "dropped_first_ack": False,
            "wrong_ack_sent": False,
            "duplicate_dispatch_sent": False,
        }

        def send_dispatch(worker_address, task_id):
            task_payload = f"{task_id},{task_id + 1},0".encode("utf-8")
            packet = pack_message(
                MessageType.TASK_DISPATCH,
                task_id=task_id,
                worker_id=1,
                payload=task_payload,
            )
            server.sendto(packet, worker_address)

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
                        state["errors"].append(f"bad incoming packet: {error}")
                        continue

                    if header.msg_type == MessageType.WORKER_JOIN:
                        if scenario == "garbage":
                            server.sendto(b"not-a-rjdap-packet", address)
                        if scenario == "never_ack":
                            for task_id in range(1, TASK_COUNT + 1):
                                send_dispatch(address, task_id)
                        else:
                            send_dispatch(address, 1)
                        continue

                    if header.msg_type != MessageType.TASK_RESULT:
                        continue

                    state["result_attempts"][header.task_id] += 1
                    state["result_payloads"][header.task_id] = payload.decode("utf-8")
                    state["completed"].add(header.task_id)

                    if scenario == "never_ack":
                        continue
                    if (
                        scenario == "lost_ack"
                        and header.task_id == 1
                        and not state["dropped_first_ack"]
                    ):
                        state["dropped_first_ack"] = True
                        if not state["duplicate_dispatch_sent"]:
                            send_dispatch(address, 1)
                            state["duplicate_dispatch_sent"] = True
                        continue
                    if scenario == "wrong_ack" and not state["wrong_ack_sent"]:
                        wrong_ack = pack_message(
                            MessageType.ACK_RESULT,
                            task_id=header.task_id + 1000,
                            worker_id=1,
                        )
                        server.sendto(wrong_ack, address)
                        state["wrong_ack_sent"] = True
                    if scenario == "delay_150ms":
                        time.sleep(0.15)

                    ack = pack_message(
                        MessageType.ACK_RESULT,
                        task_id=header.task_id,
                        worker_id=1,
                        attempt_num=header.attempt_num,
                    )
                    server.sendto(ack, address)

                    if (
                        header.task_id not in state["next_issued"]
                        and header.task_id < TASK_COUNT
                    ):
                        state["next_issued"].add(header.task_id)
                        send_dispatch(address, header.task_id + 1)
            except Exception as error:
                state["errors"].append(repr(error))

        server_thread = threading.Thread(target=serve, daemon=True)
        server_thread.start()
        command = [
            sys.executable,
            "-u",
            WORKER_SCRIPT,
            "1",
            "127.0.0.1",
            str(port),
            "--idle-timeout",
            "0.3",
            "--max-retries",
            str(max_retries),
        ]
        try:
            with tempfile.TemporaryDirectory() as working_directory:
                process = subprocess.run(
                    command,
                    cwd=working_directory,
                    text=True,
                    capture_output=True,
                    timeout=20,
                    check=False,
                )
        finally:
            stop_event.set()
            server.close()
            server_thread.join(timeout=1)

        worker_output = process.stdout
        lines = worker_output.splitlines()
        return {
            "returncode": process.returncode,
            "output": worker_output,
            "stderr": process.stderr,
            "completed": state["completed"],
            "result_attempts": state["result_attempts"],
            "result_payloads": state["result_payloads"],
            "errors": state["errors"],
            "timeouts": sum("ACK timeout" in line for line in lines),
            "gave_up": sum("GAVE UP TASK_RESULT" in line for line in lines),
            "cache_resends": sum("resending cached result" in line for line in lines),
            "bad_packets": sum("BAD PACKET (ProtocolError)" in line for line in lines),
            "wrong_acks": sum("wrong-task ACK_RESULT" in line for line in lines),
            "computed": sum("COMPUTED TASK_RESULT" in line for line in lines),
        }

    def assert_all_tasks_completed_once(self, result):
        self.assertEqual(result["returncode"], 0, result["output"] + result["stderr"])
        self.assertFalse(result["errors"], result["errors"])
        self.assertEqual(len(result["completed"]), TASK_COUNT)
        self.assertEqual(result["computed"], TASK_COUNT, result["output"])
        for task_id in range(1, TASK_COUNT + 1):
            self.assertEqual(
                result["result_payloads"].get(task_id), f"FOUND,{task_id}"
            )

    def test_normal_twenty_task_run(self):
        result = self.run_worker("normal")
        self.assert_all_tasks_completed_once(result)
        self.assertEqual(result["timeouts"], 0)
        self.assertEqual(result["gave_up"], 0)

    def test_lost_ack_uses_cache_and_higher_attempt(self):
        result = self.run_worker("lost_ack")
        self.assert_all_tasks_completed_once(result)
        self.assertGreaterEqual(result["timeouts"], 1)
        self.assertGreaterEqual(result["cache_resends"], 1)
        self.assertGreaterEqual(result["result_attempts"][1], 3)
        task_one_rtt_samples = [
            line
            for line in result["output"].splitlines()
            if "task_id=1 " in line and "RTT sample=" in line
        ]
        self.assertEqual(task_one_rtt_samples, [])

    def test_never_ack_gives_up_and_keeps_processing_queued_tasks(self):
        result = self.run_worker("never_ack", max_retries=1)
        self.assertEqual(result["returncode"], 0, result["output"])
        self.assertEqual(len(result["completed"]), TASK_COUNT)
        self.assertEqual(result["computed"], TASK_COUNT, result["output"])
        self.assertEqual(result["gave_up"], TASK_COUNT)

    def test_garbage_packet_is_ignored(self):
        result = self.run_worker("garbage")
        self.assert_all_tasks_completed_once(result)
        self.assertGreaterEqual(result["bad_packets"], 1)

    def test_wrong_task_ack_is_ignored(self):
        result = self.run_worker("wrong_ack")
        self.assert_all_tasks_completed_once(result)
        self.assertGreaterEqual(result["wrong_acks"], 1)

    def test_150ms_ack_does_not_cause_retransmission(self):
        result = self.run_worker("delay_150ms")
        self.assert_all_tasks_completed_once(result)
        self.assertEqual(result["timeouts"], 0)
        self.assertEqual(result["gave_up"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
