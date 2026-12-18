"""RJDAP worker client with queued dispatches and reliable result delivery."""

import argparse
import csv
import datetime
import hashlib
import os
import queue
import random
import socket
import sys
import threading
import time
from collections import OrderedDict, deque

from protocol import MessageType, ProtocolError, pack_message, unpack_message


# Payload contract shared with the server implementation.
WORKER_JOIN_PAYLOAD = b""
HEARTBEAT_IDLE_PAYLOAD = b"IDLE"
HEARTBEAT_BUSY_PAYLOAD = b"BUSY"
TASK_DISPATCH_FORMAT = "<start>,<end>,<zeros>"
TASK_RESULT_FOUND_PREFIX = "FOUND,"
TASK_RESULT_NONE = "NONE"

DEFAULT_SERVER_IP = "127.0.0.1"
DEFAULT_SERVER_PORT = 5005
DEFAULT_HEARTBEAT_INTERVAL = 1.0
DEFAULT_MAX_RETRIES = 5
DEFAULT_IDLE_TIMEOUT = 15.0
INITIAL_RTO_SECONDS = 0.2
MIN_RTO_SECONDS = 0.1
MAX_RTO_SECONDS = 2.0
JOIN_RETRY_SECONDS = 0.5
RECEIVE_BUFFER_SIZE = 1024
RESULT_CACHE_SIZE = 256
LOG_LOCK = threading.Lock()


def log(
    worker_id,
    message,
    msg_type="EVENT",
    task_id="-",
    attempt_num="-",
    payload_len="-",
):
    """Print a timestamped message and append it to this worker's log file."""
    timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    line = (
        f"[{timestamp}] msg_type={msg_type} task_id={task_id} "
        f"attempt_num={attempt_num} payload_len={payload_len} {message}"
    )
    with LOG_LOCK:
        print(line, flush=True)
        os.makedirs("logs", exist_ok=True)
        with open(
            os.path.join("logs", f"worker_{worker_id}.log"), "a", encoding="utf-8"
        ) as log_file:
            log_file.write(line + "\n")


class RtoEstimator:
    """Jacobson/Karels retransmission-timeout estimator."""

    def __init__(self):
        self.srtt = None
        self.rttvar = None

    @property
    def timeout(self):
        if self.srtt is None:
            return INITIAL_RTO_SECONDS
        return min(MAX_RTO_SECONDS, max(MIN_RTO_SECONDS, self.srtt + 4 * self.rttvar))

    def add_sample(self, sample):
        if self.srtt is None:
            self.srtt = sample
            self.rttvar = sample / 2
            return

        old_srtt = self.srtt
        self.rttvar = 0.75 * self.rttvar + 0.25 * abs(old_srtt - sample)
        self.srtt = 0.875 * old_srtt + 0.125 * sample


def log_packet(worker_id, direction, header):
    """Log the common fields for a successfully decoded packet."""
    log(
        worker_id,
        direction + " " + header.msg_type.name,
        msg_type=header.msg_type.name,
        task_id=header.task_id,
        attempt_num=header.attempt_num,
        payload_len=header.payload_len,
    )


def parse_task(payload):
    """Return a result for a numeric range, or hash unrecognized Phase 1 work."""
    try:
        text = payload.decode("utf-8")
        pieces = text.split(",")
        if len(pieces) != 3:
            raise ValueError("expected three comma-separated integers")
        start, end, zero_count = (int(piece) for piece in pieces)
        if start < 0 or end < start or not 0 <= zero_count <= 64:
            raise ValueError("task range or zero count is out of bounds")
    except (UnicodeDecodeError, ValueError):
        return hashlib.sha256(payload).hexdigest()[:8]

    prefix = "0" * zero_count
    for number in range(start, end):
        digest = hashlib.sha256(str(number).encode("utf-8")).hexdigest()
        if digest.startswith(prefix):
            return TASK_RESULT_FOUND_PREFIX + str(number)
    return TASK_RESULT_NONE


def parse_arguments(arguments):
    """Read settings while keeping the Phase 1 positional form working."""
    parser = argparse.ArgumentParser(description="RJDAP UDP worker")
    parser.add_argument("worker_id", nargs="?", type=int, default=1)
    parser.add_argument("server_ip_pos", nargs="?")
    parser.add_argument("server_port_pos", nargs="?", type=int)
    parser.add_argument("--server-ip", default=None)
    parser.add_argument("--server-port", type=int, default=None)
    parser.add_argument("--hb-interval", type=float, default=DEFAULT_HEARTBEAT_INTERVAL)
    parser.add_argument("--max-retries", type=int, default=DEFAULT_MAX_RETRIES)
    parser.add_argument("--idle-timeout", type=float, default=DEFAULT_IDLE_TIMEOUT)
    parser.add_argument("--work-ms", type=float, default=0.0)
    parser.add_argument("--drop-prob", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--crash-after", type=int)
    settings = parser.parse_args(arguments)

    settings.server_ip = settings.server_ip or settings.server_ip_pos or DEFAULT_SERVER_IP
    settings.server_port = (
        settings.server_port
        if settings.server_port is not None
        else settings.server_port_pos
        if settings.server_port_pos is not None
        else DEFAULT_SERVER_PORT
    )
    if settings.worker_id < 0 or settings.worker_id > 65535:
        parser.error("worker_id must be between 0 and 65535")
    if not 1 <= settings.server_port <= 65535:
        parser.error("server port must be between 1 and 65535")
    if settings.hb_interval <= 0:
        parser.error("--hb-interval must be greater than zero")
    if not 1 <= settings.max_retries <= 255:
        parser.error("--max-retries must be between 1 and 255")
    if settings.idle_timeout <= 0:
        parser.error("--idle-timeout must be greater than zero")
    if settings.work_ms < 0:
        parser.error("--work-ms cannot be negative")
    if not 0.0 <= settings.drop_prob <= 1.0:
        parser.error("--drop-prob must be between 0 and 1")
    if settings.crash_after is not None and settings.crash_after < 1:
        parser.error("--crash-after must be at least 1")
    return settings


class Worker:
    """Owns the UDP socket, receiver, heartbeat, task queue, and task cache."""

    def __init__(self, settings):
        self.worker_id = settings.worker_id
        self.server = (settings.server_ip, settings.server_port)
        self.hb_interval = settings.hb_interval
        self.max_retries = settings.max_retries
        self.idle_timeout = settings.idle_timeout
        self.work_seconds = settings.work_ms / 1000.0
        self.drop_prob = settings.drop_prob
        self.crash_after = settings.crash_after
        self.seed = settings.seed
        self.drop_sequences = {}
        self.drop_lock = threading.Lock()

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.settimeout(0.2)
        self.send_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.first_packet_event = threading.Event()
        self.busy_event = threading.Event()
        self.packet_queue = queue.Queue()
        self.pending_dispatches = deque()
        self.result_cache = OrderedDict()
        self.rto = RtoEstimator()
        self.started_at = time.perf_counter()
        self.last_dispatch_time = time.perf_counter()
        self.last_task_finished_at = self.started_at
        self.task_metrics = OrderedDict()
        self.ack_wait_time = 0.0
        self.duplicates_resent_from_cache = 0
        self.summary_written = False
        os.makedirs("results", exist_ok=True)
        self.metrics_path = os.path.join(
            "results", f"worker_{self.worker_id}_metrics.csv"
        )
        self.summary_path = os.path.join(
            "results", f"worker_{self.worker_id}_summary.csv"
        )
        if os.path.exists(self.summary_path):
            os.remove(self.summary_path)
        self._write_metrics()
        self.receiver_thread = threading.Thread(
            target=self._receive_packets, name="worker-receiver", daemon=True
        )
        self.heartbeat_thread = threading.Thread(
            target=self._send_heartbeats, name="worker-heartbeat", daemon=True
        )

    def _should_drop(self, direction, msg_type, task_id, attempt_num):
        direction_seed = 0 if direction == "out" else 0x5EED
        sequence = 0
        if msg_type in (MessageType.WORKER_JOIN, MessageType.HEARTBEAT):
            key = (direction, msg_type, self.worker_id)
            with self.drop_lock:
                sequence = self.drop_sequences.get(key, 0)
                self.drop_sequences[key] = sequence + 1
        packet_seed = (
            self.seed * 1000003
            + direction_seed
            + int(msg_type) * 9176
            + task_id * 104729
            + attempt_num * 65537
            + (self.worker_id * 31337 if sequence else 0)
            + sequence * 65539
        )
        return random.Random(packet_seed).random() < self.drop_prob

    def _send_packet(self, msg_type, task_id=0, attempt_num=0, payload=b""):
        packet = pack_message(
            msg_type,
            task_id=task_id,
            worker_id=self.worker_id,
            attempt_num=attempt_num,
            payload=payload,
        )
        try:
            with self.send_lock:
                sent_at = time.perf_counter()
                drop_packet = self._should_drop(
                    "out", msg_type, task_id, attempt_num
                )
                if drop_packet:
                    log(
                        self.worker_id,
                        "DROP SEND (software loss)",
                        msg_type=msg_type.name,
                        task_id=task_id,
                        attempt_num=attempt_num,
                        payload_len=len(payload),
                    )
                    return sent_at
                self.sock.sendto(packet, self.server)
        except OSError as error:
            log(
                self.worker_id,
                f"SOCKET SEND ERROR to {self.server[0]}:{self.server[1]}: {error}",
                msg_type=msg_type.name,
                task_id=task_id,
                attempt_num=attempt_num,
                payload_len=len(payload),
            )
            return None

        log(
            self.worker_id,
            f"SEND {msg_type.name} server={self.server[0]}:{self.server[1]}",
            msg_type=msg_type.name,
            task_id=task_id,
            attempt_num=attempt_num,
            payload_len=len(payload),
        )
        return sent_at

    def _receive_packets(self):
        while not self.stop_event.is_set():
            try:
                data, address = self.sock.recvfrom(RECEIVE_BUFFER_SIZE)
                received_at = time.perf_counter()
            except socket.timeout:
                continue
            except OSError as error:
                if self.stop_event.is_set():
                    break
                log(
                    self.worker_id,
                    f"SOCKET RECEIVE ERROR from server: {error}",
                    msg_type="SOCKET",
                )
                self.stop_event.wait(0.05)
                continue

            if address != self.server:
                log(
                    self.worker_id,
                    f"IGNORE packet from unexpected address {address}",
                    msg_type="INVALID",
                    payload_len=len(data),
                )
                continue

            try:
                header, payload = unpack_message(data)
            except ProtocolError as error:
                log(
                    self.worker_id,
                    f"BAD PACKET (ProtocolError) from {address}: {error}",
                    msg_type="INVALID",
                    payload_len=len(data),
                )
                continue

            drop_packet = self._should_drop(
                "in", header.msg_type, header.task_id, header.attempt_num
            )
            if drop_packet:
                log(
                    self.worker_id,
                    "DROP RECV (software loss)",
                    msg_type=header.msg_type.name,
                    task_id=header.task_id,
                    attempt_num=header.attempt_num,
                    payload_len=header.payload_len,
                )
                continue

            log_packet(self.worker_id, "RECV", header)
            self.first_packet_event.set()
            self.packet_queue.put((header, payload, received_at))

    def _send_heartbeats(self):
        while not self.stop_event.wait(self.hb_interval):
            payload = (
                HEARTBEAT_BUSY_PAYLOAD
                if self.busy_event.is_set()
                else HEARTBEAT_IDLE_PAYLOAD
            )
            self._send_packet(MessageType.HEARTBEAT, payload=payload)

    def _send_join_until_server_responds(self):
        while not self.stop_event.is_set():
            self._send_packet(
                MessageType.WORKER_JOIN, payload=WORKER_JOIN_PAYLOAD
            )
            got_packet = self.first_packet_event.wait(JOIN_RETRY_SECONDS)
            if got_packet:
                return True
            if time.perf_counter() - self.last_dispatch_time >= self.idle_timeout:
                log(
                    self.worker_id,
                    f"Server idle timeout after {self.idle_timeout:g} seconds; exiting",
                    msg_type="WORKER_JOIN",
                )
                return False

    def _write_metrics(self):
        os.makedirs(os.path.dirname(self.metrics_path), exist_ok=True)
        fields = [
            "task_id",
            "attempts",
            "rto_ms_at_send",
            "rtt_ms",
            "compute_ms",
            "wait_for_task_ms",
            "gave_up",
        ]
        with open(self.metrics_path, "w", newline="", encoding="utf-8") as metrics_file:
            writer = csv.DictWriter(metrics_file, fieldnames=fields)
            writer.writeheader()
            for task_id, values in self.task_metrics.items():
                row = {"task_id": task_id}
                row.update(values)
                writer.writerow(row)

    def _write_summary(self, summary):
        os.makedirs(os.path.dirname(self.summary_path), exist_ok=True)
        with open(self.summary_path, "w", newline="", encoding="utf-8") as summary_file:
            fields = [
                "total_tasks",
                "total_retransmissions",
                "duplicates_resent_from_cache",
                "gave_up_count",
                "worker_idle_time_ms",
                "ack_wait_ms",
                "total_runtime_ms",
            ]
            writer = csv.DictWriter(summary_file, fieldnames=fields)
            writer.writeheader()
            writer.writerow(summary)

    def _make_summary(self):
        total_attempts = sum(
            values["attempts"] for values in self.task_metrics.values()
        )
        gave_up_count = sum(
            values["gave_up"] for values in self.task_metrics.values()
        )
        worker_idle_time_ms = sum(
            float(values["wait_for_task_ms"])
            for values in self.task_metrics.values()
        )
        runtime_ms = (time.perf_counter() - self.started_at) * 1000
        return {
            "total_tasks": len(self.task_metrics),
            "total_retransmissions": max(0, total_attempts - len(self.task_metrics)),
            "duplicates_resent_from_cache": self.duplicates_resent_from_cache,
            "gave_up_count": gave_up_count,
            "worker_idle_time_ms": f"{worker_idle_time_ms:.3f}",
            "ack_wait_ms": f"{self.ack_wait_time * 1000:.3f}",
            "total_runtime_ms": f"{runtime_ms:.3f}",
        }

    def _finish(self):
        if self.summary_written:
            return
        self.summary_written = True
        summary = self._make_summary()
        log(
            self.worker_id,
            "FINAL SUMMARY "
            + " ".join(f"{key}={value}" for key, value in summary.items()),
            msg_type="SUMMARY",
        )
        self._write_metrics()
        self._write_summary(summary)

    def _crash_if_requested(self):
        if self.crash_after is not None and len(self.task_metrics) >= self.crash_after:
            log(
                self.worker_id,
                f"Hard exit requested after {self.crash_after} completed tasks",
                msg_type="CRASH",
            )
            self._write_metrics()
            sys.stdout.flush()
            os._exit(1)

    def _remember_result(self, task_id, result):
        self.result_cache[task_id] = {"result": result, "last_attempt": 0}
        self.result_cache.move_to_end(task_id)
        while len(self.result_cache) > RESULT_CACHE_SIZE:
            self.result_cache.popitem(last=False)

    def _route_packet(self, packet):
        header, payload, received_at = packet
        if header.msg_type == MessageType.TASK_DISPATCH:
            self.last_dispatch_time = received_at
            if header.task_id == 0:
                log(
                    self.worker_id,
                    "Received shutdown TASK_DISPATCH sentinel",
                    msg_type=header.msg_type.name,
                    task_id=header.task_id,
                    attempt_num=header.attempt_num,
                    payload_len=header.payload_len,
                )
                self.stop_event.set()
            else:
                self.pending_dispatches.append((header, payload, received_at))
        elif header.msg_type == MessageType.ACK_RESULT:
            log(
                self.worker_id,
                "IGNORE unsolicited ACK_RESULT",
                msg_type=header.msg_type.name,
                task_id=header.task_id,
                attempt_num=header.attempt_num,
                payload_len=header.payload_len,
            )
        else:
            log(
                self.worker_id,
                f"IGNORE {header.msg_type.name} while waiting for a task",
                msg_type=header.msg_type.name,
                task_id=header.task_id,
                attempt_num=header.attempt_num,
                payload_len=header.payload_len,
            )

    def _wait_for_ack(self, task_id, attempt_num, send_time, timeout, can_sample):
        deadline = send_time + timeout
        while not self.stop_event.is_set():
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                return False, None, max(0.0, deadline - send_time)
            try:
                packet = self.packet_queue.get(timeout=remaining)
            except queue.Empty:
                return False, None, max(0.0, deadline - send_time)

            header, payload, received_at = packet
            if header.msg_type == MessageType.TASK_DISPATCH:
                self._route_packet(packet)
                if self.stop_event.is_set():
                    return False, None, max(
                        0.0, min(time.perf_counter(), deadline) - send_time
                    )
                continue
            if header.msg_type == MessageType.ACK_RESULT:
                if header.task_id != task_id:
                    log(
                        self.worker_id,
                        f"IGNORE wrong-task ACK_RESULT; waiting for task_id={task_id}",
                        msg_type=header.msg_type.name,
                        task_id=header.task_id,
                        attempt_num=header.attempt_num,
                        payload_len=header.payload_len,
                    )
                    continue
                sample = received_at - send_time if can_sample else None
                log(
                    self.worker_id,
                    "RECV ACK_RESULT confirmation",
                    msg_type=header.msg_type.name,
                    task_id=header.task_id,
                    attempt_num=header.attempt_num,
                    payload_len=header.payload_len,
                )
                return True, sample, max(0.0, received_at - send_time)

            log(
                self.worker_id,
                f"IGNORE {header.msg_type.name} while waiting for ACK_RESULT",
                msg_type=header.msg_type.name,
                task_id=header.task_id,
                attempt_num=header.attempt_num,
                payload_len=header.payload_len,
            )
        return False, None, max(0.0, min(time.perf_counter(), deadline) - send_time)

    def _deliver_result(self, task_id, cached_result):
        """Retry one result sequence, updating its cached attempt number."""
        result_payload = cached_result["result"].encode("utf-8")
        metrics = self.task_metrics[task_id]
        prior_attempt = cached_result["last_attempt"]
        allowed_attempts = min(self.max_retries, 255 - prior_attempt)
        if allowed_attempts <= 0:
            log(
                self.worker_id,
                "Cannot resend cached result: uint8 attempt_num limit reached",
                msg_type=MessageType.TASK_RESULT.name,
                task_id=task_id,
                attempt_num=prior_attempt,
                payload_len=len(result_payload),
            )
            return False

        timeout = self.rto.timeout
        if metrics["rto_ms_at_send"] == "":
            metrics["rto_ms_at_send"] = round(timeout * 1000, 1)
        retransmitted = False
        for sequence_attempt in range(allowed_attempts):
            attempt_num = prior_attempt + sequence_attempt + 1
            metrics["attempts"] += 1
            if metrics["attempts"] > 1:
                retransmitted = True
            sent_at = self._send_packet(
                MessageType.TASK_RESULT,
                task_id=task_id,
                attempt_num=attempt_num,
                payload=result_payload,
            )
            send_succeeded = sent_at is not None
            if sent_at is None:
                sent_at = time.perf_counter()
            cached_result["last_attempt"] = attempt_num

            acknowledged, rtt_sample, ack_wait = self._wait_for_ack(
                task_id,
                attempt_num,
                sent_at,
                timeout,
                can_sample=(
                    send_succeeded
                    and attempt_num == 1
                    and sequence_attempt == 0
                    and not retransmitted
                ),
            )
            self.ack_wait_time += ack_wait
            if acknowledged:
                if rtt_sample is not None and not retransmitted:
                    self.rto.add_sample(rtt_sample)
                    metrics["rtt_ms"] = f"{rtt_sample * 1000:.3f}"
                    log(
                        self.worker_id,
                        f"RTT sample={rtt_sample * 1000:.3f}ms "
                        f"new_rto={self.rto.timeout * 1000:.1f}ms",
                        msg_type=MessageType.ACK_RESULT.name,
                        task_id=task_id,
                        attempt_num=attempt_num,
                        payload_len=0,
                    )
                metrics["gave_up"] = 0
                self._write_metrics()
                return True

            if self.stop_event.is_set():
                return False
            if sequence_attempt + 1 < allowed_attempts:
                retransmitted = True
                log(
                    self.worker_id,
                    f"ACK timeout after {timeout * 1000:.1f}ms; retrying",
                    msg_type=MessageType.TASK_RESULT.name,
                    task_id=task_id,
                    attempt_num=attempt_num,
                    payload_len=len(result_payload),
                )
                timeout = min(MAX_RTO_SECONDS, timeout * 2)

        log(
            self.worker_id,
            f"GAVE UP TASK_RESULT after {allowed_attempts} attempts; "
            "result remains cached",
            msg_type=MessageType.TASK_RESULT.name,
            task_id=task_id,
            attempt_num=cached_result["last_attempt"],
            payload_len=len(result_payload),
        )
        metrics["gave_up"] = 1
        self._write_metrics()
        return False

    def _process_dispatch(self, header, payload, received_at):
        wait_for_task_ms = max(
            0.0, (received_at - self.last_task_finished_at) * 1000
        )

        cached_result = self.result_cache.get(header.task_id)
        if cached_result is not None:
            self.result_cache.move_to_end(header.task_id)
            self.duplicates_resent_from_cache += 1
            log(
                self.worker_id,
                "Duplicate TASK_DISPATCH; resending cached result",
                msg_type=header.msg_type.name,
                task_id=header.task_id,
                attempt_num=header.attempt_num,
                payload_len=header.payload_len,
            )
            self.busy_event.set()
            try:
                self._deliver_result(header.task_id, cached_result)
            finally:
                self.busy_event.clear()
                self.last_task_finished_at = time.perf_counter()
            return

        self.busy_event.set()
        try:
            compute_started = time.perf_counter()
            if self.work_seconds:
                time.sleep(self.work_seconds)
            result = parse_task(payload)
            compute_ms = (time.perf_counter() - compute_started) * 1000
            self.task_metrics[header.task_id] = {
                "attempts": 0,
                "rto_ms_at_send": "",
                "rtt_ms": "",
                "compute_ms": f"{compute_ms:.3f}",
                "wait_for_task_ms": f"{wait_for_task_ms:.3f}",
                "gave_up": 0,
            }
            self._remember_result(header.task_id, result)
            log(
                self.worker_id,
                f"COMPUTED TASK_RESULT payload={result}",
                msg_type=MessageType.TASK_RESULT.name,
                task_id=header.task_id,
                attempt_num=0,
                payload_len=len(result.encode("utf-8")),
            )
            self._deliver_result(header.task_id, self.result_cache[header.task_id])
            self.last_task_finished_at = time.perf_counter()
            self._crash_if_requested()
        finally:
            self.busy_event.clear()

    def run(self):
        self.receiver_thread.start()
        self.heartbeat_thread.start()
        try:
            if not self._send_join_until_server_responds():
                return 0

            while not self.stop_event.is_set():
                if self.pending_dispatches:
                    header, payload, received_at = self.pending_dispatches.popleft()
                    self._process_dispatch(header, payload, received_at)
                    continue

                if time.perf_counter() - self.last_dispatch_time >= self.idle_timeout:
                    try:
                        packet = self.packet_queue.get_nowait()
                    except queue.Empty:
                        log(
                            self.worker_id,
                            f"Idle timeout after {self.idle_timeout:g} seconds; exiting",
                            msg_type="TASK_DISPATCH",
                        )
                        break
                    self._route_packet(packet)
                    continue

                wait_time = min(
                    0.2,
                    max(0.0, self.idle_timeout - (time.perf_counter() - self.last_dispatch_time)),
                )
                try:
                    packet = self.packet_queue.get(timeout=wait_time)
                except queue.Empty:
                    continue
                self._route_packet(packet)

            return 0
        finally:
            self.stop_event.set()
            self.receiver_thread.join(timeout=1.0)
            self.heartbeat_thread.join(timeout=1.0)
            self.sock.close()
            self._finish()


def main():
    settings = parse_arguments(sys.argv[1:])
    worker = Worker(settings)
    try:
        return worker.run()
    except KeyboardInterrupt:
        log(settings.worker_id, "Ctrl+C received; shutting down cleanly")
        worker.stop_event.set()
        worker.sock.close()
        return 0
    except OSError as error:
        log(settings.worker_id, f"Socket error; shutting down cleanly: {error}")
        return 0


if __name__ == "__main__":
    sys.exit(main())
