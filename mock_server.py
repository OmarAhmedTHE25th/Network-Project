"""Multi-worker RJDAP UDP mock server and fault-injection test fixture."""

import argparse
import collections
import datetime
import random
import socket
import sys
import time
from collections import deque

from protocol import MessageType, ProtocolError, pack_message, unpack_message


SERVER_IP = "127.0.0.1"
SERVER_PORT = 5005
DEFAULT_TASKS = 1000
DEFAULT_TASK_TIMEOUT = 5.0
LEGACY_ACK_OPTIONS = (
    "--drop-first-ack",
    "--never-ack",
    "--wrong-ack-first",
)


def log(message):
    """Print one timestamped server message."""
    timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    print(f"[{timestamp}] {message}", flush=True)


def parse_arguments(arguments):
    """Read current multi-task flags alongside the original Phase 1 options."""
    parser = argparse.ArgumentParser(description="RJDAP mock UDP server")
    parser.add_argument("--tasks", type=int, default=DEFAULT_TASKS)
    parser.add_argument("--drop-ack-prob", type=float, default=0.0)
    parser.add_argument("--ack-delay-ms", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--task-timeout", type=float, default=DEFAULT_TASK_TIMEOUT)
    parser.add_argument("--server-ip", default=SERVER_IP)
    parser.add_argument("--server-port", type=int, default=SERVER_PORT)
    parser.add_argument("--drop-first-ack", action="store_true")
    parser.add_argument("--never-ack", action="store_true")
    parser.add_argument("--wrong-ack-first", action="store_true")
    parser.add_argument("--send-garbage", action="store_true")
    settings = parser.parse_args(arguments)

    if settings.tasks < 1:
        parser.error("--tasks must be at least 1")
    if not 0.0 <= settings.drop_ack_prob <= 1.0:
        parser.error("--drop-ack-prob must be between 0 and 1")
    if settings.ack_delay_ms < 0:
        parser.error("--ack-delay-ms cannot be negative")
    if settings.task_timeout <= 0:
        parser.error("--task-timeout must be greater than zero")
    if not 1 <= settings.server_port <= 65535:
        parser.error("--server-port must be between 1 and 65535")
    if sum(
        bool(getattr(settings, option[2:].replace("-", "_")))
        for option in LEGACY_ACK_OPTIONS
    ) > 1:
        parser.error("Only one legacy ACK fault option may be selected")
    return settings


def send_packet(
    server_socket,
    address,
    msg_type,
    task_id=0,
    worker_id=0,
    attempt_num=0,
    payload=b"",
):
    packet = pack_message(
        msg_type,
        task_id=task_id,
        worker_id=worker_id,
        attempt_num=attempt_num,
        payload=payload,
    )
    server_socket.sendto(packet, address)


def main(arguments=None):
    settings = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server_socket.settimeout(0.1)
    tasks = {}
    pending_tasks = deque()
    for task_id in range(1, settings.tasks + 1):
        tasks[task_id] = {
            "payload": f"{task_id},{task_id + 1},0".encode("utf-8"),
            "status": "PENDING",
            "worker_id": None,
            "assigned_at": None,
            "result": None,
            "result_attempts": 0,
            "dispatch_attempts": 0,
        }
        pending_tasks.append(task_id)

    workers = {}
    active_task_by_worker = {}
    completed_task_ids = set()
    result_counts = collections.Counter()
    first_ack_handled = False
    garbage_sent = False
    shutdown_sent = False
    shutdown_at = None
    last_result_at = None
    last_status_log = time.monotonic()

    def send_dispatch(worker_id, task_id, reset_timeout=True):
        address = workers[worker_id]
        task = tasks[task_id]
        send_packet(
            server_socket,
            address,
            MessageType.TASK_DISPATCH,
            task_id=task_id,
            worker_id=worker_id,
            attempt_num=task["dispatch_attempts"],
            payload=task["payload"],
        )
        task["dispatch_attempts"] += 1
        task["status"] = "IN_FLIGHT"
        task["worker_id"] = worker_id
        if reset_timeout or task["assigned_at"] is None:
            task["assigned_at"] = time.monotonic()
        active_task_by_worker[worker_id] = task_id
        if task_id <= 3 or task_id % 100 == 0:
            log(
                f"SEND TASK_DISPATCH task_id={task_id} worker_id={worker_id} "
                f"payload_len={len(task['payload'])}"
            )

    def dispatch_to_worker(worker_id, resend_active=False):
        active_task_id = active_task_by_worker.get(worker_id)
        if active_task_id is not None:
            active_task = tasks[active_task_id]
            if (
                active_task["status"] == "IN_FLIGHT"
                and active_task["worker_id"] == worker_id
            ):
                if resend_active:
                    send_dispatch(
                        worker_id, active_task_id, reset_timeout=False
                    )
                return
            del active_task_by_worker[worker_id]

        while pending_tasks:
            task_id = pending_tasks.popleft()
            if tasks[task_id]["status"] == "PENDING":
                send_dispatch(worker_id, task_id)
                return

    def requeue_expired_tasks():
        now = time.monotonic()
        for task_id, task in tasks.items():
            if (
                task["status"] == "IN_FLIGHT"
                and now - task["assigned_at"] >= settings.task_timeout
            ):
                previous_worker = task["worker_id"]
                if active_task_by_worker.get(previous_worker) == task_id:
                    del active_task_by_worker[previous_worker]
                task["status"] = "PENDING"
                task["worker_id"] = None
                task["assigned_at"] = None
                pending_tasks.append(task_id)
                log(
                    f"REASSIGN task_id={task_id} previous_worker={previous_worker} "
                    f"timeout={settings.task_timeout:g}s"
                )

    def send_shutdown_sentinels():
        nonlocal shutdown_sent
        if shutdown_sent:
            return
        for worker_id, address in workers.items():
            send_packet(
                server_socket,
                address,
                MessageType.TASK_DISPATCH,
                task_id=0,
                worker_id=worker_id,
            )
        shutdown_sent = True
        log(
            f"ALL TASKS COMPLETED unique={len(completed_task_ids)}/{settings.tasks} "
            f"duplicate_results={sum(result_counts.values()) - len(completed_task_ids)}"
        )

    try:
        server_socket.bind((settings.server_ip, settings.server_port))
        log(
            f"Listening on {settings.server_ip}:{settings.server_port} "
            f"tasks={settings.tasks}"
        )

        while not shutdown_sent:
            requeue_expired_tasks()
            now = time.monotonic()
            all_tasks_completed = len(completed_task_ids) == settings.tasks
            if now - last_status_log >= 2.0:
                pending_count = sum(
                    task["status"] == "PENDING" for task in tasks.values()
                )
                inflight_count = sum(
                    task["status"] == "IN_FLIGHT" for task in tasks.values()
                )
                log(
                    f"STATUS completed={len(completed_task_ids)}/{settings.tasks} "
                    f"pending={pending_count} in_flight={inflight_count} "
                    f"workers={len(workers)}"
                )
                last_status_log = now

            if all_tasks_completed:
                if settings.never_ack:
                    if last_result_at is not None and now - last_result_at >= 2.2:
                        send_shutdown_sentinels()
                        break
                elif shutdown_at is not None and now >= shutdown_at:
                    send_shutdown_sentinels()
                    break

            try:
                data, address = server_socket.recvfrom(1024)
            except socket.timeout:
                continue
            except ConnectionResetError as error:
                log(f"SOCKET RECEIVE RESET (ignored): {error}")
                continue

            try:
                header, payload = unpack_message(data)
            except ProtocolError as error:
                log(f"BAD PACKET from {address}: {error} (packet_len={len(data)})")
                continue

            if header.msg_type == MessageType.WORKER_JOIN:
                worker_id = header.worker_id
                workers[worker_id] = address
                log(
                    f"WORKER CONNECTED worker_id={worker_id} "
                    f"IP={address[0]} PORT={address[1]}"
                )
                if settings.send_garbage and not garbage_sent:
                    server_socket.sendto(b"not-a-rjdap-packet", address)
                    garbage_sent = True
                    log(f"SEND GARBAGE worker_id={worker_id} payload_len=18")
                if all_tasks_completed and not settings.never_ack:
                    send_packet(
                        server_socket,
                        address,
                        MessageType.TASK_DISPATCH,
                        task_id=0,
                        worker_id=worker_id,
                    )
                else:
                    dispatch_to_worker(worker_id, resend_active=True)
                continue

            worker_id = header.worker_id
            if workers.get(worker_id) != address:
                log(
                    f"IGNORE {header.msg_type.name} from unregistered worker_id="
                    f"{worker_id} address={address}"
                )
                continue

            if header.msg_type == MessageType.HEARTBEAT:
                if payload == b"IDLE":
                    if all_tasks_completed and not settings.never_ack:
                        send_packet(
                            server_socket,
                            address,
                            MessageType.TASK_DISPATCH,
                            task_id=0,
                            worker_id=worker_id,
                        )
                    else:
                        dispatch_to_worker(worker_id, resend_active=True)
                continue

            if header.msg_type != MessageType.TASK_RESULT:
                continue

            task = tasks.get(header.task_id)
            if task is None:
                log(f"IGNORE TASK_RESULT unknown_task_id={header.task_id}")
                continue

            result_counts[header.task_id] += 1
            task["result_attempts"] += 1
            last_result_at = time.monotonic()
            if header.task_id not in completed_task_ids:
                completed_task_ids.add(header.task_id)
                task["status"] = "COMPLETED"
                task["result"] = payload
                if active_task_by_worker.get(worker_id) == header.task_id:
                    del active_task_by_worker[worker_id]
                if header.task_id <= 3 or header.task_id % 100 == 0:
                    log(
                        f"RESULT task_id={header.task_id} worker_id={worker_id} "
                        f"attempt_num={header.attempt_num} "
                        f"payload={payload.decode('utf-8', errors='replace')}"
                    )
            else:
                log(
                    f"DUPLICATE TASK_RESULT task_id={header.task_id} "
                    f"attempt_num={header.attempt_num}; re-ACK"
                )

            if settings.never_ack:
                dispatch_to_worker(worker_id)
                continue

            if settings.drop_first_ack and not first_ack_handled:
                first_ack_handled = True
                log(f"DROP first ACK_RESULT task_id={header.task_id}")
                continue

            if settings.wrong_ack_first and not first_ack_handled:
                first_ack_handled = True
                if settings.ack_delay_ms:
                    time.sleep(settings.ack_delay_ms / 1000.0)
                wrong_task_id = header.task_id + 998
                send_packet(
                    server_socket,
                    address,
                    MessageType.ACK_RESULT,
                    task_id=wrong_task_id,
                    worker_id=worker_id,
                )
                log(f"SEND wrong ACK_RESULT task_id={wrong_task_id}")
                continue

            ack_random_seed = (
                settings.seed * 1000003
                + header.task_id * 104729
                + header.attempt_num * 65537
            )
            if random.Random(ack_random_seed).random() < settings.drop_ack_prob:
                log(f"DROP ACK_RESULT task_id={header.task_id} by probability")
                continue

            if settings.ack_delay_ms:
                time.sleep(settings.ack_delay_ms / 1000.0)
            send_packet(
                server_socket,
                address,
                MessageType.ACK_RESULT,
                task_id=header.task_id,
                worker_id=worker_id,
                attempt_num=header.attempt_num,
                payload=b"",
            )
            if header.task_id <= 3:
                log(f"SEND ACK_RESULT task_id={header.task_id}")

            dispatch_to_worker(worker_id)
            if len(completed_task_ids) == settings.tasks:
                shutdown_at = time.monotonic() + 0.25

        return 0
    except KeyboardInterrupt:
        log("Ctrl+C received; server shutting down")
        return 0
    finally:
        server_socket.close()


if __name__ == "__main__":
    sys.exit(main())
