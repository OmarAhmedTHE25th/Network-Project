"""Multi-worker RJDAP UDP mock server and fault-injection test fixture."""

import argparse
import datetime
import random
import socket
import sys
import time

from protocol import MessageType, ProtocolError, pack_message, unpack_message
from task_manager import TaskManager, TaskStatus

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
    """Orchestrates task distribution, result processing, and lifecycle management"""
    settings = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server_socket.settimeout(0.1)

    tm = TaskManager(timeout_sec=settings.task_timeout)
    tm.load_tasks(count=settings.tasks)

    workers = {}
    active_task_by_worker = {}
    first_ack_handled = False
    garbage_sent = False
    shutdown_sent = False
    shutdown_at = None
    last_result_at = None
    last_status_log = time.monotonic()

    def send_dispatch(worker_id, task):
        address = workers[worker_id]
        send_packet(
            server_socket,
            address,
            MessageType.TASK_DISPATCH,
            task_id=task.task_id,
            worker_id=worker_id,
            attempt_num=task.attempt_num,
            payload=task.payload,
        )
        # We manually track active task per worker for IDLE heartbeat logic
        active_task_by_worker[worker_id] = task.task_id
        if task.task_id <= 3 or task.task_id % 100 == 0:
            log(
                f"SEND TASK_DISPATCH task_id={task.task_id} worker_id={worker_id} "
                f"payload_len={len(task.payload)}"
            )

    def dispatch_to_worker(worker_id, resend_active=False):
        active_task_id = active_task_by_worker.get(worker_id)
        # Validates existing worker task; clears stale assignment if invalid
        if active_task_id is not None:
            active_task = tm.tasks.get(active_task_id)
            if (
                active_task
                and active_task.status == TaskStatus.DISPATCHED
                and active_task.worker_id == worker_id
            ):
                if resend_active:
                    send_dispatch(worker_id, active_task)
                return
            del active_task_by_worker[worker_id]

        task = tm.get_next_pending_task(worker_id)
        if task:
            send_dispatch(worker_id, task)

    # Identifies expired tasks and reassigns them by clearing worker state
    def requeue_expired_tasks():
        timed_out_ids = tm.check_timeouts()
        # Reassigns timed-out tasks and logs status transitions
        for task_id in timed_out_ids:
            previous_worker = None
            for wid, tid in list(active_task_by_worker.items()):
                if tid == task_id:
                    previous_worker = wid
                    del active_task_by_worker[wid]
            if tm.tasks[task_id].status == TaskStatus.FAILED:
                log(
                    f"FAILED task_id={task_id} previous_worker={previous_worker} "
                    f"(max reassignments reached)"
                )
            else:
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
        stats = tm.get_stats()
        log(
            f"ALL TASKS COMPLETED unique={stats['completed_tasks']}/{settings.tasks} "
            f"duplicate_results={stats['duplicate_results_dropped']}"
        )

    try:
        server_socket.bind((settings.server_ip, settings.server_port))
        log(
            f"Listening on {settings.server_ip}:{settings.server_port} "
            f"tasks={settings.tasks}"
        )
        # Orchestrates task lifecycle, worker communication, and graceful shutdown logic
        while not shutdown_sent:
            requeue_expired_tasks()
            now = time.monotonic()
            all_tasks_completed = tm.all_completed()
            if now - last_status_log >= 2.0:
                stats = tm.get_stats()
                log(
                    f"STATUS completed={stats['completed_tasks']}/{settings.tasks} "
                    f"pending={stats['pending_tasks']} in_flight={stats['dispatched_tasks']} "
                    f"workers={len(workers)}"
                )
                last_status_log = now

            if all_tasks_completed:
                # Triggers shutdown sequence based on completion and configuration
                if settings.never_ack:
                    if last_result_at is not None and now - last_result_at >= 2.2:
                        send_shutdown_sentinels()
                        break
                elif shutdown_at is not None and now >= shutdown_at:
                    send_shutdown_sentinels()
                    shutdown_sent = True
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

            last_result_at = time.monotonic()
            newly_recorded, known_task = tm.process_result(
                header.task_id, payload, worker_id=worker_id
            )

            if not known_task:
                log(f"IGNORE TASK_RESULT unknown_task_id={header.task_id}")
                continue

            # Logs unique task results or identifies duplicate submissions
            if newly_recorded:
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
            if tm.all_completed():
                shutdown_at = time.monotonic() + 0.25

        return 0
    except KeyboardInterrupt:
        log("Ctrl+C received; server shutting down")
        return 0
    finally:
        server_socket.close()


if __name__ == "__main__":
    sys.exit(main())
