"""
task_manager.py
Handles the 1,000-task queue lifecycle, timeout reassignment,
exactly-once duplicate result suppression, and live metrics.
Role 2: Server Task Queue & Duplicate Suppression
"""

import time
from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Dict, List, Optional, Tuple

from protocol import MAX_PAYLOAD_SIZE

DEFAULT_TASK_COUNT = 1000
DEFAULT_TIMEOUT_SEC = 0.2  # 200 ms server reassignment window
DEFAULT_SEED = 42


class TaskStatus(Enum):
    PENDING = "PENDING"
    DISPATCHED = "DISPATCHED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


@dataclass
class Task:
    task_id: int
    payload: bytes
    status: TaskStatus = TaskStatus.PENDING
    worker_id: Optional[int] = None
    attempt_num: int = 0
    dispatch_time: Optional[float] = None
    result: Optional[bytes] = None


class TaskManager:
    def __init__(
            self,
            timeout_sec: float = DEFAULT_TIMEOUT_SEC,
            max_reassignments: int = 10,
    ):
        self.timeout_sec = timeout_sec
        self.max_reassignments = max_reassignments
        self.tasks: dict[int, Task] = {}
        self.pending_queue: deque[int] = deque()
        self.dispatched_task_ids: set[int] = set()
        self.completed_task_ids: set[int] = set()
        self.failed_task_ids: set[int] = set()
        self.reassigned_task_count = 0
        self.duplicate_results_dropped = 0

    def add_task(self, task_id: int, payload: bytes) -> None:
        """Register a new task in the queue after enforcing the 512-byte UDP limit."""
        if len(payload) > MAX_PAYLOAD_SIZE:
            raise ValueError(
                f"Task {task_id} payload exceeds {MAX_PAYLOAD_SIZE} bytes ({len(payload)} bytes)"
            )
        if task_id in self.tasks:
            raise ValueError(f"Task {task_id} already exists")

        self.tasks[task_id] = Task(task_id=task_id, payload=payload)
        self.pending_queue.append(task_id)

    def load_tasks(
        self,
        count: int = DEFAULT_TASK_COUNT,
        seed: int = DEFAULT_SEED,
        range_size: int = 1,
        zero_count: int = 0,
    ) -> None:
        """
        Populate the queue with deterministic hash-range tasks using the
        WORKER_CONTRACT.md UTF-8 CSV format: `<start>,<end>,<zeros>`.
        """
        if count < 1:
            raise ValueError("count must be at least 1")
        if range_size < 1:
            raise ValueError("range_size must be at least 1")
        if not 0 <= zero_count <= 64:
            raise ValueError("zero_count must be between 0 and 64")

        del seed  # Kept for backwards-compatible callers; ranges are deterministic.
        for task_id in range(1, count + 1):
            start = task_id
            end = start + range_size
            payload = f"{start},{end},{zero_count}".encode("utf-8")
            self.add_task(task_id, payload)

    def get_next_pending_task(
        self, worker_id: int, now: Optional[float] = None
    ) -> Optional[Task]:
        """
        Pop the next Pending task, mark it Dispatched, record ownership and
        dispatch timestamp, and return the Task (or None if none are pending).
        """
        current_time = time.monotonic() if now is None else now
        while self.pending_queue:
            task_id = self.pending_queue.popleft()
            task = self.tasks[task_id]
            if task.status != TaskStatus.PENDING:
                continue

            task.status = TaskStatus.DISPATCHED
            task.worker_id = worker_id
            task.dispatch_time = current_time
            self.dispatched_task_ids.add(task_id)
            return task

        return None

    def process_result(
        self,
        task_id: int,
        result_payload: bytes,
        worker_id: Optional[int] = None,
    ) -> Tuple[bool, bool]:
        """
        Record a task result and mark the task as completed when the task is known and
        has not yet been completed.

        Duplicate results are ignored while still being reported as belonging to a
        known task. Unknown task identifiers are ignored and reported as not found.

        :param task_id: Identifier of the task whose result should be processed.
        :param result_payload: Serialized result data to store for the task.
        :param worker_id: Optional identifier of the worker that produced the result.
        :return: A pair containing whether the result was newly recorded and whether
            the task identifier was known.
        """
        task = self.tasks.get(task_id)
        if task is None:
            return False, False

        if task_id in self.completed_task_ids:
            self.duplicate_results_dropped += 1
            return False, True

        task.status = TaskStatus.COMPLETED
        task.result = result_payload
        if worker_id is not None:
            task.worker_id = worker_id
        self.dispatched_task_ids.discard(task_id)
        self.completed_task_ids.add(task_id)
        return True, True

    def check_timeouts(self, now: Optional[float] = None) -> List[int]:
        """
        Scan Dispatched tasks whose timer exceeded timeout_sec.
        Flip timed-out tasks back to Pending (at the front of the queue),
        bump Attempt_Num, and increment reassigned_task_count.

        Returns the list of timed-out task IDs.
        """
        current_time = time.monotonic() if now is None else now
        timed_out_ids: List[int] = []

        for task_id in list(self.dispatched_task_ids):
            task = self.tasks[task_id]
            # Reassigns expired tasks to pending queue; increments attempt count
            if (
                task.status == TaskStatus.DISPATCHED
                and task.dispatch_time is not None
                and (current_time - task.dispatch_time) >= self.timeout_sec
            ):
                task.status = TaskStatus.PENDING
                task.worker_id = None
                task.dispatch_time = None
                self.dispatched_task_ids.remove(task_id)
                task.attempt_num = min(task.attempt_num + 1, 255)
                timed_out_ids.append(task_id)
                if task.attempt_num >= self.max_reassignments:
                    task.status = TaskStatus.FAILED
                    self.failed_task_ids.add(task_id)
                else:
                    task.status = TaskStatus.PENDING
                    self.pending_queue.appendleft(task_id)
                    self.reassigned_task_count += 1
        return timed_out_ids

    @property
    def remaining_tasks(self) -> int:
        """Number of tasks not yet Completed."""
        return len(self.tasks) - len(self.completed_task_ids) - len(self.failed_task_ids)

    def all_completed(self) -> bool:
        """Return True if every loaded task has been completed."""
        return 0 < len(self.tasks) == (len(self.completed_task_ids) + len(self.failed_task_ids))

    def get_stats(self) -> Dict[str, int]:
        """Return live task queue and reliability counters for logging / CSV output."""
        completed = len(self.completed_task_ids)
        dispatched = len(self.dispatched_task_ids)
        total = len(self.tasks)
        return {
            "total_tasks": total,
            "completed_tasks": completed,
            "failed_tasks": len(self.failed_task_ids),
            "dispatched_tasks": dispatched,
            "pending_tasks": total - completed - dispatched,
            "remaining_tasks": total - completed,
            "reassigned_task_count": self.reassigned_task_count,
            "duplicate_results_dropped": self.duplicate_results_dropped,
        }
