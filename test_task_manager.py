"""Unit tests for Phase 2 TaskManager."""

import unittest

from protocol import MAX_PAYLOAD_SIZE, MessageType, pack_message, unpack_message
from task_manager import TaskManager, TaskStatus
from worker import parse_task


class TestTaskManager(unittest.TestCase):
    def test_load_1000_tasks_deterministic_and_within_mtu(self):
        """Verifies task generation, consistency, and protocol serialization compatibility"""
        tm1 = TaskManager()
        tm1.load_tasks(count=1000, seed=42)

        tm2 = TaskManager()
        tm2.load_tasks(count=1000, seed=42)

        self.assertEqual(len(tm1.tasks), 1000)
        self.assertEqual(tm1.remaining_tasks, 1000)
        self.assertFalse(tm1.all_completed())

        # Validates deterministic task state and payload constraints
        for task_id in range(1, 1001):
            t1 = tm1.tasks[task_id]
            t2 = tm2.tasks[task_id]
            self.assertEqual(t1.payload, t2.payload)
            self.assertLessEqual(len(t1.payload), MAX_PAYLOAD_SIZE)
            self.assertEqual(t1.status, TaskStatus.PENDING)
            self.assertIsNone(t1.worker_id)
            self.assertEqual(t1.attempt_num, 0)
            self.assertIsNone(t1.dispatch_time)

            expected_payload = f"{task_id},{task_id + 1},0".encode("utf-8")
            self.assertEqual(t1.payload, expected_payload)
            self.assertEqual(parse_task(t1.payload), f"FOUND,{task_id}")

        # Verify wire-level compatibility with protocol.py
        sample = tm1.get_next_pending_task(worker_id=1, now=1.0)
        pkt = pack_message(
            MessageType.TASK_DISPATCH,
            task_id=sample.task_id,
            worker_id=sample.worker_id,
            attempt_num=sample.attempt_num,
            payload=sample.payload,
        )
        header, payload = unpack_message(pkt)
        self.assertEqual(header.task_id, 1)
        self.assertEqual(payload, sample.payload)

    def test_payload_limit_and_duplicate_task_id_rejected(self):
        tm = TaskManager()
        with self.assertRaises(ValueError):
            tm.add_task(1, b"x" * (MAX_PAYLOAD_SIZE + 1))

        tm.add_task(1, b"ok")
        with self.assertRaises(ValueError):
            tm.add_task(1, b"duplicate")

    def test_duplicate_suppression_exactly_once(self):
        """Validates idempotent task processing and duplicate result suppression"""
        tm = TaskManager()
        tm.load_tasks(count=2)

        task = tm.get_next_pending_task(worker_id=1, now=10.0)
        self.assertEqual(task.status, TaskStatus.DISPATCHED)
        self.assertEqual(task.worker_id, 1)
        self.assertEqual(task.dispatch_time, 10.0)

        # First result accepted and ACKed
        accepted, should_ack = tm.process_result(task.task_id, b"res_1", worker_id=1)
        self.assertEqual((accepted, should_ack), (True, True))
        self.assertEqual(task.status, TaskStatus.COMPLETED)
        self.assertEqual(task.result, b"res_1")
        self.assertEqual(tm.duplicate_results_dropped, 0)

        # Retransmitted duplicate ignored, original result kept, still ACKed
        accepted, should_ack = tm.process_result(task.task_id, b"res_2", worker_id=1)
        self.assertEqual((accepted, should_ack), (False, True))
        self.assertEqual(task.result, b"res_1")
        self.assertEqual(tm.duplicate_results_dropped, 1)

        # Unknown task ignored and not ACKed
        accepted, should_ack = tm.process_result(9999, b"bad", worker_id=1)
        self.assertEqual((accepted, should_ack), (False, False))
        self.assertEqual(tm.duplicate_results_dropped, 1)

    def test_timeout_reassignment_and_attempt_num(self):
        """Verifies timeout-based task reassignment and retry state management"""
        tm = TaskManager(timeout_sec=0.2)
        tm.load_tasks(count=3)

        t1 = tm.get_next_pending_task(worker_id=1, now=1.00)
        t2 = tm.get_next_pending_task(worker_id=2, now=1.15)

        # At 1.25s: t1 elapsed 0.25s (>= 0.2s), t2 elapsed 0.10s (< 0.2s)
        reassigned = tm.check_timeouts(now=1.25)
        self.assertEqual(reassigned, [t1.task_id])
        self.assertEqual(t1.status, TaskStatus.PENDING)
        self.assertIsNone(t1.worker_id)
        self.assertIsNone(t1.dispatch_time)
        self.assertEqual(t1.attempt_num, 1)
        self.assertEqual(t2.status, TaskStatus.DISPATCHED)
        self.assertEqual(tm.reassigned_task_count, 1)

        # Timed-out task is prioritized at the front of the queue for reassignment
        next_task = tm.get_next_pending_task(worker_id=3, now=1.26)
        self.assertEqual(next_task.task_id, t1.task_id)
        self.assertEqual(next_task.worker_id, 3)
        self.assertEqual(next_task.attempt_num, 1)

    def test_late_result_after_timeout_completes_once(self):
        tm = TaskManager(timeout_sec=0.2)
        tm.load_tasks(count=2)

        t1 = tm.get_next_pending_task(worker_id=1, now=0.0)
        tm.check_timeouts(now=0.25)  # t1 is back to PENDING
        self.assertEqual(t1.status, TaskStatus.PENDING)

        # Worker 1's late result arrives before t1 is re-dispatched
        accepted, should_ack = tm.process_result(t1.task_id, b"late_ok", worker_id=1)
        self.assertEqual((accepted, should_ack), (True, True))
        self.assertEqual(t1.status, TaskStatus.COMPLETED)

        # Next pending task skips already-completed t1 and dispatches task 2
        next_task = tm.get_next_pending_task(worker_id=2, now=0.26)
        self.assertEqual(next_task.task_id, 2)

    def test_full_1000_task_run_stats(self):
        """Validates task lifecycle, timeout handling, and final execution statistics"""
        tm = TaskManager(timeout_sec=0.2)
        tm.load_tasks(count=1000)

        now = 0.0
        for i in range(1, 1001):
            worker_id = (i % 4) + 1
            task = tm.get_next_pending_task(worker_id=worker_id, now=now)
            self.assertIsNotNone(task)

            # Simulate 10 timeouts
            if i <= 10:
                now += 0.25
                timed_out = tm.check_timeouts(now=now)
                self.assertEqual(timed_out, [task.task_id])
                task = tm.get_next_pending_task(worker_id=2, now=now)

            accepted, should_ack = tm.process_result(task.task_id, b"ok", worker_id=task.worker_id)
            self.assertEqual((accepted, should_ack), (True, True))

            # Simulate 25 duplicate retransmissions
            if i <= 25:
                dup_accepted, dup_ack = tm.process_result(task.task_id, b"ok", worker_id=task.worker_id)
                self.assertEqual((dup_accepted, dup_ack), (False, True))

            now += 0.01

        self.assertTrue(tm.all_completed())
        self.assertIsNone(tm.get_next_pending_task(worker_id=1, now=now))
        self.assertEqual(
            tm.get_stats(),
            {
                "total_tasks": 1000,
                "completed_tasks": 1000,
                "dispatched_tasks": 0,
                "pending_tasks": 0,
                "remaining_tasks": 0,
                "reassigned_task_count": 10,
                "duplicate_results_dropped": 25,
            },
        )


if __name__ == "__main__":
    unittest.main()
