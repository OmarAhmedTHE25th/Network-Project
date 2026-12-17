# RJDAP Worker Payload Contract

All payloads are at most 512 bytes. Message framing and task/worker identifiers
are defined by `protocol.py`.

| Message | Direction | Payload |
| --- | --- | --- |
| `WORKER_JOIN` | Worker to server | Empty. The server may reply with `TASK_DISPATCH` when work is pending. |
| `HEARTBEAT` | Worker to server | Exactly `IDLE` or `BUSY`, sent every 1 second by default. The interval is configurable. An `IDLE` heartbeat may be answered with a pending `TASK_DISPATCH` to recover a lost dispatch. |
| `TASK_DISPATCH` | Server to worker | UTF-8 text `<start>,<end>,<zeros>`. The worker searches the half-open integer range `[start, end)` in ascending order for the first `n` where the SHA-256 hex digest of UTF-8 `str(n)` starts with `zeros` zero characters. |
| `TASK_RESULT` | Worker to server | UTF-8 `FOUND,<n>` when a matching integer is found; otherwise `NONE`. For an unparseable dispatch payload, return the first 8 lowercase hex characters of SHA-256 over the original payload bytes. |
| `ACK_RESULT` | Server to worker | Empty and uses the same `task_id` as the result being acknowledged. The server sends the next `TASK_DISPATCH` after acknowledging a result. |

`TASK_DISPATCH` with `task_id=0` is an optional shutdown sentinel. The worker
exits cleanly when it receives it. An `attempt_num` is an unsigned 8-bit value;
it must never exceed 255.

Phase 1 dummy payloads such as `dummy_payload_for_task_1` are intentionally
not numeric-range tasks, so they use the deterministic SHA-256 fallback above.
