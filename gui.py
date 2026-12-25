"""Thin Tkinter button wrapper around the RJDAP CLI scripts."""

import os
import queue
import subprocess
import sys
import threading
import tkinter as tk
from tkinter import ttk
from tkinter.scrolledtext import ScrolledText

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

BUTTON_GROUPS = [
    (
        "Server",
        "server",
        [
            ("Start Server (1000 tasks)", [sys.executable, "-u", "server.py"]),
            ("Server: Drop First ACK", [sys.executable, "-u", "server.py", "--drop-first-ack"]),
            ("Server: Wrong ACK First", [sys.executable, "-u", "server.py", "--wrong-ack-first"]),
            ("Server: Never ACK", [sys.executable, "-u", "server.py", "--never-ack"]),
            ("Server: Send Garbage", [sys.executable, "-u", "server.py", "--send-garbage"]),
            ("Server: 10% ACK Loss", [sys.executable, "-u", "server.py", "--drop-ack-prob", "0.1"]),
            ("Server: 150ms ACK Delay", [sys.executable, "-u", "server.py", "--ack-delay-ms", "150"]),
        ],
    ),
    (
        "Workers",
        "worker",
        [
            ("Run 4 Workers", [sys.executable, "-u", "run_workers.py"]),
            (
                "Run 4 Workers (Crash W1)",
                [sys.executable, "-u", "run_workers.py", "--kill-worker", "1", "--kill-after", "3"],
            ),
            ("Start Worker 1", [sys.executable, "-u", "worker.py", "1"]),
        ],
    ),
    (
        "Tests",
        "tests",
        [
            ("Run Baseline Test", [sys.executable, "-u", "run_baseline.py"]),
            (
                "TaskManager Tests",
                [sys.executable, "-m", "unittest", "test_task_manager.py", "-v"],
            ),
            (
                "Worker Stage 1 Tests",
                [sys.executable, "-m", "unittest", "test_worker_stage1.py", "-v"],
            ),
            (
                "Worker Stage 2 Tests",
                [sys.executable, "-m", "unittest", "test_worker_stage2.py", "-v"],
            ),
        ],
    ),
]


class RjdapGui:
    def __init__(self, root: tk.Tk):
        self.root = root
        self.root.title("RJDAP CLI Launcher")
        self.log_queue: queue.Queue[tuple[str, str]] = queue.Queue()
        self.processes: list[subprocess.Popen] = []

        # Button sections
        for group_name, target, commands in BUTTON_GROUPS:
            frame = tk.LabelFrame(root, text=group_name, padx=6, pady=4)
            frame.pack(fill="x", padx=8, pady=4)
            for idx, (label, cmd) in enumerate(commands):
                btn = tk.Button(
                    frame,
                    text=label,
                    command=lambda l=label, c=cmd, t=target: self.run_command(l, c, t),
                )
                btn.grid(row=idx // 4, column=idx % 4, padx=4, pady=3, sticky="ew")

        # Utility controls
        ctrl_frame = tk.Frame(root)
        ctrl_frame.pack(fill="x", padx=8, pady=4)
        tk.Button(ctrl_frame, text="Stop All Running", command=self.stop_all).pack(
            side="left", padx=4
        )
        tk.Button(ctrl_frame, text="Clear All Outputs", command=self.clear_output).pack(
            side="left", padx=4
        )

        # Tabbed output boxes
        self.notebook = ttk.Notebook(root)
        self.notebook.pack(fill="both", expand=True, padx=8, pady=(0, 8))

        self.tabs: dict[str, tk.Frame] = {}
        self.outputs: dict[str, ScrolledText] = {}
        for key, title in (
            ("server", "Server Output"),
            ("worker", "Worker Output"),
            ("tests", "Tests Output"),
        ):
            tab = tk.Frame(self.notebook)
            box = ScrolledText(tab, height=22, width=95, state="disabled")
            box.pack(fill="both", expand=True, padx=4, pady=4)
            self.notebook.add(tab, text=title)
            self.tabs[key] = tab
            self.outputs[key] = box

        self.root.protocol("WM_DELETE_WINDOW", self.on_close)
        self._poll_logs()

    def _enqueue(self, target: str, text: str) -> None:
        self.log_queue.put((target, text))

    def _poll_logs(self) -> None:
        while True:
            try:
                target, line = self.log_queue.get_nowait()
            except queue.Empty:
                break
            box = self.outputs[target]
            box.configure(state="normal")
            box.insert("end", line)
            box.see("end")
            box.configure(state="disabled")
        self.root.after(100, self._poll_logs)

    def run_command(self, label: str, cmd: list[str], target: str) -> None:
        self.notebook.select(self.tabs[target])
        self._enqueue(target, f"\n>>> [{label}] {' '.join(cmd)}\n")
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=BASE_DIR,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
        except Exception as exc:
            self._enqueue(target, f"[{label}] Failed to start: {exc}\n")
            return

        self.processes.append(proc)

        def _stream() -> None:
            assert proc.stdout is not None
            for line in proc.stdout:
                self._enqueue(target, f"[{label}] {line}")
            code = proc.wait()
            self._enqueue(target, f"<<< [{label}] exited with code {code}\n")

        threading.Thread(target=_stream, daemon=True).start()

    def stop_all(self) -> None:
        stopped = 0
        for proc in list(self.processes):
            if proc.poll() is None:
                proc.terminate()
                stopped += 1
        self.processes = [p for p in self.processes if p.poll() is None]
        msg = f"\n--- Stopped {stopped} running process(es) ---\n"
        self._enqueue("server", msg)
        self._enqueue("worker", msg)

    def clear_output(self) -> None:
        for box in self.outputs.values():
            box.configure(state="normal")
            box.delete("1.0", "end")
            box.configure(state="disabled")

    def on_close(self) -> None:
        for proc in self.processes:
            if proc.poll() is None:
                proc.terminate()
        self.root.destroy()


def main() -> None:
    root = tk.Tk()
    RjdapGui(root)
    root.mainloop()


if __name__ == "__main__":
    main()
