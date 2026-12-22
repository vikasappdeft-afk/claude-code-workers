#!/usr/bin/env python3
"""Run headless Claude Code jobs from a folder queue, safely and unattended.

Queue layout (one filesystem, so renames are atomic):

    queue/pending/   jobs waiting to run (or waiting out a backoff)
    queue/running/   jobs claimed by a worker, each with a lease
    queue/done/      finished jobs with their history
    queue/failed/    jobs that used up their attempts
    queue/events.log one JSON line per claim, finish, retry and reap

Usage:
    claude_worker.py enqueue --queue Q --prompt "..." [--cwd DIR] [--max-attempts 3] [--timeout 1800]
    claude_worker.py run     --queue Q [--worker NAME] [--once] [--lease 120] [--poll 5]
    claude_worker.py reap    --queue Q
    claude_worker.py status  --queue Q

No third-party dependencies. The Claude binary is taken from $CLAUDE_BIN (default: "claude").
"""
from __future__ import annotations

import argparse
import json
import os
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

STATES = ("pending", "running", "done", "failed")
BACKOFF_BASE = 30          # seconds before the first retry; doubles each attempt
BACKOFF_CAP = 3600


# ---------------------------------------------------------------- files

def ensure_queue(queue: Path) -> None:
    for state in STATES:
        (queue / state).mkdir(parents=True, exist_ok=True)


def read_json(path: Path) -> dict | None:
    """Read a job file; None if it vanished or is mid-write by someone else."""
    try:
        return json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return None


def write_json(path: Path, data: dict) -> None:
    """Write through a temp file and rename, so readers never see half a file."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=2))
    os.replace(tmp, path)


def move(src: Path, dst: Path, job: dict) -> None:
    write_json(src, job)
    os.replace(src, dst)


def log_event(queue: Path, event: str, job_id: str, **fields) -> None:
    line = json.dumps({"at": round(time.time(), 2), "event": event, "job": job_id, **fields})
    with open(queue / "events.log", "a") as fh:  # O_APPEND: one line per write, safe across workers
        fh.write(line + "\n")


# ---------------------------------------------------------------- queue operations

def enqueue(queue: Path, prompt: str, cwd: str = ".", max_attempts: int = 3,
            timeout: int = 1800, allowed_tools: str | None = None) -> dict:
    ensure_queue(queue)
    job_id = f"{int(time.time() * 1000)}-{uuid.uuid4().hex[:8]}"
    job = {
        "id": job_id,
        "prompt": prompt,
        "cwd": os.path.abspath(cwd),
        "timeout": timeout,
        "allowed_tools": allowed_tools,
        "attempts": 0,
        "max_attempts": max_attempts,
        "not_before": 0,
        "history": [],
    }
    write_json(queue / "pending" / f"{job_id}.json", job)
    log_event(queue, "enqueued", job_id)
    return job


def claim(queue: Path, worker: str, lease_seconds: int) -> tuple[Path, dict] | None:
    """Take the oldest due job. os.rename is atomic, so only one worker can win."""
    for path in sorted((queue / "pending").glob("*.json")):
        job = read_json(path)
        if job is None or job.get("not_before", 0) > time.time():
            continue
        target = queue / "running" / path.name
        try:
            os.rename(path, target)
        except FileNotFoundError:
            continue  # another worker got there first
        job["worker"] = worker
        job["lease_until"] = time.time() + lease_seconds
        write_json(target, job)
        log_event(queue, "claimed", job["id"], worker=worker)
        return target, job
    return None


def reap(queue: Path, grace: int = 60) -> int:
    """Return jobs whose worker died (lease ran out) to pending, or to failed."""
    ensure_queue(queue)
    count = 0
    for path in (queue / "running").glob("*.json"):
        job = read_json(path)
        if job is None:
            continue
        lease_until = job.get("lease_until") or path.stat().st_mtime + grace
        if lease_until > time.time():
            continue
        job["attempts"] += 1
        job["history"].append({"at": round(time.time(), 2), "ok": False, "error": "lease expired"})
        state = finish_state(job)
        job.pop("lease_until", None)
        try:
            move(path, queue / state / path.name, job)
        except FileNotFoundError:
            continue  # its worker came back and finished it
        log_event(queue, "reaped", job["id"], to=state)
        count += 1
    return count


def finish_state(job: dict) -> str:
    if job["attempts"] >= job["max_attempts"]:
        return "failed"
    delay = min(BACKOFF_BASE * 2 ** (job["attempts"] - 1), BACKOFF_CAP)
    job["not_before"] = time.time() + delay
    return "pending"


# ---------------------------------------------------------------- running a job

class Lease:
    """Renews a running job's lease in the background until stopped."""

    def __init__(self, path: Path, lease_seconds: int):
        self.path, self.lease_seconds = path, lease_seconds
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join()

    def _loop(self):
        while not self._stop.wait(self.lease_seconds / 3):
            job = read_json(self.path)
            if job is None:
                return  # reaped; nothing left to renew
            job["lease_until"] = time.time() + self.lease_seconds
            write_json(self.path, job)


def build_command(job: dict) -> list[str]:
    cmd = shlex.split(os.environ.get("CLAUDE_BIN", "claude"))
    cmd += ["-p", job["prompt"], "--output-format", "json"]
    if job.get("allowed_tools"):
        cmd += ["--allowedTools", job["allowed_tools"]]
    return cmd


def execute(job: dict) -> dict:
    """Run claude -p once and turn the outcome into a history entry."""
    started = time.time()
    try:
        proc = subprocess.run(build_command(job), cwd=job["cwd"], capture_output=True,
                              text=True, timeout=job["timeout"])
    except subprocess.TimeoutExpired:
        return {"at": round(started, 2), "ok": False, "error": f"timed out after {job['timeout']}s"}
    except OSError as exc:
        return {"at": round(started, 2), "ok": False, "error": str(exc)}

    entry = {"at": round(started, 2), "ok": proc.returncode == 0, "exit_code": proc.returncode,
             "seconds": round(time.time() - started, 1)}
    try:
        out = json.loads(proc.stdout)
        entry["cost_usd"] = out.get("total_cost_usd", out.get("cost_usd"))
        entry["result"] = str(out.get("result", ""))[:2000]
        if out.get("is_error"):
            entry["ok"] = False
    except json.JSONDecodeError:
        entry["result"] = proc.stdout[-2000:]
    if not entry["ok"]:
        entry["error"] = (proc.stderr or entry.get("result") or "non-zero exit")[-2000:]
    return entry


def run_one(queue: Path, worker: str, lease_seconds: int) -> bool:
    """Claim and run one job. Returns False when nothing was due."""
    claimed = claim(queue, worker, lease_seconds)
    if claimed is None:
        return False
    path, job = claimed
    with Lease(path, lease_seconds):
        entry = execute(job)

    job = read_json(path)
    if job is None:
        log_event(queue, "lost", path.stem, worker=worker)  # reaped while running
        return True
    job["attempts"] += 1
    job["history"].append(entry)
    job.pop("lease_until", None)
    state = "done" if entry["ok"] else finish_state(job)
    move(path, queue / state / path.name, job)
    log_event(queue, "finished" if entry["ok"] else "retry" if state == "pending" else "failed",
              job["id"], worker=worker, cost_usd=entry.get("cost_usd"))
    return True


def run(queue: Path, worker: str, once: bool, lease_seconds: int, poll: float) -> None:
    ensure_queue(queue)
    stopping = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())  # finish the current job, then stop
    while not stopping.is_set():
        reap(queue)
        ran = run_one(queue, worker, lease_seconds)
        if once:
            return
        if not ran:
            stopping.wait(poll)


def status(queue: Path) -> dict:
    ensure_queue(queue)
    return {state: len(list((queue / state).glob("*.json"))) for state in STATES}


# ---------------------------------------------------------------- CLI

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("enqueue")
    p.add_argument("--queue", type=Path, required=True)
    p.add_argument("--prompt", required=True)
    p.add_argument("--cwd", default=".")
    p.add_argument("--max-attempts", type=int, default=3)
    p.add_argument("--timeout", type=int, default=1800)
    p.add_argument("--allowed-tools")

    p = sub.add_parser("run")
    p.add_argument("--queue", type=Path, required=True)
    p.add_argument("--worker", default=f"{socket.gethostname()}:{os.getpid()}")
    p.add_argument("--once", action="store_true")
    p.add_argument("--lease", type=int, default=120)
    p.add_argument("--poll", type=float, default=5)

    for name in ("reap", "status"):
        sub.add_parser(name).add_argument("--queue", type=Path, required=True)

    args = parser.parse_args(argv)
    if args.command == "enqueue":
        print(enqueue(args.queue, args.prompt, args.cwd, args.max_attempts, args.timeout, args.allowed_tools)["id"])
    elif args.command == "run":
        run(args.queue, args.worker, args.once, args.lease, args.poll)
    elif args.command == "reap":
        print(reap(args.queue))
    else:
        print(json.dumps(status(args.queue)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
