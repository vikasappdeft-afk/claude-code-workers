<div align="center">

# Claude Code Workers

### Run headless Claude Code agents on a Linux server, safely and unattended

<img src="https://img.shields.io/badge/Claude%20Code-D97757?style=for-the-badge&logo=anthropic&logoColor=white" alt="Claude Code"> <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"> <img src="https://img.shields.io/badge/Linux-FCC624?style=for-the-badge&logo=linux&logoColor=white" alt="Linux"> <img src="https://img.shields.io/badge/systemd-1F2A44?style=for-the-badge" alt="systemd"> <img src="https://img.shields.io/badge/No%20dependencies-2E7D32?style=for-the-badge" alt="No dependencies">

<sub>Agent operations · worker pattern</sub>

</div>

---

## Overview

Agents that run with nobody watching fail in predictable ways: two workers grab the same job, a crashed worker loses its job, a flaky failure retries forever, and nobody can tell afterwards what happened. This worker pattern solves each of those for headless `claude -p` runs on a single Linux server.

## The four guarantees

| Problem | How it is handled |
|---|---|
| 🔒 **Two workers, one job** | A worker claims a job by an atomic rename from `pending/` to `running/`. Exactly one rename can win. |
| 💥 **Worker crashes mid-job** | While a job runs, its worker renews a lease. When the lease runs out, the next worker puts the job back. |
| 🔁 **Flaky failures** | Each job has a maximum number of attempts and a backoff that doubles. It ends in `failed/` with every error kept. |
| 🔎 **What happened?** | Every claim, finish and reap is written to an event log, and each job keeps its full history and cost. |

## Lifecycle

```mermaid
stateDiagram-v2
  [*] --> pending: enqueue
  pending --> running: atomic claim
  running --> done: claude -p succeeds
  running --> pending: fails, retries left (backoff)
  running --> failed: fails, no retries left
  running --> pending: lease expired (worker died)
  done --> [*]
  failed --> [*]
```

## Running it on a server

- **systemd:** one worker per instance (`claude-worker@1`, `claude-worker@2`, ...), restarted on failure, with a stop timeout that lets the running job finish.
- **cron:** a single job every few minutes behind `flock`, for simpler setups.
- **Secrets:** the API key lives in an environment file readable only by the worker user, never in the job or the prompt.

## Samples

Selected modules and examples. Click to expand.

<details>
<summary><b>deploy/claude-worker@.service</b> · systemd unit for one worker per instance</summary>

```ini
# One worker per instance: systemctl enable --now claude-worker@1 claude-worker@2 claude-worker@3
[Unit]
Description=Claude Code worker %i
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=claude-worker
WorkingDirectory=/opt/claude-code-workers
# The API key lives in this file, readable only by the worker user (chmod 600).
EnvironmentFile=/etc/claude-worker/env
ExecStart=/usr/bin/python3 /opt/claude-code-workers/claude_worker.py run --queue /var/lib/claude-queue --worker %H:%i
Restart=always
RestartSec=10
# Let a running job finish before systemd kills the worker; if it is killed anyway,
# the job's lease runs out and another worker picks it up again.
TimeoutStopSec=1900
KillSignal=SIGTERM
NoNewPrivileges=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

</details>

<details>
<summary><b>deploy/crontab.example</b> · cron alternative with `flock`</summary>

```bash
# Alternative to systemd: one job every 15 minutes, never two at once on this host.
*/15 * * * * flock -n /tmp/claude-worker.lock python3 /opt/claude-code-workers/claude_worker.py run --queue /var/lib/claude-queue --once >> /var/log/claude-worker.log 2>&1
```

</details>

<details>
<summary><b>examples/claim_and_lease.py</b> · Excerpt: the claim, lease and reap logic</summary>

```python
"""Excerpt from the worker: how a job is claimed, kept and recovered.

Folder queue on one filesystem: pending/ -> running/ -> done/ | failed/
"""
import os, time
from pathlib import Path


def claim(queue: Path, worker: str, lease_seconds: int):
    """Take the oldest due job. os.rename is atomic, so only one worker can win."""
    for path in sorted((queue / "pending").glob("*.json")):
        job = read_json(path)
        if job is None or job.get("not_before", 0) > time.time():
            continue
        target = queue / "running" / path.name
        try:
            os.rename(path, target)      # the claim
        except FileNotFoundError:
            continue                     # another worker got there first
        job["worker"] = worker
        job["lease_until"] = time.time() + lease_seconds
        write_json(target, job)          # temp file + rename: never half-written
        return target, job
    return None


def reap(queue: Path, grace: int) -> int:
    """Return jobs whose worker died (lease ran out) to pending, or to failed."""
    count = 0
    for path in (queue / "running").glob("*.json"):
        job = read_json(path)
        if job is None:
            continue
        lease_until = job.get("lease_until") or path.stat().st_ctime + grace
        if lease_until > time.time():
            continue
        job["attempts"] += 1
        job["history"].append({"at": time.time(), "ok": False, "error": "lease expired"})
        state = "pending" if job["attempts"] < job["max_attempts"] else "failed"
        move(path, queue / state / path.name, job)
        count += 1
    return count
```

</details>

<details>
<summary><b>examples/job.json</b> · Shape of a job and its history</summary>

```json
{
  "id": "1797908592609-fb4b6b9c",
  "prompt": "Run the test suite and fix the first failing test",
  "cwd": "/srv/app",
  "timeout": 1800,
  "attempts": 1,
  "max_attempts": 3,
  "history": [
    { "at": 1797908592.69, "ok": true, "exit_code": 0, "cost_usd": 0.41, "result": "Fixed tests/test_api.py::test_create_order" }
  ]
}
```

</details>

## Run it

Python 3.10+ and the Claude Code CLI. No other dependencies.

```bash
python3 claude_worker.py enqueue --queue ./queue --prompt "Run the tests and fix the first failure" --cwd /srv/app
python3 claude_worker.py run --queue ./queue --once
python3 claude_worker.py status --queue ./queue
python3 -m unittest discover -s tests -v   # tests use a fake claude binary
```

| Path | What it is |
|---|---|
| [`claude_worker.py`](claude_worker.py) | The worker: queue, atomic claim, lease renewal, reaping, retries with backoff, event log, CLI |
| [`tests/test_worker.py`](tests/test_worker.py) | Tests, including eight workers racing for one job |
| [`deploy/`](deploy) | systemd unit and cron example |

---

<div align="center">

<sub>This repository holds the core design, documentation and selected modules. The full system runs in a private repository.</sub><br>
<sub>Built by <a href="https://github.com/vikasappdeft-afk">Vikas Kumawat</a> · AI Innovation and Engineering Lead</sub>

</div>
