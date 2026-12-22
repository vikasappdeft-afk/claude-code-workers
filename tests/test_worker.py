"""Tests for the worker. A tiny fake `claude` script stands in for the real CLI."""
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import claude_worker as w  # noqa: E402

FAKE_CLAUDE = """#!/usr/bin/env python3
import json, sys
prompt = sys.argv[sys.argv.index("-p") + 1]
if "fail" in prompt:
    print("boom", file=sys.stderr); sys.exit(1)
print(json.dumps({"result": "did: " + prompt, "total_cost_usd": 0.12, "is_error": False}))
"""


class WorkerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.queue = root / "queue"
        fake = root / "fake_claude.py"
        fake.write_text(FAKE_CLAUDE)
        fake.chmod(0o755)
        os.environ["CLAUDE_BIN"] = f"{sys.executable} {fake}"
        self.cwd = str(root)

    def tearDown(self):
        self.tmp.cleanup()

    def files(self, state):
        return list((self.queue / state).glob("*.json"))

    def test_successful_job_ends_in_done_with_cost(self):
        w.enqueue(self.queue, "fix the test", cwd=self.cwd)
        self.assertTrue(w.run_one(self.queue, "t1", lease_seconds=30))
        [done] = self.files("done")
        job = json.loads(done.read_text())
        self.assertEqual(job["attempts"], 1)
        self.assertTrue(job["history"][0]["ok"])
        self.assertEqual(job["history"][0]["cost_usd"], 0.12)
        self.assertIn("did: fix the test", job["history"][0]["result"])

    def test_failure_retries_with_backoff_then_fails(self):
        w.enqueue(self.queue, "please fail", cwd=self.cwd, max_attempts=2)
        w.run_one(self.queue, "t1", 30)
        [pending] = self.files("pending")
        job = json.loads(pending.read_text())
        self.assertGreater(job["not_before"], time.time())      # waits out the backoff
        self.assertFalse(w.run_one(self.queue, "t1", 30))         # not due yet

        job["not_before"] = 0
        w.write_json(pending, job)
        w.run_one(self.queue, "t1", 30)
        [failed] = self.files("failed")
        job = json.loads(failed.read_text())
        self.assertEqual(job["attempts"], 2)
        self.assertEqual([h["ok"] for h in job["history"]], [False, False])
        self.assertIn("boom", job["history"][-1]["error"])

    def test_only_one_worker_wins_a_claim(self):
        w.enqueue(self.queue, "one job", cwd=self.cwd)
        wins = []
        barrier = threading.Barrier(8)

        def contend(name):
            barrier.wait()
            if w.claim(self.queue, name, 30):
                wins.append(name)

        threads = [threading.Thread(target=contend, args=(f"w{i}",)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(wins), 1)
        self.assertEqual(len(self.files("running")), 1)

    def test_expired_lease_is_reaped_back_to_pending(self):
        w.enqueue(self.queue, "crashy", cwd=self.cwd)
        path, job = w.claim(self.queue, "dead-worker", lease_seconds=30)
        job["lease_until"] = time.time() - 1                      # the worker died
        w.write_json(path, job)
        self.assertEqual(w.reap(self.queue), 1)
        [pending] = self.files("pending")
        job = json.loads(pending.read_text())
        self.assertEqual(job["history"][-1]["error"], "lease expired")
        self.assertEqual(job["attempts"], 1)

    def test_live_lease_is_left_alone(self):
        w.enqueue(self.queue, "busy", cwd=self.cwd)
        w.claim(self.queue, "alive", lease_seconds=300)
        self.assertEqual(w.reap(self.queue), 0)
        self.assertEqual(len(self.files("running")), 1)

    def test_events_log_and_status(self):
        w.enqueue(self.queue, "a", cwd=self.cwd)
        w.enqueue(self.queue, "b", cwd=self.cwd)
        w.run_one(self.queue, "t1", 30)
        self.assertEqual(w.status(self.queue), {"pending": 1, "running": 0, "done": 1, "failed": 0})
        events = [json.loads(l)["event"] for l in (self.queue / "events.log").read_text().splitlines()]
        self.assertEqual(events, ["enqueued", "enqueued", "claimed", "finished"])


if __name__ == "__main__":
    unittest.main()
