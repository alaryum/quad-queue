"""Exercise a send timeout without a network or a real-time sleep."""

from pathlib import Path
from tempfile import TemporaryDirectory

from . import Outcome, Queue, StaleClaim


def main():
    now = 100.0
    with TemporaryDirectory() as folder:
        path = Path(folder) / "jobs.db"
        q = Queue(path, clock=lambda: now)
        job = q.enqueue("docs", "review-07", "Check the release notes")
        original = q.claim("docs", "A", ttl=5)
        print(f"Worker A: {original.stage} {original.key}")
        # A might have sent the request, but disappeared before recording success.
        now += 6
        restarted = Queue(path, clock=lambda: now)
        replacement = restarted.claim("docs", "B")
        print(f"Worker B: {replacement.stage} {replacement.key}")
        try:
            q.report(original, Outcome.SENT)
        except StaleClaim:
            print("Worker A: late report rejected")
        restarted.report(replacement, Outcome.CONFIRMED)
        poll = restarted.claim("docs", "B")
        restarted.report(poll, Outcome.REPLY, reply="Ready for review")
        print(f"Result: {q.status(job).reply}")


if __name__ == "__main__":
    main()
