# QUAD Queue

A worker sends a request and crashes before it can record the response. Should the next worker send it again?

I ran into this problem while building [QUAD](https://github.com/alaryum/quad-runtime) to coordinate AI agents. Retrying immediately can create two copies of the same job. This repository isolates the delivery logic in a small Python package backed by SQLite. It runs locally without an API key or a model.

## Try the failure case

From the repository root with Python 3.11 or later, run

```sh
python -m quad_queue
python -m unittest discover -s tests -v
```

The [demo](quad_queue/__main__.py) restarts the queue after a timeout, using a temporary database and a simulated clock.

```text
Worker A: send review-07
Worker B: reconcile review-07
Worker A: late report rejected
Result: Ready for review
```

## How recovery works

| What happened | What the next worker can do |
| --- | --- |
| A new request was queued | Send it with the stable project and job key. |
| The sender timed out | Check whether the recipient already has it. |
| A receipt exists | Poll for a reply. |
| No receipt is visible yet | Wait 60 seconds and check again. |
| Both checks missed | Stop for review. |
| A reply is available | Record it and close the job. |

A claim carries a worker ID, generation and random token. A late report from an expired owner cannot replace the new owner's result. A second copy of an accepted report returns the original receipt, even if the job has advanced.

## What to read

- [Transition rules](quad_queue/policy.py) define what a worker may report at each stage.
- [Claim and report](quad_queue/queue.py) take the writer lock before reading the clock. A receipt and its state change commit together.
- [Database](quad_queue/store.py) holds the job key, lease and receipt history.
- [Tests](tests/test_queue.py) race independent connections, interrupt a transaction and replay old reports after a restart.

## Scope

This is a standalone adaptation of the queue in my QUAD project, prepared with AI coding assistance. The transport, account integrations and live data are excluded. The public version stops for human review after two missed receipts.

Use a local file on a single host with a consistent system clock. SQLite serializes writers. A lease can protect local state, but it cannot undo an external side effect. The receiving system still needs to recognize the job key. This example keeps receipts indefinitely and assumes trusted workers.
