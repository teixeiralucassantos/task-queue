# task-queue

A priority task queue with retry and exponential backoff: higher-
priority tasks are dequeued first, a failed task is retried after a
doubling backoff delay, and a task that exhausts its retry budget
moves to a dead-letter list instead of being retried forever.

## Decisions worth knowing

- **A strictly increasing sequence number breaks ties between equal
  priorities, and critically also prevents `heapq` from ever
  comparing two `Task` objects directly.** `heapq` entries are
  `(-priority, seq, task)` tuples; Python tuple comparison
  short-circuits on the first differing element, so as long as
  `(priority, seq)` is unique per entry (which the ever-increasing
  counter guarantees), `task` itself is never compared - which
  matters because `Task` has no ordering defined and comparing two
  instances directly would raise `TypeError`. Checked with 200
  same-priority submissions.
- **`get_next()` looks past a task still in backoff instead of
  stopping at it.** A task waiting out its retry delay is popped,
  recognized as not-yet-ready, and set aside rather than returned -
  then every set-aside entry is pushed back once the scan finishes.
  This means a high-priority task currently backing off never blocks
  a lower-priority but genuinely ready task from being returned,
  which a naive "just peek at the top of the heap" implementation
  would get wrong.
- **Backoff delay doubles with each failed attempt, capped at
  `max_delay`** - `base_delay * 2^(attempts - 1)`, so a task that has
  failed many times doesn't end up scheduled implausibly far in the
  future. Checked directly across three consecutive failures (1.0s →
  2.0s → 4.0s) and separately for the cap being respected after many
  more failures.
- **The queue's clock is injectable** (`time_fn`, default
  `time.monotonic`) specifically so retry-delay tests don't need real
  sleeping - a fake clock the test advances manually makes "wait for
  backoff" assertions both fast and deterministic.

## Usage

```python
from task_queue import TaskQueue

q = TaskQueue(base_delay=1.0, max_delay=60.0)
q.submit({"url": "..."}, priority=10, max_retries=4)

task = q.get_next()
if task is not None:
    if call_succeeds(task):
        q.report_success(task)
    else:
        q.report_failure(task)   # requeued with backoff, or dead-lettered if exhausted
```

## Tests

`pytest` (14 tests) plus an end-to-end demo: a simulated webhook-
delivery job processor with mixed priorities and scripted failure
patterns (one job fails twice then succeeds, one succeeds
immediately, one always fails and is dead-lettered), driven entirely
by a manually-advanced fake clock.

- `test_many_equal_priority_tasks_never_raise_a_comparison_error` is
  the direct regression coverage for the sequence-number-prevents-
  Task-comparison decision.
- `test_a_waiting_backed_off_task_does_not_block_a_ready_lower_priority_one`
  is the direct regression coverage for the look-past-backed-off-
  tasks behavior.
- `test_backoff_delay_doubles_with_each_attempt` and
  `test_backoff_delay_is_capped_at_max_delay` are the direct
  regression coverage for the backoff formula.

## Known limitations

- Single-process, in-memory only - no persistence, and no support for
  multiple worker processes safely pulling from the same queue
  concurrently (no locking).
- No jitter added to the backoff delay - every task failing at the
  same moment with the same attempt count gets exactly the same
  retry time, which in a real distributed system could cause a
  "thundering herd" effect this project does not address.
- A task popped by `get_next()` but never reported (neither
  `report_success` nor `report_failure` called) is simply gone from
  the queue - there's no visibility timeout or automatic re-queue for
  an abandoned in-flight task.
