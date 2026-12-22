"""A priority task queue with retry and exponential backoff: higher-
priority tasks are dequeued first, a failed task is retried after a
backoff delay that doubles each attempt (capped), and a task that
exhausts its retry budget moves to a dead-letter list instead of
being retried forever.
"""

from __future__ import annotations

import heapq
import itertools
import time
from dataclasses import dataclass, field
from typing import Any, Callable

__all__ = ["Task", "TaskQueue"]


@dataclass
class Task:
    id: int
    payload: Any
    priority: int = 0
    max_retries: int = 3
    attempts: int = 0
    next_ready_at: float = 0.0
    status: str = "pending"  # pending | succeeded | dead_letter


class TaskQueue:
    def __init__(
        self,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        time_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.base_delay = base_delay
        self.max_delay = max_delay
        self._time_fn = time_fn
        self._heap: list[tuple[int, int, Task]] = []
        self._id_counter = itertools.count(1)
        # A strictly increasing sequence number breaks ties between
        # equal priorities deterministically (FIFO within the same
        # priority), and - just as importantly - it also prevents
        # heapq from ever trying to compare two Task objects directly
        # when their (priority, seq) keys happen to tie, which would
        # raise a TypeError since Task has no ordering defined.
        self._seq_counter = itertools.count()
        self.dead_letters: list[Task] = []

    def submit(self, payload: Any, priority: int = 0, max_retries: int = 3) -> Task:
        task = Task(id=next(self._id_counter), payload=payload, priority=priority, max_retries=max_retries)
        self._push(task)
        return task

    def _push(self, task: Task) -> None:
        # Negate priority so the max-priority task sorts first in
        # heapq's min-heap; the sequence number is the tie-break for
        # equal priorities, and it is also compared before `task`
        # ever would be, since Python tuple comparison short-circuits
        # on the first differing element.
        heapq.heappush(self._heap, (-task.priority, next(self._seq_counter), task))

    def get_next(self) -> Task | None:
        """Pops and returns the highest-priority ready task (priority
        descending, then FIFO), skipping over any task still waiting
        out its backoff delay - such a task is pushed back onto the
        heap rather than discarded, so it remains available once
        its delay elapses."""
        deferred: list[tuple[int, int, Task]] = []
        result: Task | None = None

        while self._heap:
            entry = heapq.heappop(self._heap)
            _, _, task = entry
            if task.next_ready_at <= self._time_fn():
                result = task
                break
            deferred.append(entry)

        for entry in deferred:
            heapq.heappush(self._heap, entry)

        return result

    def report_success(self, task: Task) -> None:
        task.status = "succeeded"

    def report_failure(self, task: Task) -> None:
        task.attempts += 1
        if task.attempts >= task.max_retries:
            task.status = "dead_letter"
            self.dead_letters.append(task)
            return

        # Exponential backoff: delay doubles with each attempt,
        # capped at max_delay so a task that has failed many times
        # doesn't end up scheduled impossibly far in the future.
        delay = min(self.base_delay * (2 ** (task.attempts - 1)), self.max_delay)
        task.next_ready_at = self._time_fn() + delay
        self._push(task)

    def __len__(self) -> int:
        return len(self._heap)
