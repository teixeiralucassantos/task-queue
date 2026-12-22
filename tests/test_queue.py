import pytest

from task_queue import TaskQueue


def make_clock(start=0.0):
    clock = [start]

    def time_fn():
        return clock[0]

    return clock, time_fn


class TestPriorityOrdering:
    def test_higher_priority_task_is_dequeued_first(self):
        q = TaskQueue()
        q.submit("low", priority=1)
        q.submit("high", priority=10)
        assert q.get_next().payload == "high"

    def test_equal_priority_tasks_are_dequeued_in_fifo_order(self):
        q = TaskQueue()
        q.submit("first", priority=5)
        q.submit("second", priority=5)
        q.submit("third", priority=5)
        assert [q.get_next().payload for _ in range(3)] == ["first", "second", "third"]

    def test_mixed_priorities_with_ties_resolve_correctly(self):
        q = TaskQueue()
        q.submit("low", priority=1)
        q.submit("high-a", priority=10)
        q.submit("mid", priority=5)
        q.submit("high-b", priority=10)
        order = [q.get_next().payload for _ in range(4)]
        assert order == ["high-a", "high-b", "mid", "low"]

    def test_many_equal_priority_tasks_never_raise_a_comparison_error(self):
        """Without a sequence-number tie-break, heapq would fall back
        to comparing Task objects directly whenever (priority, seq)
        keys tie - and Task has no ordering defined, so that would
        raise TypeError. Submitting a large batch at the same
        priority exercises this directly."""
        q = TaskQueue()
        for i in range(200):
            q.submit(f"task-{i}", priority=1)
        results = [q.get_next().payload for _ in range(200)]
        assert results == [f"task-{i}" for i in range(200)]

    def test_empty_queue_returns_none(self):
        q = TaskQueue()
        assert q.get_next() is None


class TestRetryAndBackoff:
    def test_failed_task_is_not_immediately_available_again(self):
        clock, time_fn = make_clock()
        q = TaskQueue(base_delay=1.0, time_fn=time_fn)
        q.submit("x")
        task = q.get_next()
        q.report_failure(task)
        assert q.get_next() is None

    def test_failed_task_becomes_available_after_its_backoff_delay(self):
        clock, time_fn = make_clock()
        q = TaskQueue(base_delay=1.0, time_fn=time_fn)
        q.submit("x")
        task = q.get_next()
        q.report_failure(task)
        clock[0] = 1.0
        assert q.get_next() is not None

    def test_backoff_delay_doubles_with_each_attempt(self):
        clock, time_fn = make_clock()
        q = TaskQueue(base_delay=1.0, max_delay=1000.0, time_fn=time_fn)
        q.submit("x", max_retries=10)

        task = q.get_next()
        q.report_failure(task)
        first_delay = task.next_ready_at - clock[0]
        assert first_delay == 1.0

        clock[0] = task.next_ready_at
        task = q.get_next()
        q.report_failure(task)
        second_delay = task.next_ready_at - clock[0]
        assert second_delay == 2.0

        clock[0] = task.next_ready_at
        task = q.get_next()
        q.report_failure(task)
        third_delay = task.next_ready_at - clock[0]
        assert third_delay == 4.0

    def test_backoff_delay_is_capped_at_max_delay(self):
        clock, time_fn = make_clock()
        q = TaskQueue(base_delay=1.0, max_delay=5.0, time_fn=time_fn)
        q.submit("x", max_retries=20)
        task = None
        for _ in range(6):
            task = q.get_next()
            q.report_failure(task)
            delay = task.next_ready_at - clock[0]
            clock[0] = task.next_ready_at
        assert delay <= 5.0

    def test_task_moves_to_dead_letter_after_exhausting_retries(self):
        clock, time_fn = make_clock()
        q = TaskQueue(base_delay=0.1, time_fn=time_fn)
        task_ref = q.submit("doomed", max_retries=2)

        for _ in range(2):
            task = q.get_next()
            q.report_failure(task)
            clock[0] = task.next_ready_at

        assert task_ref.status == "dead_letter"
        assert task_ref in q.dead_letters
        assert len(q) == 0

    def test_a_dead_lettered_task_is_never_returned_by_get_next_again(self):
        clock, time_fn = make_clock()
        q = TaskQueue(base_delay=0.1, time_fn=time_fn)
        q.submit("doomed", max_retries=1)

        task = q.get_next()
        q.report_failure(task)
        assert task.status == "dead_letter"

        clock[0] += 1000  # move far into the future, just in case
        assert q.get_next() is None

    def test_report_success_marks_the_task_succeeded_and_it_is_not_requeued(self):
        q = TaskQueue()
        q.submit("x")
        task = q.get_next()
        q.report_success(task)
        assert task.status == "succeeded"
        assert q.get_next() is None


class TestQueueMixedWithBackoff:
    def test_a_waiting_backed_off_task_does_not_block_a_ready_lower_priority_one(self):
        """A task still in backoff must not prevent other, genuinely
        ready tasks from being returned - get_next() has to look past
        it, not just check the single top-of-heap entry."""
        clock, time_fn = make_clock()
        q = TaskQueue(base_delay=100.0, time_fn=time_fn)
        q.submit("backed-off-high-priority", priority=10, max_retries=5)
        high_task = q.get_next()
        q.report_failure(high_task)  # now waiting 100s

        q.submit("ready-low-priority", priority=1)
        next_task = q.get_next()
        assert next_task.payload == "ready-low-priority"

    def test_the_waiting_task_is_still_in_the_queue_and_returns_once_ready(self):
        clock, time_fn = make_clock()
        q = TaskQueue(base_delay=10.0, time_fn=time_fn)
        q.submit("x", max_retries=5)
        task = q.get_next()
        q.report_failure(task)

        q.submit("y", priority=-5)
        assert q.get_next().payload == "y"

        clock[0] = task.next_ready_at
        assert q.get_next().payload == "x"
