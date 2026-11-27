import pytest
from _testjobs import always_fail, crash_once, echo, fail_until

from jobsched import Job, Scheduler, Status


def test_flaky_job_succeeds_within_its_retry_budget(tmp_path):
    s = Scheduler(workers=1, backoff_base=0.2, profile_memory=False)
    s.add(Job("flaky", fail_until, args=(str(tmp_path / "n"), 2), retries=2))
    report = s.run()
    rec = report.records["flaky"]
    assert rec.status == Status.SUCCESS
    assert rec.result == 3
    assert [a.outcome for a in rec.attempts] == ["error", "error", "success"]


def test_backoff_doubles_between_attempts(tmp_path):
    s = Scheduler(workers=1, backoff_base=0.2, profile_memory=False)
    s.add(Job("flaky", fail_until, args=(str(tmp_path / "n"), 2), retries=2))
    rec = s.run().records["flaky"]
    a1, a2, a3 = rec.attempts
    assert a2.started - a1.ended >= 0.2
    assert a3.started - a2.ended >= 0.4


def test_backoff_is_capped_and_jitter_stays_in_range():
    s = Scheduler(backoff_base=1.0, backoff_max=5.0)
    assert [s.backoff(n) for n in (1, 2, 3, 4, 5)] == [1.0, 2.0, 4.0, 5.0, 5.0]
    j = Scheduler(backoff_base=1.0, backoff_max=5.0, jitter=True, seed=7)
    assert all(0 <= j.backoff(3) <= 4.0 for _ in range(100))


def test_retries_are_bounded_and_downstream_is_skipped():
    s = Scheduler(workers=2, backoff_base=0.05, profile_memory=False)
    s.add(Job("bad", always_fail, retries=2))
    s.add(Job("child", echo, args=(1,), deps=("bad",)))
    s.add(Job("grandchild", echo, args=(2,), deps=("child",)))
    s.add(Job("independent", echo, args=(3,)))
    report = s.run()
    r = report.records
    assert r["bad"].status == Status.FAILED
    assert len(r["bad"].attempts) == 3
    assert "ValueError" in r["bad"].error
    assert r["child"].status == Status.UPSTREAM_FAILED
    assert r["grandchild"].status == Status.UPSTREAM_FAILED
    assert r["child"].attempts == []
    assert r["independent"].status == Status.SUCCESS
    assert not report.ok


def test_worker_crash_is_retried_on_a_fresh_process(tmp_path):
    s = Scheduler(workers=1, backoff_base=0.05, profile_memory=False)
    s.add(Job("crashy", crash_once, args=(str(tmp_path / "n"),), retries=1))
    rec = s.run().records["crashy"]
    assert rec.status == Status.SUCCESS
    first, second = rec.attempts
    assert first.outcome == "worker_died"
    assert "exited with code 3" in first.error
    assert second.worker_pid != first.worker_pid
    assert rec.result == second.worker_pid


def test_negative_retries_rejected():
    with pytest.raises(ValueError):
        Job("x", echo, retries=-1)
