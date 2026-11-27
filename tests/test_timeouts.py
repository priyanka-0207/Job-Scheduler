import time

from _testjobs import echo, sleep_for, slow_first_attempt

from jobsched import Job, Scheduler, Status


def test_hung_job_is_killed_and_siblings_finish():
    s = Scheduler(workers=2, profile_memory=False)
    s.add(Job("hang", sleep_for, args=(30,), timeout=1.0))
    s.add(Job("after_hang", echo, args=(1,), deps=("hang",)))
    s.add(Job("fine", sleep_for, args=(0.1,)))
    t = time.perf_counter()
    report = s.run()
    elapsed = time.perf_counter() - t
    r = report.records
    assert r["hang"].status == Status.FAILED
    assert r["hang"].last.outcome == "timeout"
    assert "TimeoutError" in r["hang"].error
    assert r["after_hang"].status == Status.UPSTREAM_FAILED
    assert r["fine"].status == Status.SUCCESS
    assert elapsed < 10


def test_timeout_counts_as_a_failed_attempt_and_is_retried(tmp_path):
    s = Scheduler(workers=1, backoff_base=0.05, profile_memory=False)
    s.add(Job("slow_once", slow_first_attempt, args=(str(tmp_path / "n"), 30), timeout=1.0, retries=1))
    rec = s.run().records["slow_once"]
    assert rec.status == Status.SUCCESS
    assert [a.outcome for a in rec.attempts] == ["timeout", "success"]
    assert rec.attempts[0].worker_pid != rec.attempts[1].worker_pid


def test_timeout_clock_excludes_worker_startup():
    s = Scheduler(workers=1, profile_memory=False)
    s.add(Job("quick", sleep_for, args=(0.2,), timeout=0.6))
    assert s.run().records["quick"].status == Status.SUCCESS
