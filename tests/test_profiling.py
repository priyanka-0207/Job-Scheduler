import pytest
from _testjobs import allocate, burn_cpu, echo, sleep_for, unpicklable_result

from jobsched import Job, Scheduler, Status
from jobsched.notebook import status_html


def test_cpu_and_wall_time_are_measured():
    s = Scheduler(workers=2, profile_memory=False)
    s.add(Job("cpu", burn_cpu, args=(3_000_000,)))
    s.add(Job("idle", sleep_for, args=(0.3,)))
    r = s.run().records
    assert r["cpu"].cpu_s > 0.05
    assert r["idle"].wall_s >= 0.3
    assert r["idle"].cpu_s < 0.1


def test_peak_memory_is_measured():
    s = Scheduler(workers=1, profile_memory=True)
    s.add(Job("alloc", allocate, args=(20,)))
    rec = s.run().records["alloc"]
    assert rec.peak_mem_bytes >= 20 * 1024 * 1024


def test_cprofile_is_kept_for_the_slowest_job(tmp_path):
    s = Scheduler(workers=2, cprofile=True, profile_memory=False)
    s.add(Job("short", burn_cpu, args=(10_000,)))
    s.add(Job("long", burn_cpu, args=(3_000_000,)))
    report = s.run()
    assert report.slowest_job_id == "long"
    stats = report.slowest_profile_stats()
    assert any(func[2] == "burn_cpu" for func in stats.stats)
    path = report.save_slowest_profile(str(tmp_path / "slowest.prof"))
    assert (tmp_path / "slowest.prof").stat().st_size > 0
    assert path.endswith("slowest.prof")


def test_lambda_is_rejected_when_added():
    s = Scheduler(workers=1)
    with pytest.raises(TypeError, match="picklable"):
        s.add(Job("bad", lambda: 1))


def test_unpicklable_result_becomes_a_job_error():
    s = Scheduler(workers=1, profile_memory=False)
    s.add(Job("bad_result", unpicklable_result))
    rec = s.run().records["bad_result"]
    assert rec.status == Status.FAILED
    assert "could not be pickled" in rec.error


def test_background_run_and_status_html():
    s = Scheduler(workers=2, profile_memory=False)
    s.add(Job("a", sleep_for, args=(0.3,)))
    s.add(Job("b", echo, args=(1,), deps=("a",)))
    s.start()
    report = s.wait(timeout=30)
    assert report.ok
    page = status_html(s.snapshot())
    assert "2 jobs" in page
    assert "success: 2" in page
    assert ">a<" in page and ">b<" in page
