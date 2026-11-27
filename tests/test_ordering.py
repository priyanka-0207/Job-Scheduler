from _testjobs import collect, echo, record

from jobsched import Job, Scheduler, Status


def test_every_job_starts_after_its_dependencies_finish():
    s = Scheduler(workers=3, profile_memory=False)
    s.add_all(
        [
            Job("load", echo, args=("raw",)),
            Job("clean", echo, args=("clean",), deps=("load",)),
            Job("features", echo, args=("f",), deps=("clean",)),
            Job("stats", echo, args=("s",), deps=("clean",)),
            Job("other", echo, args=("o",)),
            Job("report", collect, deps=("features", "stats", "other"), pass_upstream=True),
        ]
    )
    report = s.run()
    assert report.ok
    recs = report.records
    for rec in recs.values():
        for d in rec.deps:
            assert recs[d].last.ended <= rec.last.started
    assert report.results["report"] == {"features": "f", "stats": "s", "other": "o"}


def test_priority_decides_order_among_ready_jobs(tmp_path):
    log = tmp_path / "order.txt"
    s = Scheduler(workers=1, profile_memory=False)
    for name, prio in [("low", 1), ("high", 9), ("mid", 5), ("also_low", 1)]:
        s.add(Job(name, record, args=(name, str(log)), priority=prio))
    report = s.run()
    assert report.ok
    assert log.read_text().split() == ["high", "mid", "low", "also_low"]


def test_empty_scheduler_returns_empty_report():
    report = Scheduler(workers=2).run()
    assert report.records == {}
    assert report.ok


def test_statuses_are_terminal_after_run():
    s = Scheduler(workers=2, profile_memory=False)
    s.add(Job("a", echo, args=(1,)))
    s.add(Job("b", echo, args=(2,), deps=("a",)))
    report = s.run()
    assert {r.status for r in report.records.values()} == {Status.SUCCESS}
