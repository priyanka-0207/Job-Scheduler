"""DAG scheduler that runs jobs on a pool of worker processes.

The main process owns all scheduling state. Workers only run one job at a
time and send back a result, so no state is shared between processes and
no locks are needed across them. The single threading.Lock in this file
exists only so a notebook can read a snapshot while the run loop thread
is changing state.
"""

from __future__ import annotations

import heapq
import itertools
import multiprocessing as mp
import multiprocessing.connection as mpc
import os
import pickle
import pstats
import random
import tempfile
import threading
import time
from collections import defaultdict
from dataclasses import dataclass

from .dag import topological_order
from .job import Attempt, Job, JobRecord, Status
from .worker import worker_main


@dataclass
class RunReport:
    records: dict[str, JobRecord]
    elapsed_s: float
    workers: int
    slowest_job_id: str | None = None
    slowest_profile: bytes | None = None

    @property
    def ok(self) -> bool:
        return all(r.status == Status.SUCCESS for r in self.records.values())

    @property
    def results(self) -> dict:
        return {j: r.result for j, r in self.records.items() if r.status == Status.SUCCESS}

    def table(self) -> str:
        head = f"{'job':<16}{'status':<17}{'tries':>6}{'wall s':>9}{'cpu s':>9}{'peak MB':>9}"
        lines = [head, "-" * len(head)]
        for r in self.records.values():
            wall = f"{r.wall_s:.3f}" if r.wall_s is not None else "-"
            cpu = f"{r.cpu_s:.3f}" if r.cpu_s is not None else "-"
            mem = f"{r.peak_mem_bytes / 1e6:.2f}" if r.peak_mem_bytes is not None else "-"
            lines.append(f"{r.job_id:<16}{r.status.value:<17}{len(r.attempts):>6}{wall:>9}{cpu:>9}{mem:>9}")
        return "\n".join(lines)

    def save_slowest_profile(self, path: str) -> str:
        if self.slowest_profile is None:
            raise ValueError("no profile captured; create the Scheduler with cprofile=True")
        with open(path, "wb") as f:
            f.write(self.slowest_profile)
        return path

    def slowest_profile_stats(self) -> pstats.Stats:
        fd, path = tempfile.mkstemp(suffix=".prof")
        os.close(fd)
        try:
            self.save_slowest_profile(path)
            return pstats.Stats(path)
        finally:
            os.remove(path)


@dataclass
class _Worker:
    proc: mp.process.BaseProcess
    conn: mpc.Connection
    ready: bool = False
    job_id: str | None = None
    deadline: float | None = None


class Scheduler:
    def __init__(
        self,
        workers: int | None = None,
        *,
        backoff_base: float = 0.1,
        backoff_max: float = 10.0,
        jitter: bool = False,
        profile_memory: bool = True,
        cprofile: bool = False,
        start_method: str = "spawn",
        seed: int | None = None,
    ):
        self.n_workers = workers or os.cpu_count() or 1
        if self.n_workers < 1:
            raise ValueError("workers must be >= 1")
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self.jitter = jitter
        self.profile_memory = profile_memory
        self.cprofile = cprofile
        self._ctx = mp.get_context(start_method)
        self._rng = random.Random(seed)
        self._jobs: dict[str, Job] = {}
        self._records: dict[str, JobRecord] = {}
        self._lock = threading.Lock()
        self._t0: float | None = None
        self._thread: threading.Thread | None = None
        self._thread_error: BaseException | None = None
        self.report: RunReport | None = None

    def add(self, job: Job) -> Job:
        if job.id in self._jobs:
            raise ValueError(f"duplicate job id {job.id!r}")
        try:
            pickle.dumps((job.fn, job.args, job.kwargs))
        except Exception as e:
            raise TypeError(
                f"job {job.id!r}: the function and its arguments must be picklable to reach a "
                f"worker process. Use a function defined at module level, not a lambda, "
                f"closure or notebook cell. ({e})"
            ) from e
        self._jobs[job.id] = job
        return job

    def add_all(self, jobs) -> None:
        for job in jobs:
            self.add(job)

    def backoff(self, failed_attempts: int) -> float:
        """Delay before the next attempt: base * 2^(n-1), capped, optionally full jitter."""
        delay = min(self.backoff_max, self.backoff_base * (2 ** (failed_attempts - 1)))
        if self.jitter:
            delay = self._rng.uniform(0, delay)
        return delay

    def run(self) -> RunReport:
        return _Run(self).loop()

    def start(self) -> threading.Thread:
        """Run in a background thread so a notebook cell can keep showing status."""
        if self._thread is not None and self._thread.is_alive():
            raise RuntimeError("scheduler is already running")
        self._thread_error = None
        self.report = None

        def target():
            try:
                self.report = self.run()
            except BaseException as e:
                self._thread_error = e

        self._thread = threading.Thread(target=target, name="jobsched-loop", daemon=True)
        self._thread.start()
        return self._thread

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def wait(self, timeout: float | None = None) -> RunReport | None:
        if self._thread is not None:
            self._thread.join(timeout)
        if self._thread_error is not None:
            raise self._thread_error
        return self.report

    def snapshot(self) -> list[dict]:
        with self._lock:
            now = time.perf_counter() - self._t0 if self._t0 is not None else 0.0
            rows = []
            for r in self._records.values():
                a = r.last
                if a is not None and r.status == Status.RUNNING:
                    wall = now - a.started
                else:
                    wall = r.wall_s
                err = r.error.strip().splitlines()[-1] if r.error else ""
                rows.append(
                    {
                        "id": r.job_id,
                        "status": r.status.value,
                        "priority": r.priority,
                        "deps": list(r.deps),
                        "attempts": len(r.attempts),
                        "pid": a.worker_pid if a else None,
                        "wall_s": wall,
                        "cpu_s": r.cpu_s,
                        "peak_mem_bytes": r.peak_mem_bytes,
                        "error": err,
                    }
                )
            return rows


class _Run:
    """State for a single call to Scheduler.run()."""

    def __init__(self, sched: Scheduler):
        self.s = sched
        self.jobs = sched._jobs
        self.order = topological_order({j.id: j.deps for j in self.jobs.values()})
        self.lock = sched._lock
        with self.lock:
            sched._records = {
                jid: JobRecord(jid, priority=self.jobs[jid].priority, deps=self.jobs[jid].deps)
                for jid in self.order
            }
            sched._t0 = time.perf_counter()
        self.records = sched._records
        self.t0 = sched._t0
        self.children: dict[str, list[str]] = defaultdict(list)
        self.waiting_on: dict[str, int] = {}
        for jid in self.order:
            deps = set(self.jobs[jid].deps)
            self.waiting_on[jid] = len(deps)
            for d in deps:
                self.children[d].append(jid)
        self.seq = itertools.count()
        self.ready: list[tuple[int, int, str]] = []
        self.delayed: list[tuple[float, int, str]] = []
        self.unfinished = len(self.order)
        self.pool: list[_Worker] = []
        self.slowest_wall = -1.0
        self.slowest_id: str | None = None
        self.slowest_prof: bytes | None = None
        for jid in self.order:
            if self.waiting_on[jid] == 0:
                self._push_ready(jid)

    def now(self) -> float:
        return time.perf_counter() - self.t0

    def loop(self) -> RunReport:
        try:
            n = min(self.s.n_workers, len(self.order))
            self.pool = [self._spawn() for _ in range(n)]
            while self.unfinished:
                with self.lock:
                    self._promote_due_retries()
                    self._dispatch()
                timeout = self._next_wakeup()
                watched = [w for w in self.pool if w.job_id is not None or not w.ready]
                if watched:
                    objs = [w.conn for w in watched] + [w.proc.sentinel for w in watched]
                    fired = set(mpc.wait(objs, timeout))
                elif timeout is not None:
                    time.sleep(timeout)
                    fired = set()
                else:
                    raise RuntimeError("scheduler stalled: nothing running and nothing to wait for")
                with self.lock:
                    for w in watched:
                        if w.conn in fired or w.proc.sentinel in fired:
                            self._collect(w)
                    self._enforce_timeouts()
        finally:
            self._shutdown()
        return RunReport(
            records=self.records,
            elapsed_s=self.now(),
            workers=len(self.pool),
            slowest_job_id=self.slowest_id,
            slowest_profile=self.slowest_prof,
        )

    def _spawn(self) -> _Worker:
        parent_conn, child_conn = self.s._ctx.Pipe(duplex=True)
        proc = self.s._ctx.Process(target=worker_main, args=(child_conn,), daemon=True)
        proc.start()
        child_conn.close()
        return _Worker(proc=proc, conn=parent_conn)

    def _replace(self, w: _Worker) -> None:
        if w.proc.is_alive():
            w.proc.terminate()
        w.proc.join(5)
        w.conn.close()
        fresh = self._spawn()
        w.proc, w.conn = fresh.proc, fresh.conn
        w.ready, w.job_id, w.deadline = False, None, None

    def _push_ready(self, jid: str) -> None:
        self.records[jid].status = Status.READY
        heapq.heappush(self.ready, (-self.jobs[jid].priority, next(self.seq), jid))

    def _promote_due_retries(self) -> None:
        t = self.now()
        while self.delayed and self.delayed[0][0] <= t:
            _, _, jid = heapq.heappop(self.delayed)
            self.records[jid].next_retry_at = None
            self._push_ready(jid)

    def _dispatch(self) -> None:
        for w in self.pool:
            if not self.ready:
                return
            if not w.ready or w.job_id is not None:
                continue
            _, _, jid = heapq.heappop(self.ready)
            job, rec = self.jobs[jid], self.records[jid]
            kwargs = dict(job.kwargs)
            if job.pass_upstream:
                kwargs["upstream"] = {d: self.records[d].result for d in job.deps}
            att = Attempt(number=len(rec.attempts) + 1, worker_pid=w.proc.pid, started=self.now())
            rec.attempts.append(att)
            rec.status = Status.RUNNING
            w.job_id = jid
            w.deadline = att.started + job.timeout if job.timeout else None
            msg = (jid, att.number, job.fn, job.args, kwargs, self.s.profile_memory, self.s.cprofile)
            try:
                w.conn.send(msg)
            except OSError as e:
                pid = w.proc.pid
                self._replace(w)
                self._fail(jid, "worker_died", f"could not send to worker pid {pid}: {e!r}")

    def _next_wakeup(self) -> float | None:
        times = [w.deadline for w in self.pool if w.deadline is not None]
        if self.delayed:
            times.append(self.delayed[0][0])
        if not times:
            return None
        return max(0.0, min(times) - self.now())

    def _collect(self, w: _Worker) -> None:
        reply = None
        try:
            if w.conn.poll():
                reply = w.conn.recv()
        except (EOFError, OSError):
            reply = None
        except Exception as e:
            reply = ("err", w.job_id, None, f"could not unpickle reply: {e!r}", None, None)

        if not w.ready:
            if reply is not None and reply[0] == "ready":
                w.ready = True
                return
            w.proc.join(5)
            raise RuntimeError(f"worker failed to start (exit code {w.proc.exitcode})")

        jid = w.job_id
        if reply is None:
            pid = w.proc.pid
            w.proc.join(5)
            code = w.proc.exitcode
            self._replace(w)
            self._fail(jid, "worker_died", f"worker pid {pid} exited with code {code} while running the job")
            return

        kind, _, _, payload, stats, prof = reply
        w.job_id, w.deadline = None, None
        att = self.records[jid].last
        if stats:
            att.wall_s = stats["wall_s"]
            att.cpu_s = stats["cpu_s"]
            att.peak_mem_bytes = stats["peak_mem_bytes"]
        if kind == "ok":
            self._succeed(jid, payload, prof)
        else:
            self._fail(jid, "error", payload)

    def _enforce_timeouts(self) -> None:
        t = self.now()
        for w in self.pool:
            if w.job_id is None or w.deadline is None or t < w.deadline:
                continue
            jid = w.job_id
            limit = self.jobs[jid].timeout
            self._replace(w)
            self._fail(jid, "timeout", f"TimeoutError: attempt exceeded {limit}s and its worker was killed")

    def _succeed(self, jid: str, result, prof: bytes | None) -> None:
        rec = self.records[jid]
        att = rec.last
        att.ended = self.now()
        att.outcome = "success"
        rec.status = Status.SUCCESS
        rec.result = result
        rec.error = None
        self.unfinished -= 1
        if prof is not None and att.wall_s is not None and att.wall_s > self.slowest_wall:
            self.slowest_wall, self.slowest_id, self.slowest_prof = att.wall_s, jid, prof
        for c in self.children[jid]:
            self.waiting_on[c] -= 1
            if self.waiting_on[c] == 0 and self.records[c].status == Status.PENDING:
                self._push_ready(c)

    def _fail(self, jid: str, outcome: str, error: str) -> None:
        rec, job = self.records[jid], self.jobs[jid]
        att = rec.last
        att.ended = self.now()
        att.outcome = outcome
        att.error = error
        rec.error = error
        if len(rec.attempts) <= job.retries:
            delay = self.s.backoff(len(rec.attempts))
            rec.status = Status.RETRY_WAIT
            rec.next_retry_at = att.ended + delay
            heapq.heappush(self.delayed, (rec.next_retry_at, next(self.seq), jid))
            return
        rec.status = Status.FAILED
        self.unfinished -= 1
        stack = list(self.children[jid])
        while stack:
            c = stack.pop()
            crec = self.records[c]
            if crec.status != Status.PENDING:
                continue
            crec.status = Status.UPSTREAM_FAILED
            crec.error = f"skipped because dependency {jid!r} failed"
            self.unfinished -= 1
            stack.extend(self.children[c])

    def _shutdown(self) -> None:
        for w in self.pool:
            try:
                if w.job_id is None and w.proc.is_alive():
                    w.conn.send(None)
            except OSError:
                pass
        for w in self.pool:
            w.proc.join(2)
            if w.proc.is_alive():
                w.proc.terminate()
                w.proc.join(2)
            w.conn.close()
