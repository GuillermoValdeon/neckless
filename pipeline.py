"""L3 runtime — the only conductor; actors never import actors.

WriterActor: one connection, one job in flight, a bounded queue.
Backpressure is structural — submit() awaits a full queue, so a fast
adapter cannot outrun the single writer; WAL + synchronous=NORMAL keep
the writer's commit cost sane on real disks.

Error attribution is the Job.done law: every Job carries the future the
pump that enqueued it awaits; the actor sets the result — or the
exception — on that future, so a bad batch poisons nobody else's day.

Concurrency reality of SQLite (the reason this actor exists): one
writer, period. The connection is created once and executed from worker
threads via asyncio.to_thread with check_same_thread=False; the
single-flight invariant (the actor never overlaps two execute_job calls)
is enforced by the actor task structure itself — the queue is the
serializer. Document it loudly, test it, never relax it silently.

The pump is the only component that wires stages together:
records -> verify (pure split) -> Job (accepted + verifier rejects) ->
actor. Verifier rejects ride INTO the writer's transaction, so quarantine
is one sink and accepted rows + rejects + counts commit atomically.
"""
from __future__ import annotations

import asyncio
import sqlite3
from typing import AsyncIterator, Iterable, Mapping

from contracts import Batch, Job, JobResult, Record, Reject, WritePlan
from verifier import verify_batch
import writer


def open_connection(path: str) -> sqlite3.Connection:
    """The connection discipline, in one place:
    * isolation_level=None — explicit transactions only; the writer's
      BEGIN IMMEDIATE / COMMIT / ROLLBACK are the sole tx authority.
    * foreign_keys=ON — the per-connection pragma; SQLite's default OFF
      would silently disarm every FK the plan relies on.
    * WAL + synchronous=NORMAL for file databases (single writer, readers
      not blocked); in-memory test databases skip WAL (not supported)."""
    conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
    conn.execute("PRAGMA foreign_keys=ON")
    if path != ":memory:":
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
    return conn


class WriterActor:
    """Single-writer actor. submit() applies backpressure; the returned
    Job's future carries the result or the exception."""

    def __init__(self, conn: sqlite3.Connection, queue_max: int = 4):
        self._conn = conn
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=queue_max)
        self._task: asyncio.Task | None = None

    async def start(self) -> "WriterActor":
        self._task = asyncio.create_task(self._run())
        return self

    async def submit(self, batch: Batch, plan: WritePlan,
                     verifier_rejects: tuple[Reject, ...] = ()) -> Job:
        job = Job(batch=batch, plan=plan, verifier_rejects=verifier_rejects)
        job.done = asyncio.get_running_loop().create_future()
        await self._queue.put(job)          # backpressure lives here
        return job

    async def submit_and_wait(self, batch: Batch, plan: WritePlan,
                              verifier_rejects: tuple[Reject, ...] = ()) -> JobResult:
        job = await self.submit(batch, plan, verifier_rejects)
        return await job.done

    async def stop(self) -> None:
        await self._queue.put(None)         # sentinel
        if self._task is not None:
            await self._task

    async def _run(self) -> None:
        while True:
            job = await self._queue.get()
            try:
                if job is None:
                    return
                # single flight by construction: one execute_job at a time
                result = await asyncio.to_thread(
                    writer.execute_job, self._conn, job
                )
                job.done.set_result(result)
            except BaseException as e:  # noqa: BLE001 — the future IS the report
                job.done.set_exception(e)
            finally:
                self._queue.task_done()


async def pump(
    record_dicts: Iterable[Mapping],
    plan: WritePlan,
    actor: WriterActor,
    batch_size: int = 500,
    source: str = "",
) -> AsyncIterator[tuple[JobResult, tuple[Reject, ...]]]:
    """Chunk records -> verify (pure) -> Job -> result. Yields
    (job_result, verifier_rejects) per batch; rejects are yielded AND
    persisted (they ride in the Job). provenance stamps the source label
    as plain data — the adapter object never crosses this boundary."""
    chunk: list[Record] = []
    batch_no = 0
    for fields in record_dicts:
        chunk.append(Record(seq=len(chunk), fields=dict(fields),
                            provenance={"source": source}))
        if len(chunk) >= batch_size:
            batch_no += 1
            yield await _run_chunk(chunk, plan, actor, source, batch_no)
            chunk = []
    if chunk:
        batch_no += 1
        yield await _run_chunk(chunk, plan, actor, source, batch_no)


async def _run_chunk(chunk, plan, actor, source, batch_no):
    records = tuple(chunk)
    accepted, rejects = verify_batch(plan, records)
    batch_id = f"{source}#{batch_no}" if source else f"batch#{batch_no}"
    batch = Batch(batch_id=batch_id, plan_id=plan.plan_id, records=accepted)
    result = await actor.submit_and_wait(batch, plan, rejects)
    return result, rejects


__all__ = ["WriterActor", "open_connection", "pump"]