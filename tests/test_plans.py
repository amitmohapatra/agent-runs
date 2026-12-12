"""The plans of the queries on the claim's and the line's hot paths, kept: each is served by
an index (``EXPLAIN`` with sequential scans priced out, so a plan that still scans a table
whole has no index to use). Counts and plans, never time."""

from __future__ import annotations

import re
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import Delete, select, text
from sqlalchemy.dialects import postgresql
from trellis.contracts.ids import now
from trellis.contracts.runs import RunStatus

from agent_runs.domain.runs import ClaimRequest
from agent_runs.store.runs import RunStore, _after_the_line
from agent_runs.store.schedules import ScheduleStore
from agent_runs.store.tables import ResolutionRow
from tests.conftest import SETTINGS, started


async def _plan(db: Any, statement: Any, *, forced: bool = True) -> str:
    """The plan PostgreSQL picks for ``statement`` when an index scan is always cheaper (or,
    not ``forced``, the one it picks on the table as it is)."""
    if forced:
        await db.execute(text("SET LOCAL enable_seqscan = off"))
    sql = statement.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True})
    rows = await db.execute(text(f"EXPLAIN {sql}"))
    return "\n".join(row[0] for row in rows)


def _recording(monkeypatch: pytest.MonkeyPatch, db: Any, method: str) -> list[Any]:
    """Every statement the store passes to ``db.<method>``, run as before: the plan tests
    read the statement the store really runs, not a copy of its SQL."""
    seen: list[Any] = []
    real = getattr(db, method)

    async def recording(statement: Any, *args: Any, **kwargs: Any) -> Any:
        seen.append(statement)
        return await real(statement, *args, **kwargs)

    monkeypatch.setattr(db, method, recording)
    return seen


async def test_placing_a_run_reads_its_keys_line_from_the_index(app) -> None:
    """PERF-10: the latest of a key's running and queued runs is an index scan on
    ``ix_runs_concurrency``, however many runs the tenant keeps."""
    async with app.state.sessions() as db:
        plan = await _plan(db, select(_after_the_line("acme", "thread:1", now())))
    assert "ix_runs_concurrency" in plan and "Seq Scan" not in plan, plan


async def test_a_claim_scans_no_table_whole(app, client) -> None:
    """PERF-9: choosing the next queued run — its key's room, and the place of each run
    holding the key (its answers) — scans neither ``agent_runs`` nor ``run_resolutions``."""
    await client.post("/v1/runs", json=started(queue=True, concurrency_key="thread:1"))
    request = ClaimRequest(worker_id="w1", agent_ids=["triage"], lease_seconds=30)
    async with app.state.sessions() as db:
        plan = await _plan(
            db, RunStore(db, SETTINGS.limits)._next_queued("acme", request, now(), [])
        )
    assert "Seq Scan" not in plan and "ix_run_resolutions_run" in plan, plan


@pytest.mark.parametrize(
    "status", [RunStatus.RUNNING, (RunStatus.QUEUED, RunStatus.RUNNING)], ids=["one", "both"]
)
async def test_listing_a_keys_line_reads_the_index_and_each_place_from_its_answers(
    app, status: Any
) -> None:
    """SEC-R-11 and ARCH-15: a key's running (or queued, or both in one listing) runs are
    listed from ``ix_runs_concurrency`` — not by walking the tenant's runs newest first, here
    4,000 ended turns of the same conversation and others — and each one's ``placed_at`` is
    read from ``ix_run_resolutions_run``."""
    async with app.state.sessions() as db:
        await db.execute(
            text(
                "INSERT INTO agent_runs (run_id, tenant_id, agent_id, status, concurrency_key, "
                "attempt, created_at, updated_at) SELECT 'run_' || n, 'acme', 'triage', "
                "'SUCCESS', 'thread:' || (n % 2), 1, now(), now() "
                "FROM generate_series(1, 4000) AS n"
            )
        )
        await db.commit()
        await db.execute(text("ANALYZE agent_runs"))
        listing = RunStore(db, SETTINGS.limits)._listing(
            "acme", status=status, concurrency_key="thread:1"
        )
        plan = await _plan(db, listing)
    assert "ix_runs_concurrency" in plan and "ix_run_resolutions_run" in plan, plan
    assert "Seq Scan" not in plan, plan


async def test_a_threads_ended_runs_in_one_listing_read_an_index(app) -> None:
    """A conversation's earlier turns, every ending in one listing (``status=SUCCESS,ERROR,…``
    with ``thread_id`` and ``user``), are read from an index, never by scanning the table."""
    endings = [s for s in RunStatus if s.final]
    async with app.state.sessions() as db:
        listing = RunStore(db, SETTINGS.limits)._listing(
            "acme", status=endings, agent_id="chat", thread_id="t1", user="ada"
        )
        plan = await _plan(db, listing)
    assert "Seq Scan" not in plan and "Index" in plan, plan
    assert re.search(r"status\)?::text = ANY|status\)? = ANY|status.* IN ", plan), plan


async def test_a_tenants_claim_reads_its_queue_in_claim_order_from_the_index(app) -> None:
    """PERF-11: a tenant's claim takes the first run of ``ix_runs_queue`` (the tenant's and
    the agent's queued runs, highest priority then oldest) that has room, and stops: nothing
    sorts the queue, whose depth a claim's cost then does not grow with (measured on 100,000
    queued runs of one tenant: 400 ms a claim sorted, 0.1 ms read in order)."""
    async with app.state.sessions() as db:
        await db.execute(
            text(
                "INSERT INTO agent_runs (run_id, tenant_id, agent_id, status, priority, "
                "attempt, queued_at, created_at, updated_at) SELECT 'run_' || n, 'acme', "
                "'triage', 'QUEUED', n % 3, 1, now(), now(), now() "
                "FROM generate_series(1, 4000) AS n"
            )
        )
        await db.commit()
        await db.execute(text("ANALYZE agent_runs"))
        request = ClaimRequest(worker_id="w1", agent_ids=["triage"], lease_seconds=30)
        claim = RunStore(db, SETTINGS.limits)._next_queued("acme", request, now(), [])
        plan = await _plan(db, claim)
        first = (await db.scalars(claim)).one()
    assert "ix_runs_queue" in plan and "Sort" not in plan, plan
    assert first.priority == 2


async def test_the_due_schedule_claim_reads_the_due_index(app, monkeypatch) -> None:
    """The ticker's claim of the most overdue enabled schedule is an index scan on
    ``ix_schedules_due`` (``WHERE enabled``), not a scan of every schedule: its predicate
    must imply the index's, which ``enabled IS true`` does not (here 2,000 schedules, a
    tenth of them paused)."""
    async with app.state.sessions() as db:
        await db.execute(
            text(
                "INSERT INTO agent_schedules (schedule_id, tenant_id, agent_id, name, cadence, "
                "timezone, input_sha256, on_behalf_of, enabled, consecutive_failures, "
                "next_fire_at, created_at, updated_at) SELECT 'sch_' || n, 'acme', 'triage', "
                "'s' || n, '0 * * * *', 'UTC', md5(n::text), 'user:1', n % 10 <> 0, 0, "
                "now() + n * interval '1 minute', now(), now() "
                "FROM generate_series(1, 2000) AS n"
            )
        )
        await db.commit()
        await db.execute(text("ANALYZE agent_schedules"))
        claims = _recording(monkeypatch, db, "scalar")
        await ScheduleStore(db).claim_due(now=now() + timedelta(minutes=5))
        plan = await _plan(db, claims[0])
    assert "ix_schedules_due" in plan and "Seq Scan" not in plan, plan


async def test_purging_a_run_deletes_its_answers_from_an_index(app, monkeypatch) -> None:
    """Retention deletes an ended run's answers by ``run_id`` alone (and the foreign key from
    each deleted run is checked by ``run_id`` alone): the index the delete reads leads with
    ``run_id``, so it reads that run's entries, not all of ``run_resolutions`` (here 8,000
    answers of 2,000 runs). The plan's index name alone does not show it: measured, PostgreSQL
    16 also scans an index led by ``tenant_id`` whole, with ``run_id`` as its condition."""
    async with app.state.sessions() as db:
        await db.execute(
            text(
                "INSERT INTO agent_runs (run_id, tenant_id, agent_id, status, attempt, "
                "created_at, updated_at) SELECT 'run_' || n, 'acme', 'triage', 'SUCCESS', 1, "
                "now(), now() - (n % 2) * interval '30 days' FROM generate_series(1, 2000) AS n"
            )
        )
        await db.execute(
            text(
                "INSERT INTO run_resolutions (resolution_id, run_id, tenant_id, interrupt_id, "
                "decision, interrupt_ref, resolution_ref, attempt, resolved_at, recorded_at) "
                "SELECT 'res_' || n, 'run_' || (n % 2000 + 1), 'acme', 'int_' || n, "
                "'approve', '{}', '{}', 1, now(), now() FROM generate_series(1, 8000) AS n"
            )
        )
        await db.commit()
        await db.execute(text("ANALYZE agent_runs, run_resolutions"))
        statements = _recording(monkeypatch, db, "execute")
        assert await RunStore(db, SETTINGS.limits).purge_ended(
            before=now() - timedelta(days=1), limit=1
        )
        (purge,) = [
            s
            for s in statements
            if isinstance(s, Delete) and s.table.description == ResolutionRow.__tablename__
        ]
        plan = await _plan(db, purge, forced=False)
        # an index scan names its table; a bitmap one's heap scan does
        found = re.search(r"Index Scan (?:using|on) (ix_run_resolutions_\w+)", plan)
        assert found, plan
        index = await db.scalar(
            text("SELECT indexdef FROM pg_indexes WHERE indexname = :name"),
            {"name": found[1]},
        )
    assert "Seq Scan" not in plan, plan
    assert index.split("(", 1)[1].startswith("run_id"), (index, plan)
