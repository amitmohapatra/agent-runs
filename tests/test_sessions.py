"""Conversation sessions: one row per conversation, written in the transaction that ends a run,
read by key, kept by the orphan sweep while listed, deleted with the conversation's last run.

Every test runs against the real PostgreSQL: the races (two finishes for one conversation)
and the transaction (a database error inside the finish) cannot be shown on a stand-in."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import pytest
import zstandard
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, select, text, update
from sqlalchemy.exc import OperationalError
from trellis.contracts.ids import now
from trellis.runs import (
    ConversationSession,
    RunsClient,
    SessionNotWritten,
    SessionWrite,
)
from trellis.runs import ValidationError as SDKValidationError
from trellis.runs.payloads import SESSION_MISS, PayloadRef, encode, ref_of

from agent_runs.blob.payloads import ORPHAN_AGE, PayloadStore
from agent_runs.config.constants import MAX_PAYLOAD_DECODED_BYTES
from agent_runs.config.settings import LimitsSettings
from agent_runs.store.sessions import SessionStore
from agent_runs.store.tables import ConversationSessionRow, PayloadBlobRow
from agent_runs.ticker import Ticker
from tests.conftest import sender, started

KEY = "thread:t1/agent:triage"


async def _run(client: AsyncClient, key: str | None = KEY, **over: Any) -> str:
    body = started(**over) if key is None else started(concurrency_key=key, **over)
    created = await client.post("/v1/runs", json=body)
    assert created.status_code == 201, created.text
    return created.json()["run_id"]


async def _segment(
    client: AsyncClient, run_id: str, value: Any, worker: str | None = None
) -> dict[str, Any]:
    """A segment uploaded for the run, as a worker uploads one: its reference."""
    params = None if worker is None else {"worker_id": worker}
    put = await client.post(f"/v1/runs/{run_id}/payloads", content=encode(value), params=params)
    assert put.status_code in (200, 201), put.text
    return put.json()


async def _finish(
    client: AsyncClient,
    run_id: str,
    base: int,
    segments: list[dict[str, Any]],
    params: dict[str, str] | None = None,
    **over: Any,
) -> Any:
    """A finish carrying a session (``SUCCESS`` unless ``over`` says ``status``)."""
    session = {"base_version": base, "segments": segments}
    body = {"status": "SUCCESS", "session": session, **over}
    return await client.post(f"/v1/runs/{run_id}/finish", json=body, params=params)


async def _stored(
    app: Any, key: str = KEY, tenant: str = "acme", agent: str = "triage"
) -> ConversationSessionRow | None:
    async with app.state.sessions() as db:
        return await db.get(ConversationSessionRow, (tenant, agent, key))


# ------------------------------------------------------------------ writing
async def test_a_first_write_then_a_second_turn_replaces_the_list(
    app: Any, client: AsyncClient
) -> None:
    first = await _run(client)
    snapshot = await _segment(client, first, {"messages": ["hi"]})
    answer = await _finish(client, first, 0, [snapshot], output={"said": "hello"})
    assert answer.status_code == 200, answer.text
    assert answer.json()["status"] == "SUCCESS"
    assert answer.json()["session"] == {
        "written": True,
        "version": 1,
        "reason": None,
        "detail": None,
    }
    row = await _stored(app)
    assert row is not None and row.version == 1 and row.written_by_run == first
    assert row.segments == [snapshot]

    second = await _run(client)
    delta = await _segment(client, second, {"messages": ["hi", "again"]})
    answer = await _finish(client, second, 1, [snapshot, delta])
    assert answer.json()["session"]["written"] is True
    assert answer.json()["session"]["version"] == 2
    row = await _stored(app)
    assert row is not None and row.version == 2 and row.written_by_run == second
    assert row.segments == [snapshot, delta], "the list given, stored as given"

    third = await _run(client)
    whole = await _segment(client, third, {"messages": ["hi", "again", "bye"]})
    answer = await _finish(client, third, 2, [whole])
    assert answer.json()["session"]["version"] == 3
    row = await _stored(app)
    assert row is not None and row.segments == [whole], "replaced, never merged"


@pytest.mark.parametrize("status", ["ERROR", "TIMEOUT", "CANCELLED", "PARTIAL", "REJECTED"])
async def test_every_ending_writes_its_session(app: Any, client: AsyncClient, status: str) -> None:
    """A turn that failed, timed out or was cancelled writes what it had started too."""
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"started": "the order", "done": False})
    error = {"code": "Failed", "category": "TOOL", "message": "the ERP refused"}
    extra = {"error": error} if status in ("ERROR", "TIMEOUT", "REJECTED") else {}
    answer = await _finish(client, run_id, 0, [segment], status=status, **extra)
    assert answer.status_code == 200, answer.text
    assert answer.json()["status"] == status
    assert answer.json()["session"]["written"] is True
    row = await _stored(app)
    assert row is not None and row.version == 1 and row.segments == [segment]


async def test_a_worker_asked_to_cancel_writes_its_session_on_its_cancelled_finish(
    app: Any, client: AsyncClient
) -> None:
    queued = await client.post("/v1/runs", json={**started(concurrency_key=KEY), "queue": True})
    run_id = queued.json()["run_id"]
    claim = {"worker_id": "w1", "agent_ids": ["triage"]}
    assert (await client.post("/v1/runs/claim", json=claim)).status_code == 200
    segment = await _segment(client, run_id, {"started": "x"}, "w1")
    assert (await client.post(f"/v1/runs/{run_id}/cancel", json={})).status_code == 200
    beat = await client.post(f"/v1/runs/{run_id}/heartbeat", json={"worker_id": "w1"})
    assert beat.json()["cancel_requested"] is True
    answer = await _finish(
        client, run_id, 0, [segment], status="CANCELLED", params={"worker_id": "w1"}
    )
    assert answer.status_code == 200, answer.text
    assert answer.json()["session"]["written"] is True


async def test_a_stale_writer_ends_its_run_and_leaves_the_session(
    app: Any, client: AsyncClient
) -> None:
    first = await _run(client)
    snapshot = await _segment(client, first, {"messages": ["a"]})
    await _finish(client, first, 0, [snapshot])
    late = await _run(client)
    other = await _segment(client, late, {"messages": ["b"]})
    for base in (0, 2, 5):
        run_id = late if base == 0 else await _run(client)
        answer = await _finish(client, run_id, base, [other])
        assert answer.status_code == 200, answer.text
        assert answer.json()["status"] == "SUCCESS", "the run still ends"
        session = answer.json()["session"]
        assert session["written"] is False and session["version"] == 1
        assert session["reason"] == SessionNotWritten.STALE.value
        assert "version 1" in session["detail"]
    row = await _stored(app)
    assert row is not None and row.version == 1 and row.segments == [snapshot]
    assert row.written_by_run == first


async def test_no_session_and_a_base_version_is_stale(app: Any, client: AsyncClient) -> None:
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    session = (await _finish(client, run_id, 3, [segment])).json()["session"]
    assert session["written"] is False and session["version"] is None
    assert session["reason"] == "stale"
    assert await _stored(app) is None


async def test_two_finishes_racing_for_one_conversation_apply_exactly_once(
    app: Any, client: AsyncClient
) -> None:
    """Each finish its own request, its own connection and transaction: the first insert (or
    update) wins, the other waits for its commit, then finds the row moved on."""
    for base in (0, 1):
        runs = [await _run(client) for _ in range(2)]
        refs = [await _segment(client, r, {"turn": r, "base": base}) for r in runs]
        clients = [
            AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://runs",
                headers={"X-Api-Key": "dev-key"},
            )
            for _ in runs
        ]
        answers = await asyncio.gather(
            *(_finish(c, r, base, [ref]) for c, r, ref in zip(clients, runs, refs, strict=True))
        )
        for c in clients:
            await c.aclose()
        assert [a.status_code for a in answers] == [200, 200]
        assert all(a.json()["status"] == "SUCCESS" for a in answers)
        outcomes = [a.json()["session"] for a in answers]
        assert sorted(o["written"] for o in outcomes) == [False, True]
        winner = runs[[o["written"] for o in outcomes].index(True)]
        loser = next(o for o in outcomes if not o["written"])
        assert loser["reason"] == "stale" and loser["version"] == base + 1
        row = await _stored(app)
        assert row is not None and row.version == base + 1 and row.written_by_run == winner


async def test_a_database_error_in_the_session_write_commits_neither(
    app: Any, client: AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    written = SessionStore.write

    async def write_then_fail(self: SessionStore, *args: Any, **kwargs: Any) -> Any:
        await written(self, *args, **kwargs)  # the row is written in the transaction...
        raise OperationalError("UPDATE conversation_sessions", {}, Exception("lost"))

    monkeypatch.setattr(SessionStore, "write", write_then_fail)
    answer = await _finish(client, run_id, 0, [segment])
    assert answer.status_code == 503, answer.text
    assert (await client.get(f"/v1/runs/{run_id}")).json()["status"] == "RUNNING"
    assert await _stored(app) is None, "...and rolled back with the run's ending"
    monkeypatch.undo()
    answer = await _finish(client, run_id, 0, [segment])
    assert answer.json()["session"]["written"] is True, "the retry applies both"


async def test_a_finish_without_a_session_answers_exactly_the_record(
    app: Any, client: AsyncClient
) -> None:
    run_id = await _run(client)
    answer = await client.post(f"/v1/runs/{run_id}/finish", json={"status": "SUCCESS"})
    assert "session" not in answer.json()
    assert answer.json() == (await client.get(f"/v1/runs/{run_id}")).json()
    assert await _stored(app) is None


async def test_a_repeated_finish_answers_what_its_first_did(app: Any, client: AsyncClient) -> None:
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    assert (await _finish(client, run_id, 0, [segment])).json()["session"]["written"]
    again = (await _finish(client, run_id, 0, [segment])).json()["session"]
    assert again == {"written": True, "version": 1, "reason": None, "detail": None}
    row = await _stored(app)
    assert row is not None and row.version == 1


async def test_a_run_another_party_ended_writes_nothing(app: Any, client: AsyncClient) -> None:
    """A run kept in its caller's process, cancelled by someone else: the caller's late
    CANCELLED finish is a repeat of the ending and writes no session (``already_ended``)."""
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    assert (await client.post(f"/v1/runs/{run_id}/cancel", json={})).json()["status"] == (
        "CANCELLED"
    )
    answer = await _finish(client, run_id, 0, [segment], status="CANCELLED")
    assert answer.status_code == 200, answer.text
    session = answer.json()["session"]
    assert session["written"] is False and session["reason"] == "already_ended"
    assert await _stored(app) is None


async def test_a_requeued_run_writes_no_session(app: Any, client: AsyncClient) -> None:
    queued = await client.post("/v1/runs", json={**started(concurrency_key=KEY), "queue": True})
    run_id = queued.json()["run_id"]
    await client.post("/v1/runs/claim", json={"worker_id": "w1", "agent_ids": ["triage"]})
    segment = await _segment(client, run_id, {"a": 1}, "w1")
    error = {"code": "Flaky", "category": "TOOL", "message": "timeout", "retryable": True}
    answer = await _finish(
        client, run_id, 0, [segment], status="ERROR", error=error, params={"worker_id": "w1"}
    )
    assert answer.json()["status"] == "QUEUED"
    assert answer.json()["session"]["reason"] == "run_not_ended"
    again = await _finish(  # the worker never saw the answer, and repeats its finish
        client, run_id, 0, [segment], status="ERROR", error=error, params={"worker_id": "w1"}
    )
    assert again.json()["status"] == "QUEUED"
    assert again.json()["session"]["reason"] == "run_not_ended"
    assert await _stored(app) is None


async def test_two_agents_on_one_conversation_keep_two_sessions(
    app: Any, client: AsyncClient
) -> None:
    """The conversation key is the user's thread; each agent in it has its own session."""
    triage = await _run(client)
    billing = await _run(client, agent_id="billing")
    mine = await _segment(client, triage, {"agent": "triage"})
    theirs = await _segment(client, billing, {"agent": "billing"})
    assert (await _finish(client, triage, 0, [mine])).json()["session"]["version"] == 1
    assert (await _finish(client, billing, 0, [theirs])).json()["session"]["version"] == 1
    first, second = await _stored(app), await _stored(app, agent="billing")
    assert first is not None and first.segments == [mine]
    assert second is not None and second.segments == [theirs]
    got = await client.get("/v1/sessions/billing/thread%3At1%2Fagent%3Atriage")
    assert got.json()["agent_id"] == "billing" and got.json()["written_by_run"] == billing
    assert (await client.get("/v1/sessions/other/thread%3At1%2Fagent%3Atriage")).status_code == 404


async def test_a_repeat_answers_written_even_after_a_later_run_wrote(
    app: Any, client: AsyncClient
) -> None:
    """The outcome is kept on the run, not derived from the row's ``written_by_run``."""
    first = await _run(client)
    one = await _segment(client, first, {"turn": 1})
    await _finish(client, first, 0, [one])
    second = await _run(client)
    two = await _segment(client, second, {"turn": 2})
    assert (await _finish(client, second, 1, [two])).json()["session"]["version"] == 2
    again = (await _finish(client, first, 0, [one])).json()["session"]
    assert again == {"written": True, "version": 1, "reason": None, "detail": None}
    row = await _stored(app)
    assert row is not None and row.version == 2 and row.written_by_run == second


# ------------------------------------------------------------------ refusals
async def test_segments_too_large_together_are_refused_and_the_run_ends(
    app: Any, client: AsyncClient
) -> None:
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    async with app.state.sessions() as db:  # one object at just over half the bound
        await db.execute(
            update(PayloadBlobRow)
            .where(PayloadBlobRow.key == segment["ref"])
            .values(decoded_size=MAX_PAYLOAD_DECODED_BYTES // 2 + 1)
        )
        await db.commit()
    answer = await _finish(client, run_id, 0, [segment, segment])
    assert answer.json()["status"] == "SUCCESS"
    session = answer.json()["session"]
    assert session["written"] is False and session["reason"] == "too_large"
    assert str(MAX_PAYLOAD_DECODED_BYTES) in session["detail"]
    assert await _stored(app) is None


async def test_an_object_registered_without_its_decoded_size_is_read_for_it(
    app: Any, client: AsyncClient
) -> None:
    """An object registered before the size was kept: its header is read from the store."""
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    async with app.state.sessions() as db:
        kept = await db.scalar(
            select(PayloadBlobRow.decoded_size).where(PayloadBlobRow.key == segment["ref"])
        )
        assert kept == len(b'{"a":1}'), "registered with what it decompresses to"
        await db.execute(
            update(PayloadBlobRow)
            .where(PayloadBlobRow.key == segment["ref"])
            .values(decoded_size=None)
        )
        await db.commit()
    assert (await _finish(client, run_id, 0, [segment])).json()["session"]["written"]


async def test_an_empty_list_is_a_session_too(app: Any, client: AsyncClient) -> None:
    run_id = await _run(client)
    assert (await _finish(client, run_id, 0, [])).json()["session"]["written"] is True
    row = await _stored(app)
    assert row is not None and row.segments == []


async def test_an_old_object_whose_header_cannot_be_read_is_refused(
    app: Any, client: AsyncClient, blobs: Any
) -> None:
    """Registered before decoded sizes were kept: one gone from the store, and one whose
    header does not say what it decompresses to, are each an unknown reference."""
    payloads: PayloadStore = app.state.payloads
    silent = zstandard.ZstdCompressor(write_content_size=False).compress(b'{"a":1}')
    unsized = await payloads.put_encoded("acme", silent)
    gone = await payloads.put("acme", {"gone": True})
    await blobs.delete(gone.ref)
    async with app.state.sessions() as db:
        await db.execute(
            update(PayloadBlobRow)
            .where(PayloadBlobRow.key.in_([unsized.ref, gone.ref]))
            .values(decoded_size=None)
        )
        await db.commit()
    for ref in (unsized, gone):
        run_id = await _run(client)
        session = (await _finish(client, run_id, 0, [ref.model_dump(mode="json")])).json()
        assert session["status"] == "SUCCESS"
        assert session["session"]["reason"] == "unknown_reference", session
    assert await _stored(app) is None


async def test_a_store_that_does_not_answer_ends_nothing(
    app: Any, client: AsyncClient, blobs: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An old object's header must be read and the store is down: retryable, and neither the
    run's end nor the session is committed."""
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    async with app.state.sessions() as db:
        await db.execute(
            update(PayloadBlobRow)
            .where(PayloadBlobRow.key == segment["ref"])
            .values(decoded_size=None)
        )
        await db.commit()

    def unreachable(key: str) -> Any:
        raise OSError("no route to the store")

    monkeypatch.setattr(blobs, "chunks", unreachable)
    answer = await _finish(client, run_id, 0, [segment])
    assert answer.status_code == 503, answer.text
    assert (await client.get(f"/v1/runs/{run_id}")).json()["status"] == "RUNNING"
    assert await _stored(app) is None


async def test_an_unknown_reference_is_refused_and_the_run_ends(
    app: Any, client: AsyncClient
) -> None:
    run_id = await _run(client)
    stored = await _segment(client, run_id, {"a": 1})
    never = ref_of("acme", encode({"never": "uploaded"})).model_dump(mode="json")
    foreign = ref_of("globex", encode({"a": 1})).model_dump(mode="json")
    resized = {**stored, "size": stored["size"] + 1}
    for refs in ([stored, never], [foreign], [resized]):
        run_id = await _run(client)
        answer = await _finish(client, run_id, 0, refs)
        assert answer.json()["status"] == "SUCCESS"
        session = answer.json()["session"]
        assert session["written"] is False and session["reason"] == "unknown_reference"
    assert await _stored(app) is None


async def test_another_tenants_object_is_unknown_even_when_stored(
    app: Any, client: AsyncClient, other_tenant: AsyncClient
) -> None:
    theirs = await _run(other_tenant, tenant_id="globex")
    segment = await _segment(other_tenant, theirs, {"secret": 1})
    run_id = await _run(client)
    session = (await _finish(client, run_id, 0, [segment])).json()["session"]
    assert session["reason"] == "unknown_reference"


async def test_a_run_with_no_concurrency_key_cannot_write_a_session(
    app: Any, client: AsyncClient
) -> None:
    run_id = await _run(client, key=None)
    segment = await _segment(client, run_id, {"a": 1})
    answer = await _finish(client, run_id, 0, [segment])
    assert answer.status_code == 422, answer.text
    assert "concurrency_key" in answer.json()["detail"]
    assert (await client.get(f"/v1/runs/{run_id}")).json()["status"] == "RUNNING"


# ------------------------------------------------------------------ reading
async def test_a_session_is_read_by_its_key_and_only_by_its_tenant(
    app: Any, client: AsyncClient, other_tenant: AsyncClient
) -> None:
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    await _finish(client, run_id, 0, [segment])
    got = await client.get("/v1/sessions/triage/thread%3At1%2Fagent%3Atriage")
    assert got.status_code == 200, got.text
    session = ConversationSession.model_validate(got.json())
    assert (session.key, session.version, session.written_by_run) == (KEY, 1, run_id)
    assert session.segments == [PayloadRef.model_validate(segment)]

    missing = await client.get("/v1/sessions/triage/thread%3Anone")
    assert missing.status_code == 404
    assert missing.json()["details"] == {SESSION_MISS: "thread:none"}
    theirs = await other_tenant.get("/v1/sessions/triage/thread%3At1%2Fagent%3Atriage")
    assert theirs.status_code == 404, "another tenant's session is never answered"


# ------------------------------------------------------------------ the orphan sweep
async def _age(app: Any, keys: list[str], by: timedelta) -> None:
    async with app.state.sessions() as db:
        await db.execute(
            update(PayloadBlobRow).where(PayloadBlobRow.key.in_(keys)).values(touched_at=now() - by)
        )
        await db.commit()


async def _registered(app: Any) -> set[str]:
    async with app.state.sessions() as db:
        return set((await db.scalars(select(PayloadBlobRow.key))).all())


async def test_the_sweep_keeps_what_a_session_lists_and_deletes_what_it_dropped(
    app: Any, client: AsyncClient
) -> None:
    payloads: PayloadStore = app.state.payloads
    first = await _run(client)
    kept = await _segment(client, first, {"snapshot": 1})
    dropped = await _segment(client, first, {"delta": 1})
    await _finish(client, first, 0, [kept, dropped])
    second = await _run(client)
    await _finish(client, second, 1, [kept])  # replaced: ``dropped`` is listed no more
    young = await payloads.put("acme", {"registered": "not yet listed"})
    old = ORPHAN_AGE + timedelta(hours=1)
    await _age(app, [kept["ref"], dropped["ref"]], old)
    assert await payloads.sweep(now=now(), limit=100) == 1
    left = await _registered(app)
    assert kept["ref"] in left, "a listed object is kept past the orphan age"
    assert dropped["ref"] not in left, "an object no longer listed is an orphan"
    assert young.ref in left, "a young object no row refers to yet is never deleted"
    assert await payloads.get(kept) == {"snapshot": 1}


async def _touched(app: Any, key: str) -> Any:
    async with app.state.sessions() as db:
        return await db.scalar(select(PayloadBlobRow.touched_at).where(PayloadBlobRow.key == key))


async def test_an_object_a_new_list_drops_gets_a_days_grace_from_the_drop(
    app: Any, client: AsyncClient
) -> None:
    """One whole snapshot per turn: the replaced one is swept a day after it was replaced,
    not at once because it was uploaded long ago (a reader may still be fetching it)."""
    payloads: PayloadStore = app.state.payloads
    first = await _run(client)
    old = await _segment(client, first, {"snapshot": 1})
    await _finish(client, first, 0, [old])
    await _age(app, [old["ref"]], timedelta(days=3))  # uploaded long ago, listed since
    second = await _run(client)
    new = await _segment(client, second, {"snapshot": 2})
    await _finish(client, second, 1, [new])
    assert await payloads.sweep(now=now(), limit=100) == 0, "dropped just now: kept a day"
    assert await payloads.sweep(now=now() + ORPHAN_AGE + timedelta(minutes=1), limit=100) == 1
    left = await _registered(app)
    assert old["ref"] not in left and new["ref"] in left


async def test_a_sweep_holding_an_object_first_makes_the_finish_refuse_it(
    app: Any, client: AsyncClient, blobs: Any
) -> None:
    """The sweep locked the object (as its FOR UPDATE does) before the finish lists it: the
    finish waits, finds it gone, and refuses it; the run still ends, nothing refers to it."""
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    async with app.state.sessions() as sweep:
        await sweep.execute(
            select(PayloadBlobRow.key).where(PayloadBlobRow.key == segment["ref"]).with_for_update()
        )
        finishing = asyncio.ensure_future(_finish(client, run_id, 0, [segment]))
        await asyncio.sleep(0.5)
        assert not finishing.done(), "the finish waits for the sweep's lock"
        await blobs.delete(segment["ref"])
        await sweep.execute(delete(PayloadBlobRow).where(PayloadBlobRow.key == segment["ref"]))
        await sweep.commit()
    answer = await finishing
    assert answer.json()["status"] == "SUCCESS"
    assert answer.json()["session"]["reason"] == "unknown_reference"
    assert await _stored(app) is None


async def test_a_finish_listing_an_object_first_keeps_it_from_the_sweep(
    app: Any, client: AsyncClient
) -> None:
    """The finish listed (and touched: a row update) an old object, not yet committed: the
    sweep skips it (locked); once committed it is young and listed, and stays."""
    payloads: PayloadStore = app.state.payloads
    run_id = await _run(client)
    segment = await _segment(client, run_id, {"a": 1})
    await _age(app, [segment["ref"]], timedelta(days=3))
    write = SessionWrite(base_version=0, segments=[PayloadRef.model_validate(segment)])
    async with app.state.sessions() as finish:
        outcome = await SessionStore(finish).write(
            ("acme", "triage", KEY), run_id, write, now=now()
        )
        assert outcome.written
        assert await payloads.sweep(now=now(), limit=100) == 0, "locked by the finish: skipped"
        await finish.commit()
    assert await _touched(app, segment["ref"]) > now() - timedelta(minutes=5)
    assert await payloads.sweep(now=now() + 2 * ORPHAN_AGE, limit=100) == 0, "listed: kept"
    assert segment["ref"] in await _registered(app)


async def test_the_sweep_query_uses_the_segments_index(app: Any) -> None:
    async with app.state.engine.begin() as conn:
        await conn.execute(text("SET LOCAL enable_seqscan = off"))
        plan = "\n".join(
            row[0]
            for row in await conn.execute(
                text(
                    "EXPLAIN SELECT 1 FROM conversation_sessions WHERE segments @> "
                    "jsonb_build_array(jsonb_build_object('ref', 'k'::text))"
                )
            )
        )
    assert "ix_conversation_sessions_segments" in plan, plan


# ------------------------------------------------------------------ retention
def _ticker(app: Any, receiver: Any, tmp_path: Any) -> Ticker:
    return Ticker(
        app.state.sessions,
        sender(receiver),
        app.state.blobs,
        heartbeat_path=tmp_path / "beat",
        limits=LimitsSettings(retention_days=30),
    )


async def test_the_session_goes_with_the_conversations_last_run_not_before(
    app: Any, client: AsyncClient, receiver: Any, tmp_path: Any
) -> None:
    older = await _run(client)
    segment = await _segment(client, older, {"a": 1})
    await _finish(client, older, 0, [segment])
    newer = await _run(client)
    await _finish(client, newer, 1, [segment])
    other = await _run(client, key="thread:t2")
    await _finish(client, other, 0, [await _segment(client, other, {"b": 2})])
    billing = await _run(client, agent_id="billing")
    await _finish(client, billing, 0, [await _segment(client, billing, {"c": 3})])
    async with app.state.engine.begin() as conn:  # only the older run is past retention
        await conn.execute(
            text("UPDATE agent_runs SET updated_at = now() - interval '40 days' WHERE run_id = :r"),
            {"r": older},
        )
    ticker = _ticker(app, receiver, tmp_path)
    assert (await ticker.tick(now=now())).runs_purged == 1
    assert await _stored(app) is not None, "a run of the conversation is left"
    async with app.state.engine.begin() as conn:
        await conn.execute(
            text("UPDATE agent_runs SET updated_at = now() - interval '40 days' WHERE run_id = :r"),
            {"r": newer},
        )
    assert (await ticker.tick(now=now())).runs_purged == 1
    assert await _stored(app) is None, "gone with the last run, in the same pass"
    assert await _stored(app, "thread:t2") is not None, "another conversation is untouched"
    assert await _stored(app, agent="billing") is not None, "another agent's run is left"


# ------------------------------------------------------------------ the SDK
@pytest.fixture
async def runs(app: Any) -> Any:
    http = AsyncClient(transport=ASGITransport(app=app), base_url="http://runs")
    async with RunsClient("http://runs", api_key="dev-key", http_client=http) as client:
        yield client
    await http.aclose()


async def test_the_sdk_round_trip(app: Any, client: AsyncClient, runs: RunsClient) -> None:
    from trellis.contracts.runs import RunStatus

    assert await runs.get_session(KEY, agent_id="triage") is None, (
        "no session yet: None, not an error"
    )
    run_id = await _run(client)
    segment = PayloadRef.model_validate(await _segment(client, run_id, {"a": 1}))
    finished = await runs.finish(
        run_id, RunStatus.SUCCESS, session=SessionWrite(base_version=0, segments=[segment])
    )
    assert finished.status is RunStatus.SUCCESS
    assert finished.session is not None and finished.session.written
    session = await runs.get_session(KEY, agent_id="triage")
    assert session is not None and session.version == 1 and session.segments == [segment]
    stale = await runs.finish(
        await _run(client),
        RunStatus.SUCCESS,
        session=SessionWrite(base_version=0, segments=[segment]),
    )
    assert stale.session is not None and stale.session.reason is SessionNotWritten.STALE
    plain = await runs.finish(await _run(client), RunStatus.SUCCESS)
    assert plain.session is None, "an old client's finish: the record alone"
    with pytest.raises(SDKValidationError):
        await runs.finish(
            await _run(client, key=None),
            RunStatus.SUCCESS,
            session=SessionWrite(base_version=0, segments=[segment]),
        )
