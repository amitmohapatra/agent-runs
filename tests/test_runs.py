"""The run lifecycle over HTTP: the contracts' records, the one state machine, and the
failures a run service has to survive (a repeated start, a double answer, a worker finishing
what a person cancelled, one tenant reaching for another's work)."""

from __future__ import annotations

import asyncio
import re
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from trellis.contracts.runs import RunStart

from agent_runs.store.runs import RunStore
from tests.conftest import (
    SETTINGS,
    interrupt,
    pause,
    paused,
    resolution,
    scheduled,
    started,
)
from tests.test_pagination import every_page, next_url


async def test_a_run_starts_running_and_comes_back_by_id(client) -> None:
    response = await client.post("/v1/runs", json=started(input={"q": "hi"}, workspace_id="ws1"))
    assert response.status_code == 201
    created = response.json()
    assert (created["status"], created["attempt"]) == ("RUNNING", 1)
    assert created["run_id"].startswith("run_"), "the contracts mint the id when none is given"

    fetched = (await client.get(f"/v1/runs/{created['run_id']}")).json()
    assert fetched["input"] == {"q": "hi"}
    assert fetched["workspace_id"] == "ws1"


async def test_the_same_idempotency_key_never_starts_a_second_run(client) -> None:
    body = started(idempotency_key="sched-2026-09-21T09:00")
    first = await client.post("/v1/runs", json=body)
    second = await client.post("/v1/runs", json=body)
    assert (first.status_code, second.status_code) == (201, 200)
    assert first.json()["run_id"] == second.json()["run_id"]
    assert len((await client.get("/v1/runs")).json()) == 1


async def test_an_idempotency_key_repeated_with_another_request_is_a_conflict(client) -> None:
    """The key promises one run per request; a different request under it is a client bug,
    surfaced instead of handing back a run that is not what was asked for."""
    body = started(idempotency_key="turn-7", input={"q": "hi"})
    first = await client.post("/v1/runs", json=body)
    assert first.status_code == 201
    replay = await client.post("/v1/runs", json=body)
    assert (replay.status_code, replay.json()["run_id"]) == (200, first.json()["run_id"])

    changed = await client.post("/v1/runs", json={**body, "input": {"q": "bye"}})
    assert (changed.status_code, changed.json()["code"]) == (409, "CONFLICT")
    assert changed.json()["details"] == {"differing": ["input"]}
    queued = await client.post("/v1/runs", json={**body, "queue": True})
    assert queued.json()["details"] == {"differing": ["queue"]}
    assert len((await client.get("/v1/runs")).json()) == 1


async def test_the_same_run_id_is_the_same_run(client) -> None:
    """The harness derives run ids, so a retried turn reopens nothing."""
    first = (await client.post("/v1/runs", json=started(run_id="run_abc"))).json()
    again = await client.post("/v1/runs", json=started(run_id="run_abc", agent_id="other"))
    assert again.status_code == 200
    assert again.json()["agent_id"] == first["agent_id"]


async def test_a_run_id_another_tenant_holds_is_a_conflict_not_a_read(client, other_tenant) -> None:
    await client.post("/v1/runs", json=started(run_id="run_shared"))
    theirs = await other_tenant.post(
        "/v1/runs", json=started(tenant_id="globex", run_id="run_shared")
    )
    assert theirs.status_code == 409
    assert theirs.json()["code"] == "CONFLICT"
    for leak in ("acme", "taken", "exists", "another tenant"):
        assert leak not in theirs.text, leak


async def test_a_known_run_id_under_a_new_idempotency_key_is_the_same_run(
    client, other_tenant
) -> None:
    """Either half of the idempotency promise is enough: a start whose ``run_id`` exists
    answers ``200`` with that run even when it also sends a key nothing has used, and the key
    mints no second run. Another tenant's run id stays a conflict, key or no key."""
    first = (await client.post("/v1/runs", json=started(run_id="run_keyed"))).json()
    again = await client.post(
        "/v1/runs", json=started(run_id="run_keyed", idempotency_key="fresh-key")
    )
    assert again.status_code == 200
    assert again.json()["run_id"] == first["run_id"] and again.json()["idempotency_key"] is None
    assert len((await client.get("/v1/runs")).json()) == 1
    theirs = await other_tenant.post(
        "/v1/runs",
        json=started(tenant_id="globex", run_id="run_keyed", idempotency_key="fresh-key"),
    )
    assert (theirs.status_code, theirs.json()["code"]) == (409, "CONFLICT")


async def test_two_tenants_may_use_the_same_idempotency_key(client, other_tenant) -> None:
    body = started(idempotency_key="nightly")
    mine = (await client.post("/v1/runs", json=body)).json()
    theirs = await other_tenant.post("/v1/runs", json={**body, "tenant_id": "globex"})
    assert theirs.status_code == 201
    assert theirs.json()["run_id"] != mine["run_id"]


async def test_concurrent_starts_on_one_key_make_one_run_and_no_error(app) -> None:
    """The loser of a real race: its insert waits on the winner's uncommitted row and must
    come back with the winner's run once that commits, not with a 500."""
    spec = RunStart(**started(idempotency_key="sched-1"))
    from trellis.contracts.ids import now

    async with app.state.sessions() as winner_db, app.state.sessions() as loser_db:
        winner, created = await RunStore(winner_db, SETTINGS.limits).start(
            spec, queue=False, now=now()
        )
        loser = asyncio.create_task(
            RunStore(loser_db, SETTINGS.limits).start(
                spec.model_copy(update={"run_id": "run_x"}), queue=False, now=now()
            )
        )
        await asyncio.sleep(0.2)
        assert not loser.done(), "the loser must be waiting on the winner's unique key"
        await winner_db.commit()
        lost, created_again = await loser
        await loser_db.commit()

    assert created and not created_again
    assert lost.run_id == winner.run_id
    async with app.state.engine.connect() as conn:
        assert (await conn.scalar(text("SELECT count(*) FROM agent_runs"))) == 1


# ------------------------------------------------------------------ pause and resume


async def test_a_run_pauses_on_a_typed_interrupt_and_lands_in_the_assignees_inbox(client) -> None:
    run = (await client.post("/v1/runs", json=started())).json()
    body = pause(run["run_id"], assignee="role:procurement", ui="table")
    response = await client.post(f"/v1/runs/{run['run_id']}/pause", json=body)
    assert response.status_code == 200, response.text
    record = response.json()
    assert record["status"] == "PAUSED"
    assert record["awaiting"]["assignee"] == "role:procurement"
    assert record["awaiting"]["ui"] == "table"

    inbox = await client.get(
        "/v1/runs", params={"status": "PAUSED", "assignee": "role:procurement"}
    )
    assert [r["run_id"] for r in inbox.json()] == [run["run_id"]]
    elsewhere = await client.get("/v1/runs", params={"status": "PAUSED", "assignee": "user:u1"})
    assert elsewhere.json() == []


async def test_an_interrupt_for_another_run_is_refused(client) -> None:
    run = (await client.post("/v1/runs", json=started())).json()
    other = (await client.post("/v1/runs", json=started())).json()
    refused = await client.post(f"/v1/runs/{run['run_id']}/pause", json=pause(other["run_id"]))
    assert refused.status_code == 422


async def test_an_invalid_interrupt_is_refused_by_the_contract(client) -> None:
    run = (await client.post("/v1/runs", json=started())).json()
    body = {"interrupt": {**interrupt(run["run_id"]), "reason": "CHOICE"}}  # needs options
    assert (await client.post(f"/v1/runs/{run['run_id']}/pause", json=body)).status_code == 422


async def test_resuming_continues_the_run_as_the_next_attempt_with_the_answer_kept(client) -> None:
    run = await paused(client)
    answer = {"approved": True, "note": "within policy"}
    response = await client.post(
        f"/v1/runs/{run['run_id']}/resume",
        json=resolution(run, "ANSWER", answer=answer, reviewer="alice"),
    )
    assert response.status_code == 200, response.text
    resumed = response.json()
    assert (resumed["status"], resumed["attempt"]) == ("RUNNING", 2)
    assert resumed["awaiting"] is None
    assert resumed["last_resolution"]["answer"] == answer
    assert resumed["last_resolution"]["reviewer"] == "alice"


async def test_a_falsy_answer_is_kept(client) -> None:
    run = await paused(client)
    await client.post(
        f"/v1/runs/{run['run_id']}/resume", json=resolution(run, "ANSWER", answer=False)
    )
    stored = (await client.get(f"/v1/runs/{run['run_id']}")).json()
    assert stored["last_resolution"]["answer"] is False


async def test_an_answer_to_another_question_is_a_conflict(client) -> None:
    run = await paused(client)
    wrong = {**resolution(run), "interrupt_id": "int_other"}
    assert (await client.post(f"/v1/runs/{run['run_id']}/resume", json=wrong)).status_code == 409


async def test_a_second_answer_is_a_conflict(client) -> None:
    """Two clicks, one pause: each click is its own resolution, and the second finds nothing
    waiting."""
    run = await paused(client)
    url = f"/v1/runs/{run['run_id']}/resume"
    assert (await client.post(url, json=resolution(run))).status_code == 200
    assert (await client.post(url, json=resolution(run, reviewer="bob"))).status_code == 409


async def test_a_resolution_for_another_run_is_refused(client) -> None:
    run = await paused(client)
    body = {**resolution(run), "run_id": "run_elsewhere"}
    assert (await client.post(f"/v1/runs/{run['run_id']}/resume", json=body)).status_code == 422


async def test_a_cancel_decision_ends_the_run(client) -> None:
    run = await paused(client)
    cancelled = (
        await client.post(f"/v1/runs/{run['run_id']}/resume", json=resolution(run, "CANCEL"))
    ).json()
    assert cancelled["status"] == "CANCELLED"
    assert cancelled["last_resolution"]["decision"] == "CANCEL"


async def test_an_unknown_field_in_a_resolution_is_refused(client) -> None:
    run = await paused(client)
    body = {**resolution(run), "anwser": "yes"}
    assert (await client.post(f"/v1/runs/{run['run_id']}/resume", json=body)).status_code == 422


# ------------------------------------------------------------------ endings


async def test_a_repeated_finish_answers_the_stored_run_and_changes_nothing(client) -> None:
    """The caller that ended a run, ending it the same way again, never saw the first
    answer: it gets the run as stored (the first output), not a 409."""
    run = (await client.post("/v1/runs", json=started())).json()
    rid = run["run_id"]
    first = await client.post(f"/v1/runs/{rid}/finish", json={"status": "SUCCESS", "output": 1})
    assert first.status_code == 200
    again = await client.post(f"/v1/runs/{rid}/finish", json={"status": "SUCCESS", "output": 2})
    assert again.status_code == 200
    assert again.json() == first.json()
    assert (await client.get(f"/v1/runs/{rid}")).json()["output"] == 1


async def test_a_finished_run_cannot_finish_another_way(client) -> None:
    run = (await client.post("/v1/runs", json=started())).json()
    rid = run["run_id"]
    await client.post(f"/v1/runs/{rid}/finish", json={"status": "SUCCESS", "output": 1})
    other = await client.post(f"/v1/runs/{rid}/finish", json={"status": "CANCELLED"})
    assert other.status_code == 409
    assert other.headers["content-type"] == "application/problem+json"
    assert (other.json()["code"], other.json()["retryable"]) == ("CONFLICT", False)
    assert (await client.get(f"/v1/runs/{rid}")).json()["status"] == "SUCCESS"


async def test_a_paused_run_cannot_jump_to_success_but_can_be_cancelled(client) -> None:
    run = await paused(client)
    rid = run["run_id"]
    assert (
        await client.post(f"/v1/runs/{rid}/finish", json={"status": "SUCCESS"})
    ).status_code == 409
    cancelled = await client.post(f"/v1/runs/{rid}/finish", json={"status": "CANCELLED"})
    assert cancelled.status_code == 200
    assert cancelled.json()["awaiting"] is None


async def test_a_failure_carries_a_typed_error(client) -> None:
    run = (await client.post("/v1/runs", json=started())).json()
    error = {"code": "ToolFailed", "category": "TOOL", "message": "erp down", "retryable": True}
    ended = (
        await client.post(
            f"/v1/runs/{run['run_id']}/finish", json={"status": "ERROR", "error": error}
        )
    ).json()
    assert ended["error"]["category"] == "TOOL"


async def test_a_failure_an_acp_agent_reported_is_stored_and_read_back(client) -> None:
    """The harness records an ACP agent's failed run (Kimi Code) under its adapter, ``acp``
    (trellis-contracts 0.6.2): the run keeps it as it does every adapter's."""
    run = (await client.post("/v1/runs", json=started())).json()
    error = {"code": "ACPRunError", "category": "UNKNOWN", "message": "exit 3", "source": "acp"}
    finished = await client.post(
        f"/v1/runs/{run['run_id']}/finish", json={"status": "ERROR", "error": error}
    )
    assert finished.status_code == 200 and finished.json()["error"]["source"] == "acp"
    stored = (await client.get(f"/v1/runs/{run['run_id']}")).json()
    assert stored["status"] == "ERROR" and stored["error"]["source"] == "acp"


async def test_an_ending_that_is_not_one_or_a_success_with_an_error_is_refused(client) -> None:
    run = (await client.post("/v1/runs", json=started())).json()
    rid = run["run_id"]
    assert (
        await client.post(f"/v1/runs/{rid}/finish", json={"status": "PAUSED"})
    ).status_code == 422
    # the states a run lives in are not endings either: finish never requeues or restarts it
    for living in ("QUEUED", "RUNNING"):
        refused = await client.post(f"/v1/runs/{rid}/finish", json={"status": living})
        assert (refused.status_code, refused.json()["code"]) == (422, "VALIDATION"), living
    assert (await client.get(f"/v1/runs/{rid}")).json()["status"] == "RUNNING"
    with_error = {"status": "SUCCESS", "error": {"code": "x"}}
    assert (await client.post(f"/v1/runs/{rid}/finish", json=with_error)).status_code == 422


# ------------------------------------------------------------------ reads


async def test_the_listing_is_summaries_and_the_record_is_one_get_away(client) -> None:
    run = (await client.post("/v1/runs", json=started())).json()
    body = pause(run["run_id"], assignee="user:u1")
    assert (await client.post(f"/v1/runs/{run['run_id']}/pause", json=body)).status_code == 200
    [summary] = (await client.get("/v1/runs")).json()
    assert set(summary) == {
        "run_id",
        "agent_id",
        "status",
        "awaiting",
        "assignee",
        "deadline",
        "thread_id",
        "updated_at",
        "placed_at",
    }
    assert summary["status"] == "PAUSED" and summary["assignee"] == "user:u1"
    assert summary["awaiting"]["question"] == "Approve?"
    full = (await client.get(f"/v1/runs/{run['run_id']}")).json()
    assert full["input"] is None and "checkpoint" in full


async def test_there_is_no_lineage_route(client) -> None:
    run = (await client.post("/v1/runs", json=started())).json()
    assert (await client.get(f"/v1/runs/{run['run_id']}/lineage")).status_code in {404, 405}


async def test_children_are_listed_by_parent(client) -> None:
    parent = (await client.post("/v1/runs", json=started())).json()
    child = (await client.post("/v1/runs", json=started(parent_run_id=parent["run_id"]))).json()
    kids = (await client.get("/v1/runs", params={"parent_run_id": parent["run_id"]})).json()
    assert [r["run_id"] for r in kids] == [child["run_id"]]


async def test_an_inbox_of_top_level_runs_leaves_paused_children_out(client) -> None:
    parent = await paused(client)
    child = await paused(client, parent_run_id=parent["run_id"])
    inbox = {"status": "PAUSED", "top_level": "true", "limit": 1}
    first = await client.get("/v1/runs", params=inbox)
    assert [r["run_id"] for r in first.json()] == [parent["run_id"]]
    assert "link" not in first.headers, "the child is not a page further on either"
    every = (await client.get("/v1/runs", params={"status": "PAUSED"})).json()
    assert {r["run_id"] for r in every} == {parent["run_id"], child["run_id"]}


async def test_one_tenant_cannot_read_or_move_another_tenants_run(client, other_tenant) -> None:
    run = await paused(client)
    rid = run["run_id"]
    assert (await other_tenant.get(f"/v1/runs/{rid}")).status_code == 404
    assert (
        await other_tenant.post(f"/v1/runs/{rid}/resume", json=resolution(run))
    ).status_code == 404
    assert (await other_tenant.get("/v1/runs", params={"status": "PAUSED"})).json() == []


async def test_health_reports_the_database(client) -> None:
    assert (await client.get("/health/live")).json() == {"status": "ok"}
    assert (await client.get("/health/ready")).json() == {"status": "ok"}


# ------------------------------------------------------------------ the listing's filters


async def test_the_listing_filters_and_pages_newest_first(client) -> None:
    first = (await client.post("/v1/runs", json=started(thread_id="t1"))).json()
    second = (await client.post("/v1/runs", json=started(agent_id="billing"))).json()
    waiting = await paused(client, thread_id="t1")

    def ids(rows: list[dict]) -> list[str]:
        return [r["run_id"] for r in rows]

    everything = (await client.get("/v1/runs")).json()
    assert ids(everything) == [waiting["run_id"], second["run_id"], first["run_id"]]
    assert ids((await client.get("/v1/runs", params={"limit": 1})).json()) == [waiting["run_id"]]
    by_agent = (await client.get("/v1/runs", params={"agent_id": "billing"})).json()
    assert ids(by_agent) == [second["run_id"]]
    by_thread = (await client.get("/v1/runs", params={"thread_id": "t1"})).json()
    assert ids(by_thread) == [waiting["run_id"], first["run_id"]]
    running = (await client.get("/v1/runs", params={"status": "RUNNING"})).json()
    assert ids(running) == [second["run_id"], first["run_id"]]
    inbox = (await client.get("/v1/runs", params={"status": "PAUSED", "assignee": "nobody"})).json()
    assert inbox == []


async def test_the_listing_keeps_one_users_runs_their_scheduled_ones_too(client) -> None:
    """A run is a user's when its ``user_id`` is theirs, or, with no ``user_id`` (a scheduled
    run), its ``on_behalf_of`` is."""

    async def run(**over: Any) -> str:
        return (await client.post("/v1/runs", json=started(**over))).json()["run_id"]

    mine = await run(user_id="u1")
    theirs = await run(user_id="u2")
    sid = (await client.post("/v1/schedules", json=scheduled(on_behalf_of="u1"))).json()
    fired = (await client.post(f"/v1/schedules/{sid['schedule_id']}/fire")).json()["run_id"]
    their_fired = await run(on_behalf_of="u2")
    nobodys = await run()
    # the user_id decides when both are set
    mine_for_them = await run(user_id="u1", on_behalf_of="u2")
    theirs_for_me = await run(user_id="u2", on_behalf_of="u1")

    def ids(response: Any) -> list[str]:
        assert response.status_code == 200, response.text
        return [r["run_id"] for r in response.json()]

    u1 = ids(await client.get("/v1/runs", params={"user": "u1"}))
    assert u1 == [mine_for_them, fired, mine]
    u2 = ids(await client.get("/v1/runs", params={"user": "u2"}))
    assert u2 == [theirs_for_me, their_fired, theirs]
    assert ids(await client.get("/v1/runs", params={"user": "u3"})) == []
    # without it, every run, nobody's too, in the order it always had
    everyone = ids(await client.get("/v1/runs"))
    assert everyone == [theirs_for_me, mine_for_them, nobodys, their_fired, fired, theirs, mine]


async def test_a_users_runs_combine_with_the_other_filters_and_page_exactly(client) -> None:
    async def run(**over: Any) -> str:
        return (await client.post("/v1/runs", json=started(**over))).json()["run_id"]

    parent = await run(user_id="u1")
    child = await run(user_id="u1", parent_run_id=parent)
    billing = await run(user_id="u1", agent_id="billing")
    await run(user_id="u2", agent_id="billing")
    waiting = (await paused(client, user_id="u1"))["run_id"]
    await paused(client, user_id="u2")
    scheduled_wait = (await paused(client, on_behalf_of="u1"))["run_id"]

    def ids(pages: list[list[dict[str, Any]]]) -> list[str]:
        return [r["run_id"] for page in pages for r in page]

    pages = await every_page(client, "/v1/runs?user=u1&limit=2")
    assert [len(p) for p in pages] == [2, 2, 1]
    assert ids(pages) == [scheduled_wait, waiting, billing, child, parent]
    paused_pages = await every_page(client, "/v1/runs?user=u1&status=PAUSED&limit=1")
    assert ids(paused_pages) == [scheduled_wait, waiting]
    by_agent = await every_page(client, "/v1/runs?user=u1&agent_id=billing&limit=1")
    assert ids(by_agent) == [billing]
    tops = await every_page(client, "/v1/runs?user=u1&top_level=true&limit=2")
    assert ids(tops) == [scheduled_wait, waiting, billing, parent]
    # the next page's link carries the user, so a page further on is still only theirs
    first = await client.get("/v1/runs", params={"user": "u1", "limit": 1})
    assert "user=u1" in (next_url(first) or "")


async def test_a_users_runs_never_include_another_tenants(client, other_tenant) -> None:
    ours = (await client.post("/v1/runs", json=started(user_id="u1"))).json()["run_id"]
    other = started(tenant_id="globex", user_id="u1")
    theirs = (await other_tenant.post("/v1/runs", json=other)).json()["run_id"]
    acme = (await client.get("/v1/runs", params={"user": "u1"})).json()
    assert [r["run_id"] for r in acme] == [ours]
    globex = (await other_tenant.get("/v1/runs", params={"user": "u1"})).json()
    assert [r["run_id"] for r in globex] == [theirs]


async def test_an_empty_user_is_a_value_as_for_the_other_filters(client) -> None:
    """``user=`` matches a user named "" (nobody), as ``thread_id=`` does: never every run."""
    await client.post("/v1/runs", json=started(user_id="u1", thread_id="t1"))
    await client.post("/v1/runs", json=started())
    assert (await client.get("/v1/runs", params={"thread_id": ""})).json() == []
    assert (await client.get("/v1/runs", params={"user": ""})).json() == []


async def test_several_statuses_list_their_union_newest_first_across_pages(client) -> None:
    """``status=SUCCESS,ERROR`` (or the status repeated) is one listing of the runs in either,
    in the order and pages of any listing, with every other filter; one status is as before."""
    error = {"code": "boom", "category": "UNKNOWN", "message": "failed"}

    async def ended(status: str, **over: Any) -> str:
        run = (await client.post("/v1/runs", json=started(**{"thread_id": "t1", **over}))).json()
        body = {"status": status, **({"error": error} if status == "ERROR" else {})}
        finished = await client.post(f"/v1/runs/{run['run_id']}/finish", json=body)
        assert finished.status_code == 200, finished.text
        return run["run_id"]

    first = await ended("SUCCESS")
    failed = await ended("ERROR")
    await ended("CANCELLED")
    running = (await client.post("/v1/runs", json=started(thread_id="t1"))).json()["run_id"]
    await ended("SUCCESS", thread_id="t2")  # another thread's
    last = await ended("SUCCESS")

    def ids(pages: list[list[dict[str, Any]]]) -> list[str]:
        return [r["run_id"] for page in pages for r in page]

    union = [last, failed, first]
    for asked in ("status=SUCCESS,ERROR", "status=SUCCESS&status=ERROR", "status=ERROR,SUCCESS"):
        pages = await every_page(client, f"/v1/runs?thread_id=t1&{asked}&limit=1")
        assert ids(pages) == union, asked
        assert [len(p) for p in pages] == [1, 1, 1], asked
    whole = (await client.get("/v1/runs?thread_id=t1&status=SUCCESS,ERROR,SUCCESS")).json()
    assert [r["run_id"] for r in whole] == union  # a status named twice is listed once
    assert {r["status"] for r in whole} == {"SUCCESS", "ERROR"}
    # the next page's link carries every status asked
    first_page = await client.get("/v1/runs?thread_id=t1&status=SUCCESS,ERROR&limit=1")
    assert "SUCCESS" in (next_url(first_page) or "") and "ERROR" in (next_url(first_page) or "")
    # one status: as before
    one = await every_page(client, "/v1/runs?thread_id=t1&status=SUCCESS&limit=1")
    assert ids(one) == [last, first]
    lives = (await client.get("/v1/runs?thread_id=t1&status=RUNNING,QUEUED")).json()
    assert [r["run_id"] for r in lives] == [running]


@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 501},
        {"status": "SLEEPING"},
        {"status": "SUCCESS,SLEEPING"},
        {"status": "SUCCESS,"},
        {"status": ["SUCCESS", "SLEEPING"]},
        {"limit": "many"},
    ],
)
async def test_a_listing_outside_its_bounds_is_refused(client, params) -> None:
    refused = await client.get("/v1/runs", params=params)
    assert (refused.status_code, refused.json()["code"]) == (422, "VALIDATION")


@pytest.mark.parametrize(
    "body",
    [
        {"tenant_id": "acme"},
        {"agent_id": "triage"},
        {"tenant_id": "acme", "agent_id": "triage", "surprise": 1},
        {"tenant_id": "acme", "agent_id": "triage", "queue": "maybe"},
    ],
)
async def test_a_malformed_start_is_refused_and_records_nothing(client, body) -> None:
    assert (await client.post("/v1/runs", json=body)).status_code == 422
    assert (await client.get("/v1/runs")).json() == []


async def test_every_route_needs_a_key(app) -> None:
    """Every ``/v1`` operation the service publishes, read from its own OpenAPI document so a
    route added later is checked too (a hand-kept list had fallen 11 routes behind)."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://runs") as anon:
        spec = (await anon.get("/openapi.json")).json()
        operations = [
            (method.upper(), path)
            for path, item in spec["paths"].items()
            if path.startswith("/v1")
            for method in item
            if method in {"get", "post", "put", "patch", "delete"}
        ]
        assert len(operations) >= 30, operations  # the document listed the routes
        for method, template in operations:
            path = re.sub(r"\{[^}]+\}", "x_1", template)
            response = await anon.request(method, path)
            assert response.status_code == 401, (method, template, response.status_code)
            assert response.headers["content-type"] == "application/problem+json"
            problem = response.json()
            assert (problem["code"], problem["detail"]) == ("AUTHENTICATION", "missing X-API-Key")


# ------------------------------------------------------------------ an answer fits its question

_QTY = {"type": "object", "properties": {"qty": {"type": "integer"}}, "required": ["qty"]}


async def _asked(client, **question) -> dict:
    run = (await client.post("/v1/runs", json=started())).json()
    response = await client.post(
        f"/v1/runs/{run['run_id']}/pause", json=pause(run["run_id"], **question)
    )
    assert response.status_code == 200, response.text
    return response.json()


async def test_a_run_whose_interrupt_a_newer_version_wrote_is_read(app, client) -> None:
    """During a rolling deploy a newer replica may store an interrupt with a field this one
    does not know; the run is read without it, not refused."""
    run = await paused(client)
    async with app.state.engine.begin() as conn:
        await conn.execute(
            text(
                """UPDATE agent_runs SET awaiting = awaiting || '{"added_later": true}'
                   WHERE run_id = :run_id"""
            ),
            {"run_id": run["run_id"]},
        )
    response = await client.get(f"/v1/runs/{run['run_id']}")
    assert response.status_code == 200, response.text
    assert response.json()["awaiting"] == run["awaiting"]


async def _refused(client, run: dict, body: dict, why: str) -> None:
    """Refused with 422 saying ``why``, and nothing written: the run still waits, unanswered."""
    response = await client.post(f"/v1/runs/{run['run_id']}/resume", json=body)
    assert response.status_code == 422, response.text
    assert response.json()["code"] == "VALIDATION" and why in response.json()["detail"]
    stored = (await client.get(f"/v1/runs/{run['run_id']}")).json()
    assert (stored["status"], stored["last_resolution"]) == ("PAUSED", None)
    assert (await client.get(f"/v1/runs/{run['run_id']}/resolutions")).json() == []


async def test_an_answer_that_does_not_fit_expects_is_refused(client) -> None:
    run = await _asked(client, expects=_QTY)
    await _refused(
        client, run, resolution(run, "ANSWER", answer={"qty": "two"}), "['qty'] does not fit"
    )
    await _refused(client, run, resolution(run, "EDIT", payload={"qty": 2.5}), "does not fit")
    fits = resolution(run, "ANSWER", answer={"qty": 2})
    assert (await client.post(f"/v1/runs/{run['run_id']}/resume", json=fits)).status_code == 200


async def test_an_answer_to_a_choice_is_one_of_its_options(client) -> None:
    run = await _asked(client, reason="CHOICE", options=["yes", "no"])
    await _refused(client, run, resolution(run, "ANSWER", answer="maybe"), "not one of the options")
    chosen = resolution(run, "ANSWER", answer="no")
    assert (await client.post(f"/v1/runs/{run['run_id']}/resume", json=chosen)).status_code == 200


async def test_several_picks_are_option_values_and_the_comment_is_kept(client) -> None:
    labelled = [{"value": "eu", "label": "Europe"}, {"value": "us", "label": "United States"}]
    run = await _asked(client, reason="CHOICE", ui="choice", options=labelled, multiple=True)
    assert [option["label"] for option in run["awaiting"]["options"]] == ["Europe", "United States"]
    assert run["awaiting"]["multiple"] is True
    await _refused(client, run, resolution(run, "ANSWER", answer="eu"), "is not a list")
    # a label handed back is its option (``answers.meant``); part of one is no option
    await _refused(client, run, resolution(run, "ANSWER", answer=["Europ"]), "not among")
    twice = resolution(run, "ANSWER", answer=["eu", " europe "])
    await _refused(client, run, twice, "more than once")
    await _refused(client, run, resolution(run, "APPROVE", remember="run"), "remembered")
    await _refused(client, run, resolution(run, "APPROVE", remember="always"), "remembered")
    picked = resolution(run, "ANSWER", answer=["us", "eu"], comment="both regions")
    resumed = await client.post(f"/v1/runs/{run['run_id']}/resume", json=picked)
    assert resumed.status_code == 200, resumed.text
    assert resumed.json()["last_resolution"]["comment"] == "both regions"
    history = (await client.get(f"/v1/runs/{run['run_id']}/resolutions")).json()
    assert history[0]["resolution"]["answer"] == ["us", "eu"]


async def test_a_question_whose_expects_is_no_json_schema_is_refused(client) -> None:
    """Refused where it is asked, not when someone tries to answer it."""
    run = (await client.post("/v1/runs", json=started())).json()
    body = pause(run["run_id"], expects={"type": "integer", "minimum": "zero"})
    response = await client.post(f"/v1/runs/{run['run_id']}/pause", json=body)
    assert response.status_code == 422
    assert "expects is not a valid JSON Schema" in response.json()["detail"]
    assert (await client.get(f"/v1/runs/{run['run_id']}")).json()["status"] == "RUNNING"
