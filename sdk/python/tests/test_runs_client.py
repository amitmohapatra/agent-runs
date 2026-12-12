"""The run verbs: what each sends (route, body, query, tenant) and what it answers."""

from __future__ import annotations

import json

import httpx
import pytest
import respx
from conftest import URL, interrupt, lease, problem, record, summary
from trellis.contracts.errors import AgentError, ErrorCategory
from trellis.contracts.runs import (
    InterruptDecision,
    InterruptResolution,
    RunEvent,
    RunEventType,
    RunStart,
    RunStatus,
)
from trellis.runs import (
    AuthorizationError,
    Claimed,
    Lease,
    LeaseLostError,
    RunsClient,
    RunSummary,
    StatusesUnsupportedError,
    ValidationError,
)
from trellis.runs.client import DEFAULT_URL


@pytest.fixture
def runs() -> RunsClient:
    return RunsClient(URL, api_key="k", max_retries=2)


def sent(route: respx.Route) -> httpx.Request:
    return route.calls.last.request


# --------------------------------------------------------------------------- configuration
async def test_the_url_and_key_come_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("RUNS_URL", "http://env.test/")
    monkeypatch.setenv("TRELLIS_API_KEY", "env-key")
    with respx.mock:
        live = respx.get("http://env.test/health/live").respond(200, json={"status": "ok"})
        async with RunsClient() as runs:
            assert await runs.live() == {"status": "ok"}
    assert sent(live).headers["X-API-Key"] == "env-key"
    assert "X-Trellis-Tenant" not in sent(live).headers
    assert sent(live).headers["User-Agent"] == "trellis-runs-python"


async def test_without_an_environment_the_local_stack_is_asked_with_no_key() -> None:
    with respx.mock:
        ready = respx.get(f"{DEFAULT_URL}/health/ready").respond(200, json={"status": "ok"})
        runs = RunsClient()
        assert await runs.ready() == {"status": "ok"}
        await runs.aclose()
    assert "X-API-Key" not in sent(ready).headers


async def test_an_injected_client_gets_the_base_url_and_key_and_stays_open() -> None:
    with respx.mock:
        respx.get(f"{URL}/metrics").respond(200, text="runs_claims_total 3\n")
        mine = httpx.AsyncClient()
        async with RunsClient(URL, api_key="k", http_client=mine) as runs:
            assert await runs.metrics() == "runs_claims_total 3\n"
        assert not mine.is_closed and mine.headers["X-API-Key"] == "k"
        await mine.aclose()


async def test_an_injected_client_keeps_its_own_base_url() -> None:
    with respx.mock:
        respx.get("http://other.test/health/live").respond(200, json={"status": "ok"})
        mine = httpx.AsyncClient(base_url="http://other.test")
        assert await RunsClient(URL, http_client=mine).live() == {"status": "ok"}
        await mine.aclose()


# --------------------------------------------------------------------------- the tenant
@respx.mock
async def test_the_tenant_is_the_bodys_the_calls_or_the_clients() -> None:
    runs = RunsClient(URL, api_key="platform", tenant="default-tenant")
    start = respx.post(f"{URL}/v1/runs").respond(201, json=record())
    get = respx.get(f"{URL}/v1/runs/run_1").respond(200, json=record())
    await runs.start(RunStart(tenant_id="acme", agent_id="triage"))
    assert sent(start).headers["X-Trellis-Tenant"] == "acme"  # the body's
    await runs.get("run_1", tenant="globex")
    assert sent(get).headers["X-Trellis-Tenant"] == "globex"  # the call's
    await runs.get("run_1")
    assert sent(get).headers["X-Trellis-Tenant"] == "default-tenant"  # the client's


# --------------------------------------------------------------------------- the verbs
@respx.mock
async def test_start_records_or_queues_a_run(runs: RunsClient) -> None:
    route = respx.post(f"{URL}/v1/runs").respond(201, json=record(status="QUEUED"))
    made = await runs.start(
        RunStart(tenant_id="acme", agent_id="triage", run_id="run_1"), queue=True
    )
    assert made.status is RunStatus.QUEUED
    body = json.loads(sent(route).content)
    assert body["queue"] is True and body["tenant_id"] == "acme" and body["run_id"] == "run_1"
    await runs.start(RunStart(tenant_id="acme", agent_id="triage"))
    assert json.loads(sent(route).content)["queue"] is False


@respx.mock
async def test_claim_answers_the_run_and_its_lease_or_none(runs: RunsClient) -> None:
    route = respx.post(f"{URL}/v1/runs/claim")
    route.side_effect = [
        httpx.Response(200, json={"run": record(), "lease": lease()}),
        httpx.Response(204),
    ]
    claimed = await runs.claim("w-1", ("triage", "billing"), lease_seconds=30, tenant="acme")
    assert isinstance(claimed, Claimed) and claimed.run.run_id == "run_1"
    assert claimed.lease.worker_id == "w-1"
    assert json.loads(sent(route).content) == {
        "worker_id": "w-1",
        "agent_ids": ["triage", "billing"],
        "lease_seconds": 30,
    }
    assert sent(route).headers["X-Trellis-Tenant"] == "acme"
    assert await runs.claim("w-1", ["triage"]) is None


@respx.mock
async def test_heartbeat_extends_the_lease_and_may_save_progress(runs: RunsClient) -> None:
    route = respx.post(f"{URL}/v1/runs/run_1/heartbeat").respond(200, json=lease())
    assert isinstance(await runs.heartbeat("run_1", "w-1"), Lease)
    assert json.loads(sent(route).content) == {"worker_id": "w-1", "lease_seconds": 60}
    await runs.heartbeat("run_1", "w-1", lease_seconds=90, checkpoint={"tools": {}}, tenant="acme")
    assert json.loads(sent(route).content)["checkpoint"] == {"tools": {}}
    shown = RunEvent(
        tenant_id="acme", run_id="run_1", sequence=4, attempt=1, type=RunEventType.STEP_STARTED
    )
    await runs.heartbeat("run_1", "w-1", checkpoint={"tools": {}}, events=[shown])
    body = json.loads(sent(route).content)  # saved with the checkpoint, in one request
    assert [e["sequence"] for e in body["events"]] == [4] and body["checkpoint"] == {"tools": {}}


@pytest.mark.parametrize("code", ["LEASE_LOST", "CONFLICT", None])
@respx.mock
async def test_any_refused_heartbeat_is_a_lost_lease(runs: RunsClient, code: str | None) -> None:
    body = {"code": code, "detail": "not yours", "request_id": "req_9"} if code else None
    respx.post(f"{URL}/v1/runs/run_1/heartbeat").respond(409, json=body)
    with pytest.raises(LeaseLostError) as lost:
        await runs.heartbeat("run_1", "w-1")
    assert lost.value.status == 409 and lost.value.code == "LEASE_LOST"
    assert not lost.value.retryable


@respx.mock
async def test_pause_sends_the_interrupt_the_checkpoint_and_the_worker(runs: RunsClient) -> None:
    route = respx.post(f"{URL}/v1/runs/run_1/pause").respond(200, json=record(status="PAUSED"))
    asked = interrupt()
    paused = await runs.pause(asked, checkpoint={"step": 3}, worker_id="w-1")
    assert paused.status is RunStatus.PAUSED
    request = sent(route)
    assert request.url.params["worker_id"] == "w-1"
    assert request.headers["X-Trellis-Tenant"] == "acme"
    body = json.loads(request.content)
    assert body["checkpoint"] == {"step": 3} and body["interrupt"]["interrupt_id"] == "int_1"
    await runs.pause(asked)
    assert "worker_id" not in sent(route).url.params
    assert json.loads(sent(route).content)["checkpoint"] is None


@respx.mock
async def test_resume_sends_the_resolution(runs: RunsClient) -> None:
    route = respx.post(f"{URL}/v1/runs/run_1/resume").respond(200, json=record())
    answer = InterruptResolution(
        interrupt_id="int_1", run_id="run_1", decision=InterruptDecision.APPROVE
    )
    assert (await runs.resume(answer, tenant="acme")).run_id == "run_1"
    assert json.loads(sent(route).content)["decision"] == "APPROVE"
    assert sent(route).headers["X-Trellis-Tenant"] == "acme"


@respx.mock
async def test_a_key_that_may_not_answer_the_run_raises_authorization_error(
    runs: RunsClient,
) -> None:
    detail = "the run is assigned to user:raj, not user:priya; this key may act only for user:priya"
    route = respx.post(f"{URL}/v1/runs/run_1/resume").respond(
        403, json=problem(403, "AUTHORIZATION", detail)
    )
    answer = InterruptResolution(
        interrupt_id="int_1", run_id="run_1", decision=InterruptDecision.APPROVE, reviewer="priya"
    )
    with pytest.raises(AuthorizationError) as refused:
        await runs.resume(answer)
    assert (refused.value.status, refused.value.code) == (403, "AUTHORIZATION")
    assert refused.value.message.endswith(detail) and not refused.value.retryable
    assert route.call_count == 1


@respx.mock
async def test_finish_sends_the_ending_and_its_error(runs: RunsClient) -> None:
    route = respx.post(f"{URL}/v1/runs/run_1/finish").respond(200, json=record(status="SUCCESS"))
    await runs.finish("run_1", RunStatus.SUCCESS, output={"po": "PO-17"}, worker_id="w-1")
    assert json.loads(sent(route).content) == {"status": "SUCCESS", "output": {"po": "PO-17"}}
    assert sent(route).url.params["worker_id"] == "w-1"
    failed = AgentError(code="ToolFailed", category=ErrorCategory.TOOL, message="no")
    await runs.finish("run_1", RunStatus.ERROR, error=failed, tenant="acme")
    body = json.loads(sent(route).content)
    assert body["error"]["code"] == "ToolFailed" and body["output"] is None


@respx.mock
async def test_release_cancel_and_finish_answer_the_run_as_it_now_is(runs: RunsClient) -> None:
    """Each answers the record agent-runs sent back; a release sends its checkpoint only
    when there is one (absent: the run's own checkpoint is kept)."""
    released = respx.post(f"{URL}/v1/runs/run_1/release").respond(
        200, json=record(status="QUEUED", attempt=2)
    )
    run = await runs.release("run_1", "w-1", checkpoint={"tools": {"c1": "done"}})
    assert (run.status, run.attempt) == (RunStatus.QUEUED, 2)
    assert json.loads(sent(released).content) == {
        "worker_id": "w-1",
        "checkpoint": {"tools": {"c1": "done"}},
    }
    await runs.release("run_1", "w-1")
    assert json.loads(sent(released).content) == {"worker_id": "w-1"}
    respx.post(f"{URL}/v1/runs/run_1/cancel").respond(200, json=record(status="CANCELLED"))
    assert (await runs.cancel("run_1", reason="withdrawn")).status is RunStatus.CANCELLED
    respx.post(f"{URL}/v1/runs/run_1/finish").respond(200, json=record(status="SUCCESS"))
    assert (await runs.finish("run_1", RunStatus.SUCCESS)).status is RunStatus.SUCCESS


@respx.mock
async def test_get_answers_the_record_or_none(runs: RunsClient) -> None:
    route = respx.get(f"{URL}/v1/runs/run_1")
    route.side_effect = [
        httpx.Response(200, json=record()),
        httpx.Response(404, json={"code": "NOT_FOUND", "detail": "no run run_1"}),
    ]
    found = await runs.get("run_1")
    assert found is not None and found.run_id == "run_1"
    assert await runs.get("run_1") is None


@respx.mock
async def test_a_record_a_newer_server_wrote_is_read(runs: RunsClient) -> None:
    """A later patch of the contracts may add a field to an interrupt; the client reads the
    record without it instead of refusing the run."""
    newer = record(status="PAUSED")
    newer["awaiting"]["added_later"] = {"any": "value"}
    respx.get(f"{URL}/v1/runs/run_1").respond(200, json=newer)
    found = await runs.get("run_1")
    assert found is not None and found.awaiting == interrupt()
    running = record()
    running["last_resolution"] = {
        "interrupt_id": "int_1",
        "run_id": "run_1",
        "decision": "APPROVE",
        "added_later": True,
    }
    respx.post(f"{URL}/v1/runs/claim").respond(200, json={"run": running, "lease": lease()})
    claimed = await runs.claim("w-1", ["triage"])
    assert claimed is not None and claimed.run.last_resolution is not None


# --------------------------------------------------------------------------- listings
NEXT = '<http://runs.test/v1/runs?status=PAUSED&limit=2&cursor=c2>; rel="next"'


@respx.mock
async def test_list_sends_the_filters_and_reads_the_next_cursor(runs: RunsClient) -> None:
    route = respx.get(f"{URL}/v1/runs").respond(
        200, json=[summary("run_1"), summary("run_2")], headers={"Link": NEXT}
    )
    page = await runs.list(
        status=RunStatus.PAUSED,
        assignee="role:procurement",
        agent_id="triage",
        thread_id="thr_1",
        concurrency_key="thread:thr_1",
        parent_run_id="run_0",
        user="user_ada",
        top_level=True,
        cursor="c1",
        limit=2,
    )
    assert [s.run_id for s in page.items] == ["run_1", "run_2"]
    assert all(isinstance(s, RunSummary) for s in page.items)
    assert page.next_cursor == "c2" and page.has_more
    assert dict(sent(route).url.params) == {
        "status": "PAUSED",
        "assignee": "role:procurement",
        "agent_id": "triage",
        "thread_id": "thr_1",
        "concurrency_key": "thread:thr_1",
        "parent_run_id": "run_0",
        "user": "user_ada",
        "top_level": "true",
        "cursor": "c1",
        "limit": "2",
    }


@respx.mock
async def test_an_empty_user_is_sent_not_dropped(runs: RunsClient) -> None:
    """``user=""`` asks for the runs of a user named "" (none), never for every user's."""
    route = respx.get(f"{URL}/v1/runs").respond(200, json=[])
    await runs.list(user="")
    assert dict(sent(route).url.params) == {"user": "", "limit": "50"}


@respx.mock
async def test_the_last_page_has_no_cursor(runs: RunsClient) -> None:
    route = respx.get(f"{URL}/v1/runs").respond(200, json=[])
    page = await runs.list()
    assert page.items == [] and page.next_cursor is None and not page.has_more
    assert dict(sent(route).url.params) == {"limit": "50"}


@respx.mock
async def test_iterate_follows_the_pages_to_the_end(runs: RunsClient) -> None:
    route = respx.get(f"{URL}/v1/runs")
    route.side_effect = [
        httpx.Response(200, json=[summary("run_1")], headers={"Link": NEXT}),
        httpx.Response(200, json=[summary("run_2")]),
    ]
    seen = [
        s.run_id
        async for s in runs.iterate(
            status=RunStatus.PAUSED,
            concurrency_key="thread:t",
            user="user_ada",
            top_level=True,
            limit=1,
        )
    ]
    assert seen == ["run_1", "run_2"]
    assert [call.request.url.params["user"] for call in route.calls] == ["user_ada"] * 2
    assert route.calls[1].request.url.params["concurrency_key"] == "thread:t"
    assert route.calls[1].request.url.params["cursor"] == "c2"
    assert route.calls[1].request.url.params["status"] == "PAUSED"
    assert route.calls[1].request.url.params["top_level"] == "true"


@respx.mock
async def test_iterate_stops_after_max_pages(runs: RunsClient) -> None:
    route = respx.get(f"{URL}/v1/runs").respond(200, json=[summary()], headers={"Link": NEXT})
    seen = [s async for s in runs.iterate(assignee="user:alice", tenant="acme", max_pages=3)]
    assert len(seen) == 3 and route.call_count == 3
    # by default every run is listed, sub-agents' included
    assert all("top_level" not in call.request.url.params for call in route.calls)


@respx.mock
async def test_several_statuses_are_one_listing_sent_comma_separated(runs: RunsClient) -> None:
    """Several statuses are one request (``status=A,B``, each once, in a fixed order), on
    every page; one status in a collection is the single-status request it always was."""
    route = respx.get(f"{URL}/v1/runs")
    route.side_effect = [
        httpx.Response(200, json=[summary("run_1")], headers={"Link": NEXT}),
        httpx.Response(200, json=[summary("run_2")]),
        httpx.Response(200, json=[]),
    ]
    asked = (RunStatus.SUCCESS, RunStatus.ERROR, RunStatus.CANCELLED, RunStatus.SUCCESS)
    seen = [s.run_id async for s in runs.iterate(status=asked, thread_id="t", limit=1)]
    assert seen == ["run_1", "run_2"] and runs.several_statuses is True
    sent_status = [call.request.url.params.get_list("status") for call in route.calls]
    assert sent_status == [["CANCELLED,ERROR,SUCCESS"]] * 2
    await runs.list(status={RunStatus.PAUSED})
    assert dict(sent(route).url.params) == {"status": "PAUSED", "limit": "50"}


async def test_no_status_named_is_no_listing(runs: RunsClient) -> None:
    """An empty collection is a caller's mistake, never a listing of every status."""
    with pytest.raises(ValueError, match="at least one status"):
        await runs.list(status=())


@respx.mock
async def test_an_agent_runs_that_lists_one_status_at_a_time_is_found_out_once(
    runs: RunsClient,
) -> None:
    """An older agent-runs refuses ``status=A,B`` (no such status, at ``["query",
    "status"]``): :class:`StatusesUnsupportedError`, a validation error, and the next listing
    of several is refused without asking; one status is still listed."""
    refusal = problem(
        422,
        "VALIDATION",
        details={
            "errors": [{"loc": ["query", "status"], "msg": "Input should be", "type": "enum"}]
        },
    )
    route = respx.get(f"{URL}/v1/runs")
    route.side_effect = [httpx.Response(422, json=refusal), httpx.Response(200, json=[])]
    several = (RunStatus.RUNNING, RunStatus.PAUSED)
    with pytest.raises(StatusesUnsupportedError) as raised:
        await runs.list(status=several)
    assert isinstance(raised.value, ValidationError) and raised.value.status == 422
    assert runs.several_statuses is False and route.call_count == 1
    with pytest.raises(StatusesUnsupportedError):
        [s async for s in runs.iterate(status=several)]
    assert route.call_count == 1  # not asked again
    assert (await runs.list(status=RunStatus.RUNNING)).items == []
    assert route.call_count == 2


@respx.mock
async def test_another_refusal_of_a_listing_of_several_is_raised_as_it_came(
    runs: RunsClient,
) -> None:
    """A refusal of something else (here the limit) says nothing of statuses: raised as is,
    and the client still asks for several next time."""
    refusal = problem(
        422, "VALIDATION", details={"errors": [{"loc": ["query", "limit"], "msg": "too big"}]}
    )
    route = respx.get(f"{URL}/v1/runs").respond(422, json=refusal)
    for details in (refusal, problem(422, "VALIDATION")):
        route.respond(422, json=details)
        with pytest.raises(ValidationError) as raised:
            await runs.list(status=(RunStatus.RUNNING, RunStatus.QUEUED), limit=9999)
        assert not isinstance(raised.value, StatusesUnsupportedError)
    assert runs.several_statuses is None


@respx.mock
async def test_a_refused_single_status_is_raised_as_it_came(runs: RunsClient) -> None:
    refusal = problem(
        422, "VALIDATION", details={"errors": [{"loc": ["query", "status"], "msg": "no"}]}
    )
    respx.get(f"{URL}/v1/runs").respond(422, json=refusal)
    with pytest.raises(ValidationError) as raised:
        await runs.list(status=RunStatus.RUNNING)
    assert not isinstance(raised.value, StatusesUnsupportedError)
    assert runs.several_statuses is None


@respx.mock
async def test_resolutions_page_the_audit_trail(runs: RunsClient) -> None:
    entry = {
        "interrupt": interrupt().model_dump(mode="json"),
        "resolution": {"interrupt_id": "int_1", "run_id": "run_1", "decision": "APPROVE"},
        "attempt": 1,
        "recorded_at": "2026-10-01T08:00:00Z",
    }
    route = respx.get(f"{URL}/v1/runs/run_1/resolutions").respond(200, json=[entry])
    page = await runs.resolutions("run_1", cursor="c1", limit=10, tenant="acme")
    assert page.items[0].resolution.decision is InterruptDecision.APPROVE
    assert dict(sent(route).url.params) == {"cursor": "c1", "limit": "10"}
    await runs.resolutions("run_1")
    assert dict(sent(route).url.params) == {"limit": "50"}
