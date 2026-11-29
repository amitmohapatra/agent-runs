"""Conversation sessions in the SDK: what ``finish(..., session=...)`` sends and answers,
``get_session``'s three answers (the session, none yet, a service too old), and the old
service refusing the field."""

from __future__ import annotations

import json

import httpx
import pytest
import respx
from conftest import NOW, URL, problem, record
from pydantic import ValidationError as ModelError
from trellis.contracts.runs import RunRecord, RunStatus
from trellis.runs import (
    ConversationSession,
    FinishedRun,
    NotFoundError,
    PayloadRef,
    RunsClient,
    SessionNotWritten,
    SessionOutcome,
    SessionsUnsupportedError,
    SessionWrite,
    ValidationError,
)
from trellis.runs.payloads import MAX_SESSION_SEGMENTS, SESSION_MISS, encode, ref_of

SEGMENT = ref_of("acme", encode({"messages": ["hello"]}))
DELTA = ref_of("acme", encode({"messages": ["hello", "again"]}))
WRITE = SessionWrite(base_version=1, segments=[SEGMENT, DELTA])


@pytest.fixture
def runs() -> RunsClient:
    return RunsClient(URL, api_key="k", max_retries=0)


def sent(route: respx.Route) -> httpx.Request:
    return route.calls.last.request


def stored(**over: object) -> dict[str, object]:
    return {
        "agent_id": "triage",
        "key": "thread:t1",
        "version": 2,
        "segments": [SEGMENT.model_dump(mode="json"), DELTA.model_dump(mode="json")],
        "written_by_run": "run_1",
        "updated_at": NOW.isoformat(),
        **over,
    }


# --------------------------------------------------------------------------- the models
def test_a_write_is_closed_and_counts_from_zero() -> None:
    assert SessionWrite(base_version=0, segments=[]).segments == []
    with pytest.raises(ModelError):
        SessionWrite(base_version=-1, segments=[])
    with pytest.raises(ModelError):
        SessionWrite.model_validate({"base_version": 0, "segments": [], "merge": True})
    with pytest.raises(ModelError):
        SessionWrite(base_version=0, segments=[SEGMENT] * (MAX_SESSION_SEGMENTS + 1))


def test_a_finished_run_is_a_run_record() -> None:
    finished = FinishedRun.read(record(status="SUCCESS"))
    assert isinstance(finished, RunRecord) and finished.session is None


# --------------------------------------------------------------------------- finish
@respx.mock
async def test_finish_sends_the_session_and_reads_what_was_done(runs: RunsClient) -> None:
    answer = {
        **record(status="SUCCESS"),
        "session": {"written": True, "version": 2, "reason": None, "detail": None},
    }
    route = respx.post(f"{URL}/v1/runs/run_1/finish").respond(200, json=answer)
    finished = await runs.finish("run_1", RunStatus.SUCCESS, output={"a": 1}, session=WRITE)
    assert json.loads(sent(route).content) == {
        "status": "SUCCESS",
        "output": {"a": 1},
        "session": {
            "base_version": 1,
            "segments": [SEGMENT.model_dump(mode="json"), DELTA.model_dump(mode="json")],
        },
    }
    assert finished.status is RunStatus.SUCCESS
    assert finished.session == SessionOutcome(written=True, version=2)


@respx.mock
async def test_a_stale_write_still_ends_the_run_and_says_why(runs: RunsClient) -> None:
    refused = {"written": False, "version": 3, "reason": "stale", "detail": "at version 3"}
    respx.post(f"{URL}/v1/runs/run_1/finish").respond(
        200, json={**record(status="SUCCESS"), "session": refused}
    )
    finished = await runs.finish("run_1", RunStatus.SUCCESS, session=WRITE)
    assert finished.status is RunStatus.SUCCESS
    assert finished.session is not None and not finished.session.written
    assert finished.session.reason is SessionNotWritten.STALE
    assert finished.session.version == 3


@respx.mock
async def test_without_a_session_the_request_is_what_it_always_was(runs: RunsClient) -> None:
    route = respx.post(f"{URL}/v1/runs/run_1/finish").respond(200, json=record(status="SUCCESS"))
    finished = await runs.finish("run_1", RunStatus.SUCCESS)
    assert json.loads(sent(route).content) == {"status": "SUCCESS", "output": None}
    assert finished.session is None


@respx.mock
async def test_an_old_service_refusing_the_field_is_told_apart(runs: RunsClient) -> None:
    """agent-runs before sessions forbids unknown fields: its 422 names ``body.session``."""
    unknown = {"loc": ["body", "session"], "msg": "Extra inputs", "type": "extra_forbidden"}
    respx.post(f"{URL}/v1/runs/run_1/finish").respond(
        422, json=problem(422, "VALIDATION", details={"errors": [unknown]})
    )
    with pytest.raises(SessionsUnsupportedError) as raised:
        await runs.finish("run_1", RunStatus.SUCCESS, session=WRITE)
    assert raised.value.code == "SESSIONS_UNSUPPORTED" and raised.value.status == 422
    assert not isinstance(raised.value, ValidationError)


@respx.mock
async def test_any_other_refusal_of_a_finish_is_raised_as_it_is(runs: RunsClient) -> None:
    other = {"loc": ["body", "status"], "msg": "bad", "type": "enum"}
    for details in ({"errors": [other]}, {}):
        respx.post(f"{URL}/v1/runs/run_1/finish").respond(
            422, json=problem(422, "VALIDATION", details=details)
        )
        with pytest.raises(ValidationError) as raised:
            await runs.finish("run_1", RunStatus.SUCCESS, session=WRITE)
        assert not isinstance(raised.value, SessionsUnsupportedError)
    unknown = {"loc": ["body", "session"], "msg": "Extra inputs", "type": "extra_forbidden"}
    respx.post(f"{URL}/v1/runs/run_1/finish").respond(
        422, json=problem(422, "VALIDATION", details={"errors": [unknown]})
    )
    with pytest.raises(ValidationError) as raised:  # no session sent: not about sessions
        await runs.finish("run_1", RunStatus.SUCCESS)
    assert not isinstance(raised.value, SessionsUnsupportedError)


# --------------------------------------------------------------------------- get_session
@respx.mock
async def test_get_session_reads_the_row_by_its_key(runs: RunsClient) -> None:
    route = respx.get(url__regex=rf"{URL}/v1/sessions/.*").respond(200, json=stored())
    session = await runs.get_session("thread:t1/a b", agent_id="triage", tenant="acme")
    assert sent(route).url.raw_path == b"/v1/sessions/triage/thread%3At1%2Fa%20b"
    assert sent(route).headers["X-Trellis-Tenant"] == "acme"
    assert session == ConversationSession(
        agent_id="triage",
        key="thread:t1",
        version=2,
        segments=[SEGMENT, DELTA],
        written_by_run="run_1",
        updated_at=NOW,
    )
    assert session is not None and all(isinstance(s, PayloadRef) for s in session.segments)


@respx.mock
async def test_no_session_yet_is_none(runs: RunsClient) -> None:
    respx.get(url__regex=rf"{URL}/v1/sessions/.*").respond(
        404, json=problem(404, "NOT_FOUND", details={SESSION_MISS: "thread:t1"})
    )
    assert await runs.get_session("thread:t1", agent_id="triage") is None


@respx.mock
async def test_a_service_without_the_route_is_too_old_not_empty(runs: RunsClient) -> None:
    """An older agent-runs answers its plain 404 for a path it has no route for."""
    respx.get(url__regex=rf"{URL}/v1/sessions/.*").respond(
        404, json=problem(404, "NOT_FOUND", detail="Not Found")
    )
    with pytest.raises(SessionsUnsupportedError) as raised:
        await runs.get_session("thread:t1", agent_id="triage")
    assert raised.value.status == 404 and not isinstance(raised.value, NotFoundError)
