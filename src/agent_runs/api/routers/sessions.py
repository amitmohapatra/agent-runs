"""Conversation sessions: read one by its key. A session is written only by the finish that
ends a run (``POST /v1/runs/{run_id}/finish`` with ``session``), never here."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Path
from trellis.runs.payloads import SESSION_MISS, ConversationSession

from agent_runs.api.deps import Session, Who
from agent_runs.domain.errors import NotFound
from agent_runs.store.sessions import SessionStore

router = APIRouter(prefix="/v1/sessions", tags=["runs"])

AgentId = Annotated[
    str,
    Path(min_length=1, max_length=128, description="The agent whose runs write the session."),
]
SessionKey = Annotated[
    str,
    Path(
        min_length=1,
        max_length=200,
        description="The conversation's key: the concurrency_key its runs share "
        "(percent-encoded; it may hold `/`).",
    ),
]


@router.get(
    "/{agent_id}/{key:path}",
    summary="Read a conversation's session",
    response_description="The session: its version, its segments' references (oldest first), "
    "the run whose finish wrote it and when.",
    responses={
        404: {
            "description": "NOT_FOUND: this tenant has no session of the agent under the key "
            "(none was written yet, or it went with the agent's last run in the conversation); "
            f"`details.{SESSION_MISS}` holds the key, which tells it from a service with no "
            "such route."
        }
    },
)
async def get_session(
    agent_id: AgentId, key: SessionKey, db: Session, who: Who
) -> ConversationSession:
    """The session of agent ``agent_id`` in the conversation ``key`` (the
    ``concurrency_key`` the conversation's runs share), as the last finish of one of that
    agent's runs left it: two agents on one conversation each have their own. Another
    tenant's session is never answered: the tenant is the caller's, as on every route. 404
    when there is none, its ``details`` naming the key."""
    session = await SessionStore(db).get((who.tenant_id, agent_id, key))
    if session is None:
        raise NotFound(f"no session of {agent_id} under {key}", details={SESSION_MISS: key})
    return session
