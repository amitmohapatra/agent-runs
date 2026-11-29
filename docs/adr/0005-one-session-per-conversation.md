# ADR 0005: A conversation's session is one row, written in the finish that ends the turn

**Status:** accepted · **Date:** 2026-11-29 · **Version:** unreleased (after 0.4.1)

## Context
A conversation's framework state (its messages, tool calls and results) must outlive the
process that ran a turn: the next turn may run on another server. The service had nothing
at the level of a conversation (`thread_id` and `concurrency_key` are columns of a run), so
the harness kept a full copy of the state on each run's row, one per turn, which grows with
the chat and was rejected by the owner: "The chat should be recorded in one row, or it
should be in the GCS, and the GCS path will be in the row", and "if GCS is not available,
then could be disk".

## Decision
- **One row per agent in a conversation**, `conversation_sessions`, keyed by tenant,
  `agent_id` and the `concurrency_key` the conversation's runs share (two agents on one
  thread keep two). It holds a `version`, the ordered list of references to the session's
  payload objects (`segments`, `PayloadRef`s, the same claim-check objects as run payloads:
  a bucket, or a directory in `dev` and `test`), the run that wrote it and when. No bytes in
  the row, no link table, no second store.
- **Written only in the transaction that ends a run** (`POST /v1/runs/{id}/finish` with
  `session: {base_version, segments}`), on any ending: the turn's ending and its session
  commit together or not at all. A database error fails both.
- **Compare-and-set, no merge.** The write applies only if the row is still at
  `base_version` (no row for 0), under the row's lock; the list given replaces the stored
  one. A stale version, an object not stored for the tenant, or segments past 64 MiB
  decompressed leave the session as it is, and the run still ends: the finish answers
  `session: {written, version, reason}`. A run with no `concurrency_key` cannot write one
  (422). What a finish wrote is kept on its run (`session_version`), so its repeat answers
  the same.
- **Read by key**, `GET /v1/sessions/{agent_id}/{key}` (the caller's tenant): the row or a
  404 that names the key, which tells "none yet" from a service with no such route.
- **Kept by the orphan sweep while listed**: one more `NOT EXISTS` (`segments @> [{"ref":
  key}]`, a GIN `jsonb_path_ops` index). A write updates the `touched_at` of every object
  it lists and every one it drops, in its own transaction (an update, not a lock alone, so
  a sweep that read its candidates before the commit re-checks the row and finds it young):
  a concurrent sweep skips a listed object or has deleted it first (then the write refuses
  it), and a dropped one has a day's grace from the drop. **Deleted with the agent's last run in the conversation** by run retention, in
  the same transaction.

## Consequences
- The bytes written per turn are what the harness uploads (one whole snapshot per turn is
  the expected shape); the row stays one row.
- A conversation expects one turn at a time: with `RUNS__LIMITS__CONCURRENCY_PER_KEY` above
  1, the second of two concurrent turns to end is refused as stale.
- A run ended by someone else (a cancel of a run no worker leases, the ticker) writes no
  session (`already_ended`); recovering such a turn is left to the next turn.
- No route deletes a session; it goes with retention.
- An older client is unaffected (no `session`, no `session` in the answer); a newer SDK
  against an older service raises `SessionsUnsupportedError`.
