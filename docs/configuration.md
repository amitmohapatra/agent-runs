# Configuration

Every setting of the service, from `src/agent_runs/config/settings.py`. Settings are
environment variables with one prefix, `RUNS__`, and `__` between levels (or a `.env` file in
the working directory); [.env.example](../.env.example) lists them with their defaults. Every
other number (lease bounds, retry backoffs other than a schedule fire's, page sizes, webhook
attempts) is a named constant in `src/agent_runs/config/constants.py`, not a setting.

**Automatic?** says what happens when you set nothing: **yes** means the default is right
for a deployment as well as a laptop; **derived** means it is computed from something else;
**set it** means the default only suits a laptop, so a deployment sets it.

## A working example

A laptop needs nothing beyond PostgreSQL and the Memory Service on their default ports. A
production deployment sets at least these:

```bash
RUNS__SERVICE__ENVIRONMENT=prod
RUNS__DATABASE__URL=postgresql+psycopg://runs:${DB_PASSWORD}@db.internal:5432/agent_runs
RUNS__MEMORY__URL=https://memory.internal
RUNS__BLOB__BUCKET=acme-agent-runs-artifacts
RUNS__TICKER__HEARTBEAT_FILE=/run/agent-runs/ticker.beat
RUNS__LIMITS__MAX_RUN_SECONDS=3600
RUNS__LIMITS__RETENTION_DAYS=90
```

`Settings` refuses to start outside `dev` and `test` without `RUNS__BLOB__BUCKET`: the
filesystem blob store is for one machine.

## Service (`RUNS__SERVICE__*`)

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__SERVICE__HOST` | `0.0.0.0` | yes | API | where uvicorn binds | `127.0.0.1` |
| `RUNS__SERVICE__PORT` | `8090` | yes | API | the API's port | `8080` |
| `RUNS__SERVICE__ENVIRONMENT` | `dev` | **set it** | API, ticker | `dev` also accepts and delivers plain-`http` webhook URLs, and private ones unless `RUNS__WEBHOOKS__ALLOW_PRIVATE_TARGETS` says otherwise; anything else only `https` to public hosts. Only `dev` and `test` may use the filesystem blob store | `prod` |
| `RUNS__SERVICE__WORKERS` | one per CPU, 1 to 8 | derived | API | uvicorn worker processes; each keeps its own key cache and metrics (rate-limit budgets are shared, in the database) | `4` |
| `RUNS__SERVICE__GRACEFUL_SHUTDOWN_SECONDS` | `20` | yes | API | on `SIGTERM`, how long requests in flight may finish before they are closed | `30` |
| `RUNS__SERVICE__MAX_BODY_BYTES` | `4194304` (4 MiB) | yes | API | a JSON body past this is `413`, counted as it arrives (chunked too); artifacts have their own 50 MiB | `8388608` |
| `RUNS__SERVICE__MAX_PAYLOAD_BYTES` | `1048576` (1 MiB) | yes | API | a run's `input`, `output` or `checkpoint` past this (compact JSON) is `413` | `2097152` |

## The Memory Service (`RUNS__MEMORY__*`)

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__MEMORY__URL` | `MEMORY_URL`, else `http://localhost:8080` | **set it** (or `MEMORY_URL`) | API | the Memory Service, the one key registry: every `X-API-Key` is introspected at `{url}/v1/keys/self`. `MEMORY_URL` is the platform-wide name; this one wins when both are set | `https://memory.internal` |

## Database (`RUNS__DATABASE__*`)

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__DATABASE__URL` | `postgresql+psycopg://memory:memory@localhost:5432/agent_runs` | **set it** | API, ticker, alembic | the database; both processes refuse to start on one that is not at the head revision (`make migrate`) | `postgresql+psycopg://runs:…@db:5432/agent_runs` |
| `RUNS__DATABASE__CONNECTION_BUDGET` | unset: 20 per process | yes | API, ticker | connections one container may open, all its processes together (at least 2): each process (an API worker; the ticker is one) takes `budget // processes`: a tenth (at least one) for the payload registry's own pool, the rest half kept open and half for a burst (unset: 9 + 9 and 2) | `40` |

The pool's protections are not settings: every pooled connection is pre-pinged on checkout (a
dead one is replaced, not handed to a request) and replaced after 300 s, a request waits at
most 5 s for one (then `503`), opening one times out after 5 s, and PostgreSQL cancels a
statement past 15 s (`503`). They are the `DB_*` constants.

## Blob storage, for artifacts and run payloads (`RUNS__BLOB__*`)

The one blob store holds run artifacts and every run's payloads (input, output, the payload a
pause waits on, answers, checkpoints and an ended run's events): the database keeps only a
reference to each (`PayloadRef`), so it stays small however large runs get. Payload objects
are zstd-compressed JSON keyed by their SHA-256 under the tenant
(`tenant-shard=<n>/tenant=<t>/blobs/sha256=<hex>.json.zst`), so the same content is stored once.
The ticker deletes objects nothing refers to once they are a day old.

Every run payload is in the blob store; the database holds references only.

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__BLOB__BUCKET` | unset: the filesystem store (dev and test only) | **set it** | API, ticker | artifacts go to this GCS bucket exactly when it is set (Application Default Credentials; `STORAGE_EMULATOR_HOST` points the client at an emulator) | `acme-agent-runs-artifacts` |
| `RUNS__BLOB__RETENTION_DAYS` | `7` | yes | API, ticker | days an ended run's artifacts are kept before the ticker deletes them | `30` |
| `RUNS__BLOB__ROOT` | `.blob` | yes (dev) | API, ticker | without a bucket, the filesystem store's directory, shared by both processes | `/var/lib/agent-runs/blobs` |

## Limits (`RUNS__LIMITS__*`)

Renamed from `RUNS__RUNS__*`. For one release, an old name still works and logs one warning at
startup naming its new name; the new name wins when both are set. The next release drops the
old names.

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__LIMITS__MAX_RUN_SECONDS` | unset: no platform maximum | yes | API, ticker | the most working time any run may take (time `RUNNING`, across attempts); a run's own `timeout_seconds` may only be shorter | `3600` |
| `RUNS__LIMITS__CONCURRENCY_PER_KEY` | `1` | yes | API | how many of a tenant's runs sharing a `concurrency_key` may be `RUNNING` at once. A conversation's session (`POST /v1/runs/{id}/finish` with `session`) expects one turn at a time: above `1`, two turns of one conversation can run at once, and the second to end finds the session moved on (`session.reason: stale`, not written) | `2` |
| `RUNS__LIMITS__MAX_RUNNING_PER_TENANT` | unset: no cap | yes | API | the most runs one tenant's workers may hold at once; a claim past it is `204`. Fair share between tenants needs no setting | `50` |
| `RUNS__LIMITS__RETENTION_DAYS` | unset: kept forever | **set it** in production | ticker | days an ended run is kept, with its resolutions, events and payload objects (unset, the store grows with every run) | `90` |

## Schedules (`RUNS__SCHEDULES__*`)

How schedules fire. Unset, each is the policy the service always had (the constants it was
hard-coded as: `cadence.MIN_INTERVAL`, `cadence.JITTER_MAX`, `MAX_CONSECUTIVE_FAILURES`). The
wait after a retryable failed fire is not a setting: it is fixed at 5 min doubling per failure
to at most 1 h (`FIRE_RETRY_BASE`, `FIRE_RETRY_CAP`, ADR 0004). The two limits are **on** by default, at the platform's
per-organisation figures (a tenant is an organisation): 50 schedules and 500 fires a day; `0`
turns either off. `Settings` refuses a jitter
that is not under the floor (a fire jittered past the next tick would skip it). A caller reads the policy in force, and where its tenant stands, with `GET
/v1/schedules/policy` (`runs.schedules.policy()`); each limit refuses with its own code.

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__SCHEDULES__MIN_INTERVAL_SECONDS` | `3600` | yes | API | the floor: a cadence firing more often than this (measured on its real occurrences) is `422 CADENCE_TOO_FREQUENT`, `details` `min_interval_seconds` and the cadence's `interval_seconds`. A schedule is an unattended loop, so it may be lowered but never under `300`: per-minute schedules stay refused | `900` |
| `RUNS__SCHEDULES__JITTER_SECONDS` | `60` | yes | API, ticker | each schedule fires a stable 0 to this many seconds after its tick (a hash of its id), so schedules sharing a tick spread out; `0` fires on the tick | `30` |
| `RUNS__SCHEDULES__MAX_FAILED_FIRES` | `3` | yes | API, ticker | fires in a row that could not queue a run before the schedule pauses itself | `5` |
| `RUNS__SCHEDULES__MAX_PER_TENANT` | `50` (`0`: no limit) | yes | API | the most schedules one tenant may have: a create of a new one past it is `409 SCHEDULE_LIMIT`, `details` `max_per_tenant` and `schedule_count` (a create of one it has still answers `200`) | `0` |
| `RUNS__SCHEDULES__MAX_FIRES_PER_DAY` | `500` (`0`: no limit) | yes | API, ticker | the most runs one tenant's schedules may fire in a UTC day, by the ticker or by hand: past it the fire queues nothing and is recorded on the schedule (`last_error` `FIRES_PER_DAY`, `details` `max_fires_per_day`, `fires_today`, `day`; `POST /fire` is `409 FIRES_PER_DAY` with the same `details`), which is armed for its next occurrence and never paused for it. Counted while on (from zero when turned on); `0` counts nothing | `10000` |

## Webhooks (`RUNS__WEBHOOKS__*`)

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__WEBHOOKS__ALLOW_PRIVATE_TARGETS` | unset: `true` in `dev` only | derived | API, ticker | deliver to hosts that resolve to private, loopback or link-local addresses (receivers inside the deployment's network) | `true` |
| `RUNS__WEBHOOKS__SECRET_OVERLAP_HOURS` | `24` | yes | API | after a rotation, how long the old secret signs deliveries too; `0` the new one only | `48` |
| `RUNS__WEBHOOKS__DEAD_RETENTION_DAYS` | `7` | yes | ticker | how long a dead delivery is kept to be redelivered | `14` |

## Rate limit (`RUNS__RATE_LIMIT__*`)

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__RATE_LIMIT__PER_MINUTE` | `3000` | yes | API | each tenant's request budget, refilled per minute, one per tenant in PostgreSQL and shared by every worker of every replica (`429` + `Retry-After` when empty); `0` turns it off | `6000` |
| `RUNS__RATE_LIMIT__BURST` | `500` | yes | API | the most requests the budget holds at once | `1000` |

## Ticker (`RUNS__TICKER__*`)

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__TICKER__HEARTBEAT_FILE` | unset: a per-process file in the temp directory | **set it** for a liveness probe | ticker, probe | the file the ticker touches every tick and `python -m agent_runs.heartbeat` reads | `/run/agent-runs/ticker.beat` |
| `RUNS__TICKER__METRICS_PORT` | unset: none | yes | ticker | serve the ticker's Prometheus metrics on this port | `9100` |

## Observability (`RUNS__OBSERVABILITY__*`)

| Variable | Default | Automatic? | Read by | What it does | Example |
|---|---|---|---|---|---|
| `RUNS__OBSERVABILITY__LOG_LEVEL` | `INFO` | yes | API, ticker | log level | `WARNING` |
| `RUNS__OBSERVABILITY__LOG_JSON` | `true` | yes | API, ticker | `false` for the console renderer | `false` |

## Outside the service

| Variable | Default | Read by | What it does |
|---|---|---|---|
| `RUNS_URL` | `http://localhost:8090` | the SDK (`RunsClient()`), the harness | where agent-runs is; `RunsClient(base_url=)` wins |
| `TRELLIS_API_KEY` | unset | the SDK, the harness | the `X-API-Key` the SDK sends; `RunsClient(api_key=)` wins. Never logged |
| `MEMORY_URL` | unset | the API (when `RUNS__MEMORY__URL` is unset), the harness, the memory SDK | the Memory Service, by its platform-wide name |
| `RUNS_PORT`, `RUNS_DB_PORT` | `8090`, `5442` | `docker compose` (`make up`) | host ports of the API and PostgreSQL |
| `RUNS_TEST_ADMIN_URL` | `postgresql://memory:memory@localhost:5432/postgres` | the test suite, the examples | the admin connection that creates their databases |
| `RUNS_TEST_DB` | `agent_runs_tests` | the test suite | the test database's name (dropped and recreated per run) |
| `RUNS_EXAMPLES_DB` | `agent_runs_examples` | the examples | the examples' database's name (dropped and recreated per example) |

The SDK's own defaults (a 10 s timeout, 3 retries, a 60 s lease, a 25 s graceful stop) are
constructor arguments and constants, listed in
[the SDK's README](../sdk/python/README.md#configuration-and-tenants).
