"""Design decisions, named once. Deployment facts (URLs, secrets, ports, the connection
budget) are settings (``settings.py``); nothing here differs between deployments."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

# --------------------------------------------------------------------------- the wire

#: The caller's credential. It names the tenant it speaks for, unless it is a platform key.
#: Spelled as the Memory Service spells it; header names are case-insensitive, so
#: ``X-Api-Key`` is the same header.
HEADER_API_KEY: Final = "X-API-Key"
#: The tenant a platform key acts for. A tenant key may send it only to agree with itself.
HEADER_TENANT: Final = "X-Trellis-Tenant"
#: The caller's request id, echoed on every response and quoted in every problem; a client
#: that sends none (or one that is not an id) gets a generated one.
HEADER_REQUEST_ID: Final = "X-Request-ID"
#: Seconds a client waits before repeating a request a dependency could not serve (a 503):
#: long enough for a database failover or a restarted key registry to come back, short
#: enough that a worker's lease outlives a couple of retries.
RETRY_AFTER_SECONDS: Final = 5
#: The longest the readiness probe waits for the database before answering 503.
READY_TIMEOUT_SECONDS: Final = 3.0

#: How long an introspected key is trusted before the registry is asked again: the longest
#: a revoked key keeps working here.
KEY_CACHE_SECONDS: Final = 60.0
#: How long past its cache entry a key the registry accepted keeps working while the
#: registry cannot be asked (unreachable, or answering 5xx): a brief outage or overload of the
#: memory service does not stop every run's heartbeat. The longest a key revoked during such an
#: outage keeps working here is this plus :data:`KEY_CACHE_SECONDS`; a refused key is never
#: kept past its own entry.
KEY_STALE_SECONDS: Final = 300.0
#: How long a refused key stays refused without asking again.
KEY_NEGATIVE_CACHE_SECONDS: Final = 10.0
KEY_INTROSPECTION_TIMEOUT_SECONDS: Final = 3.0
#: Opening a connection to the registry, within the timeout above.
KEY_CONNECT_TIMEOUT_SECONDS: Final = 2.0
#: Connections to the registry: introspection is one small GET per uncached key, so a few
#: kept alive (30 s, under the usual 60 s idle timeout of a load balancer) carry it.
KEY_MAX_CONNECTIONS: Final = 100
KEY_MAX_KEEPALIVE: Final = 20
KEY_KEEPALIVE_SECONDS: Final = 30.0
#: Keys cached per process (least recently used goes first).
MAX_CACHED_KEYS: Final = 10_000

#: A page of runs or schedules.
DEFAULT_PAGE: Final = 50
MAX_PAGE: Final = 500

# --------------------------------------------------------------------------- the database

#: Connections one process (an API worker, the ticker) opens when no budget is set
#: (``RUNS__DATABASE__CONNECTION_BUDGET``): 9 kept, 9 more under a burst and 2 for the
#: payload registry.
DB_CONNECTIONS_PER_PROCESS: Final = 20
#: The share of a process's connections kept for the payload registry's own pool (one in
#: ten, at least one): a payload is registered, in a short transaction of its own, while the
#: request that writes it may hold a connection and a row lock, so it must never wait for a
#: second connection of the pool the requests hold theirs from.
DB_REGISTRY_SHARE: Final = 10
#: Seconds a request waits for a pooled connection before a 503.
DB_POOL_TIMEOUT_SECONDS: Final = 5.0
#: Seconds after which a pooled connection is replaced rather than reused: under the idle
#: timeout of anything between the service and PostgreSQL (a proxy, a load balancer).
DB_POOL_RECYCLE_SECONDS: Final = 300
#: Seconds to open a connection to PostgreSQL.
DB_CONNECT_TIMEOUT_SECONDS: Final = 5
#: Milliseconds after which PostgreSQL cancels a statement (a 503 here): one slow query
#: cannot hold a connection, and a row lock, indefinitely.
DB_STATEMENT_TIMEOUT_MS: Final = 15_000

# --------------------------------------------------------------------------- run events

#: The most events one append may carry.
MAX_EVENTS_PER_APPEND: Final = 500
#: Events per object of an ended run's compacted log: a page, so reading one (at most
#: ``MAX_PAGE`` events) reads the object it starts in and at most the next, never the log.
EVENT_CHUNK: Final = MAX_PAGE
#: How often a stream looks for new events of its run, and how long it stays quiet before it
#: sends a comment, so proxies and load balancers keep the connection open.
EVENT_POLL_SECONDS: Final = 0.5
EVENT_KEEPALIVE_SECONDS: Final = 15.0
#: How long one stream lasts before the service ends it (without ``end``); the client
#: reconnects with the last position it saw (``Last-Event-ID``). Bounds what one connection
#: holds across deploys and idle timeouts.
EVENT_STREAM_SECONDS: Final = 300.0

# --------------------------------------------------------------------------- artifacts

#: The largest artifact one upload may carry (an ``ask`` table, a diff, a report).
MAX_ARTIFACT_BYTES: Final = 50 * 1024 * 1024
#: The most an uploaded payload object (a checkpoint's segment) may decompress to, read from
#: its header before it is decoded to be checked: a few compressed bytes cannot make the
#: service hold what they claim to expand to.
MAX_PAYLOAD_DECODED_BYTES: Final = 64 * 1024 * 1024
#: How long a run's artifacts outlive the run: a reviewer can still open what a finished run
#: asked about, and a page built from a kept result can still be reopened and clicked; after
#: that the ticker deletes them.
ARTIFACT_RETENTION: Final = timedelta(days=30)
#: The role of the key (the Memory Service's registry) that may add an artifact to a paused
#: run: the tenant's service principal (a harness or its UI backend), not a user or admin.
PAUSED_ARTIFACT_ROLE: Final = "service"

# --------------------------------------------------------------------------- the queue

#: A lease a worker may ask for. Short enough that a dead worker's run is back on the queue
#: within minutes; long enough that a heartbeat every third of it is cheap.
MIN_LEASE_SECONDS: Final = 5
MAX_LEASE_SECONDS: Final = 3600
DEFAULT_LEASE_SECONDS: Final = 60
#: Lapsed leases after which a run is failed instead of re-queued: a run that kills every
#: worker that claims it would otherwise take the fleet down in turn. Only lapses count, not
#: attempts: a person's answer starts an attempt too, and review rounds are not crashes.
MAX_LEASE_LAPSES: Final = 5
#: How long an answered run that was held before it paused may run unheld: whoever continues
#: it in its own process holds it with its first heartbeat, at once; past this nobody did (the
#: process that ran it stopped while it waited), and the ticker ends it. A default lease: a
#: continuing process that is slow to start still makes it.
RESUME_GRACE: Final = timedelta(seconds=DEFAULT_LEASE_SECONDS)
#: The wait before a run whose lease lapsed may be claimed again, doubling per lapse up to the
#: cap (jittered): a run that kills its worker is not handed straight to the next one.
LAPSE_RETRY_BASE: Final = timedelta(seconds=5)
LAPSE_RETRY_CAP: Final = timedelta(minutes=1)
#: Times a queued run that its worker ended ``ERROR`` with a retryable error goes back on the
#: queue before the error stands: a blip (a model's rate limit, a dependency restarting) is
#: retried, a failure that keeps coming back is not retried forever.
MAX_ERROR_RETRIES: Final = 3
#: The wait before each of those retries, doubling up to the cap (jittered): 10 s, 20 s, 40 s.
ERROR_RETRY_BASE: Final = timedelta(seconds=10)
ERROR_RETRY_CAP: Final = timedelta(minutes=10)

#: Runs of one tenant sharing a ``concurrency_key`` that may be RUNNING at once, unless the
#: deployment says otherwise (``RUNS__LIMITS__CONCURRENCY_PER_KEY``): one, so a thread's second
#: message waits for its first run.
CONCURRENCY_PER_KEY: Final = 1

# --------------------------------------------------------------------------- the ticker

#: How often the ticker comes round. The worst-case lateness of a schedule, a run past its
#: deadline, a lapsed lease and an overdue interrupt.
TICK_SECONDS: Final = 5.0
#: Rows each sweep handles per tick; the rest wait for the next one, so one tick is bounded.
SWEEP_BATCH: Final = 100
#: Consecutive failed ticks (the database, not one schedule) before the ticker backs off.
BREAKER_THRESHOLD: Final = 5
BREAKER_COOLDOWN: Final = timedelta(minutes=2)
#: The heartbeat file is touched after every tick; the probe calls the loop dead past this.
HEARTBEAT_MAX_AGE_SECONDS: Final = 60.0

# --------------------------------------------------------------------------- schedules

#: Consecutive failed fires before a schedule pauses itself, unless the deployment says
#: otherwise (``RUNS__SCHEDULES__MAX_FAILED_FIRES``). Three is "not a blip".
MAX_CONSECUTIVE_FAILURES: Final = 3
#: The wait after a retryable failed fire, doubling per failure up to the cap (ADR 0004).
#: Fixed, not a setting.
FIRE_RETRY_BASE: Final = timedelta(minutes=5)
FIRE_RETRY_CAP: Final = timedelta(hours=1)
#: The lowest a deployment may set the cadence floor (``RUNS__SCHEDULES__MIN_INTERVAL_SECONDS``,
#: one hour unless set): a per-minute unattended loop is refused whatever the floor.
MIN_SCHEDULE_FLOOR: Final = timedelta(minutes=5)
#: The schedules one tenant (an organisation) may have, and the runs its schedules may fire in
#: a UTC day, unless the deployment says otherwise (``RUNS__SCHEDULES__MAX_PER_TENANT``,
#: ``MAX_FIRES_PER_DAY``; 0 turns either off): the platform's per-organisation limits.
SCHEDULES_PER_TENANT: Final = 50
SCHEDULE_FIRES_PER_DAY: Final = 500
#: How far ahead of the clock a fire may claim to be for: a replica's clock a little ahead,
#: not a typo'd year that would retire the schedule.
MAX_FIRE_SKEW: Final = timedelta(minutes=1)

# --------------------------------------------------------------------------- webhooks

#: Subscriptions per tenant: the fan-out of one event is bounded.
MAX_WEBHOOKS_PER_TENANT: Final = 20
WEBHOOK_TIMEOUT_SECONDS: Final = 10.0
#: How long a ticker holds a delivery it is sending; past it another ticker may send it.
WEBHOOK_LEASE: Final = timedelta(seconds=2 * WEBHOOK_TIMEOUT_SECONDS)
#: Attempts per delivery, including the first, spaced by the one backoff helper (15 s,
#: 30 s, 1 min, 2 min, 4 min, 8 min): about a quarter of an hour of receiver downtime.
WEBHOOK_ATTEMPTS: Final = 7
WEBHOOK_RETRY_BASE: Final = timedelta(seconds=15)
WEBHOOK_RETRY_CAP: Final = timedelta(minutes=10)
#: Receiver answers worth another attempt: a 5xx, or the receiver asking for time.
WEBHOOK_RETRYABLE: Final = frozenset({408, 429, 500, 502, 503, 504})
#: How long a delivery given up on is kept, dead, for a tenant to list and redeliver, unless
#: the deployment says otherwise (``RUNS__WEBHOOKS__DEAD_RETENTION_DAYS``).
WEBHOOK_DEAD_RETENTION: Final = timedelta(days=7)
