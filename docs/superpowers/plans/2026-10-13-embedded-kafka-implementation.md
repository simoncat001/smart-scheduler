# Embedded Kafka Messaging Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans or superpowers:subagent-driven-development to implement this plan task-by-task. Track steps using the checkboxes below.

**Goal:** Backend startup optionally provisions Kafka topics and manages publisher/events loops without separate operator terminals.

**Architecture:** A FastAPI-owned controller elects a single embedded owner with a dedicated MySQL advisory-lock connection. Dedicated blocking threads reuse the existing durable publisher and consumer. Kafka topic administration is isolated from lifecycle management; the broker and domain executors remain external.

**Tech Stack:** Python 3.12, FastAPI lifespan, SQLAlchemy, local MySQL, confluent-kafka AdminClient/Producer/Consumer, pytest.

**Spec:** `docs/superpowers/specs/2026-10-13-embedded-kafka-design.md`

## Global Constraints

- Embedded messaging and automatic topic creation both default to false.
- MySQL runtime only; isolated unit tests may use temporary SQLite with injected lock providers.
- No database initialization/reset, .env rewrite, live worker activation or equipment execution during tests.
- No scheduler ticking or model/parser/simulator startup by the embedded controller.
- Preserve homepage layout/themes and existing HTTP contracts.
- Preserve inbox identity, outbox leases, explicit offset acknowledgement and cancellation behavior.
- Kafka broker remains external. Do not delete or alter existing topics.
- No local Git repository exists; record task completion in the existing external development ledger. Do not initialize Git or push without a new request.

## Review Focus

- Simultaneous API workers and hot reload: only the lock owner starts embedded loops; standby eventually takes ownership after clean release.
- Lock-connection loss during delivery: stop new work, preserve uncertain delivery identities, drain old loops before reacquiring.
- Malformed or foreign outbox routes: never create arbitrary topics or silently mark their messages sent.
- Broker outage after initial success: broker health becomes degraded, HTTP remains responsive, reconnect does not erase queued messages.
- Shutdown during publish/commit: no early DB disposal or lock release while a worker still owns in-flight work.

## Test Command

From `backend`, use `/opt/anaconda3/envs/dev/bin/python -m pytest -o cache_dir=$HOME/.local/share/smart_scheduler/cache/pytest` with the existing external `PYTHONPYCACHEPREFIX` and `MPLCONFIGDIR`. Use fakes for Kafka; no real endpoints in unit tests.

### Task 1: Configuration and Topic Provisioning

**Files:** Modify `backend/app/config.py`, `backend/app/workflows/kafka.py`; create `backend/app/workflows/topics.py`, `backend/tests/test_embedded_topics.py`.

**Interfaces:**
- Add `Settings.messaging_enabled: bool = False`.
- Add KafkaSettings fields `auto_create_topics=False`, `topic_partitions=1`, `topic_replication_factor=1`, `admin_timeout_seconds=5`, `reconcile_interval_seconds=10`, `reconnect_interval_seconds=5`.
- Environment suffixes: `KAFKA_AUTO_CREATE_TOPICS`, `KAFKA_TOPIC_PARTITIONS`, `KAFKA_TOPIC_REPLICATION_FACTOR`, `KAFKA_ADMIN_TIMEOUT_SECONDS`, `KAFKA_RECONCILE_INTERVAL_SECONDS`, `KAFKA_RECONNECT_INTERVAL_SECONDS`, all under `SMART_CHEDULER_`.
- Validate partitions 1..128, replication 1..10, admin timeout 1..30, reconciliation/reconnect 1..300; booleans retain the existing environment parsing convention.
- `required_topics(session, prefix: str) -> set[str]`: four base topics plus instrument gateway routes from immutable WorkflowVersion graphs and validated command outbox envelopes. Require matching prefix, node gateway and command route; reject malformed routes rather than trusting arbitrary topic strings.
- `TopicProvisioner(settings: KafkaSettings, admin=None)`; `ensure(topics: set[str]) -> None`: inspect bounded metadata, create only missing topics if enabled; otherwise report missing topics. Existing partitions/replication are preserved. TOPIC_ALREADY_EXISTS is success; other errors raise sanitized provisioning failure.

- [x] Write tests asserting default flags false; all bounded settings reject invalid values; base topics exactly match the prefix; adding a published simulator gateway adds one matching command topic; unrelated/invalid routes cannot expand the managed set.
- [x] Write fake AdminClient tests asserting repeated ensure never deletes/alters topics, existing-topic races succeed, disabled provisioning never calls create_topics, and auth/network failures are bounded and sanitized.
- [x] Run `tests/test_embedded_topics.py` and confirm expected missing-interface/behavior failures.
- [x] Implement the interfaces; verify installed confluent-kafka admin API against official version-matched documentation before using it.
- [x] Rerun topic tests plus `tests/test_kafka_messaging.py`; record results before moving on.

### Task 2: Owned Lifecycle and Durable Loops

**Files:** Create `backend/app/workflows/embedded.py`, `backend/tests/test_embedded_messaging.py`; modify `backend/app/main.py` and, only if necessary, add backward-compatible stop/batch-size hooks to `backend/app/workflows/messaging.py`.

**Interfaces:**
- `MySQLOwnership(engine, prefix: str)` with `acquire() -> bool`, `is_owner() -> bool`, `close() -> None`. Use one dedicated physical connection, `GET_LOCK(name, 0)`, connection-ID ownership checks, and explicit RELEASE_LOCK on that connection. Hash DB identity/prefix into a <=64-byte lock name. Do not reconnect implicitly and assume the new connection still owns the old lock.
- `EmbeddedMessaging(database, settings, *, ownership_factory=MySQLOwnership)` with `start() -> None`, `stop() -> None`, `health() -> dict`. Provide internal injectable Kafka client factories for deterministic tests.
- Controller snapshots are thread-safe; supervisor handles standby, ownership checks and loop recovery. Each worker owns its Kafka client, independent session and bounded heartbeat/publication cycle. Provision before publication, using a small bounded batch instead of draining 100 long publications in one shutdown cycle.
- Reuse OutboxPublisher and EventConsumer, including DB-before-offset behavior. DB/Kafka failures close/recreate affected clients and retain durable state. All retries honor the stop signal.
- FastAPI lifespan starts the controller only when enabled and the initialized MySQL workflow schema is valid; starts no domain executor. Stop off the event loop and dispose DB only after controller completion. Disabled mode never constructs Kafka/admin clients.
- Bound Kafka metadata/admin, polling, delivery and offset calls. Configure the lock connection's connection/read/write timeouts. Shutdown timeout must be derived from these operation bounds; if a loop has not exited, do not release ownership or dispose a DB still being used.

- [x] Write tests asserting disabled startup creates no Kafka clients; enabled SQLite runtime/invalid workflow schema rejects startup; mocked broker outage does not block API requests.
- [x] Write lock tests asserting simultaneous controllers start one publisher/events pair; standby takes over only after stopped loops release ownership; a lost lock connection prevents further ownership assumptions.
- [x] Write lifecycle tests asserting stop signals all loops, closes each owned client once, stops heartbeats and releases the lock before database disposal. Inject failure during delivery/DB commit and assert unchanged message IDs and no early acknowledgement.
- [x] Write recovery tests asserting broker loss degrades status, reconnect resumes persisted work, and neither startup nor recovery calls schedule dispatch or domain executors.
- [x] Run new tests to verify RED; implement minimal interfaces and lifespan integration; rerun new tests and existing messaging/workflow scheduling tests to verify GREEN.
- [x] Record evidence and any real-MySQL concurrency verification gaps.

### Task 3: Health Contract, Documentation and Final Verification

**Files:** Modify `backend/app/workflows/api.py`, `backend/README.md`, `docs/kafka-workflows.md`, `docs/workflow-executors.md`; create `backend/tests/test_embedded_health.py`.

**Interfaces:**
- Existing messaging-health response keeps outbox/inbox counts and worker fields. Add `embedded` snapshot with enabled/state/owner fields, sanitized error and topic status. Reflect reachable/degraded broker evidence separately from heartbeat freshness. Preserve existing external-worker behavior when embedded mode is disabled.
- State values: disabled, standby, starting, running, degraded, stopping, stopped. Do not expose raw connection URLs, credentials or envelopes.
- Docs show enabling messaging/topic creation explicitly before `python main.py`, using an isolated MySQL test DB/topic prefix, retaining external workers for domain execution, and disabling duplicate external publisher/events deployment.

- [x] Add failing tests for disabled/standby/running/degraded health snapshots, existing-field compatibility and redaction; assert a live thread alone cannot imply broker success.
- [x] Implement API integration and docs. Do not add frontend layout or feature changes.
- [x] Run all new tests plus workflow definition/runtime/API/scheduling/messaging/executor tests. Run the full backend suite and separately report the known ten pre-existing scheduler-feedback failures; do not weaken tests.
- [x] Verify actual homepage still loads with messaging disabled; mocked integration proves no automatic experiment creation. Do not turn on live message publication during this verification.
- [x] Obtain one independent final review of lifecycle, locking, routing and shutdown behavior; fix findings and rerun affected tests.
- [x] Update development ledger with final evidence. Real disposable MySQL/Kafka failover/integration checks remain explicitly unverified unless the user separately authorizes that environment.

## Execution Handoff

Recommended: native inline execution, because the three tasks share configuration,
topic-provisioning and lifecycle contracts. One independent final reviewer checks
the complete change. Review this plan and choose native execution or task-by-task
subagent execution before implementation.
