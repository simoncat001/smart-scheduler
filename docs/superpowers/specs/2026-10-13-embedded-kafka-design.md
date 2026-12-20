# Embedded Kafka Messaging Service

Date: 2026-10-13

## Intent and Scope

Starting the backend should be sufficient to run topic provisioning, command
publication and workflow event reception when explicitly enabled. Operators
should not need separate publisher/events terminals. The Kafka broker remains
external. Model, parser and equipment/simulator executors remain separate.
Homepage geometry/themes and equipment-resource management are out of scope.
No automatic experiment scheduling is enabled by this feature.

## Lifecycle

- Add an embedded messaging controller owned by FastAPI lifespan, after database
  initialization and before database disposal. Reuse existing OutboxPublisher,
  EventConsumer, Kafka connection settings and worker heartbeat conventions.
- Run blocking Kafka operations in dedicated background threads, not the HTTP
  event loop. Each loop owns its Kafka client and uses independent DB sessions.
- Default embedded messaging to disabled for compatibility. Enabling it requires
  MySQL and the already-initialized workflow schema. Invalid configuration/schema
  fails explicitly; an unreachable Kafka broker degrades messaging without
  blocking the HTTP server indefinitely.
- A dedicated MySQL advisory-lock connection elects one embedded controller for
  each database/topic namespace. Other API processes report standby and recheck
  ownership. Do not release ownership before its loops have stopped. Loss of
  the lock connection stops owned loops before another ownership attempt.
- This does not claim exactly-once network delivery or physical execution;
  existing durable inbox identities, outbox leases and consumer groups remain
  mandatory. External publisher/events commands remain compatible, but operators
  should use one deployment mode rather than deliberately starting both modes.
- Shutdown stops new work, waits for bounded in-flight processing, closes clients,
  marks heartbeats stopped, releases the dedicated lock and then disposes the DB.
  Delivery uncertainty retains the same durable message ID for recovery.

## Topic Provisioning

- Use confluent-kafka AdminClient with the existing connection/security settings.
- Provision events, dlq, model.commands and parse.commands for the configured
  prefix. Discover instrument gateway topics from published workflow versions
  and valid persisted outbox routes in that namespace.
- Reconcile periodically and before attempting publication to a new topic.
  Publishing must not rely on broker-side automatic topic creation.
- Topic creation is idempotent: already-existing is success. Never delete topics,
  truncate data, change existing partition counts or modify retention/ACLs.
- Validate names/routing and use bounded admin request timeouts. Only the enabled
  namespace is managed; arbitrary outbox strings cannot cause topic creation.
- Add validated partition/replication settings, defaulting to one each for local
  tests. Production must set these explicitly for its cluster. Auto-provisioning
  is separately configurable so externally provisioned clusters need no create ACL.

## Configuration and Health

- Add SMART_CHEDULER_MESSAGING_ENABLED (default false) and
  SMART_CHEDULER_KAFKA_AUTO_CREATE_TOPICS (default false), with validated topic
  partition/replication settings and bounded reconciliation/reconnect intervals.
- Keep scheduler_enabled/scheduler_mode independent: messaging can receive results
  and publish existing commands without ticking schedules or launching equipment.
- Extend existing messaging health without removing current fields. Expose
  enabled/standby/running/degraded/stopping states and sanitized provisioning and
  connection errors. Do not expose credentials, raw payloads or connection URLs.
- Distinguish broker reachability from worker heartbeat freshness. A broker error
  must not be reported as healthy simply because a thread remains alive.
- Document one-process startup and external-worker compatibility. Do not rewrite
  the existing .env or enable services against the user's live database as a test.

## Verification

- Test idempotent topic creation, gateway discovery, invalid/foreign routes,
  existing topic preservation and admin failures using mocked Kafka clients.
- Test lifecycle cleanup, API responsiveness during broker outage, recovery,
  single-owner/standby behavior and independent scheduling switches.
- Reuse messaging tests for DB failure before acknowledgement, duplicate events
  and unchanged outbox identities after uncertain delivery.
- Run real MySQL/Kafka integration only against an explicitly isolated test
  namespace/database. Mocked tests do not establish real lock/failover correctness.
- Frontend is unchanged; verify the existing homepage still loads. Keep known
  legacy test failures separate from new regressions.

## Approval Boundary

This document specifies the approved core-only scope. Implementation is complete
with explicit opt-in configuration; see backend/README.md. Live Kafka activation
and real MySQL/Kafka failover integration have not been performed. Approval of
implementation does not authorize real equipment activation.
