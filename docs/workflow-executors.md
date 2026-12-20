# Durable Domain Executors: Phase 6

For explicit V2 per-executor routing, experiment/collection/parser lifecycle names,
and the new simulation template, see [Executor Business Messaging](executor-business-protocol.md).
The shared compute-topic examples below are V1 compatibility mode only.

The original executor examples (2026-10-12) use local MySQL.
[Optional admission control](workflow-scheduling.md#智能调度中心) acts before command
creation and leaves the executor message format unchanged.

## Durable Execution Path

The engine freezes execution/version/node/attempt/command IDs, declared port
schemas, executor kind, timeouts and round context. A local parser or simulator
consumer reserves the exact inbox identity and commits one `ExecutorJob` plus
an acceptance-event outbox before acknowledging the Kafka message. Database
failure prevents acknowledgement.

A separate computation loop claims work and commits that claim, then invokes
adapters without database transactions or Kafka polling locks open. Short lease
renewals protect result ownership. Finish requires the current owner token and
live lease; stale/cancelled owners cannot overwrite results. Output/event outbox
persists atomically. Lost publication never creates a new execution job.
Transient result commit errors retain already-computed output and retry persistence
under the same token, without recomputation or a false failed event. Cancellation,
expiry or another owner fences that retry. If the process itself dies before
durable persistence, device uncertainty still requires reconciliation.

Invalid routing/ports, expired commands, changed-body ID reuse and poison messages
are refused/quarantined. Consumer recovery rejoins committed offsets; durable
inbox/job IDs cover redelivery. No HTTP execution or simulated-success fallback.
Old commands lacking immutable port/kind/timeout descriptors are refused, not
filled from the latest definition. Reconcile before creating a new pinned round;
no backfill/adoption was performed.

## Parser and Simulator

`data_parse` / `manage_db` takes one declared package-reference input and one
output. Reference includes `instrument_code` and usable observation/Manage DB
reference. Run/batch/sample must match the command. Existing parser/validation
uses the worker's own settings outside state transactions; no latest-run lookup
or legacy feedback completion.

Simulator requires explicit opt-in and adapter `simulator`; `kafka_gateway` is
rejected. No real device driver is called. Default materials nodes get synthetic
preparation/XRD/EDS/hardness outputs tagged `simulated: true`. Declared schemas
still apply; incompatible output fails visibly. This proves no equipment behavior,
calibration or actual Kafka connection.

## Explicit Workers

Publisher/events may alternatively run inside the API service using the explicit
[embedded messaging configuration](../backend/README.md#内置-kafka-消息服务).
In that mode omit the separate publisher/events commands below. Start engine,
parser and simulator workers separately. The Kafka broker is an external service. Use one deployment mode for message
collection/publication and an isolated namespace/database for testing.

After reviewing initialization and test-cluster setup, start the required workers explicitly.

```sh
/opt/anaconda3/envs/dev/bin/python -m app.workflows.worker engine
/opt/anaconda3/envs/dev/bin/python -m app.workflows.worker publisher
/opt/anaconda3/envs/dev/bin/python -m app.workflows.worker events
/opt/anaconda3/envs/dev/bin/python -m app.workflows.worker parser --executor-id parser-worker
/opt/anaconda3/envs/dev/bin/python -m app.workflows.worker simulator --executor-id device-gateway --enable-simulator
```

Domain executor ID must match the node's gateway ID; explicit
`SMART_CHEDULER_WORKER_EXECUTOR_ID` also supplies it. Equivalent replicas share
ID/group. Command groups differ from engine events. Each V1 compute topic is
shared by its executor type. Consumers reject commands addressed to a different
gateway. Prefer one logical gateway per V1 compute topic and one workflow
namespace/prefix per MySQL DB.

`--once` handles one acceptance cycle and at most one job. Continuous mode keeps
polling separate from computation. Job lease defaults to 120 seconds, bounded
5-3600 by `--job-lease-seconds`. Leases protect result ownership, not equipment
occupancy. API startup does not launch domain workers.

## Cancel and Recover

Cancel durably stores a terminal command-ID tombstone before acknowledgement/
offset commit, even when execute has not arrived. Late execute is refused across
restart. In-flight compute may finish locally, but its token is invalidated and
cannot publish completion. Terminal jobs are not reclaimed. Actual gateways need
the [same contract](kafka-workflows.md#gateway-message-contract) plus physical
reconciliation before reporting cancellation of equipment already running.

An expired computational lease can recover the same pure job/command under a new
token, not a new workflow attempt or automatic node-timeout retry. Old holders
cannot renew/finish after expiry. Running device/simulator work after lease loss,
and accepted commands that expire before start, become `needs_attention` and emit
`node.needs_attention`; device work is never automatically replayed. A deadline
does not authorize another physical start.

## Health and Verification

Workers record per-instance heartbeats. Messaging health reports fresh `online`,
stale/explicitly stopped `offline`, or `unknown` with no record, plus last-seen and
instances. This is freshness, not proof of device inactivity, live broker or job
success. Broker stays `unknown` (no probe). Heartbeats are excluded from message
backlog counts. No credentials/bootstrap addresses are exposed.

The isolated workflow tests cover historical command retirement, parser job recovery and transient result commit failure.
