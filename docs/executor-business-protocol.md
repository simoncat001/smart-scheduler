# Executor Business Messaging

One scheduler coordinates multiple logical executors without checking equipment
capacity or reservations. A published V2 graph routes every command to its exact
`executor.gateway_id`; the scheduler receives all results on one events topic.
Equipment drivers, physical safety and production collection remain external.

## Workflow and Topics

The explicit simulation template is `GET /api/v1/workflow-templates/experiment-data`:
`instrument_task -> data_collect -> data_parse`. Select the business template in
the builder, configure gateways/config/ports, save, validate, publish and bind the
version to a schedule. Publishing/binding alone does not start an experiment.

| Node | Operation | Default gateway | Command topic |
| --- | --- | --- | --- |
| Experiment | `experiment.execute` | `device-01` | `scheduler-test.commands.device-01` |
| Collection | `data.collect` | `collector-01` | `scheduler-test.commands.collector-01` |
| Parsing | `data.parse` | `parser-01` | `scheduler-test.commands.parser-01` |

Shared topics: `scheduler-test.events` and `scheduler-test.dlq`. The prefix is
deployment configuration, not part of the business payload. A V2-only set of
published graphs requires those two shared topics plus one per distinct executor.
An empty database or any retained V1 version also keeps the shared parser topic. Existing topics are never deleted. Publishing new versions is discovered
by the embedded topic reconciliation loop when creation is explicitly enabled.

Several nodes may share a gateway and topic. Several independent executors must
have different gateway IDs; a gateway names a recipient, not a physical resource.
V2 parser workers use this same per-executor route. Command keys
remain `node_run_id`; event keys remain `run_id`.

## Lifecycle and Result Handling

The envelope's `schema_version` stays 1. The graph's `messaging_version: 2` is
copied into command payloads alongside `operation`. Events additionally include
`business_event`; keep the generic `message_type`, do not rename it.

| Meaning | message_type | Experiment business_event | Collection business_event | Parsing business_event |
| --- | --- | --- | --- | --- |
| Durable acceptance | `node.accepted` | `experiment.accepted` | `data.collect.accepted` | `data.parse.accepted` |
| Actual start | `node.started` | `experiment.started` | `data.collect.started` | `data.parse.started` |
| Valid result | `node.completed` | `experiment.completed` | `data.collect.completed` | `data.parse.completed` |
| Failure | `node.failed` | `experiment.failed` | `data.collect.failed` | `data.parse.failed` |

Accepting/queuing a command is not proof the equipment or collection started.
External executors emit started only after their real start is confirmed; use that
instant as the timezone-aware `occurred_at`. Built-in simulated/compute workers
emit started when claiming their execution path. They do not prove physical start.

Only valid completed outputs release downstream dependencies. Acceptance, start
and progress never release them. A valid completion without a delivered start
event is allowed; delayed acceptance/progress cannot regress running/terminal
state. Runtime labels show 实验开始 / 数据采集开始 / 数据解析开始 for V2 running nodes;
acceptance remains 已接收. Runtime `started_at` comes from the current attempt.
Existing correlated HTTP instrument/upload results derive the same V2 metadata
from their attempt; their generated start timestamp is server receipt time rather
than a physical timestamp. Use Kafka started events for exact reported device time.

V2 execution deadlines start at the actual start timestamp, not acceptance. If an
accepted executor never confirms start, the existing `acceptance_seconds` also
bounds this confirmation wait. Timeout records needs_attention with no automatic
physical replay or new attempt. Valid late completion can resolve uncertainty.

## External Executor Contract

1. Subscribe only to `<prefix>.commands.<gateway_id>` using your configured ID.
   Enforce this recipient and adapter locally. Replicas of the same role/executor
   share the existing derived group and durable job state; different IDs do not.
2. Validate expiry, pinned descriptor, operation, declared inputs and exact scope:
   `run_id`, `workflow_version_id`, `node_id`, `node_run_id`, `attempt`,
   `command_id`, `gateway_id`, `adapter_id`. Reject conflicting reuse of IDs.
3. Persist command-ID deduplication and acceptance before committing the Kafka
   offset. Persist each outgoing event in an outbox. Redelivery must not start
   equipment twice. Use stable event message IDs for the same semantic event.
4. Copy every correlation field unchanged into each event. Use UTC/timezone-aware
   timestamps and preserve `operation` and `messaging_version`. Send on the shared
   events topic. Complete with `payload.outputs` keyed by declared output ports;
   fail with `payload.error`. Do not put equipment credentials in messages.
5. Handle `command.cancel` with its original command ID, business metadata and
   `require_cancellation_tombstone: true`. Persist a tombstone even if execute has
   not arrived. After restart, late execute must not start. Confirm physical stop
   before reporting `node.cancelled`; unresolved physical state is needs_attention.

The scheduler validates business names/operation/version against the immutable
attempt command, not the latest draft. Wrong recipient, node, command, attempt,
version, adapter, operation or business name is quarantined without advancing the
workflow. Topic validation uses the actual Kafka source, never a payload claim.

Complete schema-validated example commands and accepted/started/completed/failed
events for all three operations are in
[executor-business-messages.json](examples/executor-business-messages.json).
They use simulation bindings and example UUIDs/timestamps: replace them with the
real received command context, not another run. Failed and completed examples are
alternative outcomes, not an instruction to emit both.

Collection config names `source_kind` (`artifact` or `manage_db`) and `source_id`
(a configured identifier). This is not an arbitrary path/URI or production data
connector. The simulator copies one experiment input into a visibly simulated
DataPackage-compatible reference, preserving run/sample/batch/instrument/source
identity. Its synthetic observation lets the existing parser validate locally.
The collector requires exactly one required experiment input (no default) and
one required package output. Completion validates run/sample/batch/instrument,
explicit component identity, configured source metadata and a nonempty artifact
or record reference before releasing parsing; optional SHA256 must be valid hex.
Real equipment/collector nodes must use an external `kafka_gateway` implementation;
the built-in runner refuses that adapter rather than substituting simulation.

## Worker Setup and Compatibility

Run from the backend with an initialized isolated MySQL database and matching
Kafka prefix/settings. Embedded publisher/events may stay inside the API; do not
also start duplicate standalone publisher/events roles.

```sh
python -m app.workflows.worker simulator --executor-id device-01 --messaging-version 2 --enable-simulator
python -m app.workflows.worker simulator --executor-id collector-01 --messaging-version 2 --enable-simulator
python -m app.workflows.worker parser --executor-id parser-01 --messaging-version 2
```

Simulator requires explicit enablement. Each run uses the messaging protocol of its published graph.

Omitted graph version and omitted worker option retain V1. The legacy parser route is `<prefix>.parse.commands`; legacy device
routes already use their gateway. V1 `data_upload` is unchanged and is not silently
converted to `data_collect`, which requires V2. Old envelope bodies remain valid
only for V1 attempts. Metadata-free replies cannot downgrade a V2 attempt.

Publish a new V2 version for migration and retain historical graphs, in-flight
command JSON and pending hardware messages. Keep V1 executors/routes for old runs,
using separate logical IDs for new V2 deployments; do not deploy mixed-mode
replicas under one executor/group. Drain and reconcile old commands deliberately.
The currently running local Kafka test processes remain V1 until separately
upgraded. Unit/mock transport checks cover the full simulated chain, but do not
establish real Kafka/MySQL delivery races or real equipment behavior.
