# Executor Business Messaging and Binding

Date: 2026-10-13

## Intent

One scheduler coordinates multiple experiment, collection and parsing executors.
Every task reports acceptance, actual start and terminal result. The scheduler
correlates each event to its exact node attempt before advancing dependencies.
No resource registration, capacity management or automatic experiment retry is
introduced. Preserve homepage sizes, positions and themes.

Collection initially means obtaining already-produced experiment files or
database records. An operation that starts a physical measurement belongs to an
experiment node, not a passive collection node. Device drivers and production
data-access credentials remain the responsibility of external executor services.

## Binding and Topics

Reuse NodeDefinition.executor.gateway_id as the logical executor identity, rather
than adding an incompatible top-level executor_id field to MessageEnvelope.
Node ID identifies the workflow instance; gateway ID identifies the recipient.
Adapter ID identifies the supported implementation and is also validated.

Each new-protocol executor consumes one exact command topic:
`<prefix>.commands.<gateway_id>`. All executors publish results to
`<prefix>.events`; poison or ownership-invalid messages use `<prefix>.dlq`.
The topic layout is N logical executor topics plus two shared infrastructure
topics, not three request topics and three response topics per workflow.

Example bindings:

| Node | gateway_id | Command topic |
| --- | --- | --- |
| Experiment on device01 | device-01 | scheduler-test.commands.device-01 |
| Experiment on device02 | device-02 | scheduler-test.commands.device-02 |
| Passive collection | collector-01 | scheduler-test.commands.collector-01 |
| Parsing | parser-01 | scheduler-test.commands.parser-01 |

An executor implementing both experiment and collection handlers can handle both
operations on its one command topic. If an agent controls several physical
devices, physical component IDs remain node configuration, not consumer-group
identities. A gateway ID is not the hostname or a random process instance ID.

Use stable, distinct consumer groups per namespace/logical executor. Equivalent
replicas of the same executor share that group and durable command history;
different devices must not compete and discard each other's commands. Scheduler
replicas retain one logical events group. Command keys use node_run_id and result
keys use run_id. Partition ordering is not hardware occupancy control.

## Explicit Business Start Events

Keep existing transport message types: command.execute, command.cancel,
command.query and node.accepted/started/progress/completed/failed/cancelled/
needs_attention. New business metadata lives inside payload, preserving the
strict envelope's existing top-level fields.

| Operation | Business start | Business completion | Business failure |
| --- | --- | --- | --- |
| experiment.execute | experiment.started | experiment.completed | experiment.failed |
| data.collect | data.collect.started | data.collect.completed | data.collect.failed |
| data.parse | data.parse.started | data.parse.completed | data.parse.failed |

New execute commands include payload.operation. New results include
payload.operation and payload.business_event consistent with message_type.
For example, node.started plus operation experiment.execute has business_event
experiment.started. Acceptance uses the matching .accepted name and must not
be reported as actual start. Cancellation/uncertainty/progress names are derived
consistently from the same business namespace. Model messages remain supported
as a separate operation but are not prerequisites for this three-stage workflow.

All messages copy immutable run_id, workflow_version_id, node_id, node_run_id,
command_id, attempt, gateway_id and adapter_id. Each event uses its own stable
message_id for replay. occurred_at is timezone-aware and denotes the actual
event time, not scheduler receive time. Existing transport size limits remain.

## Nodes and Workflow

- instrument_task maps to experiment.execute.
- Add an explicit data_collect node for dispatched passive collection. It binds
  to a device-kind gateway with kafka_gateway or explicit simulator adapter.
  Required inputs describe experiment result/source context; output is a declared
  package-reference port. Validate collection configuration and port schemas.
- data_parse maps to data.parse and binds to a compute-kind parsing executor.
- Existing data_upload remains a distinct upload/result node. Do not reinterpret
  old upload nodes as dispatched collection or mutate historical graphs.
- Preserve model_inference, internal joins, conditions and manual approvals.

Typical dependency chain: experiment -> collection -> parsing. Chains for distinct
devices may run in parallel; an all-success join releases downstream work only
after every required parsed result is valid. The graph defines dependencies;
the event handler must not hard-code one universal three-step sequence.

Collection output includes a retrievable package/artifact reference, checksum
where applicable, instrument, run/batch/sample identity and collection metadata.
Do not put raw binary files, access credentials or arbitrary local paths into
Kafka. Parsing uses independently configured access to approved data sources.
The initial local test path supports explicitly labeled simulated collection;
it does not introduce a production filesystem/remote-data connector.

## Scheduler and Executor Handling

Executors validate topic, supported operation, recipient, pinned ports/config and
expiry, then durably accept/deduplicate command_id before acknowledging delivery.
Actual start is emitted only when work begins, not on command receipt. Persist
results and event outbox atomically; same-event retransmission retains its ID.
The scheduler validates result operation/name against the pinned node/attempt,
not against the latest draft or an untrusted event field alone.

- accepted: record acceptance; do not start execution timer or downstream nodes.
- started: mark that node running and record reported start time; do not release
  collection/parsing yet. Processing a valid completion without an earlier start
  is allowed because delivery/reordering may hide intermediate events.
- completed: validate declared outputs and exact source ownership; atomically
  store results and advance graph dependencies/create next outbox messages.
- failed: retain error on the corresponding node and stop new downstream work.
- malformed/contradictory/foreign events: quarantine without altering another node.
- timeout: needs_attention, not an automatic new experiment command. Late valid
  completion may resolve uncertainty under existing state rules.
- duplicate/late progress must not overwrite a terminal result or reopen a node.

Use durable inbox deduplication; commit database changes before Kafka offsets.
No exactly-once physical execution claim. Existing durable cancellation tombstone
requirements remain mandatory for real gateways.

## Versioning and Safe Migration

Pin messaging_version (1 legacy, 2 business/per-executor protocol) in immutable
published workflow graphs and command snapshots. Historical graphs/commands
without the field mean version1. New test templates explicitly request version2;
do not change route semantics for existing published versions in place.

Version1 keeps existing gateway device topics and shared model/parse topics plus
legacy event payloads. Version2 uses commands.<gateway_id> for every executor and
requires explicit compatible business metadata. Legacy metadata-free events must
not bypass validation for version2 attempts. Do not trust an event's self-declared
version when deciding whether business validation is required.

External workers can enable legacy-topic subscriptions explicitly where needed;
legacy shared compute topics retain the existing one-logical-executor-per-role
restriction. Version2 logical executors use their own topic/group and do not
compete for unrelated legacy commands. Leave old topics/data intact; no automatic
replay or rewrites of existing pending commands.

Update engine routing, topic provisioning, namespace claim filters and domain
consumer subscriptions together. Existing simulator/model/parser executors and
health reporting must understand the configured contract before a new test
workflow is bound. No automatic restart of original services or real devices.

## Frontend and Verification

Use existing node editor executor fields for gateway/adapter binding. Add the
collection type to the available palette; preserve current layout and geometry.
Show distinct business-start labels through runtime metadata without treating
acceptance as start. Preserve messaging_version during draft normalize/save and
published graph round-trips.

Test two different executors, two operations on one executor, same-type node
instances, separate acceptance/start/completion, reverse result order, duplicates,
wrong operation/recipient/command/attempt, durable cancellation and startup-topic
creation. Prove v1 compatibility and v2 strict validation. Local end-to-end tests
must use the isolated MySQL/Kafka namespace and explicit simulated devices, never
production equipment. Do not treat successful topic creation as a completed
experiment/collection/parsing test.

## Review Boundary

The conversational business design has been accepted. This written spec must be
reviewed before the implementation plan. No protocol changes or running-service
migration have been performed by writing this document.
