# Stuck run recovery

Goal: stopped automatic scheduling must retain timeout monitoring; unresolved runs need a confirmed termination/list cleanup path.
Constraints: preserve command/version snapshots and audit; no real equipment tests, no shared-topic purge for an individual run; do not terminate live instances during verification.

1. RED isolated API tests: timeout-only monitoring, scoped preview, state-change conflict, acknowledgement, idempotent termination, sibling/foreign-run isolation, no late event advance.
2. Add deadline-only lifecycle monitor independent of scheduler-enabled/mode and Kafka readiness. Expose monitor health without starting automatic rounds.
3. Add preview and terminate APIs, lock using engine schedule→execution→run order; token reflects locked state/outbox. Definite termination invalidates pending execute and closes platform instance; sent messages require acknowledgement and explicit stop-unconfirmed result.
4. UI dialog: impact counts, dispatched-message acknowledgement, frozen retry request persisted to sessionStorage, actionable pending status. Keep normal delete for terminal records.
5. Focused/full backend, UI tests/build, mocked browser cases, independent review, fix findings; stage/deploy with preserved flags and immutable snapshots. Read-only live checks only.
Review focus: publisher in-flight race, wrong parent, stale preview, lost-response retry, monitor shutdown/error recovery, no automatic experiment dispatch, no acknowledgement falsely implying equipment stop.
