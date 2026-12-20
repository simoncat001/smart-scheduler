# Compact Experiment Runs Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans to implement this bounded compatibility fix inline.

**Goal:** Newly launched ellipsometer coordinate/measurement and XRD workflows communicate with compact-v1 receivers.

**Architecture:** Reuse the existing compact-v1 codec with node identity. Ordinary one-shot workflows opt into it when every node is a V2 external Kafka experiment/parser with collection completion. Configure the three requested draft nodes with that completion policy. Preserve frozen commands and historical versions.

**Tech Stack:** Existing FastAPI, SQLAlchemy, Pydantic and Kafka adapter; no new dependencies.

**Spec:** User request to change the platform to compact-v1; wire contract in `docs/compact-executor-protocol.md`.

## Constraints and review focus

- No real experiment, command resend, or consumer-offset change during verification.
- Preserve node IDs, split ellipsometer gateway IDs, topics, data ports, credentials and symlinks.
- Preserve the existing ellipsometer test validation and legacy full-envelope behavior.
- Verify compact receipt correlation, coordinate transfer, duplicate completion and terminal schedule pause.
- Verify an idempotent retry of an old run preserves its original full-envelope contract.
- Repository has no Git metadata; keep source backup in external storage instead of creating a worktree or commit.

## Task: Enable compatible ordinary workflows and deploy

- [x] Add isolated tests in `backend/tests/test_compact_experiment_runs.py`: real outbox serialization, compact accepted/started/collecting/completed, sequential coordinate transfer, invalid identity, idempotent old runs and unsupported graphs.
- [x] Run the tests and observe failure because ordinary workflows omit the compact marker.
- [x] Update `WorkflowRunService.start` in `backend/app/workflows/runs.py` to select the existing codec for compatible graphs.
- [x] Run focused compact/run suites, then the full backend suite. Record any existing failures.
- [x] Review the change; update `docs/compact-executor-protocol.md`.
- [x] Update only the requested drafts' completion policies, restart the backend, and verify read-only health/configuration. Leave existing runs and sent commands untouched.

## Evidence

RED: new suite reported six expected failures (full envelope instead of compact and compact receipts quarantined), three compatibility cases passed.

GREEN: new suite plus `test_compact_protocol.py`, `test_workflow_runs_api.py` and `test_ellipsometer_test_flow.py` passed, exit 0.

Ruling: reuse the existing collection-completion compact contract instead of broadening the codec to non-collection tasks. This matches the receivers' collecting/completed lifecycle and avoids weakening existing validation; only the requested editable drafts are configured during rollout.

Initial full suite: 455 passed, 12 failed. Replaced only `WorkflowRunService.start` with the saved original in an isolated test process, disabled outbound sockets, and reproduced all 12 failures. Full and baseline logs are under external `cache/compact-experiment-runs-{full-suite,baseline-failures}.log`.

Independent review found one P2: flattened parameter-name collisions could strand previously valid full-envelope commands. Added five failing collision cases plus a non-conflicting runtime-input case; fixed the eligibility guard to preserve full envelopes on conflicts. No other findings.

Final focused suite: **77 passed** in 5.35s. Final full suite, with outbound sockets blocked: **461 passed, 12 failed** in 98.43s; all twelve match the original-code baseline failures. Log: `$HOME/.local/share/smart_scheduler/cache/compact-experiment-runs-final-suite.log`.

The unchanged failures are:

- `test_scheduler_feedback.py::test_recommendation_engine_suggests_higher_temperature_when_metric_below_target`
- `test_scheduler_feedback.py::test_recommendation_api_and_patch_update_schedule`
- `test_scheduler_feedback.py::test_tizrnbv_recommendation_prefers_sputter_calibration_when_eds_drifts`
- `test_scheduler_feedback.py::test_tizrnbv_recommendation_uses_mat_model_first_batch_candidate`
- `test_scheduler_feedback.py::test_tizrnbv_feedback_enriches_workflow_progress`
- `test_scheduler_feedback.py::test_instrument_upload_service_auto_completes_round_when_all_data_ready`
- `test_scheduler_feedback.py::test_instrument_upload_api_auto_completes_round`
- `test_scheduler_feedback.py::test_edge_context_and_data_package_api`
- `test_scheduler_feedback.py::test_data_package_ingest_reads_live_manage_db_payload`
- `test_scheduler_feedback.py::test_build_run_view_refreshes_manage_db_snapshot`
- `test_workflow_api.py::test_cancellation_survives_late_start_and_timeout_keeps_uncertainty`
- `test_workflow_api.py::test_cancel_only_run_expires_to_attention`

Rollout: ellipsometer draft revision 3 and XRD draft revision 2 now use collection completion. Published-version and existing-attempt hashes were unchanged. Backend restarted as PID 32718; API health, frontend proxy and Kafka metadata checks passed. Rehearsed the saved graphs in a temporary isolated SQLite database and verified compact-v1 serialization for both workflows. Outbox remained 91 sent, 0 pending/publishing; no real run or command resend was performed.
