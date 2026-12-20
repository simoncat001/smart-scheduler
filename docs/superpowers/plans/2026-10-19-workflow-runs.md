# Workflow → Run Instances Implementation Plan

> For agentic workers: use superpowers:executing-plans inline; final independent review.

Goal: stable workflow identity with multiple immutable run instances and two-level navigation.
Architecture: existing Definition/Version/Run ownership; version and Schedule remain internal compatibility mechanisms.
Tech Stack: FastAPI, SQLAlchemy, Vue Options API.
Spec: ../specs/2026-10-19-workflow-runs.md
Global Constraints: no Git repository; external file backups instead of commits. No secrets, equipment commands, destructive migration, or replacement of storage symlinks.
Review Focus: retry after edits, wrong-parent access, single-run finalization, frozen snapshots, editor navigation, pending requests and historical API compatibility.

1. Backend: add failing API tests for grouping, ownership, retry/conflict and snapshot isolation. Add run service, summaries, rename and scoped endpoints. Preserve compact protocol. Run focused tests.
2. Frontend: add API/client retry tests, management list and scoped run list. Route homepage to workflow catalog; editor saves/starts same workflow and honors selected ID. Existing runtime monitor remains. Run UI tests/build and isolated browser checks.
3. Verification: full backend suite, UI tests/build, independent review, fix material findings. Deploy staged UI and restart backend preserving configuration; read-only live checks and immutable-record hashes.
