"""Create or verify the byte-for-byte reference bundle for the pinned smart-desktop source."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
from zipfile import ZIP_STORED, ZipFile, ZipInfo


ORIGIN = "git@gitee.com:simoncat001/smart-desktop.git"
BRANCH = "codex/memory-evidence-20261031"
COMMIT = "6f1383cc88b1789897797cc9579d4caabf863b39"
STEM = "smart-desktop-assistant-source-" + COMMIT[:12]

# Full original conversation, memory, Hermes host and Python loop trees. No
# workspace configuration, stored records, model weights or registered device/script tools.
TREES = (
    "backend/agent/conversation/", "backend/agent/memory/", "backend/agent/hermes/",
    "backend/libs/hermes-core/src/hermes_core/", "backend/libs/hermes-core/tests/",
)
TURN = set("""
__init__ bounded_loop_expander chat_context_projection cognitive_runtime cognitive_tool_results
command_progress_guard context_budget context_budget_gate context_degradation context_manifest context_manifest_store
conversation_history_tools loop_progress memory_detail_tool model_gateway model_output_budget model_request_binding
model_response_failure parameter_errors prompt_assembler question_tools read_result_budget run_history_tools
runtime_context tool_discovery tool_failure tool_policy turn_artifact_tools turn_cognitive_execution turn_events turn_tool_registry
""".split())
MODEL_TYPES = set("""
agent_episode agent_identity agent_memory agent_soul_version command_receipt context_manifest execution_event
memory memory_maintenance_job
""".split())
MIGRATIONS = set("001 002 003 004 005 006 007 008 009 010 011 012 013 014".split())
EXTRA = {
    "backend/libs/hermes-core/LICENSE", "backend/libs/hermes-core/pyproject.toml",
    "backend/libs/hermes-core/README.md", "backend/libs/hermes-core/README.zh-CN.md",
    "backend/libs/hermes-core/SOURCE_NOTES.md", "backend/libs/hermes-core/MANIFEST.in",
    "backend/app/models/multimodal_memory.py", "backend/app/models/operation_memory.py",
    "backend/app/models/kasse_types/kasse_lexical_term.py", "backend/app/services/kasse_lexical_tokenizer.py",
    "backend/app/services/llm_request_budget.py", "backend/tests/test_session_journal.py",
}


def selected(path):
    if path in EXTRA or path.startswith(TREES):
        return True
    parent, _, name = path.rpartition("/")
    if not name.endswith(".py"):
        return False
    stem = name[:-3]
    if parent == "backend/agent/turn":
        return stem in TURN
    if parent == "backend/app/services":
        return stem.startswith("conversation")
    if parent == "backend/app/models/agent_types":
        return stem in MODEL_TYPES or stem.startswith("conversation")
    return parent == "backend/migrations/alembic/versions" and stem.split("_", 1)[0] in MIGRATIONS


def git(repo, *args, stdin=None):
    return subprocess.run(["git", "-C", str(repo), *args], input=stdin, check=True,
                          stdout=subprocess.PIPE).stdout


def source_files(repo):
    entries = []
    for item in git(repo, "ls-tree", "-rz", COMMIT).split(b"\0"):
        if not item:
            continue
        meta, name = item.split(b"\t", 1)
        path = name.decode("utf-8")
        if selected(path):
            mode, kind, oid = meta.decode("ascii").split()
            if mode not in {"100644", "100755"} or kind != "blob":
                raise ValueError(f"unsupported reference entry: {path}")
            entries.append((path, oid))
    if not EXTRA.issubset({p for p, _ in entries}):
        raise ValueError("required reference files missing")
    ordered = sorted(entries)
    stream = io.BytesIO(git(repo, "cat-file", "--batch", stdin="".join(oid + "\n" for _, oid in ordered).encode("ascii")))
    files, manifest = {}, []
    for path, oid in ordered:
        actual_oid, kind, size = stream.readline().decode("ascii").split()
        content = stream.read(int(size))
        if actual_oid != oid or kind != "blob" or len(content) != int(size) or stream.read(1) != b"\n":
            raise ValueError(f"invalid Git object: {path}")
        files[path] = content
        manifest.append({"path": path, "git_blob": oid, "bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()})
    return files, manifest


REFERENCE = """# smart-desktop upstream source reference

Repository: git@gitee.com:simoncat001/smart-desktop.git
Branch: codex/memory-evidence-20261031
Commit: 6f1383cc88b1789897797cc9579d4caabf863b39

Paths beginning with backend/ preserve the original Git blob bytes. MANIFEST.json
records their blob IDs, byte lengths and SHA-256 hashes. This is a study and
comparison archive. Install the separately distributed scheduler assistant wheel
to run the reusable runtime.

backend/libs/hermes-core contains the portable loop, model/tool/session ports,
contracts, original tests and original LICENSE. The other code belongs to the
smart-desktop application. Conversation persistence, event recovery, compaction,
memory governance, MCP/skill registration and retrieval depend on that host's
SQLAlchemy models and services. Several memory adapters also require its KASSE,
Pixeltable, embedding workers and event projections. The original Hermes MCP
host includes generic stdio and network transports. The original memory tree
includes platform-specific embedded PostgreSQL lifecycle code. These modules
require the upstream host, its dependencies and its operational configuration.

The turn subset covers model/context budgets, history, artifact/memory reads,
tool policy, gateway and registry governance. Instrument controllers, desktop
automation, generic script execution tools, experiment dispatchers, credentials,
runtime databases, project settings and model assets are outside the selection.
Some original files import these omitted peers. Selected Alembic revisions are
historical schema references for the smart-desktop host and are not migrations
for the scheduler database. Use upstream access and licensing terms for the
original files; the included Hermes Core LICENSE applies to its own package.
"""


def bundle(repo):
    files, hashes = source_files(repo)
    manifest = json.dumps({"origin": ORIGIN, "branch": BRANCH, "commit": COMMIT, "files": hashes},
                          indent=2, ensure_ascii=False).encode("utf-8") + b"\n"
    files.update({"MANIFEST.json": manifest, "REFERENCE.md": REFERENCE.encode("utf-8")})
    buffer = io.BytesIO()
    with ZipFile(buffer, "w", compression=ZIP_STORED) as archive:
        for name in sorted(files):
            entry = ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            entry.create_system = 3
            entry.external_attr = 0o100644 << 16
            archive.writestr(entry, files[name])
    return {STEM + ".zip": buffer.getvalue(), STEM + ".manifest.json": manifest}, len(hashes)


def write_atomic(path, contents):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        name = Path(temp.name)
        try:
            temp.write(contents)
            temp.close()
            os.replace(name, path)
        finally:
            name.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository", type=Path, help="local Git repository containing the pinned commit")
    parser.add_argument("outdir", type=Path)
    parser.add_argument("--verify", action="store_true", help="compare existing archive and manifest to the pinned Git blobs")
    args = parser.parse_args()
    outputs, count = bundle(args.repository)
    if not args.verify:
        args.outdir.mkdir(parents=True, exist_ok=True)
    for name, contents in outputs.items():
        path = args.outdir / name
        if args.verify:
            if not path.is_file() or path.read_bytes() != contents:
                parser.exit(1, f"verification failed: {name}\n")
        else:
            write_atomic(path, contents)
        print(f"{hashlib.sha256(contents).hexdigest()}  {path}")
    print(f"{'Verified' if args.verify else 'Archived'} {count} original files at {COMMIT}")


if __name__ == "__main__":
    main()
