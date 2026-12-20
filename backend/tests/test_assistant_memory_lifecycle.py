import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from app.assistant_runtime.errors import StoreConflictError, StoreNotFoundError
from app.assistant_runtime.storage import AssistantStore


def test_evidence_is_scoped_revision_pinned_and_forget_removes_history(tmp_path):
    url = f"sqlite:///{tmp_path / 'memory.sqlite'}"
    store = AssistantStore(url)
    with store.turn("owner") as turn:
        first = turn.remember("  XRD 结果必须复核。")
        assert turn.remember("xrd  结果必须复核！")["id"] == first["id"]
        session_id = turn.session_id
    assert store.remember("owner", session_id, "XRD 结果必须复核")["id"] == first["id"]
    store.close()
    store = AssistantStore(url)
    with store.turn("owner") as turn:
        delivered = asyncio.run(turn.memory.recall_context("XRD"))[0]
        ref = delivered["detail_ref"]
        assert turn.memory.read_recalled_detail(ref, max_chars=3)["text"] == "XRD"
    assert store.read_memory_detail("owner", ref)["text"] == "XRD 结果必须复核。"
    with pytest.raises(StoreNotFoundError):
        store.read_memory_detail("elsewhere", ref)
    changed = store.update_memory("owner", first["id"], "EDS 需要复核", expected_revision=1)
    assert changed["revision"] == 2
    with pytest.raises(StoreNotFoundError):
        store.read_memory_detail("owner", ref)
    with pytest.raises(StoreConflictError):
        store.update_memory("owner", first["id"], "不能覆盖", expected_revision=1)
    assert [row["action"] for row in store.memory_audit("owner", first["id"])] == ["remember", "revise"]
    store.forget_memory("owner", first["id"])
    with pytest.raises(StoreNotFoundError):
        store.memory_audit("owner", first["id"])
    store.close()


def test_refutation_expiry_and_independent_provenance(tmp_path):
    store = AssistantStore(f"sqlite:///{tmp_path / 'notes.sqlite'}")
    with store.turn("scope") as t1:
        a = t1.remember("EDS 应复核")
    with store.turn("scope") as t2:
        b = t2.remember("EDS 应复核")
    assert a["id"] != b["id"]
    with store.turn("scope") as t:
        assert len(asyncio.run(t.memory.recall_context("EDS"))) == 1
    store.change_memory_lifecycle("scope", a["id"], "refute", expected_revision=1)
    store.change_memory_lifecycle("scope", b["id"], "set_expiry", expected_revision=1,
                                 expires_at=datetime.now(UTC) + timedelta(days=1))
    with store.turn("scope") as t:
        assert [hit["memory_ref"] for hit in asyncio.run(t.memory.recall_context("EDS"))] == [b["id"]]
    store.change_memory_lifecycle("scope", b["id"], "expire", expected_revision=2)
    with store.turn("scope") as t:
        assert asyncio.run(t.memory.recall_context("EDS")) == []
    with pytest.raises(ValueError):
        store.remember("scope", t1.session_id, "api_key=fixture-only")
    store.close()


def test_legacy_note_reads_and_revises_without_destructive_migration(tmp_path):
    from sqlalchemy import insert
    from app.assistant_runtime.storage import _Memory

    url = f"sqlite:///{tmp_path / 'legacy.sqlite'}"
    store = AssistantStore(url)
    with store.turn("scope") as turn:
        sid = turn.session_id
        turn.record_turn("before upgrade", "ok")
    with store.engine.begin() as connection:
        connection.execute(insert(_Memory).values(id="legacy", session_id=sid, text="XRD 核对样品",
                                                  updated_at="2026-01-01T00:00:00+00:00"))
    old = store.list_memories("scope")[0]
    assert old["revision"] == 1 and store.read_memory_detail("scope", old["detail_ref"])["text"] == old["text"]
    assert store.remember("scope", sid, "xrd 核对样品。")["id"] == "legacy"
    store.update_memory("scope", "legacy", "EDS 核对样品", expected_revision=1)
    audit = store.memory_audit("scope", "legacy")
    assert len(audit) == 2 and all("text" not in record for record in audit)
    assert audit[0]["checksum"] != audit[1]["checksum"]
    store.close()


def test_detail_budget_and_in_flight_retraction(tmp_path):
    store = AssistantStore(f"sqlite:///{tmp_path / 'refs.sqlite'}")
    with store.turn("scope") as owner:
        item = owner.remember("EDS " + "X" * 1800)
    with store.turn("scope") as consumer:
        with pytest.raises(StoreNotFoundError):
            consumer.memory.read_recalled_detail(item["detail_ref"])
        hit = asyncio.run(consumer.memory.recall_context("EDS"))[0]
        ref = hit["detail_ref"]
        assert consumer.memory.read_recalled_detail(ref, max_chars=1800)["next_offset"] is not None
        assert len(consumer.memory.read_recalled_detail(ref, max_chars=300)["text"]) == 200
        with pytest.raises(ValueError, match="额度"):
            consumer.memory.read_recalled_detail(ref)
    with store.turn("scope") as consumer:
        asyncio.run(consumer.memory.recall_context("EDS"))
        store.change_memory_lifecycle("scope", item["id"], "refute", expected_revision=1)
        with pytest.raises(StoreNotFoundError):
            consumer.memory.read_recalled_detail(ref)
    store.close()
