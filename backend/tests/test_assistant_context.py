import json

from app.assistant_runtime.context import build_memory_context, estimate_text_tokens


def test_protects_recent_turns_and_recalls_older_identifier_and_chinese_terms():
    history = [
        {"question": "EDS 组分偏差处理流程", "answer": "由节点 eds_b 审核。", "private_payload": "internal"},
        {"question": "咖啡机维护", "answer": "已完成。"},
        {"question": "工位人员安排", "answer": "已确认。"},
        {"question": "登记排班", "answer": "今天值班。"},
    ]
    context = build_memory_context("回到 EDS 组分偏差处理，eds_b 呢？", history, recent_turns=1)
    assert context["recent_turns"] == [history[-1]]
    assert context["recalled_turns"][0] == {"question": history[0]["question"], "answer": history[0]["answer"]}
    assert context["omitted_turns"] == 2
    assert "private_payload" not in str(context)


def test_budget_covers_whole_projection_and_keeps_both_sides_of_newest_turn():
    history = [{"question": "硬度测量记录。" * 500, "answer": "测量完成。" * 1000} for _ in range(10)]
    context = build_memory_context("硬度", history, token_budget=320)
    assert estimate_text_tokens(json.dumps(context, ensure_ascii=False)) <= 320
    assert context["recent_turns"]
    assert all(row["question"] and row["answer"] for row in context["recent_turns"])
    assert "省略" in str(context)


def test_redacts_credentials_and_does_not_return_empty_or_unmatched_old_rows():
    turns = [
        {"question": "模型", "answer": "api_key=test-only-credential"},
        {"question": "本轮情况", "answer": "运行中。"},
    ]
    context = build_memory_context("模型", turns, recent_turns=1)
    assert context["recalled_turns"][0]["answer"] == "[REDACTED]"
    assert "test-only-credential" not in str(context)
    assert build_memory_context("无关", turns, recent_turns=1)["recalled_turns"] == []


def test_token_estimate_counts_cjk_densely():
    assert estimate_text_tokens("1234") == 1
    assert estimate_text_tokens("表征EDS") == 3


def test_explicit_note_context_returns_only_relevant_scoped_notes_within_budget():
    from app.assistant_runtime.context import build_note_context

    notes = [{"id": "a", "text": "XRD 峰位偏移。"}, {"id": "b", "text": "EDS 采集。"},
             {"id": "c", "text": "XRD api_key=hidden"}]
    assert build_note_context("XRD", notes) == [{"memory_ref": "a", "text": "XRD 峰位偏移。"}]
    assert build_note_context("EDS", notes) == [{"memory_ref": "b", "text": "EDS 采集。"}]
    assert build_note_context("XRD", notes, token_budget=3) == []
