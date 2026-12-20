"""Project a scoped conversation into a bounded model context.

Adapted from smart-desktop 6f1383cc, specifically KasseLexicalTokenizer.terms,
KASSE lexical candidate ranking, context_budget.estimate_text_tokens,
memory_prompt_projection.truncate_summary and conversation_artifacts._SECRET_PATTERNS.
Storage controls scope. Only previous questions and answers are model-visible here.
"""

import json
import re
import unicodedata
from collections import defaultdict
from collections.abc import Mapping, Sequence

from .memory import is_recallable, normalize_assertion, safe_text

_CJK_DENSE_RE = re.compile("[\u1100-\u11ff\u2e80-\u9fff\ua960-\ua97f\uac00-\ud7af\uf900-\ufaff\uff00-\uffef]")
_LATIN_RE = re.compile(r"[a-z0-9]+(?:[_+.-][a-z0-9]+)*", re.IGNORECASE)
_CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]+")


def estimate_text_tokens(text: str) -> int:
    """Hermes-compatible rough estimate with dense CJK/Hangul accounting."""
    if text.isascii():
        return (len(text) + 3) // 4
    dense = len(text) - len(_CJK_DENSE_RE.sub("", text))
    sparse = len(text) - dense
    return dense + ((sparse + 3) // 4)


def _terms(text: str) -> dict[str, float]:
    normalized = unicodedata.normalize("NFKC", text).lower()
    weighted = defaultdict(float)
    for token in _LATIN_RE.findall(normalized):
        weighted[token] += 1.0
        for part in re.split(r"[_+.-]+", token):
            if len(part) >= 2:
                weighted[part] += 0.7
    for sequence in _CJK_RE.findall(normalized):
        if len(sequence) <= 12:
            weighted[sequence] += 1.5
        for char in sequence:
            weighted[char] += 0.2
        for size, weight in ((2, 1.0), (3, 0.65)):
            for index in range(len(sequence) - size + 1):
                weighted[sequence[index:index + size]] += weight
    return dict(weighted)


def _ranked_indices(query, texts):
    query_weights = _terms(query)
    terms = set(sorted(query_weights, key=lambda t: (-query_weights[t], t))[:64])
    if len(query.strip()) > 1:
        terms = {term for term in terms if len(term) >= 2}
    matches = []
    for index, text in enumerate(texts):
        # KASSE ranks first by number of matching terms, then summed field weights.
        weights = _terms(text)
        common = terms.intersection(weights)
        if common:
            matches.append((len(common), sum(weights[t] for t in sorted(common)), index))
    return [index for _, _, index in sorted(matches, reverse=True)]


def _truncate_summary(text, max_chars):
    if len(text) <= max_chars:
        return text
    marker = "[内容已省略]"
    available = max_chars - len(marker) - 1
    if available < 1:
        return ""
    kept = []
    used = 0
    for line in text.splitlines():
        # Keep structured fields and complete sentences intact where possible.
        parts = [line] if line.startswith("{") else re.split(r"(?<=[。！？；])|(?<=[.!?;])\s+", line)
        for part in parts:
            part = part.strip()
            if part and used + len(part) + bool(kept) <= available:
                kept.append(part)
                used += len(part) + (len(kept) > 1)
    if not kept:
        return text[:available] + " " + marker
    return "\n".join([*kept, marker])


def build_memory_context(
    query: str, turns: Sequence[Mapping], *, token_budget: int = 1600, recent_turns: int = 3
) -> dict:
    """Preserve recent complete pairs, then recall relevant earlier pairs within the same budget."""
    context = {"recent_turns": [], "recalled_turns": [], "omitted_turns": len(turns)}
    if token_budget < 32 or recent_turns < 0:
        raise ValueError("history context requires a 32-token budget and a non-negative window")
    history = []
    for row in turns:
        question, answer = safe_text(row.get("question")), safe_text(row.get("answer"))
        if question and answer:
            history.append({"question": question, "answer": answer})
    split = max(0, len(history) - recent_turns)

    def include(group, turn):
        remaining = token_budget - estimate_text_tokens(json.dumps(context, ensure_ascii=False))
        # Give each field room even when both sides contain dense CJK text.
        cap = min(700, (remaining - 20) // 2)
        while cap >= 16:
            item = {field: _truncate_summary(text, cap) for field, text in turn.items()}
            context[group].append(item)
            context["omitted_turns"] -= 1
            if estimate_text_tokens(json.dumps(context, ensure_ascii=False)) <= token_budget:
                return True
            context["omitted_turns"] += 1
            context[group].pop()
            cap //= 2
        return False

    for turn in reversed(history[split:]):
        if not include("recent_turns", turn):
            break
    context["recent_turns"].reverse()
    older_texts = (turn["question"] + " " + turn["answer"] for turn in history[:split])
    for index in _ranked_indices(safe_text(query), older_texts)[:4]:
        if not include("recalled_turns", history[index]):
            break
    return context


def build_note_context(query: str, notes: Sequence[Mapping], *, token_budget: int = 800) -> list[dict]:
    """Retrieve explicitly saved notes supplied by the scoped store (newest first)."""
    candidates = []
    seen = set()
    for note in notes:
        if not is_recallable(note):
            continue
        text = safe_text(note.get("text"))
        key = normalize_assertion(text)
        if key and text != "[REDACTED]" and key not in seen:
            item = {"memory_ref": note["id"], "text": text}
            if note.get("detail_ref"):
                item["detail_ref"] = note["detail_ref"]
            candidates.append(item)
            seen.add(key)
    candidates.reverse()
    selected = []
    for index in _ranked_indices(safe_text(query), (note["text"] for note in candidates))[:5]:
        note = candidates[index]
        overhead = estimate_text_tokens(json.dumps([*selected, {**note, "text": ""}], ensure_ascii=False))
        available = token_budget - overhead
        if available < 1:
            break
        excerpt = _truncate_summary(note["text"], min(600, available))
        if excerpt:
            trial = [*selected, {**note, "text": excerpt}]
            if estimate_text_tokens(json.dumps(trial, ensure_ascii=False)) <= token_budget:
                selected = trial
    return selected
