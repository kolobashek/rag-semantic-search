from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
from qdrant_client.models import Filter

from rag_catalog.core.index_state_db import IndexStateDB
from rag_catalog.core.rag_core import _payload_index_type, apply_retrieval_preset
from rag_catalog.core.retrieval import prepare_passage_text, prepare_query_text
from rag_core import MAX_QUERY_LEN, RAGSearcher


def test_apply_retrieval_release_preset_preserves_explicit_overrides() -> None:
    cfg = apply_retrieval_preset(
        {
            "retrieval_preset": "release_v2",
            "retrieval_final_top_k": 25,
            "retrieval_reranker_enabled": True,
        },
        {"retrieval_preset", "retrieval_final_top_k", "retrieval_reranker_enabled"},
    )

    assert cfg["retrieval_pipeline"] == "v2"
    assert cfg["retrieval_bm25_enabled"] is True
    assert cfg["retrieval_final_top_k"] == 25
    assert cfg["retrieval_reranker_enabled"] is True
    assert cfg["retrieval_reranker_top_n"] == 0  # auto: max(limit*3, 30)
    assert cfg["retrieval_reranker_max_length"] == 256
    assert cfg["retrieval_reranker_fail_open"] is True


def test_reranker_defaults_are_consistent_between_default_config_and_preset() -> None:
    from rag_catalog.core.rag_core import DEFAULT_CONFIG, RETRIEVAL_PRESETS, reranker_top_n

    preset = RETRIEVAL_PRESETS["release_v2"]
    assert DEFAULT_CONFIG["retrieval_reranker_max_length"] == 256
    assert preset["retrieval_reranker_max_length"] == 256
    assert DEFAULT_CONFIG["retrieval_reranker_fail_open"] is True
    assert DEFAULT_CONFIG["retrieval_reranker_top_n"] == preset["retrieval_reranker_top_n"] == 0
    assert reranker_top_n(DEFAULT_CONFIG, 10) == 30
    assert reranker_top_n(DEFAULT_CONFIG, 20) == 60
    assert reranker_top_n({"retrieval_reranker_top_n": 5}, 10) == 10
    assert reranker_top_n({"retrieval_reranker_top_n": 40}, 10) == 40


def test_multilingual_e5_inputs_use_asymmetric_prefixes() -> None:
    model = "intfloat/multilingual-e5-small"

    assert prepare_query_text(model, "спецмайнинг") == "query: спецмайнинг"
    assert prepare_passage_text(model, "устав компании") == "passage: устав компании"
    assert prepare_query_text("sentence-transformers/all-MiniLM-L6-v2", "query") == "query"


def test_fulltext_runtime_requires_text_payload_index_type() -> None:
    assert _payload_index_type({"text": {"data_type": "text"}}, "text") == "text"
    assert _payload_index_type({"text": {"data_type": "keyword"}}, "text") == "keyword"
    assert _payload_index_type({"type": {"data_type": "keyword"}}, "text") == ""


class _FakeTelemetry:
    def __init__(self) -> None:
        self.search_calls = []
        self.fact_calls = []

    def log_search(self, **kwargs) -> None:
        self.search_calls.append(kwargs)

    def log_fact(self, **kwargs) -> None:
        self.fact_calls.append(kwargs)

    def get_search_feedback_scores(self, *, query: str, paths: list[str]) -> dict[str, int]:
        return {}


class _FakeEmbedder:
    def __init__(self, mode: str = "ok") -> None:
        self.mode = mode
        self.last_query = ""

    def encode(self, query, normalize_embeddings=True):
        self.last_query = query
        if self.mode == "raise":
            raise RuntimeError("embed failed")
        return SimpleNamespace(tolist=lambda: [0.1, 0.2, 0.3])


class _FakeQdrant:
    def __init__(self, mode: str = "ok") -> None:
        self.mode = mode
        self.last_kwargs = {}

    def query_points(self, **kwargs):
        self.last_kwargs = kwargs
        if self.mode == "raise":
            raise RuntimeError("qdrant failed")
        return SimpleNamespace(points=[])


class _FakeQdrantScroll:
    def __init__(self, payloads):
        self.payloads = payloads
        self.last_kwargs = {}

    def scroll(self, **kwargs):
        self.last_kwargs = kwargs
        return [SimpleNamespace(payload=payload) for payload in self.payloads], None


class _FakeReranker:
    def predict(self, pairs):
        return [10.0 if "target" in text else 1.0 for _query, text in pairs]


def _make_searcher(*, connected: bool, embed_mode: str = "ok", qdrant_mode: str = "ok") -> RAGSearcher:
    s = RAGSearcher.__new__(RAGSearcher)
    s.connected = connected
    s.collection_name = "catalog"
    s.config = {}
    s.telemetry = _FakeTelemetry()
    s._embedder = _FakeEmbedder(mode=embed_mode)
    s.qdrant = _FakeQdrant(mode=qdrant_mode)
    return s


@pytest.mark.parametrize("blocked_first", [False, True])
def test_acl_runs_before_duplicate_collapse_and_result_limit(blocked_first) -> None:
    searcher = _make_searcher(connected=True)
    paths = ["Allowed/report.txt", "Blocked/secret.txt"]
    if blocked_first:
        paths.reverse()
    searcher.qdrant.query_points = lambda **kwargs: SimpleNamespace(points=[
        SimpleNamespace(id=index, score=0.99 - index * 0.01, payload={
            "type": "txt_content", "full_path": path, "path": path,
            "filename": path.split("/")[-1], "text": "report", "content_hash": "same",
        }) for index, path in enumerate(paths)
    ])
    results = searcher.search("report", limit=1, result_filter=lambda rows: [
        row for row in rows if row.get("full_path", "").startswith("Allowed/")
    ])
    assert len(results) == 1
    assert results[0]["full_path"] == "Allowed/report.txt"
    assert "Blocked" not in str(results)


def test_legacy_content_date_filter_restores_date_from_state(tmp_path):
    from rag_catalog.core.retrieval.query_parser import parse_query
    searcher = _make_searcher(connected=True)
    searcher.config = {"qdrant_db_path": str(tmp_path)}
    db = IndexStateDB(str(tmp_path / "index_state.db"))
    db.upsert_many([{"full_path": "cloud:example", "mtime": datetime(2024, 1, 5).timestamp(),
                     "fingerprint": "a", "stage": "content", "status": "ok"}])
    rows = [{"full_path": "objects/example", "cloud_file_id": "example", "text": "report"}]
    assert len(searcher._apply_query_operators(parse_query("report after:2020-01-01"), rows, {})) == 1
    assert searcher._apply_query_operators(parse_query("report after:2025-01-01"), rows, {}) == []
    assert "modified" not in rows[0]


def test_search_not_connected_raises_connection_error() -> None:
    s = _make_searcher(connected=False)
    with pytest.raises(ConnectionError):
        s.search("abc", source="test")
    assert s.telemetry.search_calls[-1]["error"] == "not_connected"


def test_search_embed_error_raises_runtime_error() -> None:
    s = _make_searcher(connected=True, embed_mode="raise")
    with pytest.raises(RuntimeError):
        s.search("abc", source="test")
    assert "embed_error" in s.telemetry.search_calls[-1]["error"]


def test_search_qdrant_error_raises_runtime_error() -> None:
    s = _make_searcher(connected=True, qdrant_mode="raise")
    with pytest.raises(RuntimeError):
        s.search("abc", source="test")
    assert "qdrant_error" in s.telemetry.search_calls[-1]["error"]


def test_search_no_results_is_valid_empty_list_and_truncates_query() -> None:
    s = _make_searcher(connected=True)
    long_query = "x" * (MAX_QUERY_LEN + 50)
    out = s.search(long_query, source="test")
    assert out == []
    call = s.telemetry.search_calls[-1]
    assert call["query"] == long_query
    assert len(call["query_used"]) == MAX_QUERY_LEN
    assert "truncated_from=" in call["error"]
    assert call["details"] == {
        "channels": {
            "dense": 0,
            "numeric_exact": 0,
            "lexical": 0,
            "fulltext": 0,
            "merged": 0,
        },
        "relevance_gate": {
            "enabled": False,
            "input_count": 0,
            "output_count": 0,
            "rejected_count": 0,
            "rejected_by_reason": {},
        },
    }


def test_search_does_not_run_spreadsheet_numeric_scan_for_alphanumeric_model(monkeypatch) -> None:
    s = _make_searcher(connected=True)
    called = False

    def fake_scan(**_kwargs):
        nonlocal called
        called = True
        return []

    monkeypatch.setattr(s, "_spreadsheet_numeric_exact_scan", fake_scan)

    s.search("паспорт PC300", source="test")

    assert called is False


def test_search_does_not_scan_source_spreadsheets_for_numeric_query(monkeypatch) -> None:
    s = _make_searcher(connected=True)

    def fail_scan(**_kwargs):
        raise AssertionError("source spreadsheet scan must not run in the request path")

    monkeypatch.setattr(s, "_spreadsheet_numeric_exact_scan", fail_scan)

    assert s.search("СТС 9941 210904", source="test") == []


def test_search_sets_content_only_must_not_filter() -> None:
    s = _make_searcher(connected=True)
    s.search("abc", content_only=True, source="test")
    qf = s.qdrant.last_kwargs["query_filter"]
    assert isinstance(qf, Filter)
    assert qf.must_not and len(qf.must_not) == 1
    assert qf.must_not[0].key == "type"
    assert qf.must_not[0].match.value == "file_metadata"


def test_search_title_only_disables_content_only_filter_and_logs_original_query() -> None:
    s = _make_searcher(connected=True)
    s.search("expanded query", title_only=True, content_only=True, query_original="typed query", source="test")
    qf = s.qdrant.last_kwargs["query_filter"]
    assert isinstance(qf, Filter)
    assert not qf.must_not
    assert qf.should
    assert qf.should[0].key == "type"
    assert set(qf.should[0].match.any) == {"file_metadata", "folder_metadata"}
    call = s.telemetry.search_calls[-1]
    assert call["query"] == "typed query"
    assert call["query_original"] == "typed query"
    assert call["query_used"] == "expanded query"


def test_search_can_expand_query_in_core_pipeline(monkeypatch) -> None:
    from rag_catalog.core import llm

    s = _make_searcher(connected=True)
    s.config = {
        "llm_enabled": True,
        "llm_search_expand_enabled": True,
        "llm_expand_model": "fake-model",
        "ollama_url": "http://ollama.test",
    }
    monkeypatch.setattr(llm, "expand_query", lambda query, **kwargs: f"{query} расширенный")
    s.qdrant.query_points = lambda **kwargs: SimpleNamespace(points=[])  # type: ignore[method-assign]
    s._lexical_catalog_search = lambda **kwargs: []  # type: ignore[method-assign]

    s.search("паспорт", source="test")

    assert s._embedder.last_query == "паспорт расширенный"
    assert s.telemetry.search_calls[-1]["query_original"] == "паспорт"
    assert s.telemetry.search_calls[-1]["query_used"] == "паспорт расширенный"


def test_search_uses_original_query_for_lexical_channel() -> None:
    s = _make_searcher(connected=True)
    s._search_alias_expansion = lambda query: {"aliases": ["alias-added"], "groups": []}  # type: ignore[method-assign]
    s.qdrant.query_points = lambda **kwargs: SimpleNamespace(points=[])  # type: ignore[method-assign]
    captured = {}

    def lexical(**kwargs):
        captured.update(kwargs)
        return []

    s._lexical_catalog_search = lexical  # type: ignore[method-assign]

    s.search("Налоговая Дзержинка", source="test")

    assert s._embedder.last_query == "Налоговая Дзержинка alias-added"
    assert captured["query"] == "Налоговая Дзержинка"


def test_search_title_only_returns_only_metadata_points() -> None:
    s = _make_searcher(connected=True)

    s.qdrant.query_points = lambda **kwargs: SimpleNamespace(points=[  # type: ignore[method-assign]
        SimpleNamespace(
            score=0.91,
            payload={
                "type": "docx_content",
                "filename": "chunk.docx",
                "path": "p/chunk.docx",
                "full_path": r"O:\p\chunk.docx",
                "extension": ".docx",
            },
        ),
        SimpleNamespace(
            score=0.88,
            payload={
                "type": "file_metadata",
                "filename": "meta.docx",
                "path": "p/meta.docx",
                "full_path": r"O:\p\meta.docx",
                "extension": ".docx",
            },
        ),
    ])
    s._lexical_catalog_search = lambda **kwargs: []  # type: ignore[method-assign]

    out = s.search("abc", title_only=True, source="test")

    assert [item["type"] for item in out] == ["file_metadata"]


def test_search_retrieval_v2_uses_rrf_fusion() -> None:
    s = _make_searcher(connected=True)
    s.config = {"retrieval_pipeline": "v2", "retrieval_dense_top_k": 50}
    qdrant_calls = []

    def dense_search(**kwargs):
        qdrant_calls.append(kwargs)
        return SimpleNamespace(points=[
        SimpleNamespace(
            score=0.99,
            payload={
                "type": "file_metadata",
                "filename": "semantic.docx",
                "path": "semantic.docx",
                "full_path": r"O:\semantic.docx",
            },
        ),
        SimpleNamespace(
            score=0.70,
            payload={
                "type": "file_metadata",
                "filename": "both.docx",
                "path": "both.docx",
                "full_path": r"O:\both.docx",
            },
        ),
        ])

    s.qdrant.query_points = dense_search  # type: ignore[method-assign]
    s._lexical_catalog_search = lambda **kwargs: [  # type: ignore[method-assign]
        {"type": "file_metadata", "filename": "both.docx", "path": "both.docx", "full_path": r"O:\both.docx", "score": 0.80},
        {"type": "file_metadata", "filename": "lexical.docx", "path": "lexical.docx", "full_path": r"O:\lexical.docx", "score": 0.75},
    ]

    out = s.search("both", limit=3, source="test")

    assert out[0]["filename"] == "both.docx"
    assert out[0]["fusion"] == "rrf"
    assert qdrant_calls[0]["limit"] == 50


def test_search_legacy_keeps_requested_dense_limit() -> None:
    s = _make_searcher(connected=True)
    s.config = {"retrieval_pipeline": "legacy", "retrieval_dense_top_k": 50}

    s.search("target", limit=3, source="test")

    assert s.qdrant.last_kwargs["limit"] == 3


def test_search_retrieval_v2_keeps_dense_depth_until_relevance_gate() -> None:
    s = _make_searcher(connected=True)
    s.config = {"retrieval_pipeline": "v2", "retrieval_dense_top_k": 50}
    s.qdrant.query_points = lambda **_kwargs: SimpleNamespace(  # type: ignore[method-assign]
        points=[
            SimpleNamespace(
                score=0.99 - index * 0.001,
                payload={
                    "type": "pdf_content",
                    "filename": f"doc-{index}.pdf",
                    "path": f"doc-{index}.pdf",
                    "full_path": rf"O:\doc-{index}.pdf",
                    "text": "relevant content",
                    "chunk_index": 0,
                },
            )
            for index in range(50)
        ]
    )
    s._numeric_exact_search = lambda **_kwargs: []  # type: ignore[method-assign]
    s._lexical_catalog_search = lambda **_kwargs: []  # type: ignore[method-assign]
    s._bm25_catalog_search = lambda **_kwargs: []  # type: ignore[method-assign]
    s._fulltext_content_search = lambda **_kwargs: []  # type: ignore[method-assign]
    gated_inputs = []

    def gate(_query, results, **_kwargs):
        gated_inputs.extend(results)
        return []

    s._apply_relevance_gate = gate  # type: ignore[method-assign]

    assert s.search("target", limit=10, source="test") == []
    assert len(gated_inputs) == 50


def test_search_retrieval_v2_reranks_before_relevance_gate() -> None:
    """Reranker must run first so the gate actually sees reranker_score."""
    s = _make_searcher(connected=True)
    s.config = {"retrieval_pipeline": "v2", "retrieval_reranker_enabled": True}
    s.qdrant.query_points = lambda **kwargs: SimpleNamespace(points=[  # type: ignore[method-assign]
        SimpleNamespace(
            score=0.90,
            payload={
                "type": "file_metadata",
                "filename": "target.docx",
                "path": "target.docx",
                "full_path": r"O:\target.docx",
            },
        )
    ])
    s._numeric_exact_search = lambda **kwargs: []  # type: ignore[method-assign]
    s._lexical_catalog_search = lambda **kwargs: []  # type: ignore[method-assign]
    s._bm25_catalog_search = lambda **kwargs: []  # type: ignore[method-assign]
    s._fulltext_content_search = lambda **kwargs: []  # type: ignore[method-assign]
    calls: list[str] = []

    def gate(_query, results, **_kwargs):
        calls.append("gate")
        return results

    def rerank(_query, results, **_kwargs):
        calls.append("rerank")
        return results

    s._apply_relevance_gate = gate  # type: ignore[method-assign]
    s._rerank_results = rerank  # type: ignore[method-assign]

    s.search("target", limit=1, source="test")

    assert calls == ["rerank", "gate"]


def _dense_points(count: int, *, target_index: int) -> list:
    points = []
    for index in range(count):
        is_target = index == target_index
        points.append(
            SimpleNamespace(
                score=0.95 - index * 0.001,
                payload={
                    "type": "pdf_content",
                    "filename": ("target" if is_target else f"doc-{index}") + ".pdf",
                    "path": f"docs/doc-{index}.pdf",
                    "full_path": rf"O:\docs\doc-{index}.pdf",
                    "text": (
                        "target answer: полный текст договора с нужным номером " * 5
                        if is_target
                        else f"generic filler content number {index} " * 5
                    ),
                    "chunk_index": 0,
                },
            )
        )
    return points


def test_search_v2_reranker_promotes_document_from_20th_fused_position() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_pipeline": "v2",
        "retrieval_dense_top_k": 50,
        "retrieval_relevance_gate_enabled": True,
        "retrieval_min_dense_score": 0.99,  # everything is weak dense -> only reranker can pass it
        "retrieval_reranker_enabled": True,
        "retrieval_reranker_model": "fake",
        "retrieval_reranker_weight": 1.0,
        "retrieval_reranker_min_score": 5.0,
    }
    s._reranker = _FakeReranker()
    s.qdrant.query_points = lambda **_kwargs: SimpleNamespace(  # type: ignore[method-assign]
        points=_dense_points(40, target_index=19)
    )
    s._numeric_exact_search = lambda **_kwargs: []  # type: ignore[method-assign]
    s._lexical_catalog_search = lambda **_kwargs: []  # type: ignore[method-assign]
    s._bm25_catalog_search = lambda **_kwargs: []  # type: ignore[method-assign]
    s._fulltext_content_search = lambda **_kwargs: []  # type: ignore[method-assign]

    out = s.search("target", limit=5, source="test")

    assert out and out[0]["filename"] == "target.pdf"
    assert out[0]["reranker_score"] == 10.0
    assert out[0]["relevance_evidence"] == "reranker"
    # Weak-dense noise without reranker confirmation is filtered by the gate.
    assert all(item["filename"] == "target.pdf" for item in out)
    details = s.telemetry.search_calls[-1]["details"]
    assert details["channels"]["reranked"] == 30
    assert details["relevance_gate"]["rejected_by_reason"]["reranker_below_floor"] == 29
    assert details["relevance_gate"]["rejected_by_reason"]["weak_dense"] == 10


def test_search_v2_reranker_failure_fails_open_by_default(caplog) -> None:
    class FailingReranker:
        def predict(self, _pairs):
            raise RuntimeError("onnx failed")

    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_pipeline": "v2",
        "retrieval_reranker_enabled": True,
        "retrieval_reranker_model": "fake",
    }
    s._reranker = FailingReranker()
    s.qdrant.query_points = lambda **_kwargs: SimpleNamespace(  # type: ignore[method-assign]
        points=_dense_points(3, target_index=0)
    )
    s._numeric_exact_search = lambda **_kwargs: []  # type: ignore[method-assign]
    s._lexical_catalog_search = lambda **_kwargs: []  # type: ignore[method-assign]
    s._bm25_catalog_search = lambda **_kwargs: []  # type: ignore[method-assign]
    s._fulltext_content_search = lambda **_kwargs: []  # type: ignore[method-assign]

    with caplog.at_level("WARNING"):
        out = s.search("target", limit=3, source="test")

    assert [item["filename"] for item in out] == ["target.pdf", "doc-1.pdf", "doc-2.pdf"]
    assert all(item.get("reranker_score") is None for item in out)
    assert any("Reranker prediction failed" in record.message for record in caplog.records)


def test_fulltext_content_channel_returns_exact_russian_match() -> None:
    s = _make_searcher(connected=True)
    s.config = {"retrieval_fulltext_enabled": True}
    s._fulltext_available = True
    s.qdrant = _FakeQdrantScroll(
        [
            {
                "type": "pdf_content",
                "filename": "Устав.pdf",
                "path": "Компании/Устав.pdf",
                "full_path": r"O:\Компании\Устав.pdf",
                "extension": ".pdf",
                "text": "Устав общества Спецмайнинг утвержден решением участников",
            },
            {
                "type": "pdf_content",
                "filename": "Случайный.pdf",
                "path": "Архив/Случайный.pdf",
                "full_path": r"O:\Архив\Случайный.pdf",
                "extension": ".pdf",
                "text": "Устав другого общества без искомой организации",
            },
        ]
    )

    out = s._fulltext_content_search(
        query="спецмайнинг устав",
        limit=10,
        file_type=None,
        content_only=False,
    )

    assert [item["filename"] for item in out] == ["Устав.pdf"]
    assert out[0]["retrieval_source"] == "fulltext"
    assert out[0]["fulltext_matched_terms"] == 2


def test_fulltext_content_channel_fails_closed_for_eval() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_fulltext_enabled": True,
        "retrieval_fulltext_fail_open": False,
    }
    s._fulltext_available = False

    with pytest.raises(RuntimeError, match="text index is unavailable"):
        s._fulltext_content_search(
            query="условия оплаты",
            limit=10,
            file_type=None,
            content_only=True,
        )

    s._fulltext_available = True
    s.qdrant = _FakeQdrant(mode="raise")
    with pytest.raises(RuntimeError, match="Full-text retrieval failed"):
        s._fulltext_content_search(
            query="условия оплаты",
            limit=10,
            file_type=None,
            content_only=True,
        )


def test_relevance_gate_rejects_partial_fulltext_evidence() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_relevance_gate_enabled": True,
        "retrieval_min_dense_score": 0.84,
        "retrieval_min_content_chars": 120,
    }
    partial = {
        "type": "pdf_content",
        "filename": "partial.pdf",
        "text": "Устав общества без искомой организации. " * 5,
        "score": 0.96,
        "retrieval_source": "fulltext",
        "fulltext_matched_terms": 1,
        "fulltext_query_terms": 2,
    }

    assert s._apply_relevance_gate("спецмайнинг устав", [partial]) == []


def test_relevance_gate_rejects_weak_dense_noise_and_microchunks() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_relevance_gate_enabled": True,
        "retrieval_min_dense_score": 0.78,
        "retrieval_single_term_min_dense_score": 0.80,
        "retrieval_min_content_chars": 120,
    }
    noise = {
        "type": "pdf_content",
        "filename": "random.pdf",
        "text": "смотренных.",
        "score": 0.749,
        "dense_score": 0.749,
        "retrieval_source": "dense",
    }
    exact = {
        "type": "pdf_content",
        "filename": "Устав.pdf",
        "text": "Спецмайнинг " * 20,
        "score": 0.99,
        "retrieval_source": "fulltext",
        "fulltext_matched_terms": 1,
        "fulltext_query_terms": 1,
    }

    diagnostics = {}
    assert s._apply_relevance_gate("спецмайнинг", [noise, exact], diagnostics=diagnostics) == [
        {**exact, "relevance_evidence": "lexical", "relevance_floor": 0.8}
    ]
    assert diagnostics["relevance_gate"] == {
        "enabled": True,
        "input_count": 2,
        "output_count": 1,
        "rejected_count": 1,
        "rejected_by_reason": {"short_content": 1},
        "dense_floor": 0.8,
        "min_content_chars": 120,
        "reranker_floor": -4.0,
        "machine_document_intent": False,
    }


def test_relevance_gate_accepts_weak_dense_candidate_confirmed_by_reranker() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_relevance_gate_enabled": True,
        "retrieval_min_dense_score": 0.84,
        "retrieval_single_term_min_dense_score": 0.86,
        "retrieval_min_content_chars": 120,
        "retrieval_reranker_min_score": -2.0,
    }
    candidate = {
        "type": "pdf_content",
        "filename": "relevant.pdf",
        "text": "Содержательно релевантный фрагмент документа. " * 5,
        "score": 0.81,
        "dense_score": 0.81,
        "retrieval_source": "dense",
        "reranker_score": 1.25,
    }

    assert s._apply_relevance_gate("запрос", [candidate]) == [
        {**candidate, "relevance_evidence": "reranker", "relevance_floor": 0.86}
    ]


def test_relevance_gate_uses_original_terms_instead_of_alias_expansion() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_relevance_gate_enabled": True,
        "retrieval_min_dense_score": 0.78,
        "retrieval_single_term_min_dense_score": 0.80,
        "retrieval_min_content_chars": 120,
    }
    exact = {
        "type": "file_metadata",
        "filename": "Карточка предприятия ТСК.doc",
        "text": "Файл: Карточка предприятия ТСК.doc",
        "score": 1.0,
        "retrieval_source": "lexical",
        "lexical_matched_terms": 3,
        "lexical_query_terms": 10,
        "lexical_raw_matched_terms": 3,
        "lexical_raw_query_terms": 3,
    }

    assert s._apply_relevance_gate("карточка предприятия тск", [exact]) == [
        {**exact, "relevance_evidence": "lexical", "relevance_floor": 0.78}
    ]


def test_relevance_gate_requires_text_evidence_for_mixed_numeric_query() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_relevance_gate_enabled": True,
        "retrieval_min_dense_score": 0.84,
        "retrieval_single_term_min_dense_score": 0.86,
        "retrieval_min_content_chars": 120,
    }
    numeric_only = {
        "type": "file_metadata",
        "filename": "unrelated.jpg",
        "text": "Файл с совпавшим номером",
        "score": 0.999,
        "retrieval_source": "numeric_exact",
    }

    assert s._apply_relevance_gate("несуществующая организация 847291", [numeric_only]) == []
    assert s._apply_relevance_gate("qzxv-несуществующий-документ-999999", [numeric_only]) == []
    assert s._apply_relevance_gate("СТС 847291", [numeric_only]) == []
    assert s._apply_relevance_gate("договор 847291", [numeric_only])[0]["relevance_evidence"] == "lexical"


def test_relevance_gate_requires_machine_document_evidence_after_fusion() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_relevance_gate_enabled": True,
        "retrieval_min_dense_score": 0.84,
        "retrieval_single_term_min_dense_score": 0.86,
        "retrieval_min_content_chars": 120,
    }
    generic_pdf = {
        "type": "pdf_content",
        "filename": "PC300.pdf",
        "path": r"Почта\PC300.pdf",
        "text": "Акт сверки по экскаватору Komatsu PC300. " * 5,
        "dense_score": 0.99,
        "retrieval_source": "dense",
    }
    passport = {
        **generic_pdf,
        "filename": "Выписка из электронного паспорта PC300.pdf",
        "text": "Выписка из электронного паспорта PC300. " * 5,
    }

    assert s._apply_relevance_gate("паспорт PC300", [generic_pdf, passport]) == [
        {**passport, "relevance_evidence": "dense", "relevance_floor": 0.84}
    ]


def test_release_relevance_gate_requires_dense_evidence_and_caps_dense_only_results() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_relevance_gate_enabled": True,
        "retrieval_min_dense_score": 0.84,
        "retrieval_single_term_min_dense_score": 0.86,
        "retrieval_min_content_chars": 120,
        "retrieval_dense_min_term_coverage": 0.5,
        "retrieval_require_dense_identifiers": True,
        "retrieval_max_dense_only_results": 2,
    }

    def dense(filename: str, text: str, score: float = 0.90) -> dict[str, object]:
        return {
            "type": "pdf_content",
            "filename": filename,
            "text": text * 10,
            "score": score,
            "dense_score": score,
            "retrieval_source": "dense",
            "retrieval_sources": ["dense"],
        }

    missing_identifier = dense("unrelated.pdf", "Произвольный документ без модели. ")
    first = dense("KOMATSU PC300-8.pdf", "Масса экскаватора PC300 указана в паспорте. ")
    second = dense("PC300 service.pdf", "Технические характеристики PC300 и масса. ")
    over_limit = dense("PC300 archive.pdf", "Архивные сведения о массе PC300. ")
    lexical = {
        "type": "file_metadata",
        "filename": "PC300 каталог.pdf",
        "text": "Файл: PC300 каталог.pdf",
        "score": 1.0,
        "retrieval_source": "lexical",
        "retrieval_sources": ["lexical"],
        "lexical_matched_terms": 3,
        "lexical_query_terms": 3,
    }
    diagnostics: dict[str, object] = {}

    assert s._apply_relevance_gate(
        "сколько весит PC300",
        [missing_identifier, first, second, over_limit, lexical],
        diagnostics=diagnostics,
    ) == [
        {**first, "relevance_evidence": "dense", "relevance_floor": 0.84},
        {**second, "relevance_evidence": "dense", "relevance_floor": 0.84},
        {**lexical, "relevance_evidence": "lexical", "relevance_floor": 0.84},
    ]
    assert diagnostics["relevance_gate"] == {
        "enabled": True,
        "input_count": 5,
        "output_count": 3,
        "rejected_count": 2,
        "rejected_by_reason": {
            "missing_query_identifier": 1,
            "dense_only_limit": 1,
        },
        "dense_floor": 0.84,
        "min_content_chars": 120,
        "reranker_floor": -4.0,
        "machine_document_intent": False,
        "dense_min_term_coverage": 0.5,
        "require_dense_identifiers": True,
        "max_dense_only_results": 2,
    }


def test_rrf_recency_boost_is_relative_and_does_not_displace_exact_match() -> None:
    s = _make_searcher(connected=True)
    s.config = {"rank_recency_enabled": True, "rank_recency_max_boost": 0.03}
    exact = {
        "type": "folder_metadata",
        "filename": "1 Фактуры ТСК",
        "path": "1 Фактуры ТСК",
        "full_path": r"O:\1 Фактуры ТСК",
        "score": 0.97,
        "rank_score": 0.029,
        "fusion": "rrf",
    }
    recent_noise = {
        "type": "file_metadata",
        "filename": "fresh.xlsx",
        "path": "fresh.xlsx",
        "full_path": r"O:\fresh.xlsx",
        "modified": datetime.now(timezone.utc).isoformat(),
        "score": 0.99,
        "rank_score": 0.016,
        "fusion": "rrf",
    }

    out = s._merge_ranked_results([], [recent_noise, exact], limit=2, query="1 Фактуры ТСК")

    assert out[0]["filename"] == "1 Фактуры ТСК"
    assert float(recent_noise["rank_score"]) < float(exact["rank_score"])


def test_bm25_catalog_search_returns_metadata_channel(tmp_path: Path) -> None:
    catalog = tmp_path / "catalog"
    catalog.mkdir()
    exact = catalog / "Карточка предприятия ООО ТСК.docx"
    other = catalog / "Акт сверки.docx"
    exact.write_text("x", encoding="utf-8")
    other.write_text("x", encoding="utf-8")

    s = _make_searcher(connected=True)
    s.config = {"catalog_path": str(catalog), "retrieval_bm25_enabled": True}

    out = s._bm25_catalog_search(
        query="карточка предприятия тск",
        limit=5,
        file_type=None,
        content_only=False,
    )

    assert out[0]["filename"] == exact.name
    assert out[0]["type"] == "file_metadata"
    assert out[0]["retrieval_source"] == "bm25"


def test_warm_retrieval_cache_builds_metadata_candidate_index(tmp_path: Path) -> None:
    catalog = tmp_path / "catalog"
    catalog.mkdir()
    (catalog / "Паспорт PC300.pdf").write_text("x", encoding="utf-8")
    (catalog / "Акт сверки.docx").write_text("x", encoding="utf-8")
    s = _make_searcher(connected=True)
    s.config = {
        "catalog_path": str(catalog),
        "retrieval_bm25_enabled": True,
        "metadata_needle_cache_size": 16,
    }
    s._fs_cache = {"ts": 0.0, "items": []}

    assert s.warm_retrieval_cache() == 2
    items = s._refresh_fs_cache()
    candidates = s._metadata_candidates(items, ["pc300"])

    assert [item["filename"] for item in candidates] == ["Паспорт PC300.pdf"]
    s._metadata_candidates(items, [f"missing{index}" for index in range(20)])
    assert len(s._metadata_needle_docs) == 16


def test_numeric_exact_search_uses_payload_tokens() -> None:
    s = _make_searcher(connected=True)
    s.qdrant = _FakeQdrantScroll([
        {
            "type": "xlsx_content",
            "filename": "тс полный список.xlsx",
            "path": "тс полный список.xlsx",
            "full_path": r"O:\Обмен\тс полный список.xlsx",
            "extension": ".xlsx",
            "text": "HONDA | СТС 9941�210904",
            "numeric_tokens": ["9941", "210904", "9941210904"],
        }
    ])

    out = s._numeric_exact_search(
        query="стс 9941 210904",
        limit=5,
        file_type=None,
        content_only=False,
    )

    assert out
    assert out[0]["filename"] == "тс полный список.xlsx"
    assert out[0]["score"] > 0.99
    assert out[0]["retrieval_source"] == "numeric_exact"


def test_numeric_exact_search_uses_source_fallback_only_when_enabled(monkeypatch) -> None:
    s = _make_searcher(connected=True)
    s.qdrant = _FakeQdrantScroll([])
    fallback = [
        {
            "type": "xlsx_content",
            "filename": "legacy.xlsx",
            "full_path": r"O:\Обмен\legacy.xlsx",
            "chunk_index": None,
        }
    ]
    monkeypatch.setattr(s, "_spreadsheet_numeric_exact_scan", lambda **_kwargs: fallback)

    disabled = s._numeric_exact_search(
        query="СТС 9941 210904",
        limit=5,
        file_type=None,
        content_only=False,
    )
    s.config = {"numeric_exact_fs_fallback_enabled": True}
    enabled = s._numeric_exact_search(
        query="СТС 9941 210904",
        limit=5,
        file_type=None,
        content_only=False,
    )

    assert disabled == []
    assert enabled == fallback


def test_rerank_results_reorders_top_candidates_with_cross_encoder_scores() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_reranker_enabled": True,
        "retrieval_reranker_model": "fake",
        "retrieval_reranker_weight": 1.0,
        "retrieval_reranker_top_n": 3,
    }
    s._reranker = _FakeReranker()
    results = [
        {"filename": "first.docx", "text": "generic", "score": 0.99, "rank_score": 0.99},
        {"filename": "target.docx", "text": "target answer", "score": 0.50, "rank_score": 0.50},
    ]

    out = s._rerank_results("target", results, limit=2)

    assert out[0]["filename"] == "target.docx"
    assert out[0]["retrieval_reranked"] is True
    assert out[0]["reranker_score"] == 10.0


def test_rerank_results_keeps_unscored_fusion_tail_for_relevance_backfill() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_reranker_enabled": True,
        "retrieval_reranker_model": "fake",
        "retrieval_reranker_weight": 1.0,
        "retrieval_reranker_top_n": 2,
    }
    s._reranker = _FakeReranker()
    results = [
        {"filename": "first.docx", "text": "generic", "score": 0.99, "rank_score": 0.99},
        {"filename": "target.docx", "text": "target answer", "score": 0.50, "rank_score": 0.50},
        {"filename": "tail.docx", "text": "fallback", "score": 0.40, "rank_score": 0.40},
    ]

    out = s._rerank_results("target", results, limit=2)

    assert [item["filename"] for item in out] == ["target.docx", "first.docx", "tail.docx"]
    assert out[-1].get("retrieval_reranked") is None


def test_rerank_results_normalizes_rrf_base_scores_before_blending() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_reranker_enabled": True,
        "retrieval_reranker_model": "fake",
        "retrieval_reranker_weight": 0.35,
        "retrieval_reranker_top_n": 2,
    }
    s._reranker = _FakeReranker()
    results = [
        {"filename": "first.docx", "text": "generic", "score": 0.03, "rank_score": 0.03},
        {"filename": "target.docx", "text": "target answer", "score": 0.02, "rank_score": 0.02},
    ]

    out = s._rerank_results("target", results, limit=2)

    assert [item["filename"] for item in out] == ["first.docx", "target.docx"]
    assert out[0]["rank_score"] == 0.65
    assert out[1]["rank_score"] == 0.35


def test_reranker_eval_mode_raises_instead_of_silent_fallback() -> None:
    class FailingReranker:
        def predict(self, _pairs):
            raise RuntimeError("onnx failed")

    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_reranker_enabled": True,
        "retrieval_reranker_model": "fake",
        "retrieval_reranker_fail_open": False,
    }
    s._reranker = FailingReranker()

    with pytest.raises(RuntimeError, match="Reranker prediction failed"):
        s._rerank_results("target", [{"text": "candidate", "score": 0.5}], limit=1)


def test_reranker_rejects_incomplete_score_vector_in_eval_mode() -> None:
    class IncompleteReranker:
        def predict(self, _pairs):
            return [1.0]

    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_reranker_enabled": True,
        "retrieval_reranker_model": "fake",
        "retrieval_reranker_fail_open": False,
    }
    s._reranker = IncompleteReranker()
    results = [{"text": "one", "score": 0.5}, {"text": "two", "score": 0.4}]

    with pytest.raises(RuntimeError, match="1 scores for 2 candidates"):
        s._rerank_results("target", results, limit=2)


def test_reranker_interactive_mode_keeps_fused_fallback() -> None:
    class FailingReranker:
        def predict(self, _pairs):
            raise RuntimeError("onnx failed")

    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_reranker_enabled": True,
        "retrieval_reranker_model": "fake",
        "retrieval_reranker_fail_open": True,
    }
    s._reranker = FailingReranker()
    results = [{"text": "candidate", "score": 0.5}]

    assert s._rerank_results("target", results, limit=1) == results


def test_onnx_reranker_uses_cached_local_snapshot(monkeypatch) -> None:
    import sentence_transformers

    captured = {}

    class FakeCrossEncoder:
        def __init__(self, model_name, **kwargs):
            captured["model_name"] = model_name
            captured["kwargs"] = kwargs

    s = _make_searcher(connected=True)
    s.config = {
        "retrieval_reranker_model": "cross-encoder/example",
        "retrieval_reranker_backend": "onnx",
        "retrieval_reranker_onnx_provider": "CPUExecutionProvider",
        "retrieval_reranker_onnx_file_name": "onnx/model_qint8.onnx",
        "retrieval_reranker_max_length": 128,
    }
    s._reranker = None
    monkeypatch.setattr(sentence_transformers, "CrossEncoder", FakeCrossEncoder, raising=False)
    monkeypatch.setattr(
        "rag_catalog.core.rag_core._local_model_reference",
        lambda _model_name: r"C:\cache\cross-encoder-example",
    )

    assert isinstance(s.reranker, FakeCrossEncoder)
    assert captured["model_name"] == r"C:\cache\cross-encoder-example"
    assert captured["kwargs"] == {
        "backend": "onnx",
        "model_kwargs": {
            "provider": "CPUExecutionProvider",
            "file_name": "onnx/model_qint8.onnx",
        },
        "max_length": 128,
        "local_files_only": True,
    }


def test_onnx_embedder_uses_cached_local_snapshot(monkeypatch) -> None:
    import sentence_transformers

    captured = {}

    class FakeSentenceTransformer:
        def __init__(self, model_name, **kwargs):
            captured["model_name"] = model_name
            captured["kwargs"] = kwargs

        def encode(self, text):
            return f"encoded {text}"

    s = _make_searcher(connected=True)
    s.config = {
        "embedding_model": "intfloat/multilingual-e5-small",
        "embedding_backend": "onnx",
        "embedding_onnx_provider": "DmlExecutionProvider",
        "embedding_onnx_file_name": "onnx/model.onnx",
    }
    s._embedder = None
    monkeypatch.setattr(
        sentence_transformers,
        "SentenceTransformer",
        FakeSentenceTransformer,
        raising=False,
    )
    monkeypatch.setattr(
        "rag_catalog.core.rag_core._local_model_reference",
        lambda _model_name: r"C:\cache\multilingual-e5-small",
    )

    assert s.embedder.encode("query") == "encoded query"
    assert captured["model_name"] == r"C:\cache\multilingual-e5-small"
    assert captured["kwargs"] == {
        "backend": "onnx",
        "model_kwargs": {
            "provider": "DmlExecutionProvider",
            "file_name": "onnx/model.onnx",
        },
        "local_files_only": True,
    }


_DML = "DmlExecutionProvider"
_CPU = "CPUExecutionProvider"
_DEVICE_LOST = "DXGI_ERROR_DEVICE_REMOVED (0x887A0005)"


def _onnx_searcher(monkeypatch, tmp_path, provider=_DML):
    import sentence_transformers

    from rag_catalog.core import rag_core

    snapshot = tmp_path / "multilingual-e5-small"
    snapshot.mkdir()
    model_factory = Mock()
    monkeypatch.setattr(sentence_transformers, "SentenceTransformer", model_factory)
    qdrant = Mock()
    qdrant.get_collection.return_value = SimpleNamespace(payload_schema={})
    qdrant.query_points.return_value = SimpleNamespace(points=[
        SimpleNamespace(score=0.9, payload={"type": "file_metadata", "path": "report.pdf"}),
    ])
    monkeypatch.setattr(rag_core, "create_qdrant_client", lambda **_kwargs: qdrant)
    monkeypatch.setattr(rag_core, "TelemetryDB", lambda _path: _FakeTelemetry())
    searcher = RAGSearcher({
        "embedding_model": str(snapshot),
        "embedding_backend": "onnx",
        "embedding_onnx_provider": provider,
        "embedding_onnx_file_name": "onnx/model.onnx",
        "qdrant_db_path": str(tmp_path),
    })
    return searcher, model_factory


@pytest.mark.parametrize(("stage", "failure"), [
    ("encode", UnicodeDecodeError("utf-8", b"onnxruntime DirectML: \xdd ", 22, 23, "invalid continuation byte")),
    ("encode", RuntimeError(_DEVICE_LOST)),
    ("encode", RuntimeError("HRESULT 887A0005")),
    ("load", RuntimeError(_DEVICE_LOST)),
], ids=["native-decode", "device-lost", "bare-hresult", "initial-load"])
def test_search_retries_directml_failure_on_cpu_and_keeps_model(monkeypatch, tmp_path, stage, failure):
    searcher, model_factory = _onnx_searcher(monkeypatch, tmp_path)
    gpu = Mock()
    gpu.encode.side_effect = failure
    cpu = Mock(wraps=_FakeEmbedder())
    model_factory.side_effect = [failure if stage == "load" else gpu, cpu]

    for query in ("first", "second"):
        assert [hit["path"] for hit in searcher.search(query)] == ["report.pdf"]

    assert model_factory.call_args_list == [
        call(
            searcher.config["embedding_model"],
            backend="onnx",
            local_files_only=True,
            model_kwargs={"provider": provider, "file_name": "onnx/model.onnx"},
        )
        for provider in (_DML, _CPU)
    ]
    assert searcher.config["embedding_onnx_provider"] == _DML
    assert gpu.encode.call_count == (0 if stage == "load" else 1)
    assert cpu.encode.call_args_list == [
        call("query: first", normalize_embeddings=True),
        call("query: second", normalize_embeddings=True),
    ]
    assert [c.kwargs["query"] for c in searcher.qdrant.query_points.call_args_list] == [[0.1, 0.2, 0.3]] * 2
    assert [entry["ok"] for entry in searcher.telemetry.search_calls] == [True, True]


@pytest.mark.parametrize(("provider", "failure"), [
    (_DML, RuntimeError("invalid model input shape")),
    (_DML, UnicodeDecodeError("utf-8", b"text \xdd ", 5, 6, "invalid continuation byte")),
    ("CUDAExecutionProvider", RuntimeError(_DEVICE_LOST)),
    (_CPU, RuntimeError(_DEVICE_LOST)),
], ids=["invalid-shape", "invalid-input-text", "cuda", "cpu"])
def test_search_reports_unrelated_embedding_errors_without_retry(monkeypatch, tmp_path, provider, failure):
    searcher, model_factory = _onnx_searcher(monkeypatch, tmp_path, provider)
    model_factory.return_value.encode.side_effect = failure

    with pytest.raises(RuntimeError) as error:
        searcher.search("report")

    assert str(failure) in str(error.value)
    assert str(failure) in searcher.telemetry.search_calls[-1]["error"]
    model_factory.assert_called_once()
    model_factory.return_value.encode.assert_called_once()
    searcher.qdrant.query_points.assert_not_called()


@pytest.mark.parametrize(("gpu_stage", "cpu_stage"), [
    ("encode", "encode"), ("encode", "load"), ("load", "load"),
])
def test_search_reports_cpu_failure_after_directml_fallback(monkeypatch, tmp_path, gpu_stage, cpu_stage):
    searcher, model_factory = _onnx_searcher(monkeypatch, tmp_path)
    gpu = Mock()
    gpu_error = RuntimeError(_DEVICE_LOST)
    gpu.encode.side_effect = gpu_error
    cpu = Mock(wraps=_FakeEmbedder())
    cpu_error = RuntimeError("CPU model failure")
    gpu_load = gpu_error if gpu_stage == "load" else gpu
    model_factory.side_effect = [gpu_load, cpu_error, cpu] if cpu_stage == "load" else [gpu_load, cpu]
    if cpu_stage == "encode":
        cpu.encode.side_effect = cpu_error

    with pytest.raises(RuntimeError, match="CPU model failure"):
        searcher.search("report")

    assert [c.kwargs["model_kwargs"]["provider"] for c in model_factory.call_args_list] == [_DML, _CPU]
    assert "CPU model failure" in searcher.telemetry.search_calls[-1]["error"]
    searcher.qdrant.query_points.assert_not_called()

    cpu.encode.side_effect = None
    assert searcher.search("next request")[0]["path"] == "report.pdf"
    expected_loads = [_DML, _CPU, _CPU] if cpu_stage == "load" else [_DML, _CPU]
    assert [c.kwargs["model_kwargs"]["provider"] for c in model_factory.call_args_list] == expected_loads


def test_concurrent_searches_share_cpu_fallback_model(monkeypatch, tmp_path):
    searcher, model_factory = _onnx_searcher(monkeypatch, tmp_path)
    loading_cpu, second_request = Event(), Event()
    gpu = Mock()
    gpu.encode.side_effect = RuntimeError(_DEVICE_LOST)
    cpu = Mock(wraps=_FakeEmbedder())

    def load_model(_model, *, model_kwargs, **_kwargs):
        if model_kwargs["provider"] == _DML:
            return gpu
        loading_cpu.set()
        assert second_request.wait(timeout=5)
        return cpu

    def expand_query(query):
        if query == "second":
            second_request.set()
        return {}

    model_factory.side_effect = load_model
    searcher.telemetry.expand_search_query = expand_query
    with ThreadPoolExecutor(max_workers=2) as workers:
        first = workers.submit(searcher.search, "first")
        try:
            assert loading_cpu.wait(timeout=5)
            second = workers.submit(searcher.search, "second")
            for request in (first, second):
                assert request.result(timeout=5)[0]["path"] == "report.pdf"
        finally:
            second_request.set()

    assert [c.kwargs["model_kwargs"]["provider"] for c in model_factory.call_args_list] == [_DML, _CPU]
    assert sorted(c.args[0] for c in cpu.encode.call_args_list) == ["query: first", "query: second"]


def test_refresh_fs_cache_uses_state_db_without_network_tree_walk(tmp_path: Path) -> None:
    catalog = tmp_path / "catalog"
    qdrant = tmp_path / "qdrant"
    file_path = catalog / "a" / "b" / "doc.pdf"
    file_path.parent.mkdir(parents=True)
    (catalog / "empty").mkdir()
    file_path.write_text("x", encoding="utf-8")
    state_db = IndexStateDB(str(qdrant / "index_state.db"))
    state_db.upsert_many(
        [
            {
                "full_path": str(file_path),
                "fingerprint": "1_1",
                "mtime": 1.0,
                "stage": "content",
                "size_bytes": 1,
                "extension": ".pdf",
            }
        ]
    )
    s = _make_searcher(connected=True)
    s.config = {"catalog_path": str(catalog), "qdrant_db_path": str(qdrant)}

    rows = s._refresh_fs_cache()
    folders = {item["path"] for item in rows if item["kind"] == "folder"}

    assert "a" in folders
    assert str(Path("a") / "b") in {Path(path).as_posix().replace("/", "\\") for path in folders}
    assert "empty" not in folders


def test_refresh_fs_cache_ignores_empty_catalog_path() -> None:
    s = _make_searcher(connected=True)
    s.config = {}

    assert s._refresh_fs_cache() == []


def test_term_matches_latin_o_and_zero_vehicle_codes() -> None:
    s = _make_searcher(connected=True)

    assert s._term_matches("volkswagen touareg 050", "o50")
    assert s._term_matches("volkswagen touareg o50", "050")
    assert s._term_matches("фольксваген y 050 by", "touareg")
    assert s._term_matches("volkswagen y 050 by", "туарег")


def test_verify_rag_answer_rejects_unsupported_numbers() -> None:
    s = _make_searcher(connected=True)
    sources = [{"excerpt": "В документе указана масса 3200 кг."}]

    verification = s._verify_rag_answer("Масса составляет 3400 кг.", sources)

    assert verification["ok"] is False
    assert verification["error"] == "unsupported_facts"
    assert "weight_kg:3400" in verification["missing_facts"]


def test_verify_rag_answer_rejects_conflicting_weight_sources() -> None:
    s = _make_searcher(connected=True)
    sources = [{"excerpt": "ПСМ: масса 3400 кг."}, {"excerpt": "СТС: масса 3600 кг."}]

    verification = s._verify_rag_answer("Масса составляет 3400 кг.", sources)

    assert verification["ok"] is False
    assert verification["error"] == "conflicting_facts"
    assert verification["conflicting_facts"]["weight_kg"] == ["3400", "3600"]


def test_answer_documents_replaces_unsupported_model_answer(monkeypatch) -> None:
    from rag_catalog.core import llm

    s = _make_searcher(connected=True)
    s.config = {"llm_answer_top_k": 2, "llm_rag_model": "fake", "ollama_url": "http://ollama.test"}
    s.search = lambda *args, **kwargs: [  # type: ignore[method-assign]
        {
            "filename": "psm.pdf",
            "path": "Документы/psm.pdf",
            "full_path": r"O:\Документы\psm.pdf",
            "text": "В документе указана масса 3200 кг.",
            "score": 0.9,
            "page": 4,
            "chunk_index": 2,
        }
    ]
    monkeypatch.setattr(llm, "rag_answer", lambda *args, **kwargs: "Масса составляет 3400 кг.")

    result = s.answer_documents("Сколько весит техника?", source="test")

    assert result["ok"] is False
    assert result["answer"] == "Не нашёл подтверждения этому ответу в найденных фрагментах документов."
    assert result["verification"]["model_answer"] == "Масса составляет 3400 кг."
    assert result["sources"][0]["source_id"] == "S1"
    assert "стр. 4" in result["sources"][0]["citation"]


def test_merge_ranked_results_applies_feedback_signal() -> None:
    s = _make_searcher(connected=True)

    def scores(*, query: str, paths: list[str]) -> dict[str, int]:
        return {r"O:\low.pdf": 3, r"O:\high.pdf": -3}

    s.telemetry.get_search_feedback_scores = scores  # type: ignore[method-assign]
    out = s._merge_ranked_results(
        [
            {"filename": "high.pdf", "full_path": r"O:\high.pdf", "score": 0.90, "type": "file_metadata"},
            {"filename": "low.pdf", "full_path": r"O:\low.pdf", "score": 0.86, "type": "file_metadata"},
        ],
        [],
        limit=2,
        query="паспорт",
    )
    assert out[0]["filename"] == "low.pdf"
    assert out[0]["feedback_score"] == 3


def test_merge_ranked_results_applies_recency_boost() -> None:
    s = _make_searcher(connected=True)
    s.config = {
        "rank_recency_enabled": True,
        "rank_recency_half_life_days": 180.0,
        "rank_recency_max_boost": 0.03,
        "rank_feedback_step": 0.02,
        "rank_feedback_cap": 0.18,
    }
    now = datetime.now(timezone.utc)
    old_ts = (now - timedelta(days=365 * 2)).isoformat()
    fresh_ts = (now - timedelta(days=2)).isoformat()
    out = s._merge_ranked_results(
        [
            {
                "filename": "old.pdf",
                "full_path": r"O:\old.pdf",
                "score": 0.90,
                "type": "file_metadata",
                "modified": old_ts,
            },
            {
                "filename": "fresh.pdf",
                "full_path": r"O:\fresh.pdf",
                "score": 0.90,
                "type": "file_metadata",
                "modified": fresh_ts,
            },
        ],
        [],
        limit=2,
        query="договор",
    )
    assert out[0]["filename"] == "fresh.pdf"
    assert float(out[0]["rank_score"]) > float(out[1]["rank_score"])


def test_merge_ranked_results_limits_chunks_per_document() -> None:
    s = _make_searcher(connected=True)
    s.config = {"rank_max_chunks_per_document": 2}
    same_doc = [
        {
            "type": "content",
            "filename": "same.docx",
            "full_path": r"O:\same.docx",
            "path": "same.docx",
            "chunk_index": idx,
            "score": 0.99 - idx * 0.01,
        }
        for idx in range(4)
    ]
    other_doc = {
        "type": "content",
        "filename": "other.docx",
        "full_path": r"O:\other.docx",
        "path": "other.docx",
        "chunk_index": 0,
        "score": 0.50,
    }

    out = s._merge_ranked_results([], [*same_doc, other_doc], limit=3, query="same")

    assert [item["filename"] for item in out].count("same.docx") == 2
    assert any(item["filename"] == "other.docx" for item in out)


def test_answer_documents_returns_no_answer_without_text_sources() -> None:
    s = _make_searcher(connected=True)
    s.search = lambda *args, **kwargs: [  # type: ignore[method-assign]
        {"filename": "meta.docx", "text": "", "full_path": r"O:\meta.docx"}
    ]

    out = s.answer_documents("что написано?")

    assert out["ok"] is False
    assert out["error"] == "no_text_sources"
    assert "не нашёл" in out["answer"]


def test_answer_documents_generates_answer_with_sources(monkeypatch) -> None:
    from rag_catalog.core import llm

    s = _make_searcher(connected=True)
    s.config = {"llm_rag_model": "fake", "ollama_url": "http://ollama.test", "llm_answer_top_k": 2}
    s.search = lambda *args, **kwargs: [  # type: ignore[method-assign]
        {
            "filename": "source.docx",
            "path": "source.docx",
            "full_path": r"O:\source.docx",
            "text": "Подтвержденный фрагмент документа",
            "score": 0.91,
            "chunk_index": 0,
            "doc_id": "file:source",
            "parent_id": "file:source:chunk-group:0",
            "page": 3,
            "section": "1. Условия",
        }
    ]
    monkeypatch.setattr(llm, "rag_answer", lambda query, results, **kwargs: "Ответ на основе источника")

    out = s.answer_documents("что известно?")

    assert out["ok"] is True
    assert out["answer"] == "Ответ на основе источника"
    assert out["sources"][0]["filename"] == "source.docx"
    assert out["sources"][0]["excerpt"].startswith("Подтвержденный")
    assert out["sources"][0]["doc_id"] == "file:source"
    assert out["sources"][0]["page"] == 3
    assert out["sources"][0]["section"] == "1. Условия"


def test_answer_documents_rejects_unsupported_numeric_facts(monkeypatch) -> None:
    from rag_catalog.core import llm

    s = _make_searcher(connected=True)
    s.config = {"llm_rag_model": "fake", "ollama_url": "http://ollama.test", "llm_answer_top_k": 1}
    s.search = lambda *args, **kwargs: [  # type: ignore[method-assign]
        {
            "filename": "source.docx",
            "full_path": r"O:\source.docx",
            "text": "В источнике указана сумма 100 рублей.",
            "score": 0.91,
        }
    ]
    monkeypatch.setattr(llm, "rag_answer", lambda query, results, **kwargs: "Сумма составляет 999 рублей.")

    out = s.answer_documents("какая сумма?")

    assert out["ok"] is False
    assert out["error"] == "unsupported_facts"
    assert "money_rub:999" in out["verification"]["missing_facts"]
    assert out["answer"] == "Не нашёл подтверждения этому ответу в найденных фрагментах документов."


def test_answer_fact_question_handles_search_error() -> None:
    s = _make_searcher(connected=True)

    def _boom(*args, **kwargs):
        raise RuntimeError("search boom")

    s.search = _boom  # type: ignore[method-assign]
    out = s.answer_fact_question("сколько весит")
    assert out["ok"] is False
    assert "Ошибка поиска" in out["error"]
    assert s.telemetry.fact_calls[-1]["error"].startswith("fact_search_error")


# ─── ACL-осведомлённые ответы (RAG строит собственный поиск) ──────────────────

_OPEN_DOC = {
    "full_path": r"O:\Обмен\Общее\план.docx",
    "filename": "план.docx",
    "text": "Плановый объём работ на квартал согласован с подрядчиком.",
    "score": 0.9,
}
_SECRET_DOC = {
    "full_path": r"O:\Обмен\Кадры\зарплаты.xlsx",
    "filename": "зарплаты.xlsx",
    "text": "Оклад директора 500000 рублей.",
    "score": 0.95,
}


def _searcher_returning(results: list) -> RAGSearcher:
    s = _make_searcher(connected=True)
    s.config = {"llm_answer_top_k": 5}
    s.search = lambda *_args, **_kwargs: [dict(item) for item in results]
    return s


def test_answer_documents_excludes_sources_the_user_cannot_read() -> None:
    """RAG-ответ выполняет собственный поиск, поэтому ACL нужен внутри searcher."""
    s = _searcher_returning([_SECRET_DOC, _OPEN_DOC])
    captured: dict = {}

    def _only_open(results: list) -> list:
        captured["seen"] = [item["full_path"] for item in results]
        return [item for item in results if "Кадры" not in str(item.get("full_path") or "")]

    s._log_rag_answer = lambda *_a, **_k: None
    s._verify_rag_answer = lambda answer, sources: {"ok": True}
    s._grounded_fallback_answer = lambda verification: "нет данных"

    import rag_catalog.core.llm as llm_module

    original = getattr(llm_module, "rag_answer", None)
    llm_module.rag_answer = lambda *_a, **_k: "Плановый объём согласован."
    try:
        out = s.answer_documents("что по планам?", result_filter=_only_open)
    finally:
        if original is not None:
            llm_module.rag_answer = original

    source_paths = [str(item.get("full_path") or "") for item in out.get("sources") or []]
    assert all("Кадры" not in path for path in source_paths)
    assert any("план.docx" in path for path in source_paths)
    assert "зарплаты.xlsx" in " ".join(captured.get("seen") or []), "фильтр должен видеть сырую выдачу"


def test_answer_documents_without_filter_keeps_previous_behaviour() -> None:
    s = _searcher_returning([_OPEN_DOC])
    s._log_rag_answer = lambda *_a, **_k: None
    s._verify_rag_answer = lambda answer, sources: {"ok": True}
    s._grounded_fallback_answer = lambda verification: "нет данных"

    import rag_catalog.core.llm as llm_module

    original = getattr(llm_module, "rag_answer", None)
    llm_module.rag_answer = lambda *_a, **_k: "Ответ."
    try:
        out = s.answer_documents("что по планам?")
    finally:
        if original is not None:
            llm_module.rag_answer = original

    assert len(out.get("sources") or []) == 1


def test_answer_documents_fails_closed_when_filter_raises() -> None:
    s = _searcher_returning([_SECRET_DOC])

    def _boom(_results: list) -> list:
        raise RuntimeError("registry down")

    s._log_rag_answer = lambda *_a, **_k: None

    out = s.answer_documents("оклад директора", result_filter=_boom)

    assert out["ok"] is False
    assert out.get("sources") == []
    assert "500000" not in str(out.get("answer") or "")


def test_answer_fact_question_applies_result_filter() -> None:
    """Фильтр обязан получить кандидатов обеих веток поиска — векторной и лексической."""
    s = _searcher_returning([_SECRET_DOC])
    s._discover_entity_aliases = lambda entities, **kwargs: []
    s._lexical_catalog_search = lambda **_kwargs: [
        {"type": "file_metadata", "full_path": _SECRET_DOC["full_path"]}
    ]
    s._content_chunks_for_paths = lambda paths, max_chunks=120: [dict(_SECRET_DOC)]
    seen: list = []

    def _deny_all(results: list) -> list:
        seen.extend(str(item.get("full_path") or "") for item in results)
        return []

    out = s.answer_fact_question("оклад директора", result_filter=_deny_all)

    assert seen, "фильтр не был вызван — ACL не применяется к фактическим ответам"
    assert all("Кадры" in path for path in seen)
    assert out["ok"] is False
    assert out.get("error") == "Ничего не найдено"
    assert "500000" not in str(out.get("answer") or "")
