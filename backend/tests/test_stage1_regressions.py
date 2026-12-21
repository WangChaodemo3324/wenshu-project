"""第一阶段回归：检索证据、部门约束、Verifier 和策略发布。"""
from __future__ import annotations

import pytest

from app.harness.base import Answer, VerificationResult
from app.harness.agents.retrieval_agent import RetrievalAgent
from app.retrieval.bm25 import BM25Index
from app.retrieval.hybrid import HybridRetriever
from app.retrieval.vector_store import MemoryVectorStore
from app.storage.store import MemoryStore


class RecordingReranker:
    async def rerank(self, query, candidates, top_k=5):
        assert candidates and all(c["content"] and c["dept_id"] == "dept_jwc" for c in candidates)
        assert all(c["doc_id"] != "archived" for c in candidates)
        return candidates[:top_k]


@pytest.mark.asyncio
async def test_vector_only_candidates_hydrated_before_rerank_and_dynamic_top_k(embeddings):
    store, vectors = MemoryStore(), MemoryVectorStore()
    query = "选课时间"
    vector = await embeddings.embed_query(query)
    for i in range(12):
        doc_id = "active" if i < 10 else ("archived" if i == 10 else "other")
        dept = "dept_jwc" if i < 11 else "dept_cwc"
        await store.insert_document({"_id": doc_id, "dept_id": dept, "status": "archived" if i == 10 else "active"})
        chunk = {"_id": f"{doc_id}:{i}", "doc_id": doc_id, "dept_id": dept, "chunk_index": i, "content": query}
        await store.insert_chunks([chunk])
        # 模拟向量元数据过时，把其它部门的错误索引也标成教务处。
        await vectors.add(chunk["_id"], vector, {"doc_id": doc_id, "dept_id": "dept_jwc"})
    hybrid = HybridRetriever(BM25Index(), vectors, RecordingReranker(), top_k=2)
    hits = await RetrievalAgent(hybrid, embeddings, store).retrieve([query], ["dept_jwc"], top_k=9)
    assert len(hits) == 9


@pytest.mark.asyncio
async def test_fixed_department_hook_cannot_expand_and_final_retry_is_verified(fresh_container, monkeypatch):
    c = fresh_container
    monkeypatch.setattr(c.settings, "dept_id", "dept_jwc")
    await c.hook_engine.seed_defaults()
    for dept in ("dept_jwc", "dept_cwc"):
        await c.store.upsert_department({"_id": dept, "name": dept})
        await c.store.insert_document({"_id": dept, "dept_id": dept, "status": "active"})
        chunk = {"_id": dept + ":0", "doc_id": dept, "dept_id": dept, "chunk_index": 0, "content": "退课与退费规定"}
        await c.store.insert_chunks([chunk])
        c.bm25.add(chunk)
        await c.vector_store.add(chunk["_id"], await c.embeddings.embed_query(chunk["content"]), {"doc_id": dept, "dept_id": dept})
    calls = []

    async def fail_verify(query, answer, chunks):
        calls.append(chunks)
        assert chunks and {chunk["dept_id"] for chunk in chunks} == {"dept_jwc"}
        return VerificationResult(False, 0.1, ["故意拒绝"])

    monkeypatch.setattr(c.orchestrator.verifier_agent, "verify", fail_verify)
    response = await c.orchestrator.answer("退课能退费吗", user_id="regression-user")
    assert len(calls) == 3
    assert response["verification"]["passed"] is False
    assert not response["citations"]
    assert "rejected_answer" not in response["verification"]
    assert (await c.store.list_recent_traces())[0]["success"] is False
    with pytest.raises(PermissionError):
        async for _ in c.orchestrator.answer_stream("退费", "stream-session", dept_ids=["dept_cwc"]):
            pass


@pytest.mark.asyncio
async def test_no_evidence_is_not_a_success(fresh_container):
    c = fresh_container
    verdict = await c.orchestrator.verifier_agent.verify("无依据问题", Answer(content="随便回答"), [])
    assert not verdict.passed and verdict.score == 0


@pytest.mark.asyncio
async def test_pending_failed_replay_never_auto_activates(fresh_container, monkeypatch):
    c = fresh_container
    monkeypatch.setattr(c.settings, "loop_phase", "human_out_of_loop")
    await c.store.upsert_skill({"_id": "failed", "status": "pending", "confidence": 1.0,
                                "replay": {"passed": False, "sample_count": 5, "candidate_score": 0.9}})
    await c.store.upsert_skill({"_id": "passed", "status": "pending", "confidence": 1.0,
                                "replay": {"passed": True, "sample_count": 5, "candidate_score": 0.95}})
    await c.loop_engine._deploy()
    assert (await c.store.get_skill("failed"))["status"] == "pending"
    assert (await c.store.get_skill("passed"))["status"] == "active"


@pytest.mark.asyncio
async def test_replay_rejects_failed_verifier_even_with_high_reported_score(fresh_container, monkeypatch):
    c = fresh_container

    async def failed_verify(*args):
        return VerificationResult(False, 0.99, ["无有效证据"])

    monkeypatch.setattr(c.orchestrator.verifier_agent, "verify", failed_verify)
    result = await c.strategy_evaluator.replay_skill(
        {"trigger": {"intent_patterns": ["退课"]}, "action": {"steps": []}},
        [{"_id": "trace", "query": "退课怎么办"}],
    )
    assert not result["passed"] and result["candidate_score"] == 0
    assert result["candidate_pass_rate"] == 0


def test_department_merge_preserves_verdict_and_reference_offsets(fresh_container):
    c = fresh_container
    def result(dept, passed):
        return {"answer": "条款[来源1]", "dept_ids": [dept], "verification": {"passed": passed},
                "citations": [{"doc_id": dept, "dept_id": dept, "snippet": "条款"}]}
    merged = c.orchestrator._merge_department_answers([result("a", True), result("b", True), result("c", False)], [])
    assert "[来源2]" in merged.content
    assert len(merged.citations) == 2
    assert not merged.verification["passed"]
