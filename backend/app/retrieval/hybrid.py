"""混合检索：BM25 + 向量，RRF（倒数排名融合）后可选重排。"""
from __future__ import annotations

from typing import Any, Optional
import inspect

from app.retrieval.bm25 import BM25Index
from app.retrieval.reranker import Reranker
from app.retrieval.vector_store import VectorStore
from app.utils.logging import get_logger

logger = get_logger(__name__)

RRF_K = 60.0


class HybridRetriever:
    def __init__(
        self,
        bm25: BM25Index,
        vector_store: VectorStore,
        reranker: Reranker,
        bm25_top: int = 20,
        vector_top: int = 20,
        top_k: int = 5,
    ) -> None:
        self.bm25 = bm25
        self.vector_store = vector_store
        self.reranker = reranker
        self.bm25_top = bm25_top
        self.vector_top = vector_top
        self.top_k = top_k

    async def retrieve(
        self, query: str, query_vec: list[float], dept_id: Optional[str] = None,
        top_k: Optional[int] = None, store=None,
    ) -> list[dict[str, Any]]:
        top_k = self.top_k if top_k is None else max(0, top_k)
        if top_k == 0:
            return []
        candidate_limit = max(top_k * 2, 10)
        bm25_hits = self.bm25.search(query, top_k=max(self.bm25_top, candidate_limit), dept_id=dept_id)
        if inspect.isawaitable(bm25_hits):
            bm25_hits = await bm25_hits
        vector_hits = await self.vector_store.search(query_vec, top_k=max(self.vector_top, candidate_limit), dept_id=dept_id)
        fused: dict[str, dict[str, Any]] = {}

        def _add(hit: dict[str, Any], rank: int) -> None:
            id_ = hit["id"]
            if id_ not in fused:
                fused[id_] = dict(hit)
                fused[id_]["_rrf"] = 0.0
            fused[id_]["_rrf"] += 1.0 / (RRF_K + rank + 1)

        for rank, h in enumerate(bm25_hits):
            _add(h, rank)
        for rank, h in enumerate(vector_hits):
            _add(h, rank)

        candidates = list(fused.values())
        candidates.sort(key=lambda x: (-x["_rrf"], x["id"]))
        if store is not None:
            candidates = await self.hydrate_active(candidates, store, dept_id)
        candidates = candidates[:candidate_limit]
        with_content = [candidate for candidate in candidates if candidate.get("content")]
        ranked = await self.reranker.rerank(query, with_content, top_k=top_k) if with_content else []
        # 独立检索器没有配置持久化存储时，保留仅有元数据的 RRF 候选。
        if store is None and len(ranked) < top_k:
            ranked.extend(candidate for candidate in candidates if not candidate.get("content"))
        return ranked[:top_k]

    @staticmethod
    async def hydrate_active(hits: list[dict[str, Any]], store, dept_id: Optional[str] = None) -> list[dict[str, Any]]:
        """在重排及返回前批量读取有效正文与权威部门。"""
        chunks = {c["_id"]: c for c in await store.get_chunks_by_ids([h["id"] for h in hits])}
        docs = {doc["_id"]: doc for doc in await store.get_documents_by_ids(
            [c["doc_id"] for c in chunks.values() if c.get("doc_id")]
        )}
        result = []
        for hit in hits:
            chunk = chunks.get(hit["id"])
            if not chunk or not chunk.get("content"):
                continue
            doc = docs.get(chunk.get("doc_id"))
            if not doc or doc.get("status") != "active" or doc.get("dept_id") != chunk.get("dept_id"):
                continue
            if dept_id and doc.get("dept_id") != dept_id:
                continue
            result.append({**hit, **chunk, "id": hit["id"], "doc_title": doc.get("title", "")})
        return result
