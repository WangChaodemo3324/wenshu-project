"""Retrieval Agent：执行混合检索（BM25 + 向量 + Rerank），返回 top-k chunks。"""
from __future__ import annotations

from typing import Any, Optional

from app.llm.embeddings import EmbeddingClient
from app.retrieval.hybrid import HybridRetriever
from app.utils.logging import get_logger

logger = get_logger(__name__)


class RetrievalAgent:
    def __init__(self, hybrid: HybridRetriever, embeddings: EmbeddingClient, store) -> None:
        self.hybrid = hybrid
        self.embeddings = embeddings
        self.store = store

    async def retrieve(self, queries: list[str], dept_ids: Optional[list[str]] = None, top_k: int = 5) -> list[dict[str, Any]]:
        """多 query × 多部门检索，保留每个候选的最佳得分。"""
        if not queries:
            return []
        dept_ids = dept_ids or [None]
        seen: dict[str, dict[str, Any]] = {}

        for query in queries:
            vec = await self.embeddings.embed_query(query)
            for dept_id in dept_ids:
                if dept_id == "dept_all":
                    dept_id = None
                hits = await self.hybrid.retrieve(query, vec, dept_id=dept_id, top_k=top_k, store=self.store)
                hits = await self.hybrid.hydrate_active(hits, self.store, dept_id)
                for h in hits:
                    id_ = h.get("id", "")
                    if id_ and (id_ not in seen or self._score(h) > self._score(seen[id_])):
                        seen[id_] = h
        return sorted(seen.values(), key=lambda x: (-self._score(x), x["id"]))[:top_k]

    @staticmethod
    def _score(hit: dict[str, Any]) -> float:
        return float(hit.get("rerank_score", hit.get("_rrf", hit.get("score", 0.0))))
