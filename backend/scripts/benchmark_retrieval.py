"""固定 hash 向量与合成语料的检索微基准；只能使用空的隔离数据库。"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import statistics
import time
import sys
from pathlib import Path

from app.config import get_settings
from app.deps import build_container


TOPICS = ["选课时间", "退课流程", "学费退费", "宿舍报修", "奖学金申请", "论文答辩", "校历查询", "转专业", "安全通知", "体育考试"]


def percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p * len(ordered)) - 1)]


async def benchmark(chunk_count: int, rounds: int, top_k: int) -> dict:
    settings = get_settings()
    if settings.embedding_provider != "hash" or settings.pi_agent_enabled or settings.relay_api_key or settings.reranker_enabled:
        raise RuntimeError("请使用离线固定配置：hash embedding、禁用 pi/外部重排、清空 relay key")
    container = build_container(settings)
    # 与迁移前的源码快照兼容，便于隔离数据库/检索改动影响。
    if hasattr(container, "connect_storage"):
        await container.connect_storage()
    elif container.mongo is not None:
        await container.mongo.connect()
    try:
        store = container.store
        if await store.count("documents") or await store.count("chunks") or await container.vector_store.count():
            raise RuntimeError("基准测试需要空的专用数据库，拒绝写入已有语料")
        started = time.perf_counter()
        for dept in ("bench_a", "bench_b"):
            await store.upsert_department({"_id": dept, "name": dept})
            await store.insert_document({"_id": dept + "_doc", "dept_id": dept, "title": dept, "status": "active"})
        chunks = []
        for index in range(chunk_count):
            dept = "bench_a" if (index // len(TOPICS)) % 2 == 0 else "bench_b"
            doc_id = dept + "_doc"
            chunks.append({"_id": f"{doc_id}:{index}", "doc_id": doc_id, "dept_id": dept,
                           "chunk_index": index, "content": f"{TOPICS[index % len(TOPICS)]}，学校制度办理说明第{index + 1}项。"})
        for start in range(0, len(chunks), 250):
            batch = chunks[start:start + 250]
            await store.insert_chunks(batch)
            vectors = await container.embeddings.embed([chunk["content"] for chunk in batch])
            for chunk, vector in zip(batch, vectors):
                await container.vector_store.add(chunk["_id"], vector, {"doc_id": chunk["doc_id"], "dept_id": chunk["dept_id"], "chunk_index": chunk["chunk_index"]})
        container.bm25.index(chunks)
        load_time = time.perf_counter() - started
        # 预热 tokenizer、客户端及缓存，预热不计入延迟。
        await container.retrieval_agent.retrieve([TOPICS[0]], ["bench_a"], top_k=top_k)
        samples, returned, wrong_dept = [], 0, 0
        for _ in range(rounds):
            for query in TOPICS:
                start = time.perf_counter()
                hits = await container.retrieval_agent.retrieve([query], ["bench_a"], top_k=top_k)
                samples.append((time.perf_counter() - start) * 1000)
                returned += len(hits)
                wrong_dept += sum(hit.get("dept_id") != "bench_a" for hit in hits)
        return {"storage_mode": settings.storage_mode, "vector_backend": settings.vector_backend,
                "embedding": "hash", "dimension": settings.embedding_dim, "chunks": chunk_count,
                "queries": len(samples), "top_k": top_k, "load_seconds": round(load_time, 3),
                "latency_ms": {"mean": round(statistics.mean(samples), 3), "p50": round(percentile(samples, .5), 3),
                               "p95": round(percentile(samples, .95), 3), "p99": round(percentile(samples, .99), 3)},
                "hits_returned": returned, "wrong_department_hits": wrong_dept}
    finally:
        if hasattr(container, "close_storage"):
            await container.close_storage()
        elif container.mongo is not None:
            await container.mongo.close()
        await container.pi_runtime.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--chunks", type=int, default=1000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--top-k", type=int, default=5)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if min(args.chunks, args.rounds, args.top_k) <= 0:
        parser.error("参数必须为正整数")
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    report = asyncio.run(benchmark(args.chunks, args.rounds, args.top_k))
    text = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output:
        args.output.write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
