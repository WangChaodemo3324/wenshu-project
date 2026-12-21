"""PostgresStore 字段契约和可选的隔离 PostgreSQL 集成测试。"""
from __future__ import annotations

import asyncio
import os
import sys
import uuid
from datetime import datetime, timezone

import pytest

from app.config import Settings
from app.storage.postgres_mapping import FIELDS_V1, join_document, split_document
from app.storage.store import COLLECTIONS


def test_schema_mapping_covers_all_collections():
    assert set(FIELDS_V1) == set(COLLECTIONS)


def test_document_shape_and_nested_datetime_round_trip():
    now = datetime.now(timezone.utc)
    doc = {"_id": "record", "user_id": "user", "key": "pref", "status": None,
           "value": {"updated": now, "values": [now, "literal"]}, "created_at": now,
           "expires_at": "2026-12-31T00:00:00+00:00", "extra": "field"}
    assert join_document("user_memory_items", split_document("user_memory_items", doc)) == doc
    legacy = {"_id": "doc", "dept_id": "demo", "effective_date": "", "source": {"file_hash": "hash"}}
    assert join_document("documents", split_document("documents", legacy)) == legacy


@pytest.fixture(scope="module")
def event_loop_policy():
    if sys.platform == "win32":
        return asyncio.WindowsSelectorEventLoopPolicy()
    return asyncio.DefaultEventLoopPolicy()


@pytest.mark.asyncio
@pytest.mark.skipif(not os.getenv("WENSHU_TEST_POSTGRES_DSN"), reason="需要已经 alembic upgrade head 的隔离 PostgreSQL 库")
async def test_postgres_crud_concurrency_and_shared_retrieval(monkeypatch):
    from app.deps import build_container
    from app.storage.postgres_store import PostgresStore

    settings = Settings(storage_mode="postgres", postgres_dsn=os.environ["WENSHU_TEST_POSTGRES_DSN"],
                        vector_backend="postgres", embedding_provider="hash", embedding_dim=128,
                        pi_agent_enabled=False, reranker_enabled=False, relay_api_key="", deepseek_api_key="")
    c = build_container(settings)
    assert isinstance(c.store, PostgresStore)
    await c.connect_storage()
    prefix = "pgtest_" + uuid.uuid4().hex
    now = datetime.now(timezone.utc)
    doc_id, chunk_id = prefix + "_doc", prefix + "_doc:0"
    try:
        original = {"_id": prefix, "user_id": prefix, "prefs": {"nested": now}, "created_at": now}
        await c.store.upsert("user_profiles", original)
        assert await c.store.get("user_profiles", prefix) == original
        assert await c.store.count("user_profiles", {"user_id": prefix}) == 1
        assert await c.store.find("user_profiles", {"prefs.nested": now}) == [original]
        assert not await c.store.find("user_profiles", {"user_id": "' OR 1=1 --"})
        with pytest.raises(ValueError):
            await c.store.find("users; DROP TABLE users")
        await asyncio.gather(*(c.store.increment("user_profiles", prefix, "prefs.count", 1) for _ in range(20)))
        assert (await c.store.get("user_profiles", prefix))["prefs"]["count"] == 20
        await asyncio.gather(*(c.store.increment("memory_sequences", prefix, "seq", 1,
                                                 {"session_id": prefix, "user_id": prefix}) for _ in range(20)))
        assert (await c.store.get("memory_sequences", prefix))["seq"] == 20
        with pytest.raises(RuntimeError):
            async with c.store.transaction() as transactional:
                await transactional.upsert("user_profiles", {"_id": prefix, "query_count": 1000})
                raise RuntimeError("rollback test")
        assert (await c.store.get("user_profiles", prefix))["prefs"]["count"] == 20
        await c.store.upsert("user_profiles", {"_id": prefix, "user_id": prefix, "query_count": 2})
        assert (await c.store.get("user_profiles", prefix)) == {"_id": prefix, "user_id": prefix, "query_count": 2}
        await c.store.upsert_department({"_id": prefix, "name": "测试部门"})
        await c.store.insert_document({"_id": doc_id, "dept_id": prefix, "status": "active", "title": "测试制度"})
        chunk = {"_id": chunk_id, "doc_id": doc_id, "dept_id": prefix, "chunk_index": 0,
                 "content": "申请时间为每学期第五周。", "metadata": {"note": "测试"}}
        await c.store.insert_chunks([chunk])
        await c.vector_store.add(chunk_id, await c.embeddings.embed_query(chunk["content"]), {"doc_id": doc_id, "dept_id": prefix})
        assert await c.store.list_active_chunks(prefix) == [chunk]
        hits = await c.retrieval_agent.retrieve(["申请时间"], [prefix])
        assert hits and hits[0]["id"] == chunk_id
        await c.store.update_document(doc_id, {"status": "archived"})
        assert not await c.retrieval_agent.retrieve(["申请时间"], [prefix])
        await c.store.update_document(doc_id, {"dept_id": prefix + "_moved"})
        assert (await c.store.get("chunks", chunk_id))["dept_id"] == prefix + "_moved"
        assert c.postgres is not None and await c.postgres.ready()
    finally:
        for collection, id_ in [("vector_embeddings", chunk_id), ("chunks", chunk_id), ("documents", doc_id),
                                ("departments", prefix), ("user_profiles", prefix), ("memory_sequences", prefix)]:
            await c.store.delete(collection, id_)
        await c.close_storage()
        await c.pi_runtime.close()


@pytest.mark.asyncio
@pytest.mark.skipif(not os.getenv("WENSHU_TEST_POSTGRES_DSN"), reason="需要已迁移的隔离 PostgreSQL 库")
async def test_postgres_api_ingest_and_chat(monkeypatch, tmp_path):
    import httpx

    from app import main as api_module
    from app import deps
    from app.storage.redis_store import MemorySessionStore
    from scripts.async_worker import process

    settings = Settings(storage_mode="postgres", postgres_dsn=os.environ["WENSHU_TEST_POSTGRES_DSN"],
                        vector_backend="postgres", embedding_provider="hash", embedding_dim=128,
                        pi_agent_enabled=False, reranker_enabled=False, relay_api_key="", deepseek_api_key="",
                        seed_demo_users=False, upload_storage_dir=str(tmp_path), dept_id="")
    monkeypatch.setattr(api_module, "get_settings", lambda: settings)
    # 此用例测试 PostgreSQL 与正常 HTTP 业务入口；Redis 另由自身的集成环境验证。
    monkeypatch.setattr(deps, "build_session_store", lambda settings: MemorySessionStore())
    prefix = "pge2e_" + uuid.uuid4().hex
    async with api_module.app.router.lifespan_context(api_module.app):
        c = api_module.app.state.container
        await c.store.upsert_user(c.auth._to_user({"username": prefix, "password": "temporary-test-password", "role": "admin"}))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api_module.app), base_url="http://test") as client:
            login = await client.post("/api/v1/auth/login", json={"username": prefix, "password": "temporary-test-password"})
            assert login.status_code == 200
            headers = {"Authorization": "Bearer " + login.json()["data"]["token"]}
            assert (await client.post("/api/v1/departments", json={"id": prefix, "name": "PG 测试部门"}, headers=headers)).json()["code"] == 0
            uploaded = await client.post("/api/v1/documents/upload", data={"dept_id": prefix},
                                         files={"file": (prefix + ".txt", "第一条 申请时间为每学期第五周。".encode("utf-8"), "text/plain")},
                                         headers=headers)
            assert uploaded.json()["code"] == 0
            job_id = uploaded.json()["data"]["job_id"]
            job = await c.store.get("async_jobs", job_id)
            result = await process(c, job)
            await c.job_queue.finish(job, "completed", result)
            status = await client.get(f"/api/v1/documents/jobs/{job_id}", headers=headers)
            assert status.json()["data"]["status"] == "completed"
            chat = await client.post("/api/v1/chat", json={"query": "申请时间是什么时候？", "dept_ids": [prefix]}, headers=headers)
            data = chat.json()["data"]
            assert chat.status_code == 200 and "第五周" in data["answer"]
            assert data["citations"] and data["verification"]["passed"] is True
            history = await client.get(f"/api/v1/chat/{data['session_id']}/history", headers=headers)
            assert len(history.json()["data"]) == 2
