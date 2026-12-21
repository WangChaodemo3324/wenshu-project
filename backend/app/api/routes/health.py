"""健康检查 / 就绪探针。"""
from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter(tags=["health"])


@router.get("/healthz")
async def healthz():
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(request: Request):
    container = request.app.state.container
    issues = []
    if container.mongo is not None:
        try:
            await container.mongo.client.admin.command("ping")
        except Exception:
            issues.append("mongodb")
    if container.postgres is not None and not await container.postgres.ready():
        issues.append("postgres")
    if hasattr(container.session_store, "connect"):
        try:
            await container.session_store.redis.ping()
        except Exception:
            issues.append("redis")
    if issues:
        return JSONResponse(status_code=503, content={"status": "not_ready", "issues": issues})
    return {"status": "ready"}
