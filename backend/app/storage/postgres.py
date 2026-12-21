"""PostgreSQL 异步连接池和 Schema 就绪检查。"""
from __future__ import annotations

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.config import Settings


SCHEMA_REVISION = "0001_postgres_storage"


class PostgresDB:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.pool = AsyncConnectionPool(
            conninfo=settings.postgres_dsn, min_size=settings.pg_pool_min_size,
            max_size=settings.pg_pool_max_size, timeout=settings.pg_pool_acquire_timeout_seconds,
            kwargs={"row_factory": dict_row, "options": (
                f"-c statement_timeout={settings.pg_statement_timeout_ms} "
                f"-c lock_timeout={settings.pg_lock_timeout_ms} -c timezone=UTC"
            )}, open=False,
        )

    async def connect(self) -> None:
        try:
            await self.pool.open(wait=True)
            async with self.pool.connection() as connection:
                version = await (await connection.execute("SELECT version_num FROM alembic_version")).fetchone()
                if not version or version["version_num"] != SCHEMA_REVISION:
                    raise RuntimeError("PostgreSQL Schema 未就绪，请先执行 alembic upgrade head")
        except Exception:
            await self.pool.close()
            raise

    async def ready(self) -> bool:
        if self.pool.closed:
            return False
        try:
            async with self.pool.connection() as connection:
                row = await (await connection.execute("SELECT 1 AS ready")).fetchone()
                return row == {"ready": 1}
        except Exception:
            return False

    async def close(self) -> None:
        await self.pool.close()
