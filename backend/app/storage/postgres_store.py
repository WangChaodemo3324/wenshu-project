"""DataStore 的 PostgreSQL 实现，支持类型化查询与行级原子更新。"""
from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.types.json import Jsonb

from app.storage.postgres import PostgresDB
from app.storage.postgres_mapping import FIELDS_V1, column_value, encoded_json, join_document, split_document
from app.storage.store import DataStore


class PostgresStore(DataStore):
    def __init__(self, database: PostgresDB, connection: AsyncConnection | None = None) -> None:
        self.database = database
        self._connection = connection

    @staticmethod
    def _table(collection: str) -> sql.Identifier:
        if collection not in FIELDS_V1:
            raise ValueError(f"未知集合: {collection}")
        return sql.Identifier(collection)

    @asynccontextmanager
    async def connection(self):
        if self._connection is not None:
            yield self._connection
        else:
            async with self.database.pool.connection() as connection:
                yield connection

    @asynccontextmanager
    async def transaction(self):
        async with self.connection() as connection:
            async with connection.transaction():
                yield PostgresStore(self.database, connection)

    @staticmethod
    def _where(collection: str, query: dict[str, Any] | None) -> tuple[sql.Composed | sql.SQL, list[Any]]:
        clauses, params = [], []
        for key, value in (query or {}).items():
            if key == "_id":
                clauses.append(sql.SQL("id = %s"))
                params.append(value)
            elif key in FIELDS_V1[collection]:
                kind = FIELDS_V1[collection][key]
                if value is None:
                    clauses.append(sql.SQL("{} IS NULL AND NOT (field_meta->'unparsed' ? %s)").format(sql.Identifier(key)))
                    params.append(key)
                    continue
                try:
                    converted = column_value(kind, value)
                except (ValueError, TypeError, AttributeError):
                    clauses.append(sql.SQL("field_meta->'unparsed'->%s = %s"))
                    params.extend([key, Jsonb(encoded_json(value))])
                else:
                    clauses.append(sql.SQL("{} = %s").format(sql.Identifier(key)))
                    params.append(converted)
            else:
                # 动态业务键是值参数，不能作为 SQL 标识符插入。
                path = key.split(".")
                if not all(path) or key.startswith("$"):
                    raise ValueError("无效查询字段")
                if value is None:
                    clauses.append(sql.SQL("COALESCE(extras #> %s::text[], 'null'::jsonb) = 'null'::jsonb"))
                    params.append(path)
                else:
                    clauses.append(sql.SQL("extras #> %s::text[] = %s"))
                    params.extend([path, Jsonb(encoded_json(value))])
        return (sql.SQL(" AND ").join(clauses) if clauses else sql.SQL("TRUE")), params

    @staticmethod
    def _order(collection: str) -> sql.SQL | sql.Composed:
        fields = FIELDS_V1[collection]
        if "created_at" in fields and "updated_at" in fields:
            return sql.SQL("COALESCE(created_at, updated_at) DESC NULLS LAST, id DESC")
        if "created_at" in fields or "updated_at" in fields:
            name = "created_at" if "created_at" in fields else "updated_at"
            return sql.SQL("{} DESC NULLS LAST, id DESC").format(sql.Identifier(name))
        return sql.SQL("id DESC")

    @staticmethod
    def _write_values(collection: str, document: dict[str, Any]):
        row = split_document(collection, document)
        row["extras"] = Jsonb(row["extras"])
        row["field_meta"] = Jsonb(row["field_meta"])
        return row

    async def _write(self, collection: str, document: dict[str, Any], *, insert_only: bool = False) -> None:
        table = self._table(collection)
        row = self._write_values(collection, document)
        columns = list(row)
        updates = sql.SQL(", ").join(sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(name), sql.Identifier(name))
                                    for name in columns if name != "id")
        conflict = sql.SQL("DO NOTHING") if insert_only else sql.SQL("DO UPDATE SET {}").format(updates)
        statement = sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT (id) {}").format(
            table, sql.SQL(", ").join(map(sql.Identifier, columns)),
            sql.SQL(", ").join(sql.Placeholder() for _ in columns), conflict,
        )
        async with self.connection() as connection:
            await connection.execute(statement, list(row.values()))

    async def upsert(self, collection: str, doc: dict[str, Any]) -> None:
        await self._write(collection, doc)

    async def get(self, collection: str, id_: str) -> dict[str, Any] | None:
        rows = await self.find(collection, {"_id": id_}, limit=1)
        return rows[0] if rows else None

    async def find(self, collection: str, query: dict[str, Any] | None = None, limit: int = 0) -> list[dict[str, Any]]:
        table = self._table(collection)
        where, params = self._where(collection, query)
        statement = sql.SQL("SELECT * FROM {} WHERE {} ORDER BY {}").format(table, where, self._order(collection))
        if limit:
            statement += sql.SQL(" LIMIT %s")
            params.append(limit)
        async with self.connection() as connection:
            rows = await (await connection.execute(statement, params)).fetchall()
        return [join_document(collection, row) for row in rows]

    async def delete(self, collection: str, id_: str) -> None:
        async with self.connection() as connection:
            await connection.execute(sql.SQL("DELETE FROM {} WHERE id = %s").format(self._table(collection)), (id_,))

    async def count(self, collection: str, query: dict[str, Any] | None = None) -> int:
        table = self._table(collection)
        where, params = self._where(collection, query)
        async with self.connection() as connection:
            row = await (await connection.execute(sql.SQL("SELECT count(*) AS total FROM {} WHERE {}").format(table, where), params)).fetchone()
        return row["total"]

    async def increment(self, collection: str, id_: str, field: str, amount: int = 1,
                        defaults: dict[str, Any] | None = None) -> dict[str, Any]:
        # 行锁覆盖读取及更新，支持嵌套计数和并发首次创建。
        parts = field.split(".")
        if not all(parts) or parts[0] == "_id":
            raise ValueError("无效计数字段")
        table = self._table(collection)
        async with self.transaction() as store:
            await store._write(collection, {**(defaults or {}), "_id": id_}, insert_only=True)
            row = await (await store._connection.execute(sql.SQL("SELECT * FROM {} WHERE id = %s FOR UPDATE").format(table), (id_,))).fetchone()
            document = join_document(collection, row)
            target = document
            for part in parts[:-1]:
                target = target.setdefault(part, {})
            target[parts[-1]] = int(target.get(parts[-1], 0)) + amount
            await store.upsert(collection, document)
            return document

    async def _get_many(self, collection: str, ids: list[str]) -> list[dict[str, Any]]:
        if not ids:
            return []
        async with self.connection() as connection:
            rows = await (await connection.execute(sql.SQL("SELECT * FROM {} WHERE id = ANY(%s)").format(self._table(collection)), (ids,))).fetchall()
        by_id = {row["id"]: join_document(collection, row) for row in rows}
        return [by_id[id_] for id_ in ids if id_ in by_id]

    async def get_chunks_by_ids(self, ids: list[str]) -> list[dict[str, Any]]:
        return await self._get_many("chunks", ids)

    async def get_documents_by_ids(self, ids: list[str]) -> list[dict[str, Any]]:
        return await self._get_many("documents", list(dict.fromkeys(ids)))

    async def list_active_chunks(self, dept_id: str | None = None) -> list[dict[str, Any]]:
        statement = "SELECT c.* FROM chunks c JOIN documents d ON d.id=c.doc_id AND d.dept_id=c.dept_id WHERE d.status='active'"
        params = []
        if dept_id:
            statement += " AND d.dept_id=%s"
            params.append(dept_id)
        statement += " ORDER BY c.id"
        async with self.connection() as connection:
            rows = await (await connection.execute(statement, params)).fetchall()
        return [join_document("chunks", row) for row in rows]

    async def list_recent_traces(self, limit: int = 500) -> list[dict[str, Any]]:
        return await self.find("traces", limit=limit)

    async def insert_chunks(self, chunks: list[dict[str, Any]]) -> None:
        if not chunks:
            return
        rows = [self._write_values("chunks", chunk) for chunk in chunks]
        names = list(rows[0])
        updates = sql.SQL(", ").join(sql.SQL("{}=EXCLUDED.{}").format(sql.Identifier(name), sql.Identifier(name))
                                     for name in names if name != "id")
        statement = sql.SQL("INSERT INTO chunks ({}) VALUES ({}) ON CONFLICT (id) DO UPDATE SET {}").format(
            sql.SQL(", ").join(map(sql.Identifier, names)), sql.SQL(", ").join(sql.Placeholder() for _ in names), updates,
        )
        async with self.connection() as connection:
            async with connection.cursor() as cursor:
                await cursor.executemany(statement, [list(row.values()) for row in rows])

    async def delete_chunks_by_doc(self, doc_id: str) -> None:
        async with self.connection() as connection:
            await connection.execute("DELETE FROM chunks WHERE doc_id = %s", (doc_id,))
