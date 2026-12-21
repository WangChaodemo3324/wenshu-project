"""PostgreSQL v1 字段映射：常用属性为类型化列，其余业务字段为 JSONB。"""
from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any


def _fields(text: str = "", *, integers: str = "", numbers: str = "", booleans: str = "",
            times: str = "", dates: str = "") -> dict[str, str]:
    return {name: kind for names, kind in (
        (text, "text"), (integers, "bigint"), (numbers, "float"), (booleans, "bool"),
        (times, "timestamp"), (dates, "date"),
    ) for name in names.split()}


# 初始 Schema 的固定映射。新增类型化列必须另建 Alembic revision。
FIELDS_V1: dict[str, dict[str, str]] = {
    "departments": _fields("name category", times="created_at updated_at"),
    "users": _fields("username name role dept_id password_hash", times="created_at"),
    "documents": _fields("dept_id title version status vector_status supersedes doc_type", integers="chunk_count",
                         times="created_at updated_at", dates="effective_date expiry_date"),
    "chunks": _fields("doc_id dept_id content content_hash embedding_id section_title", integers="chunk_index char_count"),
    "doc_relations": _fields("from_doc to_doc from_dept to_dept relation_type", numbers="confidence"),
    "skills": _fields("name dept_id scope status experiment_id replaces", integers="version", numbers="confidence",
                      times="created_at updated_at"),
    "hooks": _fields("name dept_id scope status", numbers="confidence", times="created_at updated_at"),
    "rules": _fields("name dept_id scope status content", integers="priority", numbers="confidence", times="created_at updated_at"),
    "feedback": _fields("session_id user_id kind signal query answer intent_type", booleans="consumed", times="created_at"),
    "traces": _fields("session_id user_id query answer", booleans="success", integers="latency_ms", numbers="cost", times="created_at"),
    "glossary": _fields("canonical dept_id", times="created_at"),
    "user_profiles": _fields("user_id role", integers="query_count", times="created_at last_active"),
    "dept_memory": _fields("dept_id", times="created_at updated_at"),
    "global_memory": _fields(times="created_at updated_at"),
    "faq_cache": _fields("dept_id", times="created_at updated_at expires_at"),
    "review_orders": _fields("doc_id dept_id status", integers="total correct", numbers="accuracy", times="created_at reviewed_at"),
    "test_questions": _fields("dept_id doc_id question", booleans="correct", times="created_at"),
    "strategy_versions": _fields("artifact_id artifact_type reason", integers="version", times="created_at"),
    "strategy_executions": _fields("artifact_id experiment_id session_id user_id group trace_id", integers="version",
                                   booleans="success", times="created_at completed_at"),
    "strategy_proposals": _fields("status", times="created_at"),
    "experiments": _fields("artifact_id artifact_type status", integers="version", numbers="gray_percent", times="created_at updated_at"),
    # 第二阶段使用原有共享精确检索；旧数组存放于 extras，pgvector 列留给第三阶段。
    "vector_embeddings": _fields("chunk_id doc_id dept_id embedding_model_version", integers="chunk_index dimension",
                                 booleans="searchable", times="created_at"),
    "async_jobs": _fields("type status", integers="attempt_count", times="lease_until created_at updated_at"),
    "conversation_events": _fields("session_id user_id type content trace_id", integers="seq", times="created_at expires_at"),
    "conversation_summaries": _fields("session_id user_id summary", times="updated_at expires_at"),
    "user_memory_items": _fields("user_id key status source_type", integers="revision", numbers="confidence", booleans="consent",
                                 times="created_at expires_at last_confirmed_at deleted_at"),
    "org_memory_items": _fields("dept_id scope type title content status review_status authority", integers="revision usage_count",
                                times="effective_from effective_to expires_at created_at updated_at"),
    "memory_candidates": _fields("user_id key status", times="created_at"),
    "memory_usage": _fields("memory_id session_id trace_id user_id", times="created_at"),
    "memory_audit": _fields("actor_id owner_id action memory_id", times="created_at"),
    "memory_topics": _fields("dept_id topic_key", integers="count", dates="date", times="created_at expires_at"),
    "memory_sequences": _fields("session_id user_id", integers="seq"),
}

INDEXES_V1 = {
    "users": [("username",), ("dept_id",)],
    "documents": [("dept_id", "status"), ("dept_id", "title", "created_at"), ("supersedes",)],
    "chunks": [("doc_id", "chunk_index"), ("dept_id", "doc_id")],
    "doc_relations": [("from_doc",), ("to_doc",), ("relation_type",)],
    "skills": [("status", "dept_id"), ("name", "version")], "hooks": [("status", "dept_id")],
    "rules": [("status", "scope", "priority")], "feedback": [("consumed", "created_at"), ("session_id",)],
    "traces": [("created_at",), ("session_id", "created_at"), ("user_id", "created_at")],
    "glossary": [("canonical",)], "review_orders": [("dept_id", "status"), ("doc_id",)],
    "test_questions": [("dept_id",), ("doc_id",)], "strategy_versions": [("artifact_id", "version")],
    "strategy_executions": [("artifact_id", "group"), ("experiment_id", "group"), ("trace_id",), ("session_id",)],
    "strategy_proposals": [("status", "created_at")], "experiments": [("status", "artifact_id")],
    "vector_embeddings": [("dept_id",), ("doc_id",)], "async_jobs": [("status", "created_at"), ("type",)],
    "conversation_events": [("session_id", "user_id"), ("user_id", "created_at"), ("expires_at",)],
    "conversation_summaries": [("user_id", "updated_at"), ("expires_at",)],
    "user_memory_items": [("user_id", "key", "status"), ("expires_at",)],
    "org_memory_items": [("status", "dept_id", "scope"), ("expires_at",)],
    "memory_candidates": [("user_id", "status")], "memory_usage": [("trace_id",), ("memory_id",), ("user_id",)],
    "memory_audit": [("actor_id", "created_at"), ("owner_id", "created_at")],
    "memory_topics": [("dept_id", "date"), ("expires_at",)], "memory_sequences": [("user_id",)],
}


def encoded_json(value: Any) -> Any:
    """将扩展字段中的日期转换为 JSON 支持的值。"""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: encoded_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [encoded_json(item) for item in value]
    return value


def column_value(kind: str, value: Any) -> Any:
    if value is None:
        return None
    if kind == "timestamp":
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    if kind == "date":
        return value if isinstance(value, date) else date.fromisoformat(value)
    return value


def split_document(collection: str, document: dict[str, Any]) -> dict[str, Any]:
    """分离类型化字段，记录空值/缺失与时间表现形式，保留历史扩展字段。"""
    fields = FIELDS_V1[collection]
    row = {"id": document["_id"]}
    extras = {key: value for key, value in document.items() if key not in fields and key != "_id"}
    metadata: dict[str, Any] = {"present": [], "original_time_strings": {}, "unparsed": {}, "extra_times": []}
    for name, kind in fields.items():
        row[name] = None
        if name not in document:
            continue
        value = document[name]
        metadata["present"].append(name)
        if kind in ("timestamp", "date") and isinstance(value, str):
            metadata["original_time_strings"][name] = value
        try:
            row[name] = column_value(kind, value)
        except (ValueError, TypeError, AttributeError):
            metadata["unparsed"][name] = encoded_json(value)

    def encode_extra(value: Any, path: list[Any]) -> Any:
        if isinstance(value, (datetime, date)):
            metadata["extra_times"].append([path, "datetime" if isinstance(value, datetime) else "date"])
            return value.isoformat()
        if isinstance(value, dict):
            return {key: encode_extra(item, path + [key]) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [encode_extra(item, path + [index]) for index, item in enumerate(value)]
        return value

    row["extras"] = encode_extra(extras, [])
    row["field_meta"] = metadata
    return row


def join_document(collection: str, row: dict[str, Any]) -> dict[str, Any]:
    document = {"_id": row["id"], **(row["extras"] or {})}
    metadata = row["field_meta"] or {}
    original = metadata.get("original_time_strings", {})
    unparsed = metadata.get("unparsed", {})
    for name in metadata.get("present", []):
        if name in FIELDS_V1[collection]:
            document[name] = unparsed.get(name, original.get(name, row[name]))
    for path, kind in metadata.get("extra_times", []):
        target = document
        for part in path[:-1]:
            target = target[part]
        key = path[-1]
        parser = datetime.fromisoformat if kind == "datetime" else date.fromisoformat
        target[key] = parser(target[key])
    return document
