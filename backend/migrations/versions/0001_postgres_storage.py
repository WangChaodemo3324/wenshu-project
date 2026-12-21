"""初始 PostgreSQL 持久化层（阶段 2）。"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from app.storage.postgres_mapping import FIELDS_V1, INDEXES_V1

revision = "0001_postgres_storage"
down_revision = None
branch_labels = None
depends_on = None

TYPES = {
    "text": sa.Text, "bigint": sa.BigInteger, "float": sa.Float, "bool": sa.Boolean,
    "timestamp": lambda: sa.DateTime(timezone=True), "date": sa.Date,
}


def upgrade() -> None:
    for name, fields in FIELDS_V1.items():
        columns = [sa.Column("id", sa.Text, primary_key=True)]
        columns.extend(sa.Column(key, TYPES[kind]()) for key, kind in fields.items())
        columns.extend([
            sa.Column("extras", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
            sa.Column("field_meta", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        ])
        constraints = []
        if name == "documents":
            constraints.extend([
                sa.UniqueConstraint("id", "dept_id", name="uq_documents_id_dept"),
                sa.CheckConstraint("chunk_count >= 0", name="ck_documents_chunk_count"),
            ])
        elif name == "chunks":
            constraints.extend([
                sa.UniqueConstraint("doc_id", "chunk_index", name="uq_chunks_doc_index"),
                sa.ForeignKeyConstraint(["doc_id", "dept_id"], ["documents.id", "documents.dept_id"],
                                        name="fk_chunks_doc_dept", onupdate="CASCADE"),
            ])
        elif name == "conversation_events":
            constraints.append(sa.UniqueConstraint("session_id", "seq", name="uq_events_session_seq"))
        op.create_table(name, *columns, *constraints)
        for index, keys in enumerate(INDEXES_V1.get(name, []), 1):
            op.create_index(f"ix_{name}_{index}", name, list(keys))
    op.execute("CREATE UNIQUE INDEX uq_users_username ON users (username) WHERE username IS NOT NULL")
    op.execute("CREATE INDEX ix_documents_file_hash ON documents (dept_id, (extras->'source'->>'file_hash'))")
    op.create_table("embedding_models", sa.Column("version", sa.Text, primary_key=True),
                    sa.Column("provider", sa.Text, nullable=False), sa.Column("model_name", sa.Text, nullable=False),
                    sa.Column("dimension", sa.Integer, nullable=False),
                    sa.Column("enabled", sa.Boolean, nullable=False, server_default=sa.false()),
                    sa.Column("metadata", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")))


def downgrade() -> None:
    op.drop_table("embedding_models")
    for name in reversed(FIELDS_V1):
        op.drop_table(name)
