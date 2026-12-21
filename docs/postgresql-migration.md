# 文枢 MongoDB 迁移 PostgreSQL + pgvector 技术方案

> 本文基于文枢现有源码制定，供后续开发、迁移和验收使用。设计中的 DDL、命令及性能目标以各阶段记录的实际实现和基线测试结果为准。

> 实施进度更新（阶段 1-2）见 [阶段 1-2 验证记录](postgresql-stage12-results.md)。初始 PostgreSQL Schema 与兼容存储已经实现，本文后续详细设计仍作为阶段 3～6 的实施参考。

## 1. 迁移决策与目标

将主存储由 MongoDB 7.0 迁移至 PostgreSQL，并引入 pgvector 完成共享向量检索。Redis 继续负责短期工作记忆及 Redis Stream 作业调度。Python Harness、pi Agent Runtime、FastAPI、Next.js 和 Kubernetes 的业务架构延续现有设计。

| 目标 | 具体要求 |
|---|---|
| 功能兼容 | 学生问答、引用溯源、部门管理、异步入库、审核、记忆、Loop、历史会话和反馈正常工作 |
| 数据完整性 | 原字符串 ID、文档版本、引用关系、用户密码哈希、记忆时效和策略状态完整保留 |
| 检索质量 | 保留中文 BM25、语义向量检索、RRF 和重排的职责，修复现有检索缺陷并控制召回损失 |
| 检索性能 | 共享持久化词法索引和向量索引，数据库内完成过滤、候选排序和批量读取 |
| 并发一致性 | 通过事务、唯一约束、原子更新和幂等操作处理版本切换、计数、反馈以及策略更新 |
| 渐进交付 | Mongo 和 PostgreSQL 两套后端在验证期间均可运行，使用配置切换并准备数据回迁方案 |
| 可验证性 | 迁移前后使用相同数据、模型、参数和硬件，保存质量、延迟、吞吐与资源消耗报告 |

### 1.1 技术选型

| 组件 | 方案 | 理由 |
|---|---|---|
| PostgreSQL | 建议以 PostgreSQL 18 为目标版本 | 支持关系约束、事务、JSONB、索引和成熟的 SQL 查询能力 |
| pgvector | 选择与目标 PostgreSQL 版本兼容且经验证的固定稳定版本 | 支持精确向量检索、HNSW、IVFFlat 和半精度索引 |
| Python 数据库客户端 | psycopg 3 异步驱动 + `psycopg_pool.AsyncConnectionPool` + pgvector Python 适配器 | 对现有异步 Python 接口改造较小，便于实现 SQL、事务和向量参数绑定 |
| Schema 迁移 | Alembic，使用显式 SQL 版本脚本 | 可重复执行、记录版本和控制 DDL 发布，业务层无需引入 ORM |
| Redis | 延续现有 Redis 7 和 Redis Stream | 维持短期记忆、会话、缓存及任务通知链路 |
| Embedding | 保持 `text-embedding-3-large`、3072 维 | 数据库迁移期间控制模型变量，便于比较召回质量 |
| 中文关键词检索 | jieba + PostgreSQL 持久化倒排表，实现现有 BM25 公式 | 沿用中文分词和 BM25 排名语义，消除逐次读全量文档并重新分词的开销 |

版本号在实施时锁定 Python 依赖和镜像 digest，并先做 PostgreSQL、pgvector、Python 驱动兼容性验证。PostgreSQL 18 与 pgvector 的组合为本设计的工程选择，具体小版本根据部署环境确定。

## 2. 现状审查与改造边界

### 2.1 现有系统中的数据库依赖

| 模块/文件 | 现有设计 | 迁移要求 |
|---|---|---|
| `backend/app/storage/store.py` | 统一 `DataStore`，6 个底层抽象操作，`MongoStore`/`MemoryStore` 实现 | 新增 `PostgresStore`，保持字典返回结构并提供批量及事务方法 |
| `backend/app/storage/mongodb.py` | Motor 异步连接、Mongo 索引和 TTL | 新增 PostgreSQL 连接池、DDL 迁移及过期数据清理 |
| `backend/app/storage/models.py` | Pydantic 数据模型及 `_id` 别名 | 保留业务模型与序列化约定 |
| `backend/app/deps.py` | 直接构建 MongoDB，按向量后端选择 BM25 | 分别装配主存储、向量索引和词法索引 |
| `backend/app/main.py` | Mongo 连接、种子初始化、启动索引重建 | 改为统一持久化生命周期，持久化检索索引仅检查版本与就绪状态 |
| `backend/app/retrieval/vector_store.py` | MongoVectorStore 读取向量并在 Python 中计算余弦相似度 | 新增 PgVectorStore，在数据库内计算距离和过滤 |
| `backend/app/retrieval/bm25.py` | SharedBM25Index 每次读取 active chunks 并重建索引 | 改为持久化中文倒排索引 |
| `backend/app/retrieval/hybrid.py` | RRF 后直接重排候选，部分向量候选缺正文 | 批量回填有效正文，重排后统一排序 |
| `backend/app/pipeline/indexer.py` | 文档、切片、向量分步写入，失败手动清理 | 将索引写入、版本发布和失效处理放入数据库事务 |
| `backend/app/memory/` | 通用 DataStore 读写、原子计数与 TTL | 保留五类记忆，补齐有效时间判断、并发与删除语义 |
| `backend/app/loop/`、`review/` | 策略、版本、实验、审核、回放经通用存储访问 | 迁移数据并逐步引入事务及并发状态更新 |
| `backend/app/storage/job_queue.py` | Mongo 作业状态 + Redis Stream | 保持 Redis 通知机制，PG 保存状态并支持恢复 |
| `backend/app/storage/redis_store.py` | 仅在 `storage_mode == "mongo"` 时使用 Redis | 包括 PostgreSQL 模式，memory 模式继续使用内存 |
| `backend/scripts/` | 多个脚本直接访问 `container.mongo` | 统一连接、关闭和资源释放，覆盖所有运行入口 |
| `deploy/`、`docker-compose.yml` | Mongo 服务、卷、Secret、部署参数 | 增加 PostgreSQL、pgvector、Schema 迁移 Job 与持久卷 |
| `backend/tests/`、`backend/evaluation/`、`loadtest/` | 主要为内存测试，Mongo 实现测试多为替身 | 新增真实 PostgreSQL/pgvector/Redis 集成测试及对照压测 |

源码位置可从 [存储层](../backend/app/storage/store.py)、[依赖装配](../backend/app/deps.py)、[混合检索](../backend/app/retrieval/hybrid.py) 和 [架构说明](architecture.md) 进入。

### 2.2 目标架构

```mermaid
flowchart LR
    WEB[Next.js 学生端/管理端] --> API[FastAPI / Python Harness]
    API --> PI[pi Agent Runtime]
    API --> DA[部门 Agent]
    API --> RET[混合检索服务]
    DA --> RET
    RET --> BM25[PG 中文 BM25 倒排索引]
    RET --> VEC[pgvector HNSW / 精确排序]
    BM25 --> PG[(PostgreSQL)]
    VEC --> PG
    API --> STORE[PostgresStore]
    DA --> STORE
    STORE --> PG
    API --> REDIS[(Redis 会话/缓存/Stream)]
    REDIS --> WORKER[异步 Worker / Loop]
    WORKER --> STORE
    WORKER --> PI
```

数据检索和权限治理继续由 Python 控制平面负责。部门 Agent 通过同一套持久化检索接口访问数据，pi Runtime 继续使用经过鉴权的内部 API。

## 3. PostgreSQL 数据模型

### 3.1 建模原则与兼容约定

- 主键采用 `text` 类型，保存现有 `_id` 原值。数据库使用 `id` 字段时由适配器双向映射 `_id`，保留 `doc_id:chunk_index` 等复合字符串引用。
- 查询、关联、排序和约束频繁使用的字段放入类型化列。复杂工作流、Trace 快照、额外元数据和未频繁过滤的扩展属性放入 JSONB。
- 同一字段由一个位置负责写入。已映射的类型化列从 JSONB 扩展属性中移除，在 `PostgresStore` 返回时合并。避免 JSONB 和列独立更新造成不一致。
- 数据库时间使用 `timestamptz` 并统一 UTC。现有代码中涉及 Python `datetime` 和 ISO8601 字符串两种表示时，按模型约定进行确定性序列化，兼容现有排序、TTL 及 API 响应。
- 空的部门范围字段（`""`，表示全局）可在正式外键列映射成 SQL NULL，读取时还原。`anonymous`、`internal`、`system` 等历史调用身份允许保留文本标识，只有真实账户引用才强制外键。
- 对历史记录缺失字段、显式 `null`、空字符串和空数组制定映射表。涉及 `find()` 的过滤字段保持其既有匹配语义，禁止使用不区分缺失与空值的随意转换。
- 文档采用逻辑状态（`indexing/draft/review/active/archived/deleted`）和版本链。历史引用及审计记录保留旧数据；物理删除先检查依赖与用户隐私删除要求。
- 约束分阶段验证。先在暂存区生成重复、孤立、异常日期、跨部门引用报告，再清理或经业务规则确认处置，最后启用外键及唯一约束。

### 3.2 集合到表的映射

以下覆盖现有 `DataStore.COLLECTIONS` 的 32 项。表名沿用集合名，便于迁移脚本、业务调试及数据核对；原子计数、BM25 及来源映射的新增物理表另列。

| 原 Mongo 集合 / PG 表 | 类型化核心字段（除 id） | JSONB / 数组等扩展 | 主要索引及关联 |
|---|---|---|---|
| `departments` | name, category, created_at, updated_at | admin_users, agent_config, review_stats, fade_out 等 | PK，部门名称查询按需加索引 |
| `users` | username, name, role, dept_id, password_hash, created_at | 额外账号属性 | username UNIQUE，dept_id FK |
| `documents` | dept_id, title, version, status, vector_status, file_hash, supersedes, effective_date, expiry_date, created_at, updated_at | source 扩展字段、tags、applicable_scope、cross_refs 等 | dept/status，dept/title/created_at，文件哈希唯一策略 |
| `chunks` | doc_id, dept_id, chunk_index, content, content_hash, embedding_id, section_title, char_count | section_path, keywords, metadata | UNIQUE(doc_id, chunk_index)，文档与部门关联 |
| `doc_relations` | from_doc, to_doc, from_dept, to_dept, relation_type, confidence | description, verified_by 等 | 两端 doc_id 索引、relation_type 索引 |
| `skills` | name, dept_id, scope, status, version, confidence, experiment_id, replaces, created_at, updated_at | trigger, action, metrics, rubric_rules, replay 等 | dept/status，name/version，实验关联 |
| `hooks` | name, dept_id, scope, status, confidence, created_at | trigger, action 等 | dept/status，scope/status |
| `rules` | name, dept_id, scope, status, priority, content, confidence, created_at | 规则扩展属性 | scope/status/priority，dept/status |
| `feedback` | session_id, user_id, kind, signal, consumed, query, answer, intent_type, created_at | dept_ids, detail | 未消费部分索引、session_id/created_at |
| `traces` | session_id, user_id, query, answer, success, latency_ms, cost, created_at | intent, citations, verification, retrieved_chunks 等 | created_at DESC，session_id/created_at，user_id/created_at |
| `glossary` | canonical, dept_id, created_at | synonyms、其他术语属性 | canonical，dept_id |
| `user_profiles` | user_id, query_count, role, last_active, created_at | prefs, feedback_counts 等历史兼容字段 | user_id 唯一，原子计数映射 |
| `dept_memory` | dept_id（若记录存在该字段）, updated_at | 热点统计与部门属性 | 主键、dept_id |
| `global_memory` | updated_at, created_at | calendar, global_rules 等 | 主键，保留 `global` 记录 |
| `faq_cache` | 按现存实际字段映射 | 历史缓存数据 | 主键；留存并按业务需要继续使用 |
| `review_orders` | doc_id, dept_id, status, total, correct, accuracy, created_at, reviewed_at | qa_pairs, sampled_review, 审核元数据 | dept/status/created_at，doc_id |
| `test_questions` | dept_id, doc_id, question, correct, created_at | expected, answer, citations, verdict 等 | dept/created_at，doc_id |
| `strategy_versions` | artifact_id, artifact_type, version, reason, created_at | snapshot | artifact_id/version DESC，快照主键历史保留 |
| `strategy_executions` | artifact_id, experiment_id, version, session_id, user_id, group, success, trace_id, created_at, completed_at | bucket, query 等 | experiment_id/group，artifact_id/version，trace_id |
| `strategy_proposals` | status, created_at | 候选策略、原因和关联 ID | status/created_at |
| `experiments` | artifact_id, artifact_type, version, status, gray_percent, created_at, updated_at | replay, outcome 指标 | artifact_id/status，status/updated_at |
| `vector_embeddings` | chunk_id, doc_id, dept_id, embedding_model_version, dimension, embedding, searchable | 向量来源及生成元数据 | UNIQUE(chunk_id, model_version)，HNSW，dept_id，doc_id |
| `async_jobs` | type, status, attempt_count, lease_until, created_at, updated_at | payload, progress, result 等 | status/created_at，lease_until，job_id |
| `conversation_events` | session_id, user_id, seq, type, content, trace_id, created_at, expires_at | dept_ids, metadata | UNIQUE(session_id, seq)，user_id/created_at，expires_at |
| `conversation_summaries` | session_id, user_id, summary, updated_at, expires_at | resolved_entities, unresolved_questions, citation_ids 等 | session_id 唯一，user_id/updated_at，expires_at |
| `user_memory_items` | user_id, key, status, revision, source_type, consent, confidence, created_at, expires_at | value, category, authority 等 | 活跃记忆唯一索引、user/status、expires_at |
| `org_memory_items` | dept_id, scope, type, title, content, status, review_status, authority, revision, usage_count, effective_from, effective_to, expires_at | access_scope, 额外属性，来源映射见下表 | scope/dept/status，review_status，expires_at |
| `memory_candidates` | user_id, key, status, created_at | value, source_event_id, 置信度等 | user/status，status/created_at |
| `memory_usage` | memory_id, session_id, trace_id, user_id, created_at | memory_type, 召回信息等 | trace_id，memory_id，user_id/created_at |
| `memory_audit` | actor_id, owner_id, action, memory_id, created_at | result 和变更详情 | actor_id/created_at，owner_id/created_at |
| `memory_topics` | dept_id, topic_key, date, count, created_at, expires_at | 统计扩展 | dept/date，expires_at |
| `memory_sequences` | session_id, user_id, seq | 扩展属性 | session_id 唯一，user_id |

上表定义核心字段及索引方向，最终字段清单以生产样本扫描及现有 Pydantic/字典实际键名为准。`vector_embeddings` 可保留原向量 `_id` 为兼容标识，同时使用 chunk 与模型版本作为业务唯一键；兼容读取默认当前模型的记录。首次导入的旧向量需验证空间来源。`documents.file_hash` 从旧 `source.file_hash` 提取，适配器将其重新嵌入 `source` 对象并还原其他源文件属性。新增向量模型版本时使用包含版本标识的独立物理主键，保留原 chunk 引用。

新增辅助表如下。

| 新表 | 用途 |
|---|---|
| `org_memory_sources` | 保存 memory_id、doc_id、chunk_id、document_version，重建兼容 `source_refs/source_doc_ids`；支持按文档批量失效及真实引用约束 |
| `embedding_models` | 记录模型名称、提供方、维数、精度、模型版本及激活状态；同一模型别名可绑定不同生成配置 |
| `bm25_postings` | 每个 chunk 的 token、词频 tf，用于倒排候选召回 |
| `bm25_documents` | chunk_id、dept_id、token_count、分词版本及可检索状态 |
| `bm25_corpus_stats` | 维护全局和部门语料的有效文档数 N、总 token 数 |
| `bm25_term_stats` | 维护全局和部门语料中各 token 的文档频率 df |
| `migration_runs` / `migration_checkpoints` | 保存批次、水位、迁移状态和核对结果 |
| `async_job_outbox` | 作业记录与待发布通知同事务落库，处理数据库写入和 Redis 发布间的故障 |
| `migration_changes` | 切换试运行期间记录目标端的已提交变更，用于回迁，包含业务主键、操作类型、序号和事务标识 |

### 3.3 核心表 DDL 示例

以下 SQL 展示首批核心表设计及约束。完整迁移脚本需覆盖上一节其余类型化字段、表和索引，DDL 由独立迁移任务执行。

```sql
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE departments (
    id text PRIMARY KEY,
    name text NOT NULL,
    category text,
    created_at timestamptz,
    updated_at timestamptz,
    extras jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE documents (
    id text PRIMARY KEY,
    dept_id text NOT NULL REFERENCES departments(id),
    title text NOT NULL,
    version text NOT NULL,
    status text NOT NULL CHECK (status IN (
        'indexing', 'draft', 'review', 'active', 'archived', 'deleted'
    )),
    vector_status text NOT NULL DEFAULT 'pending'
        CHECK (vector_status IN ('pending', 'ready', 'failed')),
    file_hash text,
    supersedes text REFERENCES documents(id) DEFERRABLE INITIALLY DEFERRED,
    effective_date date,
    expiry_date date,
    chunk_count integer NOT NULL DEFAULT 0 CHECK (chunk_count >= 0),
    created_at timestamptz,
    updated_at timestamptz,
    extras jsonb NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE(id, dept_id)
);

CREATE INDEX idx_documents_dept_status ON documents (dept_id, status);
CREATE INDEX idx_documents_versions
    ON documents (dept_id, title, created_at DESC);

CREATE UNIQUE INDEX uq_documents_live_hash
    ON documents (dept_id, file_hash)
    WHERE status <> 'deleted' AND file_hash IS NOT NULL AND file_hash <> '';

CREATE UNIQUE INDEX uq_documents_active_title
    ON documents (dept_id, title) WHERE status = 'active';

CREATE TABLE chunks (
    id text PRIMARY KEY,
    doc_id text NOT NULL,
    dept_id text NOT NULL,
    chunk_index integer NOT NULL CHECK (chunk_index >= 0),
    content text NOT NULL,
    content_hash text,
    section_title text,
    embedding_id text,
    char_count integer,
    section_path text[] NOT NULL DEFAULT '{}',
    keywords text[] NOT NULL DEFAULT '{}',
    metadata jsonb NOT NULL DEFAULT '{}',
    extras jsonb NOT NULL DEFAULT '{}',
    FOREIGN KEY (doc_id, dept_id) REFERENCES documents(id, dept_id),
    UNIQUE(doc_id, chunk_index),
    UNIQUE(id, doc_id, dept_id)
);
CREATE INDEX idx_chunks_dept_doc ON chunks (dept_id, doc_id, chunk_index);

CREATE TABLE embedding_models (
    version text PRIMARY KEY,
    provider text NOT NULL,
    model_name text NOT NULL,
    dimension integer NOT NULL CHECK (dimension > 0),
    enabled boolean NOT NULL DEFAULT false,
    metadata jsonb NOT NULL DEFAULT '{}'
);

CREATE TABLE vector_embeddings (
    id text PRIMARY KEY,
    chunk_id text NOT NULL,
    doc_id text NOT NULL,
    dept_id text NOT NULL,
    embedding_model_version text NOT NULL REFERENCES embedding_models(version),
    dimension integer NOT NULL CHECK (dimension = 3072),
    embedding vector(3072) NOT NULL,
    searchable boolean NOT NULL DEFAULT false,
    content_hash text,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(chunk_id, embedding_model_version),
    FOREIGN KEY (chunk_id, doc_id, dept_id) REFERENCES chunks(id, doc_id, dept_id)
);

CREATE INDEX idx_embeddings_dept ON vector_embeddings
    (embedding_model_version, dept_id) WHERE searchable;
CREATE INDEX idx_embeddings_doc ON vector_embeddings (doc_id);
CREATE INDEX idx_embeddings_hnsw
    ON vector_embeddings USING hnsw ((embedding::halfvec(3072)) halfvec_cosine_ops)
    WHERE searchable;
```

当前索引范围限定为 3072 维。切换维度时，应另建相应的向量列或按模型维度拆表，完成重新生成与独立验收后切换。对历史存在同名多条 active 文档的情况，先生成版本冲突报告并确认有效版本，再启用 `uq_documents_active_title`；该索引落实项目已有“同部门同标题视为版本更新”的业务规则。

用户记忆和情景记忆需要部分唯一索引及过期索引。示例假定相应表已依映射清单建立。

```sql
CREATE UNIQUE INDEX uq_active_user_memory
    ON user_memory_items (user_id, key) WHERE status = 'active';
CREATE UNIQUE INDEX uq_conversation_event_seq
    ON conversation_events (session_id, seq);
CREATE INDEX idx_conversation_events_expiry
    ON conversation_events (expires_at) WHERE expires_at IS NOT NULL;
CREATE INDEX idx_feedback_pending
    ON feedback (created_at) WHERE consumed = false;
CREATE INDEX idx_strategy_executions_experiment_group
    ON strategy_executions (experiment_id, "group", created_at);
```

所有生产索引根据实际查询和写入负载逐步创建。普通索引可随首次空库 Schema 创建，存量大表应使用单独的并发索引构建步骤，并确认索引有效。

## 4. 存储层与事务实现

### 4.1 新增文件及接口

```text
backend/
├── app/storage/
│   ├── store.py                  # 现有接口与 Mongo/Memory，新增扩展契约
│   ├── postgres.py               # 异步连接池、事务、健康检查
│   ├── postgres_store.py         # PostgresStore 的实现
│   └── postgres_mapping.py       # 表字段、转换、允许查询与序列化规则
├── app/retrieval/
│   ├── pgvector_store.py          # pgvector 检索与批量索引操作
│   └── postgres_bm25.py           # 持久化倒排检索
├── migrations/                   # 新增 Alembic 版本迁移
├── scripts/
│   ├── migrate_mongo_to_pg.py     # 预检查、迁移、核对与断点恢复
│   ├── verify_pg_migration.py     # 对比两端数据关系与摘要
│   ├── rebuild_pg_indexes.py      # 重建词法、向量索引与模型版本
│   └── rollback_pg_to_mongo.py    # 试运行变更回迁与核对
└── tests/
    ├── test_postgres_store.py
    ├── test_postgres_retrieval.py
    └── test_postgres_migration.py
```

`DataStore` 现有 6 个抽象入口保持兼容，先实现以下语义，再添加领域批量方法。

| 接口 | PostgreSQL 实现与要求 |
|---|---|
| `upsert` | 参数化 `INSERT ... ON CONFLICT (id) DO UPDATE`，保持 Mongo `replace_one` 的全量替换语义；未提供的扩展字段按约定清理 |
| `get` | 通过 PK 查询，序列化为业务字典并还原 `_id` |
| `find` | 通过允许字段映射生成 SQL WHERE；等值、空值、嵌套字段和 limit 语义通过契约测试确认；表名和列名只从白名单选择 |
| `delete` | 参数化 DELETE，按领域依赖决定逻辑删除、限制删除或级联 |
| `count` | SQL `COUNT(*)`，复用过滤翻译逻辑，并验证空值语义 |
| `increment` | 行级并发安全的原子更新，支持 `prefs.intent_counts.xxx` 等嵌套路径及缺失记录默认值 |
| `get_chunks_by_ids` | `WHERE id = ANY(%s)` 或等效批量查询，返回结果按输入 ID 顺序重排 |
| `list_active_chunks` | JOIN documents，并将 active、部门过滤放入 SQL，不进行全量 Python 过滤 |
| `list_recent_traces` | SQL `ORDER BY created_at DESC NULLS LAST, id DESC LIMIT ...`，明确稳定排序 |
| `insert_chunks` / batch upsert | 使用分批 INSERT、COPY 暂存表及合并，避免每个 chunk 独立网络请求 |
| `expire_before` / `delete_batch` | 数据库内按条件成批清理过期或指定所有者的记录 |
| `transaction` | 通过异步上下文管理器获得同一连接，通过绑定的 store 完成复合操作 |

Mongo 基线中的通用 `find` 与 MemoryStore 目前排序方式有所差异。迁移契约以业务所需的稳定排序为准，近期 Trace、会话历史、作业领取和其他具有顺序要求的查询使用显式领域接口。

### 4.2 连接池和运行时配置

新增拟议环境变量。

```dotenv
STORAGE_MODE=postgres
POSTGRES_DSN=postgresql://wenshu:<password>@postgres:5432/wenshu
PG_POOL_MIN_SIZE=1
PG_POOL_MAX_SIZE=5
PG_POOL_ACQUIRE_TIMEOUT_SECONDS=3
PG_STATEMENT_TIMEOUT_MS=5000
PG_LOCK_TIMEOUT_MS=2000

VECTOR_BACKEND=pgvector
LEXICAL_BACKEND=postgres_bm25
EMBEDDING_PROVIDER=relay
EMBEDDING_MODEL=text-embedding-3-large
EMBEDDING_DIM=3072
EMBEDDING_MODEL_VERSION=relay-text-embedding-3-large-3072-v1
REDIS_ADDR=redis://:<password>@redis:6379
```

配置中的口令是占位符，实际环境通过 Secret 或本地 `.env` 提供。存储配置允许 `mongo`、`postgres`、`memory`，部署清单中业务服务与 Worker 必须选择同一持久化后端。Postgres + pgvector + PostgreSQL BM25 为目标组合。离线内存模式继续使用 hash embedding 和内存检索。

每个 FastAPI 进程、每个独立 Worker 启动一个异步连接池，关闭时释放；连接池初值需结合部署总副本数。所有连接注册 pgvector 适配器，健康检查分别验证数据库连接、Schema 版本、扩展与共享索引状态。

池连接预算按 `总Pod数 × 每Pod工作进程数 × pool_max_size` 求和。若 20 个部门 Pod 各使用 5 个连接，加上 API 与 Worker，连接数量可能已经超过 100，需要预留管理连接并按负载调整。需要时引入 PgBouncer 前先验证事务池及驱动预编译语句的兼容性。

启动阶段遇到 PostgreSQL 或 Redis 不可用时返回未就绪状态并重试，生产持久化请求不可静默切换到各 Pod 的内存数据库。就绪探针和 K8s 始终以依赖实际可用情况决定是否接收流量。

### 4.3 各业务的事务边界

| 操作 | 建议事务范围 |
|---|---|
| 文档发布及版本替换 | 校验目标索引完整 → 锁定同部门标题版本链 → 归档旧版本 → 激活新版本 → 切换可检索状态及组织记忆失效 |
| 用户记忆版本写入 | 原 active 项标记 superseded → 写入新 revision → 记录审计；同一 user/key 串行或事务重试 |
| 情景事件追加 | 原子增加会话序号 → 写入事件，两步同事务；唯一约束防重复 seq |
| 组织记忆发布 | 验证 doc/chunk/版本及部门 → 写入记忆与来源映射 → 记录审计 |
| 审核提交 | 从 pending 条件更新或加锁 → 写入审核题库、反馈 → 原子累积统计和推进部门阶段 |
| Loop 策略部署 | 锁定候选及版本 → 校验审核、回测与发布权限 → 保存策略快照、实验状态 → 提交激活 |
| Loop 策略回滚 | 保存失败原因 → 恢复上一有效版本/禁用候选 → 更新实验状态，保证版本与实验一致 |
| 异步作业提交 | 写入 async_jobs + outbox 同事务，提交后独立发布 Redis Stream 通知 |

LLM、Embedding、Reranker 和 HTTP 请求放在短事务外完成。可先生成候选及数据，再通过条件更新提交状态，避免跨模型请求长期占用连接及锁。捕获唯一约束冲突和可重试并发冲突，最大重试次数、退避及最终错误需可观测。

原子计数优先将 query_count、usage_count、seq 等高频数值放在类型化列，嵌套计数可使用受控 JSONB 更新或明细计数表，兼容 `increment()` 的 defaults 对象。使用 `INSERT ... ON CONFLICT ... DO UPDATE` 或 `UPDATE ... RETURNING` 在数据库内完成计算；读后整行覆盖的更新路径逐步使用锁或领域操作替代，防止并发丢失。

### 4.4 TTL 和个人记忆生命周期

Mongo TTL 索引迁移为显式保留策略。所有具有时效字段的记录在召回时判断 `expires_at IS NULL OR expires_at > now()`，并保留原业务的有效时间、授权、来源状态检查。

现有 `MemoryRetentionManager` 增加数据库批量过期清理接口。后台按配置间隔（建议起始 5 分钟）处理有索引的 `expires_at`，每次少量记录，例如 500～1000，记录清理数量与耗时。多 Worker 环境使用单个维护租约或 `FOR UPDATE SKIP LOCKED` 避免重复处理长批次。针对用户删除请求，事件、摘要、画像、相关使用记录及序号由领域事务清理，并按现有 API 约定写审计记录。

历史会话、Trace、审核记录的保留周期分别治理，避免把会话 TTL 自动扩展到业务审计数据。备份中的个人删除处置与恢复后的再删除需形成验证流程。

## 5. RAG 检索迁移与性能保护

### 5.1 PgVectorStore

沿用 `VectorStore` 的 `add/search/delete_by_doc/count` 契约，并新增批量写入 `add_many`、批量状态切换和按模型版本重建。查询结果保留 `id`, `doc_id`, `dept_id`, `chunk_index`, `score` 等原字段，并批量返回正文或经统一候选补全接口取回。

当前 3072 维超过普通 `vector` HNSW 索引 2000 维的限制，pgvector 的半精度 HNSW 支持最高 4000 维。本方案保留 `vector(3072)` 原始精度存储，在表达式 `(embedding::halfvec(3072))` 上构建 HNSW 并进行候选召回，随后使用原始向量对候选精确重排。该设计需要对召回、CPU、索引体积和延迟进行实测。

部门检索 SQL 示例（参数绑定为 psycopg 风格，代码中统一注册向量适配器）。

```sql
WITH candidates AS MATERIALIZED (
    SELECT v.chunk_id, v.embedding
    FROM vector_embeddings v
    WHERE v.searchable
      AND v.embedding_model_version = %(model_version)s
      AND v.dept_id = %(dept_id)s
    ORDER BY v.embedding::halfvec(3072) <=> %(query_vector)s::halfvec(3072)
    LIMIT %(candidate_k)s
)
SELECT c.id, c.doc_id, c.dept_id, c.chunk_index, c.content,
       d.title AS doc_title,
       1 - (x.embedding <=> %(query_vector)s::vector(3072)) AS score
FROM candidates x
JOIN chunks c ON c.id = x.chunk_id
JOIN documents d ON d.id = c.doc_id AND d.dept_id = c.dept_id
WHERE d.status = 'active' AND d.vector_status = 'ready'
  AND c.dept_id = %(dept_id)s
ORDER BY x.embedding <=> %(query_vector)s::vector(3072), c.id
LIMIT %(vector_top_k)s;
```

全局检索使用独立 SQL 模板，取消部门等值条件，依然按最终权威文档状态过滤。`DEPT_ID` 强制隔离的实例只允许使用自身部门的查询模板。多部门权威范围由数据库参数绑定和应用权限共同限定。

近似索引加部门、模型或状态过滤后可能得到较少候选。初始候选数可用 `max(5 × vector_top_k, 100)` 作为调参起点，配置 HNSW `ef_search`，验证当前 pgvector 版本的迭代扫描能力。根据实际召回量逐步补充候选，小部门可直接使用部门 B-tree 过滤后精确检索，高频且规模大的部门在有实测证据时增设部分 HNSW 索引或分区。

建立新版本索引时保持旧版本可读。如果不同模型版本需要同时提供检索服务，使用按模型版本拆分的向量分区或独立 HNSW 索引，确保查询进入正确分区，避免不同语义空间共用同一近邻图。任何向量经候选召回后仍需核对 `documents.status/vector_status`、部门、源 chunk、模型版本及 chunk 内容哈希；状态与向量 `searchable` 在同事务更新。索引不足或结果过滤后不够 K 时，应补搜或执行同范围精确 SQL，避免用其他部门填满结果。

参考 [pgvector HNSW 与过滤文档](https://github.com/pgvector/pgvector)。

### 5.2 Embedding 数据治理

- 保持现有生产模型、维度、输入文本和归一化方法。生产 PostgreSQL 禁止将 hash 向量写入正式模型版本。
- `embedding_models` 保存版本标识、实际提供方、模型、维度以及生成参数。向量记录保留内容哈希，采用 `(chunk_id, embedding_model_version)` 去重。
- 当前 Mongo 向量仅保存 doc、dept、chunk_index 和数组，源码允许中转站失败时自动生成 hash 向量。因此无法证明来源正确的旧向量，一律记录为待重新生成，保持 chunk ID 并从现有正文重新向量化。
- 可证明来自同一真实模型的旧向量在维数、有限数值、非零范数、内容哈希和引用全部校验后复用。未知来源向量如与线上真实向量抽检一致也不能替代全量来源证明，正式发布优先重建。
- 采用受限并发和批次进行 Embedding，监控模型限流、失败率、预算和重试次数。失败记录保留可恢复状态；索引不完整的新文档保持未发布。
- 查询侧 Embedding 服务出错时，可降级为同权限的 BM25 并在 Trace 记录降级原因；入库侧保持待重试，避免污染向量空间。

### 5.3 中文 BM25 持久化设计

现有 `SharedBM25Index` 每次调用 `list_active_chunks(dept_id)`，再用 jieba 重建 Python BM25。这是明显的 CPU、内存和数据库流量开销。

本次迁移继续使用当前 `tokenize()` 的中文分词、英文小写及标点过滤逻辑。原实现 `k1=1.5`、`b=0.75`，查询 term 重复次数参与评分，部门查询按相应语料重建 N、df 和平均长度。持久化版本显式保持这些计算约定。

```text
文档入库/重建时
  chunk → jieba → token 词频 → postings + token_count
  文档发布时 → 增加有效语料 N / 总词数 / 对应 term df
  归档时 → 从有效语料移除并更新统计

问答时
  query → jieba → 查询 term/qf
  倒排索引命中候选 → 部门和 active 过滤 → BM25 SQL 评分 → top K
```

核心表及查询方向如下。

| 表 | 字段与索引 |
|---|---|
| `bm25_documents` | chunk_id PK/FK，dept_id，token_count，searchable，tokenizer_version；`(dept_id, searchable)` |
| `bm25_postings` | chunk_id、term、tf，PK `(chunk_id, term)`，索引 `(term, chunk_id)` |
| `bm25_corpus_stats` | scope_key（全局或部门）、tokenizer_version、document_count、total_token_count，组合 PK |
| `bm25_term_stats` | scope_key、tokenizer_version、term、document_frequency，组合 PK |

公式使用当前实现的 BM25。

```text
avgdl = total_token_count / N
IDF(t) = ln(1 + (N - df(t) + 0.5) / (df(t) + 0.5))
score(d, q) = Σ IDF(t) × tf(t,d) × (k1 + 1)
                         / (tf(t,d) + k1 × (1 - b + b × dl(d)/avgdl)) × qf(t)
```

查询时以参数数组展开 query terms 及 qf，JOIN postings、有效的 bm25_documents 和本次 scope 统计，按 chunk 聚合评分，最后按得分和 chunk ID 稳定排序取前 K。只统计分词后非空的有效 chunk，避免 N/avgdl 除以零。部门未知或查询无有效词时直接返回空集合。

写入时对同一文档的 postings 增删按批聚合，以同事务更新全局及部门统计；仅从非可检索状态到可检索状态时增加 N/df，反向状态变更时减去原贡献。重试相同状态不能重复计数。词频统计更新中采用固定 scope/term 顺序降低并发死锁；上线前对全局统计写热点压测。初始导入可令所有 postings 不可检索，批量构建后统一计算统计。

分词器版本随 jieba、用户词典和清洗逻辑共同记录。重建时使用新版本索引，在同一索引代次内保持文档分词与查询分词一致。提供统计全量核对和修复工具，支持旧索引继续服务。

若只需提前交付 PG 持久化层，可暂时保留 Mongo 基线一致的读取式 BM25 作为对照实现；完成 PostgreSQL BM25 后再切换默认值。PostgreSQL 原生全文检索的 `ts_rank` 类评分可单独作为实验，采用它时需要重新验证与中文 BM25 的排名差异。

### 5.4 混合召回、批量回填和动态 top-k

目标处理顺序如下。

```text
部门权限与查询改写
      ├─ BM25 候选（有作用域限制）
      └─ pgvector 候选（同一作用域及模型版本）
              ↓
       RRF 融合与去重
              ↓
       批量获取 active 正文并验证状态、部门、版本
              ↓
       Reranker 基于完整正文评分
              ↓
       输出实际请求 top-k、引用与 Trace
```

源码的 `HybridRetriever` 使用构造时固定 `top_k`，而 Skill 会修改请求级 top_k。迁移时向 Hybrid 透传实际 `top_k`（并设置合理上限），将 BM25/向量召回量和 rerank 候选量至少扩展到所需输出数量。跨部门及多 query 进行有界并发，同一 query 的 Embedding 只计算一次，多个排名列表进行统一去重、融合及排序。

当前纯向量命中项可能缺少正文。所有 Rerank 候选先按 ID 批量回查正文，过滤掉任何无正文、无效、归档或范围不符合的候选，然后调用重排服务。该修复可以先在 Mongo 版落地并作为公平迁移基线。重排调用失败时使用现有启发式路径，并记录实际是否降级。

跨部门 Hook 可能扩大路由范围。全局入口先得到业务允许的部门集合，Hook 执行后进行权限再校验，部门 Pod 固定只访问自身 `DEPT_ID`。数据访问结果最后校验归属，使过滤在 Top-k 截断之前生效，并避免无范围参数被误解释为全校权限。

## 6. 文档生命周期和异步作业

### 6.1 入库、更新、归档

演进后的文档入库步骤如下。

1. 校验文件类型、大小、部门和哈希，查找可重试作业及同内容历史。
2. 获取同部门文档标题版本链的并发保护，登记 `indexing/pending` 记录及前驱。业务锁覆盖短数据库操作。
3. 在事务外解析、清洗、切片、提取元数据、分词及生成真实 Embedding，记录每批结果及失败信息。
4. 写入全部 chunk、向量和词法 postings，默认 `searchable=false`。分批写入可重试，使用稳定 chunk ID 和唯一键去重。
5. 验证 chunk 数、向量数量、维度、内容哈希、词法统计和版本关系。可独立准备、回测或审核候选。
6. 在发布事务内锁定标题版本链并确认前驱，处理并发版本冲突。先将旧版本归档并取消可检索状态，再使新文档 active/ready、向量和词法索引可检索，并按来源关系使旧组织记忆失效。
7. 提交成功后生成冲突检测结果和部门问答审核单，错误可单独重试并记录状态。现有审核业务属于问答质量审核，若未来将其升级为文档发布前置审批，应单独配置业务规则和验证流程。

归档、删除和重建均使用同一事务化状态切换接口。可保留旧向量/词法数据供必要恢复，查询仅通过有效记录。Reindex 可先准备新索引代次，再事务切换，避免当前实现先删旧向量后请求 Embedding 造成临时不可检索。

### 6.2 Redis Stream 与 PostgreSQL 作业状态

继续由 Redis Stream 唤醒 Worker，PostgreSQL 作业状态为权威记录。当前队列的 Mongo 写入成功后 Redis XADD 若失败可能出现孤立作业，Worker 崩溃后 pending 消息也缺少恢复机制。本次在持久化适配时加固这些接口。

| 场景 | 设计 |
|---|---|
| 提交作业 | `async_jobs` 与 `async_job_outbox` 同事务，提交后发布消息 |
| 重复发布/投递 | `job_id` 唯一，Worker 通过状态条件原子领取，完成的作业仅 ACK |
| Worker 崩溃 | 使用 lease 时间、心跳和 Redis pending reclaim；仅超过租约的运行作业可再次领取 |
| 执行失败 | 分类记录可重试和终态错误，指数退避并限制重试次数；终态写入结果并 ACK |
| 上传文件生命周期 | 保留共享上传文件直到入库完成或达到明确终态，重试期间路径需可访问 |
| Loop 并发 | 同一全局 Loop 或指定范围通过数据库租约互斥；反馈领取与消费有批次状态，防止重复派生策略 |
| 进度查询 | API 继续按作业 ID 返回 queued/running/completed/failed 及结构化报告 |

对 outbox 发布采用可重复消费方式。发布后、标记 outbox 完成前发生故障时允许重新发布，消费者幂等保证业务结果一致。无法确定完成结果的作业应进入对账或恢复流程，避免直接删除原上传文件。

## 7. 历史数据迁移方案

### 7.1 选择适合本项目的迁移方式

当前交付包附带少量示例文档，未确认是否存在真实运行中的数据库。优先采用可控的短暂停写、全量快照、验证、切换方式。这样能够保证 Mongo 与 PG 之间的时点一致，避免引入长期双写和复杂冲突合并。

如果环境为全新本地演示，可直接在 PG 新库执行 Schema 初始化、种子数据和真实文档导入，另用构造的历史 Mongo 数据完成迁移演练。如果已经存在用户、会话、反馈、策略和审核记录，则走完整数据迁移流程。

### 7.2 迁移脚本设计

`migrate_mongo_to_pg.py` 使用现有 Mongo 驱动只读遍历 + PostgreSQL 暂存区。迁移参数和命令为建议接口，需在实施时实现并测试。

```bash
# 阶段一：检查 schema、数据格式、主键、引用与向量来源
python -m scripts.migrate_mongo_to_pg --dry-run --report migration-precheck.json

# 阶段二：执行首次导入或按 run-id 继续未完成批次
python -m scripts.migrate_mongo_to_pg --run-id rehearsal-001 --batch-size 1000

# 阶段三：重建向量、词法索引及验证数据
python -m scripts.rebuild_pg_indexes --model-version relay-text-embedding-3-large-3072-v1
python -m scripts.verify_pg_migration --run-id rehearsal-001 --report migration-verification.json
```

迁移组件的必备能力如下。

- `--dry-run` 只扫描和校验源库，输出集合数量、键名、字段类型、缺失值、重复业务键、外键缺失、向量来源及任务状态问题；报告中对敏感正文和凭据脱敏。
- 每个集合按 `_id` 明确排序并游标分批读取，保存最后完成主键、批次编号、行数和校验摘要。批次默认 1000 条；大 Trace 或向量数据按字节控制更小批次。
- JSONB 对 Mongo 对象进行确定性序列化，时间转 UTC，数值检查有限性。所有未知扩展键保留，缺失字段行为由映射规范处理。
- 暂存表及 `INSERT ... ON CONFLICT` 支持相同 run-id 幂等重放。checkpoint 与目标批次写入同事务提交。不同 run-id 需明确导入范围和快照，防止意外覆盖目标新增数据。
- 记录重复文档、孤立 references、无法解析日期、过期与无权限记忆等异常及解决结果。源库存在的真实异常须确认修复规则，不能为迁移成功率静默删除。
- 不重新生成用户名、密码哈希、会话 ID、chunk ID、Skill ID 或策略快照 ID。对 `memory_sequences` 的计数核对最大事件 seq，取现存计数与已导入最大值中的较大值。
- `searchable` 初始为 false。导入后按照权威文档状态重建索引、检查来源关系，再事务发布有效集合。

### 7.3 导入依赖顺序

| 批次 | 数据 |
|---|---|
| A | departments、users、glossary、global_memory、dept_memory、user_profiles、faq_cache |
| B | documents（前驱版本关系暂存并在批次完成后补齐）、chunks、doc_relations |
| C | embedding_models、已证实来源的 vector_embeddings、重新生成的向量、BM25 索引与统计 |
| D | skills、hooks、rules、strategy_versions、experiments、strategy_proposals（处理循环引用后验证 FK） |
| E | traces、feedback、review_orders、test_questions、strategy_executions |
| F | conversation_events、conversation_summaries、memory_sequences、user_memory_items、org_memory_items、org_memory_sources、memory_candidates、memory_usage、memory_audit、memory_topics |
| G | async_jobs、独立 outbox 对账、所有状态及引用最终校验 |

若来源数据存在循环依赖（例如 skill/experiment），先写基本实体再补充关联，使用可延迟外键或暂存映射。首轮导入中禁用应用的种子初始化、Loop 消费及自动生命周期任务，避免迁移期间生成新的策略或改写状态。

过期记录按冻结时点核对原始数量与业务应召回数量。实际已过期的记录可按既有保留规则清理，迁移账本记录归因及对应行数；历史引用或审计留存按其既有语义单独处理。

### 7.4 迁移前后对账

| 对账项 | 验证规则 |
|---|---|
| 集合数量及 ID | 32 个源集合逐一核对源 ID 集合、目标 ID 集合和已批准的排除清单 |
| 数据内容 | 按 `_id` 生成规范化摘要，比较核心字段与扩展字段；时间格式差异先归一 UTC |
| 文档与 Chunk | 检查 chunk_count、chunk_index、content_hash、dept_id、embedding_id 以及正文 |
| 文档版本 | 验证每个可发布标题的 active 版本、supersedes 前驱、版本链无非法环路 |
| 引用 | active 来源、doc/chunk 归属、文档版本和部门范围一致；历史引用保留原值 |
| 记忆 | 角色、授权、来源、状态、TTL、删除记录和每用户 ID 一致 |
| 策略及实验 | 版本快照、激活状态、实验分桶、执行计数、反馈消费状态一致 |
| 用户鉴权 | 账号和密码哈希一致，使用已知演示/测试账号完成登录及旧 Token 验证 |
| 作业 | pending/running/终态作业及上传文件可重建，目标与 Redis Stream 对账 |
| 向量及 BM25 | active/ready 文档拥有完整可召回索引，模型维数一致，无孤立向量；N、df、词长统计可重算一致 |

报告包含运行 ID、源库快照时间、工具及 Schema 版本、批次耗时、记录数、异常类型和可复核摘要。涉及用户数据的报告仅展示匿名标识或摘要，实际正文留在受控存储内。

## 8. 部署、配置和切换

### 8.1 代码和部署改动清单

| 位置 | 具体修改 |
|---|---|
| `backend/requirements.txt`、`pyproject.toml` | 增加 psycopg 异步支持、连接池、pgvector Python、Alembic 依赖并验证版本兼容 |
| `backend/app/config.py` | 新增 PostgreSQL、连接池、检索、模型版本配置及组合校验 |
| `backend/app/deps.py`、`main.py` | 统一持久化对象 connect/close/ready；共享检索依赖；取消 PG 启动全量重建 |
| `backend/app/api/routes/health.py` | 检查 DB ping、Schema、扩展、Redis 及必要索引就绪状态 |
| `backend/app/storage/redis_store.py` | 按持久化模式装配 Redis，与 Mongo/PG 选择解耦 |
| `backend/scripts/wait_for_deps.py`、`Dockerfile` | 等待 PostgreSQL/Redis 就绪；将 migrations 纳入镜像，CLI 独立执行 Schema |
| `backend/scripts/seed_data.py`、`seed_demo_data.py`、`ingest_department_files.py`、`evaluate_rag.py`、`async_worker.py`、`loop_worker.py`、`migrate_memory.py` | 使用统一连接生命周期；种子幂等；评测重建仅针对隔离评测库 |
| `backend/app/api/routes/admin.py`、`web/src/` | 根据实际运行模式显示存储名称与索引状态，检查前端硬编码 MongoDB 文案及浏览器冒烟 |
| `docker-compose.yml`、`.env.example`、`Makefile` | 引入 PG 服务、pgvector 镜像、数据卷、Secret 参数、健康检查、迁移/对账命令 |
| `deploy/k8s/` | PG StatefulSet/Service 或托管 PG 配置，PV、备份、Secret、Schema Job，修改所有后端/部门/Loop 实例 |
| `deploy/helm/wenshu/` | `values.yaml`、`templates/_helpers.tpl`、Secret、PG 服务/Schema Job 及运行模式参数 |
| `README.md`、`backend/README.md`、`docs/architecture.md`、`docs/deployment.md`、各存储/检索/记忆 README | 同步最终实施状态、配置矩阵、数据模型、故障及性能边界 |

### 8.2 Docker Compose 设计示例

```yaml
services:
  postgres:
    image: pgvector/pgvector:pg18
    restart: unless-stopped
    environment:
      POSTGRES_DB: ${POSTGRES_DB:-wenshu}
      POSTGRES_USER: ${POSTGRES_USER:-wenshu}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:?set POSTGRES_PASSWORD}
    volumes:
      - postgres_data:/var/lib/postgresql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $$POSTGRES_USER -d $$POSTGRES_DB"]
      interval: 10s
      timeout: 5s
      retries: 10
  migrate-schema:
    build: ./backend
    command: ["alembic", "upgrade", "head"]
    env_file: .env
    depends_on:
      postgres:
        condition: service_healthy

volumes:
  postgres_data:
```

这是新增服务的示意片段，正式实施需验证并固定具体镜像版本、digest 和 PostgreSQL 18 的 PGDATA/卷路径；所有后端、Worker 仍需配置 PostgreSQL 服务地址和 `UPLOAD_STORAGE_DIR` 等既有环境参数。PG Schema 只允许一次性 Job 执行，API 等待其成功，再进入读写生命周期。生产使用独立迁移角色和业务最小权限角色。

### 8.3 试运行和数据切换步骤

| 顺序 | 动作 | 完成要求 |
|---|---|---|
| 1 | 对 Mongo 与 Redis 做可恢复备份，记录现有服务版本、配置和卷 | 恢复演练通过，保存迁移前基线结果 |
| 2 | 在隔离 PG 环境建库和迁移 Schema | 迁移版本一致，健康检查通过 |
| 3 | 使用真实样例及历史样本进行全量演练 | 全部集合可对账；向量及 BM25 索引完整 |
| 4 | 正式窗口暂停 API 写入、文档 Worker、Loop 和种子脚本 | 活跃作业已结束或已记录可恢复状态，快照冻结点明确 |
| 5 | 从最终冻结快照导入、验证数据、构建索引 | 无未处置异常，所有验收指标通过 |
| 6 | 切换 backend、worker、dept-agent 等所有实例的存储/检索配置 | 全部共享目标 PG，确保只存在一个业务写入源 |
| 7 | 重建或核对 Redis 作业通知，处理历史 pending；启用 PG 变更日志 | 不重复处理已完成工作，未完成作业可恢复 |
| 8 | 先读验证再开放写流量，试运行监控 | 鉴权、引用、审核、记忆和反馈正常，性能符合验收阈值 |
| 9 | 确认试运行后备份 PG，把源库转只读留存 | 确认恢复及回迁手段，记录切换结果 |

试运行建议设置明确观察窗口，例如 48 小时；观察时长依据实际流量与风险决定。Redis 会话键及稳定会话 ID 保持兼容，测试环境使用独立前缀和 Stream，避免与正式队列互相消费。若选择新 Stream，旧的 queued/running 作业从已核对的 PG 状态重新建立通知，完成记录不重发执行业务。

## 9. 性能基线、对照测试与验收

### 9.1 验证阶段与公平比较

现有 `backend/tests/README.md` 中的离线测试基线及 `backend/evaluation/real_document_qa.json` 是起点。当前真实评测集仅 10 道问题，`evaluate_rag.py` 的 Recall@5 实际按命中任意相关文件计算，属于 Hit@K 口径；引用校验主要判断 snippet 是否出现在有效文档中。因此需扩充独立评测集，区分真正 chunk 级召回率、Hit@K 和结论引用支撑正确率。

建议生成四组结果，定位单独改动的影响。

| 阶段 | 对照内容 |
|---|---|
| B0 | 原 Mongo 代码、全量 BM25 与向量遍历的真实基线 |
| B1 | Mongo 版修复 Rerank 正文补全、动态 top-k 和权限边界后的公平基线 |
| P1 | PostgreSQL + 精确向量检索 + 基线一致 BM25，验证存储替换正确性 |
| P2 | PostgreSQL + HNSW 候选精排 + 持久化 BM25，验证检索优化 |

测试分成数据库/检索微基准、使用固定模型结果的问答回放，以及真实模型的端到端链路三层。前两层固定查询、向量、分词器和重排结果以隔离模型波动；第三层固定配置并记录模型 API 限流、TTFT、总耗时、输入输出 token 和费用。正常问答、查询无结果、降级和失败单独统计。现有 SSE 在完整回答后切片，TTFT 以 API 实际首个有效数据为准。

### 9.2 数据规模及负载矩阵

| 测试变量 | 建议覆盖 |
|---|---|
| 真实语料 | 仓库 `department_files` 的真实文件、跨部门制度问题、含否定或时效的查询 |
| 扩充评测集 | 先完成至少 100 条人工标注查询，包含无答案、跨部门、多轮、旧版本及错误引用等类别 |
| 性能语料 | 1 千、1 万、10 万 chunks；资源允许时扩到 100 万。使用明确标记的合成/复制语料测性能，质量指标使用真实人工标注数据 |
| 向量及检索 | 固定真实 Embedding 模型/向量、BM25 和 RRF 参数、rerank 候选数，测试精确/近似召回 |
| 并发 | 1、5、10、20、50 用户，部门集中流量及跨部门混合流量 |
| Pod 数量 | 1、5、20 个部门 Agent 副本，保持相同模型侧配额，分别观测 DB 与模型瓶颈 |
| 缓存状态 | 冷启动、热缓存、长时间稳定运行；每组至少多轮报告中位数和波动范围 |
| 混合负载 | 查询流量中同时入库、归档、审核、写入反馈、触发 Loop |
| 故障注入 | PostgreSQL/Redis 重启、模型超时、Worker 中断、索引重建、迁移批次崩溃 |

### 9.3 建议验收指标

如下为候选工程验收门槛，实施时根据 B1 的有效基线记录及业务预期调整，所有实测报告都应同时列出绝对值、变化量和测试条件。

| 指标 | 拟定门槛 / 判定依据 |
|---|---|
| 数据丢失 | 0 条未经说明的数据差异；迁移异常有完整处置记录 |
| 部门越权、错误版本或 stale 组织记忆进入证据集 | 0 次 |
| BM25 排名一致性 | 同分结果容忍排序细节，分词、词频、df、BM25 分数与公平基线一致到约定浮点容差 |
| 精确向量对照 | P1 的 top-k 与合法范围下旧精确向量排序一致，允许等距并列差异 |
| HNSW 候选召回 | 相对同 PG 全精确 top-K 的 Recall@K ≥ 0.98，覆盖大小部门，逐范围核对 |
| 真实 RAG 质量 | Hit@5、Recall@5、MRR、引用支撑正确率及答案关键点覆盖率较 B1 不下降超过 1 个百分点，任何权限和高风险制度问题错误需单独处置 |
| 小数据检索 P95 | P2 同条件下较 B1 增幅 ≤ 10%，通过多轮结果确认，避免极小样本相对波动误判 |
| ≥ 10 万 chunks 的检索 P95 | 目标较 B1 下降至少 50%，优先测试，结果未达到时根据执行计划继续调优 |
| P99 延迟 | 不出现显著尾延迟回退，建议控制在 B1 同场景 P99 的 110% 以内；真实模型超时另报 |
| 稳定吞吐 | 同资源、同并发和错误率下的有效 QPS 不低于 B1，目标随索引优化提高 |
| 异步入库 | 已完成文档吞吐及 P95 耗时不劣于 B1，版本切换期间旧索引和新索引状态符合预期 |
| 错误率 | 正常负载 ≤ 1% 且不高于业务验收基线；所有吞吐统计排除业务故障响应，并报告拒绝及降级量 |
| 并发数据一致性 | 并发事件追加、审核、原子计数、文档去重、策略部署用例全部通过 |

单个 P95 百分比在基线样本量不足或延迟接近测量噪声时需要增加样本和绝对耗时阈值。向量索引速度收益与模型响应时间分别统计，不用局部检索加速推算整套问答链路的虚构加速倍数。

### 9.4 PostgreSQL 调优方法

| 典型风险 | 观测与处理 |
|---|---|
| 查询绕过索引 | 使用 `EXPLAIN (ANALYZE, BUFFERS)` 检查扫描、过滤行数、排序与实际耗时；重视是否适合小部门精确过滤 |
| 向量召回下降 | 比较 HNSW 与精确查询结果，调整候选数及 ef_search；针对过滤较严格的部门补搜、精确回退 |
| 连接池耗尽 | 记录等待连接时长、活跃连接、超时，结合副本总数调整池上限和服务器容量 |
| JSONB 热点查询慢 | 对固定查询键添加 B-tree 或有证据支持的 GIN/表达式索引，批量读取常用字段 |
| N+1 往返 | 检索批量回填、来源关系 JOIN、按范围查询有效记忆、Batch/COPY 导入 |
| BM25 热点统计锁 | 监控 lock wait、死锁及更新事务大小，按 scope/term 固定更新顺序；必要时引入离线索引代次发布 |
| 索引构建内存与 I/O | 将向量索引构建和批量数据迁移安排在隔离阶段，根据服务器资源配置 maintenance_work_mem 并监控索引进度 |
| 膨胀和 TTL 删除 | 监控死元组、autovacuum、WAL 增长与磁盘，避免单次超大删除，定期 ANALYZE |
| Redis/模型外部瓶颈 | 观测队列延迟、模型并发、embedding/rerank 外部耗时与降级比例 |

使用 `pg_stat_statements`（部署允许时）、连接池指标、`pg_stat_activity`、Prometheus 以及已有 k6 压测脚本。数据库内部 SQL 计划建议从 [PostgreSQL EXPLAIN 文档](https://www.postgresql.org/docs/current/using-explain.html) 进行核对。

## 10. 回归测试清单

现有离线测试继续运行，同时加入 PostgreSQL 真库测试，不依赖仅有 mock 的数据库验证。

| 测试项 | 必须覆盖的异常及边界 |
|---|---|
| DataStore 契约 | 同 ID 覆盖、删除缺失记录、缺失键/空值、limit、排序、未知扩展字段与嵌套原子计数 |
| SQL 安全 | 查询参数包含单引号、恶意字符串、非白名单字段，确认参数化执行及权限边界 |
| 并发写入 | 多连接同时 increment、append event、记忆 revision、同 hash 文档上传、同标题版本替换 |
| 文档入库 | 真实 PDF/DOCX/Markdown 等，模型失败、批量失败、Reranker 降级、归档及重新索引 |
| RAG 检索 | 纯向量命中包含正文、中文同分关键词、动态 top-k、多部门及全局、无匹配时拒答 |
| HNSW | 3072 维、过滤后不足 K、半精度候选精排、模型版本切换及小部门精确查询 |
| 部门权限 | 学生、部门管理员、超级管理员、部门 Pod 内部接口、Hook 扩展、归档引用防护 |
| 记忆 | Redis TTL、PG 有效时间、来源作废、个人删除、会话恢复、用户隔离和索引保留策略 |
| 审核与 Loop | 审核幂等累积、回测/版本/实验保存、策略原子发布及恢复旧版本、失败校验不计成功 |
| 异步队列 | DB 已提交但 Redis 推送失败、重复通知、Worker 崩溃、重试 lease、文件保留及终态 ACK |
| 迁移 | 假数据覆盖全部集合、历史字段缺失、重复/孤立数据、批次中断重跑、对账和回迁 |
| 部署 | Docker Compose、Schema Job、滚动重启、所有部门共享索引、PG/Redis 故障探针 |
| 浏览器 | `web/scripts/browser-smoke.mjs`、`loop-page-smoke.mjs` 覆盖登录、问答、上传、审核与异步 Loop |

迁移前发现的独立业务漏洞建议作为阶段 A 的小范围修复记录，包括最终 Verifier 重写未校验即计成功、Hook 扩展绕过固定部门范围、失败回测候选被 Deploy 激活，以及评测引用支撑口径问题。正式数据库性能对照以修复后稳定行为为准，修复前后的功能收益与数据库/索引收益分别记录。

## 11. 回滚与灾难恢复

### 11.1 主动回滚条件

出现未解释的数据差异、跨部门越权、错误版本引用、持续性严重性能回归、不可恢复作业积压、事务异常或主要问答/审核业务不可用时，应先阻止产生进一步错误数据，记录诊断证据，再按当前切换阶段选择回滚。

### 11.2 尚未开放 PG 写入

1. 暂停新实例接受流量，确认 PG 尚未收到正式业务写入。
2. 恢复冻结的 Mongo 源库及 Mongo 存储/检索配置，统一重启 backend、department-agent 和 Worker。
3. 按源库的 async_jobs 状态对账 Redis，并恢复必要作业。
4. 验证登录、源文档、会话、反馈、审核、Loop 后开放流量。

此阶段依靠同一冻结快照回到原状态即可，隔离的 PG 测试数据保留用于诊断。

### 11.3 已开放 PG 写入

开放写入后直接切换回 Mongo 会遗失新会话、反馈、记忆、文档和策略。因此试运行期间必须从第一笔正式 PG 写入开始记录 `migration_changes`，其增量记录和业务事务同时提交，包含操作、原业务主键、对象类型、事务标识及变更序号（对凭据和个人数据严格访问控制）。删除事件必须保留 tombstone。使用数据库触发器或经过完整覆盖验证的事务化写入日志，防止脚本、级联与批量操作漏记。PG 的派生表变化及模型索引也要有反向恢复规范。

1. 暂停全部业务写入及 Worker，记录 PG 增量结束水位，并备份 PG 与 Redis。
2. 从试运行起点的 Mongo 冻结快照恢复到隔离回迁实例。
3. 从已提交的变更日志取得受影响业务主键，以停写时点的 PG 权威最终状态为准，按集合依赖顺序批量 upsert 和删除 Mongo 记录；重建 Mongo 所需向量和词法检索状态。数据库自增序号可能与事务提交顺序不同，因此用冻结时点的最终状态解决并发事务的回放顺序问题。对不确定关联做全量 ID 与摘要复核，必要时从完整 PG 快照重新导出业务数据。
4. 检查计数式字段、会话最大 seq、已删除记忆、文档版本、用户凭据、反馈、实验以及新作业状态，确保所有变更写回并执行完整对账。
5. 仅在回迁数据一致、读写冒烟测试通过、Redis 作业恢复准备完成后，统一切回 Mongo。

如果试运行增量回放尚未开发并通过真实回迁演练，则数据库切换验收停留在只读验证阶段。正式开放写入后的紧急恢复优先在 PG 上修复或恢复，直至具备完整数据回迁能力。迁移日志、快照和备份遵循明确的留存期限，试运行结束后及时清理冗余敏感副本。

### 11.4 备份和恢复演练

建立 PostgreSQL 可恢复备份策略（逻辑备份及按部署需要的 WAL/时间点恢复）、Redis Stream/已提交作业对账以及上传文件备份。建议将首次切换设计为零数据遗漏的计划停机窗口，明确实际可接受的 RPO/RTO，并通过恢复演练测量。记录备份时间、恢复耗时、最后提交数据水位及校验结果。

## 12. 实施路线图与交付物

| 阶段 | 主要任务 | 交付物及进入下一阶段的条件 | 估计投入 |
|---|---|---|---|
| A · 基线治理 | 复现 Mongo 环境、采集性能、修复关键检索和权限逻辑、补回归用例 | B0/B1 基线报告和稳定回归用例 | 2～4 人日 |
| B · PG 基础设施 | Schema、32 项映射、连接池、PostgresStore、配置/生命周期、真实 PG 测试 | DataStore 契约及基本入库问答功能通过 | 4～7 人日 |
| C · pgvector 与 BM25 | 实现向量、半精度索引、批量回填、中文倒排索引、模型来源治理 | P1/P2 检索质量、索引一致性和局部性能报告 | 4～7 人日 |
| D · 业务适配 | 文档版本事务、记忆保留、审核、Loop 策略发布、异步 outbox 和 Worker 恢复 | 关键并发、版本治理、故障注入测试通过 | 4～7 人日 |
| E · 历史迁移 | 迁移/对账/回迁工具，样本迁移和真实环境演练 | 完整数据校验、回迁和重试报告 | 3～5 人日 |
| F · 部署与验收 | Docker/K8s/Helm、监控、压测、UI 冒烟、切换窗口与文档同步 | 实测性能及质量报告、最终部署方案、回滚演练 | 3～5 人日 |

完整方案估计 20～35 人日，包含可靠性治理、真实性能测试、历史数据兼容和生产切换演练。此范围为初步开发计划估计，真实耗时受数据规模、模型 API 成本、基础设施、测试覆盖和历史异常影响。若项目目前只用于简历和本地开发，可优先完成 A～C 的可运行版本，再逐步完成 D～F 的生产可靠性要求；任何阶段均以实际实现范围和测试结果说明成熟度。

### 12.1 最终验收清单

- [ ] Mongo、Memory、PostgreSQL 三套存储的兼容性得到验证，默认运行模式明确。
- [ ] 全部业务集合和派生索引完成核对，ID、版本、引用、权限、时效和用户历史可追溯。
- [ ] 真实 BM25、pgvector HNSW 及精确重排链路经过质量和并发测试。
- [ ] 同一文档发布、索引切换、记忆失效在事务中一致完成。
- [ ] Redis 会话、异步作业、持久状态与 Worker 恢复机制通过故障注入。
- [ ] 前端三角色、部门 Agent、审核中心和 Loop 可通过正常运行入口完成代表性操作。
- [ ] 迁移前后检索性能、问答端到端延迟、真实质量、写入与资源占用均有可复查报告。
- [ ] 数据迁移脚本支持断点恢复、幂等和对账，PG 开放写入前完成回滚及回迁演练。
- [ ] Docker Compose、K8s 与 Helm 采用一致配置和迁移版本，生产密钥不在源码中。
- [ ] 文档、架构图、README 和部署指令与实际代码及实测结果同步。

## 13. 参考文档

- [文枢当前架构](architecture.md)、[Loop Engineering](loop-engineering.md)、[部署说明](deployment.md)、[现有存储层](../backend/app/storage/README.md)、[现有检索层](../backend/app/retrieval/README.md)。
- [PostgreSQL 数据类型与 JSONB](https://www.postgresql.org/docs/current/datatype-json.html)、[约束](https://www.postgresql.org/docs/current/ddl-constraints.html)、[INSERT 与 ON CONFLICT](https://www.postgresql.org/docs/current/sql-insert.html)、[部分索引](https://www.postgresql.org/docs/current/indexes-partial.html)、[执行计划](https://www.postgresql.org/docs/current/using-explain.html)。
- [pgvector 官方文档（向量距离、HNSW、半精度、过滤与混合检索）](https://github.com/pgvector/pgvector)。
