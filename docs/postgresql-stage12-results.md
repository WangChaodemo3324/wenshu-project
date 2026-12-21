# PostgreSQL 迁移阶段 1-2 实施与验证记录

本文记录前两阶段已经落地的代码及测试结果。总迁移设计详见 [MongoDB 迁移 PostgreSQL + pgvector 技术方案](postgresql-migration.md)。

## 1. 阶段一 · 基线与关键漏洞修复

| 项目 | 已实施内容 |
|---|---|
| RAG 候选召回 | 将权威正文及文档状态批量回填至 Rerank 之前，支持实际请求的 top-k，合并重复候选时保留最佳分数 |
| 部门范围 | 部门 Agent 在 Hook 后再次固定自身部门，显式部门过滤继续生效；组织记忆验证同一官方 chunk 的文档、部门和版本 |
| Verifier | 无证据不计成功，最终一次答案也需校验；严格检查引用编号、片段与原文对应关系及校验结果格式 |
| 校验失败 | 不向用户返回未通过的制度结论，保留内部 Trace 的失败信息；跨部门合并保留实际校验状态并调整引用编号 |
| Loop | 自动发布同时检查真实回放结果和阈值，失败的校验评分不参与成功分；兼容 pi 接口生成待发布候选 |
| 评测 | 文件级 Recall@K 与 Hit@K 分开，引用完整性仅检查实际使用的正文编号，增加相关文件引用率 |

### 1.1 原始版本与修复版本的基线

测试环境为 Windows、Python 3.12.14、hash 128 维 Embedding、启发式 Rerank、关闭外部 LLM/pi。使用仓库现有 7 个部门文档和 10 道标注问答，以及专用合成语料。测试数据库和样本均与用户实际业务数据隔离。

本机 Docker 引擎启动后多次停止，系统盘剩余空间不足，原生 MongoDB 安装包下载也超时。因此 B0/B1 采用 MemoryStore 承载原有共享精确向量实现和 SharedBM25Index，无法代表真实 MongoDB 的网络、BSON 和数据库性能。第三阶段前仍应使用同一脚本补录真实 MongoDB B1 基线。

### 1.2 真实文件离线评测

| 指标 | B0 原始实现 | B1 修复后 | P1 PostgreSQL 兼容实现 |
|---|---:|---:|---:|
| 评测问题数 | 10 | 10 | 10 |
| 文件 Hit@5 | 100% | 100% | 100% |
| 文件 Recall@5 | 原脚本只报 Hit@5 | 100% | 100% |
| MRR | 1.000 | 1.000 | 1.000 |
| 引用完整性 | 100%（原口径为所有候选） | 100%（实际正文引用编号） | 100%（实际正文引用编号） |
| 相关文件引用率 | 未统计 | 73.33% | 73.33% |
| 标准答案关键点覆盖率 | 63.33% | 63.33% | 63.33% |

本测试采用原文拼接的离线回答路径，10 条样本的文件检索结果未出现下降。关键点覆盖率较低意味着真实模型回答与 chunk 级标注仍需要另外评估。引用完整性与相关文件引用率只能衡量来源结构和文件相关性，无法证明答案的所有结论都得到证据支持。

### 1.3 检索微基准

使用 1,000 个合成 chunks、两个部门、30 次串行查询、top-k=5，预热后统计。每次查询只检索一个指定部门。P1 使用独立的真实 PostgreSQL 17.11 本地测试库。

| 指标 | B0 旧算法，MemoryStore | B1 修复算法，MemoryStore | P1 PostgreSQL，兼容精确检索 |
|---|---:|---:|---:|
| 入库耗时 | 0.166 s | 0.139 s | 0.992 s |
| 平均检索耗时 | 69.650 ms | 60.351 ms | 77.700 ms |
| P50 | 64.947 ms | 60.830 ms | 77.355 ms |
| P95 | 76.663 ms | 64.954 ms | 88.317 ms |
| P99 | 163.047 ms | 65.722 ms | 98.026 ms |
| 越部门命中 | 0 | 0 | 0 |
| 总返回条数 | 150 | 150 | 150 |

P1 在另一轮与集成测试同时运行时测得 P95 为 165.907 ms，本表采用独立运行的结果。这也说明少量串行样本容易受到机器争用影响。P1 暂时仍需读取候选向量及 Python 精确计算，并在查询时构建 BM25，增加了真实数据库读写成本。因此本数据只用于后续 pgvector 和倒排索引优化的对照，无法据此认定 PostgreSQL 相比真实 MongoDB 已经提速或退化。

复现基准时，使用空白且独立的数据库及一致的环境参数，避免对已有业务语料写入测试数据。

```powershell
cd backend
$env:STORAGE_MODE='mongo'  # 分别使用 mongo 或 postgres，配置对应的专用数据库
$env:VECTOR_BACKEND='mongo' # PostgreSQL 阶段 2 使用 postgres
$env:EMBEDDING_PROVIDER='hash'
$env:EMBEDDING_DIM='128'
$env:PI_AGENT_ENABLED='false'
$env:RERANKER_ENABLED='false'
$env:DEEPSEEK_API_KEY=''
$env:RELAY_API_KEY=''
python -m scripts.benchmark_retrieval --chunks 1000 --rounds 3 --output bench.json
python -m scripts.evaluate_rag --ingest-base ../department_files --output rag.json
```

微基准与真实文档评测应使用各自的独立数据库，避免数据交叉影响。正式性能验收按迁移方案的 1 千/1 万/10 万规模、不同并发量及 P95/P99 执行。

## 2. 阶段二 · PostgreSQL 基础存储

| 交付物 | 实现情况 |
|---|---|
| PostgreSQL 连接池 | `app/storage/postgres.py`，异步连接池及 Schema revision/就绪检查 |
| 数据模型 | `app/storage/postgres_mapping.py` 覆盖全部 32 个集合，类型化字段与 JSONB 扩展、日期/缺失字段兼容 |
| DataStore | `app/storage/postgres_store.py` 支持 CRUD、等值查询、批量回填、active chunks JOIN、Trace 限量读取、并发计数、数据库事务 |
| 初始建表 | `alembic.ini` 和 `migrations/versions/0001_postgres_storage.py`，主要查询索引、文档/切片引用及会话 seq 唯一约束 |
| 依赖和运行入口 | PostgreSQL 配置、连接生命周期、Redis 装配、各 CLI/Worker、FastAPI 健康探针、Windows 本地入口 |
| 开发环境 | `docker-compose.postgres-dev.yml`，独立 PostgreSQL 及 Redis 端口和数据卷 |
| UI | 管理端记忆平面根据实际存储模式显示 PostgreSQL、MongoDB 或 Memory |

初始 Schema 包含 32 张业务表、`embedding_models` 与 `alembic_version`。阶段 2 保留与原实现匹配的共享兼容检索，真实向量数组仍以 JSONB 扩展字段保存。阶段 3 将增加 pgvector 扩展/向量类型及 HNSW、持久化 BM25；阶段 4 将加强 active 版本唯一约束、事务发布、组织记忆来源表和异步作业恢复；阶段 5 引入迁移对账及变更回迁工具。这些约束的增加需与对应业务写入流程一起完成。

### 2.1 本次验证结果及范围

- 原版已有测试 59 项全部通过。
- 实施后，包含真实 PostgreSQL 集成用例的完整测试套件 **69 项全部通过**，另有两条依赖库弃用提示。
- PostgreSQL 17.11 原生数据库完成 Alembic 初始迁移及 DataStore 测试，包括 5 连接并发首次计数、嵌套原子更新、事务回滚、参数化查询以及共享检索。
- PostgreSQL 模式通过 FastAPI 登录、部门创建、文档上传、Worker 处理与完成状态查询、学生/用户问答及会话历史恢复测试。此用例将 Redis 会话替换为内存会话以隔离数据库测试。
- 7 份真实文件与 10 道问答在 PostgreSQL 独立库中完成入库和评测，结果与 B1 一致。
- 目标 PostgreSQL 18 的 Compose 镜像尚未运行完成，真实 MongoDB、Redis Stream 全栈、K8s 以及外部 Embedding/LLM 的验证仍需补齐。系统盘的可用空间或容器运行环境恢复后重跑。

## 3. 后续阶段入口

当前可选 `STORAGE_MODE=postgres` 和 `VECTOR_BACKEND=postgres` 开展开发，生产默认配置仍为 `mongo`。通过 `python -m alembic upgrade head` 初始化目标库。下一阶段在第二阶段的兼容精确检索上增加 pgvector 与中文 BM25 持久化，并补足真实 MongoDB 对照基准，再验证 HNSW 的召回率和性能。
