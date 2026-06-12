 文件: 01-项目架构.md
  大小: 12 KB
  内容: 项目概述、目录结构、分层架构图、核心模块详解（Connection/Database/Table/Index/Query/Remote/Embeddings/Rerankers
  ）、数据流（写入/查询/索引创建三个方向）、依赖关系、Crate
    Features
  ────────────────────────────────────────
  文件: 02-使用示例.md
  大小: 13 KB
  内容: 完整的代码示例：连接数据库（本地/S3/一致性配置）、创建表（数据/空表/写入选项）、添加数据、向量搜索（基本/过滤/高
  级参数/列选择/SQL）、索引管理（Auto/IVF_PQ/IVF_HNSW/标量索引/管理操作）、全文搜索、混合搜索、删除更新、Schema
    演化、表操作（分页/克隆/优化/时间旅行）、Embedding 集成
  ────────────────────────────────────────
  文件: 03-代码解析.md
  大小: 15 KB
  内容: 核心类型系统（Connection/Database/Table/Query 层次结构）、连接建立流程（三种路径）、表创建流程（含
    CreateTableMode 处理）、数据写入流程（含 merge_insert LSM
    路径）、查询执行流程（含索引使用路径）、一致性保证机制（Lazy/Strong/Eventual + 时间旅行）、错误处理体系（Error 类型
  +
     Namespace 深度查找）、关键代码路径总结
  ────────────────────────────────────────
  文件: 04-索引设计.md
  大小: 16 KB
  内容: 索引系统概述和设计原则、完整的 Index 枚举体系（12 种）、IndexType 序列化映射表、三层架构（LanceDB → Lance →
    Manifest）、向量索引设计（IVF 概念/PQ 参数计算/IVF+HNSW 架构/量化方案对比）、标量索引设计（BTree/Bitmap/LabelList
    原理和选择指南）、全文搜索 BM25 索引、索引参数宏设计、Auto
    自动选择策略（数据类型→索引映射表）、索引生命周期、Fragment 关系
  ────────────────────────────────────────
  文件: 05-索引详细代码分析.md
  大小: 23 KB
  内容: 索引创建全流程的逐行代码分析（从 Table::create_index 到 builder.await）、参数构建与转换（make_index_params 全部
    12 个分支）、IVF/PQ/HNSW/SQ 参数构建细节、PQ 子向量数计算逻辑、索引校验函数（5
    种类型兼容性检查）、训练流程伪代码（IVF kmeans/PQ/HNSW/标量/Bitmap/FTS）、查询时的索引发现和使用、索引统计获取的
  JSON
     反序列化、索引删除与清理、完整代码路径跟踪（IVF_PQ 创建和向量查询两条路径的完整调用链）
  ────────────────────────────────────────
  文件: 06-索引关键结构体解析.md
  大小: 16 KB
  内容: 每个关键结构体的字段和方法详解：用户层（Index/IndexBuilder）、配置层（IndexConfig/IndexType/IndexMetadata/IndexS
  tatisticsImpl/IndexStatistics）、向量
    Builder（IvfFlatIndexBuilder/IvfPqIndexBuilder/IvfHnswPqIndexBuilder/IvfRqIndexBuilder/IvfSqIndexBuilder/IvfHnswSqIn
  dexBuilder/IvfHnswFlatIndexBuilder）、标量
     Builder（BTreeIndexBuilder/BitmapIndexBuilder/LabelListIndexBuilder/FtsIndexBuilder）、Lance
    层结构体（IvfBuildParams/PQBuildParams/HnswBuildParams/SQBuildParams/RQBuildParams/VectorIndexParams/ScalarIndexPara
  ms）、完整结构体关系图
  ────────────────────────────────────────
  文件: 07-索引元数据管理与实现边界.md
  大小: 16 KB
  内容: 索引元数据存储模型（磁盘目录结构）、Manifest 中的 IndexMetadata 结构、LanceDB vs Lance 的 IndexType 映射、JSON
    序列化/反序列化（含别名兼容）、元数据读写完整流程（创建/查询/统计/删除四个方向）、LanceDB 与 Lance
    的职责边界图、关键边界接口（6 个 Dataset 方法）、数据类型边界（DistanceType ↔ MetricType / IndexType ↔ Lance
    IndexType）、索引生命周期状态机、Manifest 版本变化示例、命名和 UUID
    管理、一致性处理、完整的错误处理和边界条件表（创建/查询/统计/删除/兼容性 5 个维度）
  ────────────────────────────────────────
  文件: 08-索引创建流程.md
  大小: 18 KB
  内容: 6 阶段完整流程图：用户 API 调用（5 种使用方式）、参数构建与验证（4 个检查步骤 + 字段解析 + 参数构建 +
    类型确定）、Lance 层索引构建、训练执行（IVF 5 阶段/PQ 编码/HNSW 图构建/标量索引/空索引）、元数据持久化（Manifest
  更新
     + Commit）、等待索引完成（wait_for_index 轮询实现）、完整时序图（含用户/LanceDB/Lance/磁盘四列交互）、5
    个关键决策点（索引类型/分区数/PQ 子向量数/replace 策略/训练策略）
  ────────────────────────────────────────
  文件: 09-索引与Fragment关联管理.md
  大小: 16 KB
  内容: Fragment 概念和生命周期、索引通过 fragment_bitmap 关联 Fragment 的机制、查询时的混合策略（索引扫描 + 全量扫描
    fallback）、统计信息背后的 fragment_bitmap 计算逻辑、4
    种覆盖范围场景分析、数据变更对索引的影响（Add/Delete/Update/Merge Insert 四种操作）、4
    种索引维护策略（定期重建/增量更新/LSM MemWAL/定期优化）、LSM MemWAL
    架构图和索引维护详细流程（配置→写入→查询→Compact）、Compact 操作前/后的 Fragment
    和索引状态变化、实际最佳实践（监控覆盖率/定期维护计划/写入模式对照表/wait_for_index 用法/LSM 索引维护方案）

  所有文档彼此交叉引用，形成完整的知识体系。
