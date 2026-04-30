# Debezium 架构全景指南

## 1. 逻辑架构视图：核心组件与交互

Debezium 的核心链路为 **数据源 → 捕获引擎 → 消息中间件 → 消费者**。

- **Kafka Connect 集群**：作为连接器的运行和管理环境，提供高可用、分布式能力以及用于管理和监控的 REST API。
- **Debezium 连接器 (Connector)**：一个独立的 Java 进程，负责从特定数据库读取事务日志，捕获行级变更并转换为事件。每个连接器都配备 `Task` 来执行实际数据捕获工作。
- **Kafka Broker**：连接器输出的目标系统，实现事件持久化，为下游提供解耦和缓冲能力。
- **下游消费者 (Consumer)**：可以是 Sink 连接器、流处理应用等，从 Kafka 消费并处理变更事件。

## 2. 物理部署视图：三种架构模式

| 模式 | 描述 | 适用场景 |
| :--- | :--- | :--- |
| **Kafka Connect 模式** | 分布式 Kafka Connect Worker 集群，通过 REST API 管理连接器。默认一张表映射到一个 Kafka 主题。 | 最常见生产部署，需 Kafka 环境。 |
| **Debezium Server 模式** | 轻量级独立应用，直接发送事件到 Amazon Kinesis、Google Cloud Pub/Sub、Redis Streams 等目标。 | 不依赖 Kafka 的场景。 |
| **Embedded Engine 模式** | 作为轻量级库嵌入 Java 应用中，应用内部直接消费变更事件。 | 无需额外部署 Kafka 的嵌入式场景。 |

## 3. 连接器内部工作视图：状态机与快照机制

- **首次启动快照 (Initial Snapshot)**：可选执行全量快照，确保下游有完整初始数据。
- **日志流式处理 (Streaming)**：快照完成后，持续从事务日志（如 MySQL binlog、PostgreSQL 逻辑复制流）读取最新变更。
- **位置跟踪与恢复 (Offset Tracking)**：将已处理位置（偏移量）持久化到 Kafka，实现崩溃后断点续传，达到精确一次（Exactly-Once）语义。
- **模式管理 (Schema Management)**：部分连接器（如 MySQL）存储表模式演变历史，正确处理 `ALTER TABLE`。
- **增量快照 (Incremental Snapshot)**：不停机对正在流式处理的连接器按需重新执行快照，用于修正或补充数据。

## 4. 高可用与扩展视图：生产就绪架构

- **Kafka Connect 集群**：将连接器分布到多个 Worker 节点，实现故障自动转移。
- **Debezium Operator**：Kubernetes 中自动化管理 Debezium Server 实例的部署与生命周期。
- **Confluent Operator 或 Strimzi**：提供全托管 Kafka + Connect 体验（Strimzi 专注于 K8s 上的 Kafka）。
- **无 Operator 的直接部署**：将 Kafka Connect 和 Debezium 打包为 Docker 镜像，通过 Deployment/StatefulSet 部署，配置健康检查与服务发现。
- **水平扩展**：通过增加 Worker 节点应对增长的数据量，实现高吞吐和低延迟。

## 5. 数据流视图：事件的生命周期

1. **捕获**：业务应用执行 `INSERT`/`UPDATE`/`DELETE`。
2. **提交**：数据库提交事务，变更写入事务日志。
3. **读取**：Debezium 连接器从事务日志读取变更。
4. **转换**：将日志条目解析为统一 Debezium 变更事件格式，可选通过 SMT 修改。
5. **发送**：转换后的事件发送到 Kafka 指定 Topic。
6. **消费**：下游应用程序从 Kafka 消费并处理事件。

## 6. 事件结构视图：CDC 消息格式

Debezium 变更事件采用结构化 JSON（或 Avro）格式，主要字段：

| 字段 | 说明 |
| :--- | :--- |
| `before` | 变更前的记录状态（`INSERT` 时为 `null`） |
| `after` | 变更后的记录状态（`DELETE` 时为 `null`） |
| `source` | 元数据：连接器版本、库名、表名、日志位置等 |
| `op` | 操作类型：`c`(创建)、`u`(更新)、`d`(删除) |
| `ts_ms` | Debezium 处理事件的时间戳 |

## 7. 状态存储视图：容错与恢复的基石

| 运行环境 | 偏移量存储 | 模式历史存储 | 特性 |
| :--- | :--- | :--- | :--- |
| **Kafka Connect (分布式)** | Kafka 内部主题 (`connect-offsets`，日志压缩) | Kafka 内部主题 (压缩) | 生产推荐，高可用 |
| **Kafka Connect (单机)** | 本地磁盘文件 | 本地磁盘文件 | 简单，适合测试/开发 |
| **Debezium Server / Engine** | 需显式配置，支持 Kafka、本地文件、Redis 等 | 需显式配置 | 灵活，适用非 Kafka 目标 |

## 8. 高级管理视图：平台与 Operator

- **Debezium Management Platform**：声明式管理平台（主要面向 K8s），通过定义 `Pipeline`（含 `Source`、`Transform`、`Destination`）简化部署操作。
- **Debezium Operator**：平台核心组件，在 K8s 中创建和管理 `DebeziumServer` 自定义资源。

## 9. 功能特性视角：核心能力一览

- **数据库支持**：MySQL、PostgreSQL、MongoDB、SQL Server、Oracle、DB2、Cassandra 等。
- **实时性与性能**：基于日志的 CDC，对源库影响极小，毫秒级低延迟。
- **数据一致性**：通过事务日志集成和偏移量管理，保证变更的一致性和完整性。
- **数据格式与序列化**：统一变更事件格式，支持 JSON / Avro。
- **单消息转换 (SMTs)**：支持轻量级转换，如 `TopicRouting`（修改目标 Topic）、`NewRecordStateExtraction`（扁平化事件）等。

## 10. 运维与排错视角：关键检查点

### 资源依赖与配置
- 源数据库权限：MySQL 需要 `RELOAD`, `REPLICATION SLAVE` 等。
- 正确的 JDBC 驱动配置。
- Kafka 集群的稳定连接。

### 常见问题与解决方案

| 问题 | 解决方案 |
| :--- | :--- |
| **PostgreSQL 复制槽膨胀** | 监控并管理连接器生命周期，避免停止后复制槽持续增长。 |
| **快照性能瓶颈** | 调整快照批处理大小，或使用增量快照。 |
| **模式变更处理** | 确保连接器有权限读取模式历史并正确应用 `ALTER TABLE`。 |
| **反序列化错误** | 确保下游消费端与 Debezium 使用的序列化格式（JSON vs Avro）一致。 |