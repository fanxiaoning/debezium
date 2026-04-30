# Debezium 存储和输出模块深度学习

## 概述

Debezium的存储和输出模块负责：
1. **偏移量存储 (Offset Storage)**: 存储连接器读取位置
2. **Schema历史存储 (Schema History Storage)**: 存储数据库表结构变化
3. **输出目标 (Sink)**: 将变更事件输出到各种消息系统或数据库

---

## 1. Debezium Server

**模块**: `debezium-server`

### 1.1 概述

Debezium Server是一个独立的运行时应用，用于在**无需Kafka Connect**的情况下将变更事件流式传输到各种消息基础设施。

### 1.2 部署模式

| 模式 | 说明 |
|------|------|
| **独立部署** | 使用Debezium Server直接运行，无需Kafka/Zookeeper |
| **Embedded Engine** | 在应用进程中运行Debezium Engine |

### 1.3 支持的输出目标

| 目标类型 | 说明 |
|----------|------|
| Amazon Kinesis | AWS云消息服务 |
| Google Cloud Pub/Sub | GCP云消息服务 |
| Apache Pulsar | 分布式消息系统 |
| Redis (Stream) | Redis流 |
| NATS JetStream | NATS消息系统 |
| Apache Kafka | 通过Debezium Engine |

### 1.4 核心配置

```properties
# 源连接器配置
debezium.source.connector.class=io.debezium.connector.postgresql.PostgresConnector

# Sink类型配置
debezium.sink.type=kinesis

# 偏移量存储配置
debezium.source.offset.storage=org.apache.kafka.connect.storage.FileOffsetBackingStore

# Schema历史存储配置
debezium.source.schema.history.internal=io.debezium.storage.kafka.history.KafkaSchemaHistory
```

---

## 2. Debezium Storage 模块

**模块**: `debezium-storage-*`

Debezium Storage提供了多种存储后端，用于存储**偏移量**和**Schema历史**。

### 2.1 模块列表

| 模块 | 用途 |
|------|------|
| `debezium-storage-kafka` | 使用Kafka存储 |
| `debezium-storage-file` | 使用文件存储 |
| `debezium-storage-jdbc` | 使用数据库存储 |
| `debezium-storage-redis` | 使用Redis存储 |
| `debezium-storage-s3` | 使用AWS S3存储 |
| `debezium-storage-rocketmq` | 使用RocketMQ存储 |
| `debezium-storage-azure-blob` | 使用Azure Blob存储 |
| `debezium-storage-configmap` | 使用Kubernetes ConfigMap存储 |

### 2.2 架构关系

```
┌─────────────────────────────────────────────────────────────────┐
│                    Debezium Engine / Connect                    │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │              Source Connector (MySQL, PG, etc.)        │   │
│  └─────────────────────────────────────────────────────────┘   │
│                              │                                   │
│         ┌────────────────────┼────────────────────┐              │
│         │                    │                    │              │
│         ▼                    ▼                    ▼              │
│  ┌─────────────┐    ┌─────────────┐      ┌─────────────┐       │
│  │ Offset Store │    │ Schema      │      │   Sink      │       │
│  │              │    │ History     │      │   Output    │       │
│  ├─────────────┤    ├─────────────┤      ├─────────────┤       │
│  │ - File       │    │ - Kafka     │      │ - Kinesis   │       │
│  │ - JDBC       │    │ - File      │      │ - Pub/Sub   │       │
│  │ - Redis      │    │ - JDBC      │      │ - Pulsar    │       │
│  │ - ConfigMap  │    │ - Redis     │      │ - Redis     │       │
│  │              │    │ - S3        │      │ - NATS      │       │
│  │              │    │ - Azure     │      │ - JDBC      │       │
│  │              │    │ - RocketMQ  │      │ - MongoDB   │       │
│  └─────────────┘    └─────────────┘      └─────────────┘       │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. 偏移量存储 (Offset Storage)

### 3.1 概述

偏移量存储用于保存连接器在源数据库中的读取位置，确保重启后可以从上次停止的地方继续。

### 3.2 实现对比

| 存储类型 | 实现类 | 说明 |
|----------|--------|------|
| **File** | `FileOffsetBackingStore` (Kafka内置) | 默认，本地文件 |
| **JDBC** | `JdbcOffsetBackingStore` | 关系数据库 |
| **Redis** | `RedisOffsetBackingStore` | Redis |
| **ConfigMap** | `ConfigMapOffsetStore` | Kubernetes环境 |

### 3.3 JdbcOffsetBackingStore

**路径**: `debezium-storage/debezium-storage-jdbc/src/main/java/io/debezium/storage/jdbc/offset/JdbcOffsetBackingStore.java`

```java
// 核心配置
debezium.source.offset.storage=io.debezium.storage.jdbc.offset.JdbcOffsetBackingStore
debezium.source.offset.storage.jdbc.connection.url=jdbc:postgresql://localhost:5432/db
debezium.source.offset.storage.jdbc.table.name=debezium_offsets
```

### 3.4 RedisOffsetBackingStore

**路径**: `debezium-storage/debezium-storage-redis/src/main/java/io/debezium/storage/redis/offset/RedisOffsetBackingStore.java`

```properties
debezium.source.offset.storage=io.debezium.storage.redis.offset.RedisOffsetBackingStore
debezium.source.offset.storage.redis.address=localhost:6379
```

### 3.5 ConfigMapOffsetStore

**路径**: `debezium-storage/debezium-storage-configmap/src/main/java/io/debezium/storage/configmap/ConfigMapOffsetStore.java`

- 适用于Kubernetes环境
- 使用ConfigMap存储偏移量

---

## 4. Schema历史存储 (Schema History Storage)

### 4.1 概述

Schema历史存储用于保存数据库表结构的变更历史，确保Debezium能够正确解析变更事件。

### 4.2 实现对比

| 存储类型 | 实现类 | 路径 |
|----------|--------|------|
| **Kafka** | `KafkaSchemaHistory` | `debezium-storage-kafka/.../KafkaSchemaHistory.java` |
| **File** | `FileSchemaHistory` | `debezium-storage-file/.../FileSchemaHistory.java` |
| **JDBC** | `JdbcSchemaHistory` | `debezium-storage-jdbc/.../JdbcSchemaHistory.java` |
| **Redis** | `RedisSchemaHistory` | `debezium-storage-redis/.../RedisSchemaHistory.java` |
| **S3** | `S3SchemaHistory` | `debezium-storage-s3/.../S3SchemaHistory.java` |
| **RocketMQ** | `RocketMqSchemaHistory` | `debezium-storage-rocketmq/.../RocketMqSchemaHistory.java` |
| **Azure Blob** | `AzureBlobSchemaHistory` | `debezium-storage-azure-blob/.../AzureBlobSchemaHistory.java` |

### 4.3 KafkaSchemaHistory

```properties
debezium.source.schema.history.internal=io.debezium.storage.kafka.history.KafkaSchemaHistory
```

- 使用Kafka topic存储Schema历史
- 适合Kafka Connect环境

### 4.4 FileSchemaHistory

```properties
debezium.source.schema.history.internal=io.debezium.storage.file.history.FileSchemaHistory
debezium.source.schema.history.file.filename=data/schema-history.dat
```

- 本地文件存储
- 适合简单部署

### 4.5 JdbcSchemaHistory

```properties
debezium.source.schema.history.internal=io.debezium.storage.jdbc.history.JdbcSchemaHistory
debezium.source.schema.history.jdbc.connection.url=jdbc:postgresql://localhost:5432/db
```

- 存储在关系数据库
- 适合需要持久化的场景

### 4.6 RedisSchemaHistory

```properties
debezium.source.schema.history.internal=io.debezium.storage.redis.history.RedisSchemaHistory
```

- 使用Redis存储
- 高性能

### 4.7 S3SchemaHistory

```properties
debezium.source.schema.history.internal=io.debezium.storage.s3.history.S3SchemaHistory
debezium.source.schema.history.s3.bucket.name=my-bucket
debezium.source.schema.history.s3.path=schema-history/
```

- 存储在AWS S3
- 适合云原生部署

---

## 5. Debezium Sink 模块

**模块**: `debezium-sink` + `debezium-connector-jdbc`

### 5.1 概述

Debezium Sink模块用于消费Kafka主题中的变更事件并将其写入目标系统。

### 5.2 核心接口

**ChangeEventSink 接口**
**路径**: `debezium-sink/src/main/java/io/debezium/sink/spi/ChangeEventSink.java`

```java
public interface ChangeEventSink {
    void open(Context context) throws IOException;
    void put(List<DebeziumSinkRecord> records) throws InterruptedException;
    void flush() throws InterruptedException;
    void close() throws IOException;
}
```

### 5.3 JDBC Sink (目标连接器)

**路径**: `debezium-connector-jdbc/src/main/java/io/debezium/connector/jdbc/JdbcChangeEventSink.java`

**注意**: 这是**Sink连接器**，不是CDC源连接器

| 支持的方言 | 类名 |
|------------|------|
| MySQL | `MySqlDatabaseDialect` |
| PostgreSQL | `PostgresDatabaseDialect` |
| Oracle | `OracleDatabaseDialect` |
| SQL Server | `SqlServerDatabaseDialect` |
| DB2 | `Db2DatabaseDialect` |
| DB2i | `Db2iDatabaseDialect` |

### 5.4 MongoDB Sink

**路径**: `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/sink/MongoDbChangeEventSink.java`

---

## 6. 完整配置示例

### 6.1 Kafka Connect模式 (传统)

```properties
# 连接器配置
connector.class=io.debezium.connector.postgresql.PostgresConnector
database.hostname=localhost
database.port=5432
database.user=postgres
database.password=secret
database.dbname=inventory

# 输出配置
topic.prefix=dbserver
table.include.list=inventory.*

# 偏移量存储 (Kafka)
offset.storage.topic=debezium-offsets
offset.storage.replication.factor=1

# Schema历史存储 (Kafka)
schema.history.internal.kafka.topic=schema-changes.inventory
schema.history.internal.kafka.bootstrap.servers=localhost:9092
```

### 6.2 Debezium Server模式

```properties
# 源配置
debezium.source.connector.class=io.debezium.connector.postgresql.PostgresConnector
debezium.source.database.hostname=localhost
debezium.source.database.port=5432
debezium.source.database.user=postgres
debezium.source.database.password=secret
debezium.source.database.dbname=inventory
debezium.source.topic.prefix=dbserver

# Sink配置 (输出到Kinesis)
debezium.sink.type=kinesis
debezium.sink.kinesis.stream.name=debezium-events

# 偏移量存储 (Redis)
debezium.source.offset.storage=io.debezium.storage.redis.offset.RedisOffsetBackingStore
debezium.source.offset.storage.redis.address=localhost:6379

# Schema历史存储 (JDBC)
debezium.source.schema.history.internal=io.debezium.storage.jdbc.history.JdbcSchemaHistory
debezium.source.schema.history.jdbc.connection.url=jdbc:postgresql://localhost:5432/db
```

---

## 7. 存储模块选择指南

### 偏移量存储选择

| 场景 | 推荐存储 |
|------|----------|
| 单节点开发/测试 | File |
| Kafka Connect集群 | Kafka |
| 需要持久化 | JDBC |
| 高性能要求 | Redis |
| Kubernetes环境 | ConfigMap |

### Schema历史存储选择

| 场景 | 推荐存储 |
|------|----------|
| Kafka Connect集群 | Kafka |
| 简单部署 | File |
| 需要持久化 | JDBC |
| 云原生部署 | S3/Azure Blob |
| 高性能要求 | Redis |

---

## 8. 关键文件路径汇总

### Debezium Server
- `debezium-server/src/main/java/io/debezium/server/`

### Storage模块
```
debezium-storage/
├── debezium-storage-kafka/
│   └── src/main/java/io/debezium/storage/kafka/history/KafkaSchemaHistory.java
├── debezium-storage-file/
│   └── src/main/java/io/debezium/storage/file/history/FileSchemaHistory.java
├── debezium-storage-jdbc/
│   ├── src/main/java/io/debezium/storage/jdbc/history/JdbcSchemaHistory.java
│   └── src/main/java/io/debezium/storage/jdbc/offset/JdbcOffsetBackingStore.java
├── debezium-storage-redis/
│   ├── src/main/java/io/debezium/storage/redis/history/RedisSchemaHistory.java
│   └── src/main/java/io/debezium/storage/redis/offset/RedisOffsetBackingStore.java
├── debezium-storage-s3/
│   └── src/main/java/io/debezium/storage/s3/history/S3SchemaHistory.java
├── debezium-storage-rocketmq/
│   └── src/main/java/io/debezium/storage/rocketmq/history/RocketMqSchemaHistory.java
├── debezium-storage-azure-blob/
│   └── src/main/java/io/debezium/storage/azure/blob/history/AzureBlobSchemaHistory.java
└── debezium-storage-configmap/
    └── src/main/java/io/debezium/storage/configmap/ConfigMapOffsetStore.java
```

### Sink模块
- `debezium-sink/src/main/java/io/debezium/sink/spi/ChangeEventSink.java`
- `debezium-connector-jdbc/src/main/java/io/debezium/connector/jdbc/JdbcChangeEventSink.java`