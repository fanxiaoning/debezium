# Debezium 数据库连接器架构深度学习

## 概述

Debezium提供了7个数据库源连接器和一个JDBC目标连接器。每个连接器都遵循统一的架构模式，但使用不同的数据库技术来捕获变更数据。

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                            Debezium 连接器矩阵                              │
├───────────────┬───────────────┬─────────────┬─────────────┬───────────────┤
│   MySQL       │ PostgreSQL    │  MongoDB    │   Oracle    │  SQL Server   │
│   (binlog)    │ (逻辑解码)     │  (oplog)    │ (LogMiner)  │   (CDC)       │
├───────────────┼───────────────┼─────────────┼─────────────┼───────────────┤
│   MariaDB     │    JDBC       │             │             │               │
│   (binlog)    │  (Sink)       │             │             │               │
└───────────────┴───────────────┴─────────────┴─────────────┴───────────────┘
```

---

## 1. MySQL Connector

**模块**: `debezium-connector-mysql` + `debezium-connector-binlog`

### 1.1 核心类

| 类名 | 路径 |
|------|------|
| MySqlConnector | `debezium-connector-mysql/.../MySqlConnector.java` |
| MySqlConnectorTask | `debezium-connector-mysql/.../MySqlConnectorTask.java` |
| MySqlConnectorConfig | `debezium-connector-mysql/.../MySqlConnectorConfig.java` |
| MySqlOffsetContext | `debezium-connector-mysql/.../MySqlOffsetContext.java` |
| MySqlDatabaseSchema | `debezium-connector-mysql/.../MySqlDatabaseSchema.java` |

### 1.2 快照和流式

| 功能 | 类名 |
|------|------|
| 快照 | `MySqlSnapshotChangeEventSource` |
| 流式 | `MySqlStreamingChangeEventSource` |

### 1.3 架构模式

```
                           ┌─────────────────────────────────────┐
                           │    RelationalBaseSourceConnector   │
                           └─────────────┬───────────────────┘
                                       │ extends
                           ┌────────────▼───────────────────┐
                           │        BinlogConnector          │ (binlog模块抽象基类)
                           └─────────────┬───────────────────┘
                                       │ extends
               ┌─────────────────────────────▼─────────────────────────────┐
               │              MySqlConnector                        │ (MySQL具体实现)
               └──────────────────────────────────────────────────┘
```

### 1.4 捕获原理

- **技术**: MySQL binlog (二进制日志)
- **模式**: 读取binlog事件，解析为变更记录
- **支持模式**: ROW、STATEMENT、MIXED

### 1.5 关键文件

```
debezium-connector-mysql/src/main/java/io/debezium/connector/mysql/
├── MySqlConnector.java
├── MySqlConnectorTask.java
├── MySqlConnectorConfig.java
├── MySqlOffsetContext.java
├── MySqlDatabaseSchema.java
├── MySqlSnapshotChangeEventSource.java
├── MySqlStreamingChangeEventSource.java
└── MySqlChangeEventSourceFactory.java
```

---

## 2. PostgreSQL Connector

**模块**: `debezium-connector-postgres`

### 2.1 核心类

| 类名 | 路径 |
|------|------|
| PostgresConnector | `debezium-connector-postgres/.../PostgresConnector.java` |
| PostgresConnectorTask | `debezium-connector-postgres/.../PostgresConnectorTask.java` |
| PostgresConnectorConfig | `debezium-connector-postgres/.../PostgresConnectorConfig.java` |
| PostgresOffsetContext | `debezium-connector-postgres/.../PostgresOffsetContext.java` |
| PostgresSchema | `debezium-connector-postgres/.../PostgresSchema.java` |

### 2.2 快照和流式

| 功能 | 类名 |
|------|------|
| 快照 | `PostgresSnapshotChangeEventSource` |
| 流式 | `PostgresStreamingChangeEventSource` |
| 增量快照 | `PostgresSignalBasedIncrementalSnapshotChangeEventSource` |

### 2.3 逻辑解码器

| 插件 | 类名 |
|------|------|
| pgoutput (默认) | `PgOutputMessageDecoder` |
| decoderbufs | `PgProtoMessageDecoder` |
| wal2json | (外部依赖) |

### 2.4 架构模式

```
PostgresConnector (入口)
    ↓
PostgresConnectorTask (任务)
    ↓
PostgresChangeEventSourceCoordinator (协调器)
    ├── PostgresChangeEventSourceFactory (工厂)
    │   ├── PostgresSnapshotChangeEventSource (快照)
    │   ├── PostgresStreamingChangeEventSource (流式)
    │   └── IncrementalSnapshotChangeEventSource (增量快照)
    │
    └── LogicalDecoder (通过插件选择)
        ├── pgoutput → PgOutputMessageDecoder (内置)
        └── decoderbufs → PgProtoMessageDecoder
```

### 2.5 捕获原理

- **技术**: PostgreSQL 逻辑解码 (Logical Decoding)
- **模式**: 使用SQL复制协议 (pgoutput) 或 proto格式 (decoderbufs)
- **支持版本**: PostgreSQL 9.4+

---

## 3. MongoDB Connector

**模块**: `debezium-connector-mongodb`

### 3.1 核心类

| 类名 | 路径 |
|------|------|
| MongoDbConnector | `debezium-connector-mongodb/.../MongoDbConnector.java` |
| MongoDbConnectorTask | `debezium-connector-mongodb/.../MongoDbConnectorTask.java` |
| MongoDbConnectorConfig | `debezium-connector-mongodb/.../MongoDbConnectorConfig.java` |
| MongoDbOffsetContext | `debezium-connector-mongodb/.../MongoDbOffsetContext.java` |
| MongoDbSchema | `debezium-connector-mongodb/.../MongoDbSchema.java` |

### 3.2 快照和流式

| 功能 | 类名 |
|------|------|
| 快照 | `MongoDbSnapshotChangeEventSource` |
| 流式 | `MongoDbStreamingChangeEventSource` |
| 增量快照 | `MongoDbIncrementalSnapshotChangeEventSource` |

### 3.3 架构模式

```
MongoDbConnector
    ↓
MongoDbConnectorTask
    ↓
MongoDbChangeEventSourceFactory
    ├── MongoDbSnapshotChangeEventSource (初始快照)
    ├── MongoDbStreamingChangeEventSource (oplog/change streams)
    └── MongoDbIncrementalSnapshotChangeEventSource (增量快照)
```

### 3.4 捕获原理

- **技术**: MongoDB oplog (操作日志) 或 Change Streams
- **Offset**: 使用 oplog 时间戳或 resume token
- **模式**: Replica Set 为单位

---

## 4. Oracle Connector

**模块**: `debezium-connector-oracle`

### 4.1 核心类

| 类名 | 路径 |
|------|------|
| OracleConnector | `debezium-connector-oracle/.../OracleConnector.java` |
| OracleConnectorTask | `debezium-connector-oracle/.../OracleConnectorTask.java` |
| OracleConnectorConfig | `debezium-connector-oracle/.../OracleConnectorConfig.java` |
| OracleOffsetContext | `debezium-connector-oracle/.../OracleOffsetContext.java` |
| OracleDatabaseSchema | `debezium-connector-oracle/.../OracleDatabaseSchema.java` |

### 4.2 适配器模式 (核心特点)

Oracle连接器支持三种流式捕获机制:

| 适配器 | 类名 | 说明 |
|--------|------|------|
| LogMiner (默认) | `LogMinerAdapter` | 使用Oracle LogMiner API |
| XStream | `XStreamAdapter` | 使用Oracle GoldenGate XStream |
| OLR | `OpenLogReplicatorAdapter` | 使用Oracle Open Log Replicator |

**实现类**:
- `BufferedLogMinerStreamingChangeEventSource` - 有缓冲
- `UnbufferedLogMinerStreamingChangeEventSource` - 无缓冲
- `XstreamStreamingChangeEventSource`
- `OpenLogReplicatorStreamingChangeEventSource`

### 4.3 架构模式

```
OracleConnectorTask
    │
    └── OracleChangeEventSourceFactory
              │
              ├── OracleSnapshotChangeEventSource (快照)
              │
              └── configuration.getAdapter().getSource() (流式)
                        │
                        ├── LogMiner Adapter (默认)
                        │     ├── BufferedLogMinerAdapter
                        │     └── UnbufferedLogMinerAdapter
                        │
                        ├── XStream Adapter (Oracle GoldenGate)
                        │
                        └── OpenLogReplicator Adapter (OLR)
```

### 4.4 捕获原理

- **技术**: Oracle LogMiner / XStream / OLR
- **Offset**: SCN (System Change Number)
- **支持**: CDB和Non-CDB模式

---

## 5. SQL Server Connector

**模块**: `debezium-connector-sqlserver`

### 5.1 核心类

| 类名 | 路径 |
|------|------|
| SqlServerConnector | `debezium-connector-sqlserver/.../SqlServerConnector.java` |
| SqlServerConnectorTask | `debezium-connector-sqlserver/.../SqlServerConnectorTask.java` |
| SqlServerConnectorConfig | `debezium-connector-sqlserver/.../SqlServerConnectorConfig.java` |
| SqlServerOffsetContext | `debezium-connector-sqlserver/.../SqlServerOffsetContext.java` |
| SqlServerDatabaseSchema | `debezium-connector-sqlserver/.../SqlServerDatabaseSchema.java` |

### 5.2 快照和流式

| 功能 | 类名 |
|------|------|
| 快照 | `SqlServerSnapshotChangeEventSource` |
| 流式 | `SqlServerStreamingChangeEventSource` |

### 5.3 架构模式

```
SqlServerConnector (继承 RelationalBaseSourceConnector)
    ↓
SqlServerConnectorTask
    ↓
SqlServerChangeEventSourceCoordinator
    ├── SqlServerSnapshotChangeEventSource (CDC快照)
    └── SqlServerStreamingChangeEventSource (CDC流式)
```

### 5.4 捕获原理

- **技术**: SQL Server CDC (Change Data Capture)
- **Offset**: LSN (Log Sequence Number)
- **关键类**: `Lsn`, `TxLogPosition`

---

## 6. MariaDB Connector

**模块**: `debezium-connector-mariadb` + `debezium-connector-binlog`

### 6.1 核心类

| 类名 | 路径 |
|------|------|
| MariaDbConnector | `debezium-connector-mariadb/.../MariaDbConnector.java` |
| MariaDbConnectorTask | `debezium-connector-mariadb/.../MariaDbConnectorTask.java` |
| MariaDbConnectorConfig | `debezium-connector-mariadb/.../MariaDbConnectorConfig.java` |
| MariaDbOffsetContext | `debezium-connector-mariadb/.../MariaDbOffsetContext.java` |
| MariaDbDatabaseSchema | `debezium-connector-mariadb/.../MariaDbDatabaseSchema.java` |

### 6.2 与MySQL共享binlog模块

MariaDB与MySQL连接器共享 `debezium-connector-binlog` 模块:

```
BinlogConnector (抽象基类, binlog模块)
    │
    ├── BinlogConnectorTask
    ├── BinlogConnectorConfig
    ├── BinlogOffsetContext
    ├── BinlogSnapshotChangeEventSource
    └── BinlogStreamingChangeEventSource
        │
        ▼
MariaDbConnector (继承binlog模块)
    │
    ├── MariaDbConnectorTask
    ├── MariaDbConnectorConfig
    └── MariaDbSnapshotChangeEventSource
```

### 6.3 捕获原理

- **技术**: MariaDB binlog (与MySQL类似但有差异)
- **DDL解析**: `MariaDbAntlrDdlParser`

---

## 7. JDBC Connector (Sink)

**模块**: `debezium-connector-jdbc`

**注意**: JDBC连接器是**Sink连接器**(目标连接器)，而不是CDC源连接器。

### 7.1 核心类

| 类名 | 路径 |
|------|------|
| JdbcSinkConnector | `debezium-connector-jdbc/.../JdbcSinkConnector.java` |
| JdbcSinkConnectorTask | `debezium-connector-jdbc/.../JdbcSinkConnectorTask.java` |
| JdbcSinkConnectorConfig | `debezium-connector-jdbc/.../JdbcSinkConnectorConfig.java` |
| JdbcChangeEventSink | `debezium-connector-jdbc/.../JdbcChangeEventSink.java` |

### 7.2 支持的方言

```
dialect/
├── mysql/        → MySqlDatabaseDialect
├── postgres/      → PostgresDatabaseDialect
├── oracle/       → OracleDatabaseDialect
├── sqlserver/    → SqlServerDatabaseDialect
├── db2/          → Db2DatabaseDialect
└── db2i/         → Db2iDatabaseDialect
```

### 7.3 架构模式

```
上游CDC源连接器 (如MySQL Connector)
        │
        ▼ 写入Kafka
   Kafka Topic
        │
        ▼ 消费
JdbcSinkConnectorTask (SinkTask)
        │
        ├── JdbcChangeEventSink (事件处理)
        │   ├── DatabaseDialect (数据库方言)
        │   └── RecordWriter (SQL写入)
        │
        ▼ 写入
   目标JDBC数据库
```

---

## 8. 连接器统一架构模式

所有源连接器遵循统一的架构:

```
<Database>Connector (入口点)
    │
    └── taskClass() → <Database>ConnectorTask
        │
        └── start()
            │
            ├── <Database>ConnectorConfig (配置)
            ├── <Database>Schema (Schema管理)
            │
            ├── EventDispatcher (事件分发)
            ├── SignalProcessor (信号处理)
            │
            └── <Database>ChangeEventSourceFactory (工厂)
                ├── getSnapshotChangeEventSource() (快照)
                ├── getStreamingChangeEventSource() (流式)
                └── getIncrementalSnapshotChangeEventSource() (增量快照)
```

### 8.1 关键接口

- **Connector**: 配置和任务分发
- **Task**: 实际CDC执行
- **Config**: 连接器配置
- **Offset**: 偏移量管理
- **Schema**: Schema管理
- **SnapshotChangeEventSource**: 快照逻辑
- **StreamingChangeEventSource**: 流式捕获逻辑

---

## 9. 偏移量对比

| 连接器 | 偏移量类型 | 关键字段 |
|--------|-----------|---------|
| MySQL | Binlog Position | binlog file, position, gtid |
| PostgreSQL | LSN (Log Sequence Number) | lsn, xid |
| MongoDB | Resume Token | token, timestamp |
| Oracle | SCN (System Change Number) | scn |
| SQL Server | LSN (Log Sequence Number) | commit_lsn, change_lsn |
| MariaDB | Binlog Position | binlog file, position |

---

## 10. CDC技术对比

| 数据库 | CDC技术 | 优点 | 缺点 |
|--------|--------|------|------|
| MySQL | Binlog | 实时性强，开销小 | 需要开启binlog |
| PostgreSQL | 逻辑解码 | 成熟可靠 | 不支持DDL |
| MongoDB | Oplog | 低开销 | 仅Replica Set |
| Oracle | LogMiner | 无需额外组件 | 性能开销大 |
| Oracle | XStream | 高性能 | 需要GoldenGate |
| SQL Server | CDC | 集成度高 | 需要开启CDC |

---

## 11. 深入学习建议

按优先级学习:
1. **MySQL/MariaDB** - 最常用，binlog模块是基础
2. **PostgreSQL** - 功能完善，支持增量快照
3. **MongoDB** - 非关系型CDC代表
4. **Oracle** - 适配器模式，学习多流式机制
5. **SQL Server** - CDC技术代表