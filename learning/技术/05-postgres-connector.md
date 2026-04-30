# Debezium PostgreSQL 连接器深度学习

## 概述

Debezium PostgreSQL连接器通过PostgreSQL的**逻辑解码 (Logical Decoding)** 功能捕获数据变更。

---

## 1. 核心架构

### 1.1 继承关系

```
PostgresConnector
    └── RelationalBaseSourceConnector
```

**注意**: PostgreSQL连接器没有像MySQL那样的binlog模块复用，它是独立实现的。

### 1.2 核心组件

| 类名 | 职责 |
|------|------|
| PostgresConnector | 入口Connector，验证连接和权限 |
| PostgresConnectorTask | 任务执行 |
| PostgresConnectorConfig | 配置管理 |
| PostgresOffsetContext | 偏移量管理(LSN) |
| PostgresSchema | Schema历史管理 |
| PostgresStreamingChangeEventSource | 流式捕获 |
| PostgresSnapshotChangeEventSource | 快照捕获 |

---

## 2. 关键类源码分析

### 2.1 PostgresConnector 入口

**路径**: `debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/PostgresConnector.java`

```java
public class PostgresConnector extends RelationalBaseSourceConnector implements ConfigDescriptor {
    // 关键方法
    Class<? extends Task> taskClass() {
        return PostgresConnectorTask.class;
    }
    
    ExactlyOnceSupport exactlyOnceSupport(Map<String, String> connectorConfig) {
        return ExactlyOnceSupport.SUPPORTED;  // 支持Exactly Once
    }
    
    // 验证连接
    protected void validateConnection(...) {
        // 1. 检查数据库
        // 2. 测试连接
        // 3. 检查只读模式
        // 4. 检查REPLICATION角色权限
    }
}
```

### 2.2 PostgreSQL 逻辑解码插件

**配置项**: `plugin.name`

| 插件 | 值 | 说明 |
|------|-----|------|
| decoderbufs | `decoderbufs` | Protobuf格式(默认) |
| pgoutput | `pgoutput` | PostgreSQL 10+内置，支持TRUNCATE |

**源码位置**: `PostgresConnectorConfig.java`

```java
public static final Field PLUGIN_NAME = Field.create("plugin.name")
    .withEnum(LogicalDecoder.class, LogicalDecoder.DECODERBUFS)
    .withDescription("The name of the Postgres logical decoding plugin...");
```

### 2.3 PostgresOffsetContext 偏移量

**路径**: `debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/PostgresOffsetContext.java`

```java
public class PostgresOffsetContext extends CommonOffsetContext<SourceInfo> {
    // 关键字段
    public static final String LAST_COMPLETELY_PROCESSED_LSN_KEY = "lsn_proc";
    public static final String LAST_COMMIT_LSN_KEY = "lsn_commit";
    
    private Lsn lastCompletelyProcessedLsn;  // 已完全处理的LSN
    private Lsn lastCommitLsn;              // 上一事务提交的LSN
    private Lsn streamingStoppingLsn;        // 流式停止位置的LSN
    
    // 偏移量包含
    // - lsn: 当前LSN位置
    // - lsn_proc: 完全处理的LSN
    // - lsn_commit: 事务提交的LSN
    // - txid: 事务ID
    // - xmin: 最小事务ID
    // - snapshot: 快照状态
}
```

**偏移量JSON格式**:
```json
{
    "lsn": 12345678,
    "lsn_commit": 12345600,
    "lsn_proc": 12345670,
    "txid": 1234,
    "xmin": null,
    "snapshot": false
}
```

### 2.4 PostgresStreamingChangeEventSource 流式捕获

**路径**: `debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/PostgresStreamingChangeEventSource.java`

```java
public class PostgresStreamingChangeEventSource 
    implements StreamingChangeEventSource<PostgresPartition, PostgresOffsetContext> {
    
    // 核心组件
    private final PostgresConnection connection;
    private final ReplicationConnection replicationConnection;
    private final AtomicReference<ReplicationStream> replicationStream;
    
    // 核心方法
    public void execute(ChangeEventSourceContext context, PostgresPartition partition, 
                       PostgresOffsetContext offsetContext) {
        
        // 1. 获取起始LSN
        Lsn lsn = effectiveOffset.hasCompletelyProcessedPosition() 
            ? effectiveOffset.lastCompletelyProcessedLsn() 
            : effectiveOffset.lsn();
        
        // 2. 启动流式复制
        WalPositionLocator walPosition = new WalPositionLocator(...);
        replicationStream.set(replicationConnection.startStreaming(lsn, walPosition));
        
        // 3. 启动KeepAlive线程
        stream.startKeepAlive(...);
        
        // 4. 处理消息
        processMessages(context, partition, offsetContext, stream);
    }
    
    private void processMessages(...) {
        while (context.isRunning()) {
            // 读取待处理消息
            boolean receivedMessage = stream.readPending(
                message -> processReplicationMessages(partition, offsetContext, stream, message)
            );
            
            // 提交事务
            connection.commit();
        }
    }
}
```

---

## 3. 流式复制流程

### 3.1 连接建立

1. **创建ReplicationConnection**: 通过JDBC连接创建复制连接
2. **创建复制槽**: `CREATE_REPLICATION_SLOT`
3. **启动流式**: `startStreaming(lsn, walPositionLocator)`

### 3.2 消息处理

```java
stream.readPending(message -> {
    // message 类型
    // - INSERT: 新增
    // - UPDATE: 更新
    // - DELETE: 删除
    // - TRUNCATE: 截断(pgoutput支持)
    // - MESSAGE: 逻辑解码消息
});
```

### 3.3 LSN追踪

- **lsn_proc**: 已完全处理的位置
- **lsn_commit**: 事务提交位置
- **lsn**: 当前读取位置

### 3.4 事务处理

```java
// 每个消息处理后
connection.commit();

// 事务边界通过 LSN 追踪
```

---

## 4. 关键配置

| 配置项 | 说明 | 默认值 |
|--------|------|--------|
| plugin.name | 逻辑解码插件 | decoderbufs |
| slot.name | 复制槽名称 | debezium |
| publication.name | 发布的名称 | dbz_publication |
| snapshot.mode | 快照模式 | initial |
| publication.auto.include.tables | 自动包含表 | true |
| replica.identity | 副本标识 | FULL |

---

## 5. 与MySQL连接器对比

| 特性 | MySQL | PostgreSQL |
|------|-------|------------|
| CDC技术 | Binlog | 逻辑解码 |
| 偏移量 | binlog文件+位置/GTID | LSN |
| 事务追踪 | GTID | LSN |
| 插件 | 内置 | decoderbufs/pgoutput |
| DDL支持 | 完整 | 有限 |
| 增量快照 | 支持 | 支持 |

---

## 6. 关键文件路径

```
debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/
├── PostgresConnector.java
├── PostgresConnectorTask.java
├── PostgresConnectorConfig.java
├── PostgresOffsetContext.java
├── PostgresSchema.java
├── PostgresStreamingChangeEventSource.java
├── PostgresSnapshotChangeEventSource.java
├── SourceInfo.java
└── connection/
    ├── ReplicationConnection.java
    ├── PostgresReplicationConnection.java
    ├── ReplicationStream.java
    ├── pgoutput/
    │   └── PgOutputMessageDecoder.java
    └── pgproto/
        └── PgProtoMessageDecoder.java
```

---

## 7. 配置示例

### 7.1 基本配置

```properties
connector.class=io.debezium.connector.postgresql.PostgresConnector
database.hostname=localhost
database.port=5432
database.user=postgres
database.password=secret
database.dbname=mydb
plugin.name=pgoutput
slot.name=debezium_slot
publication.name=debezium_publication
```

### 7.2 增量快照配置

```properties
snapshot.mode=when_needed
incremental.snapshot.chunk.size=10240
```

### 7.3 RDS配置

```properties
database.hostname=myinstance.xxxx.us-east-1.rds.amazonaws.com
database.port=5432
database.user=postgres
plugin.name=pgoutput
slot.name=debezium_slot
```