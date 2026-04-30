# Debezium MySQL 连接器深度学习

## 概述

Debezium MySQL 连接器采用**双层架构**：
1. **Binlog模块 (debezium-connector-binlog)** - 通用binlog捕获抽象层，MySQL和MariaDB共用
2. **MySQL特定实现 (debezium-connector-mysql)** - MySQL特有实现

---

## 1. 架构分层

```
┌─────────────────────────────────────────────────────────────────┐
│                      MySqlConnector                             │
│                    (入口，继承BinlogConnector)                   │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                      BinlogConnector                            │
│              (binlog模块抽象基类)                                │
└─────────────────────────────────────────────────────────────────┘
                              │
        ┌─────────────────────┴─────────────────────┐
        │                                           │
        ▼                                           ▼
┌─────────────────┐                         ┌─────────────────┐
│  MySQL Connector │                         │ MariaDB Connector│
└─────────────────┘                         └─────────────────┘
```

---

## 2. Binlog模块核心类

### 2.1 BinlogConnector

**路径**: `debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/BinlogConnector.java`

```java
public abstract class BinlogConnector<T extends BinlogConnectorConfig> extends RelationalBaseSourceConnector {
    // 核心方法
    void start(Map<String, String> props);      // 启动连接器
    void stop();                                 // 停止连接器
    List<Map<String, String>> taskConfigs(int maxTasks);  // 返回任务配置
    void validateConnection(...);                 // 验证数据库连接
    List<TableId> getMatchingCollections(...);   // 获取匹配的表
    ExactlyOnceSupport exactlyOnceSupport(...);  // 支持精确一次语义
    
    // 抽象方法 - 子类实现
    protected abstract BinlogConnectorConnection createConnection(...);
    protected abstract T createConnectorConfig(...);
}
```

**关键特性**:
- 只支持单任务 (`maxTasks > 1` 抛出异常)
- 支持 Exactly Once 语义
- 提供连接验证逻辑

### 2.2 BinlogConnectorConfig 配置项

**路径**: `debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/BinlogConnectorConfig.java`

#### 快照模式 (SnapshotMode)
```java
public enum SnapshotMode implements EnumeratedValue {
    ALWAYS("always"),           // 每次启动都执行快照
    WHEN_NEEDED("when_needed"), // 需要时执行快照
    INITIAL("initial"),         // 首次启动时执行快照(默认)
    NO_DATA("no_data"),         // 只捕获schema不捕获数据
    RECOVERY("recovery"),       // 恢复模式
    NEVER("never"),              // 不执行快照
    INITIAL_ONLY("initial_only"), // 只执行快照后停止
    CONFIGURATION_BASED("configuration_based"), // 基于配置
    CUSTOM("custom")             // 自定义快照
}
```

#### 其他重要配置项

| 配置项 | 说明 | 默认值 |
|--------|------|--------|
| `SERVER_ID` | 客户端唯一ID，必填 | - |
| `SERVER_ID_OFFSET` | 并行快照时的ID偏移 | 10000 |
| `SNAPSHOT_MODE` | 快照模式 | initial |
| `INCLUDE_SQL_QUERY` | 是否包含原始SQL | false |
| `GTID_SOURCE_INCLUDES` | GTID来源包含列表 | - |
| `GTID_SOURCE_EXCLUDES` | GTID来源排除列表 | - |
| `GTID_SOURCE_FILTER_DML_EVENTS` | 是否过滤DML事件 | true |
| `BUFFER_SIZE_FOR_BINLOG_READER` | Binlog缓冲区大小 | 0 |
| `BINLOG_BUFFER_SIZE` | 事务预读缓冲 | 0 |
| `BIGINT_UNSIGNED_HANDLING_MODE` | BIGINT UNSIGNED处理 | long |
| `TIME_PRECISION_MODE` | 时间精度模式 | adaptive_time_microseconds |

---

### 2.3 BinlogOffsetContext 偏移量结构

**路径**: `debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/BinlogOffsetContext.java`

```java
public class BinlogOffsetContext<T extends BinlogSourceInfo> extends CommonOffsetContext<T> {
    // 偏移量键名
    public static final String EVENTS_TO_SKIP_OFFSET_KEY = "event";
    public static final String TIMESTAMP_KEY = "ts_sec";
    public static final String GTID_SET_KEY = "gtids";
    
    // 核心字段
    private String restartGtidSet;           // 重启GTID集
    private String currentGtidSet;           // 当前GTID集
    private String restartBinlogFilename;    // 重启binlog文件名
    private long restartBinlogPosition = 0L; // 重启位置
    private int restartRowsToSkip = 0;       // 跳过的行数
    private long restartEventsToSkip = 0;    // 跳过的事件数
    private boolean inTransaction = false;   // 是否在事务中
    private String transactionId;            // 事务ID
    
    // 核心方法
    Map<String, ?> getOffset();              // 获取偏移量
    void setBinlogStartPoint(...);           // 设置binlog起始点
    void setCompletedGtidSet(...);           // 设置完成的GTID集
    void startGtid(String gtid, String gtidSet);  // 开始GTID事务
    void startNextTransaction();             // 开始新事务
    void commitTransaction();                // 提交事务
}
```

**偏移量JSON格式**:
```json
{
    "server_id": 112233,
    "ts_sec": 1234567,
    "gtid": "uuid:1-100",
    "file": "mysql-bin.000003",
    "pos": 990,
    "event": 0,
    "row": 0,
    "snapshot": false
}
```

---

### 2.4 BinlogStreamingChangeEventSource 流式捕获逻辑

**路径**: `debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/BinlogStreamingChangeEventSource.java`

```java
public abstract class BinlogStreamingChangeEventSource<P extends BinlogPartition, O extends BinlogOffsetContext>
        implements StreamingChangeEventSource<P, O> {
    
    // 核心组件
    private final BinaryLogClient client;
    private final BinlogDatabaseSchema schema;
    private final BinlogConnectorConfig connectorConfig;
    private final EventDispatcher<P, TableId> eventDispatcher;
    private final EnumMap<EventType, BlockingConsumer<Event>> eventHandlers;
    
    // 核心方法
    void execute(ChangeEventSourceContext context, P partition, O offsetContext);
    
    // 事件处理方法
    protected void handleServerStop(...);           // STOP事件
    protected void handleServerHeartbeat(...);     // 心跳事件
    protected void handleRotateLogsEvent(...);      // 日志轮换
    protected void handleUpdateTableMetadata(...);  // 表元数据更新
    protected void handleQueryEvent(...);           // DDL语句处理
    protected void handleInsert(...);               // INSERT处理
    protected void handleUpdate(...);               // UPDATE处理
    protected void handleDelete(...);               // DELETE处理
}
```

#### 事件处理流程

1. **连接建立**: 
   - GTID模式: 使用过滤后的GTID集
   - 非GTID模式: 使用binlog文件名和位置

2. **事件注册**: 
   - `WRITE_ROWS`/`EXT_WRITE_ROWS` -> handleInsert
   - `UPDATE_ROWS`/`EXT_UPDATE_ROWS` -> handleUpdate  
   - `DELETE_ROWS`/`EXT_DELETE_ROWS` -> handleDelete
   - `QUERY` -> handleQueryEvent (DDL)
   - `TABLE_MAP` -> handleUpdateTableMetadata
   - `GTID` -> handleGtidEvent

3. **事务处理**:
   - BEGIN -> startNextTransaction
   - COMMIT -> commitTransaction
   - XID -> 事务完成

---

### 2.5 BinlogSnapshotChangeEventSource 快照逻辑

**路径**: `debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/BinlogSnapshotChangeEventSource.java`

```java
public abstract class BinlogSnapshotChangeEventSource<P extends BinlogPartition, O extends BinlogOffsetContext<?>>
        extends RelationalSnapshotChangeEventSource<P, O> {
    
    // 核心方法
    SnapshotContext<P, O> prepare(P partition, boolean onDemand);
    Set<TableId> getAllTableIds(...) throws Exception;
    void lockTablesForSchemaSnapshot(...);       // 表锁
    void releaseSchemaSnapshotLocks(...);       // 释放schema锁
    void releaseDataSnapshotLocks(...);         // 释放数据锁
    void determineSnapshotOffset(...);          // 确定偏移量
    void readTableStructure(...);              // 读取表结构
    SchemaChangeEvent getCreateTableEvent(...);
    Optional<String> getSnapshotSelect(...);    // 获取快照查询
    void preSnapshot();                          // 快照前处理
    void postSnapshot();                         // 快照后处理
}
```

#### 快照锁定策略

1. **全局锁 (Global Lock)**:
   - `FLUSH TABLES WITH READ LOCK`
   - 阻止所有写操作

2. **表级锁 (Table Lock)**:
   - `FLUSH TABLE <table> WITH READ LOCK`
   - 逐表锁定

3. **一致性快照事务**:
   - `START TRANSACTION WITH CONSISTENT SNAPSHOT`
   - 提供MVCC快照

---

## 3. MySQL特定实现

### 3.1 MySqlConnector 入口

**路径**: `debezium-connector-mysql/src/main/java/io/debezium/connector/mysql/MySqlConnector.java`

```java
public class MySqlConnector extends BinlogConnector<MySqlConnectorConfig> implements ConfigDescriptor {
    
    public MySqlConnector();
    
    String version();                    // 返回版本
    Class<? extends Task> taskClass();   // 返回任务类
    ConfigDef config();                  // 返回配置定义
    Map<String, ConfigValue> validateAllFields(Configuration config);
    
    // 实现父类抽象方法
    protected MySqlConnection createConnection(Configuration config, MySqlConnectorConfig connectorConfig);
    protected MySqlConnectorConfig createConnectorConfig(Configuration config);
}
```

---

### 3.2 MySqlConnectorConfig 特有配置

**路径**: `debezium-connector-mysql/src/main/java/io/debezium/connector/mysql/MySqlConnectorConfig.java`

#### 快照锁定模式 (SnapshotLockingMode)
```java
public enum SnapshotLockingMode implements EnumeratedValue {
    EXTENDED("extended"),                    // 整个快照期间阻塞写
    MINIMAL("minimal"),                       // 最小锁定(默认)
    MINIMAL_PERCONA("minimal_percona"),       // Percona备份锁
    MINIMAL_PERCONA_NO_TABLE_LOCKS("minimal_percona_no_table_locks"), // 无表锁
    NONE("none"),                             // 无锁(仅用于schema_only模式)
    CUSTOM("custom")                          // 自定义
}
```

#### SSL连接模式 (MySqlSecureConnectionMode)
```java
public enum MySqlSecureConnectionMode implements SecureConnectionMode {
    DISABLED("disabled"),        // 不加密
    PREFERRED("preferred"),      // 优先加密(默认)
    REQUIRED("required"),        // 必须加密
    VERIFY_CA("verify_ca"),      // 验证CA证书
    VERIFY_IDENTITY("verify_identity")  // 验证主机名
}
```

#### MySQL特有配置项
```java
public static final Field JDBC_DRIVER;       // JDBC驱动类
public static final Field JDBC_PROTOCOL;     // JDBC协议
public static final Field GTID_SOURCE_INCLUDES;  // GTID包含
public static final Field GTID_SOURCE_EXCLUDES;  // GTID排除
public static final Field SNAPSHOT_LOCKING_MODE; // 快照锁模式
public static final Field SSL_MODE;           // SSL模式
```

---

### 3.3 MySqlOffsetContext

**路径**: `debezium-connector-mysql/src/main/java/io/debezium/connector/mysql/MySqlOffsetContext.java`

```java
public class MySqlOffsetContext extends BinlogOffsetContext<SourceInfo> {
    
    // 初始化偏移上下文
    public static MySqlOffsetContext initial(MySqlConnectorConfig config);
    
    // 加载器 - 从Kafka Connect偏移恢复
    public static class Loader extends BinlogOffsetContext.Loader<MySqlOffsetContext> {
        MySqlOffsetContext load(Map<String, ?> offset);
    }
}
```

---

### 3.4 MySqlStreamingChangeEventSource

**路径**: `debezium-connector-mysql/src/main/java/io/debezium/connector/mysql/MySqlStreamingChangeEventSource.java`

```java
public class MySqlStreamingChangeEventSource extends BinlogStreamingChangeEventSource<MySqlPartition, MySqlOffsetContext> {
    
    // GTID处理
    protected void handleGtidEvent(MySqlPartition partition, MySqlOffsetContext offsetContext, 
                                    Event event, Predicate<String> gtidSourceFilter) {
        // 记录GTID
        // 根据过滤器决定是否跳过DML事件
    }
    
    // SQL查询记录
    protected void handleRecordingQuery(MySqlOffsetContext offsetContext, Event event) {
        // 记录原始SQL (需要binlog_rows_query_log_events=ON)
    }
    
    // 事件时间戳处理 (支持MySQL 8.0高精度)
    protected void setEventTimestamp(Event event, long eventTs) {
        if (isGtidModeEnabled() && MySQL 8.0.1+) {
            // 使用微秒级GTID事件时间戳
        }
    }
}
```

---

### 3.5 MySqlDatabaseSchema

**路径**: `debezium-connector-mysql/src/main/java/io/debezium/connector/mysql/MySqlDatabaseSchema.java`

```java
public class MySqlDatabaseSchema extends BinlogDatabaseSchema<MySqlPartition, MySqlOffsetContext, 
    MySqlValueConverters, MySqlDefaultValueConverter> {
    
    // 创建DDL解析器
    protected DdlParser createDdlParser(BinlogConnectorConfig connectorConfig, MySqlValueConverters valueConverter) {
        return new MySqlAntlrDdlParser(...);
    }
}
```

---

## 4. GTID支持详解

### 4.1 MySQL GTID结构

**格式**: `server_uuid:transaction_id`

**示例**: `3E11FA47-11CA-11D5-AE37-782BCB9D2F78:100`

### 4.2 MySqlGtidSet

```java
public class MySqlGtidSet implements GtidSet {
    // UUID -> UUIDSet映射 (按server_id排序)
    private final Map<String, UUIDSet> uuidSetsByServerId;
    
    // UUIDSet包含多个Interval (事务ID区间)
    public static class UUIDSet {
        private final String uuid;
        private final LinkedList<Interval> intervals;
    }
    
    // 核心方法
    boolean isContainedWithin(GtidSet other);  // 子集判断
    GtidSet with(GtidSet other);               // 合并
    GtidSet subtract(GtidSet other);           // 差集
    boolean contains(String gtid);              // 包含判断
    MySqlGtidSet retainAll(Predicate<String> sourceFilter);  // 过滤
}
```

### 4.3 GTID过滤流程

1. **启动时**:
   - 获取服务器已知GTID集
   - 获取已清除GTID集
   - 应用用户配置的包含/排除过滤器
   - 计算起始位置

2. **运行时**:
   - 每个GTID事件检查源过滤
   - 根据配置决定是否处理DML事件

---

## 5. 快照模式详解

| 模式 | 说明 | 使用场景 |
|------|------|----------|
| `initial` | 首次启动时完整快照 | 首次部署 |
| `always` | 每次启动都快照 | 定期重建 |
| `when_needed` | 需要时快照 | 增量CDC |
| `no_data` | 只快照schema | 只需schema变更 |
| `recovery` | 从损坏的schema恢复 | 故障恢复 |
| `never` | 不快照 | binlog包含完整历史 |
| `initial_only` | 只快照不流式 | 一次性导出 |
| `configuration_based` | 基于配置 | 自定义行为 |

---

## 6. 事件处理流程

```
Binlog Event -> EventDeserializer -> EventHandlers
                                          |
                    +---------------------+---------------------+
                    |                     |                     |
               TableMapEvent      QueryEvent(BEGIN/COMMIT/DDL)  RowsEvent
                    |                     |                     |
                    v                     v                     v
           assignTableNumber()    parseDdl()          handleChange()
                    |                     |                     |
                    v                     v                     v
           tableIdsByTableNumber    SchemaChange        dispatchDataChangeEvent
```

---

## 7. 关键文件路径

### Binlog模块
```
debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/
├── BinlogConnector.java
├── BinlogConnectorConfig.java
├── BinlogOffsetContext.java
├── BinlogSourceInfo.java
├── BinlogStreamingChangeEventSource.java
├── BinlogSnapshotChangeEventSource.java
├── BinlogDatabaseSchema.java
├── BinlogPartition.java
└── BinlogTaskContext.java
```

### MySQL模块
```
debezium-connector-mysql/src/main/java/io/debezium/connector/mysql/
├── MySqlConnector.java
├── MySqlConnectorConfig.java
├── MySqlOffsetContext.java
├── MySqlSourceInfo.java
├── MySqlStreamingChangeEventSource.java
├── MySqlSnapshotChangeEventSource.java
├── MySqlDatabaseSchema.java
├── MySqlPartition.java
├── MySqlTaskContext.java
├── MySqlChangeEventSourceFactory.java
└── gtid/
    └── MySqlGtidSet.java
```

---

## 8. 配置示例

### 8.1 基本配置

```properties
connector.class=io.debezium.connector.mysql.MySqlConnector
database.hostname=localhost
database.port=3306
database.user=debezium
database.password=secret
database.server.id=112233
database.server.name=my-mysql-server
database.include.list=mydb
table.include.list=mydb\\.orders,mydb\\.customers
```

### 8.2 GTID模式配置

```properties
database.server.name=my-mysql-server
gtid.source.includes=uuid1:1-100,uuid2:50-200
gtid.source.excludes=uuid3:*
snapshot.mode=initial
```

### 8.3 增量快照配置

```properties
snapshot.mode=when_needed
incremental.snapshot.allow.changes=true
```

---

## 9. 核心总结

| 特性 | 说明 |
|------|------|
| CDC技术 | MySQL Binlog |
| 架构模式 | Binlog模块 + MySQL特定实现 |
| 偏移量 | Binlog文件名+位置 或 GTID集 |
| 快照模式 | initial/always/when_needed/never等 |
| GTID支持 | 完整支持 |
| 事务支持 | 通过GTID或binlog position追踪 |
| DDL解析 | MySqlAntlrDdlParser |

---

## 10. 源码学习要点

### 10.1 MySqlConnectorTask 启动流程

1. **创建配置和上下文**: `MySqlConnectorConfig` + `MySqlTaskContext`
2. **获取偏移量**: `previousOffsets` 从Kafka Connect获取
3. **创建Schema**: `MySqlDatabaseSchema` 加载表结构
4. **验证binlog配置**: 检查binlog是否开启
5. **构建事件队列**: `ChangeEventQueue`
6. **创建EventDispatcher**: 分发数据变更事件
7. **创建BinaryLogClient**: 连接MySQL binlog
8. **创建Coordinator**: 协调快照和流式事件源
9. **启动**: `coordinator.start()`

### 10.2 BinlogStreamingChangeEventSource 执行流程

```java
execute(ChangeEventSourceContext context, P partition, O offsetContext) {
    // 1. 注册事件处理器
    eventHandlers.put(EventType.WRITE_ROWS, handleInsert);
    eventHandlers.put(EventType.UPDATE_ROWS, handleUpdate);
    eventHandlers.put(EventType.DELETE_ROWS, handleDelete);
    eventHandlers.put(EventType.QUERY, handleQueryEvent);
    eventHandlers.put(EventType.GTID, handleGtidEvent);
    // ...
    
    // 2. 配置连接模式
    if (isGtidModeEnabled) {
        // GTID模式：过滤GTID集
        client.setGtidSet(filteredGtidSet);
    } else {
        // 传统模式：binlog文件+位置
        client.setBinlogFilename(filename);
        client.setBinlogPosition(position);
    }
    
    // 3. 启动binlog客户端
    client.connect(timeout);
    
    // 4. 循环处理事件
    while (context.isRunning()) {
        // 处理binlog事件
    }
}
```

### 10.3 事件处理

- **TableMapEvent**: 更新表元数据
- **RowsEvent**: 解析行数据变化
- **QueryEvent**: DDL语句或事务边界(BEGIN/COMMIT)
- **GtidEvent**: GTID事务标识
- **RotateEvent**: binlog文件切换