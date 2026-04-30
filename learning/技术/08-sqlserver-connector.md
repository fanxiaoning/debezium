# Debezium SQL Server 连接器源码学习

## 目录

1. [概述](#概述)
2. [核心类结构](#核心类结构)
3. [CDC 技术原理](#cdc-技术原理)
4. [LSN 偏移量结构](#lsn-偏移量结构)
5. [事务边界处理](#事务边界处理)
6. [关键流程分析](#关键流程分析)

---

## 概述

Debezium SQL Server 连接器 (`debezium-connector-sqlserver`) 利用 SQL Server 的 Change Data Capture (CDC) 功能来捕获数据库中的数据变更事件。该连接器支持：
- 全量快照（Initial Snapshot）
- 增量快照（Incremental Snapshot）
- 事务日志流式读取
- 事务边界追踪

---

## 核心类结构

### 1. SqlServerConnector

**文件**: `debezium-connector-sqlserver/src/main/java/io/debezium/connector/sqlserver/SqlServerConnector.java`

```java
@SupportsMultiTask
public class SqlServerConnector extends RelationalBaseSourceConnector implements ConfigDescriptor {
    private Map<String, String> properties;
    
    @Override
    public void start(Map<String, String> props) {
        this.properties = Collections.unmodifiableMap(new HashMap<>(props));
    }
    
    @Override
    public Class<? extends Task> taskClass() {
        return SqlServerConnectorTask.class;
    }
    
    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        // 支持多任务模式，每个数据库一个任务
        // 通过轮询方式分配数据库到不同任务
    }
}
```

**主要职责**:
- 验证连接配置
- 分配数据库到不同任务
- 支持多任务并行处理多个数据库

### 2. SqlServerConnectorTask

**文件**: `debezium-connector-sqlserver/src/main/java/io/debezium/connector/sqlserver/SqlServerConnectorTask.java`

```java
public class SqlServerConnectorTask extends BaseSourceTask<SqlServerPartition, SqlServerOffsetContext> {
    
    private volatile SqlServerTaskContext taskContext;
    private volatile ChangeEventQueue<DataChangeEvent> queue;
    private volatile SqlServerConnection dataConnection;
    private volatile SqlServerConnection metadataConnection;
    private volatile SqlServerErrorHandler errorHandler;
    private volatile SqlServerDatabaseSchema schema;
    private SqlServerConnectorConfig connectorConfig;
    
    @Override
    public ChangeEventSourceCoordinator<SqlServerPartition, SqlServerOffsetContext> start(Configuration config) {
        // 1. 配置连接参数
        // 2. 创建数据库连接（数据连接 + 元数据连接）
        // 3. 初始化数据库模式
        // 4. 加载之前的偏移量
        // 5. 创建事件分发器
        // 6. 创建协调器
    }
}
```

**主要职责**:
- 初始化数据库连接（两个连接：数据连接用于读取变更数据，元数据连接用于获取模式信息）
- 初始化数据库模式（Schema）
- 创建 CDC 事件源协调器

### 3. SqlServerConnectorConfig

**文件**: `debezium-connector-sqlserver/src/main/java/io/debezium/connector/sqlserver/SqlServerConnectorConfig.java`

```java
public class SqlServerConnectorConfig extends HistorizedRelationalDatabaseConnectorConfig {
    
    // 快照模式
    public enum SnapshotMode {
        ALWAYS,           // 每次启动都执行快照
        INITIAL,          // 首次启动时执行快照
        INITIAL_ONLY,     // 仅执行快照，不进入流式模式
        NO_DATA,          // 仅快照模式，不包含数据
        RECOVERY,         // 恢复模式
        WHEN_NEEDED,      // 按需快照
        CONFIGURATION_BASED,
        CUSTOM
    }
    
    // 快照隔离级别
    public enum SnapshotIsolationMode {
        EXCLUSIVE,        // 排他锁 (TABLOCKX)
        SNAPSHOT,         // SNAPSHOT 隔离级别
        REPEATABLE_READ, // 可重复读
        READ_COMMITTED,   // 读已提交
        READ_UNCOMMITTED  // 读未提交
    }
    
    // 数据查询模式
    public enum DataQueryMode {
        FUNCTION,         // 通过 cdc.fn_cdc_get_all_changes_* 函数查询
        DIRECT            // 直接查询 CDC 变更表
    }
    
    // 关键配置
    public static final Field DATABASE_NAMES = ...;      // 要捕获的数据库列表
    public static final Field SNAPSHOT_MODE = ...;       // 快照模式
    public static final Field SNAPSHOT_ISOLATION_MODE = ...;
    public static final Field DATA_QUERY_MODE = ...;
    public static final Field MAX_TRANSACTIONS_PER_ITERATION = ...;  // 每次迭代处理的最大事务数
    public static final Field STREAMING_FETCH_SIZE = ...;            // 流式读取批次大小
}
```

---

## CDC 技术原理

### SQL Server CDC 架构

```
+----------------+     +------------------+     +------------------+
| Source Table   | --> | CDC Capture      | --> | Change Table     |
| (业务表)       |     | (捕获进程)        |     | (变更表)          |
+----------------+     +------------------+     +------------------+
                                                        |
                                                        v
                                              +------------------+
                                              | Debezium Connector|
                                              +------------------+
                                                        |
                                                        v
                                              +------------------+
                                              | Kafka Connect    |
                                              +------------------+
```

### CDC 核心表结构

SQL Server CDC 使用以下系统表：
- `cdc.change_tables`: 记录所有启用 CDC 的表
- `cdc.captured_columns`: 记录被捕获的列
- `cdc.fn_cdc_get_all_changes_<capture_instance>`: 获取变更的函数
- `cdc.fn_cdc_get_net_changes_<capture_instance>`: 获取净变更的函数

### Change Table 变更记录结构

```java
// SqlServerChangeTable.java
public class SqlServerChangeTable extends ChangeTable {
    private final Lsn startLsn;      // 变更表起始 LSN
    private Lsn stopLsn;              // 变更表结束 LSN（schema 变更时设置）
    private final List<String> capturedColumns;  // 被捕获的列
}
```

---

## LSN 偏移量结构

### 1. Lsn 类

**文件**: `debezium-connector-sqlserver/src/main/java/io/debezium/connector/sqlserver/Lsn.java`

```java
public class Lsn implements Comparable<Lsn>, Nullable {
    public static final Lsn NULL = new Lsn(null);   // 无效 LSN
    public static final Lsn ZERO = valueOf(new byte[10]);  // 零 LSN
    
    private final byte[] binary;   // 10 字节的二进制表示
    
    // LSN 格式: 前 4 字节 + 后 6 字节，用冒号分隔
    // 例如: 00000000:00000000:00000000:00000000 -> 0000000000000000000000000000000000000000
    
    @Override
    public int compareTo(Lsn o) {
        // 按字节比较，支持 LSN 排序
    }
    
    public boolean isBetween(Lsn from, Lsn to) {
        // 判断 LSN 是否在区间内
    }
}
```

**LSN 结构说明**:
- SQL Server LSN 是 10 字节的值
- 格式化为 16 进制字符串后每 4 字节用冒号分隔
- 用途：标识事务日志中的唯一位置

### 2. TxLogPosition 类

**文件**: `debezium-connector-sqlserver/src/main/java/io/debezium/connector/sqlserver/TxLogPosition.java`

```java
public class TxLogPosition implements Nullable, Comparable<TxLogPosition> {
    public static final TxLogPosition NULL = new TxLogPosition(null, null, 0);
    
    private final Lsn commitLsn;    // 事务提交时的 LSN
    private final Lsn inTxLsn;      // 事务内变更的序列号
    private int operation;          // 操作类型
    
    @Override
    public int compareTo(TxLogPosition o) {
        // 先比较 commitLsn，再比较 inTxLsn
        final int comparison = commitLsn.compareTo(o.getCommitLsn());
        return comparison == 0 ? inTxLsn.compareTo(o.inTxLsn) : comparison;
    }
}
```

### 3. SourceInfo 源信息

**文件**: `debezium-connector-sqlserver/src/main/java/io/debezium/connector/sqlserver/SourceInfo.java`

```java
public class SourceInfo extends BaseSourceInfo {
    public static final String CHANGE_LSN_KEY = "change_lsn";    // 变更 LSN
    public static final String COMMIT_LSN_KEY = "commit_lsn";    // 提交 LSN
    public static final String EVENT_SERIAL_NO_KEY = "event_serial_no";  // 事务内事件序号
    
    private Lsn changeLsn;    // 变更在事务日志中的位置
    private Lsn commitLsn;     // 事务提交时的 LSN
    private Long eventSerialNo;  // 同一事务内的顺序号
    private Instant sourceTime;  // 变更发生时间
    private TableId tableId;     // 源表 ID
}
```

### 4. SqlServerOffsetContext 偏移量上下文

**文件**: `debezium-connector-sqlserver/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java`

```java
public class SqlServerOffsetContext extends CommonOffsetContext<SourceInfo> {
    private long eventSerialNo;  // 事务内事件序号
    
    @Override
    public Map<String, ?> getOffset() {
        Map<String, Object> offset = new HashMap<>();
        if (getSnapshot().isPresent()) {
            offset.put(AbstractSourceInfo.SNAPSHOT_KEY, getSnapshot().get().toString());
            offset.put(SNAPSHOT_COMPLETED_KEY, snapshotCompleted);
        }
        offset.put(SourceInfo.COMMIT_LSN_KEY, sourceInfo.getCommitLsn().toString());
        offset.put(SourceInfo.CHANGE_LSN_KEY, sourceInfo.getChangeLsn() == null ? null : sourceInfo.getChangeLsn().toString());
        offset.put(SourceInfo.EVENT_SERIAL_NO_KEY, eventSerialNo);
        return offset;
    }
    
    public void setChangePosition(TxLogPosition position, int eventCount) {
        if (getChangePosition().equals(position)) {
            eventSerialNo += eventCount;  // 同一事务内递增
        }
        else {
            eventSerialNo = eventCount;   // 新事务，重置序号
        }
    }
}
```

### 偏移量存储结构

```json
{
    "commit_lsn": "00000000:00000000:00000000:00000001",
    "change_lsn": "00000000:00000000:00000000:00000001",
    "event_serial_no": 1
}
```

---

## 事务边界处理

### 1. 事务边界识别

在 `SqlServerStreamingChangeEventSource` 中，事务边界通过以下方式识别：

```java
// SqlServerStreamingChangeEventSource.java
public boolean executeIteration(...) {
    // 主循环处理所有 change table
    for (;;) {
        SqlServerChangeTablePointer tableWithSmallestLsn = ...;
        
        // 判断是否为新事务
        if (tableWithSmallestLsn.isNewTransaction()) {
            // 处理事务边界
            changesStoppedBeingMonotonic.set(false);
        }
        
        // 处理同一事务内的事件序号
        if (tableWithSmallestLsn.getChangePosition().compareTo(lastProcessedPositionOnStart) == 0
                && eventSerialNoInInitialTx <= lastProcessedEventSerialNoOnStart) {
            // 跳过同一事务内已处理的事件
            continue;
        }
    }
}
```

### 2. 事务结束检测

```java
// SqlServerStreamingChangeEventSource.java
private void endTransaction(SqlServerPartition partition, Instant sourceTime) {
    if (endTransactionTimer != null && endTransactionTimer.hasElapsed() 
            && metadataConnection.didTransactionEnd()) {
        // 发送事务结束事件
        dispatcher.dispatchTransactionCommittedEvent(partition, getOffsetContext(), sourceTime);
    }
}
```

### 3. 事务内事件顺序

同一个事务内的多个事件通过 `eventSerialNo` 来区分：

```java
// UPDATE 操作由两个连续事件组成
if (operation == SqlServerChangeRecordEmitter.OP_UPDATE_BEFORE) {
    if (!tableWithSmallestLsn.next() || tableWithSmallestLsn.getOperation() != SqlServerChangeRecordEmitter.OP_UPDATE_AFTER) {
        throw new IllegalStateException("UPDATE before event not followed by after event");
    }
    eventCount = 2;
}
```

---

## 关键流程分析

### 1. 流式读取流程

```java
// SqlServerStreamingChangeEventSource.executeIteration()
public boolean executeIteration(ChangeEventSourceContext context, 
        SqlServerPartition partition, SqlServerOffsetContext offsetContext) {
    
    // 1. 获取目标 LSN
    final Lsn toLsn = getToLsn(dataConnection, databaseName, 
            lastProcessedPosition, maxTransactionsPerIteration);
    
    // 2. 检查新的 change table（可能因 schema 变更创建）
    if (!dataConnection.getNewChangeTables(databaseName, fromLsn, toLsn).isEmpty()) {
        // 处理 schema 变更
    }
    
    // 3. 为每个 change table 创建指针
    SqlServerChangeTablePointer[] changeTables = new SqlServerChangeTablePointer[tables.length];
    for (int i = 0; i < tables.length; i++) {
        changeTables[i] = new SqlServerChangeTablePointer(tables[i], dataConnection, 
                fromLsn, toLsn, connectorConfig.getStreamingFetchSize());
        changeTables[i].next();
    }
    
    // 4. 归并排序：从所有 change table 中按 LSN 顺序读取
    for (;;) {
        // 找到 LSN 最小的 change table
        for (SqlServerChangeTablePointer changeTable : changeTables) {
            if (changeTable.compareTo(tableWithSmallestLsn) < 0) {
                tableWithSmallestLsn = changeTable;
            }
        }
        
        // 处理变更事件
        dispatcher.dispatchDataChangeEvent(...);
    }
}
```

### 2. Schema 变更检测

```java
// 同一个源表可能有多个 capture instance（schema 变更后创建新表）
for (List<SqlServerChangeTable> captures : includeListChangeTables.values()) {
    if (captures.size() > 1) {
        // 设置旧表的 stop LSN
        currentTable.setStopLsn(futureTable.getStartLsn());
        // 切换到新表
    }
}

// 当 LSN 达到 schema 变更点时
if (tableWithSmallestLsn.getChangePosition().getCommitLsn()
        .compareTo(schemaChangeCheckpoints.peek().getStartLsn()) >= 0) {
    migrateTable(partition, schemaChangeCheckpoints, offsetContext);
}
```

### 3. 快照偏移量确定

```java
// SqlServerSnapshotChangeEventSource.determineSnapshotOffset()
protected void determineSnapshotOffset(RelationalSnapshotContext ctx,
        SqlServerOffsetContext previousOffset) throws Exception {
    
    ctx.offset = new SqlServerOffsetContext(
            connectorConfig,
            TxLogPosition.valueOf(jdbcConnection.getMaxLsn(ctx.partition.getDatabaseName())),
            null,
            false);
}
```

---

## 核心类文件清单

| 类名 | 文件路径 |
|------|----------|
| SqlServerConnector | `.../SqlServerConnector.java` |
| SqlServerConnectorTask | `.../SqlServerConnectorTask.java` |
| SqlServerConnectorConfig | `.../SqlServerConnectorConfig.java` |
| SqlServerOffsetContext | `.../SqlServerOffsetContext.java` |
| SqlServerDatabaseSchema | `.../SqlServerDatabaseSchema.java` |
| SqlServerStreamingChangeEventSource | `.../SqlServerStreamingChangeEventSource.java` |
| SqlServerSnapshotChangeEventSource | `.../SqlServerSnapshotChangeEventSource.java` |
| Lsn | `.../Lsn.java` |
| TxLogPosition | `.../TxLogPosition.java` |
| SourceInfo | `.../SourceInfo.java` |
| SqlServerChangeTable | `.../SqlServerChangeTable.java` |
| SqlServerChangeTablePointer | `.../SqlServerChangeTablePointer.java` |
| SqlServerConnection | `.../SqlServerConnection.java` |

---

## 总结

1. **CDC 原理**: SQL Server CDC 通过创建变更表和捕获函数，将源表的 DML 操作记录到变更表中。Debezium 通过查询这些变更表来获取数据变更。

2. **LSN 偏移量**: 使用 10 字节的 LSN 来标识事务日志中的位置，包含 `commit_lsn`（事务提交位置）和 `change_lsn`（事务内变更位置）两个关键信息。

3. **事务边界**: 通过 `commit_lsn` 的变化来识别事务边界，同一事务内的多条变更通过 `event_serial_no` 来区分顺序。

4. **Schema 变更**: 当源表发生 schema 变更时，CDC 会创建新的 capture instance，连接器通过比较 start LSN 来检测并处理 schema 变更。
