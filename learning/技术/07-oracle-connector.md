# Debezium Oracle Connector 源码学习文档

## 目录
1. [概述](#1-概述)
2. [核心类架构](#2-核心类架构)
3. [ConnectorAdapter 适配器模式](#3-connectoradapter-适配器模式)
4. [SCN 偏移量结构](#4-scn-偏移量结构)
5. [LogMiner 工作原理](#5-logminer-工作原理)
6. [流式捕获实现](#6-流式捕获实现)
7. [关键配置解析](#7-关键配置解析)

---

## 1. 概述

Debezium Oracle Connector (`debezium-connector-oracle`) 用于捕获 Oracle 数据库的变更数据，支持多种捕获方式：

- **LogMiner** (默认): 使用 Oracle 原生 LogMiner 工具
- **LogMiner_Unbuffered**: 无缓冲的 LogMiner 模式
- **XStream**: 使用 Oracle XStream API
- **OLR**: OpenLogReplicator 适配器

---

## 2. 核心类架构

### 2.1 OracleConnector

**位置**: `io.debezium.connector.oracle.OracleConnector`

Oracle 连接器的入口类，继承自 `RelationalBaseSourceConnector`，负责：
- 任务类指定 (`OracleConnectorTask`)
- 配置定义与验证
- 连接测试

```java
public class OracleConnector extends RelationalBaseSourceConnector implements ConfigDescriptor {
    @Override
    public Class<? extends Task> taskClass() {
        return OracleConnectorTask.class;
    }
    
    @Override
    public void start(Map<String, String> props) {
        this.properties = Collections.unmodifiableMap(new HashMap<>(props));
    }
}
```

### 2.2 OracleConnectorTask

**位置**: `io.debezium.connector.oracle.OracleConnectorTask`

连接器的任务实现类，负责：
- 创建数据库连接
- 初始化 schema
- 构建 `ChangeEventSourceCoordinator` 协调器

```java
public class OracleConnectorTask extends BaseSourceTask<OraclePartition, OracleOffsetContext> {
    private volatile OracleConnection jdbcConnection;
    private volatile OracleDatabaseSchema schema;
    private ConnectorAdapter connectorAdapter;
    
    @Override
    public ChangeEventSourceCoordinator<OraclePartition, OracleOffsetContext> start(Configuration config) {
        connectorAdapter = connectorConfig.getConnectorAdapter();
        partitionProvider = new OraclePartition.Provider(connectorConfig);
        offsetContextLoader = connectorConfig.getAdapter().getOffsetContextLoader();
        
        // 构建 schema
        this.schema = new OracleDatabaseSchema(connectorConfig, valueConverters, ...);
        
        // 创建协调器
        ChangeEventSourceCoordinator<OraclePartition, OracleOffsetContext> coordinator = 
            new ChangeEventSourceCoordinator<>(...);
        
        coordinator.start(taskContext, this.queue, metadataProvider);
        return coordinator;
    }
}
```

### 2.3 OracleConnectorConfig

**位置**: `io.debezium.connector.oracle.OracleConnectorConfig`

连接器配置类，包含所有配置字段和枚举定义：

#### 关键配置字段

| 字段 | 说明 |
|------|------|
| `CONNECTOR_ADAPTER` | 适配器类型 (LOG_MINER, LOG_MINER_UNBUFFERED, XSTREAM, OLR) |
| `LOG_MINING_STRATEGY` | LogMiner 策略 (ONLINE_CATALOG, CATALOG_IN_REDO, DICTIONARY_FROM_FILE, HYBRID) |
| `LOG_MINING_BATCH_SIZE_*` | LogMiner 批次大小配置 |
| `LOG_MINING_BUFFER_TYPE` | 缓冲类型 (memory, infinispan_*, ehcache) |
| `PDB_NAME` | PDB 数据库名称 |
| `XSTREAM_SERVER_NAME` | XStream 服务器名称 |

#### ConnectorAdapter 枚举

```java
public enum ConnectorAdapter implements EnumeratedValue {
    XSTREAM("XStream") {
        @Override
        public StreamingAdapter getInstance(OracleConnectorConfig connectorConfig) {
            return new XStreamAdapter(connectorConfig);
        }
    },
    LOG_MINER("LogMiner") {
        @Override
        public StreamingAdapter getInstance(OracleConnectorConfig connectorConfig) {
            return new BufferedLogMinerAdapter(connectorConfig);
        }
    },
    LOG_MINER_UNBUFFERED("LogMiner_Unbuffered") {
        @Override
        public StreamingAdapter getInstance(OracleConnectorConfig connectorConfig) {
            return new UnbufferedLogMinerAdapter(connectorConfig);
        }
    },
    OLR("OLR") {
        @Override
        public StreamingAdapter getInstance(OracleConnectorConfig connectorConfig) {
            return new OpenLogReplicatorAdapter(connectorConfig);
        }
    };
}
```

### 2.4 OracleOffsetContext

**位置**: `io.debezium.connector.oracle.OracleOffsetContext`

偏移量上下文，继承自 `CommonOffsetContext<SourceInfo>`，负责存储和管理偏移信息：

```java
public class OracleOffsetContext extends CommonOffsetContext<SourceInfo> {
    // 关键字段
    private final Scn snapshotScn;           // 快照 SCN
    private Map<String, Scn> snapshotPendingTransactions;  // 快照时进行中的事务
    
    @Override
    public Map<String, ?> getOffset() {
        final Map<String, Object> result = new HashMap<>();
        
        if (sourceInfo.getLcrPosition() != null) {
            // XStream 模式
            result.put(SourceInfo.LCR_POSITION_KEY, sourceInfo.getLcrPosition());
        }
        else {
            // LogMiner 模式
            if (sourceInfo.getScn() != null) {
                result.put(SourceInfo.SCN_KEY, sourceInfo.getScn().toString());
            }
            if (sourceInfo.getScnIndex() != null) {
                result.put(SourceInfo.SCN_INDEX_KEY, sourceInfo.getScnIndex());
            }
        }
        
        // 存储 commit SCN
        if (sourceInfo.getCommitScn() != null) {
            sourceInfo.getCommitScn().store(result);
        }
        
        return result;
    }
}
```

### 2.5 OracleDatabaseSchema

**位置**: `io.debezium.connector.oracle.OracleDatabaseSchema`

数据库模式管理类，继承自 `HistorizedRelationalDatabaseSchema`：

```java
public class OracleDatabaseSchema extends HistorizedRelationalDatabaseSchema {
    private final LRUCacheMap<Long, TableId> objectIdToTableId;  // Object ID -> TableId 缓存
    private final Map<TableId, List<Column>> lobColumnsByTableId; // LOB 列缓存
    
    // 通过 Object ID 获取 TableId (用于 LogMiner 事件解析)
    public TableId getTableIdByObjectId(Long objectId, Long dataObjectId) {
        // 使用缓存加速查询
        TableId cachedTableId = objectIdToTableId.get(objectId);
        if (cachedTableId == null) {
            cachedTableId = tableObjectIdToTableId(objectId, dataObjectId);
            objectIdToTableId.put(objectId, cachedTableId);
        }
        return cachedTableId;
    }
}
```

---

## 3. ConnectorAdapter 适配器模式

### 3.1 接口定义

**位置**: `io.debezium.connector.oracle.StreamingAdapter`

```java
public interface StreamingAdapter<T extends AbstractOracleStreamingChangeEventSourceMetrics> {
    String getType();
    
    HistoryRecordComparator getHistoryRecordComparator();
    
    OffsetContext.Loader<OracleOffsetContext> getOffsetContextLoader();
    
    StreamingChangeEventSource<OraclePartition, OracleOffsetContext> getSource(...);
    
    T getStreamingMetrics(...);
    
    TableNameCaseSensitivity getTableNameCaseSensitivity(OracleConnection connection);
    
    OracleOffsetContext determineSnapshotOffset(...);
}
```

### 3.2 适配器实现类

#### 3.2.1 BufferedLogMinerAdapter

用于带缓冲的 LogMiner 捕获：

```java
public class BufferedLogMinerAdapter extends AbstractLogMinerStreamingAdapter {
    public static final String TYPE = "logminer";
    
    @Override
    public OffsetContext.Loader<OracleOffsetContext> getOffsetContextLoader() {
        return new BufferedLogMinerOracleOffsetContextLoader(connectorConfig);
    }
    
    @Override
    public StreamingChangeEventSource<OraclePartition, OracleOffsetContext> getSource(...) {
        return new BufferedLogMinerStreamingChangeEventSource(...);
    }
}
```

#### 3.2.2 UnbufferedLogMinerAdapter

无缓冲 LogMiner，使用 `COMMITTED_DATA_ONLY` 模式：

```java
@Incubating
public class UnbufferedLogMinerAdapter extends AbstractLogMinerStreamingAdapter {
    public static final String TYPE = "logminer_unbuffered";
    
    @Override
    public OffsetContext.Loader<OracleOffsetContext> getOffsetContextLoader() {
        return new UnbufferedLogMinerOracleOffsetContextLoader(connectorConfig);
    }
    
    @Override
    public StreamingChangeEventSource<OraclePartition, OracleOffsetContext> getSource(...) {
        return new UnbufferedLogMinerStreamingChangeEventSource(...);
    }
}
```

#### 3.2.3 XStreamAdapter

Oracle XStream 适配器 (基于 XStream API)

#### 3.2.4 OpenLogReplicatorAdapter

OpenLogReplicator 适配器 (外部项目)

---

## 4. SCN 偏移量结构

### 4.1 Scn 类

**位置**: `io.debezium.connector.oracle.Scn`

Oracle System Change Number 实现，支持 long 和 BigInteger 两种表示：

```java
public class Scn implements Comparable<Scn> {
    public static final Scn NULL = new Scn(0L, null, true);
    public static final Scn ONE = new Scn(1L, null);
    
    private final long longValue;
    private final BigInteger bigIntegerValue;
    private final boolean empty;
    
    public static Scn valueOf(String value) {
        return new Scn(new BigInteger(value));
    }
    
    public static Scn valueOf(long value) {
        return new Scn(value, null);
    }
    
    public long longValue() {
        return bigIntegerValue != null ? bigIntegerValue.longValue() : longValue;
    }
}
```

### 4.2 CommitScn 类

**位置**: `io.debezium.connector.oracle.CommitScn`

用于处理 Oracle RAC 环境的提交 SCN，包含多个 redo thread 的提交信息：

```java
public class CommitScn implements Comparable<Scn> {
    public static final String ROLLBACK_SEGMENT_ID_KEY = "rs_id";
    public static final String SQL_SEQUENCE_NUMBER_KEY = "ssn";
    public static final String REDO_THREAD_KEY = "redo_thread";
    
    private final Map<Integer, RedoThreadCommitScn> redoThreadCommitScns;
    
    // 获取所有 redo thread 中的最小提交 SCN
    public Scn getMinCommittedScn() {
        return redoThreadCommitScns.values().stream()
            .map(RedoThreadCommitScn::getCommitScn)
            .min(Scn::compareTo)
            .orElse(Scn.NULL);
    }
    
    // 检查事件 SCN 是否已处理
    public boolean hasEventScnBeenHandled(LogMinerEventRow row) {
        return hasBeenHandled(row.getThread(), row.getScn(), row.getTransactionId());
    }
}
```

### 4.3 RedoThreadCommitScn 内部类

表示单个 redo thread 的提交 SCN：

```java
public static class RedoThreadCommitScn {
    private final int thread;        // Redo thread 编号
    private Scn commitScn;          // 提交 SCN
    private Set<String> txIds;       // 已提交的事务 ID 集合
    
    public String getFormattedString() {
        return commitScn.toString() + ":" + thread + ":" + Strings.join("-", txIds);
    }
}
```

### 4.4 SourceInfo

**位置**: `io.debezium.connector.oracle.SourceInfo`

存储源信息的关键字段：

```java
public class SourceInfo extends BaseSourceInfo {
    public static final String TXID_KEY = "txId";
    public static final String TXSEQ_KEY = "txSeq";
    public static final String SCN_KEY = "scn";
    public static final String COMMIT_SCN_KEY = "commit_scn";
    public static final String LCR_POSITION_KEY = "lcr_position";
    
    private Scn scn;              // 当前 SCN
    private CommitScn commitScn;  // 提交 SCN (LogMiner)
    private String lcrPosition;   // LCR 位置 (XStream)
    private Long scnIndex;        // SCN 索引 (OLR)
    
    private String transactionId;
    private Long transactionSequence;
    private Integer redoThread;
    private String rsId;          // 回滚段 ID
    private long ssn;              // SQL 序列号
}
```

### 4.5 偏移量格式示例

**LogMiner 模式 (非 RAC)**:
```json
{
  "scn": "1234567890",
  "commit_scn": "1234567890:1:tx1-tx2",
  "txId": "xxx.xxx1234",
  "txSeq": 1
}
```

**LogMiner 模式 (RAC)**:
```json
{
  "scn": "1234567890",
  "commit_scn": "1234567890:1:tx1-tx2,1234567890:2:tx3",
  "txId": "xxx.xxx1234"
}
```

**XStream 模式**:
```json
{
  "lcr_position": "..."
}
```

---

## 5. LogMiner 工作原理

### 5.1 概述

LogMiner 是 Oracle 提供的一个分析 redo log 和 archive log 的工具，Debezium 通过 JDBC 接口调用 LogMiner 来获取变更数据。

### 5.2 LogMiner 查询

核心查询通过 `LogMinerQueryBuilder` 接口构建：

```java
public interface LogMinerQueryBuilder {
    String getQuery();
}
```

### 5.3 LogMiner 会话管理

**位置**: `io.debezium.connector.oracle.logminer.LogMinerSessionContext`

```java
public class LogMinerSessionContext {
    // 设置 LogMiner 会话参数
    public void initialize(OracleConnection connection, Scn startScn) {
        // 构建 LogMiner 会话
        // 包括:
        // - 添加 redo log 文件
        // - 设置时间范围
        // - 设置挖掘策略
    }
}
```

### 5.4 挖掘策略

OracleConnectorConfig 中定义了多种 LogMiner 挖掘策略：

```java
public enum LogMiningStrategy {
    // 使用在线目录的数据字典，性能快但不捕获 DDL
    ONLINE_CATALOG("online_catalog"),
    
    // 数据字典加载到 redo log 文件，捕获 DDL 但有延迟
    CATALOG_IN_REDO("redo_log_catalog"),
    
    // 从字典文件加载
    DICTIONARY_FROM_FILE("dictionary_from_file"),
    
    // 混合策略
    HYBRID("hybrid");
}
```

### 5.5 批次处理

LogMiner 按 SCN 批次进行挖掘：

```java
// LogMiner 批次大小配置
LOG_MINING_BATCH_SIZE_MIN = 1_000;
LOG_MINING_BATCH_SIZE_DEFAULT = 20_000;
LOG_MINING_BATCH_SIZE_MAX = 100_000;

// 动态调整批次
public void adjustBatchSize(boolean dataAvailable) {
    if (dataAvailable) {
        currentBatchSize = Math.min(currentBatchSize + batchIncrement, maxBatchSize);
    } else {
        currentBatchSize = Math.max(currentBatchSize - batchIncrement, minBatchSize);
    }
}
```

### 5.6 缓冲机制

#### 5.6.1 Buffered LogMiner (默认)

使用内存或持久化缓冲存储事务：

```java
public class LogMinerTransactionCache {
    // 事务缓冲
    // - transactions: Map<TransactionId, Transaction>
    // - processedTransactions: Set<String>
    // - schemaChanges: List<SchemaChangeEvent>
}
```

缓冲类型：
- `memory`: JVM 堆内存
- `infinispan_embedded`: 嵌入式 Infinispan
- `infinispan_remote`: 远程 Infinispan 集群
- `ehcache`: Ehcache 缓冲

#### 5.6.2 Unbuffered LogMiner

使用 `COMMITTED_DATA_ONLY` 模式，不缓冲未提交事务：

```java
// UnbufferedLogMinerStreamingChangeEventSource
// 特点:
// - 不需要大型事务缓冲
// - 使用 Oracle COMMITTED_DATA_ONLY 选项
// - 适用于大事务场景
```

### 5.7 事务边界处理

```java
public class TransactionCommitConsumer {
    // 处理事务提交
    public void consumeCommit(LogMinerEventRow row, OracleOffsetContext offset) {
        // 记录提交 SCN
        offset.getCommitScn().recordCommit(row);
        
        // 发送事务中的所有事件
        sendTransactionEvents();
    }
}
```

---

## 6. 流式捕获实现

### 6.1 抽象基类

**位置**: `io.debezium.connector.oracle.logminer.AbstractLogMinerStreamingChangeEventSource`

```java
public abstract class AbstractLogMinerStreamingChangeEventSource 
        implements StreamingChangeEventSource<OraclePartition, OracleOffsetContext> {
    
    private final LogFileCollector logCollector;
    private final LogMinerSessionContext sessionContext;
    private final LogMinerDmlParser dmlParser;
    
    @Override
    public void execute(ChangeEventSourceContext context, ...) throws InterruptedException {
        // 1. 准备 JDBC 连接
        prepareJdbcConnection(false);
        
        // 2. 检查数据库和表状态
        checkDatabaseAndTableState();
        
        // 3. 获取日志文件
        currentLogFiles = logCollector.getLogFiles();
        
        // 4. 计算起始 SCN
        Scn startScn = computeStartScnForFirstMiningSession(...);
        
        // 5. 循环挖掘
        while (context.isRunning()) {
            // 设置 LogMiner 会话
            sessionContext.initialize(jdbcConnection, currentScn, endScn);
            
            // 查询 LogMiner
            ResultSet rs = executeQuery(query);
            
            // 处理结果
            while (rs.next()) {
                processRow(rs);
            }
            
            // 调整批次
            adjustBatchSize();
        }
    }
}
```

### 6.2 具体实现

#### BufferedLogMinerStreamingChangeEventSource

带缓冲的实现，支持事务缓冲。

#### UnbufferedLogMinerStreamingChangeEventSource

无缓冲实现，使用连续挖掘模式。

### 6.3 XStream 实现

**位置**: `io.debezium.connector.oracle.xstream.XstreamStreamingChangeEventSource`

使用 Oracle XStream API 进行流式捕获。

### 6.4 OpenLogReplicator 实现

**位置**: `io.debezium.connector.oracle.olr.OpenLogReplicatorStreamingChangeEventSource`

使用外部 OpenLogReplicator 项目进行捕获。

---

## 7. 关键配置解析

### 7.1 数据库连接配置

```java
// 基本配置
HOSTNAME, PORT (默认 1528), DATABASE_NAME, USER, PASSWORD

// PDB 配置
PDB_NAME  // 可插拔数据库名称

// XStream 配置  
XSTREAM_SERVER_NAME  // XStream 出站服务器名称

// OLR 配置
OLR_SOURCE, OLR_HOST, OLR_PORT  // OpenLogReplicator 配置
```

### 7.2 LogMiner 优化配置

```java
// 批次大小
log.mining.batch.size.min      // 最小批次 (默认 1,000)
log.mining.batch.size.default // 默认批次 (默认 20,000)
log.mining.batch.size.max     // 最大批次 (默认 100,000)
log.mining.batch.size.increment // 增量调整 (默认 20,000)

// 睡眠时间
log.mining.sleep.time.min.ms     // 最小睡眠 (默认 1,000ms)
log.mining.sleep.time.default.ms // 默认睡眠 (默认 1,000ms)
log.mining.sleep.time.max.ms     // 最大睡眠 (默认 3,000ms)

// 事务保留
log.mining.transaction.retention.ms  // 长事务保留时间

// 缓冲类型
log.mining.buffer.type  // memory/infinispan_*/ehcache

// 归档日志模式
log.mining.archive.log.only.mode  // 仅归档日志模式
```

### 7.3 过滤配置

```java
// 用户过滤
log.mining.username.include.list  // 包含用户列表
log.mining.username.exclude.list  // 排除用户列表

// 客户端 ID 过滤
log.mining.clientid.include.list
log.mining.clientid.exclude.list

// 查询过滤模式
log.mining.query.filter.mode  // none/in/regex
```

---

## 总结

Debezium Oracle Connector 采用了适配器模式来支持多种捕获方式：

1. **BufferedLogMinerAdapter**: 默认适配器，使用缓冲机制处理事务
2. **UnbufferedLogMinerAdapter**: 无缓冲模式，适用于大事务场景
3. **XStreamAdapter**: Oracle XStream API 集成
4. **OpenLogReplicatorAdapter**: 外部 OpenLogReplicator 集成

核心偏移量使用 SCN (System Change Number) 作为唯一标识，在 RAC 环境下使用 CommitScn 来追踪多个 redo thread 的提交状态。

LogMiner 通过 JDBC 接口查询 V$LOGMNR_CONTENTS 视图获取变更数据，并根据配置使用不同的数据字典策略。
