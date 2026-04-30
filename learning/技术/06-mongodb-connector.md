# Debezium MongoDB Connector 源码学习文档

## 目录
1. [概述](#1-概述)
2. [核心类架构](#2-核心类架构)
3. [Partition与Replica Set架构](#3-partition与replica-set架构)
4. [Change Streams捕获机制](#4-change-streams捕获机制)
5. [Offset管理(Resume Token)](#5-offset管理resume-token)
6. [Snapshot机制](#6-snapshot机制)
7. [核心配置项](#7-核心配置项)

---

## 1. 概述

Debezium MongoDB Connector 通过 MongoDB 的 Change Streams 功能捕获数据库变更事件。相比传统的 oplog 方式，Change Streams 提供了更可靠、更易用的方式来监听数据变更。

**关键特性:**
- 支持 Replica Set 和 Sharded Cluster
- 支持全量快照(Initial Snapshot)
- 支持增量快照(Incremental Snapshot)
- 支持断点续传(Resume Token)
- 支持多线程并行快照

---

## 2. 核心类架构

### 2.1 MongoDbConnector

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/MongoDbConnector.java`

```java
public class MongoDbConnector extends BaseSourceConnector implements ConfigDescriptor {
    @Override
    public Class<? extends Task> taskClass() {
        return MongoDbConnectorTask.class;
    }
    
    @Override
    public void start(Map<String, String> props) {
        // 验证配置
        final Configuration config = Configuration.from(props);
        if (!config.validateAndRecord(MongoDbConnectorConfig.ALL_FIELDS, LOGGER::error)) {
            throw new DebeziumException("Error configuring an instance...");
        }
        this.config = config;
    }
    
    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        // 返回任务配置，每个任务获得相同配置
        return List.of(config.asMap());
    }
    
    @Override
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> connectorConfig) {
        return ExactlyOnceSupport.SUPPORTED;  // 支持精确一次
    }
}
```

**职责:**
- 实现 Kafka Connect SourceConnector 接口
- 验证和启动连接器
- 分配任务配置给 Connect workers

---

### 2.2 MongoDbConnectorTask

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/MongoDbConnectorTask.java`

```java
@ThreadSafe
public final class MongoDbConnectorTask extends BaseSourceTask<MongoDbPartition, MongoDbOffsetContext> {
    
    private volatile ChangeEventQueue<DataChangeEvent> queue;
    private volatile MongoDbTaskContext taskContext;
    private volatile MongoDbConnectionContext connectionContext;
    private volatile ErrorHandler errorHandler;
    private volatile MongoDbSchema schema;
    
    @Override
    public ChangeEventSourceCoordinator<MongoDbPartition, MongoDbOffsetContext> start(Configuration config) {
        final MongoDbConnectorConfig connectorConfig = new MongoDbConnectorConfig(config);
        
        // 1. 创建 Schema
        this.schema = new MongoDbSchema(connectorConfig, taskContext, ...);
        
        // 2. 获取之前的偏移量
        final Offsets<MongoDbPartition, MongoDbOffsetContext> previousOffsets = getPreviousOffsets(connectorConfig);
        
        // 3. 创建事件队列
        this.queue = new ChangeEventQueue.Builder<DataChangeEvent>()...build();
        
        // 4. 创建错误处理器
        errorHandler = new MongoDbErrorHandler(connectorConfig, queue, errorHandler);
        
        // 5. 创建信号处理器
        SignalProcessor<MongoDbPartition, MongoDbOffsetContext> signalProcessor = ...;
        
        // 6. 创建事件分发器
        final EventDispatcher<MongoDbPartition, CollectionId> dispatcher = new EventDispatcher<>(...);
        
        // 7. 创建协调器
        ChangeEventSourceCoordinator<MongoDbPartition, MongoDbOffsetContext> coordinator = 
            new ChangeEventSourceCoordinator<>(
                previousOffsets,
                errorHandler,
                MongoDbConnector.class,
                connectorConfig,
                new MongoDbChangeEventSourceFactory(...),
                metricsFactory,
                dispatcher,
                schema,
                signalProcessor,
                notificationService, 
                snapshotterService);
        
        coordinator.start(taskContext, this.queue, metadataProvider);
        return coordinator;
    }
    
    // 处理分区内偏移量兼容性
    private Offsets<MongoDbPartition, MongoDbOffsetContext> getPreviousOffsets(MongoDbConnectorConfig connectorConfig) {
        var partitionProvider = new MongoDbPartition.Provider(connectorConfig);
        var offsetLoader = new MongoDbOffsetContext.Loader(connectorConfig);
        var offsets = getPreviousOffsets(partitionProvider, offsetLoader);
        
        // 兼容旧版本的分片偏移量
        if (offsets.getTheOnlyOffset() != null) {
            return offsets;
        }
        // ... 兼容逻辑
    }
}
```

**职责:**
- 管理连接器生命周期
- 协调快照和流式处理
- 处理偏移量兼容性问题

---

### 2.3 MongoDbConnectorConfig

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/MongoDbConnectorConfig.java`

**关键枚举:**

```java
// 快照模式
public enum SnapshotMode {
    ALWAYS("always"),           // 每次启动都执行快照
    INITIAL("initial"),         // 仅首次启动时执行快照
    NO_DATA("no_data"),         // 不执行快照，只获取增量
    INITIAL_ONLY("initial_only"), // 执行一次快照后停止
    WHEN_NEEDED("when_needed"), // 需要时执行快照
    CONFIGURATION_BASED("configuration_based"), // 基于配置
    CUSTOM("custom")            // 自定义快照器
}

// 捕获模式
public enum CaptureMode {
    CHANGE_STREAMS("change_streams"),                    // 基本变更流
    CHANGE_STREAMS_UPDATE_FULL("change_streams_update_full"), // 更新包含完整文档
    CHANGE_STREAMS_WITH_PRE_IMAGE("change_streams_with_pre_image"),   // 含更新前镜像
    CHANGE_STREAMS_UPDATE_FULL_WITH_PRE_IMAGE(...)      // 完整文档+更新前镜像
}

// 捕获范围
public enum CaptureScope {
    DEPLOYMENT("deployment"),  // 整个部署
    DATABASE("database"),      // 特定数据库
    COLLECTION("collection")    // 特定集合
}

// 游标管道顺序
public enum CursorPipelineOrder {
    INTERNAL_FIRST("internal_first"),  // 内部管道优先
    USER_FIRST("user_first"),          // 用户管道优先
    USER_ONLY("user_only")             // 仅用户管道
}
```

**关键配置项:**
```java
// 连接配置
CONNECTION_STRING    // MongoDB 连接字符串
USER                 // 用户名
PASSWORD             // 密码
AUTH_SOURCE          // 认证数据库
SSL_ENABLED          // 启用SSL
SSL_ALLOW_INVALID_HOSTNAMES  // 允许无效主机名

// 过滤配置
DATABASE_INCLUDE_LIST    // 包含的数据库
DATABASE_EXCLUDE_LIST    // 排除的数据库
COLLECTION_INCLUDE_LIST  // 包含的集合
COLLECTION_EXCLUDE_LIST  // 排除的集合
FIELD_EXCLUDE_LIST       // 排除的字段
FIELD_RENAMES           // 字段重命名

// 捕获配置
CAPTURE_MODE            // 捕获模式
CAPTURE_SCOPE           // 捕获范围
CAPTURE_TARGET          // 捕获目标(数据库/集合名)
CAPTURE_START_OP_TIME   // 起始操作时间

// 游标配置
CURSOR_MAX_AWAIT_TIME_MS  // 最大等待时间
CURSOR_PIPELINE          // 自定义管道
CURSOR_PIPELINE_ORDER    // 管道顺序
CURSOR_OVERSIZE_HANDLING_MODE  // 超大文档处理
```

---

## 3. Partition与Replica Set架构

### 3.1 MongoDbPartition

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/MongoDbPartition.java`

```java
public class MongoDbPartition implements Partition {
    private static final String SERVER_ID_KEY = "server_id";
    private static final String REPLICA_SET_NAME = "rs";
    
    private final String serverId;
    private final String replicaSetName;  // 保留用于兼容
    
    @Override
    public Map<String, String> getSourcePartition() {
        return replicaSetName != null
                ? Collect.hashMapOf(SERVER_ID_KEY, serverId, REPLICA_SET_NAME, replicaSetName)
                : Collect.hashMapOf(SERVER_ID_KEY, serverId);
    }
    
    // Provider 用于生成分区
    public static class Provider implements Partition.Provider<MongoDbPartition> {
        private final String logicalName;
        private final Set<String> replicaSetNames;
        
        @Override
        public Set<MongoDbPartition> getPartitions() {
            if (replicaSetNames.isEmpty()) {
                return Set.of(new MongoDbPartition(logicalName));
            }
            // 为每个replica set创建分区(用于兼容旧版本)
            return replicaSetNames.stream()
                    .map(name -> new MongoDbPartition(logicalName, name))
                    .collect(Collectors.toSet());
        }
    }
}
```

**分区策略说明:**
- **新版本(3.x):** 使用单一分区，serverId 作为唯一标识
- **旧版本兼容:** 支持基于 replica set name 的分区
- **分片集群:** 自动处理分片，逻辑上视为单一部署

---

## 4. Change Streams捕获机制

### 4.1 MongoDbStreamingChangeEventSource

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/MongoDbStreamingChangeEventSource.java`

```java
public class MongoDbStreamingChangeEventSource 
    implements StreamingChangeEventSource<MongoDbPartition, MongoDbOffsetContext> {
    
    private MongoDbOffsetContext effectiveOffset;
    
    @Override
    public void init(MongoDbOffsetContext offsetContext) {
        this.effectiveOffset = offsetContext == null ? emptyOffsets(connectorConfig) : offsetContext;
    }
    
    @Override
    public void execute(ChangeEventSourceContext context, 
                       MongoDbPartition partition, 
                       MongoDbOffsetContext offsetContext) {
        
        if (!snapshotterService.getSnapshotter().shouldStream()) {
            LOGGER.info("Streaming is not enabled in configuration");
            return;
        }
        
        try (MongoDbConnection mongo = MongoDbConnections.create(...)) {
            mongo.execute("Reading change stream", client -> {
                readChangeStream(client, context, partition);
            });
        }
    }
    
    private void readChangeStream(MongoClient client, 
                                  ChangeEventSourceContext context, 
                                  MongoDbPartition partition) {
        
        final SplitEventHandler<BsonDocument> splitHandler = new SplitEventHandler<>();
        final ChangeStreamIterable<BsonDocument> stream = initChangeStream(client, effectiveOffset);
        
        try (var cursor = BufferingChangeStreamCursor.fromIterable(stream, ...).start()) {
            while (context.isRunning()) {
                waitWhenStreamingPaused(context, cursor);
                var resumableEvent = cursor.tryNext();
                if (resumableEvent == null) {
                    continue;
                }
                
                var result = resumableEvent.document
                        .map(doc -> processChangeStreamDocument(doc, splitHandler, partition, effectiveOffset))
                        .orElseGet(() -> errorHandled(() -> dispatchHeartbeatEvent(resumableEvent, partition, effectiveOffset)));
                
                if (result == StreamStatus.ERROR) {
                    return;
                }
            }
        }
    }
    
    // 初始化 Change Stream
    protected ChangeStreamIterable<BsonDocument> initChangeStream(MongoClient client, 
                                                                   MongoDbOffsetContext offsetContext) {
        final ChangeStreamIterable<BsonDocument> stream = MongoUtils.openChangeStream(client, taskContext);
        
        // 1. 设置全文档捕获模式
        if (connectorConfig.getCaptureMode().isFullUpdate()) {
            if (connectorConfig.getCaptureModeFullUpdateType().isPostImage()) {
                stream.fullDocument(FullDocument.WHEN_AVAILABLE);
            }
            else {
                stream.fullDocument(FullDocument.UPDATE_LOOKUP);  // 通过lookup获取完整文档
            }
        }
        
        // 2. 设置更新前镜像捕获
        if (connectorConfig.getCaptureMode().isIncludePreImage()) {
            stream.fullDocumentBeforeChange(FullDocumentBeforeChange.WHEN_AVAILABLE);
        }
        
        // 3. 从 Resume Token 恢复
        if (offsetContext.lastResumeToken() != null) {
            LOGGER.info("Resuming streaming from token '{}'", offsetContext.lastResumeToken());
            stream.resumeAfter(offsetContext.lastResumeTokenDoc());
        }
        // 4. 从时间戳恢复
        else if (offsetContext.lastTimestamp() != null) {
            LOGGER.info("Resuming streaming from operation time '{}'", offsetContext.lastTimestamp());
            stream.startAtOperationTime(offsetContext.lastTimestamp());
        }
        // 5. 从配置的操作时间恢复
        else if (connectorConfig.startAtOperationTime().isPresent()) {
            stream.startAtOperationTime(connectorConfig.startAtOperationTime().get());
        }
        
        // 6. 设置最大等待时间
        if (connectorConfig.getCursorMaxAwaitTime() > 0) {
            stream.maxAwaitTime(connectorConfig.getCursorMaxAwaitTime(), TimeUnit.MILLISECONDS);
        }
        
        return stream;
    }
}
```

### 4.2 ChangeStreamPipelineFactory

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/ChangeStreamPipelineFactory.java`

**管道组成:**

```
有效管道 = 大小过滤管道 + (内部管道 + 用户管道) + 分割管道
```

```java
ChangeStreamPipeline create() {
    var sizePipeline = createSizePipeline();        // $bsonSize 过滤
    var splitPipeline = createSplitPipeline();      // $changeStreamSplitLargeEvent
    var userAndInternalPipeline = createUserAndInternalPipeline();
    
    var effectivePipeline = sizePipeline
            .then(userAndInternalPipeline)
            .then(splitPipeline);
    
    return effectivePipeline;
}

// 内部管道 - 过滤数据库、集合、操作类型
private ChangeStreamPipeline createInternalPipeline() {
    var filters = Stream
            .of(
                    createCollectionFilter(filterConfig),    // 集合过滤
                    createOperationTypeFilter(connectorConfig, filterConfig))  // 操作过滤
            .flatMap(Optional::stream)
            .collect(toList());
    
    var andFilter = Filters.and(filters);
    var matchFilter = Aggregates.match(andFilter);
    
    // 正则匹配模式需要额外转换
    if (filterConfig.isLiteralsMatchMode()) {
        return new ChangeStreamPipeline(matchFilter);
    }
    return createRegexMatchingInternalPipeline(matchFilter);
}
```

### 4.3 MongoUtils.openChangeStream

```java
public static ChangeStreamIterable<BsonDocument> openChangeStream(MongoClient client, 
                                                                    MongoDbTaskContext taskContext) {
    var config = taskContext.getConfig();
    final ChangeStreamPipeline pipeline = new ChangeStreamPipelineFactory(config, ...).create();
    
    // 根据捕获范围选择监控级别
    if (config.getCaptureScope() == MongoDbConnectorConfig.CaptureScope.DATABASE) {
        var database = config.getCaptureTarget().orElseThrow();
        return client.getDatabase(database).watch(pipeline.getStages(), BsonDocument.class);
    }
    
    if (config.getCaptureScope() == MongoDbConnectorConfig.CaptureScope.COLLECTION) {
        var captureTarget = config.getCaptureTarget().orElseThrow();
        var database = captureTarget.split("\\.")[0];
        var collection = captureTarget.split("\\.")[1];
        return client.getDatabase(database).getCollection(collection).watch(...);
    }
    
    // 默认: 整个部署级别
    return client.watch(pipeline.getStages(), BsonDocument.class);
}
```

---

## 5. Offset管理(Resume Token)

### 5.1 MongoDbOffsetContext

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/MongoDbOffsetContext.java`

```java
public class MongoDbOffsetContext extends CommonOffsetContext<SourceInfo> {
    
    @Override
    public Map<String, ?> getOffset() {
        SourceInfo.Position position = sourceInfo.position();
        Map<String, Object> offset = Collect.hashMapOf(
                TIMESTAMP, position.getTime(),    // 时间戳
                ORDER, position.getInc());        // 顺序号
        
        if (isInitialSnapshotRunning()) {
            offset.put(INITIAL_SYNC, true);
        }
        
        // 添加会话事务ID
        addSessionTxnIdToOffset(position, offset);
        
        // 添加 Resume Token
        addResumeTokenToOffset(position, offset);
        
        return isInitialSnapshotRunning() ? offset : incrementalSnapshotContext.store(transactionContext.store(offset));
    }
    
    // 加载偏移量
    public static class Loader implements OffsetContext.Loader<MongoDbOffsetContext> {
        @Override
        public MongoDbOffsetContext load(Map<String, ?> offset) {
            var sourceInfo = new SourceInfo(connectorConfig);
            
            if (booleanOffsetValue(offset, INITIAL_SYNC)) {
                sourceInfo.startInitialSnapshot();
            }
            else {
                var position = positionFromOffset(offset);
                sourceInfo.setPosition(position);
            }
            
            return new MongoDbOffsetContext(
                    sourceInfo,
                    new TransactionContext(),
                    MongoDbIncrementalSnapshotContext.load(offset, false));
        }
        
        private SourceInfo.Position positionFromOffset(Map<String, ?> offset) {
            int time = intOffsetValue(offset, TIMESTAMP);
            int order = intOffsetValue(offset, ORDER);
            
            // 会话事务ID
            long changeStreamTxnNumber = longOffsetValue(offset, TXN_NUMBER);
            String changeStreamLsid = stringOffsetValue(offset, LSID);
            SourceInfo.SessionTransactionId changeStreamTxnId = null;
            if (changeStreamLsid != null) {
                changeStreamTxnId = new SourceInfo.SessionTransactionId(changeStreamLsid, changeStreamTxnNumber);
            }
            
            // Resume Token
            String resumeToken = stringOffsetValue(offset, RESUME_TOKEN);
            
            return new SourceInfo.Position(new BsonTimestamp(time, order), changeStreamTxnId, resumeToken);
        }
    }
}
```

### 5.2 SourceInfo.Position

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/SourceInfo.java`

```java
@Immutable
protected static final class Position {
    private final BsonTimestamp ts;           // 时间戳 (sec + inc)
    private final SessionTransactionId changeStreamSessionTxnId;  // 事务ID
    private final String resumeToken;        // Resume Token (Base64编码)
    
    public Position(BsonTimestamp ts, 
                    SessionTransactionId changeStreamsSessionTxnId, 
                    String resumeToken) {
        this.ts = ts;
        this.changeStreamSessionTxnId = changeStreamsSessionTxnId;
        this.resumeToken = resumeToken;
    }
    
    public static Position changeStreamPosition(BsonTimestamp ts, 
                                                  String resumeToken, 
                                                  SessionTransactionId sessionTxnId) {
        return new Position(ts, sessionTxnId, resumeToken);
    }
}

// 会话事务ID (用于多文档事务)
static final class SessionTransactionId {
    public final String lsid;      // 会话ID
    public final Long txnNumber;  // 事务号
    
    SessionTransactionId(String lsid, Long txnNumber) {
        this.txnNumber = txnNumber;
        this.lsid = lsid;
    }
}
```

### 5.3 ResumeToken 结构

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/ResumeTokens.java`

```java
public final class ResumeTokens {
    
    public static BsonTimestamp getTimestamp(BsonDocument resumeToken) {
        BsonValue data = getData(resumeToken);
        byte[] dataBytes = getDataBytes(data);
        
        // Resume Token 结构:
        // - _data: BSON Binary (类型130) 或 Hex字符串
        // - _type: 版本标识
        
        ByteBuffer dataBuffer = ByteBuffer.wrap(dataBytes).order(ByteOrder.BIG_ENDIAN);
        
        int canonicalType = ((int) dataBuffer.get()) & 0xff;
        if (canonicalType != 130) {  // Binary subtype
            throw new IllegalArgumentException("Expected canonical type equal to 130...");
        }
        
        long timestampAsLong = dataBuffer.asLongBuffer().get();
        return new BsonTimestamp(timestampAsLong);
    }
    
    // Base64 编码
    public static String toBase64(BsonDocument resumeToken) {
        var out = new BasicOutputBuffer();
        var writer = new BsonBinaryWriter(out);
        var codec = new BsonDocumentCodec();
        codec.encode(writer, resumeToken, EncoderContext.builder().build());
        return Base64.getEncoder().encodeToString(out.toByteArray());
    }
    
    // Base64 解码
    public static BsonDocument fromBase64(String data) {
        var bytes = Base64.getDecoder().decode(data);
        var reader = new BsonBinaryReader(ByteBuffer.wrap(bytes));
        var codec = new BsonDocumentCodec();
        return codec.decode(reader, DecoderContext.builder().build());
    }
    
    // 兼容旧格式(字符串/二进制)
    public static BsonValue getData(BsonDocument resumeToken) {
        if (!resumeToken.containsKey("_data")) {
            throw new IllegalArgumentException("Expected _data field in resume token");
        }
        return resumeToken.get("_data");
    }
}
```

**偏移量结构示例:**

```json
{
    "sec": 1699500000,           // 时间戳(秒)
    "ord": 5,                    // 同一秒内的序号
    "lsid": {"id": "..."},       // 会话ID(多文档事务)
    "txnNumber": 1,              // 事务号
    "resume_token": "Base64...", // Resume Token
    "initsync": false            // 是否初始化快照中
}
```

---

## 6. Snapshot机制

### 6.1 MongoDbSnapshotChangeEventSource

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/MongoDbSnapshotChangeEventSource.java`

```java
public class MongoDbSnapshotChangeEventSource 
    extends AbstractSnapshotChangeEventSource<MongoDbPartition, MongoDbOffsetContext> {
    
    @Override
    protected SnapshotResult<MongoDbOffsetContext> doExecute(...) {
        // 1. 准备阶段
        LOGGER.info("Snapshot step 1 - Preparing");
        
        // 2. 确定快照偏移量
        LOGGER.info("Snapshot step 2 - Determining snapshot offsets");
        initSnapshotStartOffsets(mongoDbSnapshotContext);
        
        // 3. 执行快照
        LOGGER.info("Snapshot step 3 - Snapshotting data");
        doSnapshot(context, mongoDbSnapshotContext, snapshottingTask);
        
        return SnapshotResult.completed(snapshotContext.offset);
    }
    
    // 初始化快照起始偏移量
    private void initSnapshotStartOffsets(MongoDbSnapshotContext snapshotCtx, MongoDbConnection mongo) 
            throws InterruptedException {
        LOGGER.info("Determine Snapshot start offset");
        
        // 1. 获取初始 Resume Token
        mongo.execute("Setting resume token", client -> {
            ChangeStreamIterable<BsonDocument> stream = MongoUtils.openChangeStream(client, taskContext);
            try (MongoChangeStreamCursor<ChangeStreamDocument<BsonDocument>> cursor = stream.cursor()) {
                snapshotCtx.offset.initEvent(cursor);  // 设置初始事件
            }
        });
        
        // 2. 从 hello 命令获取集群时间
        snapshotCtx.offset.initFromOpTimeIfNeeded(mongo.hello());
    }
    
    // 执行快照 - 多线程并行
    private void createDataEvents(...) {
        // 获取所有集合
        List<CollectionId> allCollections = mongo.collections().stream()
                .sorted(Comparator.comparing(CollectionId::name))
                .collect(Collectors.toList());
        
        // 确定要快照的集合
        final List<CollectionId> collections = determineDataCollectionsToBeSnapshotted(...)
                .collect(Collectors.toList());
        
        // 计算线程数
        final int numThreads = Math.min(collections.size(), connectorConfig.getSnapshotMaxThreads());
        
        // 创建线程池
        final ExecutorService executorService = Threads.newFixedThreadPool(..., connectorConfig.getSnapshotMaxThreads());
        
        // 提交任务
        for (int i = 0; i < numThreads; ++i) {
            // 为每个线程创建独立的偏移量上下文
            final MongoDbOffsetContext offsetContext = i == 0 
                    ? snapshotContext.offset 
                    : copyOffset(snapshotContext);
            
            completionService.submit(() -> buildCallable(..., offsetContext, ...));
        }
        
        // 等待完成
        for (int i = 0; i < numThreads; i++) {
            completionService.take().get();
        }
    }
    
    // 逐集合快照
    private void createDataEventsForCollection(...) {
        mongo.execute("sync '" + collectionId + "'", client -> {
            final MongoCollection<BsonDocument> collection = database.getCollection(...);
            
            // 批量获取
            try (MongoCursor<BsonDocument> cursor = collection.find(filterQuery)
                    .batchSize(batchSize).iterator()) {
                
                while (cursor.hasNext()) {
                    BsonDocument document = cursor.next();
                    
                    // 创建事件
                    dispatcher.dispatchSnapshotEvent(..., collectionId,
                            getChangeRecordEmitter(snapshotContext, collectionId, document),
                            snapshotReceiver);
                }
            }
        });
    }
}
```

---

## 7. MongoDbSchema

**文件位置:** `debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/MongoDbSchema.java`

```java
@ThreadSafe
public class MongoDbSchema implements DatabaseSchema<CollectionId> {
    
    public static final Schema TRUNCATED_ARRAY_SCHEMA = ...;
    public static final Schema UPDATED_DESCRIPTION_SCHEMA = ...;
    
    private final ConcurrentMap<CollectionId, MongoDbCollectionSchema> collections = new ConcurrentHashMap<>();
    
    @Override
    public DataCollectionSchema schemaFor(CollectionId collectionId) {
        return collections.computeIfAbsent(collectionId, id -> {
            // 构建 Key Schema
            final Schema keySchema = SchemaBuilder.struct()
                    .name(adjuster.adjust(topicName + ".Key"))
                    .field("id", Schema.STRING_SCHEMA)
                    .build();
            
            // 构建 Value Schema
            final Schema valueSchema = SchemaBuilder.struct()
                    .name(adjuster.adjust(Envelope.schemaName(topicName)))
                    .field(FieldName.BEFORE, Json.builder().optional().build())           // 更新前
                    .field(FieldName.AFTER, Json.builder().optional().build())           // 更新后
                    .field(MongoDbFieldName.UPDATE_DESCRIPTION, UPDATED_DESCRIPTION_SCHEMA)  // 更新描述
                    .field(FieldName.SOURCE, sourceSchema)                               // 来源信息
                    .field(FieldName.OPERATION, Schema.OPTIONAL_STRING_SCHEMA)          // 操作类型
                    .field(FieldName.TIMESTAMP, Schema.OPTIONAL_INT64_SCHEMA)           // 时间戳
                    .field(FieldName.TRANSACTION, TransactionMonitor.TRANSACTION_BLOCK_SCHEMA)  // 事务
                    .build();
            
            return new MongoDbCollectionSchema(...);
        });
    }
}
```

---

## 8. 总结

Debezium MongoDB Connector 架构设计要点:

1. **Change Streams优先**: 使用 MongoDB 原生 Change Streams API，相比 oplog 更可靠
2. **Partition简化**: 新版本使用单一分区(serverId)，兼容旧版本的分片偏移量
3. **多层次恢复**: 支持 Resume Token、时间戳、操作时间多种恢复方式
4. **管道过滤**: 使用聚合管道在服务端过滤，减少网络传输
5. **多线程快照**: 支持并行快照提升性能
6. **全量+增量**: 支持传统快照和增量快照模式
7. **捕获范围**: 支持部署级、数据库级、集合级多级别捕获

**核心文件列表:**
- `MongoDbConnector.java` - 连接器入口
- `MongoDbConnectorTask.java` - 任务执行器
- `MongoDbConnectorConfig.java` - 配置管理
- `MongoDbOffsetContext.java` - 偏移量管理
- `MongoDbSchema.java` - Schema管理
- `MongoDbStreamingChangeEventSource.java` - 流式变更捕获
- `MongoDbSnapshotChangeEventSource.java` - 快照执行
- `MongoDbPartition.java` - 分区管理
- `SourceInfo.java` - 源信息跟踪
- `ResumeTokens.java` - Resume Token工具
- `ChangeStreamPipelineFactory.java` - 管道工厂
- `MongoUtils.java` - 工具类

