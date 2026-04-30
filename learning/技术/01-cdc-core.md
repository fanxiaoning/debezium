# Debezium CDC 核心原理与架构深度学习

## 1. 整体架构概览

Debezium是一个**变更数据捕获(CDC)**平台，核心设计目标是将数据库的变更实时捕获并转换为可消费的流式事件。

### 1.1 部署模式

Debezium支持两种部署模式：
1. **Kafka Connect模式**: 作为SourceConnector部署到Kafka Connect集群
2. **嵌入式模式(Embedded)**: 直接在应用内部运行，无需Kafka

### 1.2 核心组件

```
┌─────────────────────────────────────────────────────────────┐
│                    应用层 (Consumer)                        │
│           (消费变更事件并进行处理)                          │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                  Debezium Engine / Connect                 │
│  ┌─────────────────┐  ┌─────────────────────────────────┐  │
│  │ ChangeEventSource│  │      EventDispatcher           │  │
│  │   Coordinator   │──▶│   (事件分发、Schema管理)        │  │
│  └─────────────────┘  └─────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
                              │
         ┌────────────────────┼────────────────────┐
         ▼                    ▼                    ▼
┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
│ SnapshotChange  │  │ StreamingChange │  │   Signal        │
│ EventSource     │  │ EventSource     │  │   Processor     │
│ (初始快照)       │  │ (实时流式捕获)  │  │ (信号处理)      │
└─────────────────┘  └─────────────────┘  └─────────────────┘
         │                    │                    │
         └────────────────────┼────────────────────┘
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                   数据库连接器层                            │
│    MySQL/PostgreSQL/Oracle/MongoDB/SQLServer/MariaDB       │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                     源数据库                               │
└─────────────────────────────────────────────────────────────┘
```

## 2. 核心事件流

### 2.1 ChangeEventSourceCoordinator

**位置**: `debezium-connector-common/src/main/java/io/debezium/pipeline/ChangeEventSourceCoordinator.java`

**职责**: 协调所有ChangeEventSource的执行，是CDC管道的主控制器。

**核心功能**:
- 管理快照和流式事件源的执行顺序
- 处理偏移量提交
- 管理信号处理和通知服务

```java
// 核心流程
public synchronized void start(...) {
    // 1. 创建快照事件源
    snapshotSource = changeEventSourceFactory.getSnapshotChangeEventSource(...);
    // 2. 执行事件源
    executeChangeEventSources(taskContext, snapshotSource, ...);
}
```

### 2.2 EventDispatcher

**位置**: `debezium-connector-common/src/main/java/io/debezium/pipeline/EventDispatcher.java`

**职责**: 中心分发器，处理数据变更事件和Schema变更事件。

**核心功能**:
- 将数据变更事件发送到队列
- 处理Schema变更并更新Schema历史
- 心跳消息生成
- 事务边界处理

### 2.3 事件源接口体系

```
ChangeEventSource (接口)
    ├── SnapshotChangeEventSource (快照事件源)
    │   ├── AbstractSnapshotChangeEventSource
    │   └── 增量快照: IncrementalSnapshotChangeEventSource
    └── StreamingChangeEventSource (流式事件源)
```

**关键接口**:
- `ChangeEventSource.java` - 事件源基础接口
- `SnapshotChangeEventSource.java` - 快照逻辑
- `StreamingChangeEventSource.java` - 流式捕获逻辑

## 3. 偏移量管理

### 3.1 OffsetContext接口

**位置**: `debezium-connector-common/src/main/java/io/debezium/pipeline/spi/OffsetContext.java`

**职责**: 跟踪源数据库变更流中的当前位置，存储在Kafka的offset中。

**核心方法**:
```java
public interface OffsetContext {
    // 获取当前偏移量
    Map<String, ?> getOffset();
    // 获取源信息Schema
    Schema getSourceInfoSchema();
    // 获取源信息Struct
    Struct getSourceInfo();
    // 是否正在初始快照
    boolean isInitialSnapshotRunning();
    // 标记快照记录
    void markSnapshotRecord(SnapshotRecord record);
    // 快照开始/完成
    void preSnapshotStart(boolean onDemand);
    void preSnapshotCompletion();
    void postSnapshotCompletion();
    // 记录事件位置
    void event(DataCollectionId collectionId, Instant timestamp);
}
```

### 3.2 各数据库实现

| 数据库 | 实现类 |
|--------|--------|
| MySQL | `MySqlOffsetContext.java` |
| PostgreSQL | `PostgresOffsetContext.java` |
| Oracle | `OracleOffsetContext.java` |
| SQL Server | `SqlServerOffsetContext.java` |
| MongoDB | `MongoDbOffsetContext.java` |
| MariaDB | `MariaDbOffsetContext.java` |

**偏移量存储内容**:
- 数据库特定的日志位置(binlog position, LSN等)
- 时间戳
- 快照状态
- 事务上下文
- 增量快照上下文

## 4. Schema管理

### 4.1 DatabaseSchema接口

**位置**: `debezium-connector-common/src/main/java/io/debezium/schema/DatabaseSchema.java`

**职责**: 管理数据库Schema，包括表结构、列类型等。

### 4.2 SchemaChangeEvent

**位置**: `debezium-connector-common/src/main/java/io/debezium/schema/SchemaChangeEvent.java`

**职责**: 表示数据库结构变化(表创建、修改、删除等)

## 5. 连接器架构

### 5.1 BaseSourceTask

**位置**: `debezium-connector-common/src/main/java/io/debezium/connector/common/BaseSourceTask.java`

**职责**: 所有源连接器的基类，实现Kafka Connect的SourceTask接口。

### 5.2 连接器实现模式

每个数据库连接器遵循统一的架构模式：

```
<Database>Connector (入口点，返回Task)
    └── <Database>ConnectorTask (执行CDC逻辑)
        └── <Database>ConnectorConfig (配置类)
            └── <Database>OffsetContext (偏移量跟踪)
            └── <Database>DatabaseSchema (Schema管理)
            └── <Database>SnapshotChangeEventSource (快照)
            └── <Database>StreamingChangeEventSource (流式)
```

## 6. 事件模型

### 6.1 SourceRecord结构

每个变更事件最终封装为Kafka Connect的`SourceRecord`：
- **key**: 表的主键或唯一标识
- **value**: 变更数据(Operation + Before/After)
- **topic**: 目标Kafka topic
- **offset**: 偏移量信息
- **source**: 源数据库元数据

### 6.2 操作类型

通过`Envelope.Operation`定义：
- `CREATE` - 插入
- `READ` - 快照读取
- `UPDATE` - 更新
- `DELETE` - 删除

## 7. 关键包结构

```
debezium-connector-common/src/main/java/io/debezium/
├── pipeline/                          # 核心CDC管道
│   ├── ChangeEventSourceCoordinator   # 事件源协调器
│   ├── EventDispatcher                # 事件分发器
│   ├── ErrorHandler                   # 错误处理
│   └── spi/
│       ├── ChangeEventSource          # 事件源接口
│       ├── ChangeRecordEmitter        # 记录转换器
│       ├── OffsetContext              # 偏移量接口
│       ├── Partition                  # 分区接口
│       └── SnapshotResult             # 快照结果
├── schema/
│   ├── DatabaseSchema                 # Schema管理接口
│   ├── SchemaChangeEvent              # Schema变更事件
│   └── HistorizedDatabaseSchema       # 历史Schema
├── connector/common/
│   ├── BaseSourceTask                 # 连接器基类
│   ├── BaseSourceConnector           # 连接器基类
│   └── CdcSourceTaskContext           # 任务上下文
└── pipeline/
    ├── source/
    │   ├── snapshot/                  # 快照逻辑
    │   └── streaming/                 # 流式逻辑
    ├── txmetadata/                    # 事务元数据
    └── notification/                  # 通知服务
```

## 8. 深入学习路径

建议按以下顺序深入学习：
1. 先阅读`ChangeEventSourceCoordinator`理解整体流程
2. 再阅读`EventDispatcher`理解事件分发
3. 学习各数据库的`OffsetContext`实现
4. 学习`StreamingChangeEventSource`理解实时捕获
5. 学习`SnapshotChangeEventSource`理解快照逻辑

## 9. 相关文件索引

| 类别 | 关键文件 |
|------|---------|
| 事件协调 | `ChangeEventSourceCoordinator.java` |
| 事件分发 | `EventDispatcher.java` |
| 偏移量接口 | `OffsetContext.java` |
| 记录发射 | `ChangeRecordEmitter.java` |
| 快照源 | `SnapshotChangeEventSource.java` |
| 流式源 | `StreamingChangeEventSource.java` |
| Schema管理 | `DatabaseSchema.java` |
| 连接器基类 | `BaseSourceTask.java` |