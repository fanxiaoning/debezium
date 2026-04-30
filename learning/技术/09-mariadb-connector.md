# Debezium MariaDB 连接器深度学习

## 概述

Debezium MariaDB连接器采用**模块化架构**，核心的binlog处理逻辑抽取到独立的`debezium-connector-binlog`模块中，MariaDB和MySQL连接器共享该模块。

---

## 1. 架构分层

```
┌─────────────────────────────────────────────────────────────────┐
│                     MariaDbConnector                           │
│              (入口，继承BinlogConnector)                        │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                      BinlogConnector                           │
│              (binlog模块抽象基类)                                │
└─────────────────────────────────────────────────────────────────┘
                              │
        ┌─────────────────────┴─────────────────────┐
        │                                           │
        ▼                                           ▼
┌─────────────────┐                         ┌─────────────────┐
│ MySQL Connector │                         │ MariaDB Connector│
└─────────────────┘                         └─────────────────┘
```

---

## 2. 继承关系

```
BinlogConnector (基类)
    ├── MySqlConnector extends BinlogConnector
    └── MariaDbConnector extends BinlogConnector
        
BinlogSourceTask (基类)
    ├── MySqlConnectorTask extends BinlogSourceTask
    └── MariaDbConnectorTask extends BinlogSourceTask
        
BinlogConnectorConfig (基类)
    ├── MySqlConnectorConfig extends BinlogConnectorConfig
    └── MariaDbConnectorConfig extends BinlogConnectorConfig
        
BinlogStreamingChangeEventSource (基类)
    ├── MySqlStreamingChangeEventSource extends BinlogStreamingChangeEventSource
    └── MariaDbStreamingChangeEventSource extends BinlogStreamingChangeEventSource
```

---

## 3. 核心类源码分析

### 3.1 MariaDbConnector 入口

**路径**: `debezium-connector-mariadb/src/main/java/io/debezium/connector/mariadb/MariaDbConnector.java`

```java
public class MariaDbConnector extends BinlogConnector<MariaDbConnectorConfig> implements ConfigDescriptor {
    
    public MariaDbConnector();
    
    String version() { return Module.version(); }
    
    Class<? extends Task> taskClass() { 
        return MariaDbConnectorTask.class; 
    }
    
    ConfigDef config() { 
        return MariaDbConnectorConfig.configDef(); 
    }
    
    // 实现父类抽象方法
    protected MariaDbConnection createConnection(...) { ... }
    protected MariaDbConnectorConfig createConnectorConfig(...) { ... }
}
```

### 3.2 MariaDbConnectorTask

**路径**: `debezium-connector-mariadb/src/main/java/io/debezium/connector/mariadb/MariaDbConnectorTask.java`

继承自 `BinlogSourceTask<MariaDbPartition, MariaDbOffsetContext>`

### 3.3 MariaDbConnectorConfig

**路径**: `debezium-connector-mariadb/src/main/java/io/debezium/connector/mariadb/MariaDbConnectorConfig.java`

继承自 `BinlogConnectorConfig`

**特有配置**:
- `SNAPSHOT_LOCKING_MODE` - 快照锁模式
- `SSL_MODE` - SSL连接模式

### 3.4 MariaDbOffsetContext

继承自 `BinlogOffsetContext<SourceInfo>`

---

## 4. 与MySQL连接器的对比

| 特性 | MySQL | MariaDB |
|------|-------|---------|
| CDC技术 | Binlog | Binlog |
| 模块共享 | binlog模块 | binlog模块 |
| DDL解析 | MySqlAntlrDdlParser | MariaDbAntlrDdlParser |
| GTID支持 | 完整支持 | 完整支持 |
| 连接类 | MySqlConnection | MariaDbConnection |

### 4.1 主要差异

1. **连接类不同**:
   - MySQL: `MySqlConnection`
   - MariaDB: `MariaDbConnection`

2. **DDL解析器不同**:
   - MySQL: `MySqlAntlrDdlParser`
   - MariaDB: `MariaDbAntlrDdlParser`

3. **值转换器不同**:
   - MySQL: `MySqlValueConverters`
   - MariaDB: `MariaDbValueConverters`

---

## 5. 关键文件路径

### MariaDB模块
```
debezium-connector-mariadb/src/main/java/io/debezium/connector/mariadb/
├── MariaDbConnector.java
├── MariaDbConnectorTask.java
├── MariaDbConnectorConfig.java
├── MariaDbOffsetContext.java
├── MariaDbDatabaseSchema.java
├── MariaDbStreamingChangeEventSource.java
├── MariaDbSnapshotChangeEventSource.java
├── MariaDbChangeEventSourceFactory.java
└── jdbc/
    ├── MariaDbConnection.java
    ├── MariaDbConnectionConfiguration.java
    └── MariaDbValueConverters.java
```

### 共享的Binlog模块
```
debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/
├── BinlogConnector.java
├── BinlogConnectorConfig.java
├── BinlogOffsetContext.java
├── BinlogStreamingChangeEventSource.java
├── BinlogSnapshotChangeEventSource.java
├── BinlogDatabaseSchema.java
└── BinlogPartition.java
```

---

## 6. 配置示例

### 6.1 基本配置

```properties
connector.class=io.debezium.connector.mariadb.MariaDbConnector
database.hostname=localhost
database.port=3306
database.user=debezium
database.password=secret
database.server.id=112233
database.server.name=mariadb-server
```

### 6.2 GTID配置

```properties
gtid.source.includes=uuid1:1-100
gtid.source.excludes=uuid2:*
snapshot.mode=initial
```

---

## 7. 核心总结

| 特性 | 说明 |
|------|------|
| CDC技术 | MariaDB Binlog |
| 架构模式 | 继承BinlogConnector抽象基类 |
| 模块共享 | 与MySQL共享debezium-connector-binlog |
| 偏移量 | Binlog文件名+位置 或 GTID集 |
| 快照模式 | 与MySQL相同 |
| DDL解析 | MariaDbAntlrDdlParser |