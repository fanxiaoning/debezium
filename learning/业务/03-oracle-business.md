# Oracle 业务支持

本文档整理 Oracle CDC 在业务支持层面的核心内容。

---

## 1. 业务场景

### 1.1 数据迁移

**场景**：从旧 Oracle 迁移到新系统

**方案**：

```
1. 启动 CDC 捕获增量数据
2. 执行全量快照
3. 等待快照完成
4. 切换业务读源
5. 停止 CDC
```

**配置**：

```properties
debezium.source.snapshot.mode=when_needed
debezium.source.include.schema.changes=true
debezium.source.topic.prefix=migration
```

### 1.2 实时数据同步

**场景**：Oracle 到 Kafka/数据仓库的实时同步

**配置**：

```properties
debezium.source.snapshot.mode=never
debezium.source.include.schema.changes=false
debezium.source.topic.prefix=realtime
```

### 1.3 金融交易同步

**场景**：金融系统交易记录实时同步

**要求**：
- 零丢失
- 精确一次
- 低延迟

**配置**：

```properties
# 高可靠性
debezium.source.snapshot.mode=when_needed
debezium.source.log.mining.buffer.type=infinispan_large
debezium.source.transaction.boundary.enabled=true
```

### 1.4 ERP 系统同步

**场景**：ERP 核心表同步

**配置**：

```properties
debezium.source.table.include.list=erp\\.po_headers,erp\\.po_lines,erp\\.hr_employees
debezium.source.include.schema.changes=true
```

---

## 2. 业务规则

### 2.1 表级过滤

```properties
# 只同步业务表
debezium.source.table.include.list=erp\\.orders,erp\\.customers,inventory\\.*

# 排除日志表
debezium.source.table.exclude.list=.*\\.log_.*,.*\\.audit_.*
```

### 2.2 Schema 过滤

```properties
# 只同步特定 Schema
debezium.source.schema.include.list=ERP,INVENTORY,HR
```

### 2.3 条件过滤

```properties
# 只同步活跃数据
transforms=filter
transforms.filter.condition=$(value:status == 'ACTIVE')
```

---

## 3. 数据质量

### 3.1 数据校验

**Oracle 数据类型处理**：

| 问题 | 处理方式 |
|------|----------|
| CLOB/BLOB | 转为 Base64 或外部存储 |
| LONG | 转换为 CLOB |
| NUMBER 精度 | decimal.handling.mode |

### 3.2 数据清洗

```properties
# 字段转换
transforms=unwrap,convert
transforms.convert.type=org.apache.kafka.connect.transforms.Cast$Value
transforms.convert.schema.type=STRING
transforms.convert.fields=amount:Decimal
```

### 3.3 失败处理

```properties
errors.tolerance=true
errors.deadletterqueue.topic.name=oracle_dlq
errors.retry.timeout.ms=300000
```

---

## 4. 业务连续性

### 4.1 断点续传

**基于 SCN 的恢复**：

```properties
# 偏移量示例
{
    "scn": "1234567",
    "commit_scn": "1234570"
}
```

### 4.2 PDB/CDB 切换

**多租户场景**：

```properties
# 切换 PDB
debezium.source.database.pdb.name=orclpdb
debezium.source.database.service.name=orclpdb.service
```

### 4.3 高可用

**Data Guard 集成**：

```properties
# 连接主库
debezium.source.database.hostname=primary_host
```

---

## 5. 数据安全

### 5.1 敏感字段脱敏

```properties
# 字段掩码
transforms=mask
transforms.mask.fields=salary,bonus,credit_limit

# Oracle 加密列
debezium.source.decimal.handling.mode=double
```

### 5.2 数据加密

```properties
# SSL 连接
debezium.source.database.ssl.enabled=true
debezium.source.database.ssl.mode=required

# Oracle Wallet
debezium.source.database.wallet.location=/path/to/wallet
```

---

## 6. 性能与延迟

### 6.1 延迟要求

| 场景 | 延迟要求 |
|------|----------|
| 实时同步 | < 5秒 |
| 数据仓库 | < 30秒 |
| 审计日志 | < 60秒 |

### 6.2 吞吐量优化

```properties
# LogMiner 优化
debezium.source.log.mining.batch.size.min=1000
debezium.source.log.mining.batch.size.max=20000

# 缓冲区
debezium.source.log.mining.buffer.type=memory
debezium.source.log.mining.buffer.max.size=1000
```

### 6.3 监控

```properties
debezium.source.jmx.enabled=true
debezium.metrics.meter.enabled=true
debezium.metrics.meter.name=oracle-metrics
```

---

## 7. 监控告警

### 7.1 核心指标

| 指标 | 说明 | 告警阈值 |
|------|------|----------|
| `scn` | 当前 SCN | - |
| `lag` | 延迟 | > 60s |
| `errorCount` | 错误数 | > 0 |

### 7.2 监控查询

```sql
-- 查看 SCN 进度
SELECT CURRENT_SCN, CHECKPOINT_CHANGE# FROM V$DATABASE;

-- 查看归档日志
SELECT SEQUENCE#, STATUS, FIRST_CHANGE# FROM V$LOG;
```

---

## 8. 故障处理

### 8.1 常见问题

| 问题 | 原因 | 解决方案 |
|------|------|----------|
| 无事件 | LogMiner 不可用 | 检查归档日志 |
| 延迟大 | 批次太小 | 增大 batch size |
| ORA-01306 | 日志被清除 | 调整归档保留 |

### 8.2 权限问题

```sql
-- 必要权限
GRANT EXECUTE ON DBMS_LOGMNR TO cdc_user;
GRANT SELECT ON V$ARCHIVED_LOG TO cdc_user;
GRANT SELECT ANY TABLE TO cdc_user;
```

---

## 9. 生产配置

### 9.1 高吞吐配置

```properties
debezium.source.max.batch.size=4096
debezium.source.poll.interval.ms=1000

debezium.source.log.mining.batch.size.max=20000
debezium.source.log.mining.sleep.time.max.ms=1000
```

### 9.2 高可用配置

```properties
debezium.source.offset.storage.topic=connect-offsets
debezium.source.offset.storage.replication.factor=3

debezium.source.max.retries=10
debezium.source.retry.delay.ms=1000
```

### 9.3 安全配置

```properties
debezium.source.database.ssl.enabled=true
debezium.source.database.ssl.mode=required

debezium.source.heartbeat.interval.ms=10000
```

---

## 10. 最佳实践

### 10.1 Topic 设计

```
# 命名规范
{业务域}.{schema}.{表名}
示例：
- finance.invoices
- erp.purchase_orders
- inventory.products
```

### 10.2 流式捕获选择

| 方式 | 适用场景 |
|------|----------|
| LogMiner | 普通场景，无需额外授权 |
| XStream | 高性能场景，需要 GoldenGate |
| OLR | 高性能场景，开源方案 |

### 10.3 检查清单

```properties
# 必需配置
✓ wal_level = LOGICAL (Postgres说法，对应Oracle为归档模式)
✓ supplemental_log_data_pk = YES
✓ supplemental_log_data_ui = YES

# Oracle 特有
✓ ARCHIVELOG 模式
✓ 补充日志启用
```
