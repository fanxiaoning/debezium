# PostgreSQL 业务支持

本文档整理 PostgreSQL CDC 在业务支持层面的核心内容。

---

## 1. 业务场景

### 1.1 数据迁移

**场景**：从旧 PostgreSQL 迁移到新系统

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
debezium.source.snapshot.mode=initial
debezium.source.include.schema.changes=true
debezium.source.topic.prefix=migration
```

### 1.2 实时数据分析

**场景**：实时数据同步到 ClickHouse/Doris

**方案**：

```
PostgreSQL → CDC → Kafka → Flink → ClickHouse → 实时报表
```

**配置**：

```properties
debezium.source.snapshot.mode=when_needed
debezium.source.max.batch.size=4096
debezium.source.incremental.snapshot.enabled=true
```

### 1.3 数据审计

**场景**：记录所有数据变更

**配置**：

```properties
debezium.source.snapshot.mode=schema_only
debezium.source.include.schema.changes=true
debezium.source.topic.prefix=audit
```

### 1.4 多租户同步

**场景**：SaaS 多租户数据隔离

**配置**：

```properties
# 按租户过滤
debezium.source.table.include.list=tenant_1\\..*,tenant_2\\..*
debezium.source.schema.include.list=tenant_1,tenant_2
```

---

## 2. 业务规则

### 2.1 表级过滤

```properties
# 只同步指定表
debezium.source.table.include.list=orders\\.order,users\\.user,inventory\\.product

# 排除日志表
debezium.source.table.exclude.list=.*\\.log_.*
```

### 2.2 Schema 过滤

```properties
# 只同步特定 Schema
debezium.source.schema.include.list=orders,users,inventory

# 排除系统 Schema
debezium.source.schema.exclude.list=pg_catalog,information_schema
```

### 2.3 行级过滤

```properties
# 只同步活跃数据
transforms=filter
transforms.filter.condition=$(value:status == 'active')

# 排除已删除
transforms=filter
transforms.filter.condition=$(op != 'd')
```

---

## 3. 数据质量

### 3.1 数据类型处理

| PostgreSQL 类型 | 处理方式 |
|----------------|----------|
| JSON/JSONB | 自动转换为 JSON |
| UUID | 转换为字符串 |
| ARRAY | 转换为 JSON 数组 |
| HSTORE | 转换为 Map |

### 3.2 数据清洗

```properties
# 字段转换
transforms=unwrap,cast
transforms.cast.type=org.apache.kafka.connect.transforms.Cast$Value

# 时间处理
debezium.source.time.precision.mode=adaptive_time_microseconds
```

### 3.3 失败处理

```properties
errors.tolerance=true
errors.deadletterqueue.topic.name=postgres_dlq
errors.retry.timeout.ms=300000
```

---

## 4. 业务连续性

### 4.1 断点续传

**基于 LSN 的恢复**：

```properties
# 偏移量示例
{
    "lsn": "0/15D6E98",
    "lsn_commit": "0/15D6E90",
    "txid": 1234
}
```

### 4.2 复制槽管理

```properties
# 防止槽被删除
debezium.source.slot.drop.on.stop=false

# 槽保留
debezium.source.slot.max.retries=10
```

### 4.3 高可用

**Patroni + HAProxy**：

```properties
debezium.source.database.hostname=haproxy_host
debezium.source.database.port=5432
debezium.source.max.retries=10
```

---

## 5. 数据安全

### 5.1 敏感字段脱敏

```properties
# 字段掩码
transforms=mask
transforms.mask.type=org.apache.kafka.connect.transforms.MaskField$Value
transforms.mask.fields=password,credit_card,ssn

# 掩码配置
transforms.mask.negate=false
```

### 5.2 数据加密

```properties
# SSL 连接
debezium.source.database.ssl.enabled=true
debezium.source.database.ssl.mode=require

# 证书验证
debezium.source.database.ssl.certificate.verification=verify-full
```

---

## 6. 性能与延迟

### 6.1 延迟要求

| 场景 | 延迟要求 |
|------|----------|
| 实时分析 | < 1秒 |
| 数据仓库 | < 30秒 |
| 审计日志 | < 60秒 |

### 6.2 吞吐量优化

```properties
# 批量配置
debezium.source.max.batch.size=4096
debezium.source.poll.interval.ms=100

# 复制槽配置
debezium.source.slot.poll.interval.ms=100
debezium.source.slot.max.retries=10
```

### 6.3 WAL 保留

```sql
-- 保留足够 WAL
ALTER SYSTEM SET wal_keep_size = 1GB;

-- 归档配置
ALTER SYSTEM SET archive_mode = always;
```

---

## 7. 监控告警

### 7.1 核心指标

| 指标 | 说明 | 告警阈值 |
|------|------|----------|
| `lsn_lag` | LSN 延迟 | > 60s |
| `transactionLag` | 事务延迟 | > 30s |
| `errorCount` | 错误数 | > 0 |

### 7.2 监控查询

```sql
-- 查看复制延迟
SELECT * FROM pg_stat_replication;

-- 查看复制槽
SELECT * FROM pg_replication_slots;

-- WAL 状态
SELECT pg_current_wal_lsn();
```

---

## 8. 故障处理

### 8.1 常见问题

| 问题 | 原因 | 解决方案 |
|------|------|----------|
| 无事件 | 复制槽不存在 | 创建复制槽 |
| 延迟大 | WAL 被删除 | 增加 wal_keep_size |
| OOM | 缓冲区过大 | 调整 buffer.size |

### 8.2 权限问题

```sql
-- 创建复制用户
CREATE USER replicator WITH REPLICATION PASSWORD 'password';
GRANT CONNECT ON DATABASE mydb TO replicator;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO replicator;
```

---

## 9. 生产配置

### 9.1 高吞吐配置

```properties
debezium.source.max.batch.size=4096
debezium.source.poll.interval.ms=100
debezium.source.fetch.size=10000
```

### 9.2 高可用配置

```properties
debezium.source.offset.storage.topic=connect-offsets
debezium.source.offset.storage.replication.factor=3

debezium.source.slot.drop.on.stop=false
debezium.source.max.retries=10
```

### 9.3 安全配置

```properties
debezium.source.database.ssl.enabled=true
debezium.source.database.ssl.mode=require

debezium.source.heartbeat.interval.ms=10000
```

---

## 10. 最佳实践

### 10.1 Topic 设计

```
# 命名规范
{schema}.{table}
示例：
- public.orders
- inventory.products
- analytics.events
```

### 10.2 逻辑复制配置

```sql
-- 必需配置
ALTER SYSTEM SET wal_level = logical;
ALTER SYSTEM SET max_replication_slots = 10;
ALTER SYSTEM SET max_wal_senders = 10;
ALTER SYSTEM SET wal_keep_size = 1GB;
```

### 10.3 检查清单

```properties
# 必需配置
✓ wal_level = logical
✓ max_replication_slots >= 1
✓ max_wal_senders >= 1
✓ wal_keep_size >= 1GB

# 推荐配置
✓ SSL 启用
✓ 复制槽持久化
```

### 10.4 插件选择

| 插件 | 适用场景 |
|------|----------|
| pgoutput | PostgreSQL 10+，推荐 |
| decoderbufs | 需要高性能 |
| wal2json | 调试方便 |
