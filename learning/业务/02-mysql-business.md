# MySQL 业务支持

本文档整理 MySQL CDC 在业务支持层面的核心内容。

---

## 1. 业务场景

### 1.1 数据迁移

**场景**：从旧 MySQL 迁移到新系统

**方案**：

```
1. 启动 CDC 捕获增量数据
2. 执行全量快照
3. 等待快照完成
4. 切换业务读源到新系统
5. 停止 CDC
```

**配置**：

```properties
debezium.source.snapshot.mode=initial
debezium.source.include.schema.changes=true
debezium.source.topic.prefix=migration
```

### 1.2 实时数据同步

**场景**：业务库实时同步到数据仓库

**方案**：

```
MySQL → CDC → Kafka → Flink → ClickHouse
```

**配置**：

```properties
debezium.source.snapshot.mode=never
debezium.source.include.schema.changes=false
debezium.source.transforms=unwrap
debezium.source.transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState
```

### 1.3 数据审计

**场景**：记录所有数据变更用于审计

**配置**：

```properties
debezium.source.snapshot.mode=schema_only
debezium.source.include.schema.changes=true
debezium.source.topic.prefix=audit
```

### 1.4 微服务数据共享

**场景**：多个微服务共享数据

```
订单服务 MySQL → CDC → Kafka → 通知服务 / 库存服务 / 用户服务
```

**配置**：

```properties
# 表过滤
debezium.source.table.include.list=orders\\.order,orders\\.order_item

# 事务保证
debezium.source.transaction.boundary.enabled=true
```

### 1.5 实时搜索索引更新

**场景**：数据实时同步到 Elasticsearch

```
MySQL → CDC → Kafka → Logstash → Elasticsearch
```

**配置**：

```properties
debezium.source.topic.prefix=search
debezium.source.transforms=unwrap,extractKey
```

---

## 2. 业务规则

### 2.1 表级过滤

```properties
# 只同步指定表
debezium.source.table.include.list=orders\\.order,users\\.user,inventory\\.product

# 排除指定表
debezium.source.table.exclude.list=orders\\.order_log,logs\\.*
```

### 2.2 行级过滤

```properties
# 只同步活跃数据
debezium.source.transforms=filter
debezium.source.transforms.filter.condition=$(value:status == 'active')

# 排除已删除数据
debezium.source.transforms.filter.condition=$(op != 'd' OR value:is_deleted == false)
```

### 2.3 列级过滤

```properties
# 过滤敏感列
transforms=dropFields
transforms.dropFields.type=org.apache.kafka.connect.transforms.ReplaceField$Value
transforms.dropFields.blacklist=password,credit_card,ssn

# 重命名列
transforms=rename
transforms.rename.type=org.apache.kafka.connect.transforms.RenameField$Value
transforms.rename.regex=old_column
transforms.rename.replacement=new_column
```

---

## 3. 数据质量

### 3.1 数据校验

**时间字段校验**：

```json
// 校验 create_time <= update_time
{
    "validate": "create_time <= update_time"
}
```

**业务规则校验**：

```java
// 自定义校验器
public class OrderValidator implements Validator {
    public void validate(Record record) {
        if (record.getAmount() <= 0) {
            throw new ValidationException("订单金额必须大于0");
        }
    }
}
```

### 3.2 数据修复策略

| 问题 | 处理策略 | 配置 |
|------|----------|------|
| 数据为空 | 跳过/默认值 | `transforms.unwrap.default.values=...` |
| 数据超长 | 截断/报错 | 数据清洗 |
| 类型错误 | 跳过/默认类型 | `decimal.handling.mode=double` |

### 3.3 失败处理

```properties
errors.tolerance=true
errors.deadletterqueue.topic.name=order_dlq
errors.retry.timeout.ms=300000
```

---

## 4. 业务连续性

### 4.1 断点续传

**基于 GTID 的恢复**：

```properties
# 启用 GTID
debezium.source.gtid.enabled=true

# 偏移量示例
{
    "gtid": "uuid:1-100",
    "ts_sec": 1234567890
}
```

### 4.2 故障恢复

| 场景 | 恢复方式 |
|------|----------|
| 网络中断 | 从 GTID 自动恢复 |
| MySQL 重启 | 从偏移量恢复 |
| 长时间中断 | 重新快照 |

### 4.3 高可用

**MySQL Router 集成**：

```properties
# 连接 Router 端口
debezium.source.database.hostname=127.0.0.1
debezium.source.database.port=6446  # 读写端口
```

---

## 5. 数据安全

### 5.1 敏感字段脱敏

```properties
# 字段掩码
transforms=mask
transforms.mask.type=org.apache.kafka.connect.transforms.MaskField$Value
transforms.mask.fields=password,credit_card,ssn,mobile

# 手机号部分掩码 (138****1234)
transforms=maskMobile
transforms.maskMobile.type=io.debezium.transforms.MaskMobile
transforms.maskMobile.fields=mobile
```

### 5.2 数据加密

```properties
# MySQL SSL 连接
debezium.source.database.ssl.enabled=true
debezium.source.database.ssl.mode=required

# Kafka SSL
security.protocol=SSL
```

---

## 6. 性能与延迟

### 6.1 延迟要求

| 场景 | 延迟要求 |
|------|----------|
| 实时搜索 | < 1秒 |
| 业务监控 | < 5秒 |
| 数据仓库 | < 30秒 |

### 6.2 延迟监控

```properties
debezium.source.jmx.enabled=true
debezium.metrics.meter.enabled=true

# 关键指标
# - binlog_connector_secondsBehindMaster
# - binlog_connector_records_lag
```

### 6.3 吞吐量优化

```properties
# 批量配置
debezium.source.max.batch.size=4096
debezium.source.poll.interval.ms=100

# 缓冲区
debezium.source.buffer.size.for.binlog.reader=65536
debezium.source.binlog.buffer.size=8192000
```

---

## 7. 监控告警

### 7.1 核心指标

| 指标 | 说明 | 告警阈值 |
|------|------|----------|
| `secondsBehindMaster` | 主从延迟 | > 300s |
| `errorCount` | 错误数 | > 0 |
| `running` | 运行状态 | false |

### 7.2 监控查询

```sql
-- 查看延迟
SHOW SLAVE STATUS\G

-- 查看 GTID
SHOW MASTER STATUS;
SELECT @@GLOBAL.gtid_executed;
```

---

## 8. 故障处理

### 8.1 常见问题

| 问题 | 原因 | 解决方案 |
|------|------|----------|
| 无事件 | binlog 未开启 | 启用 binlog_format=ROW |
| 延迟大 | 大事务 | 拆分事务 |
| 连接失败 | 权限不足 | 授予 REPLICATION 权限 |
| 数据重复 | GTID 未启用 | 启用 GTID |

### 8.2 权限要求

```sql
-- 最小权限
GRANT SELECT, RELOAD, SHOW DATABASES ON *.* TO 'debezium'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
```

---

## 9. 生产配置

### 9.1 高吞吐配置

```properties
debezium.source.max.batch.size=4096
debezium.source.poll.interval.ms=100
debezium.source.buffer.size.for.binlog.reader=65536

# 并行处理
debezium.source.parallel.thread.model=per-schema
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
{业务域}.{表名}
示例：
- orders.order
- inventory.product
- user.profile
```

### 10.2 消息格式选择

| 格式 | 适用场景 |
|------|----------|
| JSON | 调试方便，字段灵活 |
| Avro | 高性能，Schema 管理 |
| Protobuf | 高性能，跨语言 |

### 10.3 检查清单

```properties
# 必需配置
✓ binlog_format=ROW
✓ gtid_mode=ON
✓ server_id 已设置

# 推荐配置
✓ binlog_row_image=MINIMAL
✓ binlog_checksum=CRC32
```
