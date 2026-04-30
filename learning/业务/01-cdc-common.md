# CDC 通用业务支持

本文档整理 CDC 变更数据捕获在业务支持层面的核心内容，适用于 MySQL、Oracle、PostgreSQL 等数据库。

---

## 1. 数据同步到 Kafka

### 1.1 Topic 设计

**Topic 命名规范**：

```
{database}.{schema}.{table}
示例：
- orders.order_items      # 订单明细表
- inventory.products    # 产品库存表
- user.user_profile     # 用户资料表
```

**Topic 分区策略**：

| 策略 | 说明 | 适用场景 |
|------|------|----------|
| 表级分区 | 一个表一个 Topic | 数据隔离要求高 |
| 库级分区 | 一个库一个 Topic | 减少 Topic 数量 |
| 哈希分区 | 按主键哈希 | 同一记录有序 |

**配置示例**：

```properties
# Topic 前缀
debezium.source.topic.prefix=inventory

# Topic 命名模板
debezium.source.topic.separator=.

# 分区策略（单表多分区）
debezium.source.partition.strategy=hash
debezium.source.partition.hash.fields=primary_key
```

### 1.2 消息格式

**Envelope 格式**：

```json
{
    "schema": {...},
    "payload": {
        "before": null,
        "after": {"id": 1, "name": "张三", "amount": 100},
        "op": "c",          // c=create, u=update, d=delete
        "ts_ms": 1699999999999,
        "source": {
            "version": "3.5.0",
            "connector": "mysql",
            "name": "inventory",
            "db": "orders",
            "table": "order_items"
        }
    }
}
```

**操作类型映射**：

| op | 说明 | before | after |
|---|------|--------|-------|
| `c` | 插入 | null | 有数据 |
| `u` | 更新 | 有数据 | 有数据 |
| `d` | 删除 | 有数据 | null |
| `r` | 快照读取 | null | 有数据 |

### 1.3 Schema Registry 集成

**Avro 格式配置**：

```properties
# 使用 Confluent Schema Registry
debezium.source.value.converter=io.confluent.connect.avro.AvroConverter
debezium.source.value.converter.schema.registry.url=http://schema-registry:8081
debezium.source.key.converter=io.confluent.connect.avro.AvroConverter
debezium.source.key.converter.schema.registry.url=http://schema-registry:8081
```

### 1.4 消息压缩

```properties
# Kafka 生产者配置
compression.type=snappy
# 可选：lz4, zstd, gzip
```

---

## 2. 数据目标集成

### 2.1 实时写入数据仓库

**写入 Snowflake**：

```properties
# Snowflake Sink 配置
transforms=unwrap
transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState
transforms.unwrap.drop.tombstones=false

# 消息格式
connector.class=com.snowflake.connectors.SnowflakeSinkConnector
topics=db.schema.table
snowflake.topic2table.map=db.schema.table:target_table
```

**写入 BigQuery**：

```properties
# BigQuery Sink 配置
connector.class=com.wepay.kafka.connect.bigquery.BigQuerySinkConnector
topics=db.schema.table
bigqury.project=project-id
bigquery.dataset=dataset_name
```

### 2.2 实时写入 Elasticsearch

**配置示例**：

```properties
# Elasticsearch Sink
connector.class=io.confluent.connect.elasticsearch.ElasticsearchSinkConnector
topics=db.schema.table
key.ignore=false
connection.url=http://elasticsearch:9200

# 索引命名
transforms=unwrap,extractKey
transforms.extractKey.type=org.apache.kafka.connect.transforms.ExtractField$Key
transforms.extractKey.field=id

# 索引名格式
transforms.extractKey.from=topic
# 结果：order_items-000001
```

### 2.3 写入 Redis

```properties
# Redis Sink
connector.class=com.insightops.kafka.connect.redis.RedisSinkConnector
redis.host=redis-server
redis.port=6379
topics=db.schema.table
transforms=unwrap,extractKey
transforms.unwrap.drop.tombstones=false
```

---

## 3. 数据质量保障

### 3.1 数据校验

**内置校验规则**：

| 规则 | 说明 | 配置 |
|------|------|------|
| Not Null | 非空校验 | 列级配置 |
| Data Type | 类型校验 | 自动 |
| Range | 范围校验 | 自定义 |
| Pattern | 格式校验 | 正则 |

**自定义校验**：

```java
// 自定义数据校验器
public class BusinessRuleValidator {
    public ValidationResult validate(Record record) {
        // 业务规则校验
        if (record.getAmount() < 0) {
            return ValidationResult.invalid("金额不能为负");
        }
        return ValidationResult.valid();
    }
}
```

### 3.2 数据清洗

**消息转换配置**：

```properties
# 字段过滤
transforms=filter,unwrap
transforms.filter.type=org.apache.kafka.connect.transforms.Filter
transforms.filter.condition=$(op == 'd')

# 字段重命名
transforms=rename
transforms.rename.type=org.apache.kafka.connect.transforms.RenameField$Value
transforms.rename.regex=old_name
transforms.rename.replacement=new_name

# 字段移除
transforms=dropFields
transforms.dropFields.type=org.apache.kafka.connect.transforms.ReplaceField$Value
transforms.dropFields.blacklist=password,ssn,credit_card
```

### 3.3 数据修复

**失败消息处理**：

```properties
# 死信队列配置
errors.tolerance=true
errors.deadletterqueue.topic.name=dlq-topic
errors.deadletterqueue.topic.replication.factor=1
errors.deadletterqueue.topic.partition.count=3

# 错误策略
errors.retry.timeout.ms=300000
errors.retry.delay.ms=1000
```

---

## 4. 业务连续性

### 4.1 断点续传

**偏移量存储**：

```properties
# Kafka 偏移量存储
debezium.source.offset.storage.topic=connect-offsets
debezium.source.offset.storage.replication.factor=3
debezium.source.offset.storage.partitions=1
```

**恢复场景**：

| 场景 | 处理方式 |
|------|----------|
| 网络中断 | 从上次偏移量自动恢复 |
| 消费积压 | 跳过过期数据或重新消费 |
| Schema 变更 | 从变更点重新处理 |
| 长时间中断 | 重新执行快照 |

### 4.2 高可用部署

**多实例部署**：

```
┌─────────────┐      ┌─────────────┐
│  Connector │      │  Connector │
│  Instance1 │      │  Instance2 │
└──────┬──────┘      └──────┬──────┘
       │                    │
       └────────┬───────────┘
                ▼
         ┌─────────────┐
         │   Kafka    │
         └─────────────┘
```

**故障转移配置**：

```properties
# 故障转移
debezium.source.max.retries=10
debezium.source.retry.delay.ms=1000

# 健康检查
debezium.healthcheck.enabled=true
debezium.healthcheck.topic=health
```

### 4.3 灾备方案

**跨机房部署**：

```properties
# 主备机房配置
debezium.source.offset.storage.topic=connect-offsets
debezium.source.offset.storage.replication.factor=3

# Schema 历史跨机房
debezium.source.schema.history.internal.topic=connect-schema-history
debezium.source.schema.history.internal.replication.factor=3
```

---

## 5. 数据安全

### 5.1 敏感字段脱敏

**脱敏规则**：

| 字段类型 | 处理方式 | 示例 |
|----------|----------|------|
| 密码 | 哈希或掩码 | `***` |
| 手机号 | 部分掩码 | `138****1234` |
| 身份证 | 部分掩码 | `310***********1234` |
| 银行卡 | 部分掩码 | `****1234` |
| 邮箱 | 部分掩码 | `a***@example.com` |

**配置示例**：

```properties
# 字段脱敏
transforms=mask
transforms.mask.type=org.apache.kafka.connect.transforms.MaskField$Value
transforms.mask.fields=password,ssn,credit_card

# 信用卡掩码
transforms.maskCreditCard.type=io.debezium.transforms.MaskCreditCard
transforms.maskCreditCard.fields=credit_card
```

### 5.2 数据加密传输

```properties
# SSL 加密
debezium.source.database.ssl.enabled=true
debezium.source.database.ssl.mode=required

# Kafka SSL
security.protocol=SSL
ssl.truststore.location=/path/to/truststore.jks
ssl.keystore.location=/path/to/keystore.jks
```

### 5.3 权限控制

```properties
# Kafka ACL
allow.read.topic=db.schema.table
allow.write.topic=db.schema.table

# 限流
debezium.source.max.batch.size=1024
debezium.source.poll.interval.ms=1000
```

---

## 6. 端到端一致性

### 6.1 一致性语义

| 语义 | 说明 | 适用场景 |
|------|------|----------|
| At-Least-Once | 至少一次 | 允许重复 |
| Exactly-Once | 精确一次 | 金融交易 |
| At-Most-Once | 至多一次 | 允许丢失 |

### 6.2 幂等性保障

**消费端幂等性设计**：

```java
// 基于数据库唯一键的幂等性
public class IdempotentConsumer {
    public void consume(ChangeEvent event) {
        String idempotentKey = generateKey(event);
        
        // Redis 去重
        if (redis.setnx(idempotentKey, "1", Duration.ofDays(7))) {
            processEvent(event);
        }
    }
}
```

**幂等性键设计**：

| 策略 | 键格式 | 适用场景 |
|------|--------|----------|
| 业务主键 | `${table}:${pk}` | 有业务主键 |
| 事务ID | `${transactionId}:${lsn}` | 有事务ID |
| 时间戳 | `${ts_ms}:${table}:${pk}` | 无事务ID |

### 6.3 事务边界

```properties
# 发送事务事件
debezium.source.transaction.topic=transaction-events
debezium.source.transaction.boundary.enabled=true

# 事务超时
debezium.source.transaction.timeout.ms=30000
```

---

## 7. 性能与延迟

### 7.1 延迟要求

**常见 SLA**：

| 场景 | 延迟要求 |
|------|----------|
| 实时分析 | < 1秒 |
| 业务监控 | < 5秒 |
| 数据同步 | < 10秒 |
| 审计日志 | < 30秒 |

### 7.2 延迟监控

```properties
# 延迟监控
debezium.metrics.meter.enabled=true
debezium.metrics.meter.interval=30
```

**监控指标**：

| 指标 | 说明 | 告警阈值 |
|------|------|----------|
| `captureLag` | 捕获延迟 | > 60s |
| `messageLag` | 消息延迟 | > 10s |
| `OffsetLag` | 消费延迟 | > 1000 |

### 7.3 吞吐量优化

```properties
# 批量处理
debezium.source.max.batch.size=4096
debezium.source.poll.interval.ms=100

# 队列大小
debezium.source.max.queue.size.in.bytes=102400000

# 并行处理
debezium.source.parallel.worker.count=4
```

---

## 8. 业务场景

### 8.1 数据迁移

**场景**：从旧系统迁移到新系统

**方案**：

```
1. 启动 CDC 捕获增量
2. 执行全量快照
3. 等待快照完成
4. 切换业务到新系统
5. 停止 CDC
```

**配置**：

```properties
debezium.source.snapshot.mode=initial
debezium.source.include.schema.changes=true
debezium.source.topic.prefix=migration
```

### 8.2 实时分析

**场景**：实时数据同步到 ClickHouse/Doris

**方案**：

```
Database → CDC → Kafka → Flink → ClickHouse → 实时报表
```

**配置**：

```properties
debezium.source.snapshot.mode=when_needed
debezium.source.max.batch.size=4096
debezium.source.transforms=unwrap
```

### 8.3 微服务同步

**场景**：微服务间数据共享

**方案**：

```
订单服务 → CDC → Kafka → 通知服务/库存服务/用户服务
```

**配置**：

```properties
# 表过滤
debezium.source.table.include.list=orders\\.order,users\\.user

# 多消费者
debezium.source.topic.prefix=microservice
```

### 8.4 审计日志

**场景**：记录所有数据变更

**方案**：

```
业务库 → CDC → Kafka → 审计系统
```

**配置**：

```properties
debezium.source.snapshot.mode=schema_only
debezium.source.include.schema.changes=true
debezium.source.topic.prefix=audit

# 保留审计数据
debezium.source.max.queue.size.in.bytes=204800000
```

---

## 9. 监控与告警

### 9.1 核心监控指标

| 指标 | 说明 | 告警阈值 |
|------|------|----------|
| `captureLag` | 捕获延迟 | > 60s |
| `messageLag` | 消息延迟 | > 10s |
| `errorCount` | 错误数 | > 0 |
| `snapshotRunning` | 快照进行中 | 长时间运行 |

### 9.2 JMX 监控

```properties
debezium.source.jmx.enabled=true
debezium.source.jmx.port=9012
```

### 9.3 Prometheus 集成

```properties
debezium.metrics.meter.enabled=true
debezium.metrics.meter.name=debezium-metrics
```

---

## 10. 生产环境配置

### 10.1 高吞吐配置

```properties
debezium.source.max.batch.size=4096
debezium.source.poll.interval.ms=100
debezium.source.max.queue.size.in.bytes=204800000
debezium.source.buffer.size.for.binlog.reader=65536
```

### 10.2 高可用配置

```properties
debezium.source.offset.storage.topic=connect-offsets
debezium.source.offset.storage.replication.factor=3

debezium.source.schema.history.internal.topic=connect-schema-history
debezium.source.schema.history.internal.replication.factor=3

debezium.source.max.retries=10
debezium.source.retry.delay.ms=1000
```

### 10.3 安全配置

```properties
debezium.source.database.ssl.enabled=true
debezium.source.database.ssl.mode=required

debezium.source.heartbeat.interval.ms=10000
```
