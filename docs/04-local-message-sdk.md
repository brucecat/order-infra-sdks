# 04 — 本地消息表 SDK（XxlJob + 重试 + 死信 + T+1 对账）

## 1. 订单场景

**场景：订单创建后通知下游（库存、积分、通知）。**

创建订单时，需要同时：

1. 在 `t_order` 插入订单；
2. 向 `order.created` 发送消息，通知库存冻结、积分预占、通知服务。

如果先写 DB 再发 MQ：DB 提交后发 MQ 失败 → 下游永远不知道订单存在。
如果先发 MQ 再写 DB：MQ 发出后 DB 回滚 → 下游处理了不存在的订单。

本 SDK 采用**本地消息表（Transactional Outbox）**：在订单事务内把消息一并写入 `t_local_message`，事务提交后由 XxlJob 定时扫描并发送，保证"订单存在 ⇔ 消息最终送达"的最终一致。

消息表关键字段：

| 字段 | 说明 |
|---|---|
| `id` | 主键 |
| `biz_type` / `biz_id` | `ORDER_CREATED` / orderId |
| `topic` | `order.created` |
| `payload` | 消息体 JSON |
| `status` | `PENDING` / `SENT` / `FAILED` / `DEAD` |
| `retry_count` | 已重试次数 |
| `next_retry_time` | 下次重试时间（退避） |
| `created_at` / `updated_at` | 时间戳 |

---

## 2. 流程说明

流程图见 [diagrams/04-local-message-flow.svg](diagrams/04-local-message-flow.svg)。

### 2.1 主链路

```text
① @Transactional 业务事务
   ├─ INSERT t_order
   └─ INSERT t_local_message(status=PENDING, biz_id=orderId)
        │ 同一事务提交 → 原子性保证
        ▼
② XxlJob: scanPendingMessages（每 10s）
   ├─ 批量查询 PENDING 且 next_retry_time <= now
   ├─ CAS 抢占：PENDING → PROCESSING（防多实例并发重复发送）
   └─ 调用 MessageSender 发送到 Kafka
        │
        ├─ 成功 → status = SENT，记录 sent_at
        │
        └─ 失败 → retry_count + 1
                ├─ retry_count <= 3 → 计算退避，next_retry_time = now + backoff
                └─ retry_count > 3 → status = DEAD
                        ├─ 投递到死信队列 order.created.dlq
                        └─ 发送告警消息到 alarm.topic（模拟人工告警）
```

### 2.2 消费端重试 + Redis 幂等（下游侧）

本地消息表（生产端）只保证「消息最终送达」，由于重试、rebalance、崩溃恢复，消息**必然会被重复投递**。消费端必须自己做幂等，SDK 提供基于 Redis 的两阶段幂等能力，业务零侵入。

```text
下游消费 order.created
   │
   ├─ ① Redis 幂等前置判断（key = sdk:msg:consumed:{topic}:{messageId}）
   │     ├─ 已存在 DONE   → 直接 ack，跳过业务（已处理过）
   │     ├─ 已存在 PROCESSING → 说明其他实例正在处理，暂不重复执行
   │     └─ 不存在 → SET NX PROCESSING（短 TTL）
   │
   ├─ ② 执行业务（仍按 orderId 唯一键兜底，防止极端竞态）
   │
   ├─ ③ 成功 → SET DONE（长 TTL）→ ack
   │
   └─ ④ 失败 → 消费端重试，最多 3 次（指数退避）
             └─ 3 次仍失败 → 投递 order.created.dlq + alarm.topic
```

**为什么用 PROCESSING / DONE 两阶段而不是一个 SETNX：**

| 崩溃时机 | 单 SETNX 方案 | 两阶段方案 |
|---|---|---|
| 设置键后、业务完成前 | 键已存在，重投被跳过 → **业务数据丢失** | PROCESSING 短 TTL 到期后自动重放 |
| 业务成功后、写 DONE 前 | 键可能已过期 → 业务被重复执行 | DONE 长 TTL，重投直接跳过 |

> SDK 侧的 `retry_count` 记录的是**发送重试**；消费端重试是下游侧独立计数，两者不共用。

### 2.3 T+1 凌晨对账

```text
③ XxlJob: reconcileMessages（每天 02:00）
   ├─ 扫描前一天（T 日）创建的全部消息
   ├─ 对比：DB 消息状态 vs 下游回执表 / MQ 消费确认
   ├─ 汇总异常：SENT 未消费、PROCESSING 卡住、DEAD 数量
   ├─ 生成对账报告（数量 + 明细 + 按 biz_type 分组）
   └─ 若异常数 > 0 → 发送告警消息到 alarm.topic（模拟人工告警）
```

**关键设计点**

1. **同库同事务**：消息表必须与 `t_order` 在同一数据库，才能共享事务。
2. **CAS 抢占**：扫描后先把状态改为 PROCESSING 再发送，避免多实例重复发送。
3. **退避重试**：`next_retry_time = now + base * 2^(retryCount-1)`，避免雪崩。
4. **死信 + 告警**：3 次失败后消息不再自动重试，进入 DLQ 并通知人工介入。
5. **对账幂等**：对账任务重复执行结果一致，报告按 `T 日 + biz_type` 幂等落库。
6. **告警模拟**：按需求仅向专用 `alarm.topic` 发一条结构化消息，不接真实告警系统。

---

## 3. 方案对比分析

| 方案 | 可靠性 | 延迟 | 复杂度 | 技术依赖 | 适用 |
|---|---|---|---|---|---|
| 直接发 MQ | 低（双写不一致） | 毫秒级 | 低 | MQ | 允许丢失的通知类 |
| **本地消息表 + 轮询（本 SDK）** | **高** | 秒级 | 中 | DB + MQ + XxlJob | 订单/资金等可靠场景 |

**消费端幂等方案对比：**

| 方案 | 重复处理风险 | 崩溃恢复 | 依赖 | 适用 |
|---|---|---|---|---|
| 无幂等 | 高 | 会重复执行 | 无 | 不允许 |
| 仅业务唯一键 | 低，但每次都要查库 | 可靠 | DB | 简单场景 |
| 单 SETNX | 中：业务完成前崩溃会丢失 | 不可靠 | Redis | 不推荐 |
| **PROCESSING / DONE 两阶段（本 SDK）** | **低** | **可靠：短 TTL 重放 + 长 TTL 跳过** | Redis + DB 唯一键 | 订单/资金等可靠场景 |
| RocketMQ 事务消息 | 高 | 毫秒级 | 中高 | RocketMQ | 已用 RocketMQ 且追求低延迟 |
| Outbox + Debezium CDC | 高 | 亚秒级 | 高 | Debezium/Kafka Connect | 已有 CDC 平台 |
| 定时任务全量补偿 | 中 | 分钟级 | 低 | DB | 兜底手段 |

**为什么选本地消息表：**

- 不依赖特定 MQ 的事务能力（Kafka 无原生事务消息），通用性强；
- 与订单主表同事务，原子性由数据库保证，实现简单可靠；
- 消息状态落库，天然可查询、可对账、可人工干预；
- 代价是秒级延迟和定时扫描的数据库压力，需通过批量扫描 + 索引 + 分片控制。

---

## 4. 关键取舍

| 取舍点 | 决策 | 理由 |
|---|---|---|
| 消息表位置 | 与业务表同库 | 保证同事务原子性；分库则无法保证 |
| 扫描方式 | XxlJob 定时批量 + 索引 | 简单可控；实时性要求更高时可换成 CDC |
| 并发安全 | CAS 抢占 PENDING→PROCESSING | 防止多实例重复发送 |
| 重试次数 | 发送 3 次 + 消费 3 次 | 超过 3 次大概率是持久性错误，继续重试无意义 |
| 失败终态 | DEAD + DLQ + 告警 | 人工介入，避免无限重试拖垮系统 |
| 对账时间 | T+1 凌晨 02:00 | 业务低峰期，且当天数据已稳定 |
| 告警方式 | alarm.topic 消息（模拟） | 按需求，不引入真实告警通道 |
| 卡住消息 | PROCESSING 超时回收 | 防止实例宕机导致消息永久卡住（Stage 1 实现） |
| 消费端幂等 | Redis 两阶段键 + 业务唯一键兜底 | 单 SETNX 在"设置后、业务完成前"崩溃会丢业务数据；两阶段用短 TTL 重放 + 长 TTL 跳过解决 |
| 幂等键 | `messageId`（消息表主键）而非 `orderId` | 同一订单可能有多条不同业务消息；用 messageId 粒度更精确 |

---

## 5. 使用示例（Stage 1 实现后的目标 API）

### 5.1 配置

```yaml
sdk:
  local-message:
    enabled: true
    datasource: ${SPRING_DATASOURCE_URL}
    table: t_local_message
    scan-cron: "0/10 * * * * ?"       # 每 10 秒扫描
    scan-batch-size: 200
    max-retry: 3
    backoff-base-ms: 1000             # 1s, 2s, 4s
    processing-timeout-min: 5         # PROCESSING 超时回收
    dead-letter-topic: order.created.dlq
    alarm-topic: alarm.topic
    reconcile-cron: "0 0 2 * * ?"     # T+1 凌晨 2 点对账
    consumer:
      idempotency-enabled: true
      redis-key-prefix: sdk:msg:consumed
      processing-ttl: 5m              # 处理中短 TTL：崩溃后自动重放
      done-ttl: 7d                    # 已完成长 TTL：重投直接跳过
```

### 5.2 业务代码：事务内落消息

```java
@Service
public class OrderCreateService {

    private final OrderMapper orderMapper;
    private final LocalMessageTemplate messageTemplate;

    public OrderCreateService(OrderMapper orderMapper, LocalMessageTemplate messageTemplate) {
        this.orderMapper = orderMapper;
        this.messageTemplate = messageTemplate;
    }

    @Transactional
    public Order createOrder(OrderCreateCmd cmd) {
        Order order = Order.from(cmd);
        orderMapper.insert(order);

        // 在同一事务内落本地消息表
        messageTemplate.sendInTx(
            "ORDER_CREATED",
            order.getOrderId(),
            "order.created",
            Map.of("orderId", order.getOrderId(), "amount", order.getAmount())
        );
        return order;
    }
}
```

### 5.3 消费端代码：SDK 屏蔽幂等细节

```java
// 业务只写处理逻辑，幂等由 SDK 前置拦截
@KafkaListener(topics = "order.created", groupId = "inventory-order-created")
@IdempotentConsumer(topic = "order.created")   // SDK：PROCESSING / DONE 两阶段键
public void onOrderCreated(OrderCreatedEvent event, MessageId id) {
    // 能进到这里，说明 SDK 已确认该消息未处理过
    // 仍建议业务按 orderId 做唯一键兜底，防极端竞态
    stockService.freezeIfAbsent(event.orderId(), event.skuId());
}
```

### 5.4 告警消息样例（发到 `alarm.topic`）

```json
{
  "alarmType": "LOCAL_MESSAGE_DEAD",
  "bizType": "ORDER_CREATED",
  "messageId": 88231,
  "orderId": "ORD-20261208-0001",
  "reason": "send failed after 3 retries",
  "occurredAt": "2026-12-08T10:05:12"
}
```

T+1 对账告警样例：

```json
{
  "alarmType": "LOCAL_MESSAGE_RECONCILE",
  "reconcileDate": "2026-12-08",
  "total": 10000,
  "sentButNotConsumed": 3,
  "dead": 1,
  "stuckProcessing": 0,
  "occurredAt": "2026-12-09T02:00:01"
}
```

---

## 6. 边界与扩展点

| 类型 | 接口 | 作用 | 默认实现（Stage 1） |
|---|---|---|---|
| 扩展点 | `MessageRepository` | 消息表 CRUD / CAS 抢占 | `JdbcMessageRepository` |
| 扩展点 | `MessageSender` | 发送到 MQ | `KafkaMessageSender` |
| 扩展点 | `RetryPolicy` | 重试次数与退避策略 | `ExponentialBackoffPolicy` |
| 扩展点 | `DeadLetterHandler` | 死信投递 | `KafkaDeadLetterHandler` |
| 扩展点 | `AlarmNotifier` | 告警通道 | `KafkaAlarmNotifier`（发 alarm.topic） |
| 扩展点 | `MessageReconciler` | T+1 对账逻辑 | 默认实现 |
| 扩展点 | `ConsumerIdempotencyGuard` | 消费端 Redis 两阶段幂等（PROCESSING / DONE） | `RedisIdempotencyGuard` |
| 门面 | `LocalMessageTemplate` | 事务内落消息入口 | 默认实现 |

**明确不负责**：下游业务逻辑本身（SDK 只提供幂等前置拦截）、XxlJob 调度中心部署、消息表建表 SQL（提供 DDL 示例）、真实告警通道接入。

---

## 7. 典型应用场景与详细案例

前面章节讲的是"本地消息表 + 消费端 Redis 幂等"的机制，本章给出五个订单场景，说明它解决的具体问题。每个场景按「业务背景 → 痛点 → SDK 介入 → 效果」展开。

### 7.1 订单创建：一次下单，三个下游可靠通知

**业务背景**

用户下单 `ORD-20261208-0001`，系统在创建订单的同时要通知库存冻结、积分预占、买家通知三个下游。

**痛点**

先写 DB 再发 MQ：DB 提交后 MQ 抖动，三个下游永远不知道订单存在；先发 MQ 再写 DB：MQ 发出后 DB 回滚，下游处理了一个不存在的订单。两种顺序都有数据不一致窗口。

**SDK 介入**

在一个 `@Transactional` 里同时 `INSERT t_order` 和 `INSERT t_local_message(status=PENDING)`，同库同事务保证原子性。10:00:10 XxlJob 扫描到 PENDING 消息，CAS 抢占为 PROCESSING 后发送到 `order.created`，成功置 SENT。若 MQ 当时不可用，消息仍安全躺在表里，恢复后补发。

**效果**

"订单存在 ⇔ 消息最终送达"由数据库事务保证，不再依赖 MQ 的可用性。

### 7.2 支付成功：发货链路的可靠推进

**业务背景**

支付回调到达后，要创建发货单、扣减实物库存、发送支付成功短信。

**痛点**

三个下游耗时差异大（发货单 200ms、库存 500ms、短信 2s），任何一个失败都不应拖垮其他；短信服务抖动不应导致库存没扣。

**SDK 介入**

支付服务在同一事务内落 `ORDER_PAID` 消息，下游各自消费、各自幂等。库存和发货先完成，短信失败进入重试队列，最多 3 次后进 DLQ + 告警，不影响前两步。

**效果**

链路解耦，一个下游的故障被隔离在自己的消息里；关键操作（库存、发货）不受非关键操作（短信）拖累。

### 7.3 超时取消：库存回滚的可靠执行

**业务背景**

订单 30 分钟未支付自动取消，需要释放冻结的库存、退还优惠券。

**痛点**

取消动作由定时任务触发，如果消息丢失，库存永久冻结，实际可售库存越来越少。

**SDK 介入**

定时任务在取消订单的事务内落 `ORDER_CANCELLED` 消息；库存服务消费时先查 Redis 幂等键 `sdk:msg:consumed:order.cancelled:{messageId}`，确认未处理才释放库存，并用 `UPDATE ... WHERE status='FROZEN'` 做业务唯一键兜底。

**效果**

库存冻结与释放形成闭环，不会因消息重复而"释放两次"（把别人的库存也放了），也不会因消息丢失而永久冻结。

### 7.4 重复投递：消费端两阶段幂等

**业务背景**

由于 SDK 的重试、Kafka rebalance、实例崩溃恢复，`order.created` 消息 messageId=88231 被投递了两次到库存服务。

**痛点**

单 `SETNX` 方案：第一次消费设置键后、业务完成前实例宕机，键已存在导致重投被跳过，库存没冻结——**业务数据丢失**。

**SDK 介入**

两阶段键：第一次消费先 `SET sdk:msg:consumed:order.created:88231 PROCESSING EX 300`，冻结库存成功后 `SET ... DONE EX 604800`；第二次投递发现 DONE 直接 ack 跳过。若第一次在 PROCESSING 后宕机，5 分钟后键过期，重投重新执行。

**效果**

用短 TTL 换回"崩溃后可重放"，用长 TTL 保证"成功后不重复"，单 SETNX 的两难被彻底解决。

### 7.5 T+1 对账：发现 SENT 未消费的漏单

**业务背景**

每天 02:00 对前一天的消息做对账。

**痛点**

生产端显示 SENT 不代表下游真的消费了。缺少对账时，漏单往往要等用户投诉才发现。

**SDK 介入**

`reconcileMessages` 扫描 T 日全部消息，统计出 3 条 SENT 但下游无回执、1 条 DEAD、0 条卡住 PROCESSING，向 `alarm.topic` 发送结构化告警：

```json
{
  "alarmType": "LOCAL_MESSAGE_RECONCILE",
  "reconcileDate": "2026-12-08",
  "total": 10000,
  "sentButNotConsumed": 3,
  "dead": 1,
  "stuckProcessing": 0
}
```

运维按 messageId 查表定位具体订单，人工补单。

**效果**

漏单在次日凌晨被发现并告警，而不是等用户投诉；对账任务幂等，重复执行不会产生重复报告。
