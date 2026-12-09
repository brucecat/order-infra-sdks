# 01 — Kafka + Redis 管控 Kafka Offset SDK（双层游标 + 水位线账期）

## 1. 要命的问题：消息不丢 ≠ 业务数据不丢

**场景：订单支付成功事件的多个下游处理。**

支付服务向 `order.paid` 发送事件：

```json
{ "orderId": "ORD-20261209-0001", "skuId": "SKU-100", "qty": 2, "paidAt": "2026-12-09T10:00:00" }
```

同一批事件被多个消费者组各自处理：

| 消费者组 | 下游存储 | 处理成本 | 特点 |
|---|---|---|---|
| `inventory-order-paid` | MySQL 库存表 | 走事务，每条几百毫秒 ~ 数秒 | **慢组**，但最关键 |
| `stats-order-paid` | ES 统计索引 | 批量写入，几毫秒一批 | **快组** |
| `notify-order-paid` | 通知服务 | 中等 | 中速组 |

Kafka 很容易保证"生产者发出的消息一定进入消费者处理"，但它管不了下游业务代码怎么写。业务最终要落 MySQL / ES，如果某条业务线的数据库抖动、或业务代码有逻辑问题，**消息消费了、业务数据却丢了**——真实业务中最容易造成数据丢失的，是「消息与业务脱节」，而不是消息本身丢了。

两种典型事故：

| 事故 | 时序 | 后果 |
|---|---|---|
| 消息丢失 | Kafka 先提交 offset → 业务处理中宕机 | 重启后跳过该消息，库存未扣 / ES 未统计 |
| 重复消费 | 业务处理成功 → 提交前宕机 | 重启后重复扣减 / 重复计数 |
| **业务脱节** | Kafka offset 已推进，但 MySQL 事务回滚 / ES 写入失败 | **消息系统看起来正常，业务数据静默丢失** |

本 SDK 的破法：**把消费进度从 Kafka 手里拿到 Redis 自己管，并且区分"拉取到哪"和"业务彻底消化到哪"两套进度，用水位线把多组进度在一个账期内对齐。**

---

## 2. 三层进度 + 水位线：核心概念

| 概念 | 位置 | 含义 | 推进条件 |
|---|---|---|---|
| **各组拉取游标** | Redis，每消费者组一条 | 该组消息**拉取**到哪一条，只反映"拉取速度" | 该组拉取后立即更新，各组独立 |
| **各组已处理进度** | Redis，每消费者组一条 | 该组业务**成功处理**到哪一条 | 业务处理成功后更新 |
| **统一消费进度** | Redis，全局一条 | 全系统"绝对安全、已彻底消化完"的位置 | `min(各组已处理进度)`，**所有下游业务都成功才前进** |
| **watermark 水位线** | Redis，全局一条 | 当前所有组中**最大拉取游标**，即账期内的数据边界 | `max(各组拉取游标)` |

Redis Key 约定（实现按 `topic-partition` 粒度）：

```text
sdk:offset:pull:{topic}:{partition}:{group}     # 各组拉取游标
sdk:offset:done:{topic}:{partition}:{group}     # 各组已处理进度
sdk:offset:safe:{topic}:{partition}             # 统一消费进度 = min(done)
sdk:offset:watermark:{topic}:{partition}        # 水位线 = max(pull)
sdk:offset:checkpoint:{period}                  # 账期 checkpoint 标记
```

**一个前提**：业务必须幂等（按 `orderId` 唯一键）。SDK 保证"至少一次"，不承诺恰好一次。

---

## 3. 流程说明

流程图见 [diagrams/01-kafka-offset-flow.svg](diagrams/01-kafka-offset-flow.svg)（含四层机制总览）。

### 3.1 基础层：消费进度由业务说了算

```text
① 各组消费前从 Redis 读取统一消费进度 → consumer.seek()
② 拉取一批消息，处理业务（按 orderId 幂等）
③ 只有 MySQL / ES / 通知等所有下游都处理成功 → 才推进 Redis 统一消费进度
④ 中途服务崩溃无需关心 Kafka 消费到哪，重启后按 Redis 数据进度续跑
```

> 这一层解决的是「消息与业务脱节」：进度不再由 Kafka 的 ack 决定，而由业务是否真正落库决定。

### 3.2 解耦层：游标一分为二，快组不再被慢组拖死

```text
基础方案的死局：
  统一进度只有一条 → ES 组跑完想拉下一批，发现 MySQL 还在几十条的位置磨叽
  → ES 组要么重复拉同一批，要么干等 → 全系统被最慢的 MySQL 拖住，Kafka 吞吐优势作废

大厂破局：
  给每个组单独建"拉取游标"
    ES 组一口气拉到 10000 → 自己游标更新到 10000，一路狂奔
    MySQL 组游标才到 50 → 各拉各的，互不阻塞
  统一消费进度仍然只盯最慢的 MySQL 组 → MySQL 到 50，它才推到 50
  → 吞吐解放，同时守住"绝对安全"底线
```

### 3.3 对齐层：watermark 水位线 + 账期

```text
问题：平时各跑各的没问题，但每天 00:00 要核对当天数据时——
      ES 组跑太快（把次日凌晨 2 点的数据都算进来了）
      MySQL 组跑太慢（今天的数据还没算完）
      → 数据在时间上撕裂，统计口径错乱

破法：一致性单位从"每一笔消息"改为"一个账期"
  ① watermark = max(各组拉取游标)，如 ES 组到 10000 → watermark 记 10000
  ② 各组拉取下一批前，拿自己的游标和 watermark 比：
       MySQL 组：自己 50 << 10000 → 继续拉、继续处理、推进统一消费进度
       ES 组：自己 10000 已到边界 → 主动刹车
              · 调用 Kafka 原生 consumer.pause() 暂停拉取
              · 保持 poll() 循环以维持心跳（关键：pause 不等于停 poll）
  ③ ES 组一直等到"统一消费进度也到 10000"，与 watermark 一致，才继续
```

### 3.4 收口层：checkpoint 对齐

```text
当 统一消费进度 == watermark：
  → 说明该账期内所有业务的消费进度已对齐
  → 打一个 checkpoint 标记 sdk:offset:checkpoint:{period}
  → 通知所有 pause 的组调用 consumer.resume() 恢复拉取
  → 大家一起进入下一个账期
```

### 3.5 工程化：封装成 SDK

watermark 计算、统一进度推进、账期比对、pause/resume、防雪崩——这些**都与下游具体业务代码无关**，是解耦的。全部封装进 SDK，对业务零侵入：业务方只调一个方法、写自己的处理逻辑即可。复杂度收敛在平台侧，由平台统一维护和对接所有核心业务线。

---

## 4. 方案对比分析

| 方案 | 吞吐 | 业务数据安全性 | 多组一致性 | 复杂度 |
|---|---|---|---|---|
| Kafka 自动提交 | 高 | **低**：消息 ack ≠ 业务落库 | 无 | 低 |
| Kafka 手动提交 | 高 | 中：仍不管业务是否成功 | 无 | 低 |
| **单条统一进度（基础方案）** | **低**：被最慢组拖死 | 高 | 强，但无法各跑各的 | 中 |
| **双层游标 + 水位线账期（本 SDK）** | **高**：各组独立拉取 | **高**：统一进度由全体成功驱动 | **账期内对齐** | 高 |
| Kafka 事务 exactly-once | 中 | 高（但只覆盖 Kafka 与下游事务参与者） | 中 | 高 |

**为什么必须引入 watermark，而不是只做双层游标：**

双层游标解决了吞吐，但带来了新的不一致——快组已经消费到账期之外、慢组还在账期内。没有 watermark 就没有"边界"，各组的进度永远无法在一个明确的时间点对齐，日终对账必然撕裂。watermark 把"最快组的拉取位置"定义为边界，让快组主动刹车等慢组，用短暂等待换来账期一致性。

---

## 5. 关键取舍

| 取舍点 | 决策 | 理由 |
|---|---|---|
| 一致性单位 | **账期**，而非每笔消息 | 逐笔强对齐会把吞吐打回原形；账期是吞吐与一致性的平衡点 |
| watermark 取值 | `max(各组拉取游标)` | 取最大值才能保证边界覆盖所有组已拉取的数据；取最小值则快组会越过边界 |
| 快组刹车 | `pause()` + 保持 `poll()` 心跳 | 直接停 `poll()` 会触发 rebalance；必须继续 poll 但暂停 fetch |
| 统一进度 | `min(各组已处理进度)` | 只有最慢组也成功，才是"绝对安全"位置 |
| 账期长度 | 可配置，默认 5 分钟；日终对账用自然日 | 太短频繁刹车降低吞吐；太长扩大故障恢复窗口 |
| watermark 异常 | 设置最大领先量，超阈值告警 | 防止某组异常狂奔导致 watermark 过远、其他组长期追不上 |
| 幂等 | 业务按 `orderId` 唯一键 | SDK 不承诺恰好一次，崩溃恢复必然产生重复处理 |
| Redis 故障 | 可降级到 Kafka 原生提交 + 告警 | 可用性优先，但降级期间失去业务级进度保障 |

---

## 6. 使用示例（Stage 1 实现后的目标 API）

### 6.1 配置

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP:localhost:9092}
    consumer:
      enable-auto-commit: false      # SDK 强制校验
      auto-offset-reset: none

sdk:
  kafka-offset:
    enabled: true
    mode: watermark                  # simple | watermark
    redis-key-prefix: sdk:offset
    groups:
      - inventory-order-paid         # 慢组：MySQL 库存
      - stats-order-paid             # 快组：ES 统计
      - notify-order-paid            # 中速组：通知
    account-period: 5m               # 账期长度
    daily-checkpoint-cron: "0 0 0 * * ?"  # 日终对齐
    max-watermark-lag: 5000          # 水位线最大领先量，超阈值告警
    pause-poll-interval-ms: 100      # 暂停期间保持心跳的 poll 间隔
```

### 6.2 业务代码（零侵入）

```java
// 业务只实现处理器，进度推进 / 水位线 / 启停全部由 SDK 接管
@Component
public class StockDeductHandler implements OrderEventHandler<OrderPaidEvent> {
    @Override
    public void handle(OrderPaidEvent event) {
        stockService.deductIfAbsent(event.orderId(), event.skuId(), event.qty());
    }
}

@KafkaListener(topics = "order.paid", groupId = "inventory-order-paid")
@OffsetManaged(topic = "order.paid", group = "inventory-order-paid")
public void onMessage(OrderPaidEvent event) {
    stockDeductHandler.handle(event);   // SDK 在成功后更新 done 游标
}
```

### 6.3 运维

```bash
# 查看账期内各组进度
redis-cli MGET sdk:offset:pull:order.paid:0:inventory-order-paid \
              sdk:offset:pull:order.paid:0:stats-order-paid \
              sdk:offset:safe:order.paid:0 \
              sdk:offset:watermark:order.paid:0

# 补单回放：重置某组拉取游标，重启后自动 seek
redis-cli SET sdk:offset:pull:order.paid:0:inventory-order-paid 1024
```

---

## 7. 边界与扩展点

| 类型 | 接口 | 作用 | 默认实现（Stage 1） |
|---|---|---|---|
| 扩展点 | `OffsetStore` | 拉取游标 / 已处理进度 / 统一进度 / 水位线 / checkpoint 读写 | `RedisOffsetStore` |
| 扩展点 | `WatermarkPolicy` | watermark 计算与最大领先量校验 | `MaxPullCursorWatermarkPolicy` |
| 扩展点 | `AccountPeriod` | 账期切分与对齐判定 | `ConfigurableAccountPeriod` |
| 扩展点 | `ConsumerPauseController` | `pause()` / `resume()` 且维持心跳 | `KafkaPauseController` |
| 扩展点 | `CommitPolicy` | 提交策略 | `AllGroupsSuccessPolicy` |
| 扩展点 | `OrderEventHandler<T>` | 业务处理回调 | 无，业务实现 |
| 门面 | `OffsetManager` | 查询/重置进度、查看 checkpoint | 默认实现 |

**明确不负责**：消息反序列化、业务幂等实现、死信处理（交给 SDK 4）、ES / MySQL 写入本身。

---

## 8. 典型应用场景与详细案例

前面章节讲的是"机制"，本章换一个视角：在什么业务场景下，这套双层游标 + watermark 账期的设计是**必需的**，而不是过度设计。以下五个场景均来自电商订单的真实链路，按「业务背景 → 痛点 → SDK 介入 → 效果」展开，数字为示例量级，用于建立直觉。

### 8.1 双 11 大促：库存扣减与实时 GMV 大屏的账期对齐

**业务背景**

双 11 零点，`order.paid` topic 每秒涌入约 3 万条支付事件。三个消费者组同时订阅：

| 消费者组 | 下游 | 处理能力 | 角色 |
|---|---|---|---|
| `inventory-order-paid` | MySQL 库存表（行锁事务） | 约 2000 TPS | 慢组，最关键 |
| `stats-order-paid` | ES 实时 GMV 大屏（批量写） | 约 30000 TPS | 快组 |
| `notify-order-paid` | 短信 / APP 推送 | 约 8000 TPS | 中速组 |

**痛点**

旧方案依赖 Kafka 自动提交。某次库存库连接池打满，2000 条支付事件被"消费成功"但库存没扣，用户付款后迟迟不发货。更隐蔽的是 00:00:00 结算那一刻：ES 大屏已经把 00:00:05 的订单计入 GMV，库存组还在处理 23:59:58 的订单——**同一时刻两个系统看到的数据不是同一批**，账目对不上。

**SDK 介入**

1. 三组各自维护 `pull` 游标：ES 组一路拉到 offset 900000，库存组才到 600000，各跑各的，互不阻塞；
2. 全局 `safe = min(done) = 600000`，只有库存组也真正落库才推进；
3. `watermark = max(pull) = 900000`，ES 组到达边界后主动 `pause()`，但保持 `poll()` 心跳；
4. 库存组追到 900000 时 `safe == watermark`，打点 `sdk:offset:checkpoint:2026-12-11`，ES 组 `resume()`，三组一起进入下一账期。

**效果**

漏扣从"静默丢失"变成"进度卡住可告警"；00:00 对账时，大屏 GMV 与库存扣减的数据边界完全一致，不再撕裂。

### 8.2 订单状态机：五个下游的最终一致与故障定位

**业务背景**

支付事件 `ORD-20261209-0001` 需要同时驱动五个下游：库存扣减、积分累加、优惠券核销、发货单创建、买家通知，处理耗时从 5ms 到 2s 不等。

**痛点**

以前用 Kafka 手动提交，只要有一个下游写库失败但 offset 已提交，该下游的数据就永久丢失。运维只能翻日志定位是哪个环节掉了，平均耗时 2 小时。

**SDK 介入**

把五个下游注册为五个消费者组，`done` 进度只在各自业务真正成功后更新。全局 `safe = min(五个组的 done)`，任何一个组失败，`safe` 就停在那条消息上。

**效果**

`safe` 停住即代表"至少有一个下游没消化完"。Redis 里直接看出卡在哪个组、哪个 offset，补单从该点重放即可，定位时间从小时级降到分钟级。

### 8.3 机房迁移：业务级进度无损切换

**业务背景**

订单消费集群从 A 机房迁到 B 机房，Kafka 集群做镜像同步，要求切换期间不丢业务进度。

**痛点**

Kafka 的 `__consumer_offsets` 在跨集群镜像时不可靠；即便 offset 同步过去，也无法保证"业务已落库"——offset 领先于业务是常态，切过去意味着跳过未处理的业务。

**SDK 介入**

业务级进度存在独立 Redis（双机房同步），`safe` 是权威进度。B 机房实例启动后从 Redis 读取 `safe` 并 `seek()`，完全不依赖 Kafka 自带 offset。

**效果**

切换窗口内最多重复处理 `safe` 之后的少量消息；由于业务按 `orderId` 幂等，重复处理无副作用，实现无损切换。

### 8.4 运营补单：按 offset 区间定向回放

**业务背景**

运营发现 12 月 8 日 20:00~21:00 有一批订单的积分没到账，需要重放这段支付事件。

**SDK 介入**

通过 `OffsetManager` 查出该时间窗对应的 offset 区间（如 102400~103500），把相关组的 `pull` 游标重置到 102400 后重启消费者，各组从该点重跑。积分服务用 `INSERT IGNORE(orderId)` 保证不重复累加。

**效果**

重放范围精确可控，不需要停掉整个消费集群，也不影响其他时间段的数据，补单操作从"改代码 + 全量重跑"变成"改一个 Redis key"。

### 8.5 水位线异常：跑飞组的自动刹车与告警

**业务背景**

某次 ES 组因配置错误疯狂拉取，`pull` 冲到 2000000，而库存组仍在 600000。

**SDK 介入**

`max-watermark-lag` 设为 5000：水位线领先过多立即告警；同时 watermark 边界让 ES 组在 `pause()` 处等待，不会无限跑飞。

**效果**

避免"一个组跑飞导致所有组永远追不上"的边界死锁，配置错误在分钟级被发现，而不是等到日终对账才暴露。
