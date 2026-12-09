# 03 — 公共数据缓存 SDK（Caffeine + Redis + Canal 事件驱动）

## 1. 订单场景

**场景：下单页公共数据的读取与更新。**

下单页每次打开都要读取公共数据：

- 运费模板 `t_shipping_template`（按地区计算运费）
- 优惠券规则 `t_coupon_rule`（满减门槛）
- 地区字典 `t_region`（省市区）

特点：**读极多、写极少**。运营偶尔修改运费模板，要求用户侧尽快看到新规则，不能长时间读到旧值。

### 现有"延迟双删"方案的问题

```text
① 删除缓存
② 更新 DB
③ sleep(500ms)
④ 再次删除缓存
```

| 问题 | 说明 |
|---|---|
| 竞态脏数据 | ① 与 ② 之间，线程 B 读 DB 旧值并回填缓存；③ 的 sleep 时间难以覆盖 B 的回填时机 |
| sleep 拍脑袋 | 500ms 还是 2s？依赖经验，过长浪费吞吐，过短留下脏数据 |
| 与业务强耦合 | 每个写接口都要手写删除逻辑，漏一处就脏读 |
| 失败无保障 | 删除缓存失败后没有重试，脏数据长期驻留 |

本 SDK 的方案：**业务只管更新 DB，缓存失效完全由 binlog 事件驱动**，做到"变更即感知、感知即失效、失效可重试"。

---

## 2. 流程说明

流程图见 [diagrams/03-cache-flow.svg](diagrams/03-cache-flow.svg)。

### 2.1 读路径（两级缓存）

```text
请求 orderId + templateId
   │
   ▼ ① Caffeine(L1 本地缓存)
   ├─ 命中 → 直接返回（纳秒级）
   ▼ 未命中
② Redis(L2 分布式缓存)
   ├─ 命中 → 回填 L1 → 返回
   ▼ 未命中
③ DB 查询 → 回填 L2 + L1 → 返回
```

### 2.2 写路径（Canal 事件驱动失效）

```text
① 运营修改 t_shipping_template（业务只更新 DB，不碰缓存）
        │
        ▼ Canal 监听 binlog
② Kafka topic: canal.public.data （携带表名、主键、before/after、binlog 位点）
        │
        ▼ Cache SDK 消费者
③ 解析事件 → CacheKeyGenerator 生成 key
        │
        ├─ ④a DEL Redis key（L2 失效）
        └─ ④b Redis Pub/Sub 广播失效消息
                │
                ▼ 所有应用实例订阅
            ④c 各实例删除 Caffeine 本地 key（L1 失效）
        │
        ▼ 消费失败
⑤ Kafka 重试 → 仍失败进死信 → 告警 topic
```

**关键设计点**

1. **事实源是 binlog**：只要 DB 改了，就一定有事件，不依赖业务记得删缓存。
2. **两级缓存都要失效**：只删 Redis 会导致其他实例的 Caffeine 仍返回旧值。
3. **L1 广播不可靠 → 短 TTL 兜底**：Redis Pub/Sub 不持久化，实例离线期间丢失消息；因此 Caffeine 设置较短 TTL（如 60s）作为最终兜底。
4. **事件乱序**：同一主键的 binlog 事件按位点排序，消费者用 `binlog 位点/版本号` 做幂等，丢弃旧事件，防止"旧值覆盖新值"。
5. **删除而非更新**：失效策略统一删缓存，下次读回源，避免"事件里带不完整字段"导致缓存内容错误。
6. **补偿兜底**：Canal 宕机期间的变更，由定时全量对账任务扫描 DB 与 Redis 差异并修复（Stage 3 实现）。

---

## 3. 方案对比分析

| 方案 | 一致性 | 实现成本 | 脏数据窗口 | 业务侵入 | 适用 |
|---|---|---|---|---|---|
| 仅 TTL 过期 | 弱 | 低 | 整个 TTL | 无 | 允许长时间脏读 |
| Cache Aside（手动删） | 中 | 低 | 秒级 | 高（每处手写） | 简单业务 |
| 延迟双删 | 中（有竞态） | 中 | 不确定 | 高 | 能接受偶发脏读 |
| MQ 双删（业务发消息） | 中高 | 中 | 短 | 中 | 业务可改造 |
| **Canal + MQ 事件驱动（本 SDK）** | **高（最终一致）** | 高（需 Canal/Kafka） | 亚秒级 | **低（业务无感）** | 核心公共数据 |

**为什么比延迟双删更完整：**

| 维度 | 延迟双删 | 本 SDK |
|---|---|---|
| 触发源 | 业务代码显式调用 | DB binlog，无法遗漏 |
| 失败处理 | 无保障 | Kafka 重试 + 死信 + 告警 |
| 竞态 | sleep 无法彻底解决 | 事件按位点串行处理 + 版本丢弃 |
| 多级缓存 | 需自行处理每级 | SDK 统一失效 L1 + L2 |
| 可审计 | 无 | 每个失效事件可追踪 |

---

## 4. 关键取舍

| 取舍点 | 决策 | 理由 |
|---|---|---|
| 一致性级别 | 最终一致（亚秒级）+ 短 TTL 兜底 | 强一致需分布式锁/事务，成本过高 |
| 失效粒度 | 按主键精确失效 | 公共表数据量小，无需批量通配删除 |
| L1 广播 | Redis Pub/Sub + 短 TTL | Pub/Sub 轻量但不持久化，TTL 兜底离线实例 |
| 更新策略 | 删除缓存（非直接写入） | 避免事件字段不全导致缓存污染 |
| 乱序治理 | binlog 位点/版本号幂等 | 防止旧事件覆盖新缓存 |
| 补偿机制 | 定时全量对账（Stage 3） | 兜底 Canal 宕机或事件丢失 |
| 缓存穿透 | 空值缓存 + 布隆过滤（扩展点） | 公共表主键固定，但实际仍有恶意请求 |

---

## 5. 使用示例（Stage 1 实现后的目标 API）

### 5.1 配置

```yaml
sdk:
  cache:
    enabled: true
    l1:
      max-size: 10000
      ttl: 60s              # 短 TTL：Pub/Sub 丢消息的兜底
    l2:
      ttl: 30m
      key-prefix: sdk:cache:public
    canal:
      topic: canal.public.data
      tables:
        - t_shipping_template
        - t_coupon_rule
        - t_region
    invalidate-broadcast: true    # 开启 L1 跨实例广播失效
```

### 5.2 业务代码（业务侧完全不感知缓存）

```java
@Service
public class ShippingTemplateService {

    private final PublicDataCache cache;

    public ShippingTemplateService(PublicDataCache cache) {
        this.cache = cache;
    }

    // 读：SDK 自动走 L1 → L2 → DB
    public ShippingTemplate getTemplate(Long templateId) {
        return cache.get(
            "shipping-template:" + templateId,   // key 由 CacheKeyGenerator 统一生成
            templateId,
            id -> templateMapper.selectById(id)  // 回源函数
        );
    }

    // 写：业务只更新 DB，缓存由 Canal 事件自动失效
    @Transactional
    public void updateTemplate(ShippingTemplate t) {
        templateMapper.updateById(t);
        // 不写任何缓存删除代码
    }
}
```

### 5.3 扩展点实现示例

```java
@Component
public class TemplateKeyGenerator implements CacheKeyGenerator {
    @Override
    public String key(String table, Object primaryKey) {
        return "shipping-template:" + primaryKey;
    }
}
```

---

## 6. 边界与扩展点

| 类型 | 接口 | 作用 | 默认实现（Stage 1） |
|---|---|---|---|
| 扩展点 | `CacheKeyGenerator` | 表名+主键 → 缓存 key | `DefaultKeyGenerator` |
| 扩展点 | `LocalCacheInvalidator` | L1 失效策略 | Pub/Sub 广播 + 本地删除 |
| 扩展点 | `CacheEventSource` | binlog 事件来源适配 | Kafka 消费 `canal.public.data` |
| 扩展点 | `CacheLoader<K,V>` | 回源加载 | 业务提供 |
| 门面 | `PublicDataCache` | get / refresh / invalidate | 默认实现 |

**明确不负责**：公共表业务 CRUD、Canal 实例配置、Redis 集群运维、缓存预热（可作为 Stage 3 扩展）。

---

## 7. 典型应用场景与详细案例

前面章节讲的是"两级缓存 + binlog 事件失效"的机制，本章给出五个公共数据场景，说明它相比延迟双删的具体收益。每个场景按「业务背景 → 痛点 → SDK 介入 → 效果」展开。

### 7.1 下单页运费模板：改完立刻生效

**业务背景**

用户在下单页看到"运费 ¥12"，这个数字来自 `t_shipping_template`。运营在后台把华东区运费从 ¥12 改成 ¥10，要求用户刷新页面就能看到新值。

**痛点**

延迟双删有竞态窗口：线程 A 删缓存 → 线程 B 读 DB 旧值（¥12）回填缓存 → 线程 A 更新 DB → sleep 500ms → 再删缓存。如果 B 的回填发生在第二次删除之后，¥12 就会一直留在缓存里。`sleep` 时间靠拍脑袋，无法彻底解决。

**SDK 介入**

业务只更新 DB，不写任何缓存代码。Canal 捕获 binlog：

```text
10:00:00.000  运营提交 UPDATE t_shipping_template
10:00:00.300  Canal 投递事件到 canal.public.data（含位点 4.678）
10:00:00.500  Cache SDK 消费事件 → DEL sdk:cache:public:shipping-template:1001
10:00:00.600  Redis Pub/Sub 广播失效消息
10:00:00.700  全部 20 个应用实例删除本地 Caffeine key
10:00:01.000  用户刷新 → L1 miss → L2 miss → 回源 DB → 看到 ¥10
```

**效果**

脏数据窗口从"不确定（依赖 sleep）"压缩到亚秒级，且不会因为并发回填而长期残留。

### 7.2 优惠券满减门槛：避免用户投诉

**业务背景**

大促前运营把"满 200 减 30"改成"满 150 减 20"，用户看到旧门槛会下单失败并投诉。

**痛点**

优惠券规则 `t_coupon_rule` 被下单页高频读取，缓存命中率极高。传统 Cache Aside 方案要求每个写接口手写删除逻辑，运营后台如果有多个入口（后台系统、脚本、批处理）改这张表，漏一处就脏读。

**SDK 介入**

所有写路径只要改了 DB，binlog 一定产生事件，SDK 统一失效 L1 + L2，与"哪个入口改的"无关。消费者按 binlog 位点幂等，旧事件不会覆盖新值。

**效果**

运营改完规则后用户立即看到新门槛，投诉量下降；业务代码里不再有任何缓存删除语句，遗漏风险归零。

### 7.3 大促限购配置：20 个实例同时热更新

**业务背景**

秒杀活动开关、每人限购数量存在 `t_promo_rule`，应用部署了 20 个实例，每个实例都有 Caffeine 本地缓存。

**痛点**

只删 Redis 不够——18 个实例的 Caffeine 仍然返回旧限购数，导致部分用户超买。Pub/Sub 广播虽轻量但不持久化，实例恰好离线时会丢消息。

**SDK 介入**

`invalidate-broadcast: true` 开启后，每个失效事件同时：DEL Redis key + Pub/Sub 广播让所有在线实例删 L1；Caffeine 设置 60s 短 TTL 作为离线实例的兜底。

**效果**

在线实例毫秒级同步失效，离线实例最多 60 秒后自然过期，既保证一致性又不需要引入复杂的分布式缓存一致性协议。

### 7.4 地区字典：抗住下单页高并发

**业务背景**

下单页每次打开都要加载省市区三级字典 `t_region`，大促期间 QPS 约 5 万。

**痛点**

直接查 DB 扛不住；只加 Redis 仍然有网络往返，且 Redis 成为单点瓶颈。

**SDK 介入**

L1 Caffeine 本地缓存命中率 > 99%，纳秒级返回；L2 Redis 兜底跨实例共享；DB 只在两级都 miss 时回源，QPS 几乎为 0。

**效果**

地区字典读取不再成为下单页瓶颈，Redis 带宽占用下降一个数量级。

### 7.5 运营直连改库：绕过业务接口的兜底

**业务背景**

运营有时用 Navicat 直接改 `t_coupon_rule` 的门槛，绕过后台接口。

**痛点**

延迟双删和 Cache Aside 都依赖"业务代码被调用"，直连改库时这些删除逻辑根本不会执行，缓存长期脏读。

**SDK 介入**

binlog 是数据库层面的事实来源，无论谁改库都会产生事件。SDK 照常消费并失效缓存；再叠加定时全量对账任务扫描 DB 与 Redis 差异（Stage 3），兜底 Canal 宕机期间的事件丢失。

**效果**

连"不规范的运维操作"也能覆盖，缓存一致性从"依赖人记得删"变成"由数据变更自动驱动"。
