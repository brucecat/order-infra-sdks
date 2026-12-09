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
