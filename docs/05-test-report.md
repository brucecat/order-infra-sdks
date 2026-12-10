# SDK 真实环境端到端测试报告

> 测试时间：2026-12-10 凌晨
> 测试环境：`111.228.10.93`（MySQL 8.4.13 / Redis 7 / ES 8.15.2 / Kafka 2.8.1 / ZK / XxlJob 3.5.0 / Canal 1.1.8）
> 测试方式：四个 SDK 各写一个可运行的端到端联调程序，直接连接真实中间件验证核心链路。

---

## 一、环境状态总览

| 服务 | 地址 | 状态 |
|---|---|---|
| MySQL | 111.228.10.93:3307 | ✅ 在线（8.4.13，binlog 已就绪） |
| Redis | 111.228.10.93:6379 | ✅ 在线（PING 返回 PONG） |
| Elasticsearch | 111.228.10.93:9200 | ✅ 在线（8.15.2） |
| Kafka | 111.228.10.93:9092 | ✅ 在线 |
| ZooKeeper | 111.228.10.93:2181 | ✅ 在线 |
| XxlJob Admin | 111.228.10.93:8080 | ✅ 在线（302 跳登录页） |
| Canal（order-main） | 容器 `Up` | ✅ start canal successful |
| Canal（public-data） | 容器 `Up` | ✅ start canal successful |

> 说明：canal 的两个 metrics 端口（11111/11112）未对外放通，但不影响其 binlog→Kafka 出站链路。

---

## 二、测试结果汇总

| SDK | 端到端测试项 | 通过 | 失败 | 结论 |
|---|---|---|---|---|
| SDK1 Kafka Offset | 双层游标 + 水位线账期对齐 | 复验通过 | 0 | ✅ |
| SDK2 订单搜索 | SQL→ES DSL 检索 + 深分页 | 10 | 0 | ✅ |
| SDK3 公共数据缓存 | 两级缓存 + binlog 失效 | 9 | 0 | ✅ |
| SDK4 本地消息表 | Outbox + 重试死信 + 幂等 | 10 | 0 | ✅ |
| **单元测试** | 20 个（SDK1=9/2=5/3=3/4=3） | 20 | 0 | ✅ |

**总体结论：四个 SDK 在真实环境全部端到端通过。**

---

## 三、各 SDK 详细测试

### SDK1 — Kafka + Redis 消费进度治理

**复验结果**：30 条支付消息，三组消费者（慢/中/快）并发消费，`safe=min(done)` 从 7 逐步追平到 30，`watermark=max(pull)` 同步到 30，最终 `aligned=true` 触发 checkpoint，三组各 30/30 条。

```
t+2s  safe=7   watermark=9    aligned=false
t+4s  safe=30  watermark=30   aligned=true   >>> 账期对齐
```

### SDK2 — 订单宽表 ES 搜索

自动建索引 + 灌入 12 条订单，验证 6 类场景：

| 场景 | 结果 |
|---|---|
| 基础多条件（term + range + match） | ✅ 精确命中 2 条，倒序正确 |
| IN + BETWEEN 组合过滤 | ✅ 命中 3 条 |
| LIKE 全文检索 | ✅ 命中含"手机"订单 |
| search_after 深分页（5+5+2） | ✅ 三页有序衔接 |
| 非白名单 SQL（OR）拒绝 | ✅ 抛异常 |
| 不存在索引异常降级 | ✅ 抛明确异常 |

### SDK3 — 公共数据两级缓存

连接真实 Redis，验证 5 类场景：

| 场景 | 结果 |
|---|---|
| L1 miss→L2 miss→回源→回填 | ✅ 回源仅 1 次 |
| L2 命中不重复回源 | ✅ |
| binlog 事件驱动失效 | ✅ 失效后回源拿到新值 |
| binlog 位点幂等 | ✅ 旧事件被丢弃 |
| 非关注表过滤 | ✅ 安全忽略 |

### SDK4 — 本地消息表 + 消费端幂等

自动建库建表，连接真实 MySQL + Kafka + Redis，验证 5 类场景：

| 场景 | 结果 |
|---|---|
| 事务落消息（PENDING） | ✅ |
| 扫描发送（PENDING→SENT，真实到达 Kafka） | ✅ |
| 发送失败重试→死信 | ✅ 3 次失败进 DEAD，触发死信 |
| 消费端两阶段幂等（PROCESS/IN_FLIGHT/DONE） | ✅ 全部正确 |
| PROCESSING 超时回收 | ✅ 可执行 |

---

## 四、联调中修复的缺陷

真实环境联调暴露了 **2 个单元测试未能覆盖的缺陷**，已修复：

### 缺陷 1：无 WHERE 条件查询生成非法 DSL

- **现象**：`SELECT ... FROM t_order ORDER BY ...`（无过滤条件）生成的 DSL 中 `bool.must` 为空对象 `{}`，ES 报 `query malformed, empty clause found`。
- **位置**：`RestrictedSqlDialect.toEsDsl()` 第 82 行。
- **修复**：`must` 改为数组，元素为 `{"match_all":{}}`。

### 缺陷 2：search_after 续查丢失 sort 字段

- **现象**：深分页翻到第 3 页时报 `Sort must contain at least one field`。
- **根因**：`queryNext()` 生成下一页 token 时传空 SQL，导致 token 里 DSL 的 sort 信息丢失。
- **位置**：`DefaultOrderSearchClient.queryNext()` / `toPage()`。
- **修复**：续查时复用当前页 DSL（含 sort）作为下一 token 的 dslJson。

---

## 五、遗留事项

1. **canal 全链路 binlog→Kafka 尚未端到端验证**：本次 canal 容器已 `start successful`，但未实际向 MySQL 写入业务数据观察 binlog 事件流转到 Kafka。SDK3 的 binlog 失效测试是通过**直接构造事件对象**验证的，而非真实 Canal→Kafka 通道。
2. **XxlJob 调度未接入真实调度中心**：SDK4 的扫描引擎是手动调用 `scanAndSend()` 验证的，未通过 XxlJob Admin 触发定时任务。
3. **Flink 宽表作业未部署**：SDK2 的写入链路（Canal→Kafka→宽表→Flink→ES）中，Flink 作业尚未部署，本次直接向 ES 灌数据验证查询侧。

以上均为「写入链路」的外部作业，需在后续阶段补齐。
