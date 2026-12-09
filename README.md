# order-infra-sdks — 电商订单基础设施 SDK 套件

> **建议 GitHub 仓库名**：`order-infra-sdks`
> **建议仓库描述（英文）**：A Spring Boot SDK suite for e-commerce order infrastructure — Kafka offset governance, ES search, cache consistency and transactional outbox.
> **建议仓库描述（中文）**：基于 Spring Boot 的电商订单基础设施 SDK 套件——Kafka 消费位点治理、ES 毫秒级搜索、缓存一致性、本地消息表。
> **Topics 建议**：`spring-boot` `kafka` `redis` `elasticsearch` `canal` `flink` `caffeine` `xxl-job` `sdk` `order`

一套基于 **Spring Boot** 的 Java SDK 工程体系，以电商订单为统一业务背景，集中维护四个高复用能力 SDK。所有模块均为 Starter 形态，通过自动配置 + 扩展点接入业务，业务代码零侵入。

> **当前阶段：Stage 1 完成**
> 四个 SDK 代码已全部实现，方案文档、流程图、DDL、Docker 编排齐备。
> **SDK 1（Kafka Offset）已在真实环境端到端实测通过**；SDK 2/3/4 单元测试通过，真实环境联调待基础设施就绪后执行。

---

## 一、工程模块

| 模块 | 说明 | 状态 |
|---|---|---|
| `sdk-common` | 公共内核：统一错误体系、配置基类、订单领域契约、命名约定 | ✅ 已实现 |
| `sdk-kafka-offset` | SDK 1：双层游标 + watermark 水位线账期对齐的消费治理 | ✅ 已实现+实测 |
| `sdk-order-search` | SDK 2：订单宽表 / ES 毫秒级搜索 / SQL→ES 转换 | ✅ 已实现 |
| `sdk-cache` | SDK 3：Caffeine + Redis + Canal 公共数据缓存一致性 | ✅ 已实现 |
| `sdk-local-message` | SDK 4：本地消息表 / 重试 / 死信 / 消费端 Redis 幂等 / T+1 对账 | ✅ 已实现 |
| `sdk-examples` | 电商订单场景使用示例与端到端 Demo | ✅ 已实现 |

各模块均为 **Spring Boot Starter** 形态，通过自动配置 + 扩展点接口接入业务系统。

---

## 二、文档索引

| 文档 | 内容 |
|---|---|
| [00-总体方案](docs/00-总体方案.md) | 模块划分、目录结构、依赖与配置约定、SDK 边界与扩展点、统一业务背景、阶段规划 |
| [01-Kafka Offset SDK](docs/01-kafka-offset-sdk.md) | 场景 / 流程 / 方案对比 / 关键取舍 / 使用示例 / **5 个典型应用场景与详细案例** |
| [02-订单搜索 SDK](docs/02-order-search-sdk.md) | 场景 / 流程 / 方案对比 / 关键取舍 / 使用示例 / **5 个典型应用场景与详细案例** |
| [03-公共数据缓存 SDK](docs/03-cache-sdk.md) | 场景 / 流程 / 方案对比 / 关键取舍 / 使用示例 / **5 个典型应用场景与详细案例** |
| [04-本地消息表 SDK](docs/04-local-message-sdk.md) | 场景 / 流程 / 方案对比 / 关键取舍 / 使用示例 / **5 个典型应用场景与详细案例** |
| [流程图目录](docs/diagrams/) | 总体架构 + 四个 SDK 关键链路的 SVG 流程图 |

---

## 三、技术基线

- JDK 21 / Maven 3.9+
- Spring Boot 4.1.1（Java 21 兼容，支持至 2027-07；4.2.0 为当前最新 GA，可在确认后升级）
- Kafka 4.x / Redis 7.x / Caffeine 3.x / Elasticsearch 9.x
- Canal 1.1.8 / Flink 2.3.x / XxlJob 3.5.0（外部基础设施，不在本工程内实现）

---

## 四、构建

```bash
# 校验多模块骨架（本阶段即可通过）
mvn -q validate

# 编译骨架（仅结构 + 配置 + 接口，无业务逻辑）
mvn -q -DskipTests compile
```

---

## 五、典型应用场景速览

四个 SDK 分别解决订单链路上的一类一致性/性能问题，各文档末尾均附有 5 个带具体数字与时序的详细案例：

| SDK | 一句话定位 | 典型场景举例 |
|---|---|---|
| SDK 1 · Kafka Offset | 多下游消费进度治理，防止"消息消费了、业务数据却丢了" | 大促库存扣减与 GMV 大屏账期对齐、五下游状态机最终一致、机房迁移无损切换、按 offset 区间定向补单、水位线跑飞刹车 |
| SDK 2 · Order Search | 受限 SQL 转 ES DSL，千万级订单毫秒级多条件检索 | 客服工单多条件检索、商家后台店铺订单、风控异常订单排查、深分页导出、ES 抖动降级回主表 |
| SDK 3 · Cache | Caffeine + Redis 两级缓存，binlog 事件驱动失效替代延迟双删 | 运费模板实时生效、优惠券门槛变更、限购配置多实例热更新、地区字典抗高并发、运营直连改库兜底 |
| SDK 4 · Local Message | 本地消息表保证"订单存在 ⇔ 消息送达"，消费端 Redis 幂等 | 下单三下游通知、支付发货链路、超时取消库存回滚、重复投递两阶段幂等、T+1 对账发现漏单 |

---

## 六、当前状态与后续

- ✅ **已完成**：四个 SDK 核心逻辑、20 个单元测试、`mvn -o clean test` 全绿、SDK 1 真实环境端到端实测、Docker 编排、Git 初始化与细粒度提交。
- ⏳ **待联调**：SDK 2/3/4 依赖 Canal、XxlJob Admin 等基础设施就绪后执行真实环境端到端验证（见 [docker/README.md](docker/README.md)）。
- 📖 **文档**：方案、流程图、DDL 齐备；本次为四个 SDK 文档各补充了"典型应用场景与详细案例"章节。
