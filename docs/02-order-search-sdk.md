# 02 — 订单宽表 / ES 搜索 / SQL→ES 转换 SDK

## 1. 订单场景

**场景：运营后台的订单多维度检索。**

运营需要按「买家 ID + 商品类目 + 订单状态 + 下单时间区间 + 商品名称关键字」组合查询订单，并按时间倒序分页。数据规模千万级。

直接在 `t_order` 上做多表 join + `LIKE '%关键词%'`：

- 多条件 join 无法全部命中索引，分页深翻页性能急剧下降；
- 全文检索走不了索引，全表扫描；
- 响应时间常在秒级，无法满足"毫秒级搜索"要求。

本方案把订单主表 → 宽表 → ES 索引，构建一条最终一致的搜索链路；查询侧由 SDK 把**受限 SQL 自动转换为 ES DSL**，业务只需写熟悉的 SQL，即可获得毫秒级检索。

---

## 2. 流程说明

流程图见 [diagrams/02-order-search-flow.svg](diagrams/02-order-search-flow.svg)。

### 2.1 写入链路（数据准备）

```text
① MySQL t_order 发生 INSERT/UPDATE
        │
        ▼ Canal 监听 binlog
② Kafka topic: canal.order.main （消息携带 before/after 镜像 + binlog 位点）
        │
        ▼ 宽表同步服务（消费 canal.order.main）
③ 按 orderId 聚合 t_order + t_order_item + 地址 → UPSERT t_order_wide
        │
        ▼ Flink CDC 捕获 t_order_wide binlog
④ Kafka topic: cdc.order.wide
        │
        ▼ Flink 作业（按 orderId 幂等 upsert）
⑤ Elasticsearch index: order_wide_v1  （_id = orderId）
```

### 2.2 查询链路（毫秒级检索）

```text
业务传入 SQL（受限子集）
   SELECT order_id, status, amount
   FROM t_order
   WHERE buyer_id = ? AND status = ? AND created_at >= ? AND title LIKE ?
   ORDER BY created_at DESC LIMIT 20
        │
        ▼ SDK: SqlToEsConverter（解析 AST → 白名单校验）
ES DSL:
   { "query": { "bool": { "filter": [
       {"term": {"buyerId": "..."}},
       {"term": {"status": "PAID"}},
       {"range": {"createdAt": {"gte": "..."}}},
       {"match": {"title": "..."}}
   ]}}, "sort": [{"createdAt":"desc"}], "size": 20,
     "_source": ["orderId","status","amount"] }
        │
        ▼ ES 执行 → 结果映射为 OrderSearchResult
返回（毫秒级）
```

**关键设计点**

1. **宽表是核心**：ES 只存宽表，不存 join 关系；所有查询条件在宽表中均有冗余字段。
2. **幂等 upsert**：Flink 写入以 `orderId` 为 `_id`，重复消费覆盖写，不怕重放。
3. **最终一致**：DB 更新到 ES 可查存在秒级延迟；对实时性极高的字段（如状态）采用**"ES 查列表 + 主表回源校验"**混合策略。
4. **受限 SQL 方言**：只支持白名单表达式（`=`、`IN`、`>`、`<`、`BETWEEN`、`LIKE`、`AND`、简单 `ORDER BY`/`LIMIT`），不支持子查询/函数/多表 join；不支持的 SQL 直接回退主表查询，避免转换失真。
5. **防深翻页**：`FROM + SIZE` 限制上限，深分页改用 `search_after`。
6. **Mapping 治理**：精确字段用 `keyword`，全文检索字段用 `text` + `ik_max_word` 分词；字段白名单防止 mapping 爆炸。

---

## 3. 方案对比分析

| 方案 | 查询性能 | 数据一致性 | 全文检索 | 复杂度 | 适用 |
|---|---|---|---|---|---|
| MySQL 主表 + 联合索引 | 简单条件快，多条件/深分页慢 | 强一致 | 弱 | 低 | 后台精确查询、订单详情 |
| MySQL 宽表 + 索引 | 中等，join 消除 | 强一致 | 弱 | 中 | 中等规模多条件查询 |
| **ES 宽表索引（本 SDK）** | **毫秒级** | 最终一致（秒级） | **强** | 高（链路长） | 千万级复杂检索 |
| Solr / OpenSearch | 类似 ES | 最终一致 | 强 | 高 | 已有技术栈时 |
| ClickHouse | 聚合分析极快 | 最终一致 | 中 | 高 | 偏 OLAP 统计场景 |

**为什么采用 Canal → Kafka → 宽表 → Flink → ES 而不是业务双写 ES：**

- 业务双写 ES 会把搜索基础设施耦合进订单服务，ES 抖动直接影响下单主链路；
- binlog 是数据变更的事实来源，Canal 方案天然覆盖所有写入路径（含后台改库、批处理）；
- Kafka 作为缓冲，削峰填谷，ES 写入可批量、可重试、可回放；
- 代价是链路长、运维复杂、存在秒级延迟，因此**必须有对账与回退机制**。

---

## 4. 关键取舍

| 取舍点 | 决策 | 理由 |
|---|---|---|
| 一致性 | 最终一致 + 关键字段主表回源 | 毫秒级搜索与强一致不可兼得；回源兜底状态正确性 |
| SQL 支持范围 | 白名单受限子集，不支持则回退 | 完整 SQL→ES 转换不可靠，宁可回退也不返回错结果 |
| 宽表聚合位置 | 独立同步服务（非 Flink 内完成） | 聚合逻辑涉及多表查询，放在服务侧更易维护；Flink 专注 CDC→ES |
| 写入幂等 | `_id = orderId` 覆盖写 | 天然抗重放，避免 ES 文档重复 |
| 深分页 | `search_after` | 避免 `from+size` 深翻页性能塌方 |
| 延迟治理 | 监控 canal→kafka→es 各段 lag，超阈值告警 | 链路长，必须可观测 |
| 字段映射 | 显式白名单 + 版本化 index | 防止字段爆炸，支持平滑重建索引 |

---

## 5. 使用示例（Stage 1 实现后的目标 API）

### 5.1 配置

```yaml
sdk:
  order-search:
    enabled: true
    es:
      hosts: ${ES_HOSTS:localhost:9200}
      index: order_wide_v1
    sql-dialect: restricted      # 白名单方言
    fallback-to-db: true         # 不支持的 SQL 回退主表
    search-after-max: 10000
```

### 5.2 查询示例

```java
@Service
public class OrderQueryService {

    private final OrderSearchClient searchClient;

    public OrderQueryService(OrderSearchClient searchClient) {
        this.searchClient = searchClient;
    }

    // 运营后台：多条件 + 关键字毫秒级检索
    public Page<OrderVO> search(String buyerId, String status, String keyword) {
        String sql = """
            SELECT order_id, status, amount, created_at
            FROM t_order
            WHERE buyer_id = :buyerId
              AND status = :status
              AND title LIKE :keyword
            ORDER BY created_at DESC
            LIMIT 20
            """;
        return searchClient.query(sql, Map.of(
                "buyerId", buyerId,
                "status", status,
                "keyword", "%" + keyword + "%"
        ), OrderVO.class);
        // SDK 内部：SQL → ES DSL → ES → 结果映射
        // 若 SQL 不在白名单 → fallback-to-db，走主表查询
    }
}
```

### 5.3 外部作业对接约定（不在本工程实现）

| 作业 | 输入 | 输出 | 幂等键 |
|---|---|---|---|
| Canal 实例 | `t_order` binlog | `canal.order.main` | binlog 位点 |
| 宽表同步服务 | `canal.order.main` | `t_order_wide` | `orderId` |
| Flink CDC | `t_order_wide` binlog | `cdc.order.wide` | binlog 位点 |
| Flink ES 写入 | `cdc.order.wide` | `order_wide_v1` | `_id = orderId` |

---

## 6. 边界与扩展点

| 类型 | 接口 | 作用 | 默认实现（Stage 1） |
|---|---|---|---|
| 扩展点 | `SqlDialect` | 定义 SQL 白名单与转换规则 | `RestrictedSqlDialect` |
| 扩展点 | `QueryResultMapper<T>` | ES 命中 → DTO 映射 | Jackson 映射 |
| 扩展点 | `FallbackQuery` | 转换失败时回退主表 | 可抛异常或自定义 Repository |
| 扩展点 | `SearchAfterToken` | 深分页游标编解码 | Base64 游标 |
| 门面 | `OrderSearchClient` | 查询入口 | 默认实现 |

**明确不负责**：Canal 部署与配置、Flink 作业开发与运维、ES 集群运维、宽表结构设计（仅提供字段约定示例）。
