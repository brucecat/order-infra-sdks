package com.pengcheng.sdk.examples.order;

/**
 * SDK 2 场景示例：运营后台订单多维度检索（SQL → ES 毫秒级查询）。
 *
 * <p><b>Stage 0 状态：</b>仅示例骨架，不实现业务逻辑。</p>
 *
 * <pre>{@code
 * String sql = """
 *     SELECT order_id, status, amount, created_at
 *     FROM t_order
 *     WHERE buyer_id = :buyerId AND status = :status
 *       AND title LIKE :keyword
 *     ORDER BY created_at DESC LIMIT 20
 *     """;
 *
 * SearchPage<OrderVO> page = searchClient.query(sql, Map.of(
 *         "buyerId", buyerId,
 *         "status", status,
 *         "keyword", "%" + keyword + "%"
 * ), OrderVO.class);
 *
 * // 深分页续查
 * SearchPage<OrderVO> next = searchClient.queryNext(page.nextToken(), OrderVO.class);
 * }</pre>
 *
 * <p>数据链路（Canal → Kafka → 宽表 → Flink → ES）由外部作业承担，
 * 本工程只定义对接协议；详见 {@code docs/02-order-search-sdk.md}。</p>
 */
public final class OrderSearchScenario {

    private OrderSearchScenario() {
    }

    public static void run() {
        throw new UnsupportedOperationException("Stage 1 实现后再启用：订单 ES 搜索示例");
    }
}
