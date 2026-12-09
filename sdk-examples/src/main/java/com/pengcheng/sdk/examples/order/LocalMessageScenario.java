package com.pengcheng.sdk.examples.order;

/**
 * SDK 4 场景示例：订单创建 → 下游通知，本地消息表 + Redis 消费端幂等。
 *
 * <p><b>Stage 0 状态：</b>仅示例骨架，不实现业务逻辑。</p>
 *
 * <pre>{@code
 * // 1) 生产端：事务内落消息
 * @Transactional
 * public Order createOrder(OrderCreateCmd cmd) {
 *     Order order = Order.from(cmd);
 *     orderMapper.insert(order);
 *     messageTemplate.sendInTx("ORDER_CREATED", order.getOrderId(),
 *             "order.created", Map.of("orderId", order.getOrderId()));
 *     return order;
 * }
 *
 * // 2) 消费端：SDK 前置 Redis 两阶段幂等，业务零侵入
 * @KafkaListener(topics = "order.created", groupId = "inventory-order-created")
 * @IdempotentConsumer(topic = "order.created")
 * public void onOrderCreated(OrderCreatedEvent event, MessageId id) {
 *     stockService.freezeIfAbsent(event.orderId(), event.skuId());
 * }
 *
 * // 3) 失败链路：发送重试 3 次 → order.created.dlq → alarm.topic
 * // 4) T+1 02:00：reconcileMessages 汇总异常 → alarm.topic
 * }</pre>
 *
 * <p>详细设计见 {@code docs/04-local-message-sdk.md}。</p>
 */
public final class LocalMessageScenario {

    private LocalMessageScenario() {
    }

    public static void run() {
        throw new UnsupportedOperationException("Stage 1 实现后再启用：本地消息表 + 消费端幂等示例");
    }
}
