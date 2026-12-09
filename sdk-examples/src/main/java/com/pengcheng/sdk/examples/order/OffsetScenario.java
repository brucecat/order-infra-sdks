package com.pengcheng.sdk.examples.order;

/**
 * SDK 1 场景示例：支付成功事件多组下游消费，双层游标 + 水位线账期。
 *
 * <p><b>Stage 0 状态：</b>仅示例骨架，不实现业务逻辑。</p>
 *
 * <pre>{@code
 * // 1) 业务实现幂等处理器（Stage 1 接口）
 * @Component
 * class StockDeductHandler implements OrderEventHandler<OrderPaidEvent> {
 *     public void handle(OrderPaidEvent e) {
 *         stockService.deductIfAbsent(e.orderId(), e.skuId(), e.qty());
 *     }
 * }
 *
 * // 2) 慢组：MySQL 库存；快组：ES 统计。各组独立拉取，快组到水位线自动 pause()
 * @KafkaListener(topics = "order.paid", groupId = "inventory-order-paid")
 * @OffsetManaged(topic = "order.paid", group = "inventory-order-paid")
 * public void onMessage(OrderPaidEvent event) {
 *     stockDeductHandler.handle(event);       // 成功后 SDK 更新 done 游标
 * }
 *
 * // 3) 运维：查看账期对齐快照
 * ProgressSnapshot s = offsetManager.snapshot("order.paid", 0);
 * // s.unifiedProgress() 追平 s.watermark() → 打 checkpoint，resume 所有暂停组
 *
 * // 4) 补单回放
 * offsetManager.resetPullCursor("order.paid", 0, "inventory-order-paid", 1024L);
 * }</pre>
 *
 * <p>详细设计见 {@code docs/01-kafka-offset-sdk.md}。</p>
 */
public final class OffsetScenario {

    private OffsetScenario() {
    }

    public static void run() {
        throw new UnsupportedOperationException("Stage 1 实现后再启用：双层游标 + 水位线账期示例");
    }
}
