package com.pengcheng.sdk.common.domain;

/**
 * 订单支付事件契约（四个 SDK 共用示例）。
 *
 * <p>Stage 0：仅作为领域契约骨架；Stage 1 起由各 SDK 的序列化层映射。</p>
 *
 * @param orderId 订单号，全局幂等键
 * @param skuId   商品 SKU
 * @param qty     数量
 * @param paidAt  支付时间（ISO-8601）
 */
public record OrderPaidEvent(String orderId, String skuId, int qty, String paidAt) {
}
