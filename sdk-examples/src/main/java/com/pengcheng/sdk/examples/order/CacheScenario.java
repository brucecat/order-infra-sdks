package com.pengcheng.sdk.examples.order;

/**
 * SDK 3 场景示例：下单页公共数据（运费模板 / 优惠券规则 / 地区字典）两级缓存。
 *
 * <p><b>Stage 0 状态：</b>仅示例骨架，不实现业务逻辑。</p>
 *
 * <pre>{@code
 * // 读：SDK 自动走 Caffeine(L1) → Redis(L2) → DB，并回填
 * public ShippingTemplate getTemplate(Long id) {
 *     return cache.get("shipping-template:" + id, id, templateMapper::selectById);
 * }
 *
 * // 写：业务只更新 DB，缓存由 Canal binlog 事件自动失效
 * @Transactional
 * public void updateTemplate(ShippingTemplate t) {
 *     templateMapper.updateById(t);   // 无需任何缓存删除代码
 * }
 * }</pre>
 *
 * <p>详见 {@code docs/03-cache-sdk.md}。</p>
 */
public final class CacheScenario {

    private CacheScenario() {
    }

    public static void run() {
        throw new UnsupportedOperationException("Stage 1 实现后再启用：公共数据缓存一致性示例");
    }
}
