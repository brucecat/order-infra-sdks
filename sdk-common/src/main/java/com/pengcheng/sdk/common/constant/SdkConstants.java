package com.pengcheng.sdk.common.constant;

/**
 * 全工程统一命名常量。所有 Topic / Key 前缀 / 配置前缀集中在此，禁止在业务代码中硬编码。
 *
 * <p>Stage 0：仅定义契约，不涉及任何中间件交互。</p>
 */
public final class SdkConstants {

    private SdkConstants() {
    }

    /** 配置前缀：sdk.{sdk-name}.* */
    public static final String CONFIG_PREFIX = "sdk";

    // ---------------- Kafka Topic ----------------
    public static final String TOPIC_ORDER_PAID = "order.paid";
    public static final String TOPIC_CANAL_ORDER_MAIN = "canal.order.main";
    public static final String TOPIC_CDC_ORDER_WIDE = "cdc.order.wide";
    public static final String TOPIC_CANAL_PUBLIC_DATA = "canal.public.data";
    public static final String TOPIC_ORDER_CREATED = "order.created";
    public static final String TOPIC_ORDER_CREATED_DLQ = "order.created.dlq";
    public static final String TOPIC_ALARM = "alarm.topic";

    // ---------------- Redis Key 前缀 ----------------
    public static final String REDIS_KEY_OFFSET = "sdk:offset";
    public static final String REDIS_KEY_CACHE = "sdk:cache:public";
    public static final String REDIS_CHANNEL_CACHE_INVALIDATE = "sdk:cache:invalidate";

    // ---------------- Elasticsearch ----------------
    public static final String ES_INDEX_ORDER_WIDE = "order_wide_v1";

    // ---------------- 公共数据表名 ----------------
    public static final String TABLE_SHIPPING_TEMPLATE = "t_shipping_template";
    public static final String TABLE_COUPON_RULE = "t_coupon_rule";
    public static final String TABLE_REGION = "t_region";

    // ---------------- 消息状态 ----------------
    public static final String MSG_STATUS_PENDING = "PENDING";
    public static final String MSG_STATUS_PROCESSING = "PROCESSING";
    public static final String MSG_STATUS_SENT = "SENT";
    public static final String MSG_STATUS_FAILED = "FAILED";
    public static final String MSG_STATUS_DEAD = "DEAD";
}
