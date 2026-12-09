package com.pengcheng.sdk.message.spi;

/**
 * 【扩展点】告警通道。
 *
 * <p>默认实现（Stage 1）：{@code KafkaAlarmNotifier}，向专用 {@code alarm.topic} 发一条消息模拟人工告警。</p>
 */
public interface AlarmNotifier {

    /**
     * @param alarmType 告警类型，如 LOCAL_MESSAGE_DEAD / LOCAL_MESSAGE_RECONCILE
     * @param payload   结构化告警内容（不含敏感信息）
     */
    void alarm(String alarmType, java.util.Map<String, Object> payload);
}
