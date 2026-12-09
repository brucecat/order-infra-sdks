package com.pengcheng.sdk.cache.support;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.cache.autoconfigure.CacheProperties;
import com.pengcheng.sdk.cache.model.CacheInvalidateEvent;
import com.pengcheng.sdk.cache.spi.CacheEventSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Kafka 适配器：消费 canal.public.data，把 binlog JSON 转为 {@link CacheInvalidateEvent} 后交给事件源。
 *
 * <p>作为独立 Bean 由自动配置注册（这里用编程式注册消费容器，避免占用业务的 @KafkaListener 注解）。
 * 本类只做"接消息 → 转事件 → 委派"，位点幂等在事件源中处理。</p>
 */
public class CanalCacheKafkaListener {

    private final CacheEventSource eventSource;
    private final ObjectMapper mapper;
    private final String topic;

    public CanalCacheKafkaListener(CacheEventSource eventSource, ObjectMapper mapper, CacheProperties properties) {
        this.eventSource = eventSource;
        this.mapper = mapper;
        this.topic = properties.getCanalTopic();
    }

    /** 消息处理入口（由 Kafka 容器工厂注册为 MessageListener）。 */
    public void onMessage(ConsumerRecord<String, String> record) {
        try {
            JsonNode root = mapper.readTree(record.value());
            // Canal 扁平消息约定：table / pk / pos / op（详见方案 §2.2）
            String table = text(root, "table");
            Object pk = root.path("pk").isValueNode() ? mapper.convertValue(root.get("pk"), Object.class) : null;
            long pos = root.path("pos").asLong(0);
            String op = text(root, "op");
            if (table == null || pk == null) {
                return;
            }
            eventSource.consume(new CacheInvalidateEvent(table, pk, pos, op));
        } catch (Exception e) {
            throw new RuntimeException("handle canal cache event failed", e);
        }
    }

    private String text(JsonNode root, String field) {
        JsonNode n = root.get(field);
        return n == null || n.isNull() ? null : n.asText();
    }
}
