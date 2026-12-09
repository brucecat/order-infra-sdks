package com.pengcheng.sdk.offset.support;

import com.pengcheng.sdk.offset.spi.ConsumerPauseController;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 基于 Kafka 原生 consumer.pause()/resume() 的启停控制器。
 *
 * <p>关键：pause 期间<b>必须继续调用 poll()</b> 以维持与 coordinator 的心跳，
 * 否则会被判死触发 rebalance。pause 只停止消息拉取，不影响心跳。</p>
 *
 * <p>每个本 SDK 管理的 consumer 实例独立持有一个控制器，
 * 通过 {@link #bind(Consumer)} 绑定底层 consumer。</p>
 */
public class KafkaPauseController implements ConsumerPauseController {

    private final Duration heartbeatPollMs;
    private final Set<TopicPartition> paused = ConcurrentHashMap.newKeySet();
    private volatile Consumer<String, String> consumer;

    public KafkaPauseController(long pollIntervalMs) {
        this.heartbeatPollMs = Duration.ofMillis(Math.max(1, pollIntervalMs));
    }

    public void bind(Consumer<String, String> consumer) {
        this.consumer = consumer;
    }

    @Override
    public void pause(String topic, int partition, String group) {
        if (consumer == null) {
            return;
        }
        TopicPartition tp = new TopicPartition(topic, partition);
        if (paused.add(tp)) {
            consumer.pause(Set.of(tp));
        }
    }

    @Override
    public void resume(String topic, int partition, String group) {
        if (consumer == null) {
            return;
        }
        TopicPartition tp = new TopicPartition(topic, partition);
        if (paused.remove(tp)) {
            consumer.resume(Set.of(tp));
        }
    }

    @Override
    public void heartbeatPoll() {
        if (consumer == null) {
            return;
        }
        ConsumerRecords<String, String> ignored = consumer.poll(heartbeatPollMs);
        // 暂停期间不应拉取到消息；若消费组仍分配了未暂停分区，忽略即可。
    }

    public boolean isPaused(String topic, int partition) {
        return paused.contains(new TopicPartition(topic, partition));
    }

    public Map<String, Long> pausedPartitions() {
        return paused.stream().collect(ConcurrentHashMap::new,
                (m, tp) -> m.put(tp.topic() + "-" + tp.partition(), 1L), Map::putAll);
    }
}
