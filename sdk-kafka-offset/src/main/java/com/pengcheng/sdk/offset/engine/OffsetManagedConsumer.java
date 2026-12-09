package com.pengcheng.sdk.offset.engine;

import com.pengcheng.sdk.offset.api.OffsetManager;
import com.pengcheng.sdk.offset.autoconfigure.KafkaOffsetProperties;
import com.pengcheng.sdk.offset.model.OffsetPosition;
import com.pengcheng.sdk.offset.model.ProgressSnapshot;
import com.pengcheng.sdk.offset.spi.AccountPeriod;
import com.pengcheng.sdk.offset.spi.CommitPolicy;
import com.pengcheng.sdk.offset.spi.ConsumerPauseController;
import com.pengcheng.sdk.offset.spi.OrderEventHandler;
import com.pengcheng.sdk.offset.spi.OffsetStore;
import com.pengcheng.sdk.offset.spi.WatermarkPolicy;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;

/**
 * SDK 1 核心消费引擎：对业务代码零侵入地托管 Kafka 消费进度。
 *
 * <p>业务侧只需提供反序列化器与 {@link OrderEventHandler}，引擎负责：</p>
 * <ol>
 *   <li>启动时从 Redis 的 pull 游标 seek，崩溃后按数据进度续跑</li>
 *   <li>拉取后立即更新本组 pull 游标（各组独立，不互相拖累）</li>
 *   <li>业务成功才更新 done 游标，进而推进统一进度 safe</li>
 *   <li>快组到达 watermark 边界主动 pause，但持续 poll() 保持心跳</li>
 *   <li>safe 追平 watermark 时打 checkpoint 并 resume 全部暂停分区</li>
 * </ol>
 *
 * <p><b>前提</b>：{@code handler} 必须按业务唯一键（如 orderId）幂等。</p>
 */
public class OffsetManagedConsumer<T> implements Runnable, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(OffsetManagedConsumer.class);

    private final String topic;
    private final String group;
    private final Collection<TopicPartition> partitions;
    private final Consumer<String, String> consumer;
    private final OffsetStore store;
    private final WatermarkPolicy watermarkPolicy;
    private final CommitPolicy commitPolicy;
    private final AccountPeriod accountPeriod;
    private final ConsumerPauseController pauseController;
    private final Function<String, T> deserializer;
    private final OrderEventHandler<T> handler;
    private final KafkaOffsetProperties properties;
    private final Duration pollTimeout;

    private volatile boolean running = true;
    private String lastCheckpointPeriod;

    public OffsetManagedConsumer(String topic, String group, Collection<TopicPartition> partitions,
                                 Consumer<String, String> consumer, OffsetStore store,
                                 WatermarkPolicy watermarkPolicy, CommitPolicy commitPolicy,
                                 AccountPeriod accountPeriod, ConsumerPauseController pauseController,
                                 Function<String, T> deserializer, OrderEventHandler<T> handler,
                                 KafkaOffsetProperties properties) {
        this.topic = topic;
        this.group = group;
        this.partitions = List.copyOf(partitions);
        this.consumer = consumer;
        this.store = store;
        this.watermarkPolicy = watermarkPolicy;
        this.commitPolicy = commitPolicy;
        this.accountPeriod = accountPeriod;
        this.pauseController = pauseController;
        this.deserializer = deserializer;
        this.handler = handler;
        this.properties = properties;
        this.pollTimeout = Duration.ofMillis(200);
    }

    /** 按 Redis pull 游标 seek；无记录则从最早位点开始。 */
    public void seekToStoredPosition() {
        for (TopicPartition tp : partitions) {
            long cursor = store.loadPullCursor(topic, tp.partition(), group);
            if (cursor >= 0) {
                consumer.seek(tp, cursor);
                log.info("[{}] seek to pull cursor {} for {}", group, cursor, tp);
            } else {
                consumer.seekToBeginning(List.of(tp));
                log.info("[{}] no pull cursor, seek to beginning for {}", group, tp);
            }
        }
    }

    @Override
    public void run() {
        consumer.assign(partitions);
        seekToStoredPosition();
        log.info("[{}] consumer started on {} partitions={}", group, topic, partitions);

        while (running) {
            try {
                evaluateBoundary();
                ConsumerRecords<String, String> records = consumer.poll(pollTimeout);
                for (ConsumerRecord<String, String> record : records) {
                    handleRecord(record);
                    if (!running) {
                        break;
                    }
                }
                afterBatch();
            } catch (org.apache.kafka.common.errors.WakeupException e) {
                if (!running) {
                    break;
                }
                throw e;
            } catch (Exception e) {
                log.error("[{}] consume loop error, will continue", group, e);
            }
        }
        log.info("[{}] consumer stopped", group);
    }

    /** 逐条处理：先推 pull 游标，再执行业务，成功才推 done 游标。 */
    private void handleRecord(ConsumerRecord<String, String> record) {
        long next = record.offset() + 1;
        store.updatePullCursor(topic, record.partition(), group, next);

        boolean success;
        try {
            T event = deserializer.apply(record.value());
            handler.handle(event);
            success = true;
        } catch (Exception e) {
            success = false;
            log.warn("[{}] business handling failed at {}-{}, offset not advanced",
                    group, topic, record.offset(), e);
        }

        if (commitPolicy.shouldCommit(new OffsetPosition(group, topic, record.partition(), record.offset()), success)) {
            store.updateProcessedCursor(topic, record.partition(), group, next);
        }
    }

    /**
     * 账期对齐检查：
     * <ul>
     *   <li>尚无消息（watermark &lt; 0）→ 不做任何启停</li>
     *   <li>安全进度追平水位线 → 打 checkpoint 并恢复拉取</li>
     *   <li>到达水位线且安全进度未追平 → 暂停本组分区（保持 poll 心跳）</li>
     *   <li>落后于水位线 → 确保恢复拉取（关键：其他组抬高 watermark 后，
     *       已暂停的快组必须能重新追，否则会永久卡死）</li>
     * </ul>
     */
    private void evaluateBoundary() {
        for (TopicPartition tp : partitions) {
            ProgressSnapshot snapshot = store.snapshot(topic, tp.partition());
            if (snapshot.watermark() < 0) {
                continue;
            }
            if (snapshot.aligned()) {
                resumeAndCheckpoint(tp, snapshot);
            } else if (snapshot.reachedWatermark(group)) {
                pauseController.pause(topic, tp.partition(), group);
            } else {
                pauseController.resume(topic, tp.partition(), group);
            }
        }
    }

    private void afterBatch() {
        for (TopicPartition tp : partitions) {
            ProgressSnapshot snapshot = store.snapshot(topic, tp.partition());
            if (watermarkPolicy.exceededMaxLag(snapshot, properties.getMaxWatermarkLag())) {
                log.warn("[{}] watermark lag exceeded: safe={} watermark={}",
                        group, snapshot.unifiedProgress(), snapshot.watermark());
            }
        }
    }

    private void resumeAndCheckpoint(TopicPartition tp, ProgressSnapshot snapshot) {
        pauseController.resume(topic, tp.partition(), group);
        String period = accountPeriod.currentPeriod(Instant.now());
        if (!period.equals(lastCheckpointPeriod)) {
            store.markCheckpoint(period, snapshot.watermark());
            lastCheckpointPeriod = period;
            log.info("[{}] checkpoint period={} offset={}, all groups aligned, resumed",
                    group, period, snapshot.watermark());
        }
    }

    /** 供运维/测试查询当前对齐快照。 */
    public ProgressSnapshot snapshot(int partition) {
        return store.snapshot(topic, partition);
    }

    public String group() {
        return group;
    }

    public void stop() {
        running = false;
        consumer.wakeup();
    }

    @Override
    public void close() {
        stop();
        consumer.close();
    }
}
