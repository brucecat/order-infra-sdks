package com.pengcheng.sdk.offset.engine;

import com.pengcheng.sdk.offset.autoconfigure.KafkaOffsetProperties;
import com.pengcheng.sdk.offset.spi.AccountPeriod;
import com.pengcheng.sdk.offset.spi.CommitPolicy;
import com.pengcheng.sdk.offset.spi.OffsetStore;
import com.pengcheng.sdk.offset.spi.OrderEventHandler;
import com.pengcheng.sdk.offset.spi.WatermarkPolicy;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;

import java.util.Collection;
import java.util.function.Function;

/**
 * {@link OffsetManagedConsumer} 工厂：把 SDK 的公共依赖注入进去，
 * 业务侧只需提供 topic / group / 分区 / 反序列化器 / 事件处理器。
 */
public class OffsetManagedConsumerFactory {

    private final KafkaOffsetProperties properties;
    private final OffsetStore store;
    private final WatermarkPolicy watermarkPolicy;
    private final CommitPolicy commitPolicy;
    private final AccountPeriod accountPeriod;

    public OffsetManagedConsumerFactory(KafkaOffsetProperties properties, OffsetStore store,
                                        WatermarkPolicy watermarkPolicy, CommitPolicy commitPolicy,
                                        AccountPeriod accountPeriod) {
        this.properties = properties;
        this.store = store;
        this.watermarkPolicy = watermarkPolicy;
        this.commitPolicy = commitPolicy;
        this.accountPeriod = accountPeriod;
    }

    public <T> OffsetManagedConsumer<T> create(String topic, String group,
                                               Collection<TopicPartition> partitions,
                                               Consumer<String, String> consumer,
                                               Function<String, T> deserializer,
                                               OrderEventHandler<T> handler) {
        return new OffsetManagedConsumer<>(topic, group, partitions, consumer, store,
                watermarkPolicy, commitPolicy, accountPeriod,
                new com.pengcheng.sdk.offset.support.KafkaPauseController(properties.getPausePollIntervalMs()),
                deserializer, handler, properties);
    }
}
