package com.pengcheng.sdk.examples.offset;

import com.pengcheng.sdk.common.domain.OrderPaidEvent;
import com.pengcheng.sdk.offset.autoconfigure.KafkaOffsetProperties;
import com.pengcheng.sdk.offset.engine.OffsetManagedConsumer;
import com.pengcheng.sdk.offset.engine.OffsetManagedConsumerFactory;
import com.pengcheng.sdk.offset.model.ProgressSnapshot;
import com.pengcheng.sdk.offset.spi.AccountPeriod;
import com.pengcheng.sdk.offset.spi.CommitPolicy;
import com.pengcheng.sdk.offset.spi.OffsetStore;
import com.pengcheng.sdk.offset.spi.OrderEventHandler;
import com.pengcheng.sdk.offset.spi.WatermarkPolicy;
import com.pengcheng.sdk.offset.store.RedisOffsetStore;
import com.pengcheng.sdk.offset.support.BusinessSuccessCommitPolicy;
import com.pengcheng.sdk.offset.support.ConfigurableAccountPeriod;
import com.pengcheng.sdk.offset.support.MaxPullCursorWatermarkPolicy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * SDK 1 端到端演示：连接真实 Kafka + Redis，演示双层游标 + 水位线账期对齐。
 *
 * <p>三个消费者组消费同一 topic，处理速度不同：慢组模拟 MySQL 写入、快组模拟 ES 统计、
 * 中速组模拟通知。观察 safe=min(done) 与 watermark=max(pull) 的对齐过程。</p>
 *
 * <p>运行：KAFKA_BOOTSTRAP=... REDIS_HOST=... java -cp ... OffsetSdkDemo</p>
 */
public class OffsetSdkDemo {

    private static final String TOPIC = "order.paid";
    private static final int MSG_COUNT = 30;
    private static final String G_SLOW = "inventory-order-paid";
    private static final String G_FAST = "stats-order-paid";
    private static final String G_MID = "notify-order-paid";
    private static final List<String> GROUPS = List.of(G_SLOW, G_FAST, G_MID);

    private static final Map<String, AtomicInteger> processed = new ConcurrentHashMap<>();
    private static final List<OffsetManagedConsumer<OrderPaidEvent>> consumers = new ArrayList<>();

    public static void main(String[] args) throws Exception {
        String bootstrap = env("KAFKA_BOOTSTRAP", "111.228.10.93:9092");
        String redisHost = env("REDIS_HOST", "111.228.10.93");
        int redisPort = Integer.parseInt(env("REDIS_PORT", "6379"));

        System.out.println("=== SDK1 端到端演示 ===");
        System.out.println("Kafka: " + bootstrap + "   Redis: " + redisHost + ":" + redisPort + "\n");

        LettuceConnectionFactory factory = new LettuceConnectionFactory(new RedisStandaloneConfiguration(redisHost, redisPort));
        factory.afterPropertiesSet();
        StringRedisTemplate redis = new StringRedisTemplate(factory);

        String runId = UUID.randomUUID().toString().substring(0, 6);
        String topic = TOPIC + ".demo." + runId;
        String keyPrefix = "sdk:offset:demo:" + runId;

        OffsetStore store = new RedisOffsetStore(redis, keyPrefix, GROUPS);
        KafkaOffsetProperties props = new KafkaOffsetProperties();
        props.setMaxWatermarkLag(10000);
        props.setPausePollIntervalMs(100);
        OffsetManagedConsumerFactory consumerFactory = new OffsetManagedConsumerFactory(
                props, store, new MaxPullCursorWatermarkPolicy(),
                new BusinessSuccessCommitPolicy(), new ConfigurableAccountPeriod("1m"));

        try {
            createTopic(bootstrap, topic);
            System.out.println("[1/4] 创建 topic: " + topic);

            produce(bootstrap, topic);
            System.out.println("[2/4] 生产 " + MSG_COUNT + " 条订单支付消息");

            System.out.println("[3/4] 启动三组消费者（慢/中/快）...");
            for (String group : GROUPS) {
                processed.put(group, new AtomicInteger());
                long delayMs = switch (group) {
                    case G_SLOW -> 8;
                    case G_MID -> 3;
                    default -> 0;
                };
                startConsumer(bootstrap, topic, group, delayMs, consumerFactory);
            }

            System.out.println("[4/4] 监控进度（每 2 秒打印一次快照）：\n");
            for (int i = 0; i < 10; i++) {
                TimeUnit.SECONDS.sleep(2);
                ProgressSnapshot s = store.snapshot(topic, 0);
                System.out.printf("  t+%2ds  safe=%-4d watermark=%-4d  pull=%s  done=%s  aligned=%s%n",
                        (i + 1) * 2, s.unifiedProgress(), s.watermark(),
                        s.pullCursors(), s.doneCursors(), s.aligned());
                boolean allDone = GROUPS.stream().allMatch(g -> processed.get(g).get() >= MSG_COUNT);
                if (allDone && s.aligned()) {
                    System.out.println("\n  >>> 所有组处理完成且 safe 追平 watermark，账期对齐！");
                    break;
                }
            }

            System.out.println("\n=== 结果汇总 ===");
            GROUPS.forEach(g -> System.out.printf("  %-22s 已处理 %d/%d 条%n",
                    g, processed.get(g).get(), MSG_COUNT));
            ProgressSnapshot s = store.snapshot(topic, 0);
            System.out.printf("  unifiedProgress(safe)=%d  watermark=%d  aligned=%s%n",
                    s.unifiedProgress(), s.watermark(), s.aligned());
        } finally {
            // 先停消费者并等待线程退出，再关闭 Redis 工厂，避免销毁后仍被访问
            consumers.forEach(OffsetManagedConsumer::stop);
            TimeUnit.SECONDS.sleep(1);
            factory.destroy();
        }
    }

    private static void startConsumer(String bootstrap, String topic, String group, long delayMs,
                                      OffsetManagedConsumerFactory factory) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Consumer<String, String> consumer = new KafkaConsumer<>(p);

        OrderEventHandler<OrderPaidEvent> handler = event -> {
            if (delayMs > 0) {
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            processed.get(group).incrementAndGet();
        };

        OffsetManagedConsumer<OrderPaidEvent> managed = factory.create(
                topic, group, List.of(new TopicPartition(topic, 0)), consumer,
                OffsetSdkDemo::parseOrder, handler);
        consumers.add(managed);

        Thread t = new Thread(managed, "sdk-offset-" + group);
        t.setDaemon(true);
        t.start();
    }

    private static OrderPaidEvent parseOrder(String json) {
        String[] parts = json.split("\\|");
        return new OrderPaidEvent(parts[0], parts[1], Integer.parseInt(parts[2]), parts[3]);
    }

    private static void createTopic(String bootstrap, String topic) throws Exception {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (Admin admin = Admin.create(p)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
    }

    private static void produce(String bootstrap, String topic) throws Exception {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            for (int i = 0; i < MSG_COUNT; i++) {
                String value = String.format("ORD%04d|SKU%03d|%d|2026-12-09T01:00:%02d",
                        i, i % 10, i % 5 + 1, i % 60);
                producer.send(new ProducerRecord<>(topic, "key-" + i, value)).get(5, TimeUnit.SECONDS);
            }
            producer.flush();
        }
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return v == null || v.isBlank() ? def : v;
    }
}
