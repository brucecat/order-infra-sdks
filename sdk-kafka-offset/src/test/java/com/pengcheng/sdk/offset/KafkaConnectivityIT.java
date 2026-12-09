package com.pengcheng.sdk.offset;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 连接真实 Kafka 的集成测试：验证 kafka-clients 4.2.1 与 broker 2.8.1 的兼容性，
 * 并验证「生产 → 消费 → 位点 seek」这条最小闭环。
 *
 * <p>读取 KAFKA_BOOTSTRAP 环境变量，未配置则跳过。使用随机 topic，不污染已有数据。</p>
 */
class KafkaConnectivityIT {

    private String bootstrap() {
        String b = System.getenv("KAFKA_BOOTSTRAP");
        Assumptions.assumeTrue(b != null && !b.isBlank(), "KAFKA_BOOTSTRAP 未配置，跳过");
        return b;
    }

    @Test
    void adminCanListAndCreateTopic() throws Exception {
        String bootstrap = bootstrap();
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 8000);

        String topic = "it-" + UUID.randomUUID().toString().substring(0, 8);
        try (Admin admin = Admin.create(p)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            var names = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            assertTrue(names.contains(topic), "新建的 topic 应可列出");
            System.out.println("[IT] 创建并列出 topic 成功: " + topic + ", 当前 topic 数=" + names.size());
        }
    }

    @Test
    void produceConsumeAndSeekRoundTrip() throws Exception {
        String bootstrap = bootstrap();
        String topic = "it-" + UUID.randomUUID().toString().substring(0, 8);

        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (Admin admin = Admin.create(adminProps)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }

        // 生产 5 条
        Properties prod = new Properties();
        prod.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        prod.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        prod.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        prod.put(ProducerConfig.ACKS_CONFIG, "1");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(prod)) {
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>(topic, "k" + i, "order-" + i)).get(10, TimeUnit.SECONDS);
            }
            producer.flush();
        }

        // 消费：从最早位点，读满 5 条
        Properties cons = new Properties();
        cons.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        cons.put(ConsumerConfig.GROUP_ID_CONFIG, "it-group-" + UUID.randomUUID());
        cons.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cons.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cons.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cons.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        int count = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cons)) {
            TopicPartition tp = new TopicPartition(topic, 0);
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));

            long deadline = System.currentTimeMillis() + 15000;
            while (count < 5 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : records) {
                    assertEquals("order-" + count, r.value());
                    count++;
                }
            }

            // 验证 seek：回退到 offset 2，下一条应是 order-2
            consumer.seek(tp, 2);
            String seekValue = null;
            deadline = System.currentTimeMillis() + 8000;
            while (seekValue == null && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    seekValue = r.value();
                    break;
                }
            }
            assertEquals("order-2", seekValue, "seek 到 offset 2 后应读到 order-2");
        }

        assertEquals(5, count);
        System.out.println("[IT] 生产/消费/seek 闭环成功, topic=" + topic);
    }
}
