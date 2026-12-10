package com.pengcheng.sdk.demo.engine;

import com.pengcheng.sdk.demo.common.DemoException;
import com.pengcheng.sdk.demo.model.DemoEvent;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 本地消息表演示引擎：事务落库 → 扫描发送 → 失败退避重试 → 死信 → 消费端 Redis 两阶段幂等。
 */
@Service
public class MessageEngine {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private final AtomicLong seq = new AtomicLong(1000);
    private final Map<Long, Map<String, Object>> messages = new ConcurrentHashMap<>();
    private final Map<String, String> idempotency = new ConcurrentHashMap<>(); // key -> PROCESSING/DONE
    private final List<Map<String, Object>> logs = new ArrayList<>();
    private int maxRetry = 3;
    private int failureRate = 30; // 百分比，用于演示重试

    public MessageEngine() {
        send("ORDER_CREATED", "SO202412010001", "order.created", "{\"orderId\":\"SO202412010001\",\"amount\":120.00}", false, null);
        send("ORDER_PAID", "SO202412010002", "order.paid", "{\"orderId\":\"SO202412010002\",\"amount\":89.50}", false, null);
        send("ORDER_CREATED", "SO202412010003", "order.created", "{\"orderId\":\"SO202412010003\",\"amount\":256.80}", false, null);
    }

    public synchronized Map<String, Object> send(String bizType, String bizId, String topic,
                                                  String payload, boolean forceFail, EventBus bus) {
        if (bizId == null || bizId.isBlank()) {
            throw new DemoException(400, "bizId 不能为空");
        }
        long id = seq.incrementAndGet();
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("bizType", bizType == null ? "ORDER_CREATED" : bizType);
        m.put("bizId", bizId);
        m.put("topic", topic == null ? "order.created" : topic);
        m.put("payload", payload == null ? "{}" : payload);
        m.put("status", "PENDING");
        m.put("retryCount", 0);
        m.put("forceFail", forceFail);
        String now = LocalDateTime.now().format(FMT);
        m.put("createdAt", now);
        m.put("updatedAt", now);
        m.put("nextRetryTime", now);
        messages.put(id, m);
        log("PENDING", "消息事务落库 " + bizId + " → " + m.get("topic"));
        if (bus != null) {
            bus.publish("message", "pending", "info", "本地消息已落库（事务内）",
                    "id=" + id + ", bizId=" + bizId + ", topic=" + m.get("topic"));
        }
        return new LinkedHashMap<>(m);
    }

    public synchronized Map<String, Object> scan(EventBus bus) {
        int sent = 0, retried = 0, dead = 0;
        List<Map<String, Object>> snapshot = new ArrayList<>(messages.values());
        snapshot.sort((a, b) -> Long.compare((Long) a.get("id"), (Long) b.get("id")));
        for (Map<String, Object> m : snapshot) {
            String status = String.valueOf(m.get("status"));
            if (!"PENDING".equals(status) && !"RETRY".equals(status)) continue;
            boolean forced = Boolean.TRUE.equals(m.get("forceFail"));
            boolean fail = forced ? (Integer) m.get("retryCount") < 1 : (Math.random() * 100 < failureRate);
            int retry = (Integer) m.get("retryCount");
            if (fail && retry < maxRetry) {
                m.put("status", "RETRY");
                m.put("retryCount", retry + 1);
                m.put("nextRetryTime", LocalDateTime.now().plusSeconds(2L << retry).format(FMT));
                m.put("updatedAt", LocalDateTime.now().format(FMT));
                retried++;
                log("RETRY", "发送失败，第 " + (retry + 1) + " 次退避重试，bizId=" + m.get("bizId"));
                bus.publish("message", "retry", "warn", "消息发送失败，进入退避重试",
                        "bizId=" + m.get("bizId") + ", retry=" + (retry + 1) + "/" + maxRetry);
            } else if (fail) {
                m.put("status", "DEAD");
                m.put("updatedAt", LocalDateTime.now().format(FMT));
                dead++;
                log("DEAD", "超过最大重试次数，进入死信队列，bizId=" + m.get("bizId"));
                bus.publish("message", "dead", "error", "消息进入死信队列",
                        "bizId=" + m.get("bizId") + ", 已重试 " + retry + " 次");
            } else {
                m.put("status", "SENT");
                m.put("updatedAt", LocalDateTime.now().format(FMT));
                sent++;
                log("SENT", "消息已送达 Kafka，bizId=" + m.get("bizId"));
                bus.publish("message", "sent", "success", "消息送达 Kafka",
                        "bizId=" + m.get("bizId") + ", topic=" + m.get("topic"));
            }
        }
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("sent", sent);
        r.put("retried", retried);
        r.put("dead", dead);
        r.put("total", messages.size());
        return r;
    }

    public synchronized Map<String, Object> consume(String messageId, boolean duplicate, EventBus bus) {
        Map<String, Object> m = messages.get(parseId(messageId));
        if (m == null) {
            throw new DemoException(404, "消息不存在: " + messageId);
        }
        String key = "sdk:msg:consumed:" + m.get("topic") + ":" + m.get("bizId");
        String state = idempotency.get(key);
        Map<String, Object> r = new LinkedHashMap<>();
        if ("DONE".equals(state) || duplicate) {
            r.put("action", "SKIP");
            r.put("reason", "DONE 键命中（7d TTL）或模拟重复投递，幂等跳过");
            r.put("key", key);
            bus.publish("message", "idempotent", "warn", "消费端幂等命中，跳过重复消息",
                    key + " → 幂等跳过，未产生重复业务写入");
            return r;
        }
        idempotency.put(key, "PROCESSING");
        log("PROCESSING", "消费端设置 PROCESSING 短 TTL(5m)，bizId=" + m.get("bizId"));
        idempotency.put(key, "DONE");
        m.put("status", "CONSUMED");
        m.put("updatedAt", LocalDateTime.now().format(FMT));
        log("DONE", "业务处理完成，升级 DONE 长 TTL(7d)，bizId=" + m.get("bizId"));
        r.put("action", "CONSUME");
        r.put("reason", "两阶段幂等：PROCESSING(5m) → DONE(7d)，业务已执行");
        r.put("key", key);
        bus.publish("message", "consume", "success", "消费端完成两阶段幂等消费",
                key + " → DONE，业务执行成功");
        return r;
    }

    private long parseId(String s) {
        try {
            return Long.parseLong(s);
        } catch (Exception e) {
            throw new DemoException(400, "非法 messageId: " + s);
        }
    }

    private void log(String status, String detail) {
        Map<String, Object> l = new LinkedHashMap<>();
        l.put("time", LocalDateTime.now().format(FMT));
        l.put("status", status);
        l.put("detail", detail);
        synchronized (logs) {
            logs.add(0, l);
            if (logs.size() > 100) logs.remove(logs.size() - 1);
        }
    }

    public synchronized List<Map<String, Object>> list() {
        List<Map<String, Object>> out = new ArrayList<>();
        messages.values().stream()
                .sorted((a, b) -> Long.compare((Long) b.get("id"), (Long) a.get("id")))
                .forEach(m -> {
                    Map<String, Object> copy = new LinkedHashMap<>(m);
                    copy.remove("forceFail");
                    out.add(copy);
                });
        return out;
    }

    public synchronized Map<String, Object> stats() {
        long pending = 0, sent = 0, retry = 0, dead = 0, consumed = 0;
        for (Map<String, Object> m : messages.values()) {
            switch (String.valueOf(m.get("status"))) {
                case "PENDING" -> pending++;
                case "SENT" -> sent++;
                case "RETRY" -> retry++;
                case "DEAD" -> dead++;
                case "CONSUMED" -> consumed++;
                default -> { }
            }
        }
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("total", messages.size());
        r.put("pending", pending);
        r.put("sent", sent);
        r.put("retry", retry);
        r.put("dead", dead);
        r.put("consumed", consumed);
        r.put("maxRetry", maxRetry);
        r.put("failureRate", failureRate);
        return r;
    }

    public synchronized Map<String, Object> reconcile() {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("period", "T+1 " + LocalDateTime.now().minusDays(1).toLocalDate());
        r.put("totalMessages", messages.size());
        r.put("delivered", stats().get("sent"));
        r.put("deadLetter", stats().get("dead"));
        r.put("anomaly", stats().get("dead"));
        r.put("reconciledAt", LocalDateTime.now().format(FMT));
        return r;
    }

    public synchronized List<Map<String, Object>> logs() {
        return new ArrayList<>(logs);
    }

    public synchronized void setFailureRate(int rate) {
        this.failureRate = Math.max(0, Math.min(100, rate));
    }

    public synchronized void reset(EventBus bus) {
        messages.clear();
        idempotency.clear();
        logs.clear();
        seq.set(1000);
        bus.publish("message", "reset", "info", "消息引擎已重置", "消息表与幂等键已清空");
    }
}
