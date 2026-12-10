package com.pengcheng.sdk.demo.engine;

import com.pengcheng.sdk.demo.common.DemoException;
import com.pengcheng.sdk.demo.model.DemoEvent;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * SDK 1（Kafka Offset）内存演示引擎。
 *
 * <p>忠实还原「双层游标 + watermark 水位线账期对齐」语义：
 * pull=各组拉取游标、done=各组已处理进度、safe=min(done)、watermark=max(pull)。
 * 快组追到水位线边界会被 pause（保持心跳），safe==watermark 时打 checkpoint 并 resume 全部。</p>
 */
@Component
public class OffsetEngine {

    private static final String TOPIC = "order.paid";
    private static final int PARTITION = 0;

    /** 组名 -> 拉取进度。三组速度不同，用于演示快组刹车。 */
    private final Map<String, Long> pull = new java.util.concurrent.ConcurrentHashMap<>();
    /** 各组已处理进度。 */
    private final Map<String, Long> done = new java.util.concurrent.ConcurrentHashMap<>();
    /** 各组速度：每 consume 一批量推进的条数。 */
    private final Map<String, Integer> speed = new LinkedHashMap<>();
    /** 被 pause 的组。 */
    private final List<String> paused = new ArrayList<>();
    /** 账期 checkpoint 列表。 */
    private final List<Map<String, Object>> checkpoints = new ArrayList<>();
    private volatile long lastCheckpointOffset = -1;
    private volatile int totalConsumed = 0;

    public OffsetEngine(EventBus bus) {
        speed.put("inventory-order-paid", 1); // 慢组：MySQL 库存
        speed.put("stats-order-paid", 3);     // 快组：ES 统计
        speed.put("notify-order-paid", 2);    // 中速组：通知
        reset(bus);
    }

    private void reset(EventBus bus) {
        pull.clear();
        done.clear();
        paused.clear();
        checkpoints.clear();
        speed.keySet().forEach(g -> {
            pull.put(g, 0L);
            done.put(g, 0L);
        });
        lastCheckpointOffset = -1;
        totalConsumed = 0;
        if (bus != null) {
            bus.publish("offset", "init", "info", "位点引擎已初始化", "topic=order.paid, 3 个消费组, 账号周期=5m");
        }
    }

    public synchronized Map<String, Object> consume(int count, EventBus bus) {
        if (count <= 0) {
            throw new DemoException(400, "count 必须为正数");
        }
        // 快组 pause 后若其他组抬高了 watermark，本组已落后边界 → 必须 resume 继续追赶。
        // 这正是 SDK 的 PauseResumeRegressionTest 覆盖的死锁场景。
        long currentWm = watermark();
        for (String group : new ArrayList<>(paused)) {
            if (pull.get(group) < currentWm) {
                paused.remove(group);
                bus.publish("offset", "resume", "info", "快组落后水位线，自动恢复",
                        group + " pull=" + pull.get(group) + " < watermark=" + currentWm + "，resume 继续追赶");
            }
        }
        for (Map.Entry<String, Integer> e : speed.entrySet()) {
            String group = e.getKey();
            // 快组 pause 后停止拉取（但保持 poll 心跳），慢组继续推进
            if (!paused.contains(group)) {
                pull.merge(group, (long) e.getValue() * count, Long::sum);
            }
            // 所有组持续处理已拉取的消息，done 追赶 pull，safe 才有机会追平 watermark
            long targetPull = pull.get(group);
            long nextDone = Math.min(targetPull, done.get(group) + (long) e.getValue() * count);
            done.put(group, nextDone);
        }
        totalConsumed += count;

        long wm = watermark();
        long safe = unifiedProgress();
        // 快组追到水位线边界 → pause（保持 poll 心跳）
        for (String group : speed.keySet()) {
            if (pull.get(group) >= wm && !paused.contains(group) && speed.get(group) > 1) {
                paused.add(group);
                bus.publish("offset", "pause", "warn", "快组触发水位线刹车",
                        group + " 拉游标=" + pull.get(group) + " 到达 watermark=" + wm + "，pause 但保持心跳");
            }
        }
        // safe == watermark → 账期对齐，打 checkpoint 并 resume
        if (safe >= wm && wm > lastCheckpointOffset) {
            lastCheckpointOffset = wm;
            Map<String, Object> cp = new LinkedHashMap<>();
            cp.put("period", "period-" + String.format("%03d", checkpoints.size() + 1));
            cp.put("offset", wm);
            cp.put("safe", safe);
            cp.put("checkpointAt", System.currentTimeMillis());
            checkpoints.add(cp);
            paused.clear();
            bus.publish("offset", "checkpoint", "success", "账期对齐，checkpoint 已提交",
                    "period=" + cp.get("period") + ", safe=watermark=" + wm + "，已恢复所有暂停组");
        } else {
            bus.publish("offset", "consume", "info", "消费推进 " + count + " 条",
                    "safe=" + safe + ", watermark=" + wm + ", 差距=" + (wm - safe) + " 条");
        }
        return snapshot();
    }

    public synchronized Map<String, Object> snapshot() {
        long wm = watermark();
        long safe = unifiedProgress();
        List<Map<String, Object>> groups = new ArrayList<>();
        for (String group : speed.keySet()) {
            Map<String, Object> g = new LinkedHashMap<>();
            g.put("group", group);
            g.put("pull", pull.get(group));
            g.put("done", done.get(group));
            g.put("speed", speed.get(group));
            g.put("role", group.contains("inventory") ? "慢组" : group.contains("stats") ? "快组" : "中速组");
            g.put("paused", paused.contains(group));
            g.put("reachedWatermark", pull.get(group) >= wm);
            groups.add(g);
        }
        Map<String, Object> snap = new LinkedHashMap<>();
        snap.put("topic", TOPIC);
        snap.put("partition", PARTITION);
        snap.put("groups", groups);
        snap.put("safe", safe);
        snap.put("watermark", wm);
        snap.put("aligned", safe >= wm);
        snap.put("lag", Math.max(0, wm - safe));
        snap.put("totalConsumed", totalConsumed);
        snap.put("checkpoints", new ArrayList<>(checkpoints));
        return snap;
    }

    public synchronized Map<String, Object> resetCursor(String group, long offset, EventBus bus) {
        if (!speed.containsKey(group)) {
            throw new DemoException(404, "未知消费组: " + group);
        }
        if (offset < 0) {
            throw new DemoException(400, "offset 不能为负数");
        }
        pull.put(group, offset);
        done.put(group, offset);
        paused.remove(group);
        bus.publish("offset", "reset", "info", "拉取游标已重置（补单回放）",
                group + " seek → " + offset + "，重启后从该位点重新消费");
        return snapshot();
    }

    public synchronized void resetAll(EventBus bus) {
        reset(bus);
    }

    private long watermark() {
        return pull.values().stream().mapToLong(Long::longValue).max().orElse(-1);
    }

    private long unifiedProgress() {
        return done.values().stream().mapToLong(Long::longValue).min().orElse(-1);
    }
}
