package com.pengcheng.sdk.demo.engine;

import com.pengcheng.sdk.demo.common.DemoException;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 公共数据缓存演示引擎：Caffeine(L1) + Redis(L2) 两级缓存 + binlog 事件失效。
 * 用内存 Map 模拟两级存储，保留命中统计、TTL、位点幂等等关键语义。
 */
@Service
public class CacheEngine {

    private record Entry(String value, long expireAt, long hits, String source) {}

    private final Map<String, Entry> l1 = new ConcurrentHashMap<>();
    private final Map<String, Entry> l2 = new ConcurrentHashMap<>();
    private final Map<String, String> db = new ConcurrentHashMap<>();
    private final List<Map<String, Object>> events = new ArrayList<>();

    private long l1TtlMs = 60_000;
    private long l2TtlMs = 30 * 60_000;
    private long l1Hits = 0, l2Hits = 0, misses = 0, invalidations = 0;
    private String lastPos = "0";

    public CacheEngine() {
        db.put("shipping:1001", "运费模板-华东-包邮");
        db.put("shipping:1002", "运费模板-华南-8元");
        db.put("coupon:2001", "满199减30");
        db.put("coupon:2002", "新人立减10");
        db.put("region:3301", "浙江省-杭州市");
        db.put("region:4401", "广东省-深圳市");
    }

    public synchronized Map<String, Object> get(String key, EventBus bus) {
        if (key == null || key.isBlank()) {
            throw new DemoException(400, "cacheKey 不能为空");
        }
        long now = System.currentTimeMillis();
        Entry e1 = l1.get(key);
        if (e1 != null && e1.expireAt() > now) {
            l1Hits++;
            l1.put(key, new Entry(e1.value(), e1.expireAt(), e1.hits() + 1, "L1"));
            return result(key, e1.value(), "L1", e1.hits() + 1);
        }
        if (e1 != null) l1.remove(key);

        Entry e2 = l2.get(key);
        if (e2 != null && e2.expireAt() > now) {
            l2Hits++;
            Entry promoted = new Entry(e2.value(), Math.min(e2.expireAt(), now + l1TtlMs), e2.hits() + 1, "L1");
            l1.put(key, promoted);
            bus.publish("cache", "l2-hit", "info", "L2 命中，回填 L1", key + " → " + e2.value());
            return result(key, e2.value(), "L2", e2.hits() + 1);
        }
        if (e2 != null) l2.remove(key);

        misses++;
        String value = db.getOrDefault(key, "DB@" + key + " (回源值)");
        Entry loaded = new Entry(value, now + l2TtlMs, 1L, "DB");
        l2.put(key, loaded);
        l1.put(key, new Entry(value, now + l1TtlMs, 0L, "DB"));
        db.putIfAbsent(key, value);
        bus.publish("cache", "db-load", "info", "L1/L2 未命中，DB 回源并回填", key + " → " + value);
        return result(key, value, "DB", 1);
    }

    private Map<String, Object> result(String key, String value, String source, long hits) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("key", key);
        r.put("value", value);
        r.put("source", source);
        r.put("hits", hits);
        r.put("l1Size", l1.size());
        r.put("l2Size", l2.size());
        return r;
    }

    public synchronized Map<String, Object> invalidate(String key, String table, String pk,
                                                       long pos, String source, EventBus bus) {
        List<String> removed = new ArrayList<>();
        if (key != null && !key.isBlank()) {
            if (l1.remove(key) != null || l2.remove(key) != null) removed.add(key);
        } else if (table != null && !table.isBlank()) {
            String t = table.toLowerCase(Locale.ROOT);
            Iterator<String> it = l1.keySet().iterator();
            while (it.hasNext()) {
                String k = it.next();
                if (k.toLowerCase(Locale.ROOT).startsWith(t + ":")) {
                    removed.add(k);
                    it.remove();
                    l2.remove(k);
                }
            }
        } else {
            throw new DemoException(400, "请提供 key 或 table");
        }
        // binlog 位点幂等：重复位点跳过
        if (pos > 0 && String.valueOf(pos).equals(lastPos)) {
            bus.publish("cache", "pos-skip", "info", "binlog 位点重复，幂等跳过", "pos=" + pos);
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("skipped", true);
            r.put("pos", pos);
            return r;
        }
        if (pos > 0) lastPos = String.valueOf(pos);
        invalidations += removed.size();
        Map<String, Object> ev = new LinkedHashMap<>();
        ev.put("time", System.currentTimeMillis());
        ev.put("table", table);
        ev.put("pk", pk);
        ev.put("keys", removed);
        ev.put("pos", pos);
        ev.put("source", source == null ? "binlog" : source);
        events.add(0, ev);
        if (events.size() > 100) events.remove(events.size() - 1);
        bus.publish("cache", "invalidate", "success", "binlog 事件驱动缓存失效",
                (table == null ? key : table) + " 失效 " + removed.size() + " 个 key，广播已发出");
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("skipped", false);
        r.put("removed", removed);
        r.put("pos", pos);
        return r;
    }

    public synchronized Map<String, Object> stats() {
        long total = l1Hits + l2Hits + misses;
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("l1Size", l1.size());
        r.put("l2Size", l2.size());
        r.put("l1Hits", l1Hits);
        r.put("l2Hits", l2Hits);
        r.put("misses", misses);
        r.put("totalReads", total);
        r.put("hitRate", total == 0 ? 0 : Math.round((l1Hits + l2Hits) * 1000.0 / total) / 10.0);
        r.put("invalidations", invalidations);
        r.put("lastPos", lastPos);
        r.put("l1Ttl", l1TtlMs / 1000 + "s");
        r.put("l2Ttl", l2TtlMs / 60_000 + "m");
        return r;
    }

    public synchronized List<Map<String, Object>> entries() {
        List<Map<String, Object>> list = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (Map.Entry<String, Entry> e : l1.entrySet()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("key", e.getKey());
            item.put("level", "L1");
            item.put("value", e.getValue().value());
            item.put("hits", e.getValue().hits());
            item.put("ttlRemainingSec", Math.max(0, (e.getValue().expireAt() - now) / 1000));
            list.add(item);
        }
        for (Map.Entry<String, Entry> e : l2.entrySet()) {
            if (l1.containsKey(e.getKey())) continue;
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("key", e.getKey());
            item.put("level", "L2");
            item.put("value", e.getValue().value());
            item.put("hits", e.getValue().hits());
            item.put("ttlRemainingSec", Math.max(0, (e.getValue().expireAt() - now) / 1000));
            list.add(item);
        }
        return list;
    }

    public synchronized List<Map<String, Object>> events() {
        return new ArrayList<>(events);
    }

    public synchronized void reset(EventBus bus) {
        l1.clear();
        l2.clear();
        events.clear();
        l1Hits = l2Hits = misses = invalidations = 0;
        lastPos = "0";
        bus.publish("cache", "reset", "info", "缓存引擎已重置", "L1/L2 已清空，统计归零");
    }
}
