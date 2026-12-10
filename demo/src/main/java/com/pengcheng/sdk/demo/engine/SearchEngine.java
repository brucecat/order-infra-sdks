package com.pengcheng.sdk.demo.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.demo.common.DemoException;
import com.pengcheng.sdk.demo.model.DemoEvent;
import com.pengcheng.sdk.search.support.RestrictedSqlDialect;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 订单搜索演示引擎：用真实 SDK 的 RestrictedSqlDialect 把受限 SQL 转成 ES DSL，
 * 再用内存宽表模拟 ES 执行，支持 search_after 深分页与 ES 抖动降级回主表。
 */
@Service
public class SearchEngine {

    private final RestrictedSqlDialect dialect = new RestrictedSqlDialect(new ObjectMapper());
    private final List<Map<String, Object>> orders = new ArrayList<>();
    private volatile boolean esHealthy = true;
    private int querySeq = 0;

    private static final Pattern SQL = Pattern.compile(
            "^\\s*SELECT\\s+(.+?)\\s+FROM\\s+(\\w+)" +
                    "(?:\\s+WHERE\\s+(.+?))?" +
                    "(?:\\s+ORDER\\s+BY\\s+(.+?))?" +
                    "(?:\\s+LIMIT\\s+(\\d+))?" +
                    "\\s*;?\\s*$", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern COND = Pattern.compile(
            "(\\w+)\\s+(BETWEEN)\\s+(\\S+)\\s+AND\\s+(\\S+)" +
                    "|(\\w+)\\s*(IN|>=|<=|!=|=|>|<|LIKE)\\s*(\\([^)]*\\)|\\S+)",
            Pattern.CASE_INSENSITIVE);

    public SearchEngine() {
        seed();
    }

    private void seed() {
        orders.clear();
        String[][] raw = {
                {"SO202412010001", "SKU-1001", "120.00", "PAID", "华东仓", "2024-12-01T09:12:00"},
                {"SO202412010002", "SKU-1002", "89.50", "PAID", "华南仓", "2024-12-01T10:03:00"},
                {"SO202412010003", "SKU-1003", "256.80", "SHIPPED", "华北仓", "2024-12-01T11:45:00"},
                {"SO202412020004", "SKU-1001", "120.00", "PAID", "华东仓", "2024-12-02T08:30:00"},
                {"SO202412020005", "SKU-1004", "999.00", "CANCELLED", "西南仓", "2024-12-02T09:55:00"},
                {"SO202412020006", "SKU-1002", "89.50", "PAID", "华南仓", "2024-12-02T14:20:00"},
                {"SO202412030007", "SKU-1005", "45.00", "PAID", "华中仓", "2024-12-03T07:11:00"},
                {"SO202412030008", "SKU-1003", "256.80", "SHIPPED", "华北仓", "2024-12-03T12:00:00"},
                {"SO202412030009", "SKU-1006", "388.00", "PAID", "华东仓", "2024-12-03T15:42:00"},
                {"SO202412040010", "SKU-1001", "120.00", "PAID", "华东仓", "2024-12-04T09:18:00"},
                {"SO202412040011", "SKU-1007", "66.60", "PAID", "西北仓", "2024-12-04T16:05:00"},
                {"SO202412050012", "SKU-1004", "999.00", "PAID", "西南仓", "2024-12-05T10:36:00"},
        };
        for (String[] r : raw) {
            Map<String, Object> o = new LinkedHashMap<>();
            o.put("orderId", r[0]);
            o.put("skuId", r[1]);
            o.put("amount", Double.parseDouble(r[2]));
            o.put("status", r[3]);
            o.put("warehouse", r[4]);
            o.put("paidAt", r[5]);
            orders.add(o);
        }
    }

    public Map<String, Object> query(String sql, int pageSize, String nextToken,
                                     boolean forceFallback, EventBus bus) {
        long start = System.nanoTime();
        Map<String, Object> result = new LinkedHashMap<>();
        boolean supported = dialect.supports(sql);
        String dslJson = "—";
        boolean fromFallback = !supported || forceFallback || !esHealthy;

        if (supported) {
            try {
                dslJson = dialect.toEsDsl(sql, Map.of());
            } catch (RuntimeException ignored) {
                fromFallback = true;
            }
        }

        List<Map<String, Object>> matched;
        if (fromFallback) {
            matched = new ArrayList<>(orders); // 回退主表：忽略受限 SQL 条件，演示降级语义
        } else {
            Matcher m = SQL.matcher(sql);
            if (!m.matches()) {
                throw new DemoException(400, "SQL 解析失败");
            }
            Predicate<Map<String, Object>> filter = buildFilter(m.group(3));
            matched = orders.stream().filter(filter).toList();
            String orderBy = m.group(4);
            if (orderBy != null && !orderBy.isBlank()) {
                String[] parts = orderBy.trim().split("\\s+");
                String field = normalizeField(parts[0]);
                boolean desc = parts.length > 1 && "DESC".equalsIgnoreCase(parts[1]);
                Comparator<Map<String, Object>> cmp = Comparator.comparing(
                        o -> String.valueOf(o.getOrDefault(field, "")));
                matched = new ArrayList<>(matched);
                matched.sort(desc ? cmp.reversed() : cmp);
            }
        }

        int from = decodeCursor(nextToken);
        int size = Math.max(1, Math.min(pageSize, 100));
        int to = Math.min(from + size, matched.size());
        List<Map<String, Object>> page = new ArrayList<>(matched.subList(Math.min(from, matched.size()), to));
        String next = to < matched.size() ? encodeCursor(to) : null;

        result.put("total", matched.size());
        result.put("records", page);
        result.put("nextToken", next);
        result.put("fromFallback", fromFallback);
        result.put("dsl", dslJson);
        result.put("sql", sql);
        result.put("elapsedMs", (System.nanoTime() - start) / 1_000_000);
        result.put("queryId", "q-" + (++querySeq));
        bus.publish("search", fromFallback ? "fallback" : "query",
                fromFallback ? "warn" : "success",
                fromFallback ? "ES 降级，回退主表查询" : "订单检索完成",
                "命中=" + matched.size() + ", 本页=" + page.size() + ", 耗时=" + result.get("elapsedMs") + "ms");
        return result;
    }

    private Predicate<Map<String, Object>> buildFilter(String where) {
        if (where == null || where.isBlank()) {
            return o -> true;
        }
        List<Predicate<Map<String, Object>>> predicates = new ArrayList<>();
        Matcher m = COND.matcher(where);
        while (m.find()) {
            String field;
            String op;
            List<String> values = new ArrayList<>();
            if (m.group(1) != null) {
                field = normalizeField(m.group(1));
                op = "BETWEEN";
                values.add(unquote(m.group(3)));
                values.add(unquote(m.group(4)));
            } else {
                field = normalizeField(m.group(5));
                op = m.group(6).toUpperCase(Locale.ROOT);
                String raw = m.group(7);
                if (raw.startsWith("(") && raw.endsWith(")")) {
                    for (String v : raw.substring(1, raw.length() - 1).split(",")) {
                        values.add(unquote(v.trim()));
                    }
                } else {
                    values.add(unquote(raw));
                }
            }
            predicates.add(predicate(field, op, values));
        }
        return o -> predicates.stream().allMatch(p -> p.test(o));
    }

    private Predicate<Map<String, Object>> predicate(String field, String op, List<String> v) {
        return o -> {
            Object raw = o.get(field);
            if (raw == null) return false;
            String s = String.valueOf(raw);
            return switch (op) {
                case "=" -> s.equalsIgnoreCase(v.get(0));
                case "!=" -> !s.equalsIgnoreCase(v.get(0));
                case "IN" -> v.stream().anyMatch(x -> s.equalsIgnoreCase(x));
                case ">" -> cmp(s, v.get(0)) > 0;
                case ">=" -> cmp(s, v.get(0)) >= 0;
                case "<" -> cmp(s, v.get(0)) < 0;
                case "<=" -> cmp(s, v.get(0)) <= 0;
                case "BETWEEN" -> cmp(s, v.get(0)) >= 0 && cmp(s, v.get(1)) <= 0;
                case "LIKE" -> s.toLowerCase().contains(v.get(0).replace("%", "").toLowerCase());
                default -> true;
            };
        };
    }

    private int cmp(String a, String b) {
        try {
            return Double.compare(Double.parseDouble(a), Double.parseDouble(b));
        } catch (NumberFormatException e) {
            return a.compareToIgnoreCase(b);
        }
    }

    private String normalizeField(String f) {
        if ("order_id".equalsIgnoreCase(f) || "orderId".equalsIgnoreCase(f)) return "orderId";
        if ("sku_id".equalsIgnoreCase(f) || "skuId".equalsIgnoreCase(f)) return "skuId";
        if ("paid_at".equalsIgnoreCase(f) || "paidAt".equalsIgnoreCase(f)) return "paidAt";
        return f;
    }

    private String unquote(String s) {
        String t = s.trim();
        if (t.length() >= 2 && t.startsWith("'") && t.endsWith("'")) {
            return t.substring(1, t.length() - 1);
        }
        return t;
    }

    private String encodeCursor(int from) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(("from:" + from).getBytes());
    }

    private int decodeCursor(String token) {
        if (token == null || token.isBlank()) return 0;
        try {
            String s = new String(Base64.getUrlDecoder().decode(token));
            return Integer.parseInt(s.substring(s.indexOf(':') + 1));
        } catch (Exception e) {
            throw new DemoException(400, "非法 nextToken");
        }
    }

    public Map<String, Object> explain(String sql) {
        if (!dialect.supports(sql)) {
            throw new DemoException(400, "该 SQL 不在白名单内，SDK 会拒绝转换并回退主表");
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("supported", true);
        out.put("dsl", dialect.toEsDsl(sql, Map.of()));
        return out;
    }

    public Map<String, Object> setEsHealth(boolean healthy, EventBus bus) {
        this.esHealthy = healthy;
        bus.publish("search", "health", healthy ? "success" : "error",
                healthy ? "ES 集群已恢复" : "模拟 ES 集群抖动",
                healthy ? "后续查询走 ES DSL" : "后续查询将触发降级回主表");
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("esHealthy", healthy);
        return r;
    }

    public Map<String, Object> status() {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("esHealthy", esHealthy);
        r.put("documentCount", orders.size());
        r.put("dialect", "RestrictedSqlDialect (真实 SDK 代码)");
        return r;
    }

    public List<Map<String, Object>> sampleOrders() {
        return new ArrayList<>(orders);
    }
}
