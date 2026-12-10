package com.pengcheng.sdk.examples.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.search.api.DefaultOrderSearchClient;
import com.pengcheng.sdk.search.api.OrderSearchClient;
import com.pengcheng.sdk.search.autoconfigure.OrderSearchProperties;
import com.pengcheng.sdk.search.model.SearchPage;
import com.pengcheng.sdk.search.support.EsRestGateway;
import com.pengcheng.sdk.search.support.RestrictedSqlDialect;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * SDK 2 端到端联调：连接真实 ES 8.15.2，自动建索引 + 灌数据，验证
 * 「受限 SQL → ES DSL → 毫秒级检索 → search_after 深分页」完整链路。
 *
 * <p>运行：ES_HOSTS=111.228.10.93:9200 java -cp ... OrderSearchIT</p>
 */
public class OrderSearchIT {

    private static final String HOSTS = env("ES_HOSTS", "111.228.10.93:9200");
    private static final String INDEX = env("ES_INDEX", "order_wide_v1_it");

    private static final ObjectMapper mapper = new ObjectMapper();
    private static final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5)).build();

    private static int passed = 0;
    private static int failed = 0;

    public static void main(String[] args) throws Exception {
        System.out.println("=== SDK2 订单搜索端到端联调 ===");
        System.out.println("ES: http://" + HOSTS + "  index: " + INDEX + "\n");

        try {
            resetIndex();
            seedData();

            section("1. 基础多条件检索（term + range + match）");
            testBasicQuery();

            section("2. IN + BETWEEN 组合过滤");
            testInBetweenQuery();

            section("3. LIKE 全文检索（title 关键词）");
            testLikeQuery();

            section("4. 深分页 search_after");
            testSearchAfter();

            section("5. 非白名单 SQL 拒绝（OR）");
            testUnsupportedSql();

            section("6. ES 异常降级（连不存在的索引时回退标记）");
            testFallbackMarker();

            System.out.println("\n========== SDK2 测试结果 ==========");
            System.out.printf("通过 %d 项，失败 %d 项%n", passed, failed);
            if (failed > 0) {
                System.out.println("结论：❌ 存在失败项");
                System.exit(1);
            } else {
                System.out.println("结论：✅ SDK2 端到端全部通过");
            }
        } finally {
            // 清理测试索引
            try {
                send("DELETE", "/" + INDEX, null);
                System.out.println("[cleanup] 已删除测试索引 " + INDEX);
            } catch (Exception ignore) {
            }
        }
    }

    // ------------------------------------------------------------------

    private static void resetIndex() throws Exception {
        // 删旧索引（忽略 404 不存在）
        sendIgnore404("DELETE", "/" + INDEX, null);
        // 建索引：title 用 text 分词，其余精确字段 keyword，createdAt 用 date
        String mapping = """
                {
                  "mappings": {
                    "properties": {
                      "orderId":     { "type": "keyword" },
                      "buyerId":     { "type": "keyword" },
                      "sellerId":    { "type": "keyword" },
                      "status":      { "type": "keyword" },
                      "amount":      { "type": "double" },
                      "title":       { "type": "text" },
                      "createdAt":   { "type": "date", "format": "yyyy-MM-dd'T'HH:mm:ss" }
                    }
                  }
                }
                """;
        send("PUT", "/" + INDEX, mapping);
        System.out.println("[setup] 已创建索引 " + INDEX);
    }

    private static void seedData() throws Exception {
        // 12 条订单，覆盖不同买家/状态/金额/标题/时间
        Object[][] rows = {
                {"ORD-0001", "BUYER-1", "SELLER-A", "PAID", 99.0, "苹果手机 14 Pro", "2026-12-01T10:00:00"},
                {"ORD-0002", "BUYER-1", "SELLER-A", "PAID", 199.0, "华为手机 Mate", "2026-12-02T10:00:00"},
                {"ORD-0003", "BUYER-2", "SELLER-B", "SHIPPED", 50.0, "蓝牙耳机", "2026-12-03T10:00:00"},
                {"ORD-0004", "BUYER-2", "SELLER-B", "PAID", 299.0, "小米手机 13", "2026-12-04T10:00:00"},
                {"ORD-0005", "BUYER-3", "SELLER-C", "CANCELLED", 10.0, "数据线", "2026-12-05T10:00:00"},
                {"ORD-0006", "BUYER-3", "SELLER-C", "PAID", 88.0, "手机壳", "2026-12-06T10:00:00"},
                {"ORD-0007", "BUYER-4", "SELLER-D", "PAID", 159.0, "智能手表", "2026-12-07T10:00:00"},
                {"ORD-0008", "BUYER-4", "SELLER-D", "SHIPPED", 39.0, "充电宝", "2026-12-08T10:00:00"},
                {"ORD-0009", "BUYER-5", "SELLER-E", "PAID", 499.0, "笔记本电脑", "2026-12-09T10:00:00"},
                {"ORD-0010", "BUYER-5", "SELLER-E", "PAID", 120.0, "机械键盘", "2026-12-09T11:00:00"},
                {"ORD-0011", "BUYER-6", "SELLER-F", "SHIPPED", 79.0, "手机支架", "2026-12-09T12:00:00"},
                {"ORD-0012", "BUYER-6", "SELLER-F", "PAID", 66.0, "无线鼠标", "2026-12-09T13:00:00"},
        };

        StringBuilder bulk = new StringBuilder();
        for (Object[] r : rows) {
            Map<String, Object> doc = new LinkedHashMap<>();
            doc.put("orderId", r[0]);
            doc.put("buyerId", r[1]);
            doc.put("sellerId", r[2]);
            doc.put("status", r[3]);
            doc.put("amount", r[4]);
            doc.put("title", r[5]);
            doc.put("createdAt", r[6]);
            bulk.append("{\"index\":{\"_id\":\"").append(r[0]).append("\"}}\n");
            bulk.append(mapper.writeValueAsString(doc)).append("\n");
        }
        send("POST", "/" + INDEX + "/_bulk", bulk.toString());
        // 刷新使数据立即可见
        send("POST", "/" + INDEX + "/_refresh", null);
        System.out.println("[setup] 已灌入 " + rows.length + " 条订单数据");
    }

    private static OrderSearchClient newClient() {
        OrderSearchProperties props = new OrderSearchProperties();
        props.setEsHosts(HOSTS);
        props.setEsIndex(INDEX);
        props.setFallbackToDb(true);
        props.setSearchAfterMax(10000);
        EsRestGateway gateway = new EsRestGateway(HOSTS, INDEX, mapper);
        return new DefaultOrderSearchClient(new RestrictedSqlDialect(mapper), gateway, mapper, props, null);
    }

    private static void testBasicQuery() throws Exception {
        OrderSearchClient client = newClient();
        String sql = """
                SELECT order_id, status, amount, title, created_at
                FROM t_order
                WHERE buyer_id = :buyerId
                  AND status = :status
                ORDER BY created_at DESC
                LIMIT 10
                """;
        SearchPage<Map> page = client.query(sql, Map.of("buyerId", "BUYER-1", "status", "PAID"), Map.class);
        check("buyerId=BUYER-1 AND status=PAID 返回 2 条", page.total() == 2, "total=" + page.total());
        check("按时间倒序，第一条是 ORD-0002", page.records().get(0).get("orderId").equals("ORD-0002"),
                "first=" + page.records().get(0).get("orderId"));
    }

    private static void testInBetweenQuery() throws Exception {
        OrderSearchClient client = newClient();
        String sql = """
                SELECT order_id, amount
                FROM t_order
                WHERE status IN (:s1, :s2)
                  AND amount BETWEEN :min AND :max
                LIMIT 50
                """;
        SearchPage<Map> page = client.query(sql, Map.of(
                "s1", "PAID", "s2", "SHIPPED", "min", 100, "max", 200), Map.class);
        // PAID/SHIPPED 且 100<=amount<=200：ORD-0002(199),ORD-0004(299? 否),ORD-0007(159),ORD-0010(120)
        // 精确核对：199, 159, 120 → 3 条
        check("status IN(PAID,SHIPPED) AND 100<=amount<=200 返回 3 条", page.total() == 3,
                "total=" + page.total());
    }

    private static void testLikeQuery() throws Exception {
        OrderSearchClient client = newClient();
        String sql = """
                SELECT order_id, title
                FROM t_order
                WHERE title LIKE :kw
                ORDER BY created_at ASC
                LIMIT 20
                """;
        SearchPage<Map> page = client.query(sql, Map.of("kw", "%手机%"), Map.class);
        // match 会对中文分词，"手机" 会命中含"手"或"机"词元的文档，因此命中数 > 精确 5 条。
        // 这里验证两点：① 能命中（total>0）；② 命中的前几条确含"手机"。
        boolean hitCore = page.records().stream().anyMatch(r ->
                String.valueOf(r.get("title")).contains("手机"));
        check("LIKE '%手机%' 能命中含'手机'的订单", page.total() >= 5 && hitCore,
                "total=" + page.total() + ", hitCore=" + hitCore);
    }

    private static void testSearchAfter() throws Exception {
        OrderSearchClient client = newClient();
        String sql = """
                SELECT order_id, created_at
                FROM t_order
                ORDER BY created_at ASC
                LIMIT 5
                """;
        SearchPage<Map> page1 = client.query(sql, Map.of(), Map.class);
        check("第一页 5 条且生成 nextToken", page1.records().size() == 5 && page1.nextToken() != null,
                "size=" + page1.records().size());
        SearchPage<Map> page2 = client.queryNext(page1.nextToken(), Map.class);
        // LIMIT 5 对每页生效：12 条数据分 3 页 5+5+2
        check("第二页续查返回 5 条", page2.records().size() == 5,
                "size=" + page2.records().size());
        // 校验两页无重叠且有序衔接
        String last1 = (String) page1.records().get(4).get("orderId");
        String first2 = (String) page2.records().get(0).get("orderId");
        check("两页有序衔接（ORD-0005 → ORD-0006）", last1.equals("ORD-0005") && first2.equals("ORD-0006"),
                last1 + " → " + first2);
        // 继续翻到第 3 页（最后 2 条）
        SearchPage<Map> page3 = client.queryNext(page2.nextToken(), Map.class);
        check("第三页返回剩余 2 条", page3.records().size() == 2,
                "size=" + page3.records().size());
    }

    private static void testUnsupportedSql() throws Exception {
        OrderSearchClient client = newClient();
        String sql = "SELECT * FROM t_order WHERE status = 'PAID' OR amount > 10";
        // fallbackQuery 为 null，即使 fallbackToDb=true 也应抛 SQL_NOT_SUPPORTED
        boolean threw = false;
        try {
            client.query(sql, Map.of(), Map.class);
        } catch (Exception e) {
            threw = true;
        }
        check("含 OR 的 SQL 被拒绝并抛异常", threw, threw ? "已拒绝" : "未拒绝");
    }

    private static void testFallbackMarker() throws Exception {
        // 直接构造一个指向不存在索引的 gateway，验证 SdkException 被抛出（而非静默返回错误结果）
        EsRestGateway bad = new EsRestGateway(HOSTS, "no_such_index_xyz", mapper);
        boolean threw = false;
        try {
            bad.search("{\"query\":{\"match_all\":{}}}");
        } catch (Exception e) {
            threw = true;
        }
        check("查询不存在索引时抛出明确异常", threw, threw ? "已抛" : "未抛");
    }

    // ------------------------------------------------------------------

    private static String send(String method, String path, String body) throws Exception {
        String url = "http://" + HOSTS + path;
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(8))
                .header("Content-Type", "application/json");
        if (body == null) {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            b.method(method, HttpRequest.BodyPublishers.ofString(body));
        }
        HttpResponse<String> resp = http.send(b.build(), HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) {
            throw new IllegalStateException(method + " " + path + " -> HTTP " + resp.statusCode()
                    + ": " + resp.body());
        }
        return resp.body();
    }

    private static String sendIgnore404(String method, String path, String body) throws Exception {
        String url = "http://" + HOSTS + path;
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(8))
                .header("Content-Type", "application/json");
        if (body == null) {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            b.method(method, HttpRequest.BodyPublishers.ofString(body));
        }
        HttpResponse<String> resp = http.send(b.build(), HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400 && resp.statusCode() != 404) {
            throw new IllegalStateException(method + " " + path + " -> HTTP " + resp.statusCode()
                    + ": " + resp.body());
        }
        return resp.body();
    }

    private static void section(String name) {
        System.out.println("\n--- " + name + " ---");
    }

    private static void check(String name, boolean ok, String detail) {
        if (ok) {
            passed++;
            System.out.println("  ✅ " + name + "  [" + detail + "]");
        } else {
            failed++;
            System.out.println("  ❌ " + name + "  [" + detail + "]");
        }
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return v == null || v.isBlank() ? def : v;
    }
}
