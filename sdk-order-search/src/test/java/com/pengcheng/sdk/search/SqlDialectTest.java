package com.pengcheng.sdk.search;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.search.spi.SqlDialect;
import com.pengcheng.sdk.search.support.RestrictedSqlDialect;
import com.pengcheng.sdk.search.support.SearchAfterToken;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** SDK2 纯逻辑测试：SQL 白名单转换 + 游标编解码，不依赖 ES。 */
class SqlDialectTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final SqlDialect dialect = new RestrictedSqlDialect(mapper);

    @Test
    void convertsWhereToEsDsl() throws Exception {
        String sql = """
                SELECT order_id, status, amount
                FROM t_order
                WHERE buyer_id = :buyerId
                  AND status = :status
                  AND created_at >= :from
                  AND title LIKE :keyword
                ORDER BY created_at DESC
                LIMIT 20
                """;
        assertTrue(dialect.supports(sql));
        String dsl = dialect.toEsDsl(sql, Map.of(
                "buyerId", "BUYER-1", "status", "PAID",
                "from", "2026-12-01", "keyword", "%手机%"));
        JsonNode root = mapper.readTree(dsl);

        JsonNode filters = root.path("query").path("bool").path("filter");
        assertEquals(4, filters.size());
        assertEquals("BUYER-1", filters.get(0).path("term").path("buyerId").asText());
        assertEquals("PAID", filters.get(1).path("term").path("status").asText());
        assertEquals("2026-12-01", filters.get(2).path("range").path("createdAt").path("gte").asText());
        assertEquals("手机", filters.get(3).path("match").path("title").asText());
        assertEquals("desc", root.path("sort").get(0).path("createdAt").asText());
        assertEquals(20, root.path("size").asInt());
        assertTrue(root.path("track_total_hits").asBoolean());
        assertEquals("orderId", root.path("_source").get(0).asText());
    }

    @Test
    void supportsInBetweenAndLimit() throws Exception {
        String sql = """
                SELECT * FROM t_order
                WHERE status IN (:s1, :s2) AND amount BETWEEN :min AND :max
                LIMIT 50
                """;
        String dsl = dialect.toEsDsl(sql, Map.of("s1", "PAID", "s2", "SHIPPED", "min", 10, "max", 100));
        JsonNode filters = mapper.readTree(dsl).path("query").path("bool").path("filter");
        assertEquals(2, filters.size());
        assertEquals(2, filters.get(0).path("terms").path("status").size());
        assertEquals(10, filters.get(1).path("range").path("amount").path("gte").asInt());
        assertEquals(100, filters.get(1).path("range").path("amount").path("lte").asInt());
    }

    @Test
    void rejectsUnsupportedSql() {
        assertFalse(dialect.supports("SELECT * FROM t_order WHERE status = 'PAID' OR amount > 10"));
        assertFalse(dialect.supports("SELECT * FROM t_order WHERE amount > (SELECT MAX(amount) FROM t_order)"));
        assertFalse(dialect.supports("DELETE FROM t_order"));
        assertFalse(dialect.supports(null));
    }

    @Test
    void searchAfterTokenRoundTrip() {
        SearchAfterToken codec = new SearchAfterToken(mapper);
        String dsl = "{\"size\":20}";
        List<Object> sort = List.of(1700000000000L, "ORD-1");
        String token = codec.encode(dsl, sort);
        assertNotNull(token);
        assertFalse(token.contains("="), "Base64URL 应去掉 padding");
        SearchAfterToken.Payload p = codec.decode(token);
        assertEquals(dsl, p.dslJson());
        assertEquals(sort, p.sortValues());
    }

    @Test
    void malformedTokenThrows() {
        SearchAfterToken codec = new SearchAfterToken(mapper);
        assertThrows(RuntimeException.class, () -> codec.decode("not-a-valid-token"));
    }
}
