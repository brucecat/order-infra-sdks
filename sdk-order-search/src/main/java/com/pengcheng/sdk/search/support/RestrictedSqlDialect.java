package com.pengcheng.sdk.search.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pengcheng.sdk.common.error.SdkErrorCode;
import com.pengcheng.sdk.common.error.SdkException;
import com.pengcheng.sdk.search.spi.SqlDialect;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 受限 SQL 方言：只接受白名单子集，转换为 ES DSL JSON。
 *
 * <p>支持：SELECT 字段 / FROM 表 / WHERE(=,!=,IN,&gt;,&gt;=,&lt;,&lt;=,BETWEEN,LIKE,AND)
 * / ORDER BY / LIMIT。不支持子查询、函数、OR、多表 JOIN —— 一律拒绝，
 * 交由上层回退主表，避免"转换失真返回错结果"（方案 §4 关键取舍）。</p>
 *
 * <p>全程用 Jackson 节点树组装 DSL，参数值以 JSON 节点写入，杜绝字符串拼接注入。</p>
 */
public class RestrictedSqlDialect implements SqlDialect {

    private static final Pattern SQL = Pattern.compile(
            "^\\s*SELECT\\s+(.+?)\\s+FROM\\s+(\\w+)" +
            "(?:\\s+WHERE\\s+(.+?))?" +
            "(?:\\s+ORDER\\s+BY\\s+(.+?))?" +
            "(?:\\s+LIMIT\\s+(\\d+))?" +
            "\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private static final Pattern CONDITION = Pattern.compile(
            "(\\w+)\\s+(BETWEEN)\\s+(\\S+)\\s+AND\\s+(\\S+)" +
            "|" +
            "(\\w+)\\s*(IN|>=|<=|!=|=|>|<|LIKE)\\s*(\\([^)]*\\)|\\S+)",
            Pattern.CASE_INSENSITIVE);

    private static final Pattern ORDER_ITEM = Pattern.compile(
            "(\\w+)(?:\\s+(ASC|DESC))?", Pattern.CASE_INSENSITIVE);

    private final ObjectMapper mapper;

    public RestrictedSqlDialect() {
        this(new ObjectMapper());
    }

    public RestrictedSqlDialect(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public boolean supports(String sql) {
        if (sql == null || sql.isBlank()) {
            return false;
        }
        try {
            parse(sql);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    @Override
    public String toEsDsl(String sql, Map<String, Object> params) {
        Parsed p = parse(sql);
        Map<String, Object> args = params == null ? Map.of() : params;

        ObjectNode root = mapper.createObjectNode();
        ObjectNode query = root.putObject("query");
        ObjectNode bool = query.putObject("bool");
        ArrayNode filter = bool.putArray("filter");
        for (Cond c : p.conditions()) {
            filter.add(toClause(c, args));
        }
        if (filter.isEmpty()) {
            // 无过滤条件时用 match_all；bool.must 必须是数组，元素为 {"match_all":{}}
            ArrayNode must = bool.putArray("must");
            ObjectNode matchAll = mapper.createObjectNode();
            matchAll.putObject("match_all");
            must.add(matchAll);
        }

        if (!p.orderBy().isEmpty()) {
            ArrayNode sort = root.putArray("sort");
            for (Order o : p.orderBy()) {
                sort.add(mapper.createObjectNode().put(o.field(), o.desc() ? "desc" : "asc"));
            }
        }
        int size = p.limit() > 0 ? Math.min(p.limit(), 10000) : 20;
        root.put("size", size);
        root.put("track_total_hits", true);
        ArrayNode source = root.putArray("_source");
        for (String f : p.selectFields()) {
            source.add(f);
        }
        try {
            return mapper.writeValueAsString(root);
        } catch (Exception e) {
            throw new SdkException(SdkErrorCode.SQL_NOT_SUPPORTED, e);
        }
    }

    /** 解析后的结构（内部）。 */
    private record Parsed(List<String> selectFields, String table, List<Cond> conditions,
                          List<Order> orderBy, int limit) {}
    private record Cond(String column, String op, List<String> rawValues) {}
    private record Order(String field, boolean desc) {}

    private Parsed parse(String sql) {
        Matcher m = SQL.matcher(sql);
        if (!m.matches()) {
            throw unsupported(sql);
        }

        String selectRaw = m.group(1).trim();
        List<String> fields = new ArrayList<>();
        if ("*".equals(selectRaw)) {
            fields.add("*");
        } else {
            for (String f : selectRaw.split(",")) {
                String col = f.trim();
                if (!col.matches("\\w+")) {
                    throw unsupported(sql);
                }
                fields.add(toEsField(col));
            }
        }
        String table = m.group(2);

        List<Cond> conditions = parseWhere(m.group(3), sql);
        List<Order> orders = parseOrderBy(m.group(4), sql);
        int limit = m.group(5) == null ? 0 : Integer.parseInt(m.group(5));
        return new Parsed(fields, table, conditions, orders, limit);
    }

    private List<Cond> parseWhere(String where, String sql) {
        List<Cond> result = new ArrayList<>();
        if (where == null || where.isBlank()) {
            return result;
        }
        // 拒绝 OR，避免优先级歧义导致转换失真
        if (Pattern.compile("\\bOR\\b", Pattern.CASE_INSENSITIVE).matcher(where).find()) {
            throw unsupported(sql);
        }
        Matcher m = CONDITION.matcher(where);
        int cursor = 0;
        while (m.find()) {
            String gap = where.substring(cursor, m.start()).trim();
            if (!result.isEmpty() && !"AND".equalsIgnoreCase(gap)) {
                throw unsupported(sql);
            }
            if (m.group(1) != null) {
                // BETWEEN col BETWEEN a AND b
                result.add(new Cond(toEsField(m.group(1)), "BETWEEN",
                        List.of(m.group(3), m.group(4))));
            } else {
                String op = m.group(6).toUpperCase(Locale.ROOT);
                String raw = m.group(7);
                List<String> values = new ArrayList<>();
                if (raw.startsWith("(") && raw.endsWith(")")) {
                    String inner = raw.substring(1, raw.length() - 1).trim();
                    if (!inner.isEmpty()) {
                        for (String v : inner.split(",")) {
                            values.add(v.trim());
                        }
                    }
                } else {
                    values.add(raw);
                }
                result.add(new Cond(toEsField(m.group(5)), op, values));
            }
            cursor = m.end();
        }
        if (!where.substring(cursor).trim().isEmpty()) {
            throw unsupported(sql);
        }
        return result;
    }

    private List<Order> parseOrderBy(String orderBy, String sql) {
        List<Order> result = new ArrayList<>();
        if (orderBy == null || orderBy.isBlank()) {
            return result;
        }
        for (String part : orderBy.split(",")) {
            Matcher m = ORDER_ITEM.matcher(part.trim());
            if (!m.matches()) {
                throw unsupported(sql);
            }
            result.add(new Order(toEsField(m.group(1)), "DESC".equalsIgnoreCase(m.group(2))));
        }
        return result;
    }

    private ObjectNode toClause(Cond c, Map<String, Object> args) {
        String field = c.column();
        return switch (c.op()) {
            case "=" -> kv("term", kv(field, resolve(c.rawValues().get(0), args)));
            case "!=" -> kv("must_not", kv("term", kv(field, resolve(c.rawValues().get(0), args))));
            case "IN" -> {
                ArrayNode arr = mapper.createArrayNode();
                c.rawValues().forEach(v -> addValue(arr, resolve(v, args)));
                ObjectNode terms = mapper.createObjectNode();
                terms.set(field, arr);
                yield kv("terms", terms);
            }
            case ">", ">=", "<", "<=" -> {
                String key = switch (c.op()) {
                    case ">" -> "gt";
                    case ">=" -> "gte";
                    case "<" -> "lt";
                    default -> "lte";
                };
                yield kv("range", kv(field, kv(key, resolve(c.rawValues().get(0), args))));
            }
            case "BETWEEN" -> {
                ObjectNode range = kv("gte", resolve(c.rawValues().get(0), args));
                range.set("lte", mapper.valueToTree(resolve(c.rawValues().get(1), args)));
                yield kv("range", kv(field, range));
            }
            case "LIKE" -> {
                String v = String.valueOf(resolve(c.rawValues().get(0), args));
                String cleaned = v.replace("%", "").replace("_", " ").trim();
                yield kv("match", kv(field, cleaned));
            }
            default -> throw unsupported(c.op());
        };
    }

    /** 创建单键 ObjectNode，值统一经 valueToTree 转换，规避 put 重载歧义。 */
    private ObjectNode kv(String key, Object value) {
        ObjectNode node = mapper.createObjectNode();
        node.set(key, mapper.valueToTree(value));
        return node;
    }

    private Object resolve(String token, Map<String, Object> args) {
        String t = token.trim();
        if (t.startsWith(":")) {
            String name = t.substring(1);
            if (!args.containsKey(name)) {
                throw new SdkException(SdkErrorCode.SQL_NOT_SUPPORTED, "missing param: " + name);
            }
            return args.get(name);
        }
        if (t.length() >= 2 && t.startsWith("'") && t.endsWith("'")) {
            return t.substring(1, t.length() - 1);
        }
        if (t.matches("-?\\d+")) {
            return Long.parseLong(t);
        }
        if (t.matches("-?\\d+\\.\\d+")) {
            return Double.parseDouble(t);
        }
        return t;
    }

    private void addValue(ArrayNode arr, Object value) {
        arr.add(mapper.valueToTree(value));
    }

    /** t_order 下划线字段 → ES 宽表驼峰字段。 */
    private String toEsField(String column) {
        if ("*".equals(column)) return "*";
        StringBuilder sb = new StringBuilder();
        boolean upper = false;
        for (char ch : column.toCharArray()) {
            if (ch == '_') {
                upper = true;
            } else if (upper) {
                sb.append(Character.toUpperCase(ch));
                upper = false;
            } else {
                sb.append(ch);
            }
        }
        return sb.toString();
    }

    private SdkException unsupported(String detail) {
        return new SdkException(SdkErrorCode.SQL_NOT_SUPPORTED, "unsupported SQL: " + detail);
    }
}
