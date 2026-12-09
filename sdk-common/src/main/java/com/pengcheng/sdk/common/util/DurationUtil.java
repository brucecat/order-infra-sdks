package com.pengcheng.sdk.common.util;

import java.time.Duration;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 轻量时长解析工具：把 {@code 60s / 5m / 30m / 7d / 500ms} 解析为 {@link Duration}。
 *
 * <p>不引入额外依赖，供 SDK3/SDK4 的配置属性复用。</p>
 */
public final class DurationUtil {

    private static final Pattern PATTERN = Pattern.compile("^(\\d+)(ms|s|m|h|d)$", Pattern.CASE_INSENSITIVE);

    private DurationUtil() {}

    public static Duration parse(String text) {
        if (text == null || text.isBlank()) {
            throw new IllegalArgumentException("duration must not be blank");
        }
        Matcher m = PATTERN.matcher(text.trim().toLowerCase(Locale.ROOT));
        if (!m.matches()) {
            throw new IllegalArgumentException("invalid duration: " + text + " (expected like 500ms/60s/5m/7d)");
        }
        long value = Long.parseLong(m.group(1));
        return switch (m.group(2)) {
            case "ms" -> Duration.ofMillis(value);
            case "s" -> Duration.ofSeconds(value);
            case "m" -> Duration.ofMinutes(value);
            case "h" -> Duration.ofHours(value);
            case "d" -> Duration.ofDays(value);
            default -> throw new IllegalArgumentException("unsupported duration unit: " + m.group(2));
        };
    }
}
