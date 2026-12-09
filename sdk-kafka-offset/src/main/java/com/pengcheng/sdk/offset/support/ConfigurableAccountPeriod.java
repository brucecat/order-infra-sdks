package com.pengcheng.sdk.offset.support;

import com.pengcheng.sdk.offset.spi.AccountPeriod;

import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 可配置账期：按固定窗口（默认 5m）切分，日终 00:00 后切为自然日账期做全量对齐。
 *
 * <p>账期 ID 用窗口起始的 epoch 分钟数，保证跨实例一致；
 * 日终判定用系统默认时区，可用构造参数覆盖。</p>
 */
public class ConfigurableAccountPeriod implements AccountPeriod {

    private static final Pattern DURATION = Pattern.compile("^(\\d+)(ms|s|m|h)$");

    private final long periodMs;
    private final ZoneId zone;

    public ConfigurableAccountPeriod(String period, ZoneId zone) {
        this.periodMs = parseDuration(period);
        this.zone = zone;
    }

    public ConfigurableAccountPeriod(String period) {
        this(period, ZoneId.systemDefault());
    }

    @Override
    public String currentPeriod(Instant now) {
        long millis = now.toEpochMilli();
        if (isDailySettlement(now)) {
            return "daily-" + now.atZone(zone).toLocalDate();
        }
        return String.valueOf(millis / periodMs);
    }

    @Override
    public boolean isExpired(Instant now, long periodStartEpochMs) {
        return now.toEpochMilli() - periodStartEpochMs >= periodMs;
    }

    @Override
    public boolean isDailySettlement(Instant now) {
        LocalTime t = now.atZone(zone).toLocalTime();
        return t.getHour() == 0 && t.getMinute() < 5;
    }

    public long periodMs() {
        return periodMs;
    }

    /** 解析 "5m" / "30s" / "2h" / "500ms"，非法值回退 5 分钟。 */
    public static long parseDuration(String text) {
        if (text == null || text.isBlank()) {
            return 5 * 60 * 1000L;
        }
        Matcher m = DURATION.matcher(text.trim().toLowerCase());
        if (!m.matches()) {
            return 5 * 60 * 1000L;
        }
        long n = Long.parseLong(m.group(1));
        return switch (m.group(2)) {
            case "ms" -> n;
            case "s" -> n * 1000L;
            case "m" -> n * 60 * 1000L;
            case "h" -> n * 60 * 60 * 1000L;
            default -> 5 * 60 * 1000L;
        };
    }
}
