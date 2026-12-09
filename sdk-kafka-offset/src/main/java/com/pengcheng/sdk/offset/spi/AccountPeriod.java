package com.pengcheng.sdk.offset.spi;

import java.time.Instant;

/**
 * 【扩展点】账期切分与对齐判定。
 *
 * <p>默认实现（Stage 1）：{@code ConfigurableAccountPeriod}，按配置长度（默认 5 分钟）切分；
 * 日终 00:00 切换为自然日账期做全量对齐核对。</p>
 */
public interface AccountPeriod {

    /** 当前账期标识。 */
    String currentPeriod(Instant now);

    /** 该账期是否已结束（需要 checkpoint 收口）。 */
    boolean isExpired(Instant now, long periodStartEpochMs);

    /** 是否日终对账账期。 */
    boolean isDailySettlement(Instant now);
}
