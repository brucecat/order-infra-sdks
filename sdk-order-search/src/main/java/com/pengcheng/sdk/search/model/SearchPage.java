package com.pengcheng.sdk.search.model;

import java.util.List;

/**
 * 检索结果分页骨架。
 *
 * @param total    命中总数
 * @param records  当前页数据
 * @param nextToken search_after 游标（为空表示无下一页）
 * @param fromFallback 结果是否来自主表回退
 */
public record SearchPage<T>(long total, List<T> records, String nextToken, boolean fromFallback) {
}
