package com.pengcheng.sdk.cache.model;

/**
 * 缓存失效事件（由 binlog 转换而来）。
 *
 * @param table      变更表名
 * @param primaryKey 变更主键
 * @param binlogPos  binlog 位点，用于幂等丢弃旧事件
 * @param operation  INSERT / UPDATE / DELETE
 */
public record CacheInvalidateEvent(String table, Object primaryKey, long binlogPos, String operation) {
}
