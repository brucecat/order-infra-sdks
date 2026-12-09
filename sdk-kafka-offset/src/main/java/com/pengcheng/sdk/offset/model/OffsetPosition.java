package com.pengcheng.sdk.offset.model;

/**
 * 消费位点坐标：消费者组 + Topic + 分区 + 位点。
 *
 * <p>Redis Key 规则：{@code {prefix}:{group}:{topic}:{partition}}</p>
 */
public record OffsetPosition(String group, String topic, int partition, long offset) {
}
