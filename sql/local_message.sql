-- ============================================================
-- SDK 4 本地消息表 DDL
-- 必须与业务表（t_order）同库，才能共享 @Transactional 事务。
-- MySQL 8.4+（当前环境端口 3307）
-- ============================================================

CREATE TABLE IF NOT EXISTS t_local_message (
    id              BIGINT       NOT NULL AUTO_INCREMENT COMMENT '消息主键，同时作为消费幂等 messageId',
    biz_type        VARCHAR(64)  NOT NULL COMMENT '业务类型，如 ORDER_CREATED',
    biz_id          VARCHAR(64)  NOT NULL COMMENT '业务主键，如 orderId',
    topic           VARCHAR(128) NOT NULL COMMENT '目标 Topic',
    payload         TEXT         NOT NULL COMMENT '消息体 JSON',
    status          VARCHAR(16)  NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING/SENT/FAILED/DEAD',
    retry_count     INT          NOT NULL DEFAULT 0 COMMENT '已发送重试次数',
    next_retry_time DATETIME     DEFAULT NULL COMMENT '下次重试时间（退避）',
    created_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    -- 扫描索引：PENDING + 到期的消息
    KEY idx_scan (status, next_retry_time, created_at),
    -- T+1 对账索引：按创建日期扫描
    KEY idx_created (created_at),
    -- 业务幂等：同 biz_type + biz_id + topic 不重复落消息
    KEY idx_biz (biz_type, biz_id, topic)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='本地消息表（Transactional Outbox）';
