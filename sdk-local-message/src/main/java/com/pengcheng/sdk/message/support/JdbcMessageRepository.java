package com.pengcheng.sdk.message.support;

import com.pengcheng.sdk.message.autoconfigure.LocalMessageProperties;
import com.pengcheng.sdk.message.model.MessageRecord;
import com.pengcheng.sdk.message.spi.MessageRepository;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;

/**
 * JDBC 消息表仓储：直接操作本地消息表，与业务表同库同事务。
 *
 * <p>表名可由配置覆盖（默认 t_local_message），SQL 中表名来自配置而非拼接用户输入，
 * 且启动时已校验非空，避免注入风险。</p>
 */
public class JdbcMessageRepository implements MessageRepository {

    private final JdbcTemplate jdbc;
    private final String table;

    public JdbcMessageRepository(JdbcTemplate jdbc, LocalMessageProperties properties) {
        this.jdbc = jdbc;
        this.table = properties.getTable();
    }

    private static final RowMapper<MessageRecord> ROW_MAPPER = (rs, n) -> new MessageRecord(
            rs.getLong("id"),
            rs.getString("biz_type"),
            rs.getString("biz_id"),
            rs.getString("topic"),
            rs.getString("payload"),
            rs.getString("status"),
            rs.getInt("retry_count"),
            toLocalDateTime(rs.getTimestamp("next_retry_time")),
            toLocalDateTime(rs.getTimestamp("created_at")),
            toLocalDateTime(rs.getTimestamp("updated_at"))
    );

    private static LocalDateTime toLocalDateTime(Timestamp ts) {
        return ts == null ? null : ts.toLocalDateTime();
    }

    @Override
    public void insert(MessageRecord record) {
        String sql = "INSERT INTO " + table +
                " (biz_type, biz_id, topic, payload, status, retry_count, next_retry_time, created_at, updated_at)" +
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";
        LocalDateTime now = record.createdAt() == null ? LocalDateTime.now() : record.createdAt();
        jdbc.update(sql,
                record.bizType(), record.bizId(), record.topic(), record.payload(),
                record.status(), record.retryCount(),
                record.nextRetryTime() == null ? null : Timestamp.valueOf(record.nextRetryTime()),
                Timestamp.valueOf(now), Timestamp.valueOf(now));
    }

    @Override
    public List<MessageRecord> scanPending(LocalDateTime now, int limit) {
        String sql = "SELECT * FROM " + table +
                " WHERE status = 'PENDING' AND (next_retry_time IS NULL OR next_retry_time <= ?)" +
                " ORDER BY created_at ASC LIMIT ?";
        return jdbc.query(sql, ROW_MAPPER, Timestamp.valueOf(now), limit);
    }

    @Override
    public boolean claimProcessing(Long messageId, String expectedStatus) {
        String sql = "UPDATE " + table + " SET status = 'PROCESSING', updated_at = ?" +
                " WHERE id = ? AND status = ?";
        return jdbc.update(sql, Timestamp.valueOf(LocalDateTime.now()), messageId, expectedStatus) == 1;
    }

    @Override
    public void updateStatus(Long messageId, String status, int retryCount, LocalDateTime nextRetryTime) {
        String sql = "UPDATE " + table +
                " SET status = ?, retry_count = ?, next_retry_time = ?, updated_at = ? WHERE id = ?";
        jdbc.update(sql, status, retryCount,
                nextRetryTime == null ? null : Timestamp.valueOf(nextRetryTime),
                Timestamp.valueOf(LocalDateTime.now()), messageId);
    }

    @Override
    public List<MessageRecord> scanByDate(LocalDate date) {
        String sql = "SELECT * FROM " + table +
                " WHERE created_at >= ? AND created_at < ? ORDER BY created_at ASC";
        return jdbc.query(sql, ROW_MAPPER,
                Timestamp.valueOf(date.atStartOfDay()),
                Timestamp.valueOf(date.plusDays(1).atStartOfDay()));
    }

    /** 回收超时卡住的 PROCESSING 消息（防实例宕机永久卡住）。 */
    public int recycleStuckProcessing(int timeoutMin, LocalDateTime now) {
        String sql = "UPDATE " + table +
                " SET status = 'PENDING', next_retry_time = ?, updated_at = ?" +
                " WHERE status = 'PROCESSING' AND updated_at < ?";
        return jdbc.update(sql, Timestamp.valueOf(now), Timestamp.valueOf(now),
                Timestamp.valueOf(now.minusMinutes(timeoutMin)));
    }
}
