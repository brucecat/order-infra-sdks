package com.pengcheng.sdk.message.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.common.error.SdkErrorCode;
import com.pengcheng.sdk.common.error.SdkException;
import com.pengcheng.sdk.message.model.MessageRecord;
import com.pengcheng.sdk.message.spi.MessageRepository;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * 本地消息门面默认实现：在调用方事务内插入 PENDING 消息。
 *
 * <p>必须在 {@code @Transactional} 方法内调用，才能与业务表共享事务原子性。
 * payload 用 Jackson 序列化为 JSON 字符串。</p>
 */
public class DefaultLocalMessageTemplate implements LocalMessageTemplate {

    private final MessageRepository repository;
    private final ObjectMapper mapper;

    public DefaultLocalMessageTemplate(MessageRepository repository, ObjectMapper mapper) {
        this.repository = repository;
        this.mapper = mapper;
    }

    @Override
    public void sendInTx(String bizType, String bizId, String topic, Map<String, Object> payload) {
        try {
            String json = mapper.writeValueAsString(payload);
            MessageRecord record = new MessageRecord(
                    null, bizType, bizId, topic, json, "PENDING", 0,
                    LocalDateTime.now(), LocalDateTime.now(), LocalDateTime.now());
            repository.insert(record);
        } catch (SdkException e) {
            throw e;
        } catch (Exception e) {
            throw new SdkException(SdkErrorCode.MESSAGE_STORE_FAILED, "insert local message failed", e);
        }
    }
}
