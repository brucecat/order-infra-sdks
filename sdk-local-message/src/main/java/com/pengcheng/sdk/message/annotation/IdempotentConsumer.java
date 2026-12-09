package com.pengcheng.sdk.message.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记消费端需要 SDK 两阶段幂等前置拦截。
 *
 * <p>配合 {@code IdempotentConsumerInterceptor} 使用：方法执行前 acquire，
 * 返回 SKIP 则跳过业务；成功后 markDone，失败则 release。
 * 业务仍应按 orderId 唯一键兜底，防极端竞态。</p>
 */
@Target({ElementType.METHOD, ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
public @interface IdempotentConsumer {

    /** Topic 名，与幂等 key 的一部分。 */
    String topic();

    /** messageId 在参数中的 SpEL 表达式，默认取名为 messageId 的参数。 */
    String messageId() default "#messageId";
}
