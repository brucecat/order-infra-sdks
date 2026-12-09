package com.pengcheng.sdk.common.config;

/**
 * 配置校验契约。
 *
 * <p>每个 SDK 的 Properties 实现此接口，在自动配置阶段集中校验必填项；
 * 校验失败应快速失败并给出明确错误码，避免运行期才暴露配置问题。</p>
 */
public interface ConfigValidator {

    /**
     * 校验当前配置。
     *
     * @return 校验失败的错误描述；配置合法时返回 {@code null}
     */
    String validate();
}
