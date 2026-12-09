package com.pengcheng.sdk.examples;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 订单场景演示应用入口。
 *
 * <p>Stage 0：仅用于验证四个 Starter 的自动配置能被加载；
 * 具体场景示例见 {@code com.pengcheng.sdk.examples.order} 下的 TODO 骨架。</p>
 */
@SpringBootApplication
public class ExamplesApplication {

    public static void main(String[] args) {
        SpringApplication.run(ExamplesApplication.class, args);
    }
}
