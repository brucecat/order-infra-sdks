package com.pengcheng.sdk.demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * SDK 可视化控制台的后端演示服务。
 *
 * <p>把四个 SDK 的能力包装为 REST 接口，供 React 前端真实 HTTP 调用。
 * 默认使用内存状态引擎，无需 Kafka/Redis/ES/MySQL 即可完整演示 SDK 的
 * 状态流转（位点推进、缓存失效、消息重试、幂等消费）。</p>
 */
@SpringBootApplication
public class DemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(DemoApplication.class, args);
    }
}
