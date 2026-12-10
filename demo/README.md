# sdk-demo · SDK 可视化控制台后端

把四个 SDK 的能力包装成 REST 接口，供 `my_java_sdk_frontend`（React + Ant Design）真实 HTTP 调用，
用于演示"前后端调通 + 效果可视化"。

## 技术约定

- Spring Boot 4.1.1 / Java 21，端口 `8088`
- 默认 **内存状态引擎**：不需要 Kafka / Redis / ES / MySQL 即可完整演示四个 SDK 的状态流转
- SQL → ES DSL 转换复用**真实 SDK 代码** `RestrictedSqlDialect`（`sdk-order-search` 模块）
- 统一响应体 `ApiResponse<T>` = `{code, message, data, timestamp}`，`code=0` 为成功
- CORS 显式放行 Vite 开发端口 `5173/5174`
- SSE 事件流：`GET /api/events/stream`

## 启动

```bash
# 从仓库根目录
mvn -o -q -pl demo -am -DskipTests compile
mvn -o -q -pl demo spring-boot:run
# 或打包后运行
mvn -o -q -pl demo -am -DskipTests package && java -jar demo/target/sdk-demo-1.0.0-SNAPSHOT.jar
```

## 接口清单

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/health` | 健康检查 |
| GET | `/api/overview` | 仪表盘总览 |
| GET | `/api/events` | 最近事件（最多 50 条） |
| GET | `/api/events/stream` | SSE 实时事件流 |
| GET | `/api/offset/snapshot` | SDK1 位点快照（safe / watermark / 各组游标） |
| POST | `/api/offset/consume` | 推进消费 `{"count":3}` |
| POST | `/api/offset/reset-cursor` | 重置游标补单回放 `{"group":"...","offset":0}` |
| POST | `/api/offset/reset` | 重置整个位点引擎 |
| GET | `/api/search/orders` | 订单宽表样本数据 |
| POST | `/api/search/query` | 检索 `{"sql":"...","pageSize":5,"nextToken":null,"forceFallback":false}` |
| POST | `/api/search/explain` | SQL → ES DSL 解释 `{"sql":"..."}` |
| POST | `/api/search/health` | 模拟 ES 抖动 / 恢复 `{"healthy":false}` |
| GET | `/api/cache/get?key=` | 两级缓存读取（L1/L2/DB 回源） |
| POST | `/api/cache/invalidate` | binlog 事件失效 `{"table":"shipping","pk":"1001","pos":1,"source":"canal"}` |
| GET | `/api/cache/stats` | 命中率 / 失效次数统计 |
| GET | `/api/cache/entries` | 当前 L1/L2 缓存条目 |
| GET | `/api/cache/events` | binlog 失效事件流 |
| POST | `/api/cache/reset` | 重置缓存引擎 |
| GET | `/api/message/list` | 本地消息表记录 |
| POST | `/api/message/send` | 事务落消息 `{"bizType":"...","bizId":"...","topic":"...","payload":"{}","forceFail":false}` |
| POST | `/api/message/scan` | 扫描发送 / 重试 / 死信 |
| POST | `/api/message/consume` | 消费端两阶段幂等 `{"messageId":"1001","duplicate":false}` |
| GET | `/api/message/stats` | 消息状态统计 |
| GET | `/api/message/reconcile` | T+1 对账 |
| GET | `/api/message/logs` | 消息流转日志 |

## 与真实 SDK 的关系

演示引擎保留了 SDK 的核心语义与术语（pull/done/safe/watermark/checkpoint、SQL 白名单与 search_after、
L1/L2 + binlog 失效位点幂等、本地消息表 + 退避重试 + PROCESSING/DONE 两阶段幂等），
前端页面与字段命名均对齐 SDK 文档。若要切换到真实基础设施，只需把各 Engine 的 Bean 替换为调用
真实 SDK 门面（`OffsetManager` / `OrderSearchClient` / `PublicDataCache` / `LocalMessageTemplate`）的实现，
Controller 与前端无需改动。
