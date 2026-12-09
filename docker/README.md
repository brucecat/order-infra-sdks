# Docker 部署说明

## 1. 现状与缺口

`111.228.10.93` 上已有（经 docker ps 截图确认）：

| 服务 | 版本 | 端口 | SDK 1 是否用到 |
|---|---|---|---|
| Kafka + ZK | wurstmeister/kafka 2.13-2.8.1 | 9092 / 2181 | ✅ 已实测通过 |
| Redis | redis 7-alpine | 6379 | ✅ 已实测通过 |
| MySQL | mysql 8.4 | **宿主 3307** | ⏳ SDK 4 用 |
| Elasticsearch | 8.15.2 | 9200 / 9300 | ⏳ SDK 2 用 |
| Flink | 1.14.5-scala_2.11 | 8081 | ⏳ SDK 2 作业用 |

**SDK 1 已用现有 Kafka + Redis 完整实测通过**（生产 30 条 → 三组消费 → safe 追平 watermark → checkpoint），无需新增任何容器。

**真正缺失、需要部署的只有两个：**

| 缺失服务 | 用途 | 对应 SDK |
|---|---|---|
| Canal Server 1.1.8 | binlog → Kafka | SDK 2 / SDK 3 |
| XxlJob Admin 3.5.0 | 定时扫描 + T+1 对账 | SDK 4 |

可选排查工具（3 个）：Kafka UI、Kibana、RedisInsight。

---

## 2. 部署前置条件（在 MySQL 上执行）

### 2.1 开启 binlog（Canal 硬依赖）

确认 `log_bin=ON` 且 `binlog_format=ROW`：

```bash
docker exec -it <mysql容器名> mysql -uroot -p \
  -e "SHOW VARIABLES LIKE 'log_bin'; SHOW VARIABLES LIKE 'binlog_format';"
# 提示输入密码后粘贴你的 MySQL root 密码（不要写进命令历史）
```

若为 OFF，需在 my.cnf 增加并重启 MySQL：

```ini
[mysqld]
log-bin=mysql-bin
binlog-format=ROW
server-id=1
```

### 2.2 创建 Canal 复制账号

```sql
CREATE USER 'canal'@'%' IDENTIFIED BY 'canal';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'canal'@'%';
FLUSH PRIVILEGES;
```

### 2.3 创建 XxlJob 调度库

```bash
docker exec -i <mysql容器名> mysql -uroot -p < xxl_job.sql
```

`xxl_job.sql` 从官方仓库获取（与 3.5.0 对应）：
`https://raw.githubusercontent.com/xuxueli/xxl-job/3.5.0/doc/db/tables_xxl_job.sql`

---

## 3. 启动

```bash
cd docker

# 只启动缺失的两个服务
docker compose up -d

# 或连同排查工具一起启动
docker compose --profile tools up -d

# 查看状态
docker compose ps
```

访问地址：
- Canal metrics: `http://111.228.10.93:11111`
- XxlJob Admin: `http://111.228.10.93:8080`（默认账号 admin/123456）
- Kafka UI（可选）: `http://111.228.10.93:8085`
- Kibana（可选）: `http://111.228.10.93:5601`

---

## 4. Canal 实例调整

`canal/conf/example/instance.properties` 挂载到了 `orderMain` 和 `publicData` 两个实例，部署后需分别修改：

| 实例 | `canal.mq.topic` 改为 | `filter.regex` 改为 |
|---|---|---|
| orderMain | `canal.order.main` | `order_db\\.t_order,order_db\\.t_order_item` |
| publicData | `canal.public.data` | `order_db\\.t_shipping_template,order_db\\.t_coupon_rule,order_db\\.t_region` |

> 当前用同一份文件挂载是两个实例的**占位写法**，正式部署建议拆成两份 instance.properties。

---

## 5. 版本对齐提醒（重要）

父 POM 当前版本与新环境不一致，进入对应 SDK 编码前需调整：

| 依赖 | 当前方案值 | 你的环境 | 处理 |
|---|---|---|---|
| `elasticsearch-java` | 9.6.0 | ES 8.15.2 | 客户端降到 **8.15.x** |
| `flink-core` | 2.3.1 | Flink 1.14.5 | Demo 作业按 **1.14.5** 写 |
| Kafka | 未锁版本 | 2.8.1 (ZK) | kafka-clients 4.2.1 已实测兼容 |

MySQL 连接串一律用 **3307** 端口。
