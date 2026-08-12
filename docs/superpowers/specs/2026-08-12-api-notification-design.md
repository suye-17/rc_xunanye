# API 通知系统 MVP 设计

## 1. 问题理解

业务系统在发生注册、支付、库存变更等事件后，需要把指定的 HTTP(S) 请求可靠地发送给外部供应商。业务方不等待供应商响应，也不关心响应内容；本服务的职责是先可靠接收请求，再异步完成投递与失败处理。

本设计实现一个单机 MVP：接收任意供应商所需的 URL、方法、Header 和 Body，以 SQLite 持久化通知任务，由后台 Worker 投递。

## 2. 方案选择

评估了三种方案：

1. Go + SQLite 持久化队列：无需外部基础设施，能通过事务、重试和任务状态提供可靠投递，适合第一版。
2. Go + Redis Stream：吞吐和并发能力更强，但需要 Redis 的持久化、监控和运维，超出 MVP 的复杂度预算。
3. Go + Kafka 或 RabbitMQ：适合高吞吐、多消费者的平台，但集群、积压治理、死信队列和权限体系的成本明显更高。

选择方案 1。SQLite 是通知任务的唯一持久化来源；不使用消息队列时的替代方案就是数据库任务表。SQLite 无法满足容量或高可用要求时，再演进到 PostgreSQL 或消息队列。

## 3. 架构和数据流

```text
业务系统
  |
  | POST /v1/notifications
  v
HTTP API --> SQLite notifications 表 --> 后台 Worker --> 外部供应商 HTTP(S) API
                   ^                         |
                   |                         v
              GET /v1/notifications/{id}  更新状态/重试时间
```

1. API 校验请求，在一个 SQLite 事务中插入任务后返回 `202 Accepted`。
2. Worker 周期性原子认领到期的待投递任务，并设置短期租约。
3. Worker 使用 Go 标准库 `net/http` 调用供应商 API，单次请求超时 10 秒。
4. 供应商返回 2xx 时，任务进入 `delivered`。
5. 其他状态码、网络错误和超时均进入重试或死信流程。

## 4. API 契约

### 创建通知

`POST /v1/notifications`

```json
{
  "target_url": "https://vendor.example.com/hooks/order",
  "method": "POST",
  "headers": {
    "Content-Type": "application/json"
  },
  "body": "{\"order_id\":\"o-123\"}",
  "idempotency_key": "order-paid-o-123"
}
```

字段规则：

- `target_url` 必须是 HTTP 或 HTTPS URL。
- `method` 仅支持 `POST`、`PUT`、`PATCH`。
- `headers` 是字符串键值对；MVP 不解析供应商协议。
- `body` 是原样转发的 UTF-8 文本。
- `idempotency_key` 可选；给定时，同一键重复提交返回原任务，避免业务方重试创建重复任务。
- URL、Header 和 Body 均设置合理的长度上限，避免单任务无限占用数据库和内存。

成功响应为 `202 Accepted`：

```json
{
  "id": "ntf_...",
  "status": "pending"
}
```

请求参数不合法返回 `400 Bad Request`。同一幂等键的重复请求返回 `200 OK` 和已有任务。

### 查询通知

`GET /v1/notifications/{id}`

返回通知 ID、状态、尝试次数、下次尝试时间、最后失败信息和创建/更新时间。该接口服务于排障；业务系统不应轮询它来同步等待供应商结果。

## 5. 存储模型

`notifications` 表至少包含：

| 字段 | 用途 |
| --- | --- |
| `id` | 通知唯一标识 |
| `idempotency_key` | 可选的业务提交去重键，唯一约束 |
| `target_url`、`method`、`headers`、`body` | 原始投递请求 |
| `status` | `pending`、`processing`、`retrying`、`delivered`、`dead_letter` |
| `attempt_count` | 已尝试次数 |
| `next_attempt_at` | 可再次投递的最早时间 |
| `lease_until` | Worker 的任务认领租约 |
| `last_error`、`last_status_code` | 最近失败摘要 |
| `created_at`、`updated_at` | 审计和排障时间 |

在 `(status, next_attempt_at)` 上建立索引，供 Worker 找到到期任务。任务认领、状态更新和租约恢复均在 SQLite 事务中执行。

## 6. 可靠性和失败处理

投递语义为**至少一次**。

任务在 API 返回成功前已提交到 SQLite，因此进程重启不会丢失已接受的通知。Worker 在请求发出后、写入成功状态前崩溃时，系统无法判断供应商是否实际收到请求；租约到期后任务会被再次投递。这是至少一次语义的必然结果。

调用方应提供稳定的 `idempotency_key`，服务会将它转发为 `Idempotency-Key` Header；供应商或业务协议应使用该值或通知 ID 进行去重。服务不承诺端到端恰好一次，因为供应商 API 不受本服务控制。

失败策略：

- HTTP 2xx 为成功；非 2xx、DNS/连接错误和超时都视为失败。
- 最多尝试 8 次，失败后延迟 `min(2^attempt_count 秒, 1 小时)`，并加入小幅随机抖动。
- 达到上限后状态设为 `dead_letter`，保留原始任务、最后错误和状态码，供人工排障或后续补偿。
- `processing` 任务的租约过期后恢复为可认领状态，处理 Worker 崩溃。
- MVP 不删除死信数据，也不自动重放；保留记录比在缺少运维措施时自动重放更可控。

## 7. 系统边界

本系统解决：

- HTTP(S) 通知请求的可靠接收和持久化。
- 异步投递、超时、退避重试和死信保留。
- 业务方重复提交的基础去重。
- 任务状态查询和基础排障信息。

本系统明确不解决：

- 供应商侧的绝对去重和恰好一次交付：只能由供应商幂等协议共同实现。
- 动态凭据管理、密钥加密和复杂认证：需先确定企业统一密钥服务与权限模型。
- 多租户鉴权、配额、审计后台和细粒度权限：这些需要产品与组织边界，MVP 不臆造。
- 多节点高可用、跨地域容灾和高吞吐调度：SQLite 单机模型不适用于此类需求。
- 请求体模板渲染或供应商适配器：业务方直接提供目标请求，避免把供应商协议复杂度引入第一版。

## 8. 依赖与工程决策

服务使用 Go 标准库完成 HTTP Server、HTTP Client、JSON 和并发控制；SQLite 驱动选择纯 Go 的 `modernc.org/sqlite`，避免本地和 CI 环境的 CGO 依赖。

不使用调度框架：一个按短周期轮询的 Worker 已能覆盖到期任务和租约恢复，代码与故障模式更少。流量增加后可引入专用调度器或以数据库的 `SKIP LOCKED` 机制支持多 Worker。

不采用下列可能由 AI 提出的过度设计：

- 首版接入 Kafka、Redis、服务发现和分布式锁。
- 为每一家供应商预先建立适配器、规则引擎或请求模板系统。
- 引入复杂的熔断器、动态限流和可视化控制台。

这些能力在没有流量、供应商数量和运维需求证据时只会增加交付与维护风险。

## 9. 测试设计

实现遵循测试先行：

- Repository 单测：任务插入、幂等键重复、原子认领、租约过期恢复、状态流转。
- Worker 单测：使用 `httptest.Server` 验证 2xx 成功、超时/5xx 的重试排期，以及达到上限后的死信状态。
- API 单测：请求校验、`202` 响应、幂等提交和任务查询。
- 端到端测试：启动真实服务与模拟供应商，提交通知并轮询至 `delivered`；对持续失败的供应商验证最终进入 `dead_letter`。

每个新增行为均先写失败测试并观察其因功能缺失而失败，再写最小实现使其通过。

## 10. 演进路径

当流量或复杂度增长时，按问题出现的顺序演进：

1. SQLite 容量或并发不足时，迁移 PostgreSQL，并将 API 和 Worker 进程拆分。
2. 需要多实例和削峰时，引入 Kafka 或 RabbitMQ，并保留消费者幂等和死信策略。
3. 供应商数量增加时，按供应商维度增加限流、熔断、独立指标和告警。
4. 合规和安全要求增加时，接入统一认证、密钥服务、请求脱敏、审计和数据保留策略。

## 11. 验收标准

- 合法通知可返回 `202`，并在目标服务可用时进入 `delivered`。
- 任务在服务重启后仍可继续投递。
- 失败通知按退避策略重试，并在第 8 次失败后进入 `dead_letter`。
- 使用同一幂等键重复提交不会生成两条任务。
- 单元测试与端到端测试覆盖上述关键路径。
