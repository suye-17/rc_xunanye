# API 通知系统 MVP

接收业务系统提交的外部 HTTP(S) 请求，持久化到 SQLite 后由后台 Worker 异步投递。

## 交付内容

- 设计说明：见 [设计文档](docs/superpowers/specs/2026-08-12-api-notification-design.md)，覆盖问题理解、系统边界、可靠性语义、失败处理、取舍和演进。
- MVP 代码：Go HTTP API、SQLite 任务表、后台 Dispatcher、重试和死信状态。
- AI 使用说明：见本文末尾。

## 语义与边界

- 投递语义为至少一次：进程在供应商已收到请求、但本地尚未更新状态时崩溃，任务会在租约过期后重投。
- 使用 `idempotency_key` 可避免本服务重复创建任务；投递时会转发为 `Idempotency-Key` Header，供应商应据此去重。
- 2xx 表示交付成功。网络错误、超时和非 2xx 将按指数退避重试，最多 8 次后成为 `dead_letter`。
- MVP 不处理供应商适配、凭据管理、多节点高可用和自动死信重放。

## 设计说明要求回答

### 系统边界

本系统选择解决：

- 接收业务系统提交的 HTTP(S) 通知请求，并在返回成功前写入 SQLite。
- 保存目标 URL、HTTP 方法、Header、Body 和幂等键，使不同供应商格式可由调用方直接表达。
- 通过后台 Worker 异步投递，处理超时、非 2xx、网络错误、重试和死信状态。
- 提供通知状态查询，便于排障和人工补偿。

本系统明确不解决：

- 供应商侧的绝对去重或恰好一次投递，因为外部系统是否幂等不受本服务控制。
- 供应商协议适配、模板渲染和动态凭据管理，因为第一版目标是可靠转发调用方给出的 HTTP 请求。
- 多租户权限、审计后台、跨节点高可用和跨地域容灾，因为这些需要更明确的组织边界、流量规模和运维投入。
- 自动死信重放，因为长期不可用的外部系统需要人工判断，盲目重放可能放大外部故障。

### 可靠性与失败处理

通知投递语义选择**至少一次**。只要 API 返回成功，任务已经持久化；如果 Worker 在调用外部 API 后、更新本地状态前崩溃，租约过期后可能再次投递。因此调用方应提供稳定的 `idempotency_key`，供应商侧也应按该键或通知 ID 做幂等处理。

外部系统短期失败时，任务会按固定指数退避重试，最多尝试 8 次。外部系统长期不可用时，任务进入 `dead_letter`，保留最后错误、HTTP 状态码和原始请求内容，供人工排查或后续补偿工具处理。

### 取舍与演进

AI 方案建议中，首版不采纳 Kafka、Redis Stream、分布式锁、供应商适配器、规则引擎、复杂熔断限流和可视化后台。这些设计适合更大规模的平台，但会显著增加 MVP 的部署、调试和运维复杂度；当前作业更看重边界清晰、可靠性语义明确和可运行实现。

如果未来流量或复杂度增长，演进顺序是：

1. SQLite 容量或并发不足时，迁移到 PostgreSQL，并拆分 API 与 Worker 进程。
2. 需要削峰、多消费者和更高吞吐时，引入 Kafka 或 RabbitMQ，并配套消费者幂等和死信队列。
3. 供应商数量增加时，增加供应商维度的限流、熔断、指标和告警。
4. 安全和合规要求提高时，接入统一认证、密钥管理、审计和数据保留策略。

### 中间件选择

本 MVP 使用 SQLite 作为持久化队列，而不是引入独立消息队列。选择 SQLite 的原因是它能用事务保证“接收成功即落盘”，部署成本低，便于在单机 MVP 中解释和验证可靠性边界。

不使用 SQLite 时的替代方案包括 PostgreSQL 任务表、Redis Stream、RabbitMQ 或 Kafka。PostgreSQL 更适合多实例和更强查询能力；Redis Stream 适合轻量队列但需要额外持久化运维；RabbitMQ/Kafka 适合高吞吐和复杂消费场景，但第一版引入会过度。

## API

```bash
curl -X POST http://localhost:8080/v1/notifications \
  -H 'Content-Type: application/json' \
  -d '{"target_url":"https://vendor.example/hook","method":"POST","headers":{"Content-Type":"application/json"},"body":"{\"order_id\":\"o-123\"}","idempotency_key":"order-paid-o-123"}'
```

成功返回 `202 Accepted` 和通知记录。查询接口为：

```bash
curl http://localhost:8080/v1/notifications/<notification-id>
```

## Docker 开发环境

当前环境通过 Ubuntu 22 Docker 容器提供 Go 1.18、GCC 和 SQLite 开发库：

```bash
docker exec rc-notifier-go bash -lc 'cd /workspace && go test ./...'
docker exec rc-notifier-go bash -lc 'cd /workspace && go run ./cmd/notifier -db ./notifications.db -listen :8080'
```

仓库已提交 `vendor/`，用于固化 `github.com/mattn/go-sqlite3` 源码，避免当前环境访问 Go 模块代理超时时无法构建。由于该驱动使用 CGO，构建环境仍需要 GCC 和 SQLite 开发库。

## 测试

运行全部测试：

```bash
docker exec rc-notifier-go bash -lc 'cd /workspace && go test ./... -v -count=1'
```

运行本地端到端投递验证：

```bash
docker exec rc-notifier-go bash -lc 'cd /workspace && go test ./tests -v -count=1'
```

运行静态检查和构建：

```bash
docker exec rc-notifier-go bash -lc 'cd /workspace && go vet ./... && go build ./cmd/notifier'
```

## 设计文档

完整设计与取舍见 [设计文档](docs/superpowers/specs/2026-08-12-api-notification-design.md)。

## AI 使用说明

AI 协助梳理至少一次投递语义、SQLite 任务状态机、重试边界、失败测试和 Docker 内验证流程。

未采纳的建议包括首版引入 Kafka/Redis、供应商适配器、分布式锁和可视化控制台，因为它们缺少当前需求与流量证据。

人工确认的关键决策是采用 Go + SQLite、将交付语义限定为至少一次、以死信保留代替自动无限重试；这些选择以 MVP 的部署成本、可解释性和故障可控性为优先。当前选择 CGO SQLite 驱动并提交 vendor，是由于容器到 Go 模块代理网络超时，优先保证此作业环境中可复现地运行和验证。
