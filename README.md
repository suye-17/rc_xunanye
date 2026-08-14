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
