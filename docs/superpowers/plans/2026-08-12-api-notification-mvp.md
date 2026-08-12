# API Notification MVP Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 构建一个以 Go 和 SQLite 持久化、具备至少一次异步 HTTP 通知投递和失败重试能力的 MVP。

**Architecture:** HTTP API 仅负责校验并在 SQLite 事务中保存通知任务。Repository 负责任务状态和租约的原子转换；Dispatcher 从 Repository 认领到期任务并以标准 HTTP 客户端投递。`cmd/notifier` 组装依赖并同时运行 API 和 Dispatcher。

**Tech Stack:** Go 1.22+、`net/http`、`database/sql`、`modernc.org/sqlite`、标准库 `testing` 与 `httptest`。

---

## 文件结构

| 文件 | 责任 |
| --- | --- |
| `go.mod` | Go 模块及纯 Go SQLite 驱动依赖 |
| `cmd/notifier/main.go` | 读取启动参数、打开数据库、迁移并启动 HTTP 服务与 Worker |
| `internal/notification/model.go` | 任务状态、创建请求和通知实体 |
| `internal/notification/store.go` | SQLite schema、创建、查询、认领、成功和失败状态转换 |
| `internal/notification/store_test.go` | Repository 的真实 SQLite 行为测试 |
| `internal/notification/dispatcher.go` | HTTP 投递、退避计算和单轮任务处理 |
| `internal/notification/dispatcher_test.go` | 基于 `httptest.Server` 的投递与重试测试 |
| `internal/httpapi/handler.go` | `POST /v1/notifications` 与查询接口 |
| `internal/httpapi/handler_test.go` | HTTP 合约和幂等提交测试 |
| `internal/app/app.go` | 组装 Store、HTTP Handler 和可停止的 Worker 循环 |
| `tests/e2e_test.go` | API、Worker 和模拟供应商的端到端测试 |
| `README.md` | 运行说明、边界说明、AI 使用说明 |

### Task 1: 初始化模块、领域模型与 SQLite Repository

**Files:**
- Create: `go.mod`
- Create: `internal/notification/model.go`
- Create: `internal/notification/store.go`
- Create: `internal/notification/store_test.go`

- [ ] **Step 1: 写入任务创建与幂等的失败测试**

```go
func TestStoreCreateReturnsExistingNotificationForSameIdempotencyKey(t *testing.T) {
    store := newTestStore(t)
    request := notification.CreateRequest{
        TargetURL:     "https://vendor.example/hook",
        Method:        http.MethodPost,
        Headers:       map[string]string{"Content-Type": "application/json"},
        Body:          `{"order_id":"o-1"}`,
        IdempotencyKey: "order-paid-o-1",
    }

    first, created, err := store.Create(context.Background(), request, time.Now().UTC())
    if err != nil || !created {
        t.Fatalf("first Create() = (%v, %t, %v), want created notification", first, created, err)
    }
    second, created, err := store.Create(context.Background(), request, time.Now().UTC())
    if err != nil || created || second.ID != first.ID {
        t.Fatalf("second Create() = (%v, %t, %v), want existing %q", second, created, err, first.ID)
    }
}
```

- [ ] **Step 2: 运行测试并确认因包和 API 尚不存在而失败**

Run: `go test ./internal/notification -run TestStoreCreateReturnsExistingNotificationForSameIdempotencyKey -v`

Expected: FAIL，提示 `internal/notification` 包或 `newTestStore`、`CreateRequest`、`Store.Create` 未定义。

- [ ] **Step 3: 创建模块和领域类型**

```go
module github.com/suye-17/rc_xunanye

go 1.22

require modernc.org/sqlite v1.30.1
```

```go
package notification

type Status string

const (
    StatusPending    Status = "pending"
    StatusProcessing Status = "processing"
    StatusRetrying   Status = "retrying"
    StatusDelivered  Status = "delivered"
    StatusDeadLetter Status = "dead_letter"
)

type CreateRequest struct {
    TargetURL      string
    Method         string
    Headers        map[string]string
    Body           string
    IdempotencyKey string
}
```

- [ ] **Step 4: 实现最小 schema 和 `Create`**

```go
func (s *Store) Create(ctx context.Context, request CreateRequest, now time.Time) (Notification, bool, error) {
    tx, err := s.db.BeginTx(ctx, nil)
    if err != nil {
        return Notification{}, false, err
    }
    defer tx.Rollback()

    if request.IdempotencyKey != "" {
        existing, err := getByIdempotencyKey(ctx, tx, request.IdempotencyKey)
        if err == nil {
            return existing, false, tx.Commit()
        }
        if !errors.Is(err, sql.ErrNoRows) {
            return Notification{}, false, err
        }
    }

    item := Notification{
        ID: newID(), TargetURL: request.TargetURL, Method: request.Method,
        Headers: request.Headers, Body: request.Body, IdempotencyKey: request.IdempotencyKey,
        Status: StatusPending, NextAttemptAt: now, CreatedAt: now, UpdatedAt: now,
    }
    if err := insert(ctx, tx, item); err != nil {
        return Notification{}, false, err
    }
    return item, true, tx.Commit()
}
```

`store.go` 中实现 `Open(path string) (*Store, error)`、`Migrate(ctx)`、`Get(ctx, id)`、`insert`、`getByIdempotencyKey` 和 JSON Header 序列化；schema 对 `idempotency_key` 建立部分唯一索引，并在 `(status, next_attempt_at)` 建索引。

- [ ] **Step 5: 运行测试并确认通过**

Run: `go test ./internal/notification -run TestStoreCreateReturnsExistingNotificationForSameIdempotencyKey -v`

Expected: PASS。

- [ ] **Step 6: 写入到期认领和租约恢复的失败测试**

```go
func TestStoreClaimDueReclaimsExpiredLease(t *testing.T) {
    store := newTestStore(t)
    now := time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC)
    item, _, err := store.Create(context.Background(), validRequest(), now)
    if err != nil {
        t.Fatal(err)
    }
    first, err := store.ClaimDue(context.Background(), now, time.Minute)
    if err != nil || first.ID != item.ID || first.Status != notification.StatusProcessing {
        t.Fatalf("first claim = (%v, %v)", first, err)
    }
    second, err := store.ClaimDue(context.Background(), now.Add(2*time.Minute), time.Minute)
    if err != nil || second.ID != item.ID || second.AttemptCount != 2 {
        t.Fatalf("expired claim = (%v, %v), want second claim", second, err)
    }
}
```

- [ ] **Step 7: 运行测试并确认因 `ClaimDue` 不存在而失败**

Run: `go test ./internal/notification -run TestStoreClaimDueReclaimsExpiredLease -v`

Expected: FAIL，提示 `Store.ClaimDue` 未定义。

- [ ] **Step 8: 实现任务认领、成功与失败状态转换**

```go
func (s *Store) ClaimDue(ctx context.Context, now time.Time, lease time.Duration) (Notification, error) {
    tx, err := s.db.BeginTx(ctx, nil)
    if err != nil {
        return Notification{}, err
    }
    defer tx.Rollback()

    item, err := selectClaimable(ctx, tx, now)
    if err != nil {
        return Notification{}, err
    }
    item.Status = StatusProcessing
    item.AttemptCount++
    item.LeaseUntil = now.Add(lease)
    item.UpdatedAt = now
    if err := updateClaim(ctx, tx, item); err != nil {
        return Notification{}, err
    }
    return item, tx.Commit()
}

func (s *Store) MarkDelivered(ctx context.Context, id string, now time.Time) error
func (s *Store) MarkFailed(ctx context.Context, id string, now time.Time, next time.Time, message string, statusCode int, deadLetter bool) error
```

`selectClaimable` 必须在同一事务中选择 `pending` 或 `retrying` 且 `next_attempt_at <= now` 的任务，或 `processing` 且 `lease_until <= now` 的任务。`MarkFailed` 在 `deadLetter` 为真时写入 `dead_letter`，否则写入 `retrying` 和 `next_attempt_at`。

- [ ] **Step 9: 运行 Repository 全量测试**

Run: `go test ./internal/notification -run TestStore -v`

Expected: PASS。

- [ ] **Step 10: 提交 Repository**

```bash
git add go.mod go.sum internal/notification/model.go internal/notification/store.go internal/notification/store_test.go
git commit -m "feat: add sqlite notification store"
```

### Task 2: 实现 HTTP Dispatcher、退避和死信

**Files:**
- Create: `internal/notification/dispatcher.go`
- Create: `internal/notification/dispatcher_test.go`
- Modify: `internal/notification/store.go`

- [ ] **Step 1: 写入成功投递的失败测试**

```go
func TestDispatcherRunOnceMarksTwoXXResponseDelivered(t *testing.T) {
    received := make(chan *http.Request, 1)
    vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        received <- r
        w.WriteHeader(http.StatusNoContent)
    }))
    defer vendor.Close()

    store := newTestStore(t)
    item, _, err := store.Create(context.Background(), requestFor(vendor.URL), time.Now().UTC())
    if err != nil {
        t.Fatal(err)
    }
    dispatcher := notification.NewDispatcher(store, vendor.Client(), notification.DispatcherConfig{
        RequestTimeout: time.Second, LeaseDuration: time.Minute, MaxAttempts: 8,
    })

    if err := dispatcher.RunOnce(context.Background(), time.Now().UTC()); err != nil {
        t.Fatal(err)
    }
    got, err := store.Get(context.Background(), item.ID)
    if err != nil || got.Status != notification.StatusDelivered {
        t.Fatalf("Get() = (%v, %v), want delivered", got, err)
    }
    if gotRequest := <-received; gotRequest.Header.Get("Idempotency-Key") == "" {
        t.Fatal("vendor request has no Idempotency-Key")
    }
}
```

- [ ] **Step 2: 运行测试并确认因 Dispatcher 不存在而失败**

Run: `go test ./internal/notification -run TestDispatcherRunOnceMarksTwoXXResponseDelivered -v`

Expected: FAIL，提示 `NewDispatcher`、`DispatcherConfig` 或 `RunOnce` 未定义。

- [ ] **Step 3: 实现最小 Dispatcher**

```go
type DispatcherConfig struct {
    RequestTimeout time.Duration
    LeaseDuration  time.Duration
    MaxAttempts    int
}

func (d *Dispatcher) RunOnce(ctx context.Context, now time.Time) error {
    item, err := d.store.ClaimDue(ctx, now, d.config.LeaseDuration)
    if errors.Is(err, sql.ErrNoRows) {
        return nil
    }
    if err != nil {
        return err
    }
    requestCtx, cancel := context.WithTimeout(ctx, d.config.RequestTimeout)
    defer cancel()
    request, err := http.NewRequestWithContext(requestCtx, item.Method, item.TargetURL, strings.NewReader(item.Body))
    if err == nil {
        for key, value := range item.Headers {
            request.Header.Set(key, value)
        }
        request.Header.Set("Idempotency-Key", item.IdempotencyKey)
        response, requestErr := d.client.Do(request)
        if requestErr == nil && response.StatusCode >= 200 && response.StatusCode < 300 {
            response.Body.Close()
            return d.store.MarkDelivered(ctx, item.ID, now)
        }
        err = requestErr
        if response != nil {
            response.Body.Close()
        }
    }
    return d.recordFailure(ctx, item, now, err)
}
```

实现 `recordFailure`，当 `AttemptCount >= MaxAttempts` 时写入死信；否则用 `nextAttemptAt(now, item.AttemptCount)` 计算重试时间。`nextAttemptAt` 使用指数退避上限一小时，并在可注入的随机函数上加零到 250 毫秒抖动，以保持单测确定性。

- [ ] **Step 4: 运行成功投递测试并确认通过**

Run: `go test ./internal/notification -run TestDispatcherRunOnceMarksTwoXXResponseDelivered -v`

Expected: PASS。

- [ ] **Step 5: 写入失败重试和死信的失败测试**

```go
func TestDispatcherRunOnceMovesEighthFailureToDeadLetter(t *testing.T) {
    vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        w.WriteHeader(http.StatusServiceUnavailable)
    }))
    defer vendor.Close()
    store := newTestStore(t)
    item, _, err := store.Create(context.Background(), requestFor(vendor.URL), time.Now().UTC())
    if err != nil {
        t.Fatal(err)
    }
    dispatcher := newTestDispatcher(store, vendor.Client())
    now := time.Now().UTC()
    for attempt := 1; attempt <= 8; attempt++ {
        if err := dispatcher.RunOnce(context.Background(), now); err != nil {
            t.Fatal(err)
        }
        current, err := store.Get(context.Background(), item.ID)
        if err != nil {
            t.Fatal(err)
        }
        if attempt < 8 {
            if current.Status != notification.StatusRetrying {
                t.Fatalf("attempt %d status = %s, want retrying", attempt, current.Status)
            }
            now = current.NextAttemptAt
        } else if current.Status != notification.StatusDeadLetter {
            t.Fatalf("attempt %d status = %s, want dead_letter", attempt, current.Status)
        }
    }
}
```

- [ ] **Step 6: 运行测试并确认第八次失败尚未进入死信**

Run: `go test ./internal/notification -run TestDispatcherRunOnceMovesEighthFailureToDeadLetter -v`

Expected: FAIL，最后断言显示状态仍是 `retrying`。

- [ ] **Step 7: 完成 `recordFailure` 的最大尝试次数分支**

```go
func (d *Dispatcher) recordFailure(ctx context.Context, item Notification, now time.Time, cause error) error {
    message := "delivery failed"
    if cause != nil {
        message = cause.Error()
    }
    deadLetter := item.AttemptCount >= d.config.MaxAttempts
    next := now
    if !deadLetter {
        next = d.nextAttemptAt(now, item.AttemptCount)
    }
    return d.store.MarkFailed(ctx, item.ID, now, next, message, 0, deadLetter)
}
```

保留非 2xx 的 HTTP 状态码和摘要到 `MarkFailed` 参数，避免把响应正文持久化。

- [ ] **Step 8: 运行 Dispatcher 全量测试**

Run: `go test ./internal/notification -run TestDispatcher -v`

Expected: PASS。

- [ ] **Step 9: 提交 Dispatcher**

```bash
git add internal/notification/dispatcher.go internal/notification/dispatcher_test.go internal/notification/store.go
git commit -m "feat: dispatch notifications with retry"
```

### Task 3: 实现 HTTP API 和输入校验

**Files:**
- Create: `internal/httpapi/handler.go`
- Create: `internal/httpapi/handler_test.go`

- [ ] **Step 1: 写入有效创建请求的失败测试**

```go
func TestHandlerCreateNotificationReturnsAccepted(t *testing.T) {
    store := newTestStore(t)
    server := httptest.NewServer(httpapi.NewHandler(store))
    defer server.Close()

    response, err := http.Post(server.URL+"/v1/notifications", "application/json",
        strings.NewReader(`{"target_url":"https://vendor.example/hook","method":"POST","body":"{}"}`))
    if err != nil {
        t.Fatal(err)
    }
    defer response.Body.Close()
    if response.StatusCode != http.StatusAccepted {
        t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusAccepted)
    }
}
```

- [ ] **Step 2: 运行测试并确认因 Handler 不存在而失败**

Run: `go test ./internal/httpapi -run TestHandlerCreateNotificationReturnsAccepted -v`

Expected: FAIL，提示 `internal/httpapi` 或 `NewHandler` 不存在。

- [ ] **Step 3: 实现路由和创建请求校验**

```go
func NewHandler(store *notification.Store) http.Handler {
    mux := http.NewServeMux()
    handler := &handler{store: store, now: func() time.Time { return time.Now().UTC() }}
    mux.HandleFunc("POST /v1/notifications", handler.create)
    mux.HandleFunc("GET /v1/notifications/{id}", handler.get)
    return mux
}

func (h *handler) create(w http.ResponseWriter, r *http.Request) {
    var input createNotificationInput
    if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&input); err != nil {
        writeError(w, http.StatusBadRequest, "invalid JSON body")
        return
    }
    request, err := input.toCreateRequest()
    if err != nil {
        writeError(w, http.StatusBadRequest, err.Error())
        return
    }
    item, created, err := h.store.Create(r.Context(), request, h.now())
    if err != nil {
        writeError(w, http.StatusInternalServerError, "could not persist notification")
        return
    }
    status := http.StatusAccepted
    if !created {
        status = http.StatusOK
    }
    writeJSON(w, status, responseFrom(item))
}
```

`toCreateRequest` 必须验证 URL scheme 为 `http` 或 `https`、方法只在 `POST`/`PUT`/`PATCH` 中、Header 的 key/value 都非空，并限制 `target_url`、`idempotency_key` 和 Body 长度。

- [ ] **Step 4: 运行创建接口测试并确认通过**

Run: `go test ./internal/httpapi -run TestHandlerCreateNotificationReturnsAccepted -v`

Expected: PASS。

- [ ] **Step 5: 写入无效 URL、重复幂等键和查询接口的失败测试**

```go
func TestHandlerRejectsNonHTTPURL(t *testing.T) {
    response := postJSON(t, newHandler(t),
        `{"target_url":"file:///tmp/payload","method":"POST","body":"{}"}`)
    if response.Code != http.StatusBadRequest {
        t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
    }
}

func TestHandlerGetReturnsStoredStatus(t *testing.T) {
    store := newTestStore(t)
    item, _, err := store.Create(context.Background(), validRequest(), time.Now().UTC())
    if err != nil {
        t.Fatal(err)
    }
    response := httptest.NewRecorder()
    httpapi.NewHandler(store).ServeHTTP(response,
        httptest.NewRequest(http.MethodGet, "/v1/notifications/"+item.ID, nil))
    if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"status":"pending"`) {
        t.Fatalf("response = %d %s", response.Code, response.Body.String())
    }
}
```

- [ ] **Step 6: 运行测试并确认 URL 校验或查询路由缺失**

Run: `go test ./internal/httpapi -run 'TestHandlerRejectsNonHTTPURL|TestHandlerGetReturnsStoredStatus' -v`

Expected: FAIL，至少一个断言失败。

- [ ] **Step 7: 完成校验、查询和 JSON 错误响应**

```go
func (h *handler) get(w http.ResponseWriter, r *http.Request) {
    item, err := h.store.Get(r.Context(), r.PathValue("id"))
    if errors.Is(err, sql.ErrNoRows) {
        writeError(w, http.StatusNotFound, "notification not found")
        return
    }
    if err != nil {
        writeError(w, http.StatusInternalServerError, "could not load notification")
        return
    }
    writeJSON(w, http.StatusOK, responseFrom(item))
}
```

- [ ] **Step 8: 运行 HTTP API 全量测试**

Run: `go test ./internal/httpapi -v`

Expected: PASS。

- [ ] **Step 9: 提交 HTTP API**

```bash
git add internal/httpapi/handler.go internal/httpapi/handler_test.go
git commit -m "feat: expose notification http api"
```

### Task 4: 组装可运行服务、端到端测试和提交文档

**Files:**
- Create: `cmd/notifier/main.go`
- Create: `internal/app/app.go`
- Create: `tests/e2e_test.go`
- Modify: `README.md`

- [ ] **Step 1: 写入端到端成功投递的失败测试**

```go
func TestEndToEndNotificationIsDelivered(t *testing.T) {
    delivered := make(chan struct{}, 1)
    vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        delivered <- struct{}{}
        w.WriteHeader(http.StatusOK)
    }))
    defer vendor.Close()

    app := startTestApplication(t, notification.DispatcherConfig{
        RequestTimeout: time.Second, LeaseDuration: time.Second, MaxAttempts: 8,
    })
    response := postNotification(t, app.URL, vendor.URL)
    if response.StatusCode != http.StatusAccepted {
        t.Fatalf("create status = %d", response.StatusCode)
    }
    waitFor(t, time.Second, func() bool {
        return getStatus(t, app.URL, notificationID(response)) == "delivered"
    })
    select {
    case <-delivered:
    default:
        t.Fatal("vendor was not called")
    }
}
```

- [ ] **Step 2: 运行端到端测试并确认应用组装函数不存在**

Run: `go test ./tests -run TestEndToEndNotificationIsDelivered -v`

Expected: FAIL，提示 `startTestApplication` 或应用启动入口不存在。

- [ ] **Step 3: 实现应用组装和 Worker 循环**

```go
type Config struct {
    PollInterval time.Duration
    Dispatcher   notification.DispatcherConfig
}

func Start(ctx context.Context, store *notification.Store, client *http.Client, config Config) (http.Handler, func()) {
    dispatcher := notification.NewDispatcher(store, client, config.Dispatcher)
    workerCtx, cancel := context.WithCancel(ctx)
    go runWorker(workerCtx, dispatcher, config.PollInterval)
    return httpapi.NewHandler(store), cancel
}

func runWorker(ctx context.Context, dispatcher *notification.Dispatcher, interval time.Duration) {
    ticker := time.NewTicker(interval)
    defer ticker.Stop()
    for {
        if err := dispatcher.RunOnce(ctx, time.Now().UTC()); err != nil {
            log.Printf("notification dispatch failed: %v", err)
        }
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
        }
    }
}
```

`cmd/notifier/main.go` 仅处理 flag、打开并迁移 SQLite、调用 `app.Start`，再调用 `http.ListenAndServe`；测试通过 `app.Start` 获取 Handler，避免调用 `main`。

- [ ] **Step 4: 运行端到端成功投递测试并确认通过**

Run: `go test ./tests -run TestEndToEndNotificationIsDelivered -v`

Expected: PASS。

- [ ] **Step 5: 写入持续失败进入死信的端到端失败测试**

```go
func TestEndToEndNotificationEventuallyBecomesDeadLetter(t *testing.T) {
    vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        w.WriteHeader(http.StatusServiceUnavailable)
    }))
    defer vendor.Close()
    app := startTestApplication(t, notification.DispatcherConfig{
        RequestTimeout: time.Second, LeaseDuration: time.Second, MaxAttempts: 2,
    })
    response := postNotification(t, app.URL, vendor.URL)
    waitFor(t, time.Second, func() bool {
        return getStatus(t, app.URL, notificationID(response)) == "dead_letter"
    })
}
```

- [ ] **Step 6: 运行端到端死信测试并确认其失败原因**

Run: `go test ./tests -run TestEndToEndNotificationEventuallyBecomesDeadLetter -v`

Expected: 若 Worker 未连续调度或退避不可配置则 FAIL；修正测试应用的轮询周期与可注入退避后再继续。

- [ ] **Step 7: 使 Worker 配置可测试并通过端到端死信测试**

在 `internal/app` 定义 `Config`，传入 `PollInterval` 和 `notification.DispatcherConfig`；测试使用毫秒级轮询和零抖动，而生产使用一秒轮询和默认退避。不得为测试添加仅测试可见的生产接口。

- [ ] **Step 8: 更新 README**

README 必须包含：

```markdown
## 运行

go run ./cmd/notifier -db ./notifications.db -listen :8080

## 测试

go test ./...

## AI 使用说明

AI 协助梳理至少一次投递语义、SQLite 任务状态机、重试边界和测试清单。
未采纳的建议包括首版引入 Kafka/Redis、供应商适配器、分布式锁和可视化控制台，因为它们缺少当前需求与流量证据。
人工确认的关键决策是采用 Go + SQLite、将交付语义限定为至少一次、以死信保留代替自动无限重试；这些选择以 MVP 的部署成本、可解释性和故障可控性为优先。
```

README 同时链接设计文档，说明 API 示例、投递状态及 SQLite 单机边界。

- [ ] **Step 9: 运行完整验证**

Run: `go test ./... && go vet ./... && go build ./cmd/notifier`

Expected: 三个命令均以退出码 0 结束。

- [ ] **Step 10: 提交可运行 MVP**

```bash
git add cmd/notifier/main.go internal/app tests/e2e_test.go README.md
git commit -m "feat: add runnable notification service"
```

## 计划自检

- 设计中 API 接收、SQLite 持久化、幂等键、任务查询、租约、至少一次投递、8 次重试、死信和演进边界分别由 Task 1 至 Task 4 覆盖。
- 计划未使用占位实现；所有测试步骤包含目标命令和预期结果。
- 类型和方法命名统一使用 `Notification`、`CreateRequest`、`Store`、`Dispatcher`、`ClaimDue`、`MarkDelivered` 和 `MarkFailed`。
