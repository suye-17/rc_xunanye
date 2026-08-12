package notification

import "time"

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

type Notification struct {
	ID             string
	TargetURL      string
	Method         string
	Headers        map[string]string
	Body           string
	IdempotencyKey string
	Status         Status
	AttemptCount   int
	NextAttemptAt  time.Time
	LeaseUntil     *time.Time
	LastError      string
	LastStatusCode int
	CreatedAt      time.Time
	UpdatedAt      time.Time
}
