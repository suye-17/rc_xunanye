package notification

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type DispatcherConfig struct {
	RequestTimeout time.Duration
	LeaseDuration  time.Duration
	MaxAttempts    int
}

type Dispatcher struct {
	store  *Store
	client *http.Client
	config DispatcherConfig
}

func NewDispatcher(store *Store, client *http.Client, config DispatcherConfig) *Dispatcher {
	if config.RequestTimeout <= 0 {
		config.RequestTimeout = 10 * time.Second
	}
	if config.LeaseDuration <= 0 {
		config.LeaseDuration = time.Minute
	}
	if config.MaxAttempts <= 0 {
		config.MaxAttempts = 8
	}
	return &Dispatcher{store: store, client: client, config: config}
}

func DefaultDispatcherConfig() DispatcherConfig {
	return DispatcherConfig{
		RequestTimeout: 10 * time.Second,
		LeaseDuration:  time.Minute,
		MaxAttempts:    8,
	}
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
	if err != nil {
		return d.markFailure(ctx, item, now, err.Error(), 0)
	}
	for key, value := range item.Headers {
		request.Header.Set(key, value)
	}
	if item.IdempotencyKey != "" {
		request.Header.Set("Idempotency-Key", item.IdempotencyKey)
	}

	response, err := d.client.Do(request)
	if err != nil {
		return d.markFailure(ctx, item, now, err.Error(), 0)
	}
	defer response.Body.Close()
	io.Copy(io.Discard, response.Body)

	if response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices {
		return d.store.MarkDelivered(ctx, item.ID, now)
	}
	return d.markFailure(ctx, item, now, fmt.Sprintf("unexpected HTTP status %d", response.StatusCode), response.StatusCode)
}

func (d *Dispatcher) markFailure(ctx context.Context, item Notification, now time.Time, message string, statusCode int) error {
	deadLetter := item.AttemptCount >= d.config.MaxAttempts
	next := now
	if !deadLetter {
		next = nextAttemptAt(now, item.AttemptCount)
	}
	return d.store.MarkFailed(ctx, item.ID, now, next, message, statusCode, deadLetter)
}

func nextAttemptAt(now time.Time, attempt int) time.Time {
	delay := time.Second
	for i := 1; i < attempt && delay < time.Hour; i++ {
		delay *= 2
	}
	if delay > time.Hour {
		delay = time.Hour
	}
	return now.Add(delay)
}
