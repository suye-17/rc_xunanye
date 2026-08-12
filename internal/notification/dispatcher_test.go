package notification

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDispatcherRunOnceMarksTwoXXResponseDelivered(t *testing.T) {
	received := make(chan *http.Request, 1)
	vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vendor.Close()

	store := newTestStore(t)
	item, _, err := store.Create(context.Background(), CreateRequest{
		TargetURL:      vendor.URL,
		Method:         http.MethodPost,
		Headers:        map[string]string{"Content-Type": "application/json"},
		Body:           `{"order_id":"o-1"}`,
		IdempotencyKey: "order-paid-o-1",
	}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}

	dispatcher := NewDispatcher(store, vendor.Client(), DispatcherConfig{
		RequestTimeout: time.Second,
		LeaseDuration:  time.Minute,
		MaxAttempts:    8,
	})
	if err := dispatcher.RunOnce(context.Background(), time.Now().UTC()); err != nil {
		t.Fatal(err)
	}

	got, err := store.Get(context.Background(), item.ID)
	if err != nil || got.Status != StatusDelivered {
		t.Fatalf("Get() = (%v, %v), want delivered", got, err)
	}
	if gotRequest := <-received; gotRequest.Header.Get("Idempotency-Key") != item.IdempotencyKey {
		t.Fatalf("Idempotency-Key = %q, want %q", gotRequest.Header.Get("Idempotency-Key"), item.IdempotencyKey)
	}
}

func TestDispatcherRunOnceMovesEighthFailureToDeadLetter(t *testing.T) {
	vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer vendor.Close()

	store := newTestStore(t)
	item, _, err := store.Create(context.Background(), CreateRequest{
		TargetURL: vendor.URL,
		Method:    http.MethodPost,
		Headers:   map[string]string{},
		Body:      "{}",
	}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}

	dispatcher := NewDispatcher(store, vendor.Client(), DispatcherConfig{
		RequestTimeout: time.Second,
		LeaseDuration:  time.Minute,
		MaxAttempts:    8,
	})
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
			if current.Status != StatusRetrying {
				t.Fatalf("attempt %d status = %s, want retrying", attempt, current.Status)
			}
			now = current.NextAttemptAt
			continue
		}
		if current.Status != StatusDeadLetter {
			t.Fatalf("attempt %d status = %s, want dead_letter", attempt, current.Status)
		}
	}
}
