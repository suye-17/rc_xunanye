package notification

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestStoreCreateReturnsExistingNotificationForSameIdempotencyKey(t *testing.T) {
	store := newTestStore(t)
	request := CreateRequest{
		TargetURL:      "https://vendor.example/hook",
		Method:         http.MethodPost,
		Headers:        map[string]string{"Content-Type": "application/json"},
		Body:           `{"order_id":"o-1"}`,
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

func TestStoreClaimDueReclaimsExpiredLease(t *testing.T) {
	store := newTestStore(t)
	now := time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC)
	item, _, err := store.Create(context.Background(), CreateRequest{
		TargetURL: "https://vendor.example/hook",
		Method:    http.MethodPost,
		Headers:   map[string]string{},
		Body:      "{}",
	}, now)
	if err != nil {
		t.Fatal(err)
	}

	first, err := store.ClaimDue(context.Background(), now, time.Minute)
	if err != nil || first.ID != item.ID || first.Status != StatusProcessing {
		t.Fatalf("first claim = (%v, %v)", first, err)
	}

	second, err := store.ClaimDue(context.Background(), now.Add(2*time.Minute), time.Minute)
	if err != nil || second.ID != item.ID || second.AttemptCount != 2 {
		t.Fatalf("expired claim = (%v, %v), want second claim", second, err)
	}
}

func TestStoreMarkFailedThenDeliveredUpdatesNotificationState(t *testing.T) {
	store := newTestStore(t)
	now := time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC)
	item, _, err := store.Create(context.Background(), CreateRequest{
		TargetURL: "https://vendor.example/hook",
		Method:    http.MethodPost,
		Headers:   map[string]string{},
		Body:      "{}",
	}, now)
	if err != nil {
		t.Fatal(err)
	}

	next := now.Add(time.Second)
	if err := store.MarkFailed(context.Background(), item.ID, now, next, "unavailable", http.StatusServiceUnavailable, false); err != nil {
		t.Fatal(err)
	}
	retrying, err := store.Get(context.Background(), item.ID)
	if err != nil || retrying.Status != StatusRetrying || retrying.LastStatusCode != http.StatusServiceUnavailable {
		t.Fatalf("retrying notification = (%v, %v)", retrying, err)
	}

	if err := store.MarkDelivered(context.Background(), item.ID, next); err != nil {
		t.Fatal(err)
	}
	delivered, err := store.Get(context.Background(), item.ID)
	if err != nil || delivered.Status != StatusDelivered || delivered.LeaseUntil != nil {
		t.Fatalf("delivered notification = (%v, %v)", delivered, err)
	}
}

func newTestStore(t *testing.T) *Store {
	t.Helper()

	store, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	if err := store.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return store
}
