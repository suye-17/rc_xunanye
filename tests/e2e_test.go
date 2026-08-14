package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/suye-17/rc_xunanye/internal/httpapi"
	"github.com/suye-17/rc_xunanye/internal/notification"
)

func TestNotificationCreatedByAPIIsDelivered(t *testing.T) {
	called := make(chan struct{}, 1)
	vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called <- struct{}{}
		w.WriteHeader(http.StatusOK)
	}))
	defer vendor.Close()

	store, err := notification.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(httpapi.NewHandler(store))
	defer api.Close()

	response, err := http.Post(api.URL+"/v1/notifications", "application/json",
		bytes.NewBufferString(`{"target_url":"`+vendor.URL+`","method":"POST","body":"{}"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var created struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(response.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", response.StatusCode)
	}

	dispatcher := notification.NewDispatcher(store, vendor.Client(), notification.DefaultDispatcherConfig())
	if err := dispatcher.RunOnce(context.Background(), time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(context.Background(), created.ID)
	if err != nil || got.Status != notification.StatusDelivered {
		t.Fatalf("notification = (%v, %v)", got, err)
	}
	select {
	case <-called:
	default:
		t.Fatal("vendor was not called")
	}
}
