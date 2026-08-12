package httpapi

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/suye-17/rc_xunanye/internal/notification"
)

func TestCreateReturnsAccepted(t *testing.T) {
	store := testStore(t)
	request := httptest.NewRequest(http.MethodPost, "/v1/notifications",
		bytes.NewBufferString(`{"target_url":"https://vendor.example/hook","method":"POST","body":"{}"}`))
	response := httptest.NewRecorder()
	NewHandler(store).ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusAccepted)
	}
}

func TestCreateRejectsNonHTTPURL(t *testing.T) {
	store := testStore(t)
	request := httptest.NewRequest(http.MethodPost, "/v1/notifications",
		bytes.NewBufferString(`{"target_url":"file:///tmp/x","method":"POST","body":"{}"}`))
	response := httptest.NewRecorder()
	NewHandler(store).ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
	}
}

func testStore(t *testing.T) *notification.Store {
	t.Helper()
	store, err := notification.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if err := store.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return store
}
