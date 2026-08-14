package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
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
	var body map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if _, ok := body["id"]; !ok {
		t.Fatalf("response body = %s, want snake_case id field", response.Body.String())
	}
	if _, ok := body["ID"]; ok {
		t.Fatalf("response body = %s, should not expose Go field names", response.Body.String())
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
