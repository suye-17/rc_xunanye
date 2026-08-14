package httpapi

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/suye-17/rc_xunanye/internal/notification"
)

type handler struct {
	store *notification.Store
}

type createInput struct {
	TargetURL      string            `json:"target_url"`
	Method         string            `json:"method"`
	Headers        map[string]string `json:"headers"`
	Body           string            `json:"body"`
	IdempotencyKey string            `json:"idempotency_key"`
}

type notificationResponse struct {
	ID             string              `json:"id"`
	TargetURL      string              `json:"target_url"`
	Method         string              `json:"method"`
	Headers        map[string]string   `json:"headers,omitempty"`
	Body           string              `json:"body"`
	IdempotencyKey string              `json:"idempotency_key,omitempty"`
	Status         notification.Status `json:"status"`
	AttemptCount   int                 `json:"attempt_count"`
	NextAttemptAt  time.Time           `json:"next_attempt_at"`
	LeaseUntil     *time.Time          `json:"lease_until,omitempty"`
	LastError      string              `json:"last_error,omitempty"`
	LastStatusCode int                 `json:"last_status_code,omitempty"`
	CreatedAt      time.Time           `json:"created_at"`
	UpdatedAt      time.Time           `json:"updated_at"`
}

func NewHandler(store *notification.Store) http.Handler {
	return &handler{store: store}
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost && r.URL.Path == "/v1/notifications" {
		h.create(w, r)
		return
	}
	if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/notifications/") {
		h.get(w, r, strings.TrimPrefix(r.URL.Path, "/v1/notifications/"))
		return
	}
	writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
}

func (h *handler) create(w http.ResponseWriter, r *http.Request) {
	var input createInput
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&input); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if err := validate(input); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	item, created, err := h.store.Create(r.Context(), notification.CreateRequest(input), time.Now().UTC())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not persist notification"})
		return
	}
	status := http.StatusAccepted
	if !created {
		status = http.StatusOK
	}
	writeJSON(w, status, responseFrom(item))
}

func (h *handler) get(w http.ResponseWriter, r *http.Request, id string) {
	item, err := h.store.Get(r.Context(), id)
	if errors.Is(err, sql.ErrNoRows) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "notification not found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not load notification"})
		return
	}
	writeJSON(w, http.StatusOK, responseFrom(item))
}

func validate(input createInput) error {
	parsed, err := url.Parse(input.TargetURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("target_url must be an HTTP(S) URL")
	}
	if input.Method != http.MethodPost && input.Method != http.MethodPut && input.Method != http.MethodPatch {
		return errors.New("method must be POST, PUT, or PATCH")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

func responseFrom(item notification.Notification) notificationResponse {
	return notificationResponse{
		ID:             item.ID,
		TargetURL:      item.TargetURL,
		Method:         item.Method,
		Headers:        item.Headers,
		Body:           item.Body,
		IdempotencyKey: item.IdempotencyKey,
		Status:         item.Status,
		AttemptCount:   item.AttemptCount,
		NextAttemptAt:  item.NextAttemptAt,
		LeaseUntil:     item.LeaseUntil,
		LastError:      item.LastError,
		LastStatusCode: item.LastStatusCode,
		CreatedAt:      item.CreatedAt,
		UpdatedAt:      item.UpdatedAt,
	}
}
