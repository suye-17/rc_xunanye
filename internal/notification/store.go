package notification

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type Store struct {
	db *sql.DB
}

func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS notifications (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    target_url TEXT NOT NULL,
    method TEXT NOT NULL,
    headers_json TEXT NOT NULL,
    body TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TEXT NOT NULL,
    lease_until TEXT,
    last_error TEXT NOT NULL DEFAULT '',
    last_status_code INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS notifications_due_idx ON notifications(status, next_attempt_at);
`)
	return err
}

func (s *Store) Create(ctx context.Context, request CreateRequest, now time.Time) (Notification, bool, error) {
	headers, err := json.Marshal(request.Headers)
	if err != nil {
		return Notification{}, false, fmt.Errorf("marshal headers: %w", err)
	}
	item := Notification{
		ID:             newID(),
		TargetURL:      request.TargetURL,
		Method:         request.Method,
		Headers:        request.Headers,
		Body:           request.Body,
		IdempotencyKey: request.IdempotencyKey,
		Status:         StatusPending,
		NextAttemptAt:  now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Notification{}, false, err
	}
	defer tx.Rollback()

	if request.IdempotencyKey != "" {
		existing, err := findByIdempotencyKey(ctx, tx, request.IdempotencyKey)
		if err == nil {
			return existing, false, tx.Commit()
		}
		if err != sql.ErrNoRows {
			return Notification{}, false, err
		}
	}

	_, err = tx.ExecContext(ctx, `
INSERT INTO notifications (
    id, idempotency_key, target_url, method, headers_json, body, status,
    attempt_count, next_attempt_at, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		item.ID, nullableString(item.IdempotencyKey), item.TargetURL, item.Method,
		string(headers), item.Body, item.Status, item.AttemptCount, formatTime(item.NextAttemptAt),
		formatTime(item.CreatedAt), formatTime(item.UpdatedAt),
	)
	if err != nil {
		return Notification{}, false, err
	}
	return item, true, tx.Commit()
}

func (s *Store) ClaimDue(ctx context.Context, now time.Time, lease time.Duration) (Notification, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Notification{}, err
	}
	defer tx.Rollback()

	row := tx.QueryRowContext(ctx, `
SELECT id, target_url, method, headers_json, body, idempotency_key, status,
       attempt_count, next_attempt_at, lease_until, last_error, last_status_code,
       created_at, updated_at
FROM notifications
WHERE (status IN (?, ?) AND next_attempt_at <= ?)
   OR (status = ? AND lease_until <= ?)
ORDER BY next_attempt_at, created_at
LIMIT 1`,
		StatusPending, StatusRetrying, formatTime(now), StatusProcessing, formatTime(now),
	)
	item, err := scanNotification(row)
	if err != nil {
		return Notification{}, err
	}

	leaseUntil := now.Add(lease)
	item.Status = StatusProcessing
	item.AttemptCount++
	item.LeaseUntil = &leaseUntil
	item.UpdatedAt = now
	_, err = tx.ExecContext(ctx, `
UPDATE notifications
SET status = ?, attempt_count = ?, lease_until = ?, updated_at = ?
WHERE id = ?`,
		item.Status, item.AttemptCount, formatTime(leaseUntil), formatTime(now), item.ID,
	)
	if err != nil {
		return Notification{}, err
	}
	return item, tx.Commit()
}

func (s *Store) Get(ctx context.Context, id string) (Notification, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id, target_url, method, headers_json, body, idempotency_key, status,
       attempt_count, next_attempt_at, lease_until, last_error, last_status_code,
       created_at, updated_at
FROM notifications WHERE id = ?`, id)
	return scanNotification(row)
}

func (s *Store) MarkDelivered(ctx context.Context, id string, now time.Time) error {
	_, err := s.db.ExecContext(ctx, `
UPDATE notifications
SET status = ?, lease_until = NULL, last_error = '', last_status_code = 0, updated_at = ?
WHERE id = ?`, StatusDelivered, formatTime(now), id)
	return err
}

func (s *Store) MarkFailed(ctx context.Context, id string, now, next time.Time, message string, statusCode int, deadLetter bool) error {
	status := StatusRetrying
	if deadLetter {
		status = StatusDeadLetter
	}
	_, err := s.db.ExecContext(ctx, `
UPDATE notifications
SET status = ?, next_attempt_at = ?, lease_until = NULL, last_error = ?,
    last_status_code = ?, updated_at = ?
WHERE id = ?`,
		status, formatTime(next), message, statusCode, formatTime(now), id,
	)
	return err
}

func findByIdempotencyKey(ctx context.Context, tx *sql.Tx, key string) (Notification, error) {
	row := tx.QueryRowContext(ctx, `
SELECT id, target_url, method, headers_json, body, idempotency_key, status,
       attempt_count, next_attempt_at, lease_until, last_error, last_status_code,
       created_at, updated_at
FROM notifications WHERE idempotency_key = ?`, key)
	return scanNotification(row)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanNotification(row rowScanner) (Notification, error) {
	var item Notification
	var headersJSON, nextAttemptAt, createdAt, updatedAt string
	var idempotencyKey sql.NullString
	var lease sql.NullString
	err := row.Scan(
		&item.ID, &item.TargetURL, &item.Method, &headersJSON, &item.Body,
		&idempotencyKey, &item.Status, &item.AttemptCount, &nextAttemptAt,
		&lease, &item.LastError, &item.LastStatusCode, &createdAt, &updatedAt,
	)
	if err != nil {
		return Notification{}, err
	}
	item.IdempotencyKey = idempotencyKey.String
	if err := json.Unmarshal([]byte(headersJSON), &item.Headers); err != nil {
		return Notification{}, err
	}
	item.NextAttemptAt, err = parseTime(nextAttemptAt)
	if err != nil {
		return Notification{}, err
	}
	if lease.Valid {
		value, err := parseTime(lease.String)
		if err != nil {
			return Notification{}, err
		}
		item.LeaseUntil = &value
	}
	item.CreatedAt, err = parseTime(createdAt)
	if err != nil {
		return Notification{}, err
	}
	item.UpdatedAt, err = parseTime(updatedAt)
	if err != nil {
		return Notification{}, err
	}
	return item, nil
}

func newID() string {
	var value [12]byte
	if _, err := rand.Read(value[:]); err != nil {
		panic(err)
	}
	return "ntf_" + hex.EncodeToString(value[:])
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func formatTime(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}

func parseTime(value string) (time.Time, error) {
	return time.Parse(time.RFC3339Nano, value)
}
