package store

import (
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"
	_ "github.com/lib/pq"
)

type Store interface {
	GetTX() (*sql.Tx, error)
	ClientExists(clientID string) (bool, error)
	ReserveMessage(clientID, to, body, idempotencyKey string, lane MessageLane) (string, error)
	GetUnDispatchedMessagesForUpdate(tx *sql.Tx, batchSize int) ([]*Message, error)
	MarkQueued(tx *sql.Tx, msgIDs []string) error
	MarkSent(msgID string) error
	GetMessageIDByIdempotencyKey(id string) (string, error)
	GetMessage(msgID string) (*Message, error)
	ListMessages(clientID string, limit int, cursor *time.Time) ([]*Message, error)
}

type store struct {
	DB *sql.DB
}

func NewPostgres(dsn string) (*store, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err = db.Ping(); err != nil {
		return nil, err
	}
	return &store{DB: db}, nil
}

func (s *store) GetTX() (*sql.Tx, error) {
	tx, err := s.DB.Begin()
	if err != nil {
		return nil, err
	}

	return tx, nil
}

func (s *store) ClientExists(clientID string) (bool, error) {
	var exists bool
	err := s.DB.QueryRow(`SELECT EXISTS(SELECT 1 FROM clients WHERE id=$1)`, clientID).Scan(&exists)
	return exists, err
}

func (s *store) ReserveMessage(clientID, to, body, idempotencyKey string, lane MessageLane) (string, error) {
	tx, err := s.DB.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	// Decrement balance atomically
	var res sql.Result
	switch lane {
	case LaneExpress:
		res, err = tx.Exec(`
			UPDATE clients
			SET balance_express = balance_express - 1
			WHERE id = $1 AND balance_express >= 1
		`, clientID)
	case LaneNormal:
		res, err = tx.Exec(`
			UPDATE clients
			SET balance_normal = balance_normal - 1
			WHERE id = $1 AND balance_normal >= 1
		`, clientID)
	default:
		return "", fmt.Errorf("unknown message type: %d", lane)
	}

	if err != nil {
		return "", err
	}

	rows, _ := res.RowsAffected()
	if rows != 1 {
		return "", &InsufficientBalanceError{fmt.Sprintf("Insufficient balance for client: %s", clientID)}
	}

	// Insert message row
	msgID := uuid.NewString()
	now := time.Now()
	_, err = tx.Exec(`
		INSERT INTO messages (id, client_id, idempotency_key, "to", body, lane, status, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,'CREATED',$7,$8)
	`, msgID, clientID, idempotencyKey, to, body, lane, now, now)
	if err != nil {
		return "", err
	}

	if err := tx.Commit(); err != nil {
		return "", err
	}

	return msgID, nil
}

func (s *store) GetUnDispatchedMessagesForUpdate(tx *sql.Tx, batchSize int) ([]*Message, error) {
	rows, err := tx.Query(`
		SELECT id, client_id, "to", body, idempotency_key, lane, status, created_at, updated_at
		FROM messages
		WHERE STATUS='CREATED'
		ORDER BY created_at
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, batchSize)

	if err != nil {
		return nil, err
	}

	defer rows.Close()

	var messages []*Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.ClientID, &m.To, &m.Body, &m.IdempotencyKey, &m.Lane, &m.Status, &m.CreatedAt, &m.UpdatedAt); err != nil {
			return nil, err
		}
		messages = append(messages, &m)
	}

	return messages, nil
}

func (s *store) MarkQueued(tx *sql.Tx, msgIDs []string) error {
	_, err := tx.Exec(`
		UPDATE messages SET status='QUEUED', updated_at=$1 WHERE id=ANY($2)
	`, time.Now(), pq.Array(msgIDs))

	return err
}

func (s *store) MarkSent(msgID string) error {
	_, err := s.DB.Exec(`
		UPDATE messages SET status='SENT', updated_at=$1 WHERE id=$2
	`, time.Now(), msgID)

	return err
}

func (s *store) UpdateStatus(id string, status MessageStatus) error {
	_, err := s.DB.Exec(`
		UPDATE messages SET status=$1, updated_at=$3 WHERE id=$4
	`, status, time.Now(), id)

	return err
}

func (s *store) GetMessageIDByIdempotencyKey(idempotencyKey string) (string, error) {
	row := s.DB.QueryRow(`SELECT id FROM messages WHERE idempotency_key=$1`, idempotencyKey)

	var id string
	err := row.Scan(&id)
	if err != nil {
		return "", errors.New("not found")
	}
	return id, nil
}

func (s *store) GetMessage(msgID string) (*Message, error) {
	row := s.DB.QueryRow(`
		SELECT id, client_id, "to", body, idempotency_key, lane, status, created_at, updated_at
		FROM messages
		WHERE id=$1
	`, msgID)

	var m Message
	if err := row.Scan(&m.ID, &m.ClientID, &m.To, &m.Body, &m.IdempotencyKey, &m.Lane, &m.Status, &m.CreatedAt, &m.UpdatedAt); err != nil {
		return nil, errors.New("not found")
	}

	return &m, nil
}

func (s *store) ListMessages(clientID string, limit int, cursor *time.Time) ([]*Message, error) {
	if cursor == nil {

	}
	rows, err := s.DB.Query(`
		SELECT id, client_id, "to", body, idempotency_key, lane, status, created_at, updated_at
		FROM messages
		WHERE client_id=$1 AND created_at < $2
		LIMIT $3
	`, clientID, cursor, limit)

	if err != nil {
		return nil, err
	}

	defer rows.Close()

	var messages []*Message
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.ID, &m.ClientID, &m.To, &m.Body, &m.IdempotencyKey, &m.Lane, &m.Status, &m.CreatedAt, &m.UpdatedAt); err != nil {
			return nil, err
		}
		messages = append(messages, &m)
	}

	return messages, nil
}
