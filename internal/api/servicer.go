package api

import (
	"fmt"
	"time"

	"gitlab.com/mohsenemne/sms-gateway/internal/queue"
	"gitlab.com/mohsenemne/sms-gateway/internal/store"
)

type SendRequest struct {
	ClientID       string `json:"client_id"`
	To             string `json:"to"`
	Message        string `json:"message"`
	IdempotencyKey string `json:"idempotency_key"`
	Lane           string `json:"lane"` // EXPRESS | NORMAL
}

type ListMessagesRequest struct {
	ClientID string
	Limit    int
	Cursor   *time.Time
}

type Message struct {
	ID        string `json:"id"`
	Recipient string `json:"recipient"`
	Status    string `json:"status"`
	Body      string `json:"body"`
}

type Servicer interface {
	SendSMS(req SendRequest) (string, error)
	ListMessages(req ListMessagesRequest) ([]*Message, error)
}

type servicer struct {
	db store.Store
	q  queue.Queue
}

func NewServicer(db store.Store, q queue.Queue) Servicer {
	return &servicer{db: db, q: q}
}

func (s *servicer) SendSMS(req SendRequest) (string, error) {
	lane := map[string]store.MessageLane{"EXPRESS": store.LaneExpress, "NORMAL": store.LaneNormal}[req.Lane]

	clientExists, err := s.db.ClientExists(req.ClientID)
	if err != nil {
		return "", err
	} else if !clientExists {
		return "", fmt.Errorf("Client does not exist")
	}

	msgID, err := s.db.GetMessageIDByIdempotencyKey(req.IdempotencyKey)
	if err == nil {
		return msgID, nil
	}

	msgID, err = s.db.ReserveMessage(req.ClientID, req.To, req.Message, req.IdempotencyKey, lane)
	if err != nil {
		return "", err
	}

	return msgID, nil
}

func (s *servicer) ListMessages(req ListMessagesRequest) ([]*Message, error) {
	dbMessages, err := s.db.ListMessages(req.ClientID, req.Limit, req.Cursor)
	if err != nil {
		return nil, err
	}

	var messages []*Message
	for _, dbMsg := range dbMessages {
		msg := Message{
			ID:        dbMsg.ID,
			Recipient: dbMsg.To,
			Status:    string(dbMsg.Status),
			Body:      dbMsg.Body,
		}
		messages = append(messages, &msg)
	}

	return messages, nil
}
