package store

import "time"

type Client struct {
	ID             string    `db:"id"`
	CreatedAt      time.Time `db:"created_at"`
	BalanceNormal  int       `db:"balance_normal"`
	BalanceExpress int       `db:"balance_express"`
}

type Message struct {
	ID             string        `db:"id"`
	ClientID       string        `db:"client_id"`
	To             string        `db:"to"`
	Body           string        `db:"body"`
	IdempotencyKey string        `db:"idempotency_key"`
	Lane           MessageLane   `db:"lane"`
	Status         MessageStatus `db:"status"`
	CreatedAt      time.Time     `db:"created_at"`
	UpdatedAt      time.Time     `db:"updated_at"`
}
